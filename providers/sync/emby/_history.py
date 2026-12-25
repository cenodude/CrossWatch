# /providers/sync/emby/_history.py
# EMBY Module for history synchronization
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations
from cw_platform.interactive_reads import retained_read, retaining, replaying, accepted_result, history_states

import json
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from .._mod_common import single_write_active, write_refused
from .._path_matching import TITLE_KEY, key_by_item
from ._common import (
    state_file,
    chunked,
    emby_scope_history,
    make_logger,
    normalize as emby_normalize,
    _now_iso_z,
    resolve_item_id,
    _pair_scope,
    _is_capture_mode,
    _series_minimal_from_episode,
    _items_by_ids,
    prefetch_series_minimals,
    _direct_query_by_pairs,
    _episode_number_matches,
    _merged_guid_priority,
    all_ext_pairs,
    emby_library_scope,
    emby_read_parents,
    get_series_episodes,
    history_gate_path,
)
from cw_platform.id_map import KEY_PRIORITY, canonical_key, minimal as id_minimal
from cw_platform.played_writes import note_write

def _unresolved_path() -> str:
    return state_file("emby_history.unresolved.json")

def _shadow_path() -> str:
    return state_file("emby_history.shadow.json")

def _blackbox_path() -> str:
    return state_file("emby_history.emby.blackbox.json")


_dbg, _info, _warn, _error = make_logger("history")


def sleep_ms(ms: int) -> None:
    try:
        time.sleep(max(0, int(ms)) / 1000.0)
    except Exception:
        pass


def _scope_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except Exception:
        return None


def _scope_fragment(event: Mapping[str, Any]) -> str:
    typ = str(event.get("type") or "").strip().lower()
    season = _scope_int(event.get("season"))
    if season is None:
        return ""
    if typ == "season":
        return f"#season:{season}"
    episode = _scope_int(event.get("episode"))
    if episode is None:
        return ""
    return f"#s{season:02d}e{episode:02d}"


def _series_scope_key(event: Mapping[str, Any]) -> str:
    title = str(event.get("series_title") or "").strip().lower()
    if not title:
        return ""
    year = event.get("series_year")
    year_part = "" if year in (None, "") else str(year)
    return f"show|title:{title}|year:{year_part}{_scope_fragment(event)}"


def _event_base_key(event: Mapping[str, Any], fallback: Mapping[str, Any]) -> str:
    typ = str(event.get("type") or "").strip().lower()
    if typ in ("episode", "season"):
        show_ids = event.get("show_ids") if isinstance(event.get("show_ids"), Mapping) else None
        if show_ids:
            try:
                key = canonical_key(event)
            except Exception:
                key = ""
            if key and any(key.startswith(f"{prefix}:") for prefix in KEY_PRIORITY):
                return key
        scoped = _series_scope_key(event)
        if scoped:
            return scoped
        try:
            return canonical_key(fallback)
        except Exception:
            return "unknown:"
    try:
        key = canonical_key(event)
    except Exception:
        key = ""
    if key and any(key.startswith(f"{prefix}:") for prefix in KEY_PRIORITY):
        return key
    try:
        return canonical_key(fallback)
    except Exception:
        return "unknown:"

# timestamp helpers
def _parse_iso_to_epoch(s: str | None) -> int | None:
    if not s:
        return None
    t = s.strip()
    try:
        if "T" in t and "." in t:
            head, frac = t.split(".", 1)
            tz_pos = next((i for i, c in enumerate(frac) if c in "Z+-"), None)
            frac_only, tz_tail = (frac, "") if tz_pos is None else (frac[:tz_pos], frac[tz_pos:])
            if len(frac_only) > 6:
                frac_only = frac_only[:6]
            t = head + "." + frac_only + tz_tail
        if t.endswith("Z"):
            dt = datetime.fromisoformat(t.replace("Z", "+00:00"))
        else:
            dt = datetime.fromisoformat(t)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        try:
            t2 = re.sub(r"\.\d+", "", t)
            if t2.endswith("Z"):
                dt = datetime.fromisoformat(t2.replace("Z", "+00:00"))
            else:
                dt = datetime.fromisoformat(t2)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp())
        except Exception:
            return None


def _epoch_to_iso_z(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _epoch_to_emby_dateparam(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y%m%d%H%M%S")



def _played_ts_from_row(row: Mapping[str, Any]) -> int | None:
    ud = (row.get("UserData") or {}) if isinstance(row, Mapping) else {}
    for v in (
        ud.get("DatePlayed"),
        ud.get("LastPlayedDate"),
        ud.get("LastPlayedAt"),
        row.get("DatePlayed"),
        row.get("DateLastPlayed"),
        row.get("LastPlayedDate"),
    ):
        ts = _parse_iso_to_epoch(v)
        if ts is not None:
            return ts
    return None


def _played_ts_backfill(http: Any, uid: str, row: Mapping[str, Any]) -> int | None:
    iid = str(row.get("Id") or "").strip()
    if not iid:
        return None
    try:
        r = http.get(
            f"/Users/{uid}/Items/{iid}",
            params={"Fields": "UserData,UserDataLastPlayedDate", "EnableUserData": True},
        )
        if getattr(r, "status_code", 0) != 200:
            return None
        body = r.json() or {}
        ud = body.get("UserData") or {}
        ts = _parse_iso_to_epoch(ud.get("LastPlayedDate"))
        return ts
    except Exception:
        return None



def _prefetch_played_ts(
    http: Any,
    uid: str,
    item_ids: Iterable[Any],
    _cache: dict[str, int | None],
    *,
    chunk_size: int = 200,
) -> None:
    ids: list[str] = []
    seen = set(_cache.keys())
    for x in item_ids or []:
        s = str(x or '').strip()
        if not s or s in seen:
            continue
        seen.add(s)
        ids.append(s)
    if not ids:
        return
    for batch in chunked(ids, max(1, int(chunk_size))):
        try:
            r = http.get(
                f"/Users/{uid}/Items",
                params={
                    "Ids": ','.join(batch),
                    "Fields": "UserData,UserDataLastPlayedDate,UserDataPlayCount",
                    "EnableUserData": True,
                },
            )
        except Exception:
            r = None
        if r is None or getattr(r, 'status_code', 0) != 200:
            for iid in batch:
                _cache.setdefault(iid, None)
            continue
        try:
            arr = (r.json() or {}).get('Items') or []
        except Exception:
            arr = []
        for raw in arr:
            try:
                iid = str((raw or {}).get('Id') or '').strip()
                if not iid:
                    continue
                ts = _played_ts_from_row(raw)
                _cache[iid] = ts
            except Exception:
                pass
        for iid in batch:
            _cache.setdefault(iid, None)
            
# unresolved tracking
_UNRES_CACHE: dict[str, dict[str, Any]] = {}
_UNRES_DIRTY: set[str] = set()


def _unres_load() -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    path = _unresolved_path()
    cached = _UNRES_CACHE.get(path)
    if cached is None:
        try:
            with open(path, "r", encoding="utf-8") as f:
                cached = json.load(f) or {}
        except Exception:
            cached = {}
        _UNRES_CACHE[path] = cached
    return cached


def _unres_save(obj: Mapping[str, Any]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    path = _unresolved_path()
    if _UNRES_CACHE.get(path) is not obj:
        _UNRES_CACHE[path] = dict(obj)
    _UNRES_DIRTY.add(path)


def _unres_flush() -> None:
    for path in sorted(_UNRES_DIRTY):
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = f"{path}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(_UNRES_CACHE.get(path) or {}, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
            os.replace(tmp, path)
        except Exception:
            pass
    _UNRES_DIRTY.clear()
    _UNRES_CACHE.clear()


def _freeze(item: Mapping[str, Any], *, reason: str) -> None:
    key = canonical_key(item)
    data = _unres_load()
    ent = data.get(key) or {"feature": "history", "attempts": 0}
    ent.update({"hint": id_minimal(item)})
    ent["attempts"] = int(ent.get("attempts", 0)) + 1
    ent["reason"] = reason
    data[key] = ent
    _unres_save(data)


def _thaw_if_present(keys: Iterable[str]) -> None:
    data = _unres_load()
    changed = False
    for k in list(keys or []):
        if k in data:
            data.pop(k, None)
            changed = True
    if changed:
        _unres_save(data)


# shadow + blackbox
def _shadow_load() -> dict[str, int]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    try:
        with open(_shadow_path(), "r", encoding="utf-8") as f:
            raw = json.load(f) or {}
            return {str(k): int(v) for k, v in raw.items()}
    except Exception:
        return {}


def _shadow_save(d: Mapping[str, int]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        path = _shadow_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass


def _bb_paths() -> list[str]:
    base = _blackbox_path()
    paths: list[str] = [base]
    try:
        d = os.path.dirname(base) or "."
        for fn in os.listdir(d):
            if fn.startswith("emby_history.emby") and fn.endswith(".blackbox.json"):
                p = os.path.join(d, fn)
                if p not in paths:
                    paths.append(p)
    except Exception:
        pass
    return paths


def _bb_load() -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    merged: dict[str, Any] = {}
    for p in _bb_paths():
        try:
            with open(p, "r", encoding="utf-8") as f:
                obj = json.load(f) or {}
                if isinstance(obj, dict):
                    merged.update(obj)
        except Exception:
            pass
    return merged


def _bb_save(d: Mapping[str, Any]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    os.makedirs(os.path.dirname(_blackbox_path()), exist_ok=True)
    for p in _bb_paths():
        try:
            tmp = f"{p}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
            os.replace(tmp, p)
        except Exception:
            pass


# config helpers
def _history_limit(adapter: Any) -> int:
    cfg = getattr(adapter, "cfg", None)
    v = getattr(cfg, "history_query_limit", None)
    if v is None:
        v = getattr(cfg, "watchlist_query_limit", 1000)
    try:
        return max(1, int(v))
    except Exception:
        return 1000

def _history_page_size(adapter: Any) -> int:
    env = (os.environ.get("CW_EMBY_HISTORY_PAGE_SIZE") or "").strip()
    if env:
        try:
            v = int(env)
            return max(50, min(2000, v))
        except Exception:
            pass

    base = int(_history_limit(adapter) or 25)
    if base < 100:
        return 500
    return max(50, min(2000, base))


def _history_delay_ms(adapter: Any) -> int:
    cfg = getattr(adapter, "cfg", None)
    v = getattr(cfg, "history_write_delay_ms", None)
    if v is None:
        v = getattr(cfg, "watchlist_write_delay_ms", 0)
    try:
        return max(0, int(v))
    except Exception:
        return 0


# Emby ID helpers
_item_meta_cache: dict[str, dict[str, Any] | None] = {}
_item_ids_cache: dict[str, dict[str, str]] = {}

def _item_meta(http: Any, item_id: str | None) -> Mapping[str, Any] | None:
    iid = (str(item_id or '').strip()) or ''
    if not iid:
        return None
    if iid in _item_meta_cache:
        return _item_meta_cache[iid]
    try:
        r = http.get(f"/Items/{iid}", params={"Fields": "ProviderIds,ProductionYear,Type"})
    except Exception as exc:
        raise RuntimeError(f"emby_item_lookup_failed:{exc}") from exc
    status = getattr(r, 'status_code', 0)
    if status == 404:
        _item_meta_cache[iid] = None
        return None
    if status != 200:
        raise RuntimeError(f"emby_item_lookup_http_{status}")
    try:
        body = r.json()
    except Exception as exc:
        raise RuntimeError("emby_item_lookup_invalid_response") from exc
    if not isinstance(body, Mapping):
        raise RuntimeError("emby_item_lookup_invalid_response")
    _item_meta_cache[iid] = {key: body.get(key) for key in ("Type", "ProviderIds", "ProductionYear")}
    return _item_meta_cache[iid]

def _pids_to_ids(pids: Any) -> dict[str, str]:
    p = pids if isinstance(pids, Mapping) else {}
    out: dict[str, str] = {}
    for k, v in p.items():
        kl = str(k).lower()
        sv = str(v).strip()
        if not sv:
            continue
        if kl == 'imdb':
            out['imdb'] = sv if sv.startswith('tt') else f"tt{sv}"
        elif kl in ('tmdb', 'tvdb'):
            try:
                out[kl] = str(int(sv))
            except Exception:
                pass
    return out


def _public_ids_only(ids: Mapping[str, Any] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    src = ids if isinstance(ids, Mapping) else {}
    for key in ("tmdb", "imdb", "tvdb"):
        value = str(src.get(key) or "").strip()
        if not value:
            continue
        if key == "imdb":
            out["imdb"] = value if value.startswith("tt") else f"tt{value}"
            continue
        try:
            out[key] = str(int(value))
        except Exception:
            pass
    return out


def _series_ids_for(http: Any, series_id: str | None) -> dict[str, str]:
    body = _item_meta(http, series_id)
    if not body:
        return {}
    return _pids_to_ids(body.get('ProviderIds'))

def _series_year(http: Any, series_id: str | None) -> int | None:
    body = _item_meta(http, series_id)
    if not body:
        return None
    y = body.get('ProductionYear')
    try:
        return int(y) if y is not None else None
    except Exception:
        return None

def _item_ids_for(http: Any, item_id: str | None) -> dict[str, str]:
    iid = (str(item_id or '').strip()) or ''
    if not iid:
        return {}
    if iid in _item_ids_cache:
        return _item_ids_cache[iid]
    body = _item_meta(http, iid)
    ids = _pids_to_ids(body.get('ProviderIds')) if body else {}
    _item_ids_cache[iid] = ids
    return ids


_series_fallback_cache: dict[str, dict[str, str]] = {}


def _series_ids_via_item(http: Any, uid: str, item_id: str | None) -> dict[str, str]:
    iid = str(item_id or '').strip()
    if not iid:
        return {}
    if iid in _series_fallback_cache:
        return dict(_series_fallback_cache[iid])
    found = _series_ids_via_item_uncached(http, uid, iid)
    _series_fallback_cache[iid] = dict(found)
    return dict(found)


def _series_ids_via_item_uncached(http: Any, uid: str, item_id: str) -> dict[str, str]:
    iid = str(item_id or '').strip()
    if not iid:
        return {}
    _ok, rows = _items_by_ids(http, uid, [iid])
    if not _ok:
        raise RuntimeError("emby_series_lookup_failed")
    row = rows.get(iid)
    if isinstance(row, Mapping):
        kind = str(row.get('Type') or '').strip()
        if kind == 'Series':
            return _pids_to_ids(row.get('ProviderIds'))
        if kind == 'Season':
            parent = str(row.get('SeriesId') or row.get('ParentId') or '').strip()
            if parent:
                _ok2, prows = _items_by_ids(http, uid, [parent])
                if not _ok2:
                    raise RuntimeError("emby_series_lookup_failed")
                prow = prows.get(parent)
                if isinstance(prow, Mapping) and str(prow.get('Type') or '').strip() == 'Series':
                    return _pids_to_ids(prow.get('ProviderIds'))
        return {}
    body = _item_meta(http, iid)
    if isinstance(body, Mapping) and str(body.get('Type') or '').strip() == 'Series':
        return _item_ids_for(http, iid)
    return {}

def _resp_snip(r: Any) -> str:
    try:
        j = r.json()
        s = json.dumps(j, ensure_ascii=False)
        return (s[:180] + "…") if len(s) > 180 else s
    except Exception:
        try:
            t = r.text() if callable(getattr(r, "text", None)) else getattr(r, "text", "")
            s = str(t or "")
            return (s[:180] + "…") if len(s) > 180 else s
        except Exception:
            return "<no-body>"

_SERIES_SCOPE_RX = re.compile(
    r"^show\|title:(?P<title>[^|]*)\|year:(?P<year>\d*)(?:#s(?P<s>\d+)e(?P<e>\d+))?$"
)


def _minimal_from_ckey(key: str) -> dict[str, Any]:
    k = str(key or "").strip().lower()
    sm = _SERIES_SCOPE_RX.match(k)
    if sm:
        out: dict[str, Any] = {"watched": True}
        title = (sm.group("title") or "").strip()
        if not title:
            return out
        out["series_title"] = title
        year = sm.group("year")
        if year:
            try:
                out["series_year"] = int(year)
            except Exception:
                pass
        s = sm.group("s")
        e = sm.group("e")
        if s and e:
            try:
                out["type"] = "episode"
                out["season"] = int(s)
                out["episode"] = int(e)
            except Exception:
                pass
        return out
    m = re.match(r"^(?P<idkey>[a-z0-9_]+):(?P<idval>[^#]+)(?:#s(?P<s>\d+)e(?P<e>\d+))?$", k)
    if not m:
        return {"watched": True}
    idkey = m.group("idkey")
    idval = (m.group("idval") or "").strip()
    s = m.group("s")
    e = m.group("e")
    if s and e:
        try:
            return {
                "type": "episode",
                "show_ids": {idkey: idval},
                "season": int(s),
                "episode": int(e),
                "watched": True,
            }
        except Exception:
            return {"watched": True}
    return {"type": "movie", "ids": {idkey: idval}, "watched": True}


_GATE_VERSION = 1
_GATE_OVERLAP_SECONDS = 120


def _gate_total(adapter: Any, params: Mapping[str, Any]) -> tuple[int, Mapping[str, Any] | None]:
    r = adapter.client.get(f"/Users/{adapter.cfg.user_id}/Items", params={
        "Recursive": True, "EnableTotalRecordCount": True, "EnableImages": False, **params,
    })
    if getattr(r, "status_code", 0) != 200:
        raise RuntimeError(f"emby_history_gate_http_{getattr(r, 'status_code', 0)}")
    body = r.json()
    total = body.get("TotalRecordCount") if isinstance(body, Mapping) else None
    rows = body.get("Items") if isinstance(body, Mapping) else None
    if not isinstance(total, int) or not isinstance(rows, list):
        raise ValueError("emby_history_gate_invalid_response")
    return total, rows[0] if rows and isinstance(rows[0], Mapping) else None


def _gate_stamp(adapter: Any) -> dict[str, Any]:
    total, newest = _gate_total(adapter, {
        "IncludeItemTypes": "Movie,Video,Episode", "Filters": "IsPlayed", "SortBy": "DatePlayed",
        "SortOrder": "Descending", "Limit": 1, "EnableUserData": True,
    })
    if total <= 1:
        raise ValueError("emby_history_gate_total_unusable")
    data = (newest or {}).get("UserData") or {}
    return {"played": total, "newest_id": str((newest or {}).get("Id") or ""),
            "newest": str(data.get("LastPlayedDate") or "")}


def _gate_saved_since(adapter: Any, read_at: float) -> bool:
    since = datetime.fromtimestamp(read_at - _GATE_OVERLAP_SECONDS, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    total, row = _gate_total(adapter, {"IncludeItemTypes": "Movie,Video,Episode,Series",
                                       "MinDateLastSavedForUser": since, "Limit": 1})
    return bool(total or row)


def _gate_load(path: Any) -> dict[str, Any] | None:
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None
    if (not isinstance(data, dict) or data.get("version") != _GATE_VERSION or not isinstance(data.get("stamp"), dict)
            or not isinstance(data.get("events"), dict) or not isinstance(data.get("presence"), dict)
            or not isinstance(data.get("show_ids"), dict) or not isinstance(data.get("read_at"), (int, float))):
        return None
    return data


def _gate_save(path: Any, data: Mapping[str, Any]) -> None:
    tmp = f"{path}.tmp"
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, separators=(",", ":"), ensure_ascii=False)
        os.replace(tmp, path)
    except OSError as exc:
        _dbg("history_gate_save_failed", error_type=type(exc).__name__)
        try:
            os.unlink(tmp)
        except OSError:
            pass


def _gate_hit(adapter: Any, path: Any) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    try:
        stamp = _gate_stamp(adapter)
    except Exception as exc:
        _dbg("history_gate_failed", error_type=type(exc).__name__)
        return None, None
    saved = _gate_load(path)
    if saved is None or saved["stamp"] != stamp:
        _dbg("history_gate_changed", reason="no_saved_read" if saved is None else "played_changed")
        return stamp, None
    try:
        if _gate_saved_since(adapter, float(saved["read_at"])):
            _dbg("history_gate_changed", reason="items_saved")
            return stamp, None
    except Exception as exc:
        _dbg("history_gate_failed", error_type=type(exc).__name__)
        return stamp, None
    return stamp, saved


# destination writes
def _write_userdata(http: Any, uid: str, item_id: str, *, date_iso: str | None) -> bool:
    payload: dict[str, Any] = {"Played": True, "PlayCount": 1}
    if date_iso:
        payload["LastPlayedDate"] = date_iso
        payload["DatePlayed"] = date_iso
    note_write("emby", uid, item_id)
    r = http.post(f"/Users/{uid}/Items/{item_id}/UserData", json=payload)
    ok = getattr(r, "status_code", 0) in (200, 204)
    if not ok:
        _warn("write_failed", op="userdata", item_id=item_id, status=getattr(r, 'status_code', None), body=_resp_snip(r))
    return ok


def _mark_played(http: Any, uid: str, item_id: str, *, date_played_iso: str | None) -> bool:
    note_write("emby", uid, item_id)
    try:
        date_param: str | None = None
        if date_played_iso:
            ts = _parse_iso_to_epoch(date_played_iso)
            if ts is not None:
                date_param = _epoch_to_emby_dateparam(ts)
        r = http.post(
            f"/Users/{uid}/PlayedItems/{item_id}",
            params={"DatePlayed": date_param} if date_param else None,
        )
        if getattr(r, "status_code", 0) in (200, 204):
            return True
        _warn("write_failed", op="mark_played", phase="A", item_id=item_id, status=getattr(r, 'status_code', None), body=_resp_snip(r))
        if single_write_active() and not write_refused(getattr(r, "status_code", 0)):
            return False
        r2 = http.post(
            f"/Users/{uid}/PlayedItems/{item_id}",
            json={"DatePlayed": date_param} if date_param else {},
        )
        if getattr(r2, "status_code", 0) in (200, 204):
            return True
        _warn("write_failed", op="mark_played", phase="B", item_id=item_id, status=getattr(r2, 'status_code', None), body=_resp_snip(r2))
        if _write_userdata(http, uid, item_id, date_iso=date_played_iso):
            return True
        return False
    except Exception as e:
        _warn("write_failed", op="mark_played", item_id=item_id, error=str(e))
        return False


def _unmark_played(http: Any, uid: str, item_id: str) -> bool:
    try:
        r = http.delete(f"/Users/{uid}/PlayedItems/{item_id}")
        ok = getattr(r, "status_code", 0) in (200, 204)
        if not ok:
            _warn("write_failed", op="unmark_played", item_id=item_id, status=getattr(r, 'status_code', None), body=_resp_snip(r))
        return ok
    except Exception as e:
        _warn("write_failed", op="unmark_played", item_id=item_id, error=str(e))
        return False


def _dst_user_states(http: Any, uid: str, iids: Iterable[Any], *, chunk_size: int = 200) -> dict[str, tuple[bool, int | None]]:
    out: dict[str, tuple[bool, int | None]] = {}
    ids: list[str] = []
    seen: set[str] = set()
    for x in iids or []:
        s = str(x or "").strip()
        if s and s not in seen:
            seen.add(s)
            ids.append(s)
    if not ids:
        return out
    for batch in chunked(ids, max(1, int(chunk_size))):
        try:
            r = http.get(
                f"/Users/{uid}/Items",
                params={
                    "Ids": ",".join(batch),
                    "Fields": "UserData,UserDataPlayCount,UserDataLastPlayedDate",
                    "EnableUserData": True,
                },
            )
        except Exception as e:
            _dbg("http_failed", op="dst_user_states", error=str(e))
            r = None
        if r is None or getattr(r, "status_code", 0) != 200:
            _dbg("http_failed", op="dst_user_states", user_id=uid, status=getattr(r, "status_code", None))
            continue
        try:
            arr = (r.json() or {}).get("Items") or []
        except Exception:
            arr = []
        for row in arr:
            if not isinstance(row, Mapping):
                continue
            iid = str(row.get("Id") or "").strip()
            if not iid:
                continue
            ud = row.get("UserData") or {}
            played = ud.get("Played") is True
            ts = _played_ts_from_row(row)
            out[iid] = (played, ts)
    return out


def _dst_user_state(http: Any, uid: str, iid: str) -> tuple[bool, int | None]:
    return _dst_user_states(http, uid, [str(iid)]).get(str(iid), (False, None))


# history index
def _release_read_caches() -> None:
    _item_meta_cache.clear()
    _item_ids_cache.clear()
    _series_fallback_cache.clear()


@retained_read
def build_index(adapter: Any, since: Any | None = None, limit: int | None = None, item_ids: list[str] | None = None) -> dict[str, dict[str, Any]]:
    try:
        return _build_index(adapter, since, limit, item_ids)
    finally:
        _release_read_caches()


def _build_index(adapter: Any, since: Any | None, limit: int | None, item_ids: list[str] | None) -> dict[str, dict[str, Any]]:
    prog_mk = getattr(adapter, "progress_factory", None)
    prog: Any = prog_mk("history") if callable(prog_mk) else None

    http = adapter.client
    uid = adapter.cfg.user_id

    # Per-run caches
    _release_read_caches()
    series_cache: dict[str, dict[str, Any] | None] = {}
    played_ts_cache: dict[str, int | None] = {}
    page_size = _history_page_size(adapter)
    allow_backfill    = (os.environ.get("CW_EMBY_HISTORY_BACKFILL") or "").strip().lower() == "true"

    since_epoch = 0
    if isinstance(since, (int, float)):
        since_epoch = int(since)
    elif isinstance(since, str):
        since_epoch = int(_parse_iso_to_epoch(since) or 0)

    try:
        scope_cfg: Mapping[str, Any] | None = emby_scope_history(adapter.cfg) or {}
    except Exception:
        scope_cfg = {}

    scope_libs: list[str] = []
    if isinstance(scope_cfg, Mapping):
        pid = scope_cfg.get("ParentId")
        if pid:
            scope_libs = [str(pid)]
        else:
            lib_ids = scope_cfg.get("LibraryIds") or scope_cfg.get("LibraryId")
            if isinstance(lib_ids, (list, tuple)):
                scope_libs = [str(x) for x in lib_ids if x]
            elif lib_ids:
                scope_libs = [str(lib_ids)]
            if not scope_libs:
                anc = scope_cfg.get("ParentIds")
                if isinstance(anc, (list, tuple)):
                    scope_libs = [str(x) for x in anc if x]

    events: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
    ep_show_ids_stats = {"resolved": 0, "missing": 0}
    presence_items: dict[str, dict[str, Any]] = {}

    def _is_movieish(row: Mapping[str, Any]) -> bool:
        typ = (row.get("Type") or "").strip()
        if typ == "Movie":
            return True
        if typ == "Video":
            vt = str(row.get("VideoType") or "").strip().lower()
            if vt == "movie":
                return True
            pids = (row.get("ProviderIds") or {}) if isinstance(row, Mapping) else {}
            if (
                isinstance(pids, Mapping)
                and (pids.get("Tmdb") or pids.get("tmdb") or pids.get("Imdb") or pids.get("imdb"))
                and not row.get("SeriesId")
            ):
                return True
        return False

    def _scan(
        include_types: str,
        *,
        parent_id: str | None,
        filter_row: Any | None = None,
        item_batch: list[str] | None = None,
    ) -> tuple[int, int, int]:
        start = 0
        added_events = 0
        added_presence = 0
        skipped_untimed = 0
        page = 0
        seen_pages: set[tuple[str, ...]] = set()

        while True:
            t0 = time.monotonic()
            params: dict[str, Any] = {
                "IncludeItemTypes": include_types,
                "Recursive": True,
                "EnableUserData": True,
                "Fields": (
                    "ProviderIds,ProductionYear,UserData,UserDataLastPlayedDate,UserDataPlayCount,Type,MediaType,VideoType,IndexNumber,"
                    "ParentIndexNumber,Name,SeriesName,SeriesId,ParentId,DatePlayed,Path"
                ),
                "Filters": "IsPlayed",
                "SortBy": "DatePlayed",
                "SortOrder": "Descending",
                "StartIndex": start,
                "Limit": page_size,
                "EnableTotalRecordCount": False,
                "UserId": uid,
            }

            if parent_id:
                params["ParentId"] = parent_id
            if item_batch:
                params["Ids"] = ",".join(item_batch)

            r = http.get(f"/Users/{uid}/Items", params=params)
            if getattr(r, "status_code", 0) != 200:
                raise RuntimeError(f"emby_history_http_{getattr(r, 'status_code', 0)}")

            try:
                body = r.json()
            except Exception as exc:
                raise ValueError("emby_history_invalid_response") from exc
            if not isinstance(body, Mapping) or not isinstance(body.get("Items"), list):
                raise ValueError("emby_history_invalid_response")
            rows = body["Items"]
            if any(not isinstance(row, Mapping) or not row.get("Id") for row in rows):
                raise ValueError("emby_history_invalid_row")

            signature = tuple(str(row.get("Id") or "") for row in rows if isinstance(row, Mapping))
            if rows and signature in seen_pages:
                _warn("pagination_repeated_page", scan=include_types, source_library_id=parent_id, start_index=start)
                raise RuntimeError("emby_history_repeated_page")
            seen_pages.add(signature)

            page += 1
            took_ms = int((time.monotonic() - t0) * 1000)
            _dbg(
                "index_fetch_counts",
                scan=include_types,
                page=page,
                start=start,
                got=len(rows),
                limit=page_size,
                latency_ms=took_ms,
            )

            if not rows:
                break
            try:
                sids = [
                    (row.get("SeriesId") or row.get("ParentId"))
                    for row in rows
                    if (row.get("Type") or "").strip() == "Episode"
                ]
                prefetch_series_minimals(http, uid, sids, series_cache)
            except Exception:
                pass

            try:
                missing_ts: list[str] = []
                for row in rows:
                    if _played_ts_from_row(row) is not None:
                        continue
                    ud = row.get('UserData') or {}
                    if ud.get('Played') or ud.get('IsPlayed') or (ud.get('PlayCount') or 0) > 0:
                        iid = str(row.get('Id') or '').strip()
                        if iid:
                            missing_ts.append(iid)
                _prefetch_played_ts(http, uid, missing_ts, played_ts_cache)
            except Exception:
                pass

            stop = False
            for row in rows:
                if callable(filter_row) and not filter_row(row):
                    continue
                ts = _played_ts_from_row(row)
                if ts is None:
                    iid = str(row.get('Id') or '').strip()
                    ts = played_ts_cache.get(iid) if iid else None
                if ts is None and allow_backfill:
                    ts = _played_ts_backfill(http, uid, row)
                if ts is not None and since_epoch and ts <= since_epoch:
                    stop = True
                    break
                ud = row.get("UserData") or {}
                if ts is None:
                    if ud.get("Played") or ud.get("IsPlayed") or (ud.get("PlayCount") or 0) > 0:
                        try:
                            m0 = emby_normalize(row)
                            mm = id_minimal(m0)
                            mm["watched"] = True
                            if retaining() or getattr(adapter, "path_matching", False):
                                mm["emby_item_id"] = str(row["Id"])

                            if str((row.get("Type") or "")).strip() == "Episode":
                                sid = row.get("SeriesId") or row.get("ParentId")
                                smeta = _series_minimal_from_episode(http, uid, row, series_cache)
                                show_ids_raw = (smeta.get("ids") or {}) if isinstance(smeta, Mapping) else {}
                                show_ids: dict[str, str] = {}
                                for k in ("tmdb", "imdb", "tvdb"):
                                    vv = str(show_ids_raw.get(k) or "").strip()
                                    if not vv:
                                        continue
                                    if k == "imdb":
                                        show_ids["imdb"] = vv if vv.startswith("tt") else f"tt{vv}"
                                        continue
                                    try:
                                        show_ids[k] = str(int(vv))
                                    except Exception:
                                        pass
                                if not show_ids and smeta is None and sid:
                                    show_ids = _series_ids_via_item(http, uid, str(sid))
                                if show_ids:
                                    mm["show_ids"] = dict(show_ids)
                                    ep_show_ids_stats["resolved"] += 1
                                else:
                                    ep_show_ids_stats["missing"] += 1
                                sy = smeta.get("year") if isinstance(smeta, Mapping) else None
                                if sy is not None:
                                    try:
                                        mm["series_year"] = int(sy)
                                    except Exception:
                                        pass

                            pk = key_by_item(adapter, mm, _event_base_key(mm, m0), "EMBY", row["Id"])
                            if pk and pk not in presence_items:
                                presence_items[pk] = mm
                            skipped_untimed += 1
                            added_presence += 1
                        except RuntimeError:
                            raise
                        except Exception:
                            pass
                    continue

                m = emby_normalize(row)
                watched_at = _epoch_to_iso_z(ts)
                typ = (row.get("Type") or "").strip()

                if _is_movieish(row):
                    ids = _public_ids_only(m.get("ids"))
                    if not ids:
                        ids = _item_ids_for(http, row.get("Id"))
                    movie_title = (m.get("title") or row.get("Name") or "").strip()
                    event: dict[str, Any] = {
                        "type": "movie",
                        "ids": ids,
                        "title": movie_title,
                        "year": m.get("year") or row.get("ProductionYear"),
                        "watched_at": watched_at,
                        "watched": True,
                    }
                elif typ == "Episode":
                    sid = row.get("SeriesId") or row.get("ParentId")
                    smeta = _series_minimal_from_episode(http, uid, row, series_cache)
                    show_ids_raw = (smeta.get("ids") or {}) if isinstance(smeta, Mapping) else {}
                    show_ids: dict[str, str] = {}
                    for k in ("tmdb", "imdb", "tvdb"):
                        vv = str(show_ids_raw.get(k) or "").strip()
                        if not vv:
                            continue
                        if k == "imdb":
                            show_ids["imdb"] = vv if vv.startswith("tt") else f"tt{vv}"
                            continue
                        try:
                            show_ids[k] = str(int(vv))
                        except Exception:
                            pass
                    if not show_ids and smeta is None and sid:
                        # Fallback to direct item lookup (cached) if the series item couldn't be resolved.
                        show_ids = _series_ids_via_item(http, uid, sid)
                    season = m.get("season")
                    episode = m.get("episode")
                    if season is None:
                        try:
                            season = int(row.get("ParentIndexNumber"))
                        except Exception:
                            pass
                    if episode is None:
                        try:
                            episode = int(row.get("IndexNumber"))
                        except Exception:
                            pass
                    if season is None or episode is None:
                        continue
                    series_title = (
                        m.get("series_title")
                        or row.get("SeriesName")
                        or (smeta.get("title") if isinstance(smeta, Mapping) else "")
                        or ""
                    ).strip()
                    event = {
                        "type": "episode",
                        "season": season,
                        "episode": episode,
                        "series_title": series_title,
                        "title": f"S{int(season):02d}E{int(episode):02d}",
                        "watched_at": watched_at,
                        "watched": True,
                    }
                    if show_ids:
                        event["show_ids"] = dict(show_ids)
                        ep_show_ids_stats["resolved"] += 1
                    else:
                        ep_show_ids_stats["missing"] += 1
                    sy = smeta.get("year") if isinstance(smeta, Mapping) else None
                    if sy is not None:
                        try:
                            event["series_year"] = int(sy)
                        except Exception:
                            pass
                    epi_ids = (m.get("ids") or {}) if isinstance(m.get("ids"), Mapping) else {}
                    if epi_ids:
                        safe_epi: dict[str, str] = {}
                        for k in ("tmdb", "imdb", "tvdb"):
                            vv = str(epi_ids.get(k) or "").strip()
                            if not vv:
                                continue
                            if k == "imdb":
                                safe_epi["imdb"] = vv if vv.startswith("tt") else f"tt{vv}"
                                continue
                            try:
                                safe_epi[k] = str(int(vv))
                            except Exception:
                                pass
                        if safe_epi:
                            event["ids"] = safe_epi
                else:
                    continue

                lib_id = parent_id or (label(row) if label else None)
                if lib_id:
                    event["library_id"] = str(lib_id)
                if retaining() or getattr(adapter, "path_matching", False):
                    event["emby_item_id"] = str(row["Id"])
                base_key = key_by_item(adapter, event, _event_base_key(event, m), "EMBY", row["Id"])
                ev_key = f"{base_key}@{ts}"
                events.append((ts, {"key": ev_key}, event))
                added_events += 1

            start += len(rows)
            if stop or len(rows) < page_size:
                break

        if skipped_untimed:
            _dbg("skipped_untimed_items", count=skipped_untimed)
        return added_events, added_presence, skipped_untimed

    with_item_ids = bool(retaining() or getattr(adapter, "path_matching", False))
    gate_path = history_gate_path(adapter, with_item_ids=with_item_ids) if not since_epoch and not limit and item_ids is None else None
    gate_stamp, gated = _gate_hit(adapter, gate_path) if gate_path else (None, None)
    read_at = time.time()
    if gated is not None:
        query_parents, label = [], None
    elif scope_libs or item_ids is None:
        query_parents, label = emby_read_parents(adapter, scope_libs)
    else:
        query_parents, label = [None], None
    id_batches: list[list[str] | None] = [None] if item_ids is None else [list(batch) for batch in chunked(item_ids, 100)]
    for query_parent in query_parents:
        for batch in id_batches:
            _scan("Movie,Video", parent_id=query_parent, filter_row=_is_movieish, item_batch=batch)
            _scan("Episode", parent_id=query_parent, filter_row=None, item_batch=batch)

    events.sort(key=lambda x: x[0], reverse=True)
    if isinstance(limit, int) and limit > 0:
        events = events[: int(limit)]

    total = len(events)
    out: dict[str, dict[str, Any]] = {}
    if prog:
        try:
            prog.tick(0, total=total, force=True)
        except Exception:
            pass

    done = 0
    for _, meta, event in events:
        out[meta["key"]] = event
        done += 1
        if prog:
            try:
                prog.tick(done, total=total)
            except Exception:
                pass

    if gated is not None:
        out = gated["events"]
        presence_items = gated["presence"]
        ep_show_ids_stats = gated["show_ids"]
        _info("index_gate_hit", count=len(out), played=gate_stamp.get("played") if gate_stamp else None)
    elif gate_path and gate_stamp:
        _gate_save(gate_path, {"version": _GATE_VERSION, "stamp": gate_stamp, "read_at": read_at,
                               "events": out, "presence": presence_items, "show_ids": ep_show_ids_stats})

    event_bases = {ek.split("@", 1)[0] for ek in out.keys()}
    event_bases.update(row[TITLE_KEY] for rows in (out, presence_items) for row in rows.values() if TITLE_KEY in row)

    shadow = _shadow_load()
    if shadow:
        added = 0
        for k in list(shadow.keys()):
            if k in event_bases or k in out:
                continue
            out.setdefault(k, _minimal_from_ckey(k))
            added += 1
        if added:
            _dbg("cache_merged", source="shadow", added=added)

    bb = _bb_load()
    if bb:
        added = 0
        for k, meta in bb.items():
            if k in event_bases or k in out:
                continue
            if isinstance(meta, dict) and str(meta.get("reason", "")).startswith("presence:"):
                out.setdefault(k, _minimal_from_ckey(k))
                added += 1
        if added:
            _dbg("cache_merged", source="blackbox_presence", added=added)

    if presence_items:
        added = 0
        for k, payload in presence_items.items():
            if k in event_bases or k in out:
                continue
            out.setdefault(k, dict(payload))
            added += 1
        if added:
            _dbg("cache_merged", source="presence", added=added)

    if os.environ.get("CW_DEBUG") or os.environ.get("CW_EMBY_DEBUG"):
        try:
            cfg_libs = list(
                getattr(adapter.cfg, "history_libraries", None)
                or getattr(adapter.cfg, "libraries", None)
                or [],
            )
        except Exception:
            cfg_libs = []
        lib_counts: dict[str, int] = {}
        for ev in out.values():
            lid = ev.get("library_id") or "NONE"
            s = str(lid)
            lib_counts[s] = lib_counts.get(s, 0) + 1
        _dbg("index_fetch_counts", source="library_distribution", cfg_libs=cfg_libs, distribution=lib_counts)

    if ep_show_ids_stats["missing"]:
        _warn(
            "episode_show_ids_missing",
            missing=ep_show_ids_stats["missing"],
            resolved=ep_show_ids_stats["resolved"],
        )
    _info("index_done", count=len(out), mode="events+presence")
    return out


def title_item_ids(adapter: Any, items: Iterable[Mapping[str, Any]]) -> list[str] | None:
    http, uid = adapter.client, adapter.cfg.user_id
    scope = emby_library_scope(adapter.cfg, "history")
    priority = _merged_guid_priority(adapter)
    found: list[str] = []
    for item in items:
        typ = str(item.get("type") or "").strip().lower()
        if typ == "movie":
            rows = _direct_query_by_pairs(http, uid, all_ext_pairs(item.get("ids") or {}, priority), "Movie,Video", scope)
        elif typ == "episode" and item.get("season") is not None and item.get("episode") is not None:
            series = _direct_query_by_pairs(http, uid, all_ext_pairs(item.get("show_ids") or {}, priority), "Series", scope)
            if series is None:
                return None
            rows = []
            for show in series:
                start = 0
                while True:
                    body = get_series_episodes(http, uid, str(show["Id"]), start=start, limit=500)
                    page = body.get("Items") if isinstance(body, Mapping) else None
                    if not isinstance(page, list):
                        return None
                    rows += [row for row in page if isinstance(row, Mapping) and _episode_number_matches(row, item.get("season"), item.get("episode"))]
                    start += len(page)
                    if len(page) < 500:
                        break
        else:
            return None
        if rows is None:
            return None
        found += [iid for row in rows if (iid := str(row.get("Id") or "")) and iid not in found]
    return found


def _coerce_anime_type(item: dict[str, Any]) -> None:
    t_raw = str(item.get("type") or "").strip().lower()
    if t_raw != "anime":
        return
    # Anime can map to show or episode
    if item.get("season") not in (None, "", 0) and item.get("episode") not in (None, "", 0):
        item["type"] = "episode"
    else:
        item["type"] = "show"


def _normalize_for_write(base_item: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    base: dict[str, Any] = dict(base_item or {})
    base_ids_raw = base.get("ids")
    base_ids: dict[str, Any] = dict(base_ids_raw) if isinstance(base_ids_raw, Mapping) else {}
    has_ids = bool(base_ids) and any(v not in (None, "", 0) for v in base_ids.values())

    nm = emby_normalize(base)
    m: dict[str, Any] = dict(nm)
    for key in (
        "type",
        "title",
        "year",
        "watch_type",
        "watched_at",
        "library_id",
        "season",
        "episode",
        "series_title",
        "show_ids",
        "series_year",
    ):
        if base.get(key) not in (None, ""):
            m[key] = base[key]
    if has_ids:
        ids = dict(nm.get("ids") or {})
        for k_id, v_id in base_ids.items():
            if v_id not in (None, "", 0):
                ids[k_id] = v_id
        if ids:
            m["ids"] = ids

    _coerce_anime_type(m)
    return m, base


def _prepare_mids(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[
    dict[str, dict[str, Any]],
    list[tuple[str, str]],
    list[dict[str, Any]],
]:
    wants: dict[str, dict[str, Any]] = {}
    unresolved: list[dict[str, Any]] = []

    for it in (items or []):
        m, base = _normalize_for_write(it)
        try:
            k = canonical_key(m) or canonical_key(base)
        except Exception:
            k = None

        if not k:
            unresolved.append({"item": id_minimal(base), "key": canonical_key(base) or "", "hint": "missing_ids_for_key", "reason": "missing_ids_for_key"})
            _freeze(base, reason="missing_ids_for_key")
            continue

        wants[k] = m

    mids: list[tuple[str, str]] = []
    for k, m in wants.items():
        try:
            iid = resolve_item_id(adapter, m)
        except Exception as e:
            _dbg("resolve_miss", error=str(e))
            iid = None

        if iid:
            mids.append((k, iid))
        else:
            unresolved.append({"item": id_minimal(m), "key": k, "hint": "resolve_failed", "reason": "resolve_failed"})
            _freeze(m, reason="resolve_failed")

    return wants, mids, unresolved

# apply history
_ST_WRITTEN = "written"
_ST_ALREADY = "already_correct"
_ST_NEWER = "destination_newer"
_ST_WRITE_FAILED = "write_failed"
_ST_MISSING_DATE = "missing_watched_at"
_ST_RESOLVE_FAILED = "resolve_failed"
_ST_READBACK = "readback_mismatch"


def _set_write_meta(adapter: Any, meta: Mapping[str, Any]) -> None:
    try:
        if replaying():
            keys = [row["key"] for row in meta.get("results", []) if row.get("status") == _ST_WRITTEN]
            meta = accepted_result(dict(meta), keys)
        setattr(adapter, "_history_write_meta", dict(meta))
    except Exception:
        pass


def _result_row(key: str, status: str, *, action: str, reason: str, iid: str | None = None, req_ts: int | None = None, dst_ts: int | None = None) -> dict[str, Any]:
    row: dict[str, Any] = {"key": key, "status": status, "action": action, "reason": reason}
    if iid:
        row["provider_item_id"] = str(iid)
    if req_ts is not None:
        row["requested_at"] = _epoch_to_iso_z(req_ts)
    if dst_ts is not None:
        row["destination_at"] = _epoch_to_iso_z(dst_ts)
    return row


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    http = adapter.client
    uid = adapter.cfg.user_id
    qlim = int(_history_limit(adapter) or 25)
    delay = _history_delay_ms(adapter)

    cfg = getattr(adapter, "cfg", None)
    do_force = bool(getattr(cfg, "history_force_overwrite", False))
    do_back = bool(getattr(cfg, "history_backdate", False))
    tol = int(getattr(cfg, "history_backdate_tolerance_s", 300))
    verify = do_force or do_back

    try:
        from ._common import provider_index

        provider_index(adapter)
    except Exception:
        pass

    wants, mids, pre_unresolved = _prepare_mids(adapter, items)

    shadow = _shadow_load()
    bb = _bb_load()
    ok = 0
    stats: dict[str, int] = {
        "wrote": 0, "forced": 0, "backdated": 0, "skip_newer": 0,
        "skip_played_untimed": 0, "skip_missing_date": 0, "fail_mark": 0,
    }

    results: list[dict[str, Any]] = []
    confirmed_keys: list[str] = []
    unresolved: list[dict[str, Any]] = list(pre_unresolved)
    reason_counts: dict[str, int] = {}

    def _fail(k: str, it: Mapping[str, Any], *, hint: str, iid: str | None = None) -> None:
        unresolved.append({"item": id_minimal(it), "key": k, "hint": hint, "reason": "write_failed"})
        _freeze(it, reason="write_failed")
        results.append(_result_row(k, _ST_WRITE_FAILED, action="write", reason=hint, iid=iid))
        reason_counts["write_failed"] = reason_counts.get("write_failed", 0) + 1

    def _confirm(k: str, status: str, *, action: str, reason: str, iid: str, req_ts: int, dst_ts: int | None = None) -> None:
        confirmed_keys.append(k)
        results.append(_result_row(k, status, action=action, reason=reason, iid=iid, req_ts=req_ts, dst_ts=dst_ts))

    for u in pre_unresolved:
        reason = str(u.get("reason") or "unresolved")
        reason_counts[reason] = reason_counts.get(reason, 0) + 1
        results.append(_result_row(str(u.get("key") or ""), _ST_RESOLVE_FAILED, action="resolve", reason=reason))

    total = len(mids)
    if total:
        _info("write_start", op="add", count=total)

    review = history_states(build_index(adapter), "emby", _parse_iso_to_epoch) if replaying() else {}
    processed = 0
    for chunk in chunked(mids, qlim):
        if replaying():
            states = review
        else:
            states = {} if do_force else _dst_user_states(http, uid, [iid for _, iid in chunk])
        pending_verify: list[tuple[str, str, int]] = []
        for k, iid in chunk:
            it = wants[k]
            src_ts = _parse_iso_to_epoch(it.get("watched_at"))
            if src_ts is None:
                unresolved.append({"item": id_minimal(it), "key": k, "hint": "missing_watched_at", "reason": "missing_watched_at"})
                _freeze(it, reason="missing_watched_at")
                results.append(_result_row(k, _ST_MISSING_DATE, action="skip", reason="missing_watched_at", iid=iid))
                reason_counts["missing_watched_at"] = reason_counts.get("missing_watched_at", 0) + 1
                stats["skip_missing_date"] += 1
                continue

            src_iso = _epoch_to_iso_z(src_ts)
            played, dst_ts = states.get(iid, (False, None))

            if do_force:
                _unmark_played(http, uid, iid)
                if _mark_played(http, uid, iid, date_played_iso=src_iso):
                    ok += 1
                    shadow[k] = int(shadow.get(k, 0)) + 1
                    bb[k] = {"reason": "presence:shadow", "since": _now_iso_z()}
                    stats["wrote"] += 1
                    stats["forced"] += 1
                    _confirm(k, _ST_WRITTEN, action="write", reason="forced", iid=iid, req_ts=src_ts)
                    pending_verify.append((k, iid, src_ts))
                else:
                    _fail(k, it, hint="mark_played_failed", iid=iid)
                    stats["fail_mark"] += 1
                processed += 1
                sleep_ms(delay)
                continue

            if played and dst_ts is not None and dst_ts >= (src_ts - tol):
                shadow[k] = int(shadow.get(k, 0)) + 1
                bb[k] = {"reason": "presence:existing_newer", "since": _now_iso_z()}
                stats["skip_newer"] += 1
                status = _ST_ALREADY if abs(dst_ts - src_ts) <= tol else _ST_NEWER
                _confirm(k, status, action="skip", reason="existing_newer", iid=iid, req_ts=src_ts, dst_ts=dst_ts)
                continue

            if played and dst_ts is None:
                if _mark_played(http, uid, iid, date_played_iso=src_iso):
                    ok += 1
                    shadow[k] = int(shadow.get(k, 0)) + 1
                    bb[k] = {"reason": "presence:shadow", "since": _now_iso_z()}
                    stats["wrote"] += 1
                    stats["backdated"] += 1
                    _confirm(k, _ST_WRITTEN, action="write", reason="dated_untimed", iid=iid, req_ts=src_ts)
                    pending_verify.append((k, iid, src_ts))
                    sleep_ms(delay)
                    continue
                if do_back:
                    _unmark_played(http, uid, iid)
                    if _mark_played(http, uid, iid, date_played_iso=src_iso):
                        ok += 1
                        shadow[k] = int(shadow.get(k, 0)) + 1
                        bb[k] = {"reason": "presence:shadow", "since": _now_iso_z()}
                        stats["wrote"] += 1
                        stats["backdated"] += 1
                        _confirm(k, _ST_WRITTEN, action="write", reason="backdated", iid=iid, req_ts=src_ts)
                        pending_verify.append((k, iid, src_ts))
                        sleep_ms(delay)
                        continue
                shadow[k] = int(shadow.get(k, 0)) + 1
                bb[k] = {"reason": "presence:existing_untimed", "since": _now_iso_z()}
                stats["skip_played_untimed"] += 1
                _confirm(k, _ST_ALREADY, action="skip", reason="existing_untimed", iid=iid, req_ts=src_ts)
                continue

            if do_back and (dst_ts is None or dst_ts >= (src_ts + tol)):
                _unmark_played(http, uid, iid)
                if _mark_played(http, uid, iid, date_played_iso=src_iso):
                    ok += 1
                    shadow[k] = int(shadow.get(k, 0)) + 1
                    bb[k] = {"reason": "presence:shadow", "since": _now_iso_z()}
                    stats["wrote"] += 1
                    stats["backdated"] += 1
                    _confirm(k, _ST_WRITTEN, action="write", reason="backdated", iid=iid, req_ts=src_ts)
                    pending_verify.append((k, iid, src_ts))
                else:
                    _fail(k, it, hint="mark_played_failed", iid=iid)
                    stats["fail_mark"] += 1
                processed += 1
                sleep_ms(delay)
                continue

            if _mark_played(http, uid, iid, date_played_iso=src_iso):
                ok += 1
                shadow[k] = int(shadow.get(k, 0)) + 1
                bb[k] = {"reason": "presence:shadow", "since": _now_iso_z()}
                stats["wrote"] += 1
                _confirm(k, _ST_WRITTEN, action="write", reason="wrote", iid=iid, req_ts=src_ts)
                pending_verify.append((k, iid, src_ts))
            else:
                _fail(k, it, hint="mark_played_failed", iid=iid)
                stats["fail_mark"] += 1

            processed += 1
            if (processed % 25) == 0:
                _dbg("write_progress", op="add", done=processed, total=total, ok=ok, unresolved=len(unresolved))
            sleep_ms(delay)

        if verify and pending_verify and not replaying():
            final = _dst_user_states(http, uid, [iid for _, iid, _ in pending_verify])
            for k, iid, req_ts in pending_verify:
                played, _dst = final.get(iid, (False, None))
                if played:
                    continue
                confirmed_keys[:] = [c for c in confirmed_keys if c != k]
                results[:] = [r for r in results if not (r.get("key") == k and r.get("provider_item_id") == str(iid))]
                it = wants.get(k) or {}
                unresolved.append({"item": id_minimal(it), "key": k, "hint": "readback_not_played", "reason": "readback_mismatch"})
                _freeze(it, reason="readback_mismatch")
                results.append(_result_row(k, _ST_READBACK, action="verify", reason="not_played", iid=iid, req_ts=req_ts))
                reason_counts["readback_mismatch"] = reason_counts.get("readback_mismatch", 0) + 1
                if ok > 0:
                    ok -= 1

    _shadow_save(shadow)
    _bb_save(bb)
    if confirmed_keys:
        _thaw_if_present(confirmed_keys)
    _unres_flush()

    _set_write_meta(adapter, {
        "confirmed_keys": confirmed_keys,
        "unresolved_keys": [str(u.get("key") or "") for u in unresolved if u.get("key")],
        "results": results,
        "reason_counts": reason_counts,
    })

    _info("write_done", op="add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved), wrote=stats['wrote'], forced=stats['forced'], backdated=stats['backdated'], skip_newer=stats['skip_newer'], skip_played_untimed=stats['skip_played_untimed'], skip_missing_date=stats['skip_missing_date'], fail_mark=stats['fail_mark'])
    return ok, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    http = adapter.client
    uid = adapter.cfg.user_id
    qlim = int(_history_limit(adapter) or 25)
    delay = _history_delay_ms(adapter)
    items = list(items or [])
    force_clear = any(isinstance(it, Mapping) and bool(it.get("_cw_force_clear")) for it in items)
    wants, mids, pre_unresolved = _prepare_mids(adapter, items)
    shadow = _shadow_load()
    ok = 0

    results: list[dict[str, Any]] = []
    confirmed_keys: list[str] = []
    unresolved: list[dict[str, Any]] = list(pre_unresolved)
    reason_counts: dict[str, int] = {}
    for u in pre_unresolved:
        reason = str(u.get("reason") or "unresolved")
        reason_counts[reason] = reason_counts.get(reason, 0) + 1
        results.append(_result_row(str(u.get("key") or ""), _ST_RESOLVE_FAILED, action="resolve", reason=reason))

    for chunk in chunked(mids, qlim):
        for k, iid in chunk:
            cur = int(shadow.get(k, 0))
            nxt = 0 if force_clear else max(0, cur - 1)
            shadow[k] = nxt
            if nxt == 0:
                if _unmark_played(http, uid, iid):
                    ok += 1
                    confirmed_keys.append(k)
                    results.append(_result_row(k, _ST_WRITTEN, action="write", reason="unmarked", iid=iid))
                else:
                    unresolved.append({"item": id_minimal(wants[k]), "key": k, "hint": "unmark_played_failed", "reason": "write_failed"})
                    _freeze(wants[k], reason="write_failed")
                    results.append(_result_row(k, _ST_WRITE_FAILED, action="write", reason="unmark_played_failed", iid=iid))
                    reason_counts["write_failed"] = reason_counts.get("write_failed", 0) + 1
            else:
                confirmed_keys.append(k)
                results.append(_result_row(k, _ST_ALREADY, action="skip", reason="ref_retained", iid=iid))
            sleep_ms(delay)

    shadow = {k: v for k, v in shadow.items() if v > 0}
    _shadow_save(shadow)
    if confirmed_keys:
        _thaw_if_present(confirmed_keys)
    _unres_flush()

    _set_write_meta(adapter, {
        "confirmed_keys": confirmed_keys,
        "unresolved_keys": [str(u.get("key") or "") for u in unresolved if u.get("key")],
        "results": results,
        "reason_counts": reason_counts,
    })

    _info("write_done", op="remove", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved
