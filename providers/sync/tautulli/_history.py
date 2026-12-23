# providers/sync/tautulli/_history.py
# CrossWatch - Tautulli history reader
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from contextlib import nullcontext
from datetime import datetime, timezone
import re
from typing import Any

import requests

from cw_platform import capture_mode

from .._pagination import PageGuard
from cw_platform.run_control import raise_if_cancelled

from cw_platform.history_events import history_sync_key, minimal_history_item
from cw_platform.id_map import canonical_key, ids_from_guid

from ._common import make_logger, read_json, state_file, state_writable, write_json


_EXT_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl")
_log = make_logger("history")
_DEAD_KEYS_NAME = "tautulli_dead_keys.json"
_DEAD_KEYS_VERSION = 1


def _cfg_get(adapter: Any, key: str, default: Any = None) -> Any:
    cfg = getattr(adapter, "cfg", None) or {}
    cur: Any = cfg
    for part in str(key).split("."):
        if not isinstance(cur, Mapping):
            return default
        cur = cur.get(part)
        if cur is None:
            return default
    return cur


def _rewatches_enabled(adapter: Any) -> bool:
    cfg = getattr(adapter, "cfg", None)
    return bool(isinstance(cfg, Mapping) and cfg.get("_cw_history_rewatches"))


def _to_float(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        return float(str(v).strip())
    except (TypeError, ValueError):
        return None


def _row_is_watched(row: Mapping[str, Any], min_percent: float) -> bool:
    ws = _to_float(row.get("watched_status"))
    if ws is not None:
        return ws >= 1.0
    pc = _to_float(row.get("percent_complete"))
    if pc is not None:
        return pc >= min_percent
    return True


def _to_int(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v) if v.is_integer() else None
    s = str(v).strip()
    if not s or not s.isdigit():
        return None
    return int(s)


def _first_int(row: Mapping[str, Any], *keys: str) -> int | None:
    for key in keys:
        value = _to_int(row.get(key))
        if value is not None:
            return value
    return None


def _to_int_total(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return int(v)
    s = str(v).strip()
    if not s:
        return None
    digits = "".join(ch for ch in s if ch.isdigit())
    return int(digits) if digits else None


def _as_epoch(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        if isinstance(v, (int, float)):
            x = int(v)
            if x > 10_000_000_000:
                x = int(x / 1000)
            return x if x > 0 else None
        s = str(v).strip()
        if not s:
            return None
        if s.isdigit():
            x = int(s)
            if x > 10_000_000_000:
                x = int(x / 1000)
            return x if x > 0 else None
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if not dt.tzinfo:
            dt = dt.replace(tzinfo=timezone.utc)
        x = int(dt.timestamp())
        return x if x > 0 else None
    except Exception:
        return None


def _iso_z(epoch: int | None) -> str | None:
    if not epoch:
        return None
    try:
        return datetime.fromtimestamp(int(epoch), tz=timezone.utc).isoformat().replace("+00:00", "Z")
    except Exception:
        return None


def _watched_at(row: Mapping[str, Any]) -> str | None:
    for field in ("stopped", "date", "started", "time"):
        value = _iso_z(_as_epoch(row.get(field)))
        if value:
            return value
    return None


def _clean_guid(s: str) -> str:
    x = (s or "").strip()
    if not x:
        return ""
    return x.split("?", 1)[0].split("#", 1)[0].strip()


def _ids_from_plex_guid(s: str) -> dict[str, str]:
    g = _clean_guid(s)
    if not g:
        return {}
    out: dict[str, str] = {}
    m = re.search(r"(?:com\.plexapp\.agents\.)?imdb://(tt\d+)", g, re.IGNORECASE)
    if m:
        out["imdb"] = m.group(1)
    m = re.search(r"(?:com\.plexapp\.agents\.)?(?:themoviedb|tmdb)://(\d+)", g, re.IGNORECASE)
    if m:
        out["tmdb"] = m.group(1)
    m = re.search(r"(?:com\.plexapp\.agents\.)?thetvdb://(\d+)", g, re.IGNORECASE)
    if m:
        out["tvdb"] = m.group(1)
    return out


def _collect_guids(obj: Any) -> list[str]:
    out: list[str] = []

    def _add(v: Any) -> None:
        if not v:
            return
        if isinstance(v, str):
            s = v.strip()
            if s and s.lower() not in ("none", "null"):
                out.append(s)
        elif isinstance(v, Mapping):
            _add(v.get("id") or v.get("guid") or v.get("url"))
        elif isinstance(v, (list, tuple)):
            for it in v:
                _add(it)

    if isinstance(obj, Mapping):
        for k, v in obj.items():
            if "guid" in str(k).lower():
                _add(v)
    return out


def _is_live(row: Mapping[str, Any]) -> bool:
    return _to_int(row.get("live")) == 1 or str(row.get("guid") or "").lower().startswith("tv.plex.xmltv://")


def _plex_token(adapter: Any) -> str:
    block = _cfg_get(adapter, "plex", {})
    if not isinstance(block, Mapping):
        return ""
    instances = block.get("instances")
    blocks = [block, *(instances.values() if isinstance(instances, Mapping) else ())]
    for b in blocks:
        if isinstance(b, Mapping):
            token = str(b.get("account_token") or b.get("token") or "").strip()
            if token:
                return token
    return ""


class _PlexGuids:
    def __init__(self, token: str) -> None:
        self.token = token
        self.off = not token
        self.lookups = 0
        self._resolve: Any = None
        self._warned = False

    def ids(self, kind: str, guid: Any) -> dict[str, str]:
        g = _clean_guid(str(guid or ""))
        if not g.lower().startswith("plex://"):
            return {}
        if not self.token and not self._warned:
            self._warned = True
            _log("plex_lookup_off", level="warn", reason="no_plex_account")
        if self.off:
            return {}
        from providers.sync.plex import _common as plex_common, _recovery as plex_recovery

        capture = capture_mode.capture("PLEX", feature="history") if capture_mode.active("TAUTULLI") else nullcontext()
        with capture, plex_common.isolated_plex_context():
            plex_common.configure_plex_context(baseurl=None, token=self.token, account_token=self.token)
            try:
                if self._resolve is None:
                    self._resolve = plex_recovery.guid_resolver(self.token)
                self.lookups += 1
                return dict(self._resolve(kind, g))
            except PermissionError:
                self.off = True
                _log("plex_lookup_off", level="warn", reason="token_rejected")
                return {}
            except requests.RequestException as e:
                _log("plex_lookup_failed", level="warn", error=type(e).__name__)
                raise RuntimeError("tautulli_history_plex_lookup_failed") from e


def _load_dead_keys() -> tuple[set[str], set[str]]:
    data = read_json(state_file(_DEAD_KEYS_NAME))
    if data.get("version") != _DEAD_KEYS_VERSION:
        return set(), set()

    def _keys(name: str) -> set[str]:
        raw = data.get(name)
        return {str(k) for k in raw if k} if isinstance(raw, list) else set()

    return _keys("keys"), _keys("pending")


def _plex_connected(client: Any) -> bool:
    try:
        data = client.call("server_status")
    except Exception as e:
        _log("server_status_failed", level="warn", error=str(e))
        return False
    return bool(isinstance(data, Mapping) and data.get("connected"))


def _has_any_ids(ids: Mapping[str, str], show_ids: Mapping[str, str]) -> bool:
    if any(ids.get(k) for k in _EXT_ID_KEYS):
        return True
    if any(show_ids.get(k) for k in _EXT_ID_KEYS):
        return True
    return bool(ids.get("plex") or show_ids.get("plex"))


def _has_ext_ids(ids: Mapping[str, str]) -> bool:
    return any(ids.get(k) for k in _EXT_ID_KEYS)


def _merge_ids(dst: dict[str, str], src: Mapping[str, str]) -> None:
    for k, v in (src or {}).items():
        if v and not dst.get(k):
            dst[k] = str(v)


def _first_text(*vals: Any) -> str | None:
    for v in vals:
        if v is None:
            continue
        s = str(v).strip()
        if s and s.lower() not in ("none", "null"):
            return s
    return None


def _series_title(row: Mapping[str, Any], meta: Mapping[str, Any] | None, show_meta: Mapping[str, Any] | None) -> str | None:
    m = meta if isinstance(meta, Mapping) else {}
    sm = show_meta if isinstance(show_meta, Mapping) else {}
    return _first_text(
        row.get("grandparent_title"),
        row.get("grandparentTitle"),
        row.get("grandparent_name"),
        row.get("grandparentName"),
        m.get("grandparent_title"),
        m.get("grandparentTitle"),
        m.get("grandparent_name"),
        m.get("grandparentName"),
        sm.get("title"),
        sm.get("original_title"),
        sm.get("grandparent_title"),
        sm.get("grandparentTitle"),
    )


def _row_ids(row: Mapping[str, Any]) -> tuple[dict[str, str], dict[str, str]]:
    ids: dict[str, str] = {}
    show_ids: dict[str, str] = {}

    rk = row.get("rating_key") or row.get("ratingKey")
    if rk:
        ids["plex"] = str(rk)

    gp_rk = row.get("grandparent_rating_key") or row.get("grandparentRatingKey")
    if gp_rk:
        show_ids["plex"] = str(gp_rk)

    for g in _collect_guids(row):
        gg = _clean_guid(g)
        if gg.lower().startswith("plex://") and "guid" not in ids:
            ids["guid"] = gg
        try:
            ids.update(ids_from_guid(gg))
        except Exception:
            pass
        ids.update(_ids_from_plex_guid(gg))

    for g in _collect_guids({k: row.get(k) for k in ("grandparent_guid", "grandparent_guids") if row.get(k)}):
        gg = _clean_guid(g)
        if gg.lower().startswith("plex://") and "guid" not in show_ids:
            show_ids["guid"] = gg
        try:
            show_ids.update(ids_from_guid(gg))
        except Exception:
            pass
        show_ids.update(_ids_from_plex_guid(gg))

    for k in _EXT_ID_KEYS:
        if k in ids and k not in show_ids:
            show_ids[k] = ids[k]

    return {k: v for k, v in ids.items() if v}, {k: v for k, v in show_ids.items() if v}


def _own_ids(row: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    rk = row.get("rating_key") or row.get("ratingKey")
    if rk:
        out["plex"] = str(rk)
    guid = _clean_guid(str(row.get("guid") or ""))
    if guid.lower().startswith("plex://"):
        out["guid"] = guid
    for g in _collect_guids({"guids": row.get("guids")}):
        gg = _clean_guid(g)
        try:
            found = dict(ids_from_guid(gg))
        except Exception:
            found = {}
        found.update(_ids_from_plex_guid(gg))
        for k, v in found.items():
            if k in _EXT_ID_KEYS and v and k not in out:
                out[k] = str(v)
    return out


def _episode_ids(own: Mapping[str, str], show_ids: Mapping[str, str]) -> dict[str, str]:
    return {k: v for k, v in own.items() if v and not (k in _EXT_ID_KEYS and show_ids.get(k) == v)}


def build_index(adapter: Any, *, per_page: int = 100) -> dict[str, dict[str, Any]]:
    client = getattr(adapter, "client", None)
    if not client:
        return {}

    user_id = str(_cfg_get(adapter, "tautulli.history.user_id", "") or "").strip()
    cfg_per_page = max(1, min(500, int(per_page)))
    watched_only = bool(_cfg_get(adapter, "tautulli.history.watched_only", True))
    min_percent = _to_float(_cfg_get(adapter, "tautulli.history.min_percent", 90))
    if min_percent is None:
        min_percent = 90.0

    _log(
        "index_fetch_counts",
        per_page=cfg_per_page,
        has_user_id=bool(user_id),
        watched_only=watched_only,
        min_percent=min_percent,
    )

    out: dict[str, dict[str, Any]] = {}
    meta_cache: dict[str, Mapping[str, Any] | None] = {}
    start = 0
    pages = 0
    guard = PageGuard(RuntimeError, "tautulli_history_repeated_page")

    rows_seen = 0
    rows_kept = 0
    skipped_type = 0
    skipped_partial = 0
    skipped_no_time = 0
    skipped_no_ids = 0
    skipped_live = 0
    event_mode = _rewatches_enabled(adapter)
    plex = _PlexGuids(_plex_token(adapter))
    dead_keys, dead_pending = _load_dead_keys()
    dead_seen: set[str] = set()
    unavailable: set[str] = set()

    def _get_meta(rating_key: str) -> Mapping[str, Any] | None:
        rk = str(rating_key or "").strip()
        if not rk:
            return None
        if rk in meta_cache:
            return meta_cache[rk]
        if rk in dead_keys:
            dead_seen.add(rk)
            meta_cache[rk] = None
            return None
        try:
            meta = client.call("get_metadata", rating_key=rk)
        except Exception as e:
            _log("http_failed", rating_key=rk, op="get_metadata", error=str(e))
            raise
        if meta is None:
            unavailable.add(rk)
        meta_cache[rk] = meta if isinstance(meta, Mapping) and meta else None
        return meta_cache[rk]

    while True:
        raise_if_cancelled()
        pages += 1

        params: dict[str, Any] = {
            "start": start,
            "length": cfg_per_page,
            "order_column": "date",
            "order_dir": "desc",
            "grouping": 1,
            "include_activity": 0,
        }
        if user_id:
            params["user_id"] = user_id

        payload = client.call("get_history", **params) or {}
        rows: list[dict[str, Any]] = []
        total: Any = None

        if isinstance(payload, Mapping):
            if isinstance(payload.get("data"), list):
                rows = list(payload.get("data") or [])
                total = payload.get("recordsFiltered") or payload.get("recordsTotal")
            elif isinstance(payload.get("data"), Mapping):
                blk = payload.get("data") or {}
                if isinstance(blk.get("data"), list):
                    rows = list(blk.get("data") or [])
                total = blk.get("recordsFiltered") or blk.get("recordsTotal")

        if not rows:
            total_i = _to_int_total(total)
            if total_i is not None and start < total_i:
                _log("index_reconcile", level="warn", reason="incomplete_read", start=start, total=total_i)
                raise RuntimeError(f"tautulli_history_incomplete_read:{start}/{total_i}")
            break

        guard.check(rows)

        _log("index_fetch_counts", start=start, page=pages, batch=len(rows), total=_to_int_total(total))

        for row in rows:
            if not isinstance(row, Mapping):
                continue
            rows_seen += 1

            mtype = (row.get("media_type") or row.get("mediaType") or "").lower()
            if mtype not in ("movie", "episode"):
                skipped_type += 1
                continue

            if _is_live(row):
                skipped_live += 1
                continue

            if watched_only and not _row_is_watched(row, min_percent):
                skipped_partial += 1
                continue

            watched_at = _watched_at(row)
            if not watched_at:
                skipped_no_time += 1
                continue

            ids, show_ids = _row_ids(row)
            own_ids = _own_ids(row) if mtype == "episode" else {}
            ep_meta: Mapping[str, Any] | None = None
            show_meta: Mapping[str, Any] | None = None
            if not _has_any_ids(ids, show_ids):
                skipped_no_ids += 1
                continue

            season_i = episode_i = None
            if mtype == "episode":
                season_i = _first_int(row, "parent_media_index", "season")
                episode_i = _first_int(row, "media_index", "episode")
                if season_i is None or episode_i is None:
                    continue

            if ids.get("plex") and (not _has_ext_ids(ids) or (mtype == "episode" and not _has_ext_ids(show_ids))):
                meta = _get_meta(ids["plex"])
                if isinstance(meta, Mapping):
                    ep_meta = meta
                    m_ids, m_show_ids = _row_ids(meta)
                    _merge_ids(ids, m_ids)
                    _merge_ids(show_ids, m_show_ids)
                    if mtype == "episode":
                        _merge_ids(own_ids, _own_ids(meta))

            if mtype == "episode" and show_ids.get("plex") and not _has_ext_ids(show_ids):
                show_meta = _get_meta(show_ids["plex"])
                if isinstance(show_meta, Mapping):
                    sm_ids, sm_show_ids = _row_ids(show_meta)
                    _merge_ids(show_ids, sm_ids)
                    _merge_ids(show_ids, sm_show_ids)

            if mtype == "movie" and not _has_ext_ids(ids):
                _merge_ids(ids, plex.ids("movie", ids.get("guid")))
            elif mtype == "episode" and not _has_ext_ids(show_ids):
                found = plex.ids("episode", ids.get("guid"))
                if not found:
                    found = plex.ids("show", show_ids.get("guid"))
                _merge_ids(show_ids, found)

            if not _has_ext_ids(ids if mtype == "movie" else show_ids):
                skipped_no_ids += 1
                continue

            if mtype == "movie":
                item: dict[str, Any] = {
                    "type": "movie",
                    "title": row.get("title") or row.get("full_title"),
                    "year": row.get("year"),
                    "ids": ids,
                    "watched_at": watched_at,
                }
            else:
                item = {
                    "type": "episode",
                    "ids": _episode_ids(own_ids, show_ids),
                    "title": row.get("title") or row.get("full_title"),
                    "year": row.get("year"),
                    "season": season_i,
                    "episode": episode_i,
                    "watched_at": watched_at,
                }
                st = _series_title(row, ep_meta, show_meta)
                if st:
                    item["series_title"] = st
                if _has_ext_ids(show_ids):
                    item["show_ids"] = show_ids

            if event_mode:
                key = history_sync_key(item, event_mode=True)
                if key and key in out:
                    event_id = str(row.get("row_id") or row.get("reference_id") or row.get("id") or rows_seen).strip()
                    key = f"{key}~tt{event_id or rows_seen}"
                if key:
                    out[key] = minimal_history_item(item, key, event_mode=True)
                    rows_kept += 1
                continue

            ck = canonical_key(item)
            if ck and (ck not in out or watched_at > out[ck]["watched_at"]):
                if ck not in out:
                    rows_kept += 1
                out[ck] = item

        start += cfg_per_page
        total_i = _to_int_total(total)
        if total_i is not None and start >= total_i:
            break
        if len(rows) < cfg_per_page:
            break

    keep_dead = set(dead_seen)
    keep_pending = unavailable & dead_pending
    if unavailable and state_writable() and _plex_connected(client):
        keep_dead |= unavailable & dead_pending
        keep_pending = unavailable - dead_pending
    if keep_dead != dead_keys or keep_pending != dead_pending:
        write_json(state_file(_DEAD_KEYS_NAME), {
            "version": _DEAD_KEYS_VERSION, "keys": sorted(keep_dead), "pending": sorted(keep_pending),
        })

    _log(
        "index_done",
        level="info",
        count=len(out),
        pages=pages,
        rows_seen=rows_seen,
        rows_kept=rows_kept,
        skipped_type=skipped_type,
        skipped_partial=skipped_partial,
        skipped_no_time=skipped_no_time,
        skipped_no_ids=skipped_no_ids,
        skipped_live=skipped_live,
        meta_cache=len(meta_cache),
        dead_keys=len(keep_dead),
        dead_pending=len(keep_pending),
        plex_lookups=plex.lookups,
    )
    return out


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    _ = (adapter, items, dry_run)
    _log("write_skipped", level="info", op="add", reason="read_only")
    return {"ok": True, "count": 0, "unresolved": [], "reason": "read_only"}


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    _ = (adapter, items, dry_run)
    _log("write_skipped", level="info", op="remove", reason="read_only")
    return {"ok": True, "count": 0, "unresolved": [], "reason": "read_only"}
