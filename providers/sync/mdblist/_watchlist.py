# /providers/sync/mdblist/_watchlist.py
# MDBList watchlist sync module (activity-gated)
# Copyright (c) 2025-2026 CrossWatch / Cenodude

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Iterable, Mapping

from cw_platform.anime_mapping.service import mapped_or_default_media_type
from cw_platform.id_map import canonical_key, migrate_media_key, minimal as id_minimal

from .._log import log as cw_log
from .._mod_common import request_with_retries
from ._common import (
    require_page,
    CursorPager,
    MDBListFetchError,
    _pair_scope,
    _is_capture_mode,
    as_epoch,
    cfg_bool,
    cfg_int,
    cfg_section,
    get_watermark,
    has_auth,
    iso_ok,
    iso_z,
    mdblist_request,
    now_iso,
    read_json,
    save_watermark,
    state_file,
    write_json,
)

BASE = "https://api.mdblist.com"
URL_LIST = f"{BASE}/watchlist/items"
URL_MODIFY = f"{BASE}/watchlist/items/{{action}}"
URL_LAST_ACTIVITIES = f"{BASE}/sync/last_activities"


def _dbg(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "watchlist", "debug", msg, **fields)


def _info(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "watchlist", "info", msg, **fields)


def _warn(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "watchlist", "warn", msg, **fields)


def _log(msg: str, **fields: Any) -> None:
    # Back-compat alias; treat as debug.
    _dbg(msg, **fields)


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    try:
        s = str(value).strip()
        if not s:
            return None
        return int(s)
    except Exception:
        return None


def _as_str(value: Any) -> str | None:
    if value is None:
        return None
    s = str(value).strip()
    return s or None


def _shadow_path() -> Path:
    return state_file("mdblist_watchlist.shadow.json")


def _unresolved_path() -> Path:
    return state_file("mdblist_watchlist.unresolved.json")


_cfg = cfg_section
_cfg_int = cfg_int
_cfg_bool = cfg_bool
_iso_ok = iso_ok
_iso_z = iso_z
_as_epoch = as_epoch
_now_iso = now_iso


def _shadow_load() -> dict[str, Any]:
    p = _shadow_path()
    doc = read_json(p)
    if not isinstance(doc, dict):
        return {"ts": 0, "items": {}}
    doc.setdefault("ts", 0)
    items = doc.get("items")
    if not isinstance(items, dict):
        doc["items"] = {}
        return doc

    migrated: dict[str, Any] = {}
    changed = False
    for k, v in items.items():
        if not isinstance(v, Mapping):
            changed = True
            continue
        it = dict(v)
        nk = _key_of(it)
        if nk != str(k):
            changed = True
        migrated[nk] = it

    if changed:
        doc["items"] = migrated
        write_json(p, doc)
    return doc


def _shadow_save(items: Mapping[str, Any]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    p = _shadow_path()
    try:
        tmp = p.with_name(f"{p.name}.tmp")
        tmp.write_text(json.dumps({"ts": int(time.time()), "items": dict(items)}, ensure_ascii=False), "utf-8")
        os.replace(tmp, p)
    except Exception:
        pass


def _shadow_bust() -> None:
    p = _shadow_path()
    try:
        if p.exists():
            p.unlink()
            _dbg("cache_invalidated", cache="shadow", reason="write_applied")
    except Exception:
        pass


def _fetch_last_activities(adapter: Any, *, apikey: str, timeout: float, retries: int) -> dict[str, Any] | None:
    client = getattr(adapter, "client", None)
    if client and hasattr(client, "last_activities"):
        try:
            data = client.last_activities()
            if isinstance(data, Mapping) and "error" not in data and "status" not in data:
                return dict(data)
        except Exception:
            pass
        return None
    try:
        r = mdblist_request(
            adapter,
            "GET",
            URL_LAST_ACTIVITIES,
            params={"apikey": apikey},
            timeout=timeout,
            max_retries=retries,
        )
        if 200 <= r.status_code < 300:
            data = r.json() if (r.text or "").strip() else {}
            return dict(data) if isinstance(data, Mapping) else None
    except Exception:
        return None
    return None


def _load_unresolved() -> dict[str, Any]:
    p = _unresolved_path()
    doc = read_json(p)
    if not isinstance(doc, dict):
        return {}
    out: dict[str, Any] = {}
    for key, record in doc.items():
        item = record.get("item") if isinstance(record, Mapping) else None
        current = migrate_media_key(str(key), item) if isinstance(item, Mapping) else str(key)
        if current not in out or current == str(key):
            out[current] = record
    return out


def _save_unresolved(data: Mapping[str, Any]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    p = _unresolved_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f"{p.name}.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True), "utf-8")
        os.replace(tmp, p)
    except Exception as e:
        _warn("cache_save_failed", cache="unresolved", op="save", error=str(e))


def _key_of(obj: Mapping[str, Any]) -> str:
    ids_src = obj.get("ids")
    ids = dict(ids_src) if isinstance(ids_src, Mapping) else dict(obj)
    tmdb_i = _as_int(ids.get("tmdb") or ids.get("tmdb_id") or ids.get("id"))
    if tmdb_i is not None:
        return canonical_key({"type": obj.get("type"), "ids": {"tmdb": tmdb_i}})
    imdb = _as_str(ids.get("imdb") or ids.get("imdb_id"))
    if imdb:
        return f"imdb:{imdb}"
    tvdb_i = _as_int(ids.get("tvdb") or ids.get("tvdb_id"))
    if tvdb_i is not None:
        return f"tvdb:{tvdb_i}"
    mdblist_id = _as_str(ids.get("mdblist") or ids.get("mdblist_id"))
    if mdblist_id:
        return f"mdblist:{mdblist_id}"
    title = _as_str(obj.get("title"))
    year_i = _as_int(obj.get("year"))
    if title and year_i is not None:
        return f"title:{title}|year:{year_i}"
    return f"obj:{hash(json.dumps(obj, sort_keys=True)) & 0xffffffff}"


def _freeze_item(
    item: Mapping[str, Any],
    *,
    action: str,
    reasons: list[str],
    details: Mapping[str, Any] | None = None,
) -> None:
    minimal = id_minimal(item)
    key = _key_of(minimal)
    data = _load_unresolved()
    entry = data.get(key) or {"feature": "watchlist", "action": action, "first_seen": _now_iso(), "attempts": 0}
    entry.update({"item": minimal, "last_attempt": _now_iso()})
    rset = set(entry.get("reasons", [])) | set(reasons or [])
    entry["reasons"] = sorted(rset)
    if details:
        old_details = entry.get("details") or {}
        entry["details"] = {**old_details, **details}
    entry["attempts"] = int(entry.get("attempts", 0)) + 1
    data[key] = entry
    _save_unresolved(data)


def _unfreeze_keys_if_present(keys: Iterable[str]) -> None:
    data = _load_unresolved()
    changed = False
    for key in list(keys or []):
        if key in data:
            del data[key]
            changed = True
    if changed:
        _save_unresolved(data)


def _ids_for_mdblist(item: Mapping[str, Any]) -> dict[str, Any]:
    ids_src = item.get("ids")
    ids_raw = dict(ids_src) if isinstance(ids_src, Mapping) else {}
    if not ids_raw:
        ids_raw = {
            "imdb": item.get("imdb") or item.get("imdb_id"),
            "tmdb": item.get("tmdb") or item.get("tmdb_id"),
            "tvdb": item.get("tvdb") or item.get("tvdb_id"),
            "trakt": item.get("trakt") or item.get("trakt_id"),
            "mdblist": item.get("mdblist") or item.get("mdblist_id"),
            "kitsu": item.get("kitsu") or item.get("kitsu_id"),
        }

    typ = mapped_or_default_media_type(item)
    if not typ:
        typ = str(item.get("type") or item.get("mediatype") or "").strip().lower()
    if typ.endswith("s") and typ in ("movies", "shows"):
        typ = typ[:-1]
    if typ not in ("movie", "show"):
        typ = "movie"

    allowed = {"imdb", "tmdb", "trakt", "mdblist"}
    if typ == "movie":
        allowed.update({"tvdb", "kitsu"})
    else:
        allowed.add("tvdb")

    out: dict[str, Any] = {}
    imdb_val = _as_str(ids_raw.get("imdb")) if "imdb" in allowed else None
    if imdb_val:
        out["imdb"] = imdb_val
    mdblist_val = _as_str(ids_raw.get("mdblist")) if "mdblist" in allowed else None
    if mdblist_val:
        out["mdblist"] = mdblist_val
    for key in ("tmdb", "tvdb", "trakt", "kitsu"):
        if key not in allowed:
            continue
        ident = _as_int(ids_raw.get(key))
        if ident is not None:
            out[key] = ident
    return out


def _pick_kind_from_row(row: Mapping[str, Any]) -> str:
    t = str(row.get("mediatype") or row.get("type") or "").strip().lower()
    if t in ("show", "tv", "series", "shows"):
        return "show"
    if t in ("movie", "movies", "film", "films"):
        return "movie"
    if row.get("first_air_date") or row.get("first_air_year"):
        return "show"
    if row.get("release_date") or row.get("release_year"):
        return "movie"
    if row.get("tvdb_id") not in (None, ""):
        return "show"
    ids = row.get("ids")
    if isinstance(ids, Mapping):
        if ids.get("tvdb") not in (None, ""):
            return "show"
    return "movie"


def _to_minimal(row: Mapping[str, Any]) -> dict[str, Any]:
    ids_src = row.get("ids")
    ids_block: Mapping[str, Any] = ids_src if isinstance(ids_src, Mapping) else {}
    imdb_val = ids_block.get("imdb") or row.get("imdb_id") or row.get("imdb")
    tvdb_val = ids_block.get("tvdb") or row.get("tvdb_id") or row.get("tvdb")
    tmdb_val = ids_block.get("tmdb") or row.get("tmdb_id") or row.get("tmdb") or row.get("id")
    trakt_val = ids_block.get("trakt") or row.get("trakt_id") or row.get("trakt")
    mdblist_val = ids_block.get("mdblist") or row.get("mdblist_id") or row.get("mdblist")

    ids: dict[str, Any] = {}
    imdb_s = _as_str(imdb_val)
    if imdb_s:
        ids["imdb"] = imdb_s
    tmdb_i = _as_int(tmdb_val)
    if tmdb_i is not None:
        ids["tmdb"] = str(tmdb_i)
    tvdb_i = _as_int(tvdb_val)
    if tvdb_i is not None:
        ids["tvdb"] = str(tvdb_i)
    trakt_i = _as_int(trakt_val)
    if trakt_i is not None:
        ids["trakt"] = str(trakt_i)
    mdblist_s = _as_str(mdblist_val)
    if mdblist_s:
        ids["mdblist"] = mdblist_s

    typ = _pick_kind_from_row(row)
    title = str(row.get("title") or row.get("name") or row.get("original_title") or row.get("original_name") or "").strip()
    year = row.get("year") or row.get("release_year") or (int(str(row.get("release_date"))[:4]) if row.get("release_date") else None) or row.get("first_air_year") or (int(str(row.get("first_air_date"))[:4]) if row.get("first_air_date") else None)

    minimal: dict[str, Any] = {"type": typ, "ids": ids}
    if title:
        minimal["title"] = title
    year_i = _as_int(year)
    if year_i is not None:
        minimal["year"] = year_i
    return minimal


def _parse_rows_and_total(data: Any) -> tuple[list[Mapping[str, Any]], int | None]:
    if isinstance(data, dict):
        total: int | None = None
        for key in ("total_items", "total", "count", "items_total"):
            v = _as_int(data.get(key))
            if v is not None and v > 0:
                total = v
                break
        if total is None:
            pag = data.get("pagination")
            if isinstance(pag, Mapping):
                tm = _as_int(pag.get("total_movies"))
                ts = _as_int(pag.get("total_shows"))
                if tm is not None and ts is not None:
                    total = tm + ts
                elif tm is not None:
                    total = tm
                elif ts is not None:
                    total = ts
        rows_any: Any
        if "movies" in data or "shows" in data:
            rows_any = list(data.get("movies", []) or []) + list(data.get("shows", []) or [])
        else:
            rows_any = (data.get("results") or data.get("items") or []) or []
        rows = [x for x in rows_any if isinstance(x, Mapping)] if isinstance(rows_any, list) else []
        return rows, total
    if isinstance(data, list):
        rows = [x for x in data if isinstance(x, Mapping)]
        return rows, None
    return [], None


def _peek_live(adapter: Any, apikey: str, timeout: float, retries: int) -> tuple[str | None, int | None]:
    try:
        r = mdblist_request(
            adapter,
            "GET",
            URL_LIST,
            params={"apikey": apikey, "limit": 1, "unified": "true"},
            timeout=timeout,
            max_retries=retries,
        )
        if r.status_code != 200:
            _warn("http_failed", op="peek", method="GET", url=URL_LIST, status=r.status_code)
            return None, None
        rows, total = _parse_rows_and_total(r.json() if (r.text or "").strip() else {})
        if rows:
            key = _key_of(_to_minimal(rows[0]))
            return key, total
        return None, total
    except Exception as e:
        _warn("http_failed", op="peek", method="GET", url=URL_LIST, error=str(e))
        return None, None


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    cfg = _cfg(adapter)
    ttl_h = _cfg_int(cfg, "watchlist_shadow_ttl_hours", 24)
    validate_shadow = _cfg_bool(cfg, "watchlist_shadow_validate", False)
    limit = max(1, min(_cfg_int(cfg, "watchlist_page_size", 1000), 1000))

    apikey = _as_str(cfg.get("api_key")) or ""
    shadow = _shadow_load()
    cached: dict[str, dict[str, Any]] = dict(shadow.get("items") or {})
    if not has_auth(cfg):
        if cached:
            _dbg("index_cache_hit", source="shadow", reason="missing_auth", count=len(cached))
            _info("index_done", count=len(cached), source="shadow")
        else:
            _dbg("index_reconcile", reason="missing_auth", strategy="empty")
            _info("index_done", count=0, source="empty")
        return cached

    timeout = adapter.cfg.timeout
    retries = adapter.cfg.max_retries

    acts = _fetch_last_activities(adapter, apikey=apikey, timeout=timeout, retries=retries) or {}
    acts_ts_raw = acts.get("watchlisted_at") if isinstance(acts, Mapping) else None
    acts_ts = _iso_z(acts_ts_raw) if _iso_ok(acts_ts_raw) else None

    wm = get_watermark("watchlist")
    if acts_ts and wm:
        a = _as_epoch(acts_ts) or 0
        b = _as_epoch(wm) or 0
        if a <= b:
            if cached:
                _dbg("index_cache_hit", source="shadow", reason="activities_unchanged", watchlisted_at=acts_ts, watermark=wm, count=len(cached))
                _info("index_done", count=len(cached), source="shadow")
                return cached
            _dbg("index_reconcile", reason="activities_unchanged_cache_miss", strategy="full", watchlisted_at=acts_ts, watermark=wm)

    if acts_ts and (not wm) and cached:
        save_watermark("watchlist", acts_ts)
        save_watermark("watchlist_removed", acts_ts)
        _dbg("index_cache_hit", source="shadow", reason="baseline_watermark_set", watermark=acts_ts, count=len(cached))
        _info("index_done", count=len(cached), source="shadow")
        return cached

    if acts_ts:
        _dbg("index_reconcile", reason="activities_changed", strategy="full", watchlisted_at=acts_ts, watermark=wm or "-")
    else:
        if ttl_h > 0 and shadow.get("ts") and cached:
            age = int(time.time()) - int(shadow.get("ts", 0))
            if age <= ttl_h * 3600:
                stale = False
                if validate_shadow:
                    k0, total_live = _peek_live(adapter, apikey, timeout, retries)
                    cached_count = len(cached)
                    if total_live is not None and int(total_live) != cached_count:
                        stale = True
                        _dbg("index_reconcile", reason="shadow_invalid_total_mismatch", strategy="full", live_total=total_live, cached=cached_count)
                    elif k0 and (k0 not in cached):
                        stale = True
                        _dbg("index_reconcile", reason="shadow_invalid_first_item_missing", strategy="full")
                if not stale:
                    _dbg("index_cache_hit", source="shadow", reason="ttl_valid", age_s=age, count=len(cached))
                    _info("index_done", count=len(cached), source="shadow")
                    return cached

    prog_factory = getattr(adapter, "progress_factory", None)
    prog: Any = prog_factory("watchlist") if callable(prog_factory) else None

    sess = adapter.client.session
    collected: dict[str, dict[str, Any]] = {}
    pager = CursorPager(limit)
    total_tick = 0

    while True:
        params = {"apikey": apikey, **pager.params(), "unified": "true"}
        r = mdblist_request(adapter, "GET", URL_LIST, params=params, timeout=timeout, max_retries=retries)
        if r.status_code != 200:
            _warn("http_failed", op="index", method="GET", url=URL_LIST, status=r.status_code, page=pager.pages + 1)
            raise MDBListFetchError("MDBList watchlist read failed")
        data = r.json() if (r.text or "").strip() else {}
        require_page(data, "watchlist")
        more = pager.advance(data, r)
        rows, _ = _parse_rows_and_total(data)
        for row in rows:
            minimal = _to_minimal(row)
            collected[_key_of(minimal)] = minimal
        batch_len = len(rows)
        total_tick += batch_len
        if prog:
            try:
                prog.tick(total_tick, total=total_tick)
            except Exception:
                pass
        if not more:
            break

    if collected:
        _shadow_save(collected)
        _unfreeze_keys_if_present(collected.keys())

    if acts_ts:
        save_watermark("watchlist", acts_ts)
        save_watermark("watchlist_removed", acts_ts)

    if prog:
        try:
            total = len(collected)
            prog.tick(total, total=total)
        except Exception:
            pass

    _info("index_done", count=len(collected), source="current")
    return collected


def _chunk(seq: list[Any], n: int) -> Iterable[list[Any]]:
    n = max(1, int(n))
    for i in range(0, len(seq), n):
        yield seq[i : i + n]


def _batch_payload(items: Iterable[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    frozen = _load_unresolved()
    frozen_keys = set(frozen.keys())
    for item in items or []:
        minimal_item = id_minimal(item)
        if _key_of(minimal_item) in frozen_keys:
            rejected.append({"item": minimal_item, "hint": "frozen_unresolved"})
            continue
        ids = _ids_for_mdblist(item)
        if not ids:
            rejected.append({"item": minimal_item, "hint": "missing_ids"})
            continue
        if not any(ids.get(k) not in (None, "") for k in ("imdb", "tmdb", "trakt", "tvdb", "kitsu", "mdblist")):
            rejected.append({"item": minimal_item, "hint": "missing_supported_ids"})
            continue
        kind = "show" if mapped_or_default_media_type(item) == "show" else "movie"
        accepted.append({"type": kind, "ids": ids})
    return accepted, rejected


def _payload_from_accepted(accepted_slice: list[dict[str, Any]]) -> dict[str, Any]:
    movies: list[dict[str, Any]] = []
    shows: list[dict[str, Any]] = []
    for x in accepted_slice:
        ids = dict(x.get("ids") or {})
        if x["type"] == "movie":
            entry: dict[str, Any] = {}
            imdb = ids.get("imdb")
            tmdb = ids.get("tmdb")
            mdblist = ids.get("mdblist")
            tvdb = ids.get("tvdb")
            if imdb is not None:
                entry["imdb"] = imdb
            if tmdb is not None:
                entry["tmdb"] = tmdb
            if mdblist is not None:
                entry["mdblist"] = mdblist
            if not entry and tvdb is not None:
                entry["tvdb"] = tvdb
            if entry:
                movies.append(entry)
            continue

        entry = {"imdb": ids.get("imdb"), "tmdb": ids.get("tmdb"), "mdblist": ids.get("mdblist")}
        shows.append(entry)
    movies = [{k: v for k, v in d.items() if v is not None} for d in movies]
    shows = [{k: v for k, v in d.items() if v is not None} for d in shows]
    movies = [d for d in movies if d]
    shows = [d for d in shows if d]
    payload: dict[str, Any] = {}
    if movies:
        payload["movies"] = movies
    if shows:
        payload["shows"] = shows
    return payload


def _freeze_not_found(not_found: Any, *, action: str, unresolved: list[dict[str, Any]], add_details: bool) -> None:
    nf: Mapping[str, Any] = not_found if isinstance(not_found, Mapping) else {}
    for bucket in ("movies", "shows"):
        value = nf.get(bucket)
        if not isinstance(value, list):
            continue
        for obj in value:
            ids = {k: v for k, v in dict(obj or {}).items() if k in ("tmdb", "imdb", "tvdb")}
            typ = "movie" if bucket == "movies" else "show"
            minimal = id_minimal({"type": typ, "ids": ids})
            unresolved.append({"item": minimal, "hint": "not_found"})
            details = {"ids": ids} if add_details else None
            _freeze_item(minimal, action=action, reasons=[f"{action}:not-found"], details=details)


def _count_bucket(value: Any) -> int:
    if isinstance(value, list):
        return len(value)
    count = _as_int(value)
    return int(count or 0)


def _not_found_total(not_found: Any) -> int:
    if not isinstance(not_found, Mapping):
        return _count_bucket(not_found)
    total = 0
    for bucket in ("movies", "shows", "seasons", "episodes"):
        total += _count_bucket(not_found.get(bucket))
    return total


def _write(adapter: Any, action: str, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    cfg = _cfg(adapter)
    apikey = _as_str(cfg.get("api_key")) or ""
    items_list = list(items or [])
    if not has_auth(cfg):
        unresolved = [{"item": id_minimal(it), "hint": "missing_auth"} for it in items_list]
        _info("write_skipped", op=action, reason="missing_auth", unresolved=len(unresolved))
        return 0, unresolved

    batch = _cfg_int(cfg, "watchlist_batch_size", 100)
    freeze_details = _cfg_bool(cfg, "watchlist_freeze_details", True)

    sess = adapter.client.session
    accepted, unresolved = _batch_payload(items_list)
    if not accepted:
        _info("write_skipped", op=action, reason="empty_payload", unresolved=len(unresolved))
        return 0, unresolved

    ok = 0
    for sl in _chunk(accepted, batch):
        payload = _payload_from_accepted(sl)
        if not payload:
            for x in sl:
                minimal = id_minimal({"type": x["type"], "ids": x["ids"]})
                unresolved.append({"item": minimal, "hint": "missing_write_ids"})
            continue

        r = mdblist_request(
            adapter,
            "POST",
            URL_MODIFY.format(action=action),
            params={"apikey": apikey},
            json=payload,
            timeout=adapter.cfg.timeout,
            max_retries=adapter.cfg.max_retries,
        )

        if r.status_code in (200, 201):
            body_any = r.json() if (r.text or "").strip() else {}
            body: Mapping[str, Any] = body_any if isinstance(body_any, Mapping) else {}
            added_any = body.get("added")
            existing_any = body.get("existing")
            removed_any = body.get("deleted") or body.get("removed")
            added = added_any if isinstance(added_any, Mapping) else {}
            existing = existing_any if isinstance(existing_any, Mapping) else {}
            removed = removed_any if isinstance(removed_any, Mapping) else {}

            nf_any = body.get("not_found")
            if action == "add":
                slice_success_count = 0
                slice_success_count += int(_as_int(added.get("movies")) or 0)
                slice_success_count += int(_as_int(added.get("shows")) or 0)
                slice_success_count += int(_as_int(existing.get("movies")) or 0)
                slice_success_count += int(_as_int(existing.get("shows")) or 0)
                ok += slice_success_count
            else:
                slice_success_count = 0
                slice_success_count += int(_as_int(removed.get("movies")) or 0)
                slice_success_count += int(_as_int(removed.get("shows")) or 0)
                # API may return added/existing instead of removed for the remove action
                if slice_success_count == 0:
                    slice_success_count += int(_as_int(added.get("movies")) or 0)
                    slice_success_count += int(_as_int(added.get("shows")) or 0)
                    slice_success_count += int(_as_int(existing.get("movies")) or 0)
                    slice_success_count += int(_as_int(existing.get("shows")) or 0)
                # Final fallback: assume all succeeded if nothing was not_found
                if slice_success_count == 0 and _not_found_total(nf_any) == 0:
                    slice_success_count = len(sl)
                ok += slice_success_count
            _freeze_not_found(nf_any, action=action, unresolved=unresolved, add_details=freeze_details)

            not_found_keys: set[str] = set()
            nf_map: Mapping[str, Any] = nf_any if isinstance(nf_any, Mapping) else {}
            for bucket in ("movies", "shows"):
                value = nf_map.get(bucket)
                if not isinstance(value, list):
                    continue
                for obj in value:
                    ids_nf = {k: v for k, v in dict(obj or {}).items() if k in ("tmdb", "imdb", "tvdb")}
                    if ids_nf:
                        not_found_keys.add(_key_of({"type": "movie" if bucket == "movies" else "show", "ids": ids_nf}))

            response_nf_total = _not_found_total(nf_any)
            unresolved_now = len(not_found_keys)
            if response_nf_total > unresolved_now:
                extra_needed = min(len(sl), response_nf_total - unresolved_now)
                fallback_left = [
                    x for x in sl if _key_of({"type": x["type"], "ids": x["ids"]}) not in not_found_keys
                ]
                for x in fallback_left[:extra_needed]:
                    minimal = id_minimal({"type": x["type"], "ids": x["ids"]})
                    unresolved.append({"item": minimal, "hint": "not_found"})
                    _freeze_item(
                        minimal,
                        action=action,
                        reasons=[f"{action}:not-found"],
                        details={"ids": x["ids"]} if freeze_details else None,
                    )
                    not_found_keys.add(_key_of({"type": x["type"], "ids": x["ids"]}))

            ok_keys: list[str] = []
            for x in sl:
                k = _key_of({"type": x["type"], "ids": x["ids"]})
                if k not in not_found_keys:
                    ok_keys.append(k)
            if not ok_keys and slice_success_count > 0:
                success_guess = max(0, min(len(sl), slice_success_count))
                ok_keys = [
                    _key_of({"type": x["type"], "ids": x["ids"]})
                    for x in sl[:success_guess]
                    if _key_of({"type": x["type"], "ids": x["ids"]}) not in not_found_keys
                ]
            if ok_keys:
                _unfreeze_keys_if_present(ok_keys)
        else:
            text = (r.text or "")[:200]
            _warn("write_failed", op=action, status=r.status_code, body=text)
            for x in sl:
                minimal = id_minimal({"type": x["type"], "ids": x["ids"]})
                unresolved.append({"item": minimal, "hint": f"http:{r.status_code}"})
                details = {"status": r.status_code} if freeze_details else None
                _freeze_item(minimal, action=action, reasons=[f"http:{r.status_code}"], details=details)

    if ok > 0:
        _shadow_bust()
    _info("write_done", op=action, ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    return _write(adapter, "add", items)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    return _write(adapter, "remove", items)
