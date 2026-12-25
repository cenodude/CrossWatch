# /providers/sync/silo/_history.py
# Silo history sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Iterable, Mapping
from urllib.parse import quote

from cw_platform.history_dates import unknown_watch
from cw_platform.played_writes import note_write

from ._common import (
    FreshResolver,
    SiloSyncError,
    as_int,
    cfg_section,
    chunks,
    iso_z,
    item_duration_seconds,
    key_of,
    library,
    minimal_for,
    pages,
    problem_of,
    safe_json,
    seconds_of,
    silo_request,
    write_batches,
    unresolved_entry,
    with_paths,
    _dbg,
    _info,
    _warn,
)

FEATURE = "history"


def completed_rows(adapter: Any) -> dict[str, dict[str, Any]]:
    rows = pages(adapter, "/progress", feature=FEATURE, params={"status": "completed"}) or []
    return {str(r.get("media_item_id") or ""): dict(r) for r in rows if r.get("completed") and r.get("media_item_id")}


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    rows = completed_rows(adapter)
    lib = library(adapter, feature=FEATURE, need=rows)
    by_path = bool(getattr(adapter, "path_matching", False))
    collected: dict[str, dict[str, Any]] = {}
    by_cid: list[tuple[str, dict[str, Any]]] = []
    unmatched = 0
    for cid, row in rows.items():
        item = minimal_for(lib, cid, by_path=by_path)
        watched = iso_z(row.get("updated_at"))
        if not item or item.get("type") not in ("movie", "episode") or not watched:
            unmatched += 1
            continue
        if (seconds_of(row.get("position_seconds")) or 0) > 0:
            item = unknown_watch(item)
        else:
            item["watched"] = True
            item["watched_at"] = watched
        key = key_of(item)
        if key:
            collected[key] = item
            by_cid.append((cid, item))
    if by_path:
        found = len(collected)
        collected = with_paths(adapter, lib, collected, by_cid, feature=FEATURE)
        unmatched += found - len(collected)
    _info(FEATURE, "index_done", count=len(collected), rows=len(rows), unmatched=unmatched)
    return collected


def read_titles(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]] | None:
    res = FreshResolver(adapter, FEATURE, scope=FEATURE)
    collected: dict[str, dict[str, Any]] = {}
    for wanted in items:
        cid, kind = res.resolve(wanted)
        if kind not in ("movie", "episode"):
            return None
        if not cid:
            continue
        resp = silo_request(adapter, "GET", f"/catalog/items/{quote(cid, safe='')}")
        if resp.status_code != 200:
            raise SiloSyncError(f"silo_history_item_read_http_{resp.status_code}")
        data = safe_json(resp)
        if not isinstance(data, Mapping):
            raise SiloSyncError("silo_history_item_read_invalid")
        user_data = data.get("user_data")
        if not isinstance(user_data, Mapping) or user_data.get("played") is not True:
            continue
        item = minimal_for(res.lib, cid)
        if not item or item.get("type") not in ("movie", "episode"):
            return None
        key = key_of(item)
        if key:
            collected[key] = unknown_watch(item)
    return collected


def _duration_seconds(adapter: Any, lib: Any, cid: str, item: Mapping[str, Any]) -> int:
    ms = as_int(item.get("duration_ms"))
    if ms and ms > 0:
        return int(ms / 1000)
    return item_duration_seconds(adapter, lib, cid, feature=FEATURE)


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    res = FreshResolver(adapter, FEATURE, scope=FEATURE)
    unresolved: list[dict[str, Any]] = []
    dated: list[dict[str, Any]] = []
    undated: list[tuple[str, str]] = []
    keys_by_cid: dict[str, str] = {}
    items_by_cid: dict[str, Mapping[str, Any]] = {}

    for item in items or []:
        key = key_of(item)
        if not key:
            continue
        cid, kind = res.resolve(item)
        if kind not in ("movie", "episode"):
            unresolved.append(unresolved_entry(key, "unsupported_type", item))
            continue
        if not cid:
            _dbg(FEATURE, "item_unresolved_before_write", key=key, reason="not_in_library")
            unresolved.append(unresolved_entry(key, "not_in_library", item))
            continue
        watched = iso_z(item.get("watched_at"))
        if not watched:
            if item.get("_cw_watched_state") is True or item.get("watched") is True:
                undated.append((cid, key))
                keys_by_cid[cid] = key
                items_by_cid[cid] = item
            else:
                unresolved.append(unresolved_entry(key, "missing_watched_at", item))
            continue
        duration = _duration_seconds(adapter, res.lib, cid, item)
        if duration <= 0:
            _dbg(FEATURE, "item_unresolved_before_write", key=key, reason="missing_duration")
            unresolved.append(unresolved_entry(key, "missing_duration", item))
            continue
        dated.append({"client_ref": key[:120], "media_item_id": cid, "position_ms": duration * 1000, "duration_ms": duration * 1000, "updated_at": watched})
        keys_by_cid[cid] = key
        items_by_cid[cid] = item

    _dbg(FEATURE, "write_prepare", action="add", dated=len(dated), undated=len(undated), unresolved=len(unresolved))
    failed: set[str] = set()
    profile = cfg_section(adapter).get("profile_id")
    for batch in chunks(dated):
        for entry in batch:
            note_write("silo", profile, entry["media_item_id"])
        resp = silo_request(adapter, "POST", "/sync/progress", json_body={"items": batch})
        if resp.status_code == 401:
            raise SiloSyncError("silo_history_unauthorized")
        if resp.status_code != 200:
            _warn(FEATURE, "write_failed", action="add", status=resp.status_code, problem=problem_of(resp) or None)
            failed.update(entry["media_item_id"] for entry in batch)
            continue
        data = safe_json(resp)
        results = data.get("items") if isinstance(data, Mapping) else None
        for res in results if isinstance(results, list) else []:
            if isinstance(res, Mapping) and res.get("status") != "success":
                failed.add(str(res.get("media_item_id") or ""))
    for cid, _key in undated:
        note_write("silo", profile, cid)

    def mark(cid: str) -> Any:
        return silo_request(adapter, "POST", f"/watched/{quote(cid, safe='')}")

    for cid, status, _problem in write_batches(adapter, list(dict.fromkeys(cid for cid, _key in undated)), "/watched", lambda batch: {"watched": batch}, mark, feature=FEATURE):
        if status not in (200, 204):
            failed.add(cid)

    confirmed: list[str] = []
    if keys_by_cid:
        after = completed_rows(adapter)
        for cid, key in keys_by_cid.items():
            if cid in after and cid not in failed:
                confirmed.append(key)
            elif cid in failed:
                unresolved.append(unresolved_entry(key, "write_failed", items_by_cid.get(cid)))
            else:
                unresolved.append(unresolved_entry(key, "ignored_by_server", items_by_cid.get(cid)))
                _dbg(FEATURE, "write_ignored", key=key, reason="older_than_unwatch")
    _info(FEATURE, "write_done", action="add", confirmed=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "confirmed_keys": confirmed, "unresolved_keys": [u["key"] for u in unresolved], "unresolved": unresolved}


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    res = FreshResolver(adapter, FEATURE, scope=FEATURE)
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    hidden: list[dict[str, str]] = []
    wanted: dict[str, list[tuple[str, Mapping[str, Any]]]] = {}
    for item in items or []:
        key = key_of(item)
        if not key:
            continue
        cid, kind = res.resolve(item)
        if kind not in ("movie", "episode") or not cid:
            unresolved.append(unresolved_entry(key, "unsupported_type" if kind not in ("movie", "episode") else "not_in_library", item))
            continue
        wanted.setdefault(cid, []).append((key, item))

    def unmark(cid: str) -> Any:
        return silo_request(adapter, "DELETE", f"/watched/{quote(cid, safe='')}")

    for cid, status, problem in write_batches(adapter, list(wanted), "/watched", lambda batch: {"unwatched": batch}, unmark, feature=FEATURE):
        if status in (200, 204):
            confirmed.extend(key for key, _item in wanted[cid])
            hidden.append({"content_id": cid, "scope": "item"})
            continue
        _warn(FEATURE, "write_failed", action="remove", status=status, problem=problem or None)
        unresolved.extend(unresolved_entry(key, f"http_{status}", item) for key, item in wanted[cid])
    for batch in chunks(hidden):
        resp = silo_request(adapter, "POST", "/history/remove", json_body={"targets": batch})
        if resp.status_code not in (200, 204):
            _dbg(FEATURE, "feed_hide_failed", status=resp.status_code)
    _info(FEATURE, "write_done", action="remove", confirmed=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "confirmed_keys": confirmed, "unresolved_keys": [u["key"] for u in unresolved], "unresolved": unresolved}
