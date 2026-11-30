# /providers/sync/crosswatch/_collection.py
# CrossWatch tracker Module for collection management
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.collection_media import item_copies, same_copy_value
from cw_platform.id_map import migrate_media_key, canonical_key, merge_ids

from ._common import (
    _capture_mode,
    _maybe_restore,
    _pair_scope,
    _record_unresolved,
    _snapshot_state,
    current_state_only,
    make_logger,
    may_persist,
    merge_tracker_identity,
    read_state,
    readonly,
    tracker_minimal,
    write_state,
)

_dbg, _info, _warn, _error = make_logger("collection")
_SYNCED_COPY_FIELDS = (
    "format", "resolution", "hdr", "audio", "audio_channels", "is_3d", "edition", "packaging", "condition", "region",
    "discs", "price", "store", "shelf", "notes", "lent_to", "purchased",
)
_KEPT_COPY_FIELDS = frozenset(("price", "store", "shelf", "notes", "lent_to", "purchased"))


def _accepted(obj: Mapping[str, Any]) -> dict[str, Any]:
    item = tracker_minimal(obj)
    for key in ("collected_at", "listed_at", "added_at"):
        value = obj.get(key)
        if isinstance(value, str) and value.strip():
            item["collected_at"] = value.strip()
            break
    if obj.get("media_manual") is True:
        item["media_manual"] = True
    copies = obj.get("copies")
    if isinstance(copies, list) and copies:
        item["copies"] = [dict(row) for row in copies if isinstance(row, Mapping)]
    return item


def _merged_copy(row: Mapping[str, Any], incoming: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for field in _SYNCED_COPY_FIELDS:
        if field not in incoming:
            if field not in _KEPT_COPY_FIELDS:
                out.pop(field, None)
        elif not same_copy_value(field, row.get(field), incoming[field]):
            out[field] = incoming[field]
    return out


def _merged_copies(existing: Mapping[str, Any], incoming: Mapping[str, Any]) -> list[dict[str, Any]]:
    current = [dict(row) for row in item_copies(existing)]
    if "copies" not in incoming:
        return current
    from services.shelf_store import MAX_COPIES, ShelfError, clean_copies

    try:
        new = clean_copies([dict(row) for row in item_copies(incoming)])
    except ShelfError:
        return current
    sources = {row["source"] for row in new if row.get("source")}
    by_id = {row["id"]: row for row in new}
    out: list[dict[str, Any]] = []
    for row in current:
        match = by_id.pop(str(row.get("id") or ""), None)
        if match is not None:
            out.append(_merged_copy(row, match))
        elif not row.get("source") or row.get("source") not in sources:
            out.append(row)
    out.extend(by_id.values())
    return out[:MAX_COPIES]


def _keep_manual_media(existing: Mapping[str, Any], accepted: dict[str, Any]) -> dict[str, Any]:
    copies = _merged_copies(existing, accepted)
    if copies:
        accepted["copies"] = copies
    else:
        accepted.pop("copies", None)
    if existing.get("media_manual") is not True:
        return accepted
    for field in ("format", "media_info"):
        if existing.get(field) not in (None, "", {}):
            accepted[field] = existing[field]
        else:
            accepted.pop(field, None)
    accepted["media_manual"] = True
    return accepted


def _load_state(adapter: Any) -> dict[str, Any]:
    if _pair_scope() is None:
        return {"ts": 0, "items": {}}

    raw = read_state(adapter, "collection", snapshot_fallback=not current_state_only(adapter))
    if raw is None:
        return {"ts": 0, "items": {}}

    if isinstance(raw, list):
        items: dict[str, dict[str, Any]] = {}
        for obj in raw:
            if not isinstance(obj, Mapping):
                continue
            try:
                accepted = _accepted(obj)
            except Exception:
                continue
            key = canonical_key(accepted)
            if key:
                items[key] = accepted
        state = {"ts": 0, "items": items}
        if items and may_persist(adapter, "collection"):
            write_state(adapter, "collection", items)
        return state

    if isinstance(raw, Mapping):
        if "items" in raw and isinstance(raw.get("items"), Mapping):
            ts = int(raw.get("ts", 0) or 0)
            items_raw = raw.get("items") or {}
            items2: dict[str, dict[str, Any]] = {}
            for key, value in items_raw.items():
                if not isinstance(value, Mapping):
                    continue
                try:
                    accepted = _accepted(value)
                except Exception:
                    continue
                ck = migrate_media_key(str(key), accepted)
                if ck:
                    items2[ck] = accepted
            state = {"ts": ts, "items": items2}
            if items2 and may_persist(adapter, "collection"):
                write_state(adapter, "collection", items2, ts=ts)
            return state

        items3: dict[str, dict[str, Any]] = {}
        for key, value in raw.items():
            if not isinstance(value, Mapping):
                continue
            try:
                accepted = _accepted(value)
            except Exception:
                continue
            ck = migrate_media_key(str(key), accepted)
            if ck:
                items3[ck] = accepted
        state = {"ts": 0, "items": items3}
        if items3 and may_persist(adapter, "collection"):
            write_state(adapter, "collection", items3)
        return state

    return {"ts": 0, "items": {}}


def _save_state(adapter: Any, items: Mapping[str, Mapping[str, Any]], *, log: str = "") -> None:
    if _capture_mode() or readonly(adapter) or _pair_scope() is None:
        return
    write_state(adapter, "collection", items, log=log)


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    if _pair_scope() is None:
        return {}
    _maybe_restore(adapter, "collection", _save_state)
    prog_factory = getattr(adapter, "progress_factory", None)
    prog: Any = prog_factory("collection") if callable(prog_factory) else None
    state = _load_state(adapter)
    out: dict[str, dict[str, Any]] = {}
    for key, value in dict(state.get("items") or {}).items():
        if not isinstance(value, Mapping):
            continue
        try:
            accepted = _accepted(value)
        except Exception:
            continue
        ck = canonical_key(accepted) or str(key)
        if ck:
            out[ck] = accepted
    total = len(out)
    if prog:
        try:
            prog.tick(total, total=total, force=True)
            prog.done()
        except Exception:
            pass
    return out


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    if _pair_scope() is None:
        return 0, []
    src = list(items or [])
    if not src:
        return 0, []
    _maybe_restore(adapter, "collection", _save_state)
    state = _load_state(adapter)
    cur: dict[str, dict[str, Any]] = dict(state.get("items") or {})
    unresolved_src: list[Mapping[str, Any]] = []
    changed = 0
    for obj in src:
        if not isinstance(obj, Mapping):
            continue
        try:
            accepted = _accepted(obj)
        except Exception:
            unresolved_src.append(obj)
            continue
        key = canonical_key(accepted)
        if not key:
            unresolved_src.append(obj)
            continue
        existing = cur.get(key)
        if isinstance(existing, dict):
            ex_ids = existing.get("ids") if isinstance(existing.get("ids"), dict) else {}
            in_ids = accepted.get("ids") if isinstance(accepted.get("ids"), dict) else {}
            merged = merge_ids(ex_ids, in_ids)
            if merged:
                accepted["ids"] = merged
            accepted = merge_tracker_identity(existing, accepted)
            if existing.get("collected_at") and not accepted.get("collected_at"):
                accepted["collected_at"] = existing.get("collected_at")
            accepted = _keep_manual_media(existing, accepted)
        if existing != accepted:
            cur[key] = accepted
            changed += 1
    if changed:
        _snapshot_state(adapter, cur, "collection", reuse_window=60)
        _save_state(adapter, cur, log="add")
    unresolved = _record_unresolved(adapter, unresolved_src, "collection") if unresolved_src else []
    return changed, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    if _pair_scope() is None:
        return 0, []
    src = list(items or [])
    if not src:
        return 0, []
    _maybe_restore(adapter, "collection", _save_state)
    state = _load_state(adapter)
    cur: dict[str, dict[str, Any]] = dict(state.get("items") or {})
    unresolved_src: list[Mapping[str, Any]] = []
    changed = 0
    for obj in src:
        if not isinstance(obj, Mapping):
            continue
        try:
            accepted = _accepted(obj)
        except Exception:
            unresolved_src.append(obj)
            continue
        key = canonical_key(accepted)
        if not key:
            unresolved_src.append(obj)
            continue
        if key in cur:
            del cur[key]
            changed += 1
    if changed:
        _snapshot_state(adapter, cur, "collection", reuse_window=60)
        _save_state(adapter, cur, log="delete")
    unresolved = _record_unresolved(adapter, unresolved_src, "collection") if unresolved_src else []
    return changed, unresolved
