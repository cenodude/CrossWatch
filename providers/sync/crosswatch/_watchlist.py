# /providers/sync/crosswatch/_watchlist.py
# CrossWatch tracker Module for watchlist Management
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

from cw_platform.anime_mapping.service import mapped_or_default_media_type
from cw_platform.config_base import load_config, save_config
from cw_platform.id_map import ID_KEYS, KIND_SCOPED_ID_KEYS, ids_from, migrate_media_key, canonical_key, merge_ids, unified_keys_from_ids
from cw_platform.metadata import MetadataManager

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
    pair_scoped,
    read_state,
    readonly,
    tracker_minimal,
    tracker_store,
    write_state,
)

_dbg, _info, _warn, _error = make_logger("watchlist")

_META: MetadataManager | None = None


def _meta() -> MetadataManager | None:
    global _META
    if _META is not None:
        return _META
    try:
        _META = MetadataManager(load_config, save_config)
        return _META
    except Exception:
        _META = None
        return None


def _type_to_entity(item: Mapping[str, Any] | Any) -> str:
    if isinstance(item, Mapping):
        return "movie" if mapped_or_default_media_type(item) == "movie" else "show"
    t = str(item or "").lower().strip()
    return "movie" if t == "movie" else "show"


def _normalize_imdb(v: Any) -> str:
    s = str(v or "").strip()
    if not s:
        return ""
    if s.isdigit():
        return f"tt{s}"
    if not s.startswith("tt"):
        return f"tt{s}"
    return s


def _ensure_tmdb_for_item(item: dict[str, Any]) -> bool:
    ids = dict(item.get("ids") or {}) if isinstance(item.get("ids"), dict) else {}
    if ids.get("tmdb") or item.get("tmdb"):
        if item.get("tmdb") and not ids.get("tmdb"):
            merged = dict(ids)
            merged.update(merge_ids(ids, {"tmdb": item.get("tmdb")}))
            item["ids"] = merged
            return True
        return False

    imdb = _normalize_imdb(ids.get("imdb") or item.get("imdb"))
    if not imdb:
        return False

    mm = _meta()
    if not mm:
        return False

    try:
        res = mm.resolve(
            entity=_type_to_entity(item),
            ids={"imdb": imdb},
            need={"poster": False, "backdrop": False, "overview": False},
        )
        tmdb = ((res or {}).get("ids") or {}).get("tmdb")
        if not tmdb:
            return False
        merged = dict(ids)
        merged.update(merge_ids(ids, {"tmdb": tmdb, "imdb": imdb}))
        item["ids"] = merged
        return True
    except Exception:
        return False


def _dated_row(item: Mapping[str, Any]) -> dict[str, Any]:
    out = tracker_minimal(item)
    added = str(item.get("added_at") or item.get("listed_at") or "").strip()
    if added:
        out["added_at"] = added
    return out


def _load_state(adapter: Any) -> dict[str, Any]:
    if _pair_scope() is None:
        return {"ts": 0, "items": {}}

    raw = read_state(adapter, "watchlist", snapshot_fallback=not current_state_only(adapter))
    if raw is None:
        return {"ts": 0, "items": {}}

    if isinstance(raw, list):
        items: dict[str, dict[str, Any]] = {}
        for obj in raw:
            if not isinstance(obj, Mapping):
                continue
            key = canonical_key(obj)
            if not key:
                continue
            items[key] = _dated_row(obj)
        state = {"ts": 0, "items": items}
        if items and may_persist(adapter, "watchlist"):
            write_state(adapter, "watchlist", items)
        return state
    if isinstance(raw, Mapping):
        if "items" in raw and isinstance(raw.get("items"), Mapping):
            ts = int(raw.get("ts", 0) or 0)
            items_raw = raw.get("items") or {}
            items2: dict[str, dict[str, Any]] = {}
            for key, value in items_raw.items():
                if not isinstance(value, Mapping):
                    continue
                ck = migrate_media_key(str(key), value)
                if not ck:
                    continue
                items2[ck] = _dated_row(value)
            state = {"ts": ts, "items": items2}
            if items2 and may_persist(adapter, "watchlist"):
                write_state(adapter, "watchlist", items2, ts=ts)
            return state
        items3: dict[str, dict[str, Any]] = {}
        for key, value in raw.items():
            if not isinstance(value, Mapping):
                continue
            ck = migrate_media_key(str(key), value)
            if not ck:
                continue
            items3[ck] = _dated_row(value)
        state = {"ts": 0, "items": items3}
        if items3 and may_persist(adapter, "watchlist"):
            write_state(adapter, "watchlist", items3)
        return state
    return {"ts": 0, "items": {}}


def read_items_strict(adapter: Any) -> dict[str, dict[str, Any]]:
    raw = tracker_store(adapter).read_current("watchlist")
    if isinstance(raw, Mapping):
        rows = raw["items"] if "items" in raw else raw
        if not isinstance(rows, Mapping):
            raise ValueError("CrossWatch watchlist state is malformed")
        pairs = [(str(key), value) for key, value in rows.items()]
    elif isinstance(raw, list):
        pairs = [(str(pos), value) for pos, value in enumerate(raw)]
    else:
        raise ValueError("CrossWatch watchlist state is malformed")
    out: dict[str, dict[str, Any]] = {}
    for key, value in pairs:
        if not isinstance(value, Mapping):
            raise ValueError("CrossWatch watchlist state has a malformed entry")
        out[key] = {**tracker_minimal(value), "type": value.get("type")}
    return out


def _identity_tokens(key: Any, row: Mapping[str, Any]) -> set[str]:
    tokens = unified_keys_from_ids(ids_from(row))
    namespace, _, value = str(key or "").split("@", 1)[0].split("#", 1)[0].partition(":")
    if namespace.strip().lower() in ID_KEYS and value.strip():
        tokens |= unified_keys_from_ids({namespace.strip().lower(): value.strip()})
    kind = str(row.get("type") or "").strip().lower()
    if not kind and str(key or "").endswith("#show"):
        kind = "show"
    kinds = ("movie", "show") if kind in ("", "anime") else ("movie",) if kind in ("movie", "movies") else ("show",)
    return {
        typed for token in tokens
        for typed in ([f"{token}#{name}" for name in kinds] if token.partition(":")[0] in KIND_SCOPED_ID_KEYS else [token])
    }


def absent_flags(adapter: Any, items: Iterable[Mapping[str, Any]]) -> list[bool]:
    listed: set[str] = set()
    for key, row in read_items_strict(adapter).items():
        tokens = _identity_tokens(key, row)
        if not tokens:
            raise ValueError("CrossWatch watchlist state has a row without a usable identity")
        listed |= tokens
    flags: list[bool] = []
    for item in items:
        tokens = _identity_tokens(item.get("key"), item)
        if not tokens:
            raise ValueError("Requested watchlist item has no usable identity")
        flags.append(not tokens & listed)
    return flags


def _save_state(adapter: Any, items: Mapping[str, Mapping[str, Any]], *, log: str = "") -> None:
    if _capture_mode() or readonly(adapter) or _pair_scope() is None:
        return
    write_state(adapter, "watchlist", items, log=log)


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    if _pair_scope() is None:
        return {}
    _maybe_restore(adapter, "watchlist", _save_state)
    prog_factory = getattr(adapter, "progress_factory", None)
    prog: Any = prog_factory("watchlist") if callable(prog_factory) else None
    state = _load_state(adapter)
    items = dict(state.get("items") or {})

    changed = 0
    if not _capture_mode() and not readonly(adapter):
        for v in items.values():
            if not isinstance(v, dict):
                continue
            if _ensure_tmdb_for_item(v):
                changed += 1

    if changed:
        _snapshot_state(adapter, items, "watchlist")
        _save_state(adapter, items)
    out: dict[str, dict[str, Any]] = {}
    for key, value in items.items():
        if not isinstance(value, Mapping):
            continue
        ck = canonical_key(value) or str(key)
        if not ck:
            continue
        out[ck] = _dated_row(value)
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
    _maybe_restore(adapter, "watchlist", _save_state)
    state = _load_state(adapter)
    cur: dict[str, dict[str, Any]] = dict(state.get("items") or {})
    unresolved_src: list[Mapping[str, Any]] = []
    changed = 0
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for obj in src:
        if not isinstance(obj, Mapping):
            continue
        try:
            minimal = _dated_row(obj)
        except Exception:
            unresolved_src.append(obj)
            continue
        key = canonical_key(minimal)
        if not key:
            unresolved_src.append(obj)
            continue
        existing = cur.get(key)
        if isinstance(existing, dict):
            ex_ids = existing.get("ids") if isinstance(existing.get("ids"), dict) else {}
            in_ids = minimal.get("ids") if isinstance(minimal.get("ids"), dict) else {}
            merged = merge_ids(ex_ids, in_ids)
            if merged:
                minimal["ids"] = merged
            minimal = merge_tracker_identity(existing, minimal)
            if existing.get("added_at"):
                minimal["added_at"] = existing["added_at"]
        else:
            minimal.setdefault("added_at", now)

        if not _capture_mode():
            _ensure_tmdb_for_item(minimal)

        if existing != minimal:
            cur[key] = minimal
            changed += 1
    if changed:
        _snapshot_state(adapter, cur, "watchlist")
        _save_state(adapter, cur, log="add")
    unresolved = _record_unresolved(adapter, unresolved_src, "watchlist") if unresolved_src else []
    return changed, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    if _pair_scope() is None:
        return 0, []
    src = list(items or [])
    if not src:
        return 0, []
    _maybe_restore(adapter, "watchlist", _save_state)
    state = _load_state(adapter)
    cur: dict[str, dict[str, Any]] = dict(state.get("items") or {})
    unresolved_src: list[Mapping[str, Any]] = []
    changed = 0
    for obj in src:
        if not isinstance(obj, Mapping):
            continue
        try:
            minimal = tracker_minimal(obj)
        except Exception:
            unresolved_src.append(obj)
            continue
        key = canonical_key(minimal)
        if not key:
            unresolved_src.append(obj)
            continue
        if key in cur:
            del cur[key]
            changed += 1
    if changed:
        _snapshot_state(adapter, cur, "watchlist")
        _save_state(adapter, cur, log="delete")
    unresolved = _record_unresolved(adapter, unresolved_src, "watchlist") if unresolved_src else []
    return changed, unresolved
