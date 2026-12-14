# providers/sync/publicmetadb/_watchlist.py
# PUBLICMETADB Module for watchlist functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Iterable, Mapping

from cw_platform import manual_mode
from cw_platform.id_map import canonical_key, minimal as id_minimal

from .._log import log as cw_log
from .._tmdb_lookup import tmdb_resolver
from ._common import (
    LIST_PUT_MIN_CHANGES,
    cfg_section,
    list_identity,
    list_rows,
    media_type_for_item,
    paged_items,
    put_list,
    read_json,
    state_file,
    tmdb_id_for_item,
    write_json,
)


def _dbg(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "watchlist", "debug", event, **fields)


def _info(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "watchlist", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "watchlist", "warn", event, **fields)


def _shadow_path():
    return state_file("publicmetadb_watchlist.shadow.json")


def _shadow_load() -> dict[str, Any]:
    doc = {} if manual_mode.active("PUBLICMETADB") else read_json(_shadow_path())
    if not isinstance(doc.get("items"), dict):
        doc["items"] = {}
    return doc


def _shadow_save(items: Mapping[str, Any], *, list_id: str | None = None) -> None:
    if manual_mode.active("PUBLICMETADB"):
        return
    doc: dict[str, Any] = {"items": dict(items), "identity_schema": 2}
    if list_id:
        doc["list_id"] = list_id
    write_json(_shadow_path(), doc)


def _item_key(item: Mapping[str, Any]) -> str:
    return canonical_key(id_minimal(item))


def _to_minimal(row: Mapping[str, Any]) -> dict[str, Any] | None:
    tmdb = tmdb_id_for_item(row)
    if tmdb is None:
        return None
    media = str(row.get("media_type") or row.get("type") or "").strip().lower()
    typ = "show" if media == "tv" else "movie"
    out: dict[str, Any] = {"type": typ, "ids": {"tmdb": str(tmdb)}}
    title = str(row.get("title") or row.get("name") or "").strip()
    if title:
        out["title"] = title
    year = row.get("year")
    if year is not None:
        out["year"] = year
    return id_minimal(out)


def _find_watchlist(adapter: Any) -> str | None:
    cfg = cfg_section(adapter)
    configured = str(cfg.get("watchlist_list_id") or "").strip()
    if configured:
        return configured
    configured_name = str(
        cfg.get("watchlist_name")
        or getattr(getattr(adapter, "cfg", None), "watchlist_name", "")
        or "Watchlist"
    ).strip() or "Watchlist"
    configured_name_l = configured_name.lower()

    rows = paged_items(adapter, "/api/external/lists", per_page=500, what="watchlist_lists")

    typed_watchlist: str | None = None
    fallback: str | None = None
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        rid = str(row.get("id") or "").strip()
        if not rid:
            continue
        typ = str(row.get("type") or "").strip().lower()
        name = str(row.get("name") or "").strip().lower()
        if name == configured_name_l:
            return rid
        if typ == "watchlist":
            typed_watchlist = typed_watchlist or rid
        if name in ("crosswatch", "crosswatch watchlist", "watchlist"):
            fallback = fallback or rid
    return typed_watchlist or fallback


def _ensure_watchlist(adapter: Any) -> str | None:
    found = _find_watchlist(adapter)
    if found:
        return found
    cfg = cfg_section(adapter)
    if cfg.get("watchlist_auto_create") is False:
        return None
    name = str(
        cfg.get("watchlist_name")
        or getattr(getattr(adapter, "cfg", None), "watchlist_name", "")
        or "Watchlist"
    ).strip() or "Watchlist"
    data = adapter.client.post_json(
        "/api/external/lists",
        json={"name": name, "description": "Managed by CrossWatch", "is_public": False, "type": "watchlist"},
    )
    item = data.get("item") if isinstance(data, Mapping) else None
    if isinstance(item, Mapping):
        return str(item.get("id") or "").strip() or None
    return None


def _fetch_all_items(adapter: Any, list_id: str) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    out: dict[str, dict[str, Any]] = {}
    remote_ids: dict[str, str] = {}
    per_page = int(getattr(adapter.cfg, "watchlist_page_size", 500) or 500)
    per_page = max(1, min(per_page, 500))
    for row in paged_items(adapter, f"/api/external/lists/{list_id}/items", per_page=per_page, what="watchlist"):
        mini = _to_minimal(row)
        if not mini:
            continue
        key = _item_key(mini)
        out[key] = mini
        rid = str(row.get("id") or "").strip()
        if rid:
            remote_ids[key] = rid
    return out, remote_ids


def _bulk(adapter: Any, list_id: str, *, add: tuple[tuple[int, str], ...] = (), remove: frozenset[tuple[int, str]] = frozenset()) -> tuple[dict[tuple[int, str], str], dict[str, str]] | None:
    if put_list(adapter, list_id, list_rows(adapter, list_id), add=add, remove=remove) is None:
        return None
    after = list_rows(adapter, list_id)
    if after is None:
        return None
    present: dict[tuple[int, str], str] = {}
    remote_ids: dict[str, str] = {}
    for row in after:
        ident = list_identity(row)
        mini = _to_minimal(row)
        rid = str(row.get("id") or "").strip()
        if ident is None or not mini or not rid:
            continue
        present[ident] = rid
        remote_ids[_item_key(mini)] = rid
    return present, remote_ids


def _identity(mini: Mapping[str, Any]) -> tuple[int, str] | None:
    tmdb = tmdb_id_for_item(mini)
    return (int(tmdb), media_type_for_item(mini)) if tmdb is not None else None


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    list_id = _ensure_watchlist(adapter)
    if not list_id:
        _warn("index_skipped", reason="missing_watchlist_list")
        return {}
    items, remote_ids = _fetch_all_items(adapter, list_id)
    _shadow_save(remote_ids, list_id=list_id)
    _info("index_done", count=len(items), list_id=list_id)
    return items


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    list_id = _ensure_watchlist(adapter)
    items_list = list(items or [])
    if not list_id:
        return 0, [{"item": id_minimal(it), "hint": "missing_watchlist_list"} for it in items_list]

    shadow = _shadow_load()
    remote_ids: dict[str, str] = dict(shadow.get("items") or {})
    if manual_mode.active("PUBLICMETADB") or (remote_ids and shadow.get("identity_schema") != 2):
        _, remote_ids = _fetch_all_items(adapter, list_id)
    unresolved: list[dict[str, Any]] = []
    ok = 0
    resolve = tmdb_resolver(adapter)
    pending: list[tuple[dict[str, Any], str, tuple[int, str]]] = []
    for raw in items_list:
        it = raw if tmdb_id_for_item(id_minimal(raw)) is not None else resolve(raw)
        mini = id_minimal(it)
        orig = id_minimal(raw)
        key = _item_key(mini)
        ident = _identity(mini)
        if ident is None:
            unresolved.append({"item": orig, "hint": "missing_tmdb_id"})
            continue
        if key in remote_ids:
            continue
        pending.append((orig, key, ident))
    bulk = _bulk(adapter, list_id, add=tuple(ident for _, _, ident in pending)) if len(pending) >= LIST_PUT_MIN_CHANGES else None
    if bulk is not None:
        present, remote_ids = bulk
        for orig, _key, ident in pending:
            if ident in present:
                ok += 1
            else:
                unresolved.append({"item": orig, "hint": "write_not_verified"})
        pending = []
    for orig, key, (tmdb, media) in pending:
        r = adapter.client.post(
            f"/api/external/lists/{list_id}/items",
            json={"tmdb_id": int(tmdb), "media_type": media},
        )
        if 200 <= r.status_code < 300:
            data = adapter.client.safe_json(r)
            item = data.get("item") if isinstance(data, Mapping) else None
            rid = str(item.get("id") or "").strip() if isinstance(item, Mapping) else ""
            if rid:
                remote_ids[key] = rid
            ok += 1
        else:
            _warn("write_failed", op="add", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": orig, "hint": f"http:{r.status_code}"})
    _shadow_save(remote_ids, list_id=list_id)
    _info("write_done", op="add", applied=ok, unresolved=len(unresolved))
    return ok, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    list_id = _ensure_watchlist(adapter)
    items_list = list(items or [])
    if not list_id:
        return 0, [{"item": id_minimal(it), "hint": "missing_watchlist_list"} for it in items_list]

    shadow = _shadow_load()
    remote_ids: dict[str, str] = dict(shadow.get("items") or {})
    if not remote_ids or shadow.get("identity_schema") != 2:
        _, remote_ids = _fetch_all_items(adapter, list_id)

    unresolved: list[dict[str, Any]] = []
    ok = 0
    pending: list[tuple[dict[str, Any], str, str]] = []
    for it in items_list:
        mini = id_minimal(it)
        key = _item_key(mini)
        item_id = str(remote_ids.get(key) or "").strip()
        if not item_id:
            unresolved.append({"item": mini, "hint": "missing_remote_item_id"})
            continue
        pending.append((mini, key, item_id))
    targets = {ident for mini, _, _ in pending if (ident := _identity(mini)) is not None}
    bulk = _bulk(adapter, list_id, remove=frozenset(targets)) if len(pending) >= LIST_PUT_MIN_CHANGES and len(targets) == len(pending) else None
    if bulk is not None:
        present, remote_ids = bulk
        for mini, _key, _item_id in pending:
            if _identity(mini) in present:
                unresolved.append({"item": mini, "hint": "write_not_verified"})
            else:
                ok += 1
        pending = []
    for mini, key, item_id in pending:
        r = adapter.client.delete(f"/api/external/lists/{list_id}/items/{item_id}")
        if 200 <= r.status_code < 300:
            remote_ids.pop(key, None)
            ok += 1
        else:
            _warn("write_failed", op="remove", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": mini, "hint": f"http:{r.status_code}"})
    _shadow_save(remote_ids, list_id=list_id)
    _info("write_done", op="remove", applied=ok, unresolved=len(unresolved))
    return ok, unresolved
