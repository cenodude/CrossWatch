# providers/sync/movieparadise/_playlists.py
# CrossWatch - Movie Paradise own lists as playlists: reads from the change feed copy, create, rename, items and order
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from cw_platform.id_map import canonical_key
from cw_platform.playlists import (
    PLAYLIST_KIND_REGULAR,
    PLAYLIST_KIND_SMART,
    PlaylistItem,
    PlaylistReadOnlyError,
    PlaylistResource,
    PlaylistSnapshot,
    PlaylistUnavailableError,
)
from providers.sync._log import log

from ._common import (
    PROVIDER, WRITE_BATCH_SIZE, MovieParadiseSyncError, _idempotency_key, body_of, collect_payloads, feed_snapshot,
    forget_run_feed, int_value, item_reason, media_item, post_items, target_payload, write_result,
)
from . import _common

MEDIA_TYPES = ("movies", "shows")


def _resource(adapter: Any, row: Mapping[str, Any]) -> PlaylistResource | None:
    list_id = int_value(row.get("id"))
    if list_id <= 0:
        return None
    smart = row.get("smart") is True
    extra: dict[str, Any] = {"privacy": str(row.get("privacy") or "private"), "smart": smart}
    count = int_value(row.get("item_count"))
    if count >= 0:
        extra["item_count"] = count
    if row.get("updated_at"):
        extra["updated_at"] = row["updated_at"]
    if row.get("description"):
        extra["description"] = row["description"]
    return PlaylistResource(
        provider=PROVIDER,
        id=str(list_id),
        name=str(row.get("name") or "").strip() or str(list_id),
        instance=str(getattr(adapter, "instance_id", None) or "default"),
        kind=PLAYLIST_KIND_SMART if smart else PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=not smart,
        can_remove=not smart,
        can_reorder=not smart,
        media_types=MEDIA_TYPES,
        extra=extra,
    )


def _sorted_lists(store: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    rows = [row for row in (store.get("lists") or {}).values() if isinstance(row, Mapping)]
    return sorted(rows, key=lambda row: (int_value(row.get("position"), 1 << 30), int_value(row.get("id"))))


def list_resources(adapter: Any) -> list[PlaylistResource]:
    out = [res for row in _sorted_lists(feed_snapshot(adapter)) if (res := _resource(adapter, row)) is not None]
    log(PROVIDER, "playlists", "info", "list_resources_done", count=len(out))
    return out


def get_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    store = feed_snapshot(adapter)
    list_id = str(playlist_id or "").strip()
    row = (store.get("lists") or {}).get(list_id)
    resource = _resource(adapter, row) if isinstance(row, Mapping) else None
    if resource is None:
        raise PlaylistUnavailableError(f"Movie Paradise list {list_id or '?'} is not one of your lists")
    entries = (store.get("list_items") or {}).get(list_id) or {}
    rows = []
    for entry in entries.values():
        if not isinstance(entry, Mapping) or not isinstance(entry.get("state"), Mapping):
            raise MovieParadiseSyncError("invalid_list_item")
        rows.append((entry["state"], entry.get("media")))
    rows.sort(key=lambda pair: (pair[0].get("position") is None, int_value(pair[0].get("position"), 0),
                                str(pair[0].get("listed_at") or "")))
    items: list[PlaylistItem] = []
    for index, (state, media) in enumerate(rows):
        item = media_item(state.get("media") if isinstance(state.get("media"), Mapping) else media)
        items.append(PlaylistItem.from_media(
            item,
            playlist_item_id=state.get("id"),
            position=index + 1,
            provider_media_id=item.get("_movieparadise_media_id"),
        ))
    log(PROVIDER, "playlists", "info", "snapshot_done", list_id=list_id, count=len(items))
    return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)


def _own_regular(adapter: Any, playlist_id: Any) -> PlaylistResource:
    store = feed_snapshot(adapter)
    list_id = str(playlist_id or "").strip()
    row = (store.get("lists") or {}).get(list_id)
    resource = _resource(adapter, row) if isinstance(row, Mapping) else None
    if resource is None:
        raise PlaylistUnavailableError(f"Movie Paradise list {list_id or '?'} is not one of your lists")
    if resource.kind == PLAYLIST_KIND_SMART:
        raise PlaylistReadOnlyError("Movie Paradise smart lists fill themselves and cannot be changed")
    return resource


def _single(adapter: Any, method: str, path: str, body: Mapping[str, Any]) -> Mapping[str, Any]:
    response = _common.request(adapter, method, path, json=dict(body),
                       headers={"Idempotency-Key": _idempotency_key(path, body)})
    data = body_of(response)
    items = data.get("items") if isinstance(data, Mapping) else None
    answer = items[0] if isinstance(items, list) and items and isinstance(items[0], Mapping) else None
    if answer is None:
        raise MovieParadiseSyncError("invalid_write_answer")
    forget_run_feed(adapter)
    return answer


def _refused(answer: Mapping[str, Any], action: str) -> RuntimeError:
    reason = str(answer.get("reason") or answer.get("status") or "rejected")
    messages = {"title_taken": "Movie Paradise already has a list with that name",
                "list_limit": "Movie Paradise allows nine lists on a Free account",
                "content_banned": "Movie Paradise refused this public list name",
                "list_locked": "This Movie Paradise list is locked by its plan limit"}
    return RuntimeError(messages.get(reason, f"Movie Paradise refused to {action} the list ({reason})"))


def create(adapter: Any, name: str, *, media_type: str | None = None, items: Sequence[Mapping[str, Any]] | None = None,
           privacy: str | None = None, dry_run: bool = False) -> PlaylistResource:
    title = str(name or "").strip()[:100]
    if not title:
        raise ValueError("playlist name required")
    visibility = "public" if str(privacy or "").strip().lower() == "public" else "private"
    if dry_run:
        return PlaylistResource(provider=PROVIDER, id="", name=title, instance=str(getattr(adapter, "instance_id", None) or "default"),
                                can_add=True, can_remove=True, can_reorder=True, media_types=MEDIA_TYPES, extra={"privacy": visibility})
    answer = _single(adapter, "POST", "/v1/sync/lists", {"items": [{"name": title, "privacy": visibility, "ranked": False}]})
    if answer.get("status") != "ok" or not isinstance(answer.get("list"), Mapping):
        raise _refused(answer, "create")
    resource = _resource(adapter, answer["list"])
    if resource is None:
        raise MovieParadiseSyncError("create_returned_no_id")
    if items:
        _items_write(adapter, resource, items, remove=False)
    log(PROVIDER, "playlists", "info", "create_done", list_id=resource.id)
    return resource


def rename(adapter: Any, playlist_id: Any, name: str, *, dry_run: bool = False) -> PlaylistResource:
    title = str(name or "").strip()[:100]
    if not title:
        raise ValueError("playlist name required")
    resource = _own_regular(adapter, playlist_id)
    if dry_run:
        return PlaylistResource(provider=PROVIDER, id=resource.id, name=title, instance=resource.instance, kind=resource.kind,
                                can_add=resource.can_add, can_remove=resource.can_remove, can_reorder=resource.can_reorder,
                                media_types=resource.media_types, extra=dict(resource.extra))
    answer = _single(adapter, "PATCH", f"/v1/sync/lists/{resource.id}", {"name": title})
    if answer.get("status") not in ("ok", "already"):
        raise _refused(answer, "rename")
    renamed = _resource(adapter, answer["list"]) if isinstance(answer.get("list"), Mapping) else None
    log(PROVIDER, "playlists", "info", "rename_done", list_id=resource.id)
    return renamed or resource


def _item_payload(item: Mapping[str, Any]) -> dict[str, Any]:
    return target_payload(item, kinds=("movie", "show"))


def _items_write(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]], *, remove: bool) -> dict[str, Any]:
    resource = playlist_id if isinstance(playlist_id, PlaylistResource) else _own_regular(adapter, playlist_id)
    seen: set[str] = set()
    unique = []
    for item in items or []:
        key = canonical_key(item) if isinstance(item, Mapping) else ""
        if key and key not in seen:
            seen.add(key)
            unique.append(item)
    rows, unresolved, _ = collect_payloads("playlists", unique, canonical_key, _item_payload)
    path = f"/v1/sync/lists/{resource.id}/items" + ("/remove" if remove else "")
    answers = post_items(adapter, path, rows, "playlists") if rows else {}
    confirmed, unresolved = write_result("playlists", answers, unresolved, op="remove" if remove else "add")
    return {"ok": not unresolved, "count": len(confirmed), "confirmed_keys": confirmed,
            "unresolved_keys": [row["key"] for row in unresolved], "unresolved": unresolved}


def add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return _items_write(adapter, playlist_id, items, remove=False)


def remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return _items_write(adapter, playlist_id, items, remove=True)


def reorder(adapter: Any, playlist_id: Any, ordered_keys: Sequence[str]) -> dict[str, Any]:
    resource = _own_regular(adapter, playlist_id)
    snapshot = get_snapshot(adapter, resource.id)
    by_key = {it.key: it.item for it in snapshot.items if it.key}
    wanted = [key for key in dict.fromkeys(str(k or "").strip() for k in ordered_keys or []) if key in by_key]
    rest = [it.key for it in snapshot.items if it.key and it.key not in wanted]
    order = wanted + rest
    if not order or order == [it.key for it in snapshot.items if it.key]:
        return {"ok": True, "count": 0, "reordered": 0}
    rows = [(key, _item_payload(by_key[key])) for key in order]
    chunks = [rows[i:i + WRITE_BATCH_SIZE] for i in range(0, len(rows), WRITE_BATCH_SIZE)]
    moved = 0
    for chunk in reversed(chunks):
        answers = post_items(adapter, f"/v1/sync/lists/{resource.id}/items/reorder", chunk, "playlists")
        failed = [answer for answer in answers.values() if answer.get("status") not in ("ok", "already")]
        if failed:
            log(PROVIDER, "playlists", "warn", "reorder_failed", list_id=resource.id, reason=item_reason(failed[0]))
            return {"ok": False, "count": moved, "reordered": moved, "error": item_reason(failed[0])}
        moved += sum(1 for answer in answers.values() if answer.get("status") == "ok")
    log(PROVIDER, "playlists", "info", "reorder_done", list_id=resource.id, moved=moved)
    return {"ok": True, "count": moved, "reordered": moved}
