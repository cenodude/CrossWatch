# providers/sync/bingebase/_playlists.py
# CrossWatch - BingeBase own lists as playlists: reads from the change feed copy, create, rename, items and order
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from cw_platform.id_map import canonical_key
from cw_platform.playlists import PlaylistItem, PlaylistResource, PlaylistSnapshot, PlaylistUnavailableError
from providers.sync._log import log

from ._common import (
    PROVIDER, WRITE_BATCH_SIZE, BingeBaseSyncError, _idempotency_key, body_of, collect_payloads, feed_snapshot,
    forget_run_feed, int_value, item_reason, post_items, row_item, target_payload, write_result,
)
from . import _common

MEDIA_TYPES = ("movies", "shows")
LISTS_PATH = "/users/me/lists"


def _resource(adapter: Any, row: Mapping[str, Any]) -> PlaylistResource | None:
    list_id = str(row.get("id") or "").strip()
    if not list_id:
        return None
    extra: dict[str, Any] = {"privacy": str(row.get("privacy") or "public")}
    count = int_value(row.get("item_count"))
    if count >= 0:
        extra["item_count"] = count
    for field in ("updated_at", "description"):
        if row.get(field):
            extra[field] = row[field]
    return PlaylistResource(provider=PROVIDER, id=list_id, name=str(row.get("name") or "").strip() or list_id,
                            instance=str(getattr(adapter, "instance_id", None) or "default"), can_read=True,
                            can_add=True, can_remove=True, can_reorder=True, media_types=MEDIA_TYPES, extra=extra)


def _sorted_lists(store: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    lists = [row for row in (store.get("lists") or {}).values() if isinstance(row, Mapping)]
    return sorted(lists, key=lambda row: (int_value(row.get("position"), 1 << 30), str(row.get("name") or "").lower()))


def list_resources(adapter: Any) -> list[PlaylistResource]:
    out = [res for row in _sorted_lists(feed_snapshot(adapter)) if (res := _resource(adapter, row)) is not None]
    log(PROVIDER, "playlists", "info", "list_resources_done", count=len(out))
    return out


def _own(adapter: Any, playlist_id: Any) -> tuple[PlaylistResource, Mapping[str, Any]]:
    store = feed_snapshot(adapter)
    list_id = str(playlist_id or "").strip()
    row = (store.get("lists") or {}).get(list_id)
    resource = _resource(adapter, row) if isinstance(row, Mapping) else None
    if resource is None:
        raise PlaylistUnavailableError(f"BingeBase list {list_id or '?'} is not one of your lists")
    return resource, store


def get_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    resource, store = _own(adapter, playlist_id)
    entries = [row for row in ((store.get("list_items") or {}).get(resource.id) or {}).values() if isinstance(row, Mapping)]
    entries.sort(key=lambda row: (int_value(row.get("rank"), 1 << 30), str(row.get("listed_at") or "")))
    items: list[PlaylistItem] = []
    for row in entries:
        try:
            item = row_item(row)
        except BingeBaseSyncError as exc:
            log(PROVIDER, "playlists", "warn", "row_skipped", list_id=resource.id, reason=exc.reason)
            continue
        items.append(PlaylistItem.from_media(item, position=len(items) + 1, provider_media_id=item.get("_bingebase_id")))
    log(PROVIDER, "playlists", "info", "snapshot_done", list_id=resource.id, count=len(items))
    return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)


def _single(adapter: Any, path: str, entry: Mapping[str, Any]) -> Mapping[str, Any]:
    body = {"items": [dict(entry)]}
    data = body_of(_common.request(adapter, "POST", path, json=body, headers={"Idempotency-Key": _idempotency_key(path, body)}))
    results = data.get("results") if isinstance(data, Mapping) else None
    answer = results[0] if isinstance(results, list) and results and isinstance(results[0], Mapping) else None
    if answer is None:
        raise BingeBaseSyncError("invalid_write_answer")
    forget_run_feed(adapter)
    return answer


def _refused(answer: Mapping[str, Any], action: str) -> RuntimeError:
    reason = str(answer.get("reason") or answer.get("status") or "rejected")
    messages = {"system_list_name": "BingeBase keeps Watchlist, Favorites and Bingelist as system lists, pick another name",
                "same_name": "BingeBase already has a list with that name", "no_such_list": "The list no longer exists in BingeBase"}
    return RuntimeError(messages.get(reason, f"BingeBase refused to {action} the list ({reason})"))


def create(adapter: Any, name: str, *, media_type: str | None = None, items: Sequence[Mapping[str, Any]] | None = None,
           privacy: str | None = None, dry_run: bool = False) -> PlaylistResource:
    title = str(name or "").strip()[:100]
    if not title:
        raise ValueError("playlist name required")
    visibility = "public" if str(privacy or "").strip().lower() == "public" else "private"
    if dry_run:
        return PlaylistResource(provider=PROVIDER, id="", name=title, instance=str(getattr(adapter, "instance_id", None) or "default"),
                                can_add=True, can_remove=True, can_reorder=True, media_types=MEDIA_TYPES, extra={"privacy": visibility})
    answer = _single(adapter, LISTS_PATH, {"name": title, "privacy": visibility})
    if answer.get("status") != "added" or not isinstance(answer.get("list"), Mapping):
        raise _refused(answer, "create")
    resource = _resource(adapter, answer["list"])
    if resource is None:
        raise BingeBaseSyncError("create_returned_no_id")
    if items:
        _items_write(adapter, resource, items, remove=False)
    log(PROVIDER, "playlists", "info", "create_done", list_id=resource.id)
    return resource


def rename(adapter: Any, playlist_id: Any, name: str, *, dry_run: bool = False) -> PlaylistResource:
    title = str(name or "").strip()[:100]
    if not title:
        raise ValueError("playlist name required")
    resource, _ = _own(adapter, playlist_id)
    if dry_run:
        return PlaylistResource(provider=PROVIDER, id=resource.id, name=title, instance=resource.instance, kind=resource.kind,
                                can_add=True, can_remove=True, can_reorder=True, media_types=resource.media_types,
                                extra=dict(resource.extra))
    answer = _single(adapter, f"{LISTS_PATH}/update", {"id": resource.id, "name": title})
    if answer.get("status") not in ("updated", "existing"):
        raise _refused(answer, "rename")
    renamed = _resource(adapter, answer["list"]) if isinstance(answer.get("list"), Mapping) else None
    log(PROVIDER, "playlists", "info", "rename_done", list_id=resource.id)
    return renamed or resource


def _item_payload(item: Mapping[str, Any]) -> dict[str, Any]:
    return target_payload(item, kinds=("movie", "show"))


def _items_write(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]], *, remove: bool) -> dict[str, Any]:
    resource = playlist_id if isinstance(playlist_id, PlaylistResource) else _own(adapter, playlist_id)[0]
    seen: set[str] = set()
    unique = []
    for item in items or []:
        key = canonical_key(item) if isinstance(item, Mapping) else ""
        if key and key not in seen:
            seen.add(key)
            unique.append(item)
    rows, unresolved = collect_payloads("playlists", unique, canonical_key, _item_payload)
    path = f"{LISTS_PATH}/{resource.id}/items" + ("/remove" if remove else "")
    answers = post_items(adapter, path, rows, "playlists") if rows else {}
    confirmed, unresolved = write_result("playlists", answers, unresolved, op="remove" if remove else "add")
    return {"ok": not unresolved, "count": len(confirmed), "confirmed_keys": confirmed,
            "unresolved_keys": [row["key"] for row in unresolved], "unresolved": unresolved}


def add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return _items_write(adapter, playlist_id, items, remove=False)


def remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return _items_write(adapter, playlist_id, items, remove=True)


def reorder(adapter: Any, playlist_id: Any, ordered_keys: Sequence[str]) -> dict[str, Any]:
    snapshot = get_snapshot(adapter, playlist_id)
    resource = snapshot.resource
    by_key = {it.key: it.item for it in snapshot.items if it.key}
    wanted = [key for key in dict.fromkeys(str(k or "").strip() for k in ordered_keys or []) if key in by_key]
    current = [it.key for it in snapshot.items if it.key]
    order = wanted + [key for key in current if key not in wanted]
    if not order or order == current:
        return {"ok": True, "count": 0, "reordered": 0}
    rows = [(key, _item_payload(by_key[key])) for key in order]
    chunks = [rows[i:i + WRITE_BATCH_SIZE] for i in range(0, len(rows), WRITE_BATCH_SIZE)]
    moved = 0
    for chunk in reversed(chunks):
        answers = post_items(adapter, f"{LISTS_PATH}/{resource.id}/items/reorder", chunk, "playlists")
        failed = [answer for answer in answers.values() if answer.get("status") not in ("updated", "existing")]
        if failed:
            log(PROVIDER, "playlists", "warn", "reorder_failed", list_id=resource.id, reason=item_reason(failed[0]))
            return {"ok": False, "count": moved, "reordered": moved, "error": item_reason(failed[0])}
        moved += sum(1 for answer in answers.values() if answer.get("status") == "updated")
    log(PROVIDER, "playlists", "info", "reorder_done", list_id=resource.id, moved=moved)
    return {"ok": True, "count": moved, "reordered": moved}
