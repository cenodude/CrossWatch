# providers/sync/kitsu/_watchlist.py
# CrossWatch - Kitsu planned anime watchlist
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any
from cw_platform import manual_mode
from cw_platform.id_map import canonical_key
from ._common import apply_items, media_item, number

BULK_MAX = 100


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    out = {}
    for entry, media in adapter.client.entries():
        if entry["attributes"].get("status") == "planned":
            item = media_item(adapter, media)
            if entry["attributes"].get("createdAt"):
                item["added_at"] = str(entry["attributes"]["createdAt"])
            out[canonical_key(item)] = item
    return out


def _has_data(attr: Any) -> bool:
    return bool(number(attr.get("progress")) or attr.get("ratingTwenty") is not None or any(
        attr.get(key) for key in ("notes", "reconsumeCount", "reconsuming", "private", "startedAt", "finishedAt")
    ))


def _add(adapter: Any, item: Any, ident: str, episode: int) -> None:
    if item.get("type") not in ("movie", "show"):
        raise ValueError("unsupported_media_type")
    entry = adapter.client.lookup(ident)
    paused = bool(entry) and manual_mode.active("KITSU") and entry["attributes"].get("status") == "on_hold" and not number(
        entry["attributes"].get("progress"))
    if entry and entry["attributes"].get("status") != "planned" and not paused:
        raise ValueError("existing_watch_status_preserved")
    if paused:
        adapter.client.save(ident, entry, {"status": "planned"})
    if not entry:
        adapter.client.save(ident, None, {"status": "planned"})


def add(adapter: Any, items: Any) -> dict[str, Any]:
    return apply_items(adapter, "watchlist", items, _add)


def remove(adapter: Any, items: Any) -> dict[str, Any]:
    holds: list[tuple[str, Any]] = []
    deletes: list[tuple[str, Any]] = []

    def plan(adapter: Any, item: Any, ident: str, episode: int) -> None:
        if item.get("type") not in ("movie", "show"):
            raise ValueError("unsupported_media_type")
        entry = adapter.client.lookup(ident)
        if not entry or entry["attributes"].get("status") != "planned":
            return
        (holds if _has_data(entry["attributes"]) else deletes).append((str(entry["id"]), item))

    def flush() -> list[tuple[Any, Exception]]:
        failed: list[tuple[Any, Exception]] = []
        for rows, write in ((holds, lambda ids: adapter.client.bulk_status(ids, "on_hold")), (deletes, adapter.client.bulk_delete)):
            grouped: dict[str, list[Any]] = {}
            for entry_id, item in rows:
                grouped.setdefault(entry_id, []).append(item)
            entry_ids = list(grouped)
            for start in range(0, len(entry_ids), BULK_MAX):
                chunk = entry_ids[start:start + BULK_MAX]
                try:
                    write(chunk)
                except Exception as exc:
                    failed.extend((item, exc) for entry_id in chunk for item in grouped[entry_id])
        return failed

    return apply_items(adapter, "watchlist", items, plan, flush)
