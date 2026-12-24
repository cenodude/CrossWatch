# providers/sync/nuvio/_feed.py
# CrossWatch - Saved copies of large Nuvio tables, kept current with the Nuvio change feeds
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import base64
import hashlib
import json
import os
import tempfile
import threading
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cw_platform import capture_mode
from cw_platform.config_base import state_dir
from providers.auth._auth_NUVIO import NuvioInvalidResponse, NuvioServiceUnavailable
from providers.sync._log import log
from providers.sync._pagination import page_numbers

from . import _common

SCHEMA = 1
EVENT_PAGE = 1000
OVERLAP = 500
MIN_EVENT_PAGES = 5
FOLLOW_ATTEMPTS = 4

Pages = Callable[[], Iterable[list[Mapping[str, Any]]]]


@dataclass(frozen=True)
class Feed:
    table: str
    rpc: str
    key: tuple[str, ...]
    fields: tuple[str, ...]
    keep_above: int


FEEDS = {
    "library": Feed("library_items", "library", ("content_id", "content_type"),
                    ("content_id", "content_type", "name", "poster", "poster_shape", "background", "logo", "description", "release_info",
                     "imdb_rating", "genres", "addon_base_url", "added_at", "status", "status_updated_at"), 1500),
    "history": Feed("watched_items", "watched_items", ("content_id", "season", "episode"),
                    ("content_id", "content_type", "title", "season", "episode", "watched_at"), 2700),
    "progress": Feed("watch_progress", "watch_progress", ("progress_key",),
                     ("progress_key", "content_id", "content_type", "video_id", "season", "episode", "position", "duration", "last_watched"), 3000),
}


@dataclass
class Store:
    cursor: int
    since: int
    rows: dict[tuple[Any, ...], dict[str, Any]]


_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


def _account_id(token: Any) -> str:
    try:
        claims = str(token).split(".")[1]
        data = json.loads(base64.urlsafe_b64decode(claims + "=" * (-len(claims) % 4)))
        return str(data.get("sub") or "").strip()
    except (IndexError, ValueError, AttributeError):
        return ""


def feed_path(adapter: Any, kind: str) -> Path | None:
    config = getattr(adapter, "config", None) or getattr(adapter, "raw_cfg", None) or {}
    block = _common.configured_block(config, getattr(adapter, "instance_id", "default"))
    account = _account_id(block.get("access_token"))
    if not account or not callable(getattr(getattr(adapter, "client", None), "count_rows", None)):
        return None
    identity = json.dumps([str(block.get("base_url") or ""), account, _common.selected_profile_id(adapter)])
    return state_dir() / f"nuvio_feed.{hashlib.sha256(identity.encode()).hexdigest()[:32]}.{kind}.json"


def _lock(path: Path) -> threading.Lock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(str(path), threading.Lock())


def _key(feed: Feed, row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in feed.key)


def _keyed(feed: Feed, rows: Iterable[Mapping[str, Any]]) -> dict[tuple[Any, ...], dict[str, Any]]:
    return {_key(feed, row): {field: row[field] for field in feed.fields if field in row} for row in rows}


def _load(feed: Feed, path: Path) -> Store | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data["schema"] != SCHEMA or type(data["cursor"]) is not int or type(data["since"]) is not int:
            return None
        return Store(data["cursor"], data["since"], {_key(feed, row): row for row in data["rows"]})
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def _forget(path: Path) -> None:
    if capture_mode.active("NUVIO"):
        return
    try:
        path.unlink(missing_ok=True)
    except OSError:
        log("NUVIO", "feed", "warn", "feed_file_delete_failed")


def _save(path: Path, store: Store) -> None:
    if capture_mode.active("NUVIO"):
        return
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=path.stem, suffix=".tmp", delete=False) as handle:
            temporary = handle.name
            json.dump({"schema": SCHEMA, "cursor": store.cursor, "since": store.since, "rows": list(store.rows.values())}, handle,
                      ensure_ascii=False, separators=(",", ":"))
        os.replace(temporary, path)
        temporary = None
    except OSError:
        log("NUVIO", "feed", "warn", "feed_file_save_failed")
    finally:
        if temporary is not None:
            try:
                Path(temporary).unlink(missing_ok=True)
            except OSError:
                pass


def _cursor(adapter: Any, feed: Feed) -> int:
    value = _common.rpc(adapter, f"sync_get_{feed.rpc}_delta_cursor", {"p_profile_id": _common.selected_profile_id(adapter)})
    if type(value) is not int or value < 0:
        raise NuvioInvalidResponse("nuvio_feed_invalid")
    return value


def _events(adapter: Any, feed: Feed, since: int) -> list[Mapping[str, Any]]:
    data = _common.rpc(adapter, f"sync_pull_{feed.rpc}_delta",
                       {"p_profile_id": _common.selected_profile_id(adapter), "p_since_event_id": since, "p_limit": EVENT_PAGE})
    if not isinstance(data, list):
        raise NuvioInvalidResponse("nuvio_feed_invalid")
    for event in data:
        number = event.get("event_id") if isinstance(event, Mapping) else None
        if type(number) is not int or number <= since or event.get("operation") not in ("upsert", "delete"):
            raise NuvioInvalidResponse("nuvio_feed_invalid")
        since = number
    return data


def _apply(adapter: Any, feed: Feed, store: Store) -> bool:
    since, seen = store.since, []
    for page in page_numbers():
        if page > max(MIN_EVENT_PAGES, len(store.rows) // EVENT_PAGE):
            return False
        events = _events(adapter, feed, since)
        for event in events:
            if event["operation"] == "delete":
                store.rows.pop(_key(feed, event), None)
            else:
                store.rows.update(_keyed(feed, [event]))
        seen.extend(event["event_id"] for event in events)
        if len(events) < EVENT_PAGE:
            break
        since = seen[-1]
    if seen:
        store.cursor = max(store.cursor, seen[-1])
    if len(seen) > OVERLAP:
        store.since = seen[-OVERLAP - 1]
    return True


def _follow(adapter: Any, feed: Feed, store: Store) -> bool:
    for attempt in range(FOLLOW_ATTEMPTS):
        cursor = _cursor(adapter, feed)
        if cursor < store.cursor or attempt and cursor == store.cursor:
            return False
        if cursor > store.cursor and not _apply(adapter, feed, store):
            return False
        query = f"select=content_id&profile_id=eq.{_common.selected_profile_id(adapter)}&limit=1"
        if adapter.client.count_rows(f"/rest/v1/{feed.table}?{query}") == len(store.rows):
            return True
    return False


def _full_read(adapter: Any, feed: Feed, pages: Pages) -> tuple[list[Mapping[str, Any]], int | None]:
    rows: list[Mapping[str, Any]] = []
    for page in pages():
        rows.extend(page)
        if len(rows) > feed.keep_above:
            break
    else:
        return rows, None
    try:
        cursor = _cursor(adapter, feed)
    except (NuvioServiceUnavailable, NuvioInvalidResponse):
        cursor = None
    return [row for page in pages() for row in page], cursor


def feed_rows(adapter: Any, kind: str, pages: Pages) -> list[Mapping[str, Any]]:
    path = feed_path(adapter, kind)
    if path is None:
        return [row for page in pages() for row in page]
    feed = FEEDS[kind]
    with _lock(path):
        store = _load(feed, path)
        if store is not None:
            before = store.cursor
            try:
                current = _follow(adapter, feed, store)
            except (NuvioServiceUnavailable, NuvioInvalidResponse) as exc:
                log("NUVIO", "feed", "warn", "feed_unavailable", kind=kind, error_type=exc.__class__.__name__)
                current = False
            if current:
                if len(store.rows) <= feed.keep_above:
                    _forget(path)
                elif store.cursor != before:
                    _save(path, store)
                log("NUVIO", "feed", "info", "feed_caught_up", kind=kind, rows=len(store.rows), changed=store.cursor != before)
                profile_id = _common.selected_profile_id(adapter)
                return [{**row, "profile_id": profile_id} for row in store.rows.values()]
        rows, cursor = _full_read(adapter, feed, pages)
        if len(rows) <= feed.keep_above:
            if store is not None:
                _forget(path)
        elif cursor is not None:
            _save(path, Store(cursor, cursor, _keyed(feed, rows)))
        log("NUVIO", "feed", "info", "feed_full_read", kind=kind, rows=len(rows))
        return rows
