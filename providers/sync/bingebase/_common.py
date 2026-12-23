# providers/sync/bingebase/_common.py
# CrossWatch - BingeBase requests, change feed copy and stored rows
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from cw_platform import bingebase_http as bb_http, capture_mode
from cw_platform.config_base import CONFIG_BASE
from cw_platform.history_dates import is_unknown_watch
from cw_platform.history_events import history_epoch_from_item
from cw_platform.id_map import canonical_key
from cw_platform.log_context import log_run_id
from cw_platform.reason_catalog import OUTCOMES
from cw_platform.run_control import raise_if_cancelled
from providers.auth import _auth_BINGEBASE as auth
from providers.sync._log import log

PROVIDER = "BINGEBASE"
SCHEMA = 1
FEED_PAGE_SIZE = 500
READ_PAGE_SIZE = 1000
ROW_FEATURES = ("history", "ratings", "status")
FEATURES = ROW_FEATURES + ("lists",)
FULL_READ_PATHS = {"history": "/sync/history", "ratings": "/sync/ratings", "status": "/sync/status"}
LISTS_PATH = "/users/me/lists"
ITEM_TYPES = ("movie", "show", "season", "episode")
FEED_IDLE_WAITS = 6
FEED_MAX_PAUSE_S = 10.0
CURSOR_REFRESH_S = 7 * 86400
ID_SOURCES = ("tmdb", "imdb", "tvdb")
WRITE_BATCH_SIZE = 500
HISTORY_BATCH_SIZE = 250
DEFERRED_RETRY_MAX_S = 10.0
OK_STATUSES = ("added", "updated", "existing", "removed")
RETRY_DEFERRED = ("time_budget", "conflict", "server_error")

_STATE_LOCK = threading.Lock()
_FEED_LOCKS: dict[str, threading.RLock] = {}
_FEED_RUNS: dict[str, tuple[str, str]] = {}


_UNREADABLE = "BingeBase sent an answer CrossWatch could not read, try again later"
_MESSAGES = {
    "invalid_json": _UNREADABLE, "invalid_page": _UNREADABLE, "incomplete_page": _UNREADABLE,
    "invalid_feed_page": _UNREADABLE, "invalid_last_activities": _UNREADABLE, "invalid_list_row": _UNREADABLE,
    "invalid_write_answer": "BingeBase did not confirm the changes, they are retried on the next run",
    "invalid_api_path": "CrossWatch built an invalid BingeBase request",
    "unsupported_feature": "BingeBase does not support this feature",
    "ambiguous_provider_instance": "More than one BingeBase profile uses this account, pick the profile in the pair",
    "duplicate_history_identity": "BingeBase returned two plays with the same identity",
    "create_returned_no_id": "BingeBase created the list but did not return its id",
    "status_transition_blocked": "BingeBase sets this status itself",
    "pro_required": "BingeBase resume points need a PRO account",
}


class BingeBaseSyncError(RuntimeError):
    def __init__(self, reason: str, *, status: int = 0, retry_after: float = 0, detail: str = "", message: str = ""):
        super().__init__(message or _MESSAGES.get(reason) or (f"{reason}: {detail}" if detail else reason))
        self.reason = reason
        self.status_code = status
        self.retry_after = retry_after
        self.detail = detail


def _wait_text(seconds: float) -> str:
    total = max(1, int(round(seconds)))
    if total < 90:
        return f"{total}s"
    minutes = (total + 59) // 60
    if minutes < 90:
        return f"{minutes} min"
    return f"{minutes // 60} h {minutes % 60} min"


def limit_message(policy: str, retry_after: float) -> str:
    if policy == bb_http.DAY_POLICY:
        return "BingeBase daily request limit reached, resets at 00:00 UTC"
    if policy == bb_http.UNAVAILABLE_POLICY:
        return f"BingeBase is busy, try again in {_wait_text(retry_after)}"
    return f"BingeBase request limit reached, try again in {_wait_text(retry_after)}"


def _limit_error(policy: str, retry_after: float) -> BingeBaseSyncError:
    log(PROVIDER, "http", "warn", "rate_limited", policy=policy, retry_after=int(retry_after))
    return BingeBaseSyncError("rate_limited", status=429, retry_after=retry_after, detail=policy,
                              message=limit_message(policy, retry_after))


def int_value(value: Any, default: int = -1) -> int:
    if isinstance(value, bool):
        return default
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return default


def provider_block(adapter: Any) -> dict[str, Any]:
    return auth.provider_block(adapter.config, adapter.instance_id)


def account_key(adapter: Any) -> str:
    return bb_http.account_key(provider_block(adapter), adapter.instance_id)


def _problem_code(response: Any) -> str:
    try:
        body = response.json()
    except (ValueError, TypeError):
        return ""
    if not isinstance(body, Mapping):
        return ""
    return str(body.get("code") or body.get("error") or "").strip()


_RECONNECT = "BingeBase access expired or was revoked, connect again in Settings"


def request(adapter: Any, method: str, path: str, *, background: bool = True, **kwargs: Any) -> Any:
    if not path.startswith("/") or path.startswith("//"):
        raise BingeBaseSyncError("invalid_api_path")
    if background:
        raise_if_cancelled()
    try:
        response = auth.request_with_auth(adapter.session, method, auth.API_BASE + path, cfg=adapter.config,
                                          instance_id=adapter.instance_id, timeout=20, max_retries=1,
                                          background=background, **kwargs)
    except bb_http.LimitReached as exc:
        raise _limit_error(exc.policy, exc.retry_after) from None
    except auth.BingeBaseAuthError as exc:
        raise BingeBaseSyncError(str(exc) or "auth_failed", status=401, message=_RECONNECT) from None
    except requests.RequestException as exc:
        raise BingeBaseSyncError("request_failed", detail=type(exc).__name__,
                                 message="Could not reach BingeBase, try again later") from None
    status = int(getattr(response, "status_code", 0) or 0)
    if 200 <= status < 300 or status == 304:
        return response
    code = _problem_code(response)
    retry = bb_http.retry_after_seconds(getattr(response, "headers", None))
    log(PROVIDER, "http", "warn", "request_rejected", method=method, path=path.split("?")[0], status=status, code=code or None)
    limit = auth.limit_of(response)
    if limit:
        raise _limit_error(limit, retry)
    if status in (500, 502, 503, 504):
        raise BingeBaseSyncError(code or "unavailable", status=status, retry_after=retry,
                                 message="BingeBase is temporarily unavailable, try again later")
    if status == 401:
        raise BingeBaseSyncError(code or "invalid_token", status=status, message=_RECONNECT)
    if status == 403 and code == "insufficient_scope":
        raise BingeBaseSyncError(code, status=status, message=_RECONNECT)
    raise BingeBaseSyncError(code or "request_rejected", status=status, retry_after=retry,
                             message=f"BingeBase refused the request ({code or f'HTTP {status}'})")


def body_of(response: Any) -> Any:
    try:
        return response.json()
    except (ValueError, TypeError) as exc:
        raise BingeBaseSyncError("invalid_json") from exc


def _pause(seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while (left := deadline - time.monotonic()) > 0:
        raise_if_cancelled()
        time.sleep(min(0.5, left))


def read_pages(adapter: Any, path: str, params: Mapping[str, Any] | None = None, progress: Any = None) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        query: dict[str, Any] = {**(params or {}), "limit": READ_PAGE_SIZE}
        if cursor:
            query["cursor"] = cursor
        page = body_of(request(adapter, "GET", path, params=query))
        items = page.get("items") if isinstance(page, Mapping) else None
        if not isinstance(items, list):
            raise BingeBaseSyncError("invalid_page", detail=path)
        rows.extend(row for row in items if isinstance(row, dict))
        if progress is not None:
            progress(len(items))
        if page.get("complete") is True:
            return rows
        cursor = page.get("next_cursor")
        if not isinstance(cursor, str) or not cursor:
            raise BingeBaseSyncError("incomplete_page", detail=path)


def last_activities(adapter: Any) -> dict[str, Any]:
    data = body_of(request(adapter, "GET", "/sync/last_activities"))
    cursor = data.get("cursor") if isinstance(data, Mapping) else None
    features = data.get("features") if isinstance(data, Mapping) else None
    if not isinstance(cursor, str) or not cursor or not isinstance(features, Mapping):
        raise BingeBaseSyncError("invalid_last_activities")
    tokens: dict[str, str] = {}
    for name, entry in features.items():
        token = entry.get("token") if isinstance(entry, Mapping) else None
        if isinstance(token, str) and token:
            tokens[str(name)] = token
    playback = data.get("playback")
    token = playback.get("token") if isinstance(playback, Mapping) else None
    if isinstance(token, str) and token:
        tokens["playback"] = token
    return {"cursor": cursor, "tokens": tokens}


def own_ids(item: Mapping[str, Any]) -> Mapping[str, Any]:
    kind = str(item.get("type") or "")
    inner = item.get(kind)
    if isinstance(inner, Mapping) and isinstance(inner.get("ids"), Mapping):
        return inner["ids"]
    ids = item.get("ids")
    return ids if isinstance(ids, Mapping) else {}


def title_key(item: Any) -> str:
    if not isinstance(item, Mapping) or item.get("type") not in ITEM_TYPES:
        return ""
    native = int_value(own_ids(item).get("bingebase"))
    return f"{item['type']}:{native}" if native > 0 else ""


def row_key(feature: str, item: Any) -> str:
    if feature == "history":
        play = str(item.get("play_id") or "").strip() if isinstance(item, Mapping) else ""
        return play if play and play != "None" else ""
    return title_key(item)


def _list_id(item: Any) -> str:
    if not isinstance(item, Mapping):
        return ""
    nested = item.get("list")
    raw = item.get("list_id") or (nested.get("id") if isinstance(nested, Mapping) else None)
    if raw is None and item.get("type") not in ITEM_TYPES:
        raw = item.get("id")
    text = str(raw or "").strip()
    return text if text and text != "None" else ""


def feed_identity(adapter: Any) -> str:
    return f"{account_key(adapter)}|{adapter.instance_id}"


def feed_lock(adapter: Any) -> threading.RLock:
    with _STATE_LOCK:
        return _FEED_LOCKS.setdefault(feed_identity(adapter), threading.RLock())


def feed_path(adapter: Any) -> Path:
    digest = hashlib.sha256(feed_identity(adapter).encode()).hexdigest()
    return CONFIG_BASE() / "state" / "bingebase" / f"{digest}.json"


def _empty_store() -> dict[str, Any]:
    return {"schema": SCHEMA, "cursor": None, "cursor_at": 0, "tokens": {}, "paused": [],
            "rows": {name: {} for name in ROW_FEATURES}, "lists": {}, "list_items": {}}


def _valid_store(data: Any) -> bool:
    if not isinstance(data, dict) or data.get("schema") != SCHEMA or not isinstance(data.get("cursor"), str):
        return False
    rows = data.get("rows")
    return (isinstance(rows, dict) and all(isinstance(rows.get(name), dict) for name in ROW_FEATURES)
            and isinstance(data.get("tokens"), dict) and isinstance(data.get("lists"), dict)
            and isinstance(data.get("list_items"), dict))


def _read_store(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return _empty_store()
    return data if _valid_store(data) else _empty_store()


def _capture_path(adapter: Any) -> Path:
    path = feed_path(adapter)
    return path.with_name(f"{path.stem}.capture.json")


def _read_capture(path: Path, capture_run: str) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    store = data.get("store") if isinstance(data, dict) and data.get("capture") == capture_run else None
    return store if _valid_store(store) else None


def _same_content(path: Path, text: str) -> bool:
    try:
        return path.read_text(encoding="utf-8") == text
    except (OSError, ValueError):
        return False


def _save_store(path: Path, store: Mapping[str, Any]) -> bool:
    temporary: str | None = None
    text = json.dumps(store)
    if _same_content(path, text):
        return True
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False) as handle:
            temporary = handle.name
            handle.write(text)
        os.replace(temporary, path)
        temporary = None
        return True
    except OSError:
        log(PROVIDER, "feed", "warn", "feed_cache_write_failed")
        return False
    finally:
        if temporary is not None:
            try:
                Path(temporary).unlink(missing_ok=True)
            except OSError:
                pass


class _FeedRun:
    def __init__(self) -> None:
        self.resets: set[str] = set()
        self.lists_changed = False
        self.list_ids: set[str] = set()
        self.unnamed_list = False
        self.applied = 0


def apply_entry(store: dict[str, Any], entry: Any, run: _FeedRun) -> None:
    if not isinstance(entry, Mapping):
        log(PROVIDER, "feed", "warn", "feed_entry_skipped", reason="not_an_object")
        return
    feature, op = str(entry.get("feature") or ""), str(entry.get("op") or "")
    if feature not in FEATURES:
        return
    if op == "reset":
        run.resets.add(feature)
        return
    item = entry.get("item")
    if op not in ("upsert", "delete") or not isinstance(item, Mapping):
        log(PROVIDER, feature, "warn", "feed_entry_skipped", op=op or None, reason="unknown_shape")
        return
    if feature == "lists":
        run.lists_changed = True
        list_id = _list_id(item)
        if list_id:
            run.list_ids.add(list_id)
        else:
            run.unnamed_list = True
        return
    key = row_key(feature, item)
    if not key:
        log(PROVIDER, feature, "warn", "feed_entry_skipped", op=op, reason="missing_key")
        return
    rows = store["rows"][feature]
    if op == "upsert":
        rows[key] = dict(item)
    elif entry.get("cause") == "catalog":
        if isinstance(rows.get(key), dict):
            rows[key] = {**rows[key], "_catalog_deleted": True}
    else:
        rows.pop(key, None)


def _read_feed(adapter: Any, store: dict[str, Any], run: _FeedRun, tick: Any) -> bool:
    cursor = str(store["cursor"])
    idle = 0
    while True:
        raise_if_cancelled()
        response = request(adapter, "GET", "/sync/changes", params={"cursor": cursor, "limit": FEED_PAGE_SIZE})
        page = body_of(response)
        items = page.get("items") if isinstance(page, Mapping) else None
        if not isinstance(items, list):
            raise BingeBaseSyncError("invalid_feed_page")
        for entry in items:
            apply_entry(store, entry, run)
        run.applied += len(items)
        if tick is not None and items:
            tick(len(items))
        next_cursor = page.get("next_cursor")
        caught_up = page.get("caught_up") is True
        if isinstance(next_cursor, str) and next_cursor:
            cursor = next_cursor
        elif not caught_up:
            raise BingeBaseSyncError("invalid_feed_page", detail="missing_cursor")
        paused = [str(name) for name in page.get("paused_features") or [] if isinstance(name, str)]
        store["paused"] = paused
        if caught_up:
            store["cursor"] = cursor
            return int_value(page.get("lag_seconds"), 0) == 0 and not paused
        idle = idle + 1 if not items else 0
        if idle >= FEED_IDLE_WAITS:
            store["cursor"] = cursor
            log(PROVIDER, "feed", "warn", "feed_publication_pending", changes=run.applied, waited=idle, paused=paused or None)
            return False
        if idle:
            wait = bb_http.retry_after_seconds(getattr(response, "headers", None))
            _pause(min(wait, FEED_MAX_PAUSE_S) if wait > 0 else 1.0)


def _list_mark(row: Any) -> tuple[Any, Any]:
    return (row.get("updated_at"), row.get("item_count")) if isinstance(row, Mapping) else (None, None)


def _read_list_items(adapter: Any, list_id: str, tick: Any) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in read_pages(adapter, f"{LISTS_PATH}/{list_id}/items", progress=tick):
        key = title_key(row)
        if key:
            out[key] = row
    return out


def _refresh_lists(adapter: Any, store: dict[str, Any], tick: Any, *, every: bool = False,
                   named: set[str] | None = None) -> None:
    fresh: dict[str, dict[str, Any]] = {}
    for row in read_pages(adapter, LISTS_PATH, progress=tick):
        list_id = str(row.get("id") or "").strip()
        if not list_id:
            raise BingeBaseSyncError("invalid_list_row")
        fresh[list_id] = row
    old_lists, old_items = store["lists"], store["list_items"]
    items: dict[str, dict[str, Any]] = {}
    for list_id, row in fresh.items():
        kept = old_items.get(list_id)
        stale = (every or list_id in (named or ()) or not isinstance(kept, dict)
                 or _list_mark(old_lists.get(list_id)) != _list_mark(row))
        items[list_id] = _read_list_items(adapter, list_id, tick) if stale else kept
    store["lists"], store["list_items"] = fresh, items


def _full_read(adapter: Any, store: dict[str, Any], features: set[str], tick: Any) -> None:
    for feature in ROW_FEATURES:
        if feature not in features:
            continue
        rows: dict[str, dict[str, Any]] = {}
        for row in read_pages(adapter, FULL_READ_PATHS[feature], progress=tick):
            key = row_key(feature, row)
            if key:
                rows[key] = row
        store["rows"][feature] = rows
    if "lists" in features:
        _refresh_lists(adapter, store, tick, every=True)


def _set_tokens(store: dict[str, Any], tokens: Mapping[str, str], features: Any) -> None:
    for feature in features:
        token = tokens.get(feature)
        if token and feature not in store.get("paused", []):
            store["tokens"][feature] = token
        else:
            store["tokens"].pop(feature, None)


def _bootstrap(adapter: Any, acts: Mapping[str, Any], tick: Any) -> dict[str, Any]:
    store = _empty_store()
    store["cursor"] = acts["cursor"]
    store["cursor_at"] = int(time.time())
    _full_read(adapter, store, set(FEATURES), tick)
    _set_tokens(store, acts["tokens"], FEATURES)
    log(PROVIDER, "feed", "info", "feed_full_read", **{name: len(store["rows"][name]) for name in ROW_FEATURES},
        lists=len(store["lists"]))
    return store


def _changed(store: Mapping[str, Any], tokens: Mapping[str, str]) -> list[str]:
    stored = store.get("tokens") or {}
    return [name for name in FEATURES if not tokens.get(name) or stored.get(name) != tokens.get(name)]


def _follow(adapter: Any, store: dict[str, Any], acts: Mapping[str, Any], tick: Any) -> dict[str, Any]:
    changed = _changed(store, acts["tokens"])
    if not changed and time.time() - float(store.get("cursor_at") or 0) < CURSOR_REFRESH_S:
        return store
    run = _FeedRun()
    settled = _read_feed(adapter, store, run, tick)
    store["cursor_at"] = int(time.time())
    if run.resets:
        log(PROVIDER, "feed", "info", "feed_reset", features=sorted(run.resets))
        _full_read(adapter, store, run.resets, tick)
    if run.lists_changed and "lists" not in run.resets:
        _refresh_lists(adapter, store, tick, every=run.unnamed_list, named=run.list_ids)
    if settled:
        _set_tokens(store, acts["tokens"], FEATURES)
    else:
        _set_tokens(store, {}, run.resets)
    log(PROVIDER, "feed", "info", "feed_caught_up", changes=run.applied, changed=changed or None,
        settled=settled, paused=store.get("paused") or None)
    return store


def _capture_run() -> str:
    scope = capture_mode.current()
    if scope is None or not capture_mode.active(PROVIDER) or scope.capture_id in ("", "tools-clear"):
        return ""
    return f"capture:{scope.capture_id}"


def feed_snapshot(adapter: Any, *, force: bool = False) -> dict[str, Any]:
    identity = feed_identity(adapter)
    capture_run = _capture_run()
    run = capture_run or log_run_id.get()
    with feed_lock(adapter):
        path = feed_path(adapter)
        if capture_run and not force:
            kept = _read_capture(_capture_path(adapter), capture_run)
            if kept is not None:
                return kept
        store = _empty_store() if force else _read_store(path)
        if not force and run and not capture_run:
            with _STATE_LOCK:
                caught_up = _FEED_RUNS.get(identity)
            if caught_up == (run, store.get("cursor")):
                return store
        progress = getattr(adapter, "_read_progress", None)
        tick = (lambda count: progress.tick(count)) if progress is not None else None
        acts = last_activities(adapter)
        if not store.get("cursor"):
            store = _bootstrap(adapter, acts, tick)
        else:
            try:
                store = _follow(adapter, store, acts, tick)
            except BingeBaseSyncError as exc:
                if exc.status_code != 410:
                    raise
                log(PROVIDER, "feed", "warn", "feed_resync_required")
                acts = last_activities(adapter)
                store = _bootstrap(adapter, acts, tick)
        store["seen"] = dict(acts["tokens"])
        if save_snapshot(adapter, store) and run and not capture_run:
            with _STATE_LOCK:
                _FEED_RUNS[identity] = (run, str(store["cursor"]))
        return store


def save_snapshot(adapter: Any, store: Mapping[str, Any]) -> bool:
    capture_run = _capture_run()
    if capture_run:
        return _save_store(_capture_path(adapter), {"capture": capture_run, "store": store})
    return _save_store(feed_path(adapter), store)


def drop_capture_files() -> None:
    try:
        paths = list((CONFIG_BASE() / "state" / "bingebase").glob("*.capture.json"))
    except OSError:
        return
    for path in paths:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


def forget_run_feed(adapter: Any) -> None:
    with _STATE_LOCK:
        _FEED_RUNS.pop(feed_identity(adapter), None)
    try:
        _capture_path(adapter).unlink(missing_ok=True)
    except OSError:
        pass


def forget_playback(adapter: Any) -> None:
    with feed_lock(adapter):
        path = feed_path(adapter)
        store = _read_store(path)
        cache = store.get("playback")
        if store.get("cursor") and isinstance(cache, dict) and cache.get("token"):
            cache["token"] = None
            _save_store(path, store)


def rows(store: Mapping[str, Any], feature: str) -> list[Mapping[str, Any]]:
    table = (store.get("rows") or {}).get(feature) or {}
    return [row for row in table.values() if isinstance(row, Mapping)]


def planned_titles(store: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return [row for row in rows(store, "status") if row.get("status") == "plan_to_watch"]


def media_ids(ids: Any) -> dict[str, str]:
    raw = ids if isinstance(ids, Mapping) else {}
    out: dict[str, str] = {}
    for source in ID_SOURCES:
        value = raw.get(source)
        text = str(value).strip() if value is not None else ""
        if text and text not in ("0", "None"):
            out[source] = text
    return out


def native_id(ids: Any) -> int:
    return int_value(ids.get("bingebase")) if isinstance(ids, Mapping) else -1


def title_item(media: Any, kind: str) -> dict[str, Any]:
    if not isinstance(media, Mapping) or kind not in ("movie", "show"):
        raise BingeBaseSyncError("invalid_media")
    item: dict[str, Any] = {"type": kind, "title": media.get("title"), "ids": media_ids(media.get("ids"))}
    year = int_value(media.get("year"))
    if year > 0:
        item["year"] = year
    native = native_id(media.get("ids"))
    if native > 0:
        item["_bingebase_id"] = native
    if not item["ids"]:
        raise BingeBaseSyncError("missing_media_identity")
    return item


def _child(row: Mapping[str, Any], kind: str) -> tuple[int, int | None, Any]:
    value = row.get(kind)
    if kind == "season":
        if isinstance(value, Mapping):
            return int_value(value.get("number")), None, value.get("ids")
        return int_value(value), None, row.get("ids")
    if isinstance(value, Mapping):
        return int_value(value.get("season")), int_value(value.get("number")), value.get("ids")
    return int_value(row.get("season")), int_value(row.get("number")), row.get("ids")


def row_item(row: Any) -> dict[str, Any]:
    if not isinstance(row, Mapping) or row.get("type") not in ITEM_TYPES:
        raise BingeBaseSyncError("invalid_media")
    kind = str(row["type"])
    if kind in ("movie", "show"):
        return title_item(row.get(kind), kind)
    show = title_item(row.get("show"), "show")
    season, episode, ids = _child(row, kind)
    if season < 0 or (kind == "episode" and (episode is None or episode < 0)):
        raise BingeBaseSyncError("invalid_episode_coordinates")
    item: dict[str, Any] = {"type": kind, "ids": media_ids(ids), "show_ids": dict(show["ids"]),
                            "series_title": show.get("title"), "season": season}
    if show.get("year"):
        item["year"] = show["year"]
    if kind == "episode":
        item["episode"] = episode
        item["title"] = f"{show.get('title') or 'Unknown'} - S{season:02d}E{int(episode or 0):02d}"
    else:
        item["title"] = f"{show.get('title') or 'Unknown'} - Season {season}"
    native = native_id(ids)
    if native > 0:
        item["_bingebase_id"] = native
    return item


def add_index_item(out: dict[str, dict[str, Any]], feature: str, item: dict[str, Any]) -> None:
    key = canonical_key(item)
    if not key or key == "unknown:":
        raise BingeBaseSyncError("missing_media_identity")
    if key in out:
        log(PROVIDER, feature, "debug", "duplicate_media_identity", key=key, native=item.get("_bingebase_id"))
        return
    out[key] = item


def _payload_ids(ids: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for source, value in media_ids(ids).items():
        if source == "imdb":
            if value.startswith("tt") and value[2:].isdigit():
                out[source] = value
        elif value.isdigit():
            out[source] = int(value)
    return out


def target_payload(item: Mapping[str, Any], *, kinds: tuple[str, ...]) -> dict[str, Any]:
    kind = str(item.get("type") or "")
    if kind not in kinds:
        raise BingeBaseSyncError("unsupported_media_type")
    native = int_value(item.get("_bingebase_id"))
    own = _payload_ids(item.get("ids"))
    if kind in ("movie", "show"):
        if native > 0:
            own["bingebase"] = native
        if not own:
            raise BingeBaseSyncError("missing_supported_id")
        return {"type": kind, "ids": own}
    show = _payload_ids(item.get("show_ids"))
    if not show:
        raise BingeBaseSyncError("missing_supported_id")
    own = {source: value for source, value in own.items() if show.get(source) != value}
    if native > 0:
        own["bingebase"] = native
    season = int_value(item.get("season"))
    payload: dict[str, Any] = {"type": kind, "show": {"ids": show}}
    if season >= 0:
        payload["season"] = season
    if kind == "episode":
        number = int_value(item.get("episode"))
        if number >= 0 and season >= 0:
            payload["number"] = number
        elif not own:
            raise BingeBaseSyncError("invalid_episode_coordinates")
    elif season < 0 and not own:
        raise BingeBaseSyncError("invalid_episode_coordinates")
    if own:
        payload["ids"] = own
    return payload


def watched_at(item: Mapping[str, Any]) -> str | None:
    if is_unknown_watch(item):
        return None
    stamp = history_epoch_from_item(item)
    if stamp is None:
        return None
    return datetime.fromtimestamp(stamp, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _idempotency_key(path: str, body: Mapping[str, Any], attempt: int = 0) -> str:
    run = log_run_id.get() or f"{time.time():.0f}"
    digest = hashlib.sha256(json.dumps([run, path, body, attempt], sort_keys=True, default=str).encode()).hexdigest()
    return f"cw-{digest[:48]}"


_SHARED_REASONS = {
    "unsupported_media_type": "unsupported_type", "unsupported_type": "unsupported_type",
    "missing_supported_id": "missing_supported_id", "missing_media_identity": "missing_ids", "missing_ids": "missing_ids",
    "invalid_episode_coordinates": "invalid_episode_coordinates", "rating_out_of_range": "missing_or_invalid_rating",
    "unsupported_precision": "missing_or_invalid_rating", "invalid_rating": "missing_or_invalid_rating",
    "missing_answer": "missing_result", "not_in_catalog": "media_not_found", "episode_not_found": "media_not_found",
    "unknown_id": "media_not_found", "time_budget": "bingebase_retry_later", "conflict": "bingebase_retry_later",
    "server_error": "bingebase_retry_later", "removal_limit": "bingebase_removal_limit",
}


def reason_code(raw: Any) -> str:
    text = str(raw or "").strip()
    if text in _SHARED_REASONS:
        return _SHARED_REASONS[text]
    code = f"bingebase_{text}"
    return code if code in OUTCOMES else "bingebase_rejected"


def item_reason(answer: Mapping[str, Any]) -> str:
    if answer.get("cw_reason"):
        return str(answer["cw_reason"])
    return reason_code(answer.get("reason") or answer.get("status"))


def unresolved_row(key: str, answer: Mapping[str, Any]) -> dict[str, Any]:
    row = {"key": key, "reason": item_reason(answer)}
    if answer.get("message"):
        row["message"] = answer["message"]
    elif row["reason"] == "bingebase_rejected":
        row["message"] = f"BingeBase answered {answer.get('status') or '?'}: {answer.get('reason') or '-'}"
    return row


def _stop_answer(exc: BingeBaseSyncError) -> dict[str, Any]:
    reason = "bingebase_waiting_daily_limit" if exc.detail == bb_http.DAY_POLICY else (
        "bingebase_retry_later" if exc.reason == "rate_limited" or exc.status_code >= 500 else "bingebase_request_failed")
    return {"status": "deferred", "cw_reason": reason, "message": str(exc)}


def post_items(adapter: Any, path: str, rows: list[tuple[str, dict[str, Any]]], feature: str, *,
               batch_size: int = WRITE_BATCH_SIZE) -> dict[str, dict[str, Any]]:
    try:
        return _post_batches(adapter, path, rows, feature, batch_size)
    finally:
        forget_run_feed(adapter)


def _post_batches(adapter: Any, path: str, rows: list[tuple[str, dict[str, Any]]], feature: str,
                  batch_size: int) -> dict[str, dict[str, Any]]:
    answers: dict[str, dict[str, Any]] = {}
    pending = list(rows)
    retried: set[str] = set()
    stop: dict[str, Any] | None = None
    while pending:
        batch, pending = pending[:batch_size], pending[batch_size:]
        if stop is not None:
            answers.update({key: dict(stop) for key, _ in batch})
            continue
        body = {"items": [payload for _, payload in batch]}
        raise_if_cancelled()
        try:
            attempt = int(any(key in retried for key, _ in batch))
            response = request(adapter, "POST", path, json=body, headers={"Idempotency-Key": _idempotency_key(path, body, attempt)})
        except BingeBaseSyncError as exc:
            if exc.reason == "rate_limited" or exc.status_code >= 500 or exc.reason == "request_failed":
                stop = _stop_answer(exc)
                answers.update({key: dict(stop) for key, _ in batch})
                log(PROVIDER, feature, "warn", "write_stopped", reason=stop["cw_reason"], message=str(exc))
                continue
            raise
        data = body_of(response)
        results = data.get("results") if isinstance(data, Mapping) else None
        if not isinstance(results, list):
            raise BingeBaseSyncError("invalid_write_answer")
        by_index = {int_value(row.get("index")): row for row in results if isinstance(row, Mapping)}
        again: list[tuple[str, dict[str, Any]]] = []
        for index, (key, payload) in enumerate(batch):
            answer = dict(by_index.get(index) or {"status": "invalid", "reason": "missing_answer"})
            reason = str(answer.get("reason") or "")
            if answer.get("status") == "deferred" and reason in RETRY_DEFERRED and key not in retried:
                retried.add(key)
                again.append((key, payload))
                continue
            if answer.get("status") == "deferred" and reason == "removal_limit" and stop is None:
                stop = {"status": "deferred", "reason": "removal_limit"}
                limit = data.get("removal_limit") if isinstance(data.get("removal_limit"), Mapping) else {}
                log(PROVIDER, feature, "warn", "removal_limit", approval_url=limit.get("approval_url") or None,
                    resets_at=limit.get("resets_at") or None)
            answers[key] = answer
        for warning in (row for row in results if isinstance(row, Mapping) and row.get("warnings")):
            log(PROVIDER, feature, "info", "write_warning", warnings=warning.get("warnings"))
        if again:
            if not pending:
                wait = bb_http.retry_after_seconds(getattr(response, "headers", None))
                _pause(min(wait, DEFERRED_RETRY_MAX_S) if wait > 0 else 1.0)
            log(PROVIDER, feature, "info", "write_deferred_retry", items=len(again))
            pending = again + pending
    return answers


def write_result(feature: str, answers: Mapping[str, Mapping[str, Any]], unresolved: list[dict[str, Any]], *, op: str,
                 accept: Any = None) -> tuple[list[str], list[dict[str, Any]]]:
    confirmed: list[str] = []
    rows = list(unresolved)
    for key, answer in answers.items():
        status = answer.get("status")
        if status in OK_STATUSES or (op == "remove" and status == "not_found") or (accept is not None and accept(answer)):
            confirmed.append(key)
            continue
        rows.append(unresolved_row(key, answer))
    waiting = sum(1 for row in rows if row["reason"] == "bingebase_waiting_daily_limit")
    log(PROVIDER, feature, "info", "write_done", op=op, applied=len(confirmed), unresolved=len(rows), waiting=waiting or None)
    return confirmed, rows


def collect_payloads(feature: str, items: Iterable[Mapping[str, Any]], key_of: Any,
                     build: Any) -> tuple[list[tuple[str, dict[str, Any]]], list[dict[str, Any]]]:
    rows: list[tuple[str, dict[str, Any]]] = []
    unresolved: list[dict[str, Any]] = []
    for item in items:
        key = key_of(item)
        try:
            payload = build(item)
        except BingeBaseSyncError as exc:
            unresolved.append({"key": key, "reason": reason_code(exc.reason)})
            log(PROVIDER, feature, "warn", "item_unresolved_before_write", key=key, reason=exc.reason)
            continue
        rows.append((key, payload))
    return rows, unresolved
