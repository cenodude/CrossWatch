# providers/sync/movieparadise/_common.py
# CrossWatch - Movie Paradise requests, change feed copy and item conversion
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

from cw_platform import capture_mode, movieparadise_http as mp_http
from cw_platform.config_base import CONFIG_BASE
from cw_platform.history_dates import is_unknown_watch
from cw_platform.history_events import history_epoch_from_item
from cw_platform.id_map import canonical_key
from cw_platform.log_context import log_run_id
from cw_platform.reason_catalog import OUTCOMES
from cw_platform.run_control import raise_if_cancelled
from providers.auth import _auth_MOVIEPARADISE as auth
from providers.sync._log import log

PROVIDER = "MOVIEPARADISE"
SCHEMA = 1
FEED_PAGE_SIZE = 100
ID_SOURCES = ("tmdb", "imdb", "tvdb")
WRITE_BATCH_SIZE = 100
FEED_PUBLISH_WAITS = 15
FEED_PUBLISH_PAUSE_S = 1.0
FEED_PUBLISH_MAX_PAUSE_S = 5.0
PENDING_RETRY_MAX_S = 30.0
PENDING_RETRIES = 2

_STATE_LOCK = threading.Lock()
_FEED_LOCKS: dict[str, threading.RLock] = {}
_FEED_RUNS: dict[str, tuple[str, str]] = {}


class MovieParadiseSyncError(RuntimeError):
    def __init__(self, reason: str, *, status: int = 0, retry_after: float = 0, detail: str = "", message: str = ""):
        super().__init__(message or (f"{reason}: {detail}" if detail else reason))
        self.reason = reason
        self.status_code = status
        self.retry_after = retry_after
        self.detail = detail


_HOLD_NAMES = {"trakt_sync": "Trakt sync", "simkl_sync": "Simkl sync",
               "stremio_writeback": "Stremio write-back", "nuvio_writeback": "Nuvio write-back"}


def _wait_text(seconds: float) -> str:
    total = max(1, int(round(seconds)))
    if total < 90:
        return f"{total}s"
    minutes = (total + 59) // 60
    if minutes < 90:
        return f"{minutes} min"
    return f"{minutes // 60} h {minutes % 60} min"


def limit_message(policy: str, retry_after: float, hold: Any = None) -> str:
    wait = _wait_text(retry_after)
    if policy == "write_items":
        text = "Movie Paradise daily write limit reached, resets at 00:00 UTC"
        if hold:
            name = _HOLD_NAMES.get(str(hold), str(hold))
            text += f". The first-sync allowance is held back by Movie Paradise's own {name}; switch that off in Movie Paradise to use it"
        return text
    if policy == "platform":
        return f"Movie Paradise is busy, try again in {wait}"
    if policy == "auth":
        return f"Movie Paradise refused too many failed logins from this address, try again in {wait}"
    return f"Movie Paradise request limit reached, try again in {wait}"


def _limit_error(adapter: Any, policy: str, retry_after: float) -> MovieParadiseSyncError:
    hold = mp_http.quota(account_key(adapter)).get("items_pool_hold") if policy == "write_items" else None
    log(PROVIDER, "http", "warn", "rate_limited", policy=policy, retry_after=int(retry_after))
    return MovieParadiseSyncError("rate_limited", status=429, retry_after=retry_after, detail=policy,
                                  message=limit_message(policy, retry_after, hold))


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
    return mp_http.account_key(provider_block(adapter), adapter.instance_id)


def _problem_code(response: Any) -> str:
    try:
        body = response.json()
    except (ValueError, TypeError):
        return ""
    if not isinstance(body, Mapping):
        return ""
    return str(body.get("code") or body.get("error") or "").strip()


def request(adapter: Any, method: str, path: str, **kwargs: Any) -> Any:
    if not path.startswith("/v1/"):
        raise MovieParadiseSyncError("invalid_api_path")
    raise_if_cancelled()
    try:
        response = auth.request_with_auth(adapter.session, method, auth.API_BASE + path, cfg=adapter.config,
                                          instance_id=adapter.instance_id, timeout=20, max_retries=1,
                                          background=True, **kwargs)
    except mp_http.LimitReached as exc:
        raise _limit_error(adapter, exc.policy, exc.retry_after) from None
    except auth.MovieParadiseAuthError as exc:
        raise MovieParadiseSyncError(str(exc) or "auth_failed", status=401,
                                     message="Movie Paradise access expired or was revoked, connect again in Settings") from None
    except requests.RequestException as exc:
        raise MovieParadiseSyncError("request_failed", detail=type(exc).__name__,
                                     message="Could not reach Movie Paradise, try again later") from None
    status = int(getattr(response, "status_code", 0) or 0)
    if 200 <= status < 300:
        return response
    code = _problem_code(response)
    headers = getattr(response, "headers", None)
    retry = mp_http.retry_after_seconds(headers)
    log(PROVIDER, "http", "warn", "request_rejected", method=method, path=path.split("?")[0], status=status, code=code or None)
    if status == 429 and code in ("rate_limited", "quota_exceeded"):
        policy = mp_http.header(headers, "X-RateLimit-Policy").lower() or ("write_items" if code == "quota_exceeded" else "minute")
        raise _limit_error(adapter, policy, retry)
    if status == 503:
        raise MovieParadiseSyncError(code or "unavailable", status=status, retry_after=retry,
                                     message="Movie Paradise is temporarily unavailable, try again later")
    if status in (401, 403) and code in ("invalid_token", "authentication_required", "account_inactive"):
        raise MovieParadiseSyncError(code, status=status,
                                     message="Movie Paradise access expired or was revoked, connect again in Settings")
    raise MovieParadiseSyncError(code or "request_rejected", status=status, retry_after=retry)


def body_of(response: Any) -> Any:
    try:
        return response.json()
    except (ValueError, TypeError) as exc:
        raise MovieParadiseSyncError("invalid_json") from exc


def _feed_identity(adapter: Any) -> str:
    return f"{account_key(adapter)}|{adapter.instance_id}"


def feed_lock(adapter: Any) -> threading.RLock:
    with _STATE_LOCK:
        return _FEED_LOCKS.setdefault(_feed_identity(adapter), threading.RLock())


def feed_path(adapter: Any) -> Path:
    digest = hashlib.sha256(_feed_identity(adapter).encode()).hexdigest()
    return CONFIG_BASE() / "state" / "movieparadise" / f"{digest}.json"


def _empty_store() -> dict[str, Any]:
    return {"schema": SCHEMA, "cursor": None, "titles": {}, "lists": {}, "list_items": {}}


def _valid_store(data: Any) -> bool:
    return (isinstance(data, dict) and data.get("schema") == SCHEMA and isinstance(data.get("cursor"), str)
            and all(isinstance(data.get(name), dict) for name in ("titles", "lists", "list_items")))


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


def _save_store(path: Path, store: Mapping[str, Any]) -> None:
    temporary: str | None = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False) as handle:
            temporary = handle.name
            json.dump(store, handle)
        os.replace(temporary, path)
        temporary = None
    except OSError:
        log(PROVIDER, "feed", "warn", "feed_cache_write_failed")
    finally:
        if temporary is not None:
            try:
                Path(temporary).unlink(missing_ok=True)
            except OSError:
                pass


def _media_of(change: Mapping[str, Any], previous: Any) -> Mapping[str, Any]:
    media = change.get("media")
    if isinstance(media, Mapping):
        return media
    if isinstance(previous, Mapping) and isinstance(previous.get("media"), Mapping):
        return previous["media"]
    raise MovieParadiseSyncError("invalid_feed_change", detail="missing_media")


def apply_change(store: dict[str, Any], change: Any) -> None:
    if not isinstance(change, Mapping):
        raise MovieParadiseSyncError("invalid_feed_change")
    entity, op, state = change.get("entity"), change.get("op"), change.get("state")
    if op not in ("upsert", "delete") or (op == "upsert" and not isinstance(state, Mapping)):
        raise MovieParadiseSyncError("invalid_feed_change", detail=str(entity or "unknown"))
    if entity == "title":
        media_id = int_value(change.get("media_id"))
        if media_id <= 0:
            raise MovieParadiseSyncError("invalid_feed_change", detail="title")
        titles = store["titles"]
        if op == "delete":
            titles.pop(str(media_id), None)
            return
        titles[str(media_id)] = {"media": _media_of(change, titles.get(str(media_id))), "state": state}
        return
    list_id = int_value(change.get("list_id"))
    if list_id <= 0:
        raise MovieParadiseSyncError("invalid_feed_change", detail=str(entity or "unknown"))
    if entity == "list":
        if op == "delete":
            store["lists"].pop(str(list_id), None)
            store["list_items"].pop(str(list_id), None)
        else:
            store["lists"][str(list_id)] = state
        return
    if entity == "list_item":
        media_id = int_value(change.get("media_id"))
        if media_id <= 0:
            raise MovieParadiseSyncError("invalid_feed_change", detail="list_item")
        items = store["list_items"].setdefault(str(list_id), {})
        if op == "delete":
            items.pop(str(media_id), None)
        else:
            items[str(media_id)] = {"media": _media_of(change, items.get(str(media_id))), "state": state}
        return
    raise MovieParadiseSyncError("invalid_feed_change", detail=str(entity or "unknown"))


def _read_feed(adapter: Any, store: dict[str, Any], progress: Any = None) -> dict[str, Any]:
    cursor = store.get("cursor")
    bootstrap = not cursor
    applied = 0
    idle = 0
    while True:
        raise_if_cancelled()
        params: dict[str, Any] = {"limit": FEED_PAGE_SIZE}
        if cursor:
            params["cursor"] = cursor
        response = request(adapter, "GET", "/v1/sync/changes", params=params)
        page = body_of(response)
        items = page.get("items") if isinstance(page, Mapping) else None
        next_cursor = page.get("next_cursor") if isinstance(page, Mapping) else None
        if not isinstance(items, list) or not isinstance(next_cursor, str) or not next_cursor:
            raise MovieParadiseSyncError("invalid_feed_page")
        for change in items:
            apply_change(store, change)
        applied += len(items)
        if progress is not None:
            progress(applied)
        if page.get("caught_up") is True:
            store["cursor"] = next_cursor
            log(PROVIDER, "feed", "info", "feed_caught_up", bootstrap=bootstrap, changes=applied,
                titles=len(store["titles"]), lists=len(store["lists"]))
            return store
        idle = idle + 1 if not items else 0
        cursor = next_cursor
        if idle >= FEED_PUBLISH_WAITS:
            store["cursor"] = cursor
            log(PROVIDER, "feed", "warn", "feed_publication_pending", changes=applied, waited=idle)
            return store
        if idle:
            wait = mp_http.retry_after_seconds(getattr(response, "headers", None))
            _pause(min(wait, FEED_PUBLISH_MAX_PAUSE_S) if wait > 0 else FEED_PUBLISH_PAUSE_S)


def _capture_run() -> str:
    scope = capture_mode.current()
    if scope is None or not capture_mode.active(PROVIDER) or scope.capture_id in ("", "tools-clear"):
        return ""
    return f"capture:{scope.capture_id}"


def feed_snapshot(adapter: Any, *, force: bool = False) -> dict[str, Any]:
    identity = _feed_identity(adapter)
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
        try:
            store = _read_feed(adapter, store, tick)
        except MovieParadiseSyncError as exc:
            if exc.status_code != 410:
                raise
            log(PROVIDER, "feed", "warn", "feed_resync_required")
            store = _read_feed(adapter, _empty_store(), tick)
        if capture_run:
            _save_store(_capture_path(adapter), {"capture": capture_run, "store": store})
        else:
            _save_store(path, store)
            if run:
                with _STATE_LOCK:
                    _FEED_RUNS[identity] = (run, str(store["cursor"]))
        return store


def drop_capture_files() -> None:
    try:
        paths = list((CONFIG_BASE() / "state" / "movieparadise").glob("*.capture.json"))
    except OSError:
        return
    for path in paths:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


def forget_run_feed(adapter: Any) -> None:
    with _STATE_LOCK:
        _FEED_RUNS.pop(_feed_identity(adapter), None)
    try:
        _capture_path(adapter).unlink(missing_ok=True)
    except OSError:
        pass


def media_ids(ids: Any) -> dict[str, str]:
    raw = ids if isinstance(ids, Mapping) else {}
    out: dict[str, str] = {}
    for source in ID_SOURCES:
        value = raw.get(source)
        if value is not None and str(value).strip():
            out[source] = str(value).strip()
    return out


def media_item(media: Any) -> dict[str, Any]:
    if not isinstance(media, Mapping) or media.get("type") not in ("movie", "show"):
        raise MovieParadiseSyncError("invalid_media")
    item: dict[str, Any] = {"type": media["type"], "title": media.get("title"), "ids": media_ids(media.get("ids"))}
    year = int_value(media.get("year"))
    if year > 0:
        item["year"] = year
    native = int_value((media.get("ids") or {}).get("mp") if isinstance(media.get("ids"), Mapping) else None)
    if native > 0:
        item["_movieparadise_media_id"] = native
    if not item["ids"]:
        raise MovieParadiseSyncError("missing_media_identity")
    return item


def child_item(media: Any, kind: str, season: int, episode: int | None = None, ids: Any = None) -> dict[str, Any]:
    show = media_item(media)
    if show["type"] != "show" or season < 0 or (kind == "episode" and (episode is None or episode < 0)):
        raise MovieParadiseSyncError("invalid_episode_coordinates")
    item: dict[str, Any] = {"type": kind, "ids": media_ids(ids), "show_ids": dict(show["ids"]),
                            "series_title": show.get("title"), "season": season}
    if show.get("year"):
        item["year"] = show["year"]
    if kind == "episode":
        item["episode"] = episode
        item["title"] = f"{show.get('title') or 'Unknown'} - S{season:02d}E{int(episode or 0):02d}"
    else:
        item["title"] = f"{show.get('title') or 'Unknown'} - Season {season}"
    if show.get("_movieparadise_media_id"):
        item["_movieparadise_media_id"] = show["_movieparadise_media_id"]
    return item


def rating_value(value: Any) -> float:
    try:
        rating = round(float(value), 1)
    except (TypeError, ValueError):
        raise MovieParadiseSyncError("invalid_rating") from None
    if not 0 < rating <= 10:
        raise MovieParadiseSyncError("invalid_rating")
    return rating


def add_index_item(out: dict[str, dict[str, Any]], feature: str, item: dict[str, Any]) -> None:
    key = canonical_key(item)
    if not key or key == "unknown:":
        raise MovieParadiseSyncError("missing_media_identity")
    if key in out:
        log(PROVIDER, feature, "warn", "duplicate_media_identity", key=key, media_id=item.get("_movieparadise_media_id"))
        return
    out[key] = item


def titles(store: Mapping[str, Any]) -> list[tuple[Mapping[str, Any], Mapping[str, Any]]]:
    out = []
    for entry in (store.get("titles") or {}).values():
        if isinstance(entry, Mapping) and isinstance(entry.get("media"), Mapping) and isinstance(entry.get("state"), Mapping):
            out.append((entry["media"], entry["state"]))
    return out


def _id_text(value: Any) -> str:
    text = str(value or "").strip()
    return text if text and text not in ("0", "None") else ""


def title_ref(ids: Any, kind: str, native: Any = None) -> str:
    mp_id = int_value(native)
    if mp_id > 0:
        return f"mp:{mp_id}"
    raw = ids if isinstance(ids, Mapping) else {}
    tmdb = _id_text(raw.get("tmdb"))
    if tmdb.isdigit():
        return f"tmdb:{kind}:{tmdb}"
    imdb = _id_text(raw.get("imdb"))
    if imdb.startswith("tt") and imdb[2:].isdigit():
        return f"imdb:{imdb}"
    tvdb = _id_text(raw.get("tvdb"))
    if kind == "show" and tvdb.isdigit():
        return f"tvdb:{tvdb}"
    raise MovieParadiseSyncError("missing_supported_id")


def episode_ref(item: Mapping[str, Any]) -> str:
    own, parent = item.get("ids"), item.get("show_ids")
    ids: Mapping[str, Any] = own if isinstance(own, Mapping) else {}
    show: Mapping[str, Any] = parent if isinstance(parent, Mapping) else {}
    for source in ("tvdb", "tmdb"):
        value = _id_text(ids.get(source))
        if value.isdigit() and value != _id_text(show.get(source)):
            return f"{source}:{value}"
    return ""


def show_ref(item: Mapping[str, Any]) -> str:
    return title_ref(item.get("show_ids"), "show", item.get("_movieparadise_media_id"))


def target_payload(item: Mapping[str, Any], *, kinds: tuple[str, ...]) -> dict[str, Any]:
    kind = str(item.get("type") or "")
    if kind not in kinds:
        raise MovieParadiseSyncError("unsupported_media_type")
    if kind in ("movie", "show"):
        return {"type": kind, "ref": title_ref(item.get("ids"), kind, item.get("_movieparadise_media_id"))}
    season = int_value(item.get("season"))
    if season < 0:
        raise MovieParadiseSyncError("invalid_episode_coordinates")
    payload: dict[str, Any] = {"type": kind, "ref": show_ref(item)}
    if kind == "episode":
        own = episode_ref(item)
        if own:
            payload["episode_ref"] = own
            return payload
        episode = int_value(item.get("episode"))
        if episode < 1:
            raise MovieParadiseSyncError("invalid_episode_coordinates")
        payload["episode"] = episode
    payload.update(season=season, numbering="tmdb")
    return payload


def watched_at(item: Mapping[str, Any]) -> str | None:
    if is_unknown_watch(item):
        return None
    stamp = history_epoch_from_item(item)
    if stamp is None:
        return None
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat().replace("+00:00", "Z")


def _idempotency_key(path: str, body: Mapping[str, Any]) -> str:
    run = log_run_id.get() or f"{time.time():.0f}"
    digest = hashlib.sha256(json.dumps([run, path, body], sort_keys=True, default=str).encode()).hexdigest()
    return f"cw-{digest[:48]}"


_SHARED_REASONS = {
    "unsupported_media_type": "unsupported_type", "bad_type": "unsupported_type",
    "missing_supported_id": "missing_supported_id", "bad_ref": "missing_supported_id",
    "missing_media_identity": "missing_ids", "invalid_episode_coordinates": "invalid_episode_coordinates",
    "rating_out_of_range": "missing_or_invalid_rating", "invalid_rating": "missing_or_invalid_rating",
    "bad_field": "invalid_item", "missing_answer": "missing_result", "not_found": "not_found",
    "catalog_pending": "movieparadise_catalog_pending", "episode_pending": "movieparadise_catalog_pending",
    "catalog_missing": "movieparadise_new_title_limit", "quota_exceeded": "movieparadise_waiting_daily_limit",
    "temporarily_unavailable": "movieparadise_retry_later", "time_budget": "movieparadise_retry_later",
}


def reason_code(raw: Any) -> str:
    text = str(raw or "").strip()
    if text in _SHARED_REASONS:
        return _SHARED_REASONS[text]
    code = f"movieparadise_{text}"
    return code if code in OUTCOMES else "movieparadise_rejected"


def item_reason(answer: Mapping[str, Any]) -> str:
    status = str(answer.get("status") or "")
    reason = str(answer.get("reason") or "")
    if status == "deferred" and reason != "quota_exceeded":
        return "movieparadise_retry_later"
    return reason_code(reason or status)


def _pause(seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while (left := deadline - time.monotonic()) > 0:
        raise_if_cancelled()
        time.sleep(min(0.5, left))


def post_items(adapter: Any, path: str, rows: list[tuple[str, dict[str, Any]]], feature: str) -> dict[str, dict[str, Any]]:
    answers: dict[str, dict[str, Any]] = {}
    stop: dict[str, Any] | None = None
    for start in range(0, len(rows), WRITE_BATCH_SIZE):
        batch = rows[start:start + WRITE_BATCH_SIZE]
        if stop is not None:
            answers.update({key: dict(stop) for key, _ in batch})
            continue
        body = {"items": [payload for _, payload in batch]}
        key = _idempotency_key(path, body)
        attempt = 0
        while True:
            raise_if_cancelled()
            try:
                response = request(adapter, "POST", path, json=body, headers={"Idempotency-Key": key})
            except MovieParadiseSyncError as exc:
                if exc.reason == "rate_limited" or exc.status_code in (429, 503):
                    reason = "movieparadise_waiting_daily_limit" if exc.detail == "write_items" else "movieparadise_retry_later"
                    stop = {"status": "deferred", "cw_reason": reason, "message": str(exc)}
                    answers.update({k: dict(stop) for k, _ in batch})
                    log(PROVIDER, feature, "warn", "write_stopped", reason=reason, message=str(exc))
                    break
                raise
            data = body_of(response)
            items = data.get("items") if isinstance(data, Mapping) else None
            if not isinstance(items, list) or len(items) != len(batch):
                raise MovieParadiseSyncError("invalid_write_answer")
            by_index = {int_value(row.get("index")): row for row in items if isinstance(row, Mapping)}
            pending = [row for row in items if isinstance(row, Mapping) and row.get("status") in ("deferred", "unresolved")
                       and row.get("reason") in ("catalog_pending", "episode_pending", "temporarily_unavailable", "time_budget")]
            retry = mp_http.retry_after_seconds(getattr(response, "headers", None))
            if data.get("complete") is False and pending and attempt < PENDING_RETRIES and 0 < retry <= PENDING_RETRY_MAX_S:
                attempt += 1
                log(PROVIDER, feature, "info", "write_pending_retry", pending=len(pending), retry_after=int(retry))
                _pause(retry)
                continue
            for index, (item_key, _) in enumerate(batch):
                answers[item_key] = dict(by_index.get(index) or {"status": "invalid", "reason": "missing_answer"})
            if any(isinstance(row, Mapping) and row.get("status") == "deferred" and row.get("reason") == "quota_exceeded" for row in items):
                stop = {"status": "deferred", "reason": "quota_exceeded"}
            break
    forget_run_feed(adapter)
    return answers


def write_result(feature: str, answers: Mapping[str, Mapping[str, Any]], unresolved: list[dict[str, Any]],
                 *, op: str) -> tuple[list[str], list[dict[str, Any]]]:
    confirmed: list[str] = []
    rows = list(unresolved)
    for key, answer in answers.items():
        if answer.get("status") in ("ok", "already"):
            confirmed.append(key)
            continue
        row = {"key": key, "reason": str(answer.get("cw_reason") or item_reason(answer))}
        if answer.get("message"):
            row["message"] = answer["message"]
        rows.append(row)
    waiting = sum(1 for row in rows if row["reason"] == "movieparadise_waiting_daily_limit")
    log(PROVIDER, feature, "info", "write_done", op=op, applied=len(confirmed), unresolved=len(rows), waiting=waiting or None)
    return confirmed, rows


def collect_payloads(feature: str, items: Iterable[Mapping[str, Any]], key_of: Any,
                     build: Any) -> tuple[list[tuple[str, dict[str, Any]]], list[dict[str, Any]], dict[str, Mapping[str, Any]]]:
    rows: list[tuple[str, dict[str, Any]]] = []
    unresolved: list[dict[str, Any]] = []
    sources: dict[str, Mapping[str, Any]] = {}
    for item in items:
        key = key_of(item)
        try:
            payload = build(item)
        except MovieParadiseSyncError as exc:
            unresolved.append({"key": key, "reason": reason_code(exc.reason)})
            log(PROVIDER, feature, "warn", "item_unresolved_before_write", key=key, reason=exc.reason)
            continue
        rows.append((key, payload))
        sources[key] = item
    return rows, unresolved, sources
