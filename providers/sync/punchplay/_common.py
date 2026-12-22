# /providers/sync/punchplay/_common.py
# Shared helpers for PunchPlay sync modules
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

from cw_platform import capture_mode
from cw_platform.config_base import state_dir as cw_state_dir
from cw_platform.log_context import log_run_id
from cw_platform.memory_release import register_cache
from cw_platform.provider_instances import resolve_provider_block
from cw_platform.run_control import raise_if_cancelled
from .._pagination import PageGuard, page_numbers

import requests

from .._log import log as cw_log
from .._mod_common import single_write_active
from providers.auth._auth_PUNCHPLAY import (
    PLATFORM_BASE,
    is_configured as auth_configured,
    request_with_auth as punchplay_request_with_auth,
)

STATE_DIR: Path | None = None


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR

URL_SYNC_CHANGES = f"{PLATFORM_BASE}/me/sync/changes"
URL_SYNC_SNAPSHOT = f"{PLATFORM_BASE}/me/sync/snapshot"
URL_BULK = f"{PLATFORM_BASE}/sync/{{resource}}"
URL_LISTS = f"{PLATFORM_BASE}/me/lists"
URL_LIST_DETAILS = f"{PLATFORM_BASE}/lists/{{list_id}}"
URL_LIST_ITEMS = f"{PLATFORM_BASE}/lists/{{list_id}}/items"
URL_HISTORY = f"{PLATFORM_BASE}/me/history"
URL_WATCH_HISTORY = f"{PLATFORM_BASE}/watch-history/{{entry_id}}"
URL_TITLE_HISTORY = f"{PLATFORM_BASE}/title/{{kind}}/{{title_id}}/history"
URL_TITLE = f"{PLATFORM_BASE}/title/{{kind}}/{{title_id}}"
URL_TITLE_EPISODE = f"{PLATFORM_BASE}/title/show/{{title_id}}/season/{{season}}/episode/{{episode}}"
URL_RATINGS = f"{PLATFORM_BASE}/me/ratings"
URL_FAVOURITES = f"{PLATFORM_BASE}/me/favourites"
URL_WATCH_STATUS = f"{PLATFORM_BASE}/me/watch-status"
URL_COLLECTION = f"{PLATFORM_BASE}/me/collection"
URL_COLLECTION_ITEM = f"{PLATFORM_BASE}/collection/{{entry_id}}"
URL_COLLECTION_WRITE = f"{PLATFORM_BASE}/collection"
URL_IN_PROGRESS = f"{PLATFORM_BASE}/playback/in-progress"
URL_IN_PROGRESS_ITEM = f"{PLATFORM_BASE}/playback/in-progress/{{entry_id}}"
URL_CONTINUE_WATCHING = f"{PLATFORM_BASE}/me/continue-watching"
URL_PLAYBACK = f"{PLATFORM_BASE}/playback/{{action}}"

SNAPSHOT_RESOURCES = ("history", "interaction", "list", "list_item", "collection", "playback")
PLAYBACK_ACTIONS = ("start", "pause", "resume", "stop", "progress")

BULK_MAX_ITEMS = 100
BULK_MAX_BYTES = 512 * 1024
PAGE_MAX = 500
HISTORY_PAGE_MAX = 100
LIST_PAGE_MAX = 500
LIST_SUMMARY_PAGE_MAX = 100
FEED_SCHEMA = 1
FEED_PAGE_MAX = 500
FEED_SETTLE_S = 30.0

DEFAULT_GET_PER_SEC = 2.0
DEFAULT_POST_PER_SEC = 0.5
DEFAULT_TIMEOUT = 20.0
DEFAULT_MAX_RETRIES = 3

RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}

RATE_BUDGETS: dict[str, tuple[int, float]] = {
    "bulk": (30, 60.0),
    "playback": (120, 300.0),
    "sync_read": (120, 60.0),
    "history_read": (120, 60.0),
    "lists_read": (120, 60.0),
    "calendar": (60, 60.0),
    "token_read": (300, 60.0),
    "token_write": (120, 60.0),
}

RATE_REMAINING_FLOOR = 2
RATE_MAX_SLEEP = 60.0


def _endpoint_bucket(method: str, url: str) -> str | None:
    m = str(method or "").upper()
    u = str(url or "")
    if "/sync/history" in u or "/sync/ratings" in u or "/sync/watchlist" in u:
        return "bulk"
    if "/playback/" in u and m == "POST":
        return "playback"
    if "/me/sync/changes" in u or "/me/sync/snapshot" in u:
        return "sync_read"
    if "/me/history" in u:
        return "history_read"
    if "/me/lists" in u or "/lists/" in u:
        return "lists_read"
    if "/me/collection" in u or "/collection" in u:
        return "sync_read"
    if "/calendar" in u:
        return "calendar"
    return None


class RateGovernor:
    def __init__(self, budgets: Mapping[str, tuple[int, float]] | None = None) -> None:
        self._lock = threading.Lock()
        self._budgets = dict(budgets or RATE_BUDGETS)
        self._hits: dict[str, list[float]] = {}
        self._until: dict[str, float] = {}

    def _buckets_for(self, method: str, url: str) -> list[str]:
        out: list[str] = []
        endpoint = _endpoint_bucket(method, url)
        if endpoint:
            out.append(endpoint)
        out.append("token_write" if str(method or "").upper() in ("POST", "PATCH", "DELETE", "PUT") else "token_read")
        return out

    def _wait_for(self, bucket: str, now: float) -> float:
        budget = self._budgets.get(bucket)
        blocked_until = self._until.get(bucket, 0.0)
        wait = max(0.0, blocked_until - now)
        if not budget:
            return wait
        limit, window = budget
        hits = self._hits.setdefault(bucket, [])
        cutoff = now - window
        while hits and hits[0] <= cutoff:
            hits.pop(0)
        if len(hits) >= limit:
            wait = max(wait, hits[0] + window - now)
        return wait

    def try_acquire(self, method: str, url: str) -> float:
        with self._lock:
            now = time.monotonic()
            buckets = self._buckets_for(method, url)
            wait = max((self._wait_for(b, now) for b in buckets), default=0.0)
            if wait > 0.0:
                return wait
            for b in buckets:
                if b in self._budgets:
                    self._hits.setdefault(b, []).append(now)
            return 0.0

    def acquire(self, method: str, url: str) -> float:
        slept = 0.0
        for _ in range(8):
            with self._lock:
                now = time.monotonic()
                buckets = self._buckets_for(method, url)
                wait = max((self._wait_for(b, now) for b in buckets), default=0.0)
                if wait <= 0.0:
                    for b in buckets:
                        if b in self._budgets:
                            self._hits.setdefault(b, []).append(now)
                    return slept
            pause = min(RATE_MAX_SLEEP, wait)
            time.sleep(pause)
            slept += pause
        return slept

    def observe(self, method: str, url: str, headers: Mapping[str, Any] | None) -> None:
        if not headers:
            return
        raw_remaining = headers.get("X-RateLimit-Remaining")
        if raw_remaining is None:
            return
        try:
            remaining = int(raw_remaining)
        except Exception:
            return
        if remaining > RATE_REMAINING_FLOOR:
            return
        try:
            reset = float(headers.get("X-RateLimit-Reset") or 0)
        except Exception:
            reset = 0.0
        delay = max(0.0, reset - time.time()) if reset else 1.0
        delay = min(RATE_MAX_SLEEP, delay)
        if delay <= 0.0:
            return
        with self._lock:
            until = time.monotonic() + delay
            for bucket in self._buckets_for(method, url):
                self._until[bucket] = max(self._until.get(bucket, 0.0), until)


_GOVERNORS: dict[str, RateGovernor] = {}
_GOVERNORS_GUARD = threading.Lock()


def budgets_from_cfg(section: Mapping[str, Any] | None) -> dict[str, tuple[int, float]]:
    out = dict(RATE_BUDGETS)
    rl = (section or {}).get("rate_limit")
    if not isinstance(rl, Mapping):
        return out
    overrides = (
        ("bulk", "bulk_per_min", 60.0),
        ("playback", "playback_per_5min", 300.0),
        ("sync_read", "sync_read_per_min", 60.0),
        ("history_read", "history_read_per_min", 60.0),
        ("lists_read", "lists_read_per_min", 60.0),
    )
    for bucket, key, window in overrides:
        raw = rl.get(key)
        if raw is None:
            continue
        try:
            limit = int(raw)
        except Exception:
            continue
        if limit > 0:
            out[bucket] = (limit, window)
    return out


def rate_governor(instance: Any = None, section: Mapping[str, Any] | None = None) -> RateGovernor:
    key = str(instance or "default")
    with _GOVERNORS_GUARD:
        gov = _GOVERNORS.get(key)
        if gov is None:
            gov = RateGovernor(budgets_from_cfg(section))
            _GOVERNORS[key] = gov
        return gov


class PunchPlayError(RuntimeError):
    def __init__(self, *args: object, status_code: int | None = None) -> None:
        super().__init__(*args)
        self.status_code = status_code


def _dbg(feature: str, msg: str, **fields: Any) -> None:
    cw_log("PUNCHPLAY", feature, "debug", msg, **fields)


def _info(feature: str, msg: str, **fields: Any) -> None:
    cw_log("PUNCHPLAY", feature, "info", msg, **fields)


def _warn(feature: str, msg: str, **fields: Any) -> None:
    cw_log("PUNCHPLAY", feature, "warn", msg, **fields)


def _pair_scope() -> str | None:
    for k in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        v = os.getenv(k)
        if v and str(v).strip():
            return str(v).strip()
    return None


def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def state_file(name: str) -> Path:
    scope = _pair_scope()
    safe = _safe_scope(scope) if scope else "unscoped"
    p = Path(name)
    if p.suffix:
        return _state_dir() / f"{p.stem}.{safe}{p.suffix}"
    return _state_dir() / f"{name}.{safe}"


def read_json(path: Path, default: Any = None) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def write_json(path: Path, data: Any) -> None:
    try:
        tmp = Path(str(path) + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False)
        tmp.replace(path)
    except Exception:
        pass


def cfg_section(adapter: Any) -> Mapping[str, Any]:
    cfg = getattr(adapter, "config", {}) or {}
    if isinstance(cfg, dict) and isinstance(cfg.get("punchplay"), dict):
        return cfg["punchplay"]
    try:
        runtime_cfg = getattr(getattr(adapter, "cfg", None), "config", {}) or {}
        if isinstance(runtime_cfg, dict) and isinstance(runtime_cfg.get("punchplay"), dict):
            return runtime_cfg["punchplay"]
    except Exception:
        pass
    return {}


def instance_id(adapter: Any) -> str | None:
    inst = getattr(adapter, "instance_id", None)
    return str(inst) if inst else None


def has_auth(data: Mapping[str, Any]) -> bool:
    return auth_configured(data)


def cfg_int(data: Mapping[str, Any], key: str, default: int) -> int:
    raw = data.get(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except Exception:
        return default


def cfg_float(data: Mapping[str, Any], key: str, default: float) -> float:
    raw = data.get(key)
    if raw is None:
        return default
    try:
        return float(raw)
    except Exception:
        return default


def cfg_bool(data: Mapping[str, Any], key: str, default: bool) -> bool:
    raw = data.get(key)
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def iso_z(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            secs = float(value)
            if secs > 1e11:
                secs = secs / 1000.0
            return datetime.fromtimestamp(secs, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        except Exception:
            return None
    text = str(value).strip()
    if not text:
        return None
    try:
        norm = text.replace("Z", "+00:00")
        dt = datetime.fromisoformat(norm)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    except Exception:
        return None


def not_future(value: str | None) -> str | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        return value
    now = datetime.now(timezone.utc)
    if dt > now:
        return now.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    return value


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        out = int(str(value).strip())
    except Exception:
        return None
    return out if out > 0 else None


def _as_imdb(value: Any) -> str | None:
    text = str(value or "").strip().lower()
    if not text:
        return None
    if not text.startswith("tt"):
        text = f"tt{text.lstrip('t')}"
    rest = text[2:]
    return text if rest.isdigit() and rest else None


def ids_for_punchplay(item: Mapping[str, Any]) -> dict[str, Any]:
    ids = item.get("ids") if isinstance(item.get("ids"), Mapping) else item
    out: dict[str, Any] = {}
    tmdb = _as_int((ids or {}).get("tmdb"))
    if tmdb:
        out["tmdb_id"] = tmdb
    imdb = _as_imdb((ids or {}).get("imdb"))
    if imdb:
        out["imdb_id"] = imdb
    tvdb = _as_int((ids or {}).get("tvdb"))
    if tvdb:
        out["tvdb_id"] = tvdb
    mal = _as_int((ids or {}).get("mal"))
    if mal:
        out["mal_id"] = mal
    return out


def has_write_id(payload: Mapping[str, Any]) -> bool:
    return any(payload.get(k) for k in ("tmdb_id", "imdb_id", "tvdb_id", "mal_id"))


def needs_client_item_id(payload: Mapping[str, Any]) -> bool:
    return not payload.get("tmdb_id")


def title_path_id(payload: Mapping[str, Any]) -> str | None:
    if payload.get("tmdb_id"):
        return str(payload["tmdb_id"])
    if payload.get("imdb_id"):
        return str(payload["imdb_id"])
    if payload.get("tvdb_id"):
        return f"tvdb:{payload['tvdb_id']}"
    if payload.get("mal_id"):
        return f"mal:{payload['mal_id']}"
    return None


def client_item_id(*parts: Any) -> str:
    raw = ":".join(str(p) for p in parts if str(p or "").strip())
    if len(raw) <= 200:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return f"cw:{digest}"[:200]


def idempotency_key(resource: str, payload: Mapping[str, Any], *, attempt: int = 0, operation_id: str = "") -> str:
    body = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    seed = f"{resource}|{operation_id}|{attempt}|{body}"
    return f"cw-{hashlib.sha256(seed.encode('utf-8')).hexdigest()}"


class PunchPlayRateLimited(RuntimeError):
    def __init__(self, retry_after: float, bucket: str = "") -> None:
        super().__init__(f"rate_limited retry_after={int(retry_after)}s bucket={bucket or 'token'}")
        self.retry_after = int(max(1.0, retry_after))
        self.bucket = bucket or "token"


def punchplay_request(adapter: Any, method: str, url: str, **kwargs: Any) -> requests.Response:
    cfg = getattr(adapter, "config", None) or getattr(adapter, "raw_cfg", None) or {}
    session = getattr(adapter, "session", None)
    if session is None:
        client = getattr(adapter, "client", None)
        session = getattr(client, "session", None) or requests.Session()
    section = cfg_section(adapter)
    timeout = kwargs.pop("timeout", cfg_float(section, "timeout", DEFAULT_TIMEOUT))
    retries = kwargs.pop("max_retries", cfg_int(section, "max_retries", DEFAULT_MAX_RETRIES))
    inst = instance_id(adapter)

    gov = rate_governor(inst, section)
    if bool(kwargs.pop("no_wait", False)):
        wait = gov.try_acquire(method, url)
        if wait > 0.0:
            bucket = _endpoint_bucket(method, url) or "token"
            _warn("ratelimit", "client_throttle_refused", method=str(method).upper(), bucket=bucket, retry_after_s=int(wait))
            raise PunchPlayRateLimited(wait, bucket)
        slept = 0.0
    else:
        slept = gov.acquire(method, url)
    if slept > 0.25:
        _dbg("ratelimit", "client_throttle", method=str(method).upper(), bucket=_endpoint_bucket(method, url) or "token", slept_s=round(slept, 2))

    resp = punchplay_request_with_auth(
        session,
        method,
        url,
        cfg=cfg,
        instance_id=inst,
        timeout=timeout,
        max_retries=retries,
        **kwargs,
    )
    try:
        gov.observe(method, url, getattr(resp, "headers", None))
    except Exception:
        pass
    if str(method).upper() != "GET":
        feed_written(adapter)
    return resp


def error_of(resp: requests.Response) -> str:
    try:
        body = resp.json() or {}
    except Exception:
        return ""
    if not isinstance(body, Mapping):
        return ""
    return str(body.get("error") or "").strip()


def request_id_of(resp: requests.Response) -> str:
    try:
        return str(resp.headers.get("X-PunchPlay-Request-Id") or "").strip()
    except Exception:
        return ""


def retry_after_of(resp: requests.Response) -> float:
    try:
        return max(0.0, float(resp.headers.get("Retry-After") or 0))
    except Exception:
        return 0.0


def safe_json(resp: requests.Response) -> Any:
    try:
        if not (resp.text or "").strip():
            return None
        return resp.json()
    except Exception:
        return None


def chunk_items(items: Sequence[Mapping[str, Any]]) -> Iterator[list[Mapping[str, Any]]]:
    batch: list[Mapping[str, Any]] = []
    size = 2
    for item in items:
        try:
            encoded = len(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1
        except Exception:
            encoded = 512
        if batch and (len(batch) >= BULK_MAX_ITEMS or size + encoded > BULK_MAX_BYTES):
            yield batch
            batch = []
            size = 2
        batch.append(item)
        size += encoded
    if batch:
        yield batch


def snapshot_pages(adapter: Any, resource: str, *, feature: str, limit: int = PAGE_MAX) -> Iterator[list[Mapping[str, Any]]]:
    if resource not in SNAPSHOT_RESOURCES:
        raise PunchPlayError(f"unsupported snapshot resource: {resource}")
    after = 0
    page_size = max(1, min(int(limit or PAGE_MAX), PAGE_MAX))
    guard = PageGuard(PunchPlayError, "punchplay_repeated_page")
    for _ in page_numbers():
        resp = punchplay_request(
            adapter,
            "GET",
            URL_SYNC_SNAPSHOT,
            params={"resource": resource, "after": after, "limit": page_size},
        )
        if resp.status_code != 200:
            _warn(feature, "snapshot_failed", resource=resource, status=resp.status_code, error=error_of(resp), request_id=request_id_of(resp))
            raise PunchPlayError(f"punchplay_{feature}_snapshot_http_{resp.status_code}", status_code=resp.status_code)
        data = safe_json(resp)
        if not isinstance(data, Mapping):
            _warn(feature, "snapshot_invalid_response", resource=resource, request_id=request_id_of(resp))
            raise PunchPlayError(f"punchplay_{feature}_snapshot_invalid_response")
        rows = data.get("items")
        if not isinstance(rows, list):
            raise PunchPlayError(f"punchplay_{feature}_snapshot_invalid_response")
        rows = [r for r in rows if isinstance(r, Mapping)] if isinstance(rows, list) else []
        guard.check(rows)
        if rows:
            yield rows
        if not data.get("hasMore"):
            return
        nxt = data.get("nextAfter")
        try:
            nxt_int = int(nxt) if nxt is not None else None
        except Exception:
            nxt_int = None
        if nxt_int is None or nxt_int <= after or not rows:
            _warn(feature, "snapshot_invalid_continuation", resource=resource, after=after, next_after=nxt)
            raise PunchPlayError(f"punchplay_{feature}_snapshot_invalid_continuation")
        after = nxt_int


_FEED_GUARD = threading.Lock()
_FEED_LOCKS: dict[str, threading.RLock] = {}
_FEED_RUNS: dict[str, tuple[str, str]] = {}
_WRITTEN: dict[str, tuple[str, float]] = {}
_WRITE_GEN: dict[str, int] = {}
_ZONELESS_STAMP = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?$")


def _feed_identity(adapter: Any) -> str | None:
    cfg = getattr(adapter, "config", None)
    if not isinstance(cfg, Mapping):
        return None
    block = resolve_provider_block(cfg, "punchplay", instance_id(adapter))
    account = str(block.get("user_id") or block.get("username") or "").strip()
    if not account:
        return None
    return f"{account}|{instance_id(adapter) or 'default'}|{block.get('scope') or ''}"


def _feed_lock(identity: str) -> threading.RLock:
    with _FEED_GUARD:
        return _FEED_LOCKS.setdefault(identity, threading.RLock())


def _feed_path(identity: str) -> Path:
    return _state_dir() / "punchplay" / f"feed.{hashlib.sha256(identity.encode()).hexdigest()[:32]}.json"


def _written_path(identity: str, resource: str) -> Path:
    return _state_dir() / "punchplay" / f"written.{hashlib.sha256(identity.encode()).hexdigest()[:32]}.{resource}.json"


def _empty_feed(cursor: str | None = None) -> dict[str, Any]:
    return {"schema": FEED_SCHEMA, "cursor": cursor, "resources": {}}


def _load_feed(path: Path) -> dict[str, Any]:
    data = read_json(path, None)
    if (not isinstance(data, dict) or data.get("schema") != FEED_SCHEMA or not isinstance(data.get("cursor"), str)
            or not data["cursor"] or not isinstance(data.get("resources"), dict)
            or not all(name in SNAPSHOT_RESOURCES and isinstance(rows, dict) for name, rows in data["resources"].items())):
        return _empty_feed()
    return data


def _save_feed(path: Path, store: Mapping[str, Any]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        return
    write_json(path, store)


def snapshot_stamps(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: snapshot_stamps(item) for key, item in value.items()}
    if isinstance(value, list):
        return [snapshot_stamps(item) for item in value]
    if isinstance(value, str):
        found = _ZONELESS_STAMP.match(value)
        if found:
            return f"{found.group(1)}.{(found.group(2) or '').ljust(3, '0')[:3]}Z"
    return value


def _change_pages(adapter: Any, cursor: str | None) -> Iterator[Mapping[str, Any]]:
    seen: set[str] = set()
    while True:
        raise_if_cancelled()
        params: dict[str, Any] = {"limit": FEED_PAGE_MAX}
        if cursor:
            params["cursor"] = cursor
        resp = punchplay_request(adapter, "GET", URL_SYNC_CHANGES, params=params)
        if resp.status_code != 200:
            _warn("feed", "feed_failed", status=resp.status_code, error=error_of(resp), request_id=request_id_of(resp))
            raise PunchPlayError(f"punchplay_feed_http_{resp.status_code}", status_code=resp.status_code)
        data = safe_json(resp)
        nxt = data.get("nextCursor") if isinstance(data, Mapping) else None
        if not isinstance(data, Mapping) or not isinstance(data.get("changes"), list) or not isinstance(nxt, str) or not nxt:
            raise PunchPlayError("punchplay_feed_invalid_response")
        yield data
        if data.get("resetRequired") is True or data.get("hasMore") is not True:
            return
        if nxt == cursor or nxt in seen:
            raise PunchPlayError("punchplay_feed_repeated_cursor")
        seen.add(nxt)
        cursor = nxt


def _apply_change(store: dict[str, Any], change: Any) -> None:
    if not isinstance(change, Mapping):
        raise PunchPlayError("punchplay_feed_invalid_change")
    resource, rid, operation = change.get("resource"), str(change.get("resourceId") or ""), change.get("operation")
    data = change.get("data")
    if resource not in SNAPSHOT_RESOURCES or not rid or operation not in ("upsert", "delete") or (
            operation == "upsert" and not isinstance(data, Mapping)):
        raise PunchPlayError("punchplay_feed_invalid_change")
    rows = store["resources"].get(resource)
    if rows is None:
        return
    if operation == "delete":
        rows.pop(rid, None)
    else:
        rows[rid] = snapshot_stamps(data)


def _advance_feed(adapter: Any, store: dict[str, Any]) -> dict[str, Any]:
    applied = 0
    for page in _change_pages(adapter, store.get("cursor")):
        if page.get("resetRequired") is True:
            if store.get("cursor"):
                _warn("feed", "feed_reset_required")
            return _empty_feed(str(page["nextCursor"]))
        for change in page["changes"]:
            _apply_change(store, change)
            applied += 1
        store["cursor"] = str(page["nextCursor"])
    _dbg("feed", "feed_caught_up", changes=applied, resources=sorted(store["resources"]))
    return store


def _snapshot_rows(adapter: Any, resource: str, feature: str) -> dict[str, Any]:
    rows: dict[str, Any] = {}
    for page in snapshot_pages(adapter, resource, feature=feature):
        for row in page:
            rid = str(row.get("id") or "")
            if not rid:
                raise PunchPlayError(f"punchplay_{feature}_snapshot_row_without_id")
            rows[rid] = dict(row)
    return rows


def _capture_active() -> bool:
    return capture_mode.current() is not None and capture_mode.active("PUNCHPLAY")


def feed_written(adapter: Any) -> None:
    try:
        identity = _feed_identity(adapter)
    except Exception:
        return
    if identity is None:
        return
    with _FEED_GUARD:
        _WRITTEN[identity] = (log_run_id.get() or "", time.monotonic())
        _WRITE_GEN[identity] = _WRITE_GEN.get(identity, 0) + 1
        _FEED_RUNS.pop(identity, None)
    for resource in SNAPSHOT_RESOURCES:
        try:
            _written_path(identity, resource).unlink(missing_ok=True)
        except OSError:
            pass


def _drop_written_files() -> None:
    try:
        paths = list((_state_dir() / "punchplay").glob("written.*.json"))
    except OSError:
        return
    for path in paths:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


register_cache("punchplay_written", _drop_written_files, after_worker=False)


def _drop_feed(identity: str) -> None:
    with _feed_lock(identity):
        with _FEED_GUARD:
            _FEED_RUNS.pop(identity, None)
        try:
            _feed_path(identity).unlink(missing_ok=True)
        except OSError:
            pass


def _wrote_lately(identity: str) -> bool:
    with _FEED_GUARD:
        mark = _WRITTEN.get(identity)
    if mark is None:
        return False
    run = log_run_id.get() or ""
    return bool(run and mark[0] == run) or time.monotonic() - mark[1] < FEED_SETTLE_S


def _feed_rows(adapter: Any, identity: str, resource: str, feature: str) -> list[dict[str, Any]]:
    run = log_run_id.get() or ""
    with _feed_lock(identity):
        path = _feed_path(identity)
        store = _load_feed(path)
        with _FEED_GUARD:
            caught_up = bool(run) and _FEED_RUNS.get(identity) == (run, store.get("cursor"))
        if caught_up and resource in store["resources"]:
            return list(store["resources"][resource].values())
        try:
            if not caught_up:
                store = _advance_feed(adapter, store)
        except PunchPlayError as exc:
            if exc.status_code in (401, 403):
                raise
            _warn("feed", "feed_rebuild", reason=str(exc))
            store = _advance_feed(adapter, _empty_feed())
        if resource not in store["resources"]:
            store["resources"][resource] = _snapshot_rows(adapter, resource, feature)
            _info("feed", "feed_snapshot_loaded", resource=resource, rows=len(store["resources"][resource]))
        _save_feed(path, store)
        if run:
            with _FEED_GUARD:
                _FEED_RUNS[identity] = (run, str(store.get("cursor") or ""))
        return list(store["resources"][resource].values())


def _written_run_pages(adapter: Any, identity: str, resource: str, feature: str) -> Iterator[Sequence[Mapping[str, Any]]]:
    run = log_run_id.get() or ""
    if not run:
        yield from snapshot_pages(adapter, resource, feature=feature)
        return
    with _FEED_GUARD:
        gen = _WRITE_GEN.get(identity, 0)
    path = _written_path(identity, resource)
    with _feed_lock(identity):
        kept = _load_written(path, run, gen)
    if kept is not None:
        for start in range(0, len(kept), PAGE_MAX):
            yield kept[start:start + PAGE_MAX]
        return
    out = _WrittenRows(path, run, gen)
    try:
        for page in snapshot_pages(adapter, resource, feature=feature):
            out.add(page)
            yield page
        if out.finish():
            with _feed_lock(identity):
                with _FEED_GUARD:
                    current = _WRITE_GEN.get(identity, 0) == gen
                if current:
                    out.keep()
    finally:
        out.discard()


class _WrittenRows:
    def __init__(self, path: Path, run: str, gen: int) -> None:
        self.path = path
        self.tmp = Path(f"{path}.{secrets.token_hex(4)}.tmp")
        self.handle: Any = None
        self.rows = 0
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            self.handle = open(self.tmp, "w", encoding="utf-8")
            self.handle.write(json.dumps({"run": run, "gen": gen}, ensure_ascii=False)[:-1] + ',"rows":[')
        except Exception:
            self.discard()

    def add(self, page: Sequence[Mapping[str, Any]]) -> None:
        if self.handle is None:
            return
        try:
            for row in page:
                self.handle.write(("," if self.rows else "") + json.dumps(row, ensure_ascii=False))
                self.rows += 1
        except Exception:
            self.discard()

    def finish(self) -> bool:
        if self.handle is None:
            return False
        try:
            self.handle.write("]}")
            self.handle.close()
            self.handle = None
            return True
        except Exception:
            self.discard()
            return False

    def keep(self) -> None:
        try:
            self.tmp.replace(self.path)
        except OSError:
            pass

    def discard(self) -> None:
        if self.handle is not None:
            try:
                self.handle.close()
            except Exception:
                pass
            self.handle = None
        try:
            self.tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _load_written(path: Path, run: str, gen: int) -> list[dict[str, Any]] | None:
    data = read_json(path, None)
    if not isinstance(data, dict) or data.get("run") != run or data.get("gen") != gen:
        return None
    rows = data.get("rows")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        return None
    return rows


def resource_pages(adapter: Any, resource: str, *, feature: str) -> Iterator[Sequence[Mapping[str, Any]]]:
    if resource not in SNAPSHOT_RESOURCES:
        raise PunchPlayError(f"unsupported snapshot resource: {resource}")
    identity = _feed_identity(adapter)
    if identity is None or _capture_active():
        yield from snapshot_pages(adapter, resource, feature=feature)
        return
    if _wrote_lately(identity):
        yield from _written_run_pages(adapter, identity, resource, feature)
        return
    try:
        rows = _feed_rows(adapter, identity, resource, feature)
    except Exception as exc:
        invalid = isinstance(exc, PunchPlayError) and exc.status_code is None
        _warn("feed", "feed_fallback_snapshot", resource=resource, reason=str(exc)[:200], dropped=invalid)
        if invalid:
            _drop_feed(identity)
        yield from snapshot_pages(adapter, resource, feature=feature)
        return
    for start in range(0, len(rows), PAGE_MAX):
        yield rows[start:start + PAGE_MAX]


def _bulk_failure(entry: Mapping[str, Any], **details: Any) -> dict[str, Any]:
    failure = {"key": str(entry.get("key") or ""), **details}
    item = entry.get("item")
    if isinstance(item, Mapping):
        failure["item"] = dict(item)
    return failure


def classify_bulk_results(
    results: Any,
    sent: Sequence[Mapping[str, Any]],
    key_by_index: Mapping[int, str],
) -> dict[str, Any]:
    confirmed: list[str] = []
    skipped_keys: list[str] = []
    unresolved_keys: list[str] = []
    deferred_keys: list[str] = []
    accepted_keys: list[str] = []
    unresolved: list[dict[str, Any]] = []
    resolved_tmdb: dict[str, int] = {}
    status_counts: dict[str, int] = {}

    rows = results if isinstance(results, list) else []
    seen_index: set[int] = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        raw_index = row.get("index")
        if raw_index is None:
            continue
        try:
            idx = int(raw_index)
        except Exception:
            continue
        seen_index.add(idx)
        key = key_by_index.get(idx) or str(row.get("client_item_id") or "").strip()
        status = str(row.get("status") or "").strip()
        if not key:
            continue
        if status:
            status_counts[status] = status_counts.get(status, 0) + 1
        if status in ("inserted", "updated", "removed"):
            confirmed.append(key)
            accepted_keys.append(key)
            tmdb = _as_int(row.get("resolved_tmdb_id"))
            if tmdb:
                resolved_tmdb[key] = tmdb
        elif status == "skipped":
            skipped_keys.append(key)
            accepted_keys.append(key)
            tmdb = _as_int(row.get("resolved_tmdb_id"))
            if tmdb:
                resolved_tmdb[key] = tmdb
        elif status == "deferred" and str(row.get("reason") or "").strip() != "resolver_unavailable":
            deferred_keys.append(key)
            accepted_keys.append(key)
        else:
            unresolved_keys.append(key)
            entry = {
                "key": key,
                "status": status or "invalid",
                "error": str(row.get("error") or "")[:200],
            }
            reason = str(row.get("reason") or "").strip()
            if reason:
                entry["reason"] = reason[:100]
            unresolved.append(_bulk_failure(sent[idx] if 0 <= idx < len(sent) else {}, **entry))

    for idx, key in key_by_index.items():
        if idx not in seen_index and key:
            unresolved_keys.append(key)
            unresolved.append(_bulk_failure(sent[idx] if 0 <= idx < len(sent) else {}, key=key, status="missing_result"))

    return {
        "confirmed_keys": confirmed,
        "skipped_keys": skipped_keys,
        "unresolved_keys": unresolved_keys,
        "deferred_keys": deferred_keys,
        "accepted_keys": accepted_keys,
        "unresolved": unresolved,
        "resolved_tmdb": resolved_tmdb,
        "status_counts": status_counts,
    }


def bulk_write(
    adapter: Any,
    resource: str,
    items: Sequence[Mapping[str, Any]],
    key_of: Any,
    *,
    feature: str,
) -> dict[str, Any]:
    if resource not in ("history", "ratings", "watchlist"):
        raise PunchPlayError(f"unsupported bulk resource: {resource}")

    confirmed: list[str] = []
    skipped_keys: list[str] = []
    unresolved_keys: list[str] = []
    deferred_keys: list[str] = []
    accepted_keys: list[str] = []
    unresolved: list[dict[str, Any]] = []
    resolved_tmdb: dict[str, int] = {}
    status_counts: dict[str, int] = {}
    ok = True

    batches = [(batch, False) for batch in chunk_items(items)]
    for batch, retried in batches:
        payload = {"items": [dict(entry.get("payload") or {}) for entry in batch]}
        key_by_index = {i: str(entry.get("key") or "") for i, entry in enumerate(batch)}
        operation_id = f"{time.time_ns()}-{secrets.token_hex(8)}"

        attempt = 0
        waits = 0
        while True:
            headers = {"Idempotency-Key": idempotency_key(resource, payload, attempt=attempt, operation_id=operation_id)}
            try:
                resp = punchplay_request(
                    adapter,
                    "POST",
                    URL_BULK.format(resource=resource),
                    json=payload,
                    headers=headers,
                )
            except requests.RequestException as exc:
                if not retried:
                    raise
                ok = False
                error = type(exc).__name__
                for entry in batch:
                    key = str(entry.get("key") or "")
                    if key:
                        unresolved_keys.append(key)
                        unresolved.append(_bulk_failure(entry, status="transport_error", reason=f"write_failed:{error}", error=error))
                _warn(feature, "bulk_recovery_failed", resource=resource, error=error, items=len(batch))
                resp = None
                break
            code = int(resp.status_code)
            err = error_of(resp)

            if code == 409 and err == "request_in_progress" and waits < 3:
                time.sleep(min(5.0, retry_after_of(resp) or 1.5 * (waits + 1)))
                waits += 1
                continue
            unclear = err == "idempotency_indeterminate" and single_write_active()
            if code == 409 and err in ("idempotency_conflict", "idempotency_indeterminate") and attempt < 2 and not unclear:
                _warn(feature, "bulk_idempotency_retry", resource=resource, error=err, request_id=request_id_of(resp))
                attempt += 1
                continue
            break

        if resp is None:
            continue

        if not (200 <= code < 300):
            ok = False
            for entry in batch:
                key = str(entry.get("key") or "")
                if key:
                    unresolved_keys.append(key)
                    unresolved.append(_bulk_failure(entry, status=f"http:{code}", error=err))
            _warn(feature, "bulk_write_failed", resource=resource, status=code, error=err, request_id=request_id_of(resp), items=len(batch))
            continue

        body = safe_json(resp) or {}
        results = body.get("results") if isinstance(body, Mapping) else None
        if not retried and isinstance(results, list):
            retry_entries: dict[int, dict[str, Any]] = {}
            remaining_results: list[Any] = []
            resolver_unavailable = False
            for row in results:
                try:
                    idx = int(row["index"]) if isinstance(row, Mapping) else -1
                except (KeyError, TypeError, ValueError):
                    idx = -1
                if idx not in key_by_index:
                    remaining_results.append(row)
                    continue
                status = str(row.get("status") or "").strip()
                reason = str(row.get("reason") or "").strip()
                retry_payload = dict(batch[idx].get("payload") or {})
                if status == "invalid" and reason == "id_conflict" and retry_payload.get("tmdb_id") and any(
                    retry_payload.get(k) for k in ("imdb_id", "tvdb_id", "mal_id")
                ):
                    for field in ("imdb_id", "tvdb_id", "mal_id"):
                        retry_payload.pop(field, None)
                elif status == "deferred" and reason == "resolver_unavailable":
                    resolver_unavailable = True
                else:
                    remaining_results.append(row)
                    continue
                retry_entries[idx] = {**batch[idx], "payload": retry_payload}
            if retry_entries:
                if resolver_unavailable:
                    time.sleep(1.0)
                batches.append((list(retry_entries.values()), True))
                key_by_index = {idx: key for idx, key in key_by_index.items() if idx not in retry_entries}
                results = remaining_results
        parsed = classify_bulk_results(
            results,
            [dict(e) for e in batch],
            key_by_index,
        )
        confirmed.extend(parsed["confirmed_keys"])
        skipped_keys.extend(parsed["skipped_keys"])
        unresolved_keys.extend(parsed["unresolved_keys"])
        deferred_keys.extend(parsed["deferred_keys"])
        accepted_keys.extend(parsed["accepted_keys"])
        unresolved.extend(parsed["unresolved"])
        resolved_tmdb.update(parsed["resolved_tmdb"])
        for status, count in (parsed.get("status_counts") or {}).items():
            status_counts[str(status)] = status_counts.get(str(status), 0) + int(count or 0)

        _dbg(
            feature,
            "bulk_write_batch",
            resource=resource,
            items=len(batch),
            inserted=body.get("inserted") if isinstance(body, Mapping) else None,
            updated=body.get("updated") if isinstance(body, Mapping) else None,
            removed=body.get("removed") if isinstance(body, Mapping) else None,
            skipped=body.get("skipped") if isinstance(body, Mapping) else None,
            deferred=body.get("deferred") if isinstance(body, Mapping) else None,
            invalid=body.get("invalid") if isinstance(body, Mapping) else None,
        )

    return {
        "ok": ok,
        "confirmed_keys": confirmed,
        "skipped_keys": skipped_keys,
        "unresolved_keys": unresolved_keys,
        "deferred_keys": deferred_keys,
        "accepted_keys": accepted_keys,
        "unresolved": unresolved,
        "resolved_tmdb": resolved_tmdb,
        "status_counts": status_counts,
    }
