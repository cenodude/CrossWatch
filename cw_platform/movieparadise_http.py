# cw_platform/movieparadise_http.py
# CrossWatch - Shared Movie Paradise rate limits, write slot and quota state per account
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import logging
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
from typing import Any

from cw_platform.run_control import raise_if_cancelled

DAY_POLICIES = ("write_items",)
MAX_WAIT_BACKGROUND_S = 90.0
MAX_WAIT_FOREGROUND_S = 10.0
MAX_BLOCK_S = 86400.0
DEFAULT_BLOCK_S = 60.0

_LOG = logging.getLogger("crosswatch.movieparadise_http")
_GUARD = threading.Lock()
_ACCOUNTS: dict[str, "_Account"] = {}
_LIMIT_HEADERS = ("X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset", "X-Items-Remaining",
                  "X-Items-Pool-Remaining", "X-Items-Pool-Hold", "X-RateLimit-Policy", "Retry-After")


class LimitReached(RuntimeError):
    def __init__(self, policy: str, retry_after: float):
        super().__init__(f"movieparadise_{policy}_limit")
        self.policy = policy
        self.retry_after = max(0.0, float(retry_after))


class _Account:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.write_lock = threading.RLock()
        self.blocked: dict[str, float] = {}
        self.quota: dict[str, Any] = {}
        self.remote_depth = 0


def _worker_request() -> Any:
    from cw_platform.connection_status import worker_request

    return worker_request


def account_key(block: Mapping[str, Any] | None, instance_id: Any = "default") -> str:
    data = block or {}
    user = str(data.get("user_id") or "").strip()
    if user:
        return f"user:{user}"
    token = str(data.get("refresh_token") or data.get("access_token") or "").strip()
    if token:
        return "token:" + hashlib.sha256(token.encode()).hexdigest()[:16]
    return f"instance:{str(instance_id or 'default').strip() or 'default'}"


def _account(key: str) -> _Account:
    with _GUARD:
        account = _ACCOUNTS.get(key)
        if account is None:
            account = _Account()
            _ACCOUNTS[key] = account
        return account


def reset() -> None:
    with _GUARD:
        _ACCOUNTS.clear()


def header(headers: Any, name: str) -> str:
    if not isinstance(headers, Mapping):
        try:
            headers = dict(headers or {})
        except Exception:
            return ""
    for key, value in headers.items():
        if str(key).lower() == name.lower():
            return str(value or "").strip()
    return ""


def _int(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def retry_after_seconds(headers: Any) -> float:
    raw = header(headers, "Retry-After")
    if not raw:
        return 0.0
    try:
        return max(0.0, min(MAX_BLOCK_S, float(raw)))
    except ValueError:
        pass
    try:
        return max(0.0, min(MAX_BLOCK_S, parsedate_to_datetime(raw).timestamp() - time.time()))
    except (TypeError, ValueError, OverflowError):
        return 0.0


def _sleep(seconds: float, background: bool) -> None:
    end = time.monotonic() + max(0.0, seconds)
    while (left := end - time.monotonic()) > 0:
        if background:
            raise_if_cancelled()
        time.sleep(min(0.5, left))


def current_waits(key: str) -> dict[str, float]:
    account = _account(key)
    with account.lock:
        now = time.time()
        return {policy: until - now for policy, until in account.blocked.items() if until > now}


def before_request(key: str, *, background: bool = False) -> None:
    request = _worker_request()
    cap = MAX_WAIT_BACKGROUND_S if background else MAX_WAIT_FOREGROUND_S
    waits = request("movieparadise_waits", key) if request else current_waits(key)
    for policy in DAY_POLICIES:
        if policy in waits:
            raise LimitReached(policy, waits[policy])
    if not waits:
        return
    policy = max(waits, key=lambda name: waits[name])
    wait = waits[policy]
    if wait > cap:
        raise LimitReached(policy, wait)
    if wait > 5.0:
        _LOG.info("Movie Paradise rate limit reached, waiting %.0fs", wait)
    _sleep(wait, background)


def record_response(key: str, status: Any, headers: Any) -> None:
    request = _worker_request()
    code = _int(status) or 0
    if request:
        request("movieparadise_response", key, code,
                {name: value for name in _LIMIT_HEADERS if (value := header(headers, name))})
    account = _account(key)
    observed: dict[str, Any] = {}
    for name, field in (("X-RateLimit-Limit", "minute_limit"), ("X-RateLimit-Remaining", "minute_remaining"),
                        ("X-RateLimit-Reset", "minute_reset"), ("X-Items-Remaining", "items_remaining"), ("X-Items-Pool-Remaining", "items_pool_remaining")):
        value = _int(header(headers, name))
        if value is not None and value >= 0:
            observed[field] = value
    hold = header(headers, "X-Items-Pool-Hold")
    policy = header(headers, "X-RateLimit-Policy").lower() or "minute"
    now = time.time()
    with account.lock:
        if hold:
            observed["items_pool_hold"] = hold
        elif "items_pool_remaining" in observed:
            observed["items_pool_hold"] = None
        if observed and code != 429:
            account.quota.update(observed)
            account.quota["observed_at"] = now
        if code == 429:
            wait = retry_after_seconds(headers) or DEFAULT_BLOCK_S
            account.blocked[policy] = max(account.blocked.get(policy, 0.0), now + wait)
            account.quota.setdefault("limited", {})[policy] = now + wait
        elif observed.get("minute_remaining") == 0 and "minute_reset" in observed:
            account.blocked["minute"] = max(account.blocked.get("minute", 0.0), now + max(1, observed["minute_reset"]))


def record_capabilities(key: str, data: Mapping[str, Any] | None) -> None:
    limits = (data or {}).get("limits")
    if not isinstance(limits, Mapping):
        return
    request = _worker_request()
    if request:
        request("movieparadise_capabilities", key, {"limits": dict(limits)})
    account = _account(key)
    with account.lock:
        account.quota["limits"] = dict(limits)
        account.quota["capabilities_at"] = time.time()


def quota(key: str) -> dict[str, Any]:
    account = _account(key)
    with account.lock:
        out = dict(account.quota)
        now = time.time()
        out["limited"] = {policy: until for policy, until in account.blocked.items() if until > now}
        return out


def is_write(method: str, url: str) -> bool:
    return str(method or "GET").upper() not in ("GET", "HEAD", "OPTIONS") and "/v1/sync/" in str(url or "")


@contextmanager
def write_slot(key: str) -> Iterator[None]:
    account = _account(key)
    lock = account.write_lock
    while not lock.acquire(timeout=0.5):
        raise_if_cancelled()
    request = None
    try:
        if account.remote_depth == 0 and (pending := _worker_request()):
            while not pending("movieparadise_write", key, True):
                raise_if_cancelled()
                time.sleep(0.5)
            request = pending
        account.remote_depth += 1
        try:
            yield
        finally:
            account.remote_depth -= 1
            if request is not None:
                request("movieparadise_write", key, False)
    finally:
        lock.release()


def _next_utc_midnight(now: float) -> int:
    return (int(now) // 86400 + 1) * 86400


def status_fields(key: str) -> dict[str, Any]:
    data = quota(key)
    known = data.get("limits")
    limits: Mapping[str, Any] = known if isinstance(known, Mapping) else {}
    now = time.time()
    seen = float(data.get("observed_at") or 0)
    caps_at = float(data.get("capabilities_at") or 0)
    out: dict[str, Any] = {}
    daily_limit = limits.get("write_items_per_day")
    if isinstance(daily_limit, int) and daily_limit > 0:
        out["mp_items_limit"] = daily_limit
    if "items_remaining" in data and seen:
        if seen < (int(now) // 86400) * 86400:
            out["mp_quota_expired"] = True
        else:
            out["mp_items_remaining"] = int(data["items_remaining"])
            out["mp_resets_at"] = _next_utc_midnight(now)
    header_pool = data.get("items_pool_remaining") if seen >= caps_at else None
    pool = header_pool if header_pool is not None else limits.get("write_items_pool_remaining")
    if isinstance(pool, int) and pool >= 0:
        out["mp_pool_remaining"] = pool
    if "items_pool_hold" in data and seen >= caps_at:
        hold = data.get("items_pool_hold")
    else:
        hold = limits.get("write_items_pool_hold")
    if hold:
        out["mp_pool_hold"] = str(hold)
    return out
