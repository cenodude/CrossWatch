# cw_platform/bingebase_http.py
# CrossWatch - Shared BingeBase rate limits and quota state per account
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import logging
import threading
import time
from collections.abc import Mapping
from email.utils import parsedate_to_datetime
from typing import Any

from cw_platform.run_control import raise_if_cancelled

DAY_POLICY = "day"
UNAVAILABLE_POLICY = "unavailable"
MAX_WAIT_BACKGROUND_S = 90.0
MAX_WAIT_FOREGROUND_S = 10.0
MAX_BLOCK_S = 86400.0 + 600.0
DEFAULT_BLOCK_S = 60.0

_LOG = logging.getLogger("crosswatch.bingebase_http")
_GUARD = threading.Lock()
_ACCOUNTS: dict[str, "_Account"] = {}
_LIMIT_HEADERS = ("X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset",
                  "X-Quota-Limit", "X-Quota-Remaining", "X-Quota-Reset", "Retry-After")


class LimitReached(RuntimeError):
    def __init__(self, policy: str, retry_after: float):
        super().__init__(f"bingebase_{policy}_limit")
        self.policy = policy
        self.retry_after = max(0.0, float(retry_after))


class _Account:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.blocked: dict[str, float] = {}
        self.quota: dict[str, Any] = {}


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
    text = str(value if value is not None else "").strip()
    if not text.isascii() or not text.isdecimal() or len(text) > 15:
        return None
    return int(text)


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
    waits = request("bingebase_block", key) if request else current_waits(key)
    if not waits:
        return
    if DAY_POLICY in waits:
        raise LimitReached(DAY_POLICY, waits[DAY_POLICY])
    policy = max(waits, key=lambda name: waits[name])
    wait = waits[policy]
    if wait > cap:
        raise LimitReached(policy, wait)
    if wait > 5.0:
        _LOG.info("BingeBase rate limit reached, waiting %.0fs", wait)
    _sleep(wait, background)


def _policy_of(code: int, limit: str, retry: float) -> str:
    name = str(limit or "").strip().lower()
    if code == 503:
        return "minute" if name == UNAVAILABLE_POLICY else ""
    if name == DAY_POLICY or (not name and retry > 120):
        return DAY_POLICY
    return "minute"


def record_response(key: str, status: Any, headers: Any, limit: str = "", started_at: float = 0.0) -> None:
    code = _int(status) or 0
    started = float(started_at or time.time())
    request = _worker_request()
    if request:
        request("bingebase_quota", key, code,
                {name: value for name in _LIMIT_HEADERS if (value := header(headers, name))}, limit, started)
    observed: dict[str, Any] = {}
    for name, field in (("X-RateLimit-Remaining", "minute_remaining"), ("X-RateLimit-Reset", "minute_reset"),
                        ("X-Quota-Limit", "daily_limit"), ("X-Quota-Remaining", "daily_remaining"),
                        ("X-Quota-Reset", "daily_reset")):
        value = _int(header(headers, name))
        if value is not None:
            observed[field] = value
    account = _account(key)
    now = time.time()
    with account.lock:
        if observed and started >= float(account.quota.get("started_at") or 0):
            account.quota.update(observed)
            account.quota["started_at"] = started
            account.quota["observed_at"] = now
            reset = observed.get("daily_reset")
            if reset is not None and 0 <= reset <= MAX_BLOCK_S:
                account.quota["daily_resets_at"] = int(now + reset)
        policy = _policy_of(code, limit, retry_after_seconds(headers)) if code in (429, 503) else ""
        if policy:
            retry = retry_after_seconds(headers)
            until = now + (retry or DEFAULT_BLOCK_S)
            account.blocked[policy] = max(account.blocked.get(policy, 0.0), until)
            if code == 429 and policy == DAY_POLICY:
                account.quota.update({"daily_remaining": 0, "daily_resets_at": int(until), "observed_at": now})
            return
        if observed.get("daily_remaining") == 0 and "daily_reset" in observed:
            account.blocked[DAY_POLICY] = max(account.blocked.get(DAY_POLICY, 0.0), now + max(1, observed["daily_reset"]))
        elif observed.get("minute_remaining") == 0 and "minute_reset" in observed:
            account.blocked["minute"] = max(account.blocked.get("minute", 0.0), now + max(1, observed["minute_reset"]))


def status_fields(key: str) -> dict[str, Any]:
    account = _account(key)
    with account.lock:
        data = dict(account.quota)
    if "daily_remaining" not in data:
        return {}
    now = time.time()
    resets_at = int(data.get("daily_resets_at") or 0)
    if resets_at and resets_at <= now:
        return {"daily_quota_expired": True}
    out: dict[str, Any] = {"daily_remaining": int(data["daily_remaining"]), "daily_seen_at": float(data.get("observed_at") or 0)}
    if int(data.get("daily_limit") or 0) > 0:
        out["daily_limit"] = int(data["daily_limit"])
    if resets_at:
        out["daily_resets_at"] = resets_at
    return out
