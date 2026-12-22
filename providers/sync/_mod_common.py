# /providers/sync/_mod_common.py
# CrossWatch common sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.app_version import user_agent as http_user_agent

import json
import os
import time
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, Generator, Mapping
from urllib.parse import parse_qs, urlparse

import requests

from _logging import _redact_log_text

from ._log import log as cw_log
from cw_platform.run_control import raise_if_cancelled
from cw_platform.interactive_reads import replaying

__VERSION__ = "0.2.1"
MAX_RETRY_AFTER_SLEEP_S = 60.0
CANCEL_SLEEP_SLICE_S = 0.25


def observation_time(adapter: Any, fallback: Callable[[], str] | None = None) -> str:
    config = getattr(adapter, "config", None) or getattr(adapter, "raw_cfg", None)
    planned_at = config.get("_cw_interactive_planned_at") if isinstance(config, Mapping) else None
    if isinstance(planned_at, (int, float)) and planned_at > 0:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(planned_at))
    return fallback() if fallback is not None else ""


__all__ = [
    "HitSession",
    "make_emitter",
    "build_session",
    "parse_rate_limit",
    "safe_json",
    "request_with_retries",
    "make_snapshot_progress",
    "SnapshotProgress",
    "label_simkl",
    "label_trakt",
    "label_plex",
    "label_jellyfin",
    "label_emby",
    "SimpleRateLimiter",
    "unresolved_key",
    "unresolved_keys",
    "dedup_keys",
    "build_op_result",
]


def unresolved_key(entry: Any, key_of: Callable[[Any], Any] | None = None) -> str:
    if isinstance(entry, str):
        return entry
    if isinstance(entry, Mapping):
        for field in ("key", "_cw_key"):
            v = entry.get(field)
            if isinstance(v, str) and v:
                return v
        inner = entry.get("item")
        obj = inner if isinstance(inner, Mapping) else entry
        if key_of is not None:
            try:
                return str(key_of(obj) or "")
            except Exception:
                return ""
    return ""


def unresolved_keys(unresolved: Any, key_of: Callable[[Any], Any] | None = None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for u in unresolved or []:
        k = unresolved_key(u, key_of)
        if k and k not in seen:
            seen.add(k)
            out.append(k)
    return out


def dedup_keys(keys: Any) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for x in keys or []:
        s = str(x or "").strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def build_op_result(
    *,
    ok: bool = True,
    count: int = 0,
    confirmed_keys: Any = None,
    unresolved_keys: Any = None,
    unresolved: Any = None,
    results: Any = None,
    **extra: Any,
) -> dict[str, Any]:
    res: dict[str, Any] = {
        "ok": bool(ok),
        "count": int(count or 0),
        "confirmed_keys": dedup_keys(confirmed_keys),
        "unresolved_keys": dedup_keys(unresolved_keys),
        "unresolved": list(unresolved or []),
        "results": list(results or []),
    }
    for key, value in (extra or {}).items():
        if value is not None:
            res[key] = value
    return res


def with_skipped_keys(result: dict[str, Any], *, dry_run: bool = False) -> dict[str, Any]:
    rows = result.get("results") or []
    taken = {*(result.get("unresolved_keys") or []), *(result.get("confirmed_keys") or [])}
    skipped = [key for key in dedup_keys(
        row.get("canonical_key") or row.get("key")
        for row in rows
        if isinstance(row, Mapping) and str(row.get("status") or "") == "skipped"
    ) if key not in taken]
    if dry_run or result.get("dry_run") or not skipped:
        return result
    result["skipped_keys"] = dedup_keys([*(result.get("skipped_keys") or []), *skipped])
    skipped_set = set(skipped)
    reasons = {str(row.get("canonical_key") or row.get("key")): str(row["reason"]) for row in rows
               if isinstance(row, Mapping) and str(row.get("status") or "") == "skipped" and row.get("reason")
               and (row.get("canonical_key") or row.get("key")) in skipped_set}
    if reasons:
        result["skipped_reasons"] = {**(result.get("skipped_reasons") or {}), **reasons}
    if not isinstance(result.get("presence_confirmed_keys"), list):
        result["presence_confirmed_keys"] = [] if replaying() else list(result.get("confirmed_keys") or [])
    return result

EmitFn = Callable[[str, Mapping[str, Any]], None]
FeatureLabelFn = Callable[[str, str, Mapping[str, Any]], str]

class SimpleRateLimiter:

    def __init__(self, *, rates_per_sec: Mapping[str, float] | None = None):
        self._lock = threading.Lock()
        self._min_interval: dict[str, float] = {}
        self._last_ts: dict[str, float] = {}
        for k, v in dict(rates_per_sec or {}).items():
            try:
                r = float(v)
            except Exception:
                continue
            if r <= 0:
                continue
            self._min_interval[str(k).upper()] = 1.0 / r
        for k in self._min_interval.keys():
            self._last_ts[k] = 0.0

    def wait(self, key: str) -> float:
        k = str(key or "").upper()
        interval = float(self._min_interval.get(k) or 0.0)
        if interval <= 0:
            return 0.0
        slept = 0.0
        with self._lock:
            now = time.monotonic()
            last = float(self._last_ts.get(k) or 0.0)
            sleep_s = (last + interval) - now
            if sleep_s > 0:
                time.sleep(sleep_s)
                slept = float(sleep_s)
                now = time.monotonic()
            self._last_ts[k] = now
        return slept


def _safe_url(url: str) -> str:
    try:
        p = urlparse(url)
        if p.scheme and p.netloc:
            return f"{p.scheme}://{p.netloc}{p.path}"
        return p.path or str(url)
    except Exception:
        return str(url)


def _http_log(
    session: requests.Session,
    level: str,
    event: str,
    *,
    method: str,
    url: str,
    api_feature: str | None = None,
    status: int | None = None,
    attempt: int | None = None,
    max_retries: int | None = None,
    wait_s: float | None = None,
    dur_ms: int | None = None,
    error: str | None = None,
    **fields: Any,
) -> None:
    provider = getattr(session, "_provider", None)
    if not provider:
        return
    p = str(provider)
    cw_log(
        p,
        "http",
        level,
        event,
        method=str(method).upper(),
        url=_safe_url(url),
        api_feature=str(api_feature) if api_feature else None,
        status=int(status) if status is not None else None,
        attempt=int(attempt) if attempt is not None else None,
        max_retries=int(max_retries) if max_retries is not None else None,
        wait_s=float(wait_s) if wait_s is not None else None,
        dur_ms=int(dur_ms) if dur_ms is not None else None,
        error=str(error) if error else None,
        **fields,
    )


def make_emitter(ctx: Any) -> EmitFn:
    emit_fn: Callable[..., Any] | None = None
    try:
        if hasattr(ctx, "emit") and callable(getattr(ctx, "emit")):
            emit_fn = getattr(ctx, "emit")
        elif hasattr(ctx, "_emit") and callable(getattr(ctx, "_emit")):
            emit_fn = getattr(ctx, "_emit")
        elif callable(ctx):
            emit_fn = ctx
    except Exception:
        emit_fn = None

    def _emit(event: str, payload: Mapping[str, Any]) -> None:
        if not emit_fn:
            return
        try:
            try:
                emit_fn(event, **dict(payload))
            except TypeError:
                emit_fn(event, dict(payload))
        except Exception:
            pass

    return _emit

class SnapshotProgress:
    def __init__(
        self,
        ctx: Any,
        *,
        dst: str,
        feature: str,
        total: int | None = None,
        throttle_ms: int = 300,
    ):
        self._emit = make_emitter(ctx)
        self.dst = str(dst)
        self.feature = str(feature)
        self.total = int(total) if total is not None else None
        self._last_done = 0
        self._last_emitted = 0
        self._step = 100
        self._throttle_ms = int(throttle_ms)

    def tick(
        self,
        done: int,
        *,
        total: int | None = None,
        ok: bool | None = None,
        force: bool = False,
    ) -> None:
        t = self.total if total is None else total

        try:
            d = int(done or 0)
        except Exception:
            d = 0

        if not force:
            try:
                if int(d or 0) == 0 and int(t or 0) == 0:
                    self._last_done = 0
                    self._last_emitted = 0
                    return
            except Exception:
                pass

        self._last_done = max(self._last_done, d)

        if not force:
            if t is not None:
                try:
                    t_int = int(t)
                except Exception:
                    t_int = None
                else:
                    if d < self._last_emitted + self._step and d < t_int:
                        return
            else:
   
                if d < self._last_emitted + self._step:
                    return

        self._last_emitted = self._last_done

        payload: dict[str, Any] = {
            "dst": self.dst,
            "feature": self.feature,
            "done": int(self._last_done),
        }
        if t is not None:
            try:
                payload["total"] = int(t)
            except Exception:
                pass
        if ok is not None:
            payload["ok"] = bool(ok)
        self._emit("snapshot:progress", payload)

    def done(self, *, ok: bool | None = True, total: int | None = None) -> None:
        t = self.total if total is None else total

        payload: dict[str, Any] = {
            "dst": self.dst,
            "feature": self.feature,
            "done": int(self._last_done),
            "final": True,
        }
        if t is not None:
            try:
                payload["total"] = int(t)
            except Exception:
                pass
        if ok is not None:
            payload["ok"] = bool(ok)

        self._emit("snapshot:progress", payload)

def make_snapshot_progress(
    ctx: Any,
    *,
    dst: str,
    feature: str,
    total: int | None = None,
    throttle_ms: int = 300,
) -> SnapshotProgress:
    return SnapshotProgress(ctx, dst=dst, feature=feature, total=total, throttle_ms=throttle_ms)

def _get_query_value(url: str, params: Mapping[str, Any], name: str) -> str | None:
    qd = parse_qs(urlparse(url).query)
    v = params.get(name) if isinstance(params, Mapping) else None
    if isinstance(v, (list, tuple)):
        v = v[0] if v else None
    return (str(v) if v else None) or (qd.get(name, [None])[0])


def default_feature_label(
    provider: str,
    method: str,
    url: str,
    kw: Mapping[str, Any],
) -> str:
    p = urlparse(url)
    segs = [s for s in (p.path or "/").split("/") if s]
    head = "/".join(segs[:3]) or "unknown"
    return head.lower()


def label_emby(method: str, url: str, kw: Mapping[str, Any]) -> str:
    p = urlparse(url)
    segs = [s for s in (p.path or "/").split("/") if s]
    m = method.upper()

    if segs[:2] == ["System", "Ping"]:
        return "system:ping"
    if segs[:2] == ["System", "Info"]:
        return "system:info"

    if len(segs) >= 2 and segs[0] == "Users":
        if len(segs) >= 3 and segs[2] == "Views":
            return "library:views"
        if len(segs) >= 3 and segs[2] == "Items":
            if len(segs) >= 5 and segs[4] == "UserData":
                return "userdata"
            return "library:items"
        if "FavoriteItems" in segs:
            return "ratings:favorite"
        if "PlayedItems" in segs:
            return "history:add" if m == "POST" else ("history:remove" if m == "DELETE" else "history")

    if segs[:1] == ["Playlists"]:
        if m == "GET":
            return "playlists:index"
        if m == "POST":
            return "playlists:write"
        if m == "DELETE":
            return "playlists:delete"
        return "playlists"

    if segs[:1] == ["Collections"]:
        if m == "POST":
            return "collections:write"
        if m == "DELETE":
            return "collections:delete"
        return "collections"

    return default_feature_label("EMBY", method, url, kw)


def label_simkl(method: str, url: str, kw: Mapping[str, Any]) -> str:
    p = urlparse(url)
    segs = [s for s in (p.path or "/").split("/") if s]
    params = kw.get("params") or {}
    q_type = _get_query_value(url, params, "type")
    has_eps_watched = str(_get_query_value(url, params, "episode_watched_at") or "").lower() in ("1", "true", "yes", "y")

    if segs[:2] == ["sync", "activities"]:
        return "activities"
    if segs[:2] == ["sync", "all-items"]:
        bucket = (segs[2] if len(segs) >= 3 and segs[2] in ("movies", "shows", "anime") else None) or q_type
        feature = "history" if has_eps_watched else "watchlist"
        return f"{feature}:index:{bucket}" if bucket else f"{feature}:index"
    if segs[:2] == ["sync", "add-to-list"]:
        return "watchlist:add"
    if segs[:2] == ["sync", "history"]:
        if len(segs) >= 3 and segs[2] == "remove":
            return "history:remove"
        return "history:add" if method.upper() == "POST" else "history:index"
    if segs[:2] == ["sync", "ratings"]:
        if len(segs) >= 3 and segs[2] == "remove":
            return "ratings:remove"
        return "ratings:add" if method.upper() == "POST" else "ratings:index"

    return default_feature_label("SIMKL", method, url, kw)


def label_trakt(method: str, url: str, kw: Mapping[str, Any]) -> str:
    p = urlparse(url)
    segs = [s for s in (p.path or "/").split("/") if s]
    if segs[:2] == ["sync", "last_activities"]:
        return "activities"
    if segs[:2] == ["sync", "watchlist"]:
        if len(segs) >= 3 and segs[2] in ("movies", "shows", "seasons", "episodes"):
            return f"watchlist:index:{segs[2]}"
        return "watchlist:add" if method.upper() == "POST" and len(segs) == 2 else "watchlist:index"
    if segs[:2] == ["sync", "history"]:
        return "history:remove" if (len(segs) == 3 and segs[2] == "remove") else "history:add"
    if segs[:2] == ["sync", "ratings"]:
        return "ratings:index"
    return default_feature_label("TRAKT", method, url, kw)


def label_plex(method: str, url: str, kw: Mapping[str, Any]) -> str:
    p = urlparse(url)
    segs = [s for s in (p.path or "/").split("/") if s]
    if segs[:2] == ["status", "sessions"]:
        return "sessions"
    if segs[:2] == ["library", "sections"]:
        return "library:sections"
    if segs[:1] == [":"] and len(segs) >= 2 and segs[1] in ("scrobble", "unscrobble"):
        return "history:write"
    if segs[:1] == ["playlists"]:
        m = method.upper()
        if m == "GET":
            return "playlists:index"
        if m == "POST":
            return "playlists:create"
        if m == "DELETE":
            return "playlists:delete"
        if m == "PUT":
            return "playlists:update"
    return default_feature_label("PLEX", method, url, kw)


def label_jellyfin(method: str, url: str, kw: Mapping[str, Any]) -> str:
    p = urlparse(url)
    segs = [s for s in (p.path or "/").split("/") if s]
    if len(segs) >= 3 and segs[:2] == ["Users", segs[1]] and segs[2] == "Views":
        return "library:views"
    if len(segs) >= 3 and segs[:2] == ["Users", segs[1]] and segs[2] == "Items":
        return "library:items"
    if "FavoriteItems" in segs:
        return "ratings:favorite"
    if "PlayedItems" in segs:
        m = method.upper()
        if m == "POST":
            return "history:add"
        if m == "DELETE":
            return "history:remove"
        return "history"
    if "Episodes" in segs:
        return "shows:episodes"
    return default_feature_label("JELLYFIN", method, url, kw)


class HitSession(requests.Session):
    _rate_limiter: "SimpleRateLimiter | None"
    _rate_limiter_meta: "dict[str, Any] | None"

    def __init__(
        self,
        provider: str,
        emit: EmitFn,
        feature_label: FeatureLabelFn | None = None,
        emit_hits: bool | None = None,
    ):
        super().__init__()
        self.headers["User-Agent"] = http_user_agent(provider, override_env=f"CW_{provider.upper()}_UA")
        self._provider = provider
        self._emit = emit
        self._label = feature_label or (lambda m, u, kw: default_feature_label(provider, m, u, kw))
        self._emit_hits = bool(os.getenv("CW_API_HITS")) if emit_hits is None else bool(emit_hits)
        self._on_request: Callable[[Mapping[str, Any]], object] | None = None
        self._rate_limiter = None
        self._rate_limiter_meta = None
        self._read_posts: tuple[str, ...] = ()
        try:
            self._rl_log_every_s = max(1.0, float(os.getenv("CW_RATE_LIMIT_LOG_EVERY_S", "60")))
        except Exception:
            self._rl_log_every_s = 60.0
        try:
            self._rl_log_min_sleep_s = max(0.0, float(os.getenv("CW_RATE_LIMIT_LOG_MIN_SLEEP_S", "0.5")))
        except Exception:
            self._rl_log_min_sleep_s = 0.5
        self._rl_log_state: dict[str, dict[str, float | int]] = {}

    def _log_rate_limit_summary(self, bucket: str, slept: float) -> None:
        now = time.monotonic()
        state = self._rl_log_state.setdefault(
            bucket,
            {"window_start": now, "count": 0, "total_sleep_s": 0.0},
        )
        state["count"] = int(state["count"]) + 1
        state["total_sleep_s"] = float(state["total_sleep_s"]) + float(slept)

        window_age = now - float(state["window_start"])
        if window_age < self._rl_log_every_s:
            return
        if float(state["total_sleep_s"]) < self._rl_log_min_sleep_s:
            return

        try:
            meta = self._rate_limiter_meta or {}
            cw_log(
                self._provider,
                "ratelimit",
                "debug",
                "client throttle activity",
                bucket=bucket,
                events=int(state["count"]),
                total_sleep_s=round(float(state["total_sleep_s"]), 3),
                last_sleep_s=round(float(slept), 3),
                configured_rps=meta.get("get_per_sec" if bucket == "GET" else "post_per_sec"),
                window_s=round(window_age, 1),
            )
        except Exception:
            pass

        state["window_start"] = now
        state["count"] = 0
        state["total_sleep_s"] = 0.0

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        try:
            limiter = getattr(self, "_rate_limiter", None)
            if limiter is not None and hasattr(limiter, "wait"):
                m = str(method).upper()
                read_posts = getattr(self, "_read_posts", ())
                bucket = "GET" if m == "GET" or (m == "POST" and read_posts and urlparse(url).path.startswith(read_posts)) else "POST"
                slept = float(limiter.wait(bucket) or 0.0)  # type: ignore[call-arg]
                if slept > 0:
                    self._log_rate_limit_summary(bucket, slept)
        except Exception:
            pass
        try:
            resp = super().request(method, url, **kwargs)
            return resp
        finally:
            try:
                feature = self._label(method.upper(), url, kwargs)
            except Exception:
                feature = "unknown"
            if self._emit_hits:
                try:
                    self._emit("api:hit", {"provider": self._provider, "feature": feature})
                except Exception:
                    pass
            if self._on_request is not None:
                try:
                    self._on_request({"event": "api:request", "provider": self._provider, "feature": feature})
                except Exception:
                    pass


def build_session(
    provider: str,
    ctx: Any,
    *,
    feature_label: FeatureLabelFn | None = None,
    emit_hits: bool | None = None,
) -> HitSession:
    session = HitSession(provider, make_emitter(ctx), feature_label, emit_hits)
    callback = getattr(getattr(ctx, "interactive", None), "on_progress", None)
    if callable(callback):
        session._on_request = callback
    return session


def parse_rate_limit(h: Mapping[str, Any]) -> dict[str, int | None]:
    def _i(x: Any) -> int | None:
        try:
            return int(x)
        except Exception:
            return None

    return {
        "limit": _i(h.get("X-RateLimit-Limit") or h.get("RateLimit-Limit") or h.get("Ratelimit-Limit")),
        "remaining": _i(h.get("X-RateLimit-Remaining") or h.get("RateLimit-Remaining") or h.get("Ratelimit-Remaining")),
        "reset": _i(h.get("X-RateLimit-Reset") or h.get("RateLimit-Reset") or h.get("Ratelimit-Reset")),
    }


def safe_json(resp: requests.Response) -> Any:
    try:
        if not (resp.text or "").strip():
            return {}
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if "json" in ctype:
            return resp.json()
        return json.loads(resp.text)
    except Exception:
        return {}


def _sleep_cancellable(seconds: float) -> None:
    remaining = max(0.0, float(seconds or 0.0))
    while remaining > 0:
        raise_if_cancelled()
        step = min(CANCEL_SLEEP_SLICE_S, remaining)
        time.sleep(step)
        remaining -= step
    raise_if_cancelled()


_SINGLE_WRITE: ContextVar[bool] = ContextVar("crosswatch_single_write", default=False)


@contextmanager
def single_write(active: bool = True) -> Generator[None]:
    token = _SINGLE_WRITE.set(active)
    try:
        yield
    finally:
        _SINGLE_WRITE.reset(token)


def single_write_active() -> bool:
    return _SINGLE_WRITE.get()


def write_refused(status: int) -> bool:
    return 400 <= int(status or 0) < 500 and int(status) != 408


def request_with_retries(
    session: requests.Session,
    method: str,
    url: str,
    *,
    timeout: float = 10.0,
    max_retries: int = 3,
    retry_on: tuple[int, ...] = (429, 500, 502, 503, 504),
    backoff_base: float = 0.5,
    **kwargs: Any,
) -> requests.Response:
    api_feature: str | None = None
    try:
        label = getattr(session, "_label", None)
        if callable(label):
            api_feature = str(label(str(method).upper(), str(url), dict(kwargs)))
    except Exception:
        api_feature = None

    once = single_write_active() and str(method).upper() == "POST"
    last_resp: requests.Response | None = None
    last_exc: Exception | None = None
    for i in range(max(1, int(max_retries))):
        raise_if_cancelled()
        t0 = time.monotonic()
        try:
            resp = session.request(method, url, timeout=timeout, **kwargs)
            dur_ms = int((time.monotonic() - t0) * 1000)
            if resp.status_code in retry_on and i < max_retries - 1 and (not once or resp.status_code == 429):
                wait = backoff_base * (2**i)
                retry_after: float | None = None
                try:
                    if resp.status_code == 429:
                        ra = resp.headers.get("Retry-After")
                        if ra:
                            retry_after = min(float(ra), MAX_RETRY_AFTER_SLEEP_S)
                            wait = max(wait, retry_after)
                except Exception:
                    pass

                if resp.status_code == 429:
                    rl = parse_rate_limit(resp.headers)
                    _http_log(
                        session,
                        "warn",
                        "rate_limit_retry",
                        method=method,
                        url=url,
                        api_feature=api_feature,
                        status=resp.status_code,
                        attempt=i + 1,
                        max_retries=max_retries,
                        wait_s=wait,
                        dur_ms=dur_ms,
                        retry_after_s=retry_after,
                        rate_limit_limit=rl.get("limit"),
                        rate_limit_remaining=rl.get("remaining"),
                        rate_limit_reset=rl.get("reset"),
                    )
                else:
                    _http_log(
                        session,
                        "warn",
                        "http_retry",
                        method=method,
                        url=url,
                        api_feature=api_feature,
                        status=resp.status_code,
                        attempt=i + 1,
                        max_retries=max_retries,
                        wait_s=wait,
                        dur_ms=dur_ms,
                    )

                _sleep_cancellable(wait)
                last_resp = resp
                continue
            return resp
        except MemoryError:
            raise
        except Exception as e:
            if getattr(e, "cw_no_retry", False):
                raise
            dur_ms: int | None = None
            try:
                dur_ms = int((time.monotonic() - t0) * 1000)
            except Exception:
                dur_ms = None
            last_exc = e
            if i < max_retries - 1 and not once:
                wait = backoff_base * (2**i)
                _http_log(
                    session,
                    "warn",
                    "http_exception_retry",
                    method=method,
                    url=url,
                    api_feature=api_feature,
                    attempt=i + 1,
                    max_retries=max_retries,
                    wait_s=wait,
                    dur_ms=dur_ms,
                    error=f"{type(e).__name__}: {e}",
                )
                _sleep_cancellable(wait)
            else:
                _http_log(
                    session,
                    "error",
                    "http_exception_giveup",
                    method=method,
                    url=url,
                    api_feature=api_feature,
                    attempt=i + 1,
                    max_retries=max_retries,
                    dur_ms=dur_ms,
                    error=f"{type(e).__name__}: {e}",
                )
                break
    if last_resp is not None and last_exc is None:
        return last_resp
    msg = f"request failed after retries: {method} {url}"
    if last_exc is not None:
        msg = f"{msg} ({type(last_exc).__name__}: {last_exc})"
    msg = _redact_log_text(msg)
    _http_log(session, "error", "http_request_failed", method=method, url=url, api_feature=api_feature, max_retries=max_retries, error=msg)
    raise requests.RequestException(msg)


request_with_retry = request_with_retries
