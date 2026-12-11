# /providers/sync/_mod_SIMKL.py
# CrossWatch - SIMKL module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations
from cw_platform.interactive_reads import retaining

import json
import os
import time
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

import requests
from cw_platform.simkl_http import pace_session
from cw_platform.connection_status import bust_status, record_response
from cw_platform.id_map import canonical_key, minimal as id_minimal

from ._log import log as cw_log
from ._mod_common import (
    build_session,
    HitSession,
    label_simkl,
    make_snapshot_progress,
    parse_rate_limit,
    SimpleRateLimiter,
    request_with_retries,
)
from .simkl._common import (
    _pair_scope as simkl_pair_scope,
    _is_capture_mode as simkl_capture_mode,
    build_headers,
    fetch_activities,
    fetch_user_settings,
    refresh_user_settings_from_activities,
    memoize_activities,
    normalize as simkl_normalize,
    key_of as simkl_key_of,
    simkl_api_params,
    state_file,
    QUOTA_LOW_WATERMARK,
    SIMKLQuotaError,
    block_quota,
    is_user_limit_response,
    quota_account_key,
    quota_blocked_until,
    quota_reset_label,
    record_quota,
)


_UNKNOWN_DATES = {
    "read": True, "write": True,
    "rewatches": {"read": False, "write": False},
    "multiple": {"read": False, "write": False},
}

def _confirmed_keys(key_of, items: Iterable[Mapping[str, Any]], unresolved: Any) -> list[str]:
    attempted: list[str] = []
    for it in items or []:
        try:
            k = str(it.get("_cw_event_key") or "").strip() if isinstance(it, Mapping) and it.get("_cw_rewatch_sync") is True else ""
            if not k:
                k = str(key_of(it) or "").strip()
        except Exception:
            k = ""
        if k:
            attempted.append(k)

    unresolved_keys: set[str] = set()
    if unresolved:
        for u in unresolved:
            obj: Any = u
            if isinstance(u, Mapping):
                if isinstance(u.get("key"), str) and u.get("key"):
                    unresolved_keys.add(str(u.get("key")))
                    continue
                if "item" in u:
                    obj = u.get("item")
            if isinstance(obj, str) and obj:
                unresolved_keys.add(obj)
                continue
            if isinstance(obj, Mapping):
                try:
                    k = str(obj.get("_cw_event_key") or "").strip() if obj.get("_cw_rewatch_sync") is True else ""
                    if not k:
                        k = str(key_of(obj) or "").strip()
                except Exception:
                    k = ""
                if k:
                    unresolved_keys.add(k)

    out: list[str] = []
    seen: set[str] = set()
    for k in attempted:
        if k in unresolved_keys or k in seen:
            continue
        out.append(k)
        seen.add(k)
    return out

__VERSION__ = "2.4"
_MANUAL_RATING_SCALE = {"step": 1}
__all__ = ["get_manifest", "SIMKLModule", "OPS"]


def _health(status: str, ok: bool, latency_ms: int) -> None:
    cw_log("SIMKL", "health", "info", "health", latency_ms=latency_ms, ok=ok, status=status)


def _log(msg: str, *, level: str = "debug", feature: str = "module", **fields: Any) -> None:
    cw_log("SIMKL", feature, level, msg, **fields)

if "ctx" not in globals():
    class _NullCtx:
        def emit(self, *args: Any, **kwargs: Any) -> None:
            pass

    ctx = _NullCtx()  # type: ignore[assignment]

try:
    from .simkl import _watchlist as feat_watchlist
except Exception as e:
    feat_watchlist = None
    _log("feature_import_failed", level="warn", import_feature="watchlist", error=str(e))

try:
    from .simkl import _history as feat_history
except Exception as e:
    feat_history = None
    _log("feature_import_failed", level="warn", import_feature="history", error=str(e))

try:
    from .simkl import _ratings as feat_ratings
except Exception as e:
    feat_ratings = None
    _log("feature_import_failed", level="warn", import_feature="ratings", error=str(e))

try:
    from .simkl import _progress as feat_progress
except Exception as e:
    feat_progress = None
    _log("feature_import_failed", level="warn", import_feature="progress", error=str(e))

try:
    from .simkl import _playlists as feat_playlists
except Exception as e:
    feat_playlists = None
    _log("feature_import_failed", level="warn", import_feature="playlists", error=str(e))


def _env_rate(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name) or default)
    except Exception:
        return default
    return value if value > 0 else default


# SIMKL flags any client sending 3 or more requests inside one second, so keep
# a full run well under that even when a config asks for more.
MAX_GET_PER_SEC = _env_rate("CW_SIMKL_MAX_GET_PER_SEC", 2.0)
MAX_POST_PER_SEC = _env_rate("CW_SIMKL_MAX_POST_PER_SEC", 1.0)


class SIMKLError(RuntimeError):
    pass


class SIMKLAuthError(SIMKLError):
    pass


def _fresh_access_token(simkl_cfg: Mapping[str, Any]) -> str:
    current = str(simkl_cfg.get("access_token") or "").strip()
    try:
        from providers.auth._auth_SIMKL import fresh_access_token
    except Exception:
        return current
    try:
        return fresh_access_token(simkl_cfg) or current
    except Exception as e:
        _log("token_refresh_failed", level="warn", error=type(e).__name__)
        return current


def _recover_access_token(simkl_cfg: Mapping[str, Any], current: str) -> str:
    try:
        from providers.auth._auth_SIMKL import recover_access_token
    except Exception:
        return ""
    try:
        return recover_access_token(simkl_cfg, current)
    except Exception as e:
        _log("token_recover_failed", level="warn", error=type(e).__name__)
        return ""


def _json_load(path: str) -> dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f) or {}
    except Exception:
        return {}


def _json_save(path: str, data: Mapping[str, Any]) -> None:
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass


def _show_identity_tokens(item: Mapping[str, Any]) -> set[str]:
    out: set[str] = set()
    try:
        ck = canonical_key(item)
        if ck:
            out.add(str(ck))
    except Exception:
        pass
    ids = item.get("ids") or {}
    if isinstance(ids, Mapping):
        for k, v in ids.items():
            if v is None:
                continue
            sv = str(v).strip()
            if not sv:
                continue
            out.add(f"{str(k).lower()}:{sv.lower()}")
    return out


_FEATURES: dict[str, Any] = {}
if feat_watchlist:
    _FEATURES["watchlist"] = feat_watchlist
if feat_history:
    _FEATURES["history"] = feat_history
if feat_ratings:
    _FEATURES["ratings"] = feat_ratings
if feat_progress:
    _FEATURES["progress"] = feat_progress

_PLAYLIST_CAPABILITIES = {
    "read": True,
    "create": True,
    "rename": True,
    "delete": True,
    "add": True,
    "remove": True,
    "reorder": True,
    "smart": False,
    "fixed_endpoints": True,
    "endpoint_types": ["status_bucket", "custom_list"],
    "create_endpoint_types": ["movie", "show", "anime"],
    "create_privacy": {"values": ["public", "unlisted", "private"], "default": "public", "editable": True},
    "media_types": ["movie", "show", "anime"],
    "bidirectional": True,
    "unordered": True,
    "destructive_remove": True,
    "remove_warning": "Removing from a SIMKL status bucket removes the item from the full SIMKL library and clears its SIMKL rating.",
    "resolve": True,
    "link_example": "https://simkl.com/5/list/2733/star-wars-franchise-tv-shows",
}


def _features_flags() -> dict[str, bool]:
    return {
        "watchlist": "watchlist" in _FEATURES,
        "ratings": "ratings" in _FEATURES,
        "history": "history" in _FEATURES,
        "progress": "progress" in _FEATURES,
        "playlists": feat_playlists is not None,
    }


def supported_features() -> dict[str, bool]:
    toggles = {
        "watchlist": True,
        "ratings": True,
        "history": True,
        "progress": True,
        "playlists": True,
    }
    present = _features_flags()
    return {k: bool(toggles.get(k, False) and present.get(k, False)) for k in toggles.keys()}


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "SIMKL",
        "label": "SIMKL",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": supported_features(),
        "requires": [],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "delta",
            "observed_deletes": False,
            "watchlist": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "anime": True, "seasons": False, "episodes": False},
                "excludes_watched": True,
                "cleared_by": {"history": {"movies": True, "shows": True}},
                "upsert": True,
                "remove": True,
            },
            "history": {
                "index_semantics": "present",
                "observed_deletes": True,
                "event_history": True,
                "edit_dates": True,
                "rewatches": {"read": True, "write": True, "account_gate": "pro_vip"},
                "first_watch_wipes_movie": True,
                "episode_list": True,
                "unknown_dates": _UNKNOWN_DATES,
            },
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "marks_watched_movie": True,
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "upsert": True,
                "unrate": True,
                "from_date": True,
            },
            "progress": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True, "anime": True},
                "upsert": True,
                "remove": True,
                "completion_policy": {
                    "progress_write": {"mode": "none"},
                    "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "follows_threshold_from": 50, "recommended_percent": 90},
                },
            },
            "playlists": dict(_PLAYLIST_CAPABILITIES),
        },
    }


@dataclass
class SIMKLConfig:
    api_key: str
    access_token: str
    date_from: str = ""
    timeout: float = 15.0
    max_retries: int = 3
    rate_get_per_sec: float = 2.0
    rate_post_per_sec: float = 1.0
    watchlist_batch_size: int = 100
    ratings_chunk_size: int = 100
    history_chunk_size: int = 100


class SIMKLClient:
    BASE = "https://api.simkl.com"

    def __init__(self, cfg: SIMKLConfig, raw_cfg: Mapping[str, Any]):
        self.cfg = cfg
        self.raw_cfg = raw_cfg
        # build_session returns a HitSession
        self.session: HitSession = build_session("SIMKL", ctx, feature_label=label_simkl)
        pace_session(self.session)

        try:
            self.session._rate_limiter = SimpleRateLimiter(
                rates_per_sec={
                    "GET": float(cfg.rate_get_per_sec or 0.0),
                    "POST": float(cfg.rate_post_per_sec or 0.0),
                }
            )
            self.session._rate_limiter_meta = {
                "get_per_sec": float(cfg.rate_get_per_sec or 0.0),
                "post_per_sec": float(cfg.rate_post_per_sec or 0.0),
            }
        except Exception:
            pass

        self.session.headers.update(
            build_headers({"simkl": {"api_key": cfg.api_key, "access_token": cfg.access_token}})
        )
        self.quota_key = quota_account_key(raw_cfg)
        self.rate_limit: int | None = None
        self.rate_remaining: int | None = None
        self._low_quota_warned = False
        self._auth_refreshed = False
        self._send = self.session.request
        setattr(self.session, "request", self._guarded_request)
        self.session.hooks.setdefault("response", []).append(self._on_response)

    def _guarded_request(self, method: str, url: str, **kw: Any) -> requests.Response:
        until = quota_blocked_until(self.quota_key)
        if until:
            raise SIMKLQuotaError(until)
        return self._send(method, url, **kw)

    def _on_response(self, resp: requests.Response, *args: Any, **kwargs: Any) -> requests.Response:
        record_quota(self.quota_key, resp.headers)
        rate = parse_rate_limit(resp.headers)
        if rate.get("remaining") is not None:
            self.rate_limit = rate.get("limit")
            self.rate_remaining = rate.get("remaining")
            if not self._low_quota_warned and int(self.rate_remaining or 0) <= QUOTA_LOW_WATERMARK:
                self._low_quota_warned = True
                _log("daily_quota_low", level="warn", remaining=self.rate_remaining, limit=self.rate_limit)
        if is_user_limit_response(resp):
            until = block_quota(self.quota_key, resp.headers.get("Retry-After"))
            _log("daily_quota_exhausted", level="error", limit=self.rate_limit, resets_at=quota_reset_label(until))
            raise SIMKLQuotaError(until)
        if resp.status_code == 401:
            return self._retry_unauthorized(resp, kwargs)
        return resp

    def _retry_unauthorized(self, resp: requests.Response, send_kw: Mapping[str, Any]) -> requests.Response:
        req = resp.request
        if req is None or getattr(req, "_cw_auth_retry", False):
            return resp
        sent = str(req.headers.get("Authorization") or "")
        current = f"Bearer {self.cfg.access_token}"
        if sent == current:
            if self._auth_refreshed:
                return resp
            self._auth_refreshed = True
            token = _recover_access_token(self.raw_cfg, self.cfg.access_token)
            if not token or token == self.cfg.access_token:
                return resp
            self.cfg.access_token = token
            current = f"Bearer {token}"
            self.session.headers["Authorization"] = current
            _log("token_recovered", level="info")
        retry = req.copy()
        retry.headers["Authorization"] = current
        setattr(retry, "_cw_auth_retry", True)
        opts = {k: send_kw[k] for k in ("timeout", "verify", "proxies", "stream", "cert") if k in send_kw}
        return self.session.send(retry, **opts)

    def _request(self, method: str, url: str, **kw: Any) -> requests.Response:
        params = dict(kw.pop("params", {}) or {})
        merged_params = simkl_api_params(self.cfg.api_key)
        merged_params.update(params)
        kw["params"] = merged_params
        timeout = kw.pop("timeout", self.cfg.timeout)
        max_retries = kw.pop("max_retries", self.cfg.max_retries)
        return request_with_retries(
            self.session,
            method,
            url,
            timeout=timeout,
            max_retries=max_retries,
            **kw,
        )

    def connect(self) -> SIMKLClient:
        return self

    def activities(self) -> dict[str, Any]:
        data, _ = fetch_activities(self.session, self.session.headers, timeout=self.cfg.timeout)
        return data or {}

    @staticmethod
    def normalize(obj: Any) -> dict[str, Any]:
        return simkl_normalize(obj)

    @staticmethod
    def key_of(obj: Any) -> str:
        return simkl_key_of(obj)


class SIMKLModule:
    def __init__(self, cfg: Mapping[str, Any]):
        simkl_cfg = dict(cfg.get("simkl") or {})
        api_key = str(simkl_cfg.get("api_key") or simkl_cfg.get("client_id") or "").strip()
        access_token = _fresh_access_token(simkl_cfg)
        date_from = str(simkl_cfg.get("date_from") or "").strip()
        rl = simkl_cfg.get("rate_limit")
        rl_map = dict(rl) if isinstance(rl, dict) else {}

        def _rate(key: str, default: float) -> float:
            v = rl_map.get(key, default)
            try:
                f = float(v)
            except Exception:
                f = default
            if f < 0:
                f = 0.0
            return f

        rate_get = min(_rate("get_per_sec", MAX_GET_PER_SEC), MAX_GET_PER_SEC)
        rate_post = min(_rate("post_per_sec", MAX_POST_PER_SEC), MAX_POST_PER_SEC)

        self.cfg = SIMKLConfig(
            api_key=api_key,
            access_token=access_token,
            date_from=date_from,
            timeout=float(simkl_cfg.get("timeout", cfg.get("timeout", 15.0))),
            max_retries=int(simkl_cfg.get("max_retries", cfg.get("max_retries", 3))),
            rate_get_per_sec=rate_get,
            rate_post_per_sec=rate_post,
            watchlist_batch_size=int(simkl_cfg.get("watchlist_batch_size", 100) or 100),
            ratings_chunk_size=int(simkl_cfg.get("ratings_chunk_size", 100) or 100),
            history_chunk_size=int(simkl_cfg.get("history_chunk_size", 100) or 100),
        )
        if not self.cfg.api_key or not self.cfg.access_token:
            raise SIMKLError("SIMKL requires both api_key (or client_id) and access_token")

        if simkl_cfg.get("debug") in (True, "1", 1):
            os.environ.setdefault("CW_SIMKL_DEBUG", "1")

        self.client = SIMKLClient(self.cfg, simkl_cfg).connect()
        self.instance_id = "default"
        self.raw_cfg = cfg
        self.config = cfg
        self.progress_factory = (
            lambda feature, total=None, throttle_ms=300: make_snapshot_progress(
                ctx,
                dst="SIMKL",
                feature=str(feature),
                total=total,
                throttle_ms=int(throttle_ms),
            )
        )

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def health(self) -> Mapping[str, Any]:
        enabled = supported_features()
        need_core = any(enabled.values())

        base = self.client.BASE
        sess = self.client.session
        tmo = max(3.0, min(self.cfg.timeout, 15.0))
        start = time.perf_counter()

        core_ok = False
        core_reason: str | None = None
        core_code: int | None = None
        retry_after: int | None = None
        rate: dict[str, int | None] = {"limit": None, "remaining": None, "reset": None}

        if need_core:
            try:
                r = self.client._request("GET", f"{base}/sync/activities", timeout=tmo)
                core_code = r.status_code
                if r.status_code in (401, 403):
                    core_reason = "unauthorized"
                elif 200 <= r.status_code < 300:
                    core_ok = True
                else:
                    core_reason = f"http:{r.status_code}"
                ra = r.headers.get("Retry-After")
                if ra:
                    try:
                        retry_after = int(ra)
                    except Exception:
                        pass
                rate = parse_rate_limit(r.headers)
                if core_ok:
                    try:
                        data = r.json() if (r.text or "").strip() else {}
                    except Exception:
                        data = None
                    memoize_activities(data, rate, token=self.cfg.access_token)
                    refresh_user_settings_from_activities(sess, sess.headers, data, timeout=tmo)
            except SIMKLQuotaError as e:
                core_reason = "daily_limit"
                retry_after = max(0, int(e.until - time.time()))
            except Exception as e:
                core_reason = f"exception:{e.__class__.__name__}"

        latency_ms = int((time.perf_counter() - start) * 1000)

        features = {
            "watchlist": bool(enabled.get("watchlist") and "watchlist" in _FEATURES and core_ok),
            "ratings": bool(enabled.get("ratings") and "ratings" in _FEATURES and core_ok),
            "history": bool(enabled.get("history") and "history" in _FEATURES and core_ok),
            "progress": bool(enabled.get("progress") and "progress" in _FEATURES and core_ok),
            "playlists": bool(enabled.get("playlists") and feat_playlists and core_ok),
        }

        if not need_core:
            status = "ok"
        elif core_ok:
            status = "ok"
        else:
            status = (
                "auth_failed"
                if (core_code in (401, 403) or core_reason == "unauthorized")
                else "down"
            )

        ok = status in ("ok", "degraded")

        details: dict[str, Any] = {}
        if need_core and not core_ok:
            details["reason"] = f"core:{core_reason or 'down'}"
        if retry_after is not None:
            details["retry_after_s"] = retry_after
        if core_reason == "daily_limit":
            details["message"] = f"SIMKL daily request limit reached, resets at {quota_reset_label(time.time() + (retry_after or 0))}"
        if self.client.rate_remaining is not None:
            details["daily_remaining"] = self.client.rate_remaining
            details["daily_limit"] = self.client.rate_limit

        api = {
            "activities": {
                "status": core_code if need_core else None,
                "retry_after": retry_after if need_core else None,
                "rate": rate if need_core else {"limit": None, "remaining": None, "reset": None},
            },
        }

        if simkl_pair_scope() and not simkl_capture_mode():
            try:
                _json_save(
                    str(state_file("simkl.activities.shadow.json")),
                    {"ts": int(time.time()), "data": {"status": core_code}},
                )
            except Exception:
                pass

        _health(status, ok, latency_ms)
        return {
            "ok": ok,
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details or None,
            "api": api,
        }

    def get_date_from(self) -> str:
        return self.cfg.date_from

    @staticmethod
    def normalize(obj: Any) -> dict[str, Any]:
        return simkl_normalize(obj)

    @staticmethod
    def key_of(obj: Any) -> str:
        return simkl_key_of(obj)

    def feature_names(self) -> tuple[str, ...]:
        feats = supported_features()
        return tuple(k for k, v in feats.items() if v and k in _FEATURES)

    def dropped_show_tokens(self) -> set[str]:
        cache_path = str(state_file("simkl_dropped.index.json"))
        remote_ts = ""
        try:
            acts = self.client.activities() or {}
            shows_raw = acts.get("shows") if isinstance(acts, Mapping) else None
            shows_blk = shows_raw if isinstance(shows_raw, Mapping) else {}
            remote_ts = str(shows_blk.get("dropped") or acts.get("all") or "").strip()
        except Exception:
            remote_ts = ""

        cached = _json_load(cache_path)
        raw_cached_tokens = cached.get("tokens") if isinstance(cached, Mapping) else None
        cached_tokens = raw_cached_tokens if isinstance(raw_cached_tokens, list) else []
        cache_version = int(cached.get("version") or 0) if isinstance(cached, Mapping) else 0
        if cache_version >= 1 and remote_ts and str(cached.get("updated_at") or "").strip() == remote_ts:
            return {str(x) for x in cached_tokens if str(x).strip()}
        if cache_version >= 1 and not remote_ts and cached_tokens:
            return {str(x) for x in cached_tokens if str(x).strip()}

        tokens: set[str] = set()
        try:
            r = self.client._request(
                "GET",
                f"{self.client.BASE}/sync/all-items/shows/dropped",
                params={"client_id": self.cfg.api_key},
            )
            if 200 <= r.status_code < 300:
                data = r.json() if (r.text or "").strip() else {}
                raw_rows = data.get("shows") if isinstance(data, Mapping) else None
                rows = raw_rows if isinstance(raw_rows, list) else []
                for row in rows:
                    if not isinstance(row, Mapping):
                        continue
                    show = row.get("show") if isinstance(row.get("show"), Mapping) else row
                    if not isinstance(show, Mapping):
                        continue
                    ids = {k: str(v) for k, v in dict(show.get("ids") or {}).items() if v is not None and str(v).strip()}
                    if not ids:
                        continue
                    item = id_minimal(
                        {
                            "type": "show",
                            "title": show.get("title"),
                            "year": show.get("year"),
                            "ids": ids,
                        }
                    )
                    tokens.update(_show_identity_tokens(item))
        except Exception:
            pass

        _json_save(
            cache_path,
            {
                "version": 1,
                "updated_at": remote_ts,
                "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "tokens": sorted(tokens),
            },
        )
        return tokens

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        feats = supported_features()
        if not feats.get(feature) or feature not in _FEATURES:
            _log("index_skipped", feature=feature, reason="disabled_or_missing")
            return {}
        mod = _FEATURES.get(feature)
        return mod.build_index(self, **kwargs) if mod else {}

    def prepare_source_snapshot(self, feature: str, items: Any) -> int:
        feats = supported_features()
        if not feats.get(feature) or feature not in _FEATURES:
            return 0
        mod = _FEATURES.get(feature)
        hook = getattr(mod, "prepare_source_snapshot", None)
        if not callable(hook):
            return 0
        seq = list(items.values()) if isinstance(items, Mapping) else list(items or [])
        if not seq:
            return 0
        try:
            produced = hook(seq)
            return produced if isinstance(produced, int) else 0
        except Exception as e:
            _log("prepare_source_snapshot_failed", feature=feature, error=str(e))
            return 0

    def add(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        feats = supported_features()
        if not feats.get(feature) or feature not in _FEATURES:
            _log("write_skipped", feature=feature, level="info", op="add", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        lst = list(items or [])
        if not lst:
            return {"ok": True, "count": 0}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _log("write_skipped", feature=feature, level="info", op="add", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        raw = mod.add(self, lst)
        if isinstance(raw, Mapping):
            out = dict(raw)
            out.setdefault("ok", True)
            out.setdefault("unresolved", [])
            out.setdefault("confirmed_keys", [])
            if isinstance(out.get("confirmed_keys"), list):
                out["count"] = len([x for x in out.get("confirmed_keys") or [] if x])
            else:
                out.setdefault("count", int(out.get("count", 0) or 0))
            return out
        count, unresolved = raw
        exact_confirmed = getattr(self, "_simkl_history_add_confirmed_keys", None) if feature == "history" else None
        exact_skipped = getattr(self, "_simkl_history_add_skipped_keys", None) if feature == "history" else None
        confirmed_keys = [str(k) for k in exact_confirmed if k] if isinstance(exact_confirmed, list) else _confirmed_keys(self.key_of, lst, unresolved)
        out = {"ok": True, "count": int(count), "unresolved": unresolved, "confirmed_keys": confirmed_keys}
        if isinstance(exact_skipped, list):
            out["skipped_keys"] = [str(k) for k in exact_skipped if k]
        if feature == "history":
            verification = getattr(self, "_simkl_history_add_verification", None)
            if verification:
                out["_simkl_history_verification"] = verification
        return out
    def remove(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        feats = supported_features()
        if not feats.get(feature) or feature not in _FEATURES:
            _log("write_skipped", feature=feature, level="info", op="remove", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        lst = list(items or [])
        if not lst:
            return {"ok": True, "count": 0}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _log("write_skipped", feature=feature, level="info", op="remove", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if feature == "history":
            setattr(self, "_simkl_history_remove_confirmed_keys", [])
            setattr(self, "_simkl_history_remove_skipped_keys", [])
        raw = mod.remove(self, lst)
        if isinstance(raw, Mapping):
            out = dict(raw)
            out.setdefault("ok", True)
            out.setdefault("unresolved", [])
            out.setdefault("confirmed_keys", [])
            if isinstance(out.get("confirmed_keys"), list):
                out["count"] = len([x for x in out.get("confirmed_keys") or [] if x])
            else:
                out.setdefault("count", int(out.get("count", 0) or 0))
            return out
        count, unresolved = raw
        exact_confirmed = getattr(self, "_simkl_history_remove_confirmed_keys", None) if feature == "history" else None
        exact_skipped = getattr(self, "_simkl_history_remove_skipped_keys", None) if feature == "history" else None
        if isinstance(exact_confirmed, list):
            confirmed_keys = [str(k) for k in exact_confirmed if k]
            count = len(confirmed_keys)
        else:
            confirmed_keys = _confirmed_keys(self.key_of, lst, unresolved)
        accounted = set(confirmed_keys)
        for u in (unresolved or []):
            obj: Any = u
            if isinstance(u, Mapping):
                if isinstance(u.get("key"), str) and u.get("key"):
                    accounted.add(str(u.get("key")))
                    continue
                if "item" in u:
                    obj = u.get("item")
            if isinstance(obj, str) and obj:
                accounted.add(obj)
                continue
            if isinstance(obj, Mapping):
                try:
                    k = str(self.key_of(obj) or "").strip()
                except Exception:
                    k = ""
                if k:
                    accounted.add(k)
        unaccounted = 0
        for it in lst:
            try:
                k = str(self.key_of(it) or "").strip()
            except Exception:
                k = ""
            if k and k not in accounted:
                unaccounted += 1
        if unaccounted:
            _log("write_incomplete", feature=feature, level="warn", op="remove",
                 attempted=len(lst), confirmed=len(confirmed_keys), unaccounted=unaccounted)
        out = {"ok": not unaccounted, "count": int(count), "unresolved": unresolved, "confirmed_keys": confirmed_keys}
        if isinstance(exact_skipped, list):
            out["skipped_keys"] = [str(k) for k in exact_skipped if k]
        return out
class _SIMKLOPS:
    def name(self) -> str:
        return "SIMKL"

    def label(self) -> str:
        return "SIMKL"

    def features(self) -> Mapping[str, bool]:
        return supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "delta",
            "observed_deletes": False,
            "watchlist": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "anime": True, "seasons": False, "episodes": False},
                "excludes_watched": True,
                "cleared_by": {"history": {"movies": True, "shows": True}},
                "upsert": True,
                "remove": True,
            },
            "history": {
                "index_semantics": "present",
                "observed_deletes": True,
                "event_history": True,
                "edit_dates": True,
                "rewatches": {"read": True, "write": True, "account_gate": "pro_vip"},
                "first_watch_wipes_movie": True,
                "episode_list": True,
                "unknown_dates": _UNKNOWN_DATES,
            },
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "marks_watched_movie": True,
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
            },
            "progress": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True, "anime": True},
                "upsert": True,
                "remove": True,
                "completion_policy": {
                    "progress_write": {"mode": "none"},
                    "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "follows_threshold_from": 50, "recommended_percent": 90},
                },
            },
            "playlists": dict(_PLAYLIST_CAPABILITIES),
        }

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        c = cfg or {}
        sm = c.get("simkl") or {}
        au = (c.get("auth") or {}).get("simkl") or {}

        token = (
            sm.get("access_token")
            or sm.get("token")
            or (sm.get("oauth") or {}).get("access_token")
            or au.get("access_token")
            or au.get("token")
            or (au.get("oauth") or {}).get("access_token")
            or ""
        )
        api_key = (
            sm.get("api_key")
            or sm.get("client_id")
            or (au.get("api_key") if isinstance(au, dict) else None)
            or (au.get("client_id") if isinstance(au, dict) else None)
            or ""
        )
        return bool(str(token).strip() and str(api_key).strip())

    def _adapter(self, cfg: Mapping[str, Any]) -> SIMKLModule:
        return SIMKLModule(cfg)

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None = None) -> SIMKLModule:
        adapter = self._adapter(cfg)
        adapter.instance_id = str(instance or "default").strip() or "default"
        return adapter

    def build_index(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
    ) -> Mapping[str, dict[str, Any]]:
        adapter = self._adapter(cfg)
        items = adapter.build_index(feature)
        if feature == "history" and retaining() and feat_history is not None:
            return feat_history.capture_index(adapter, items)
        return items

    def prepare_source_snapshot(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
        items: Any,
    ) -> int:
        return self._adapter(cfg).prepare_source_snapshot(feature, items)

    def replay_index(self, cfg: Mapping[str, Any], *, feature: str, items: Mapping[str, Any]) -> Mapping[str, Any]:
        if feature == "history" and feat_history is not None:
            return feat_history.replay_index(self._adapter(cfg), items)
        return items

    def add(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).add(feature, items, dry_run=dry_run)

    def finalize_add(self, cfg: Mapping[str, Any], results: list[dict[str, Any]], *, feature: str) -> None:
        if feature == "history" and feat_history is not None and any(result.get("_simkl_history_verification") for result in results):
            feat_history.finalize_add(self._adapter(cfg), results)

    def remove(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).remove(feature, items, dry_run=dry_run)

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._adapter(cfg).health()

    def refresh_account(self, cfg: Mapping[str, Any]) -> bool:
        if not self.is_configured(cfg) or quota_blocked_until(quota_account_key(cfg.get("simkl") or {})):
            return False
        adapter = self._adapter(cfg)
        with adapter.client.session as session:
            settings = fetch_user_settings(
                session, session.headers, timeout=max(3.0, min(adapter.cfg.timeout, 15.0)), force_refresh=True,
            )
        if settings is not None:
            record_response("simkl", cfg, 200)
        bust_status()
        return settings is not None

    def dropped_show_tokens(self, cfg: Mapping[str, Any]) -> set[str]:
        return self._adapter(cfg).dropped_show_tokens()

    def tag_dropped_shows(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        if feat_history is None:
            return {"attempted": 0, "confirmed": 0, "errors": 0}
        return feat_history.tag_dropped_shows(self._adapter(cfg), items)

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None):
        if feat_playlists is None:
            return []
        return feat_playlists.list_resources(self._playlist_adapter(cfg, instance))

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None):
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.get_snapshot(self._playlist_adapter(cfg, instance), playlist_id)

    def resolve_playlist(self, cfg: Mapping[str, Any], ref: str, *, instance: str | None = None):
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.resolve(self._playlist_adapter(cfg, instance), ref)

    def create_playlist(
        self,
        cfg: Mapping[str, Any],
        name: str,
        *,
        media_type: str | None = None,
        items: Iterable[Mapping[str, Any]] | None = None,
        privacy: str | None = None,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.create(
            self._playlist_adapter(cfg, instance),
            name,
            media_type=media_type,
            items=list(items or []),
            privacy=privacy,
            dry_run=dry_run,
        )

    def rename_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        name: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.rename(self._playlist_adapter(cfg, instance), playlist_id, name, dry_run=dry_run)

    def update_playlist_privacy(self, cfg: Mapping[str, Any], playlist_id: str, privacy: str, *, instance: str | None = None, dry_run: bool = False) -> Any:
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.set_privacy(self._playlist_adapter(cfg, instance), playlist_id, privacy, dry_run=dry_run)

    def delete_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.delete(self._playlist_adapter(cfg, instance), playlist_id, dry_run=dry_run)

    def add_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.add(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def remove_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        warnings = [] if str(playlist_id or "").strip().lower().startswith("list:") else [_PLAYLIST_CAPABILITIES["remove_warning"]]
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "warnings": warnings}
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.remove(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def reorder_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        ordered_keys: Iterable[str],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        keys = list(ordered_keys or [])
        if dry_run:
            return {"ok": True, "count": len(keys), "reordered": 0, "dry_run": True}
        if feat_playlists is None:
            raise SIMKLError("SIMKL playlist support is unavailable")
        return feat_playlists.reorder(self._playlist_adapter(cfg, instance), playlist_id, keys)

OPS = _SIMKLOPS()
