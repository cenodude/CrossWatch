# /providers/sync/_mod_TRAKT.py
# CrossWatch TRAKT module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.trakt_http import pace_session
import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping

from .trakt._common import (
    build_headers,
    forget_activities_after_write,
    load_dropped_show_tokens as trakt_load_dropped_show_tokens,
    tag_dropped_shows as trakt_tag_dropped_shows,
    normalize as trakt_normalize,
    key_of as trakt_key_of,
)
from ._log import log as cw_log


_UNKNOWN_DATES = {
    "read": True, "write": True,
    "rewatches": {"read": True, "write": False},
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

try:
    from ..auth._auth_TRAKT import PROVIDER as AUTH_TRAKT  # token refresh hook
except Exception:
    from providers.auth._auth_TRAKT import PROVIDER as AUTH_TRAKT

from .trakt import _watchlist as feat_watchlist
try:
    from .trakt import _history as feat_history
except Exception:
    feat_history = None
try:
    from .trakt import _ratings as feat_ratings
except Exception:
    feat_ratings = None
try:
    from .trakt import _progress as feat_progress
except Exception:
    feat_progress = None
try:
    from .trakt import _collection as feat_collection
except Exception:
    feat_collection = None
try:
    from .trakt import _playlists as feat_playlists
except Exception:
    feat_playlists = None

from ._mod_common import (
    build_session,
    HitSession,
    request_with_retries,
    parse_rate_limit,
    label_trakt,
    SimpleRateLimiter,
    make_snapshot_progress,
)

try:  # type: ignore[name-defined]
    ctx  # type: ignore[misc]
except Exception:
    ctx = None  # type: ignore[assignment]

__VERSION__ = "2.6"
_MANUAL_RATING_SCALE = {"step": 1}
__all__ = ["get_manifest", "TRAKTModule", "OPS"]

os.environ.setdefault("CW_TRAKT_UA", http_user_agent("TRAKT", override_env="CW_TRAKT_UA"))


class TRAKTError(RuntimeError):
    pass


class TRAKTAuthError(TRAKTError):
    pass


_PROVIDER = "TRAKT"

_PLAYLIST_CAPABILITIES: dict[str, Any] = {
    "read": True,
    "create": True,
    "rename": True,
    "delete": True,
    "add": True,
    "remove": True,
    "reorder": True,
    "smart": False,
    "discovery": True,
    "resolve": True,
    "link_example": "https://trakt.tv/users/name/lists/list-name",
    "media_types": ["movies", "shows", "seasons", "episodes"],
    "create_privacy": {"values": ["private", "link", "friends", "public"], "default": "private", "editable": True},
}


def _dbg(feature: str, event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, str(feature or "module"), "debug", event, **fields)

def _info(feature: str, event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, str(feature or "module"), "info", event, **fields)

def _warn(feature: str, event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, str(feature or "module"), "warn", event, **fields)

def _error(feature: str, event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, str(feature or "module"), "error", event, **fields)



_FEATURES: dict[str, Any] = {}
if feat_watchlist:
    _FEATURES["watchlist"] = feat_watchlist
if feat_history:
    _FEATURES["history"] = feat_history
if feat_ratings:
    _FEATURES["ratings"] = feat_ratings
if feat_progress:
    _FEATURES["progress"] = feat_progress
if feat_collection:
    _FEATURES["collection"] = feat_collection


def _features_flags() -> dict[str, bool]:
    return {
        "watchlist": "watchlist" in _FEATURES,
        "ratings": "ratings" in _FEATURES,
        "history": "history" in _FEATURES,
        "progress": "progress" in _FEATURES,
        "collection": "collection" in _FEATURES,
        "playlists": feat_playlists is not None,
    }


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "TRAKT",
        "label": "Trakt",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": TRAKTModule.supported_features(),
        "requires": [],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": True,
            },
            "history": {
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                "upsert": True,
                "remove": True,
                "from_date": True,
                "event_history": True,
                "rewatches": {"read": True, "write": True, "account_gate": False},
                "unknown_dates": _UNKNOWN_DATES,
                "lagging_reads": True,
            },
            "watchlist": {"cleared_by": {"history": {"movies": True, "shows": True}}},
            "progress": {
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                "upsert": True,
                "remove": True,
                "completion_policy": {
                    "progress_write": {"mode": "none"},
                    "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "recommended_percent": 90},
                },
            },
            "collection": {
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "media_updates": True,
            },
            "playlists": _PLAYLIST_CAPABILITIES,
        },
    }


@dataclass
class TRAKTConfig:
    client_id: str
    access_token: str
    timeout: float = 15.0
    max_retries: int = 3
    rate_get_per_sec: float = 1.66
    rate_post_per_sec: float = 1.0
    watchlist_batch_size: int = 500
    ratings_per_page: int = 250
    ratings_chunk_size: int = 500
    history_per_page: int = 250
    progress_per_page: int = 250
    history_chunk_size: int = 500
    history_collection: bool = False
    history_collection_types: list[str] | None = None
    collection_batch_size: int = 500
    collection_use_etag: bool = True
    collection_shadow_ttl_hours: int = 168


class TRAKTClient:
    BASE = "https://api.trakt.tv"

    def __init__(self, cfg: TRAKTConfig, raw_cfg: Mapping[str, Any]):
        self.cfg = cfg
        self.raw_cfg = raw_cfg
        self.session: HitSession = build_session("TRAKT", ctx, feature_label=label_trakt)
        pace_session(self.session)
        self.session.hooks["response"].append(forget_activities_after_write)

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

        self._apply_headers(cfg.access_token)

    def _trakt_dict(self) -> dict[str, Any]:
        try:
            return dict(self.raw_cfg.get("trakt") or {})
        except Exception:
            return {}

    def _apply_headers(self, access_token: str | None) -> None:
        self.session.headers.update(
            build_headers(
                {
                    "trakt": {
                        "client_id": self.cfg.client_id,
                        "access_token": access_token or "",
                    }
                }
            )
        )

    def _reload_token_from_cfg(self) -> str:
        tok = str(self._trakt_dict().get("access_token") or "").strip()
        if tok and tok != (self.cfg.access_token or ""):
            self.cfg.access_token = tok
            self._apply_headers(tok)
            _info("auth", "token_refreshed")
        return tok

    def _about_to_expire(self, threshold: int = 120) -> bool:
        try:
            exp = int(self._trakt_dict().get("expires_at") or 0)
            now = int(__import__("time").time())
            return bool(exp and (exp - now) <= max(0, threshold))
        except Exception:
            return False

    def _try_refresh(self) -> bool:
        try:
            src_p = str(os.getenv("CW_PAIR_SRC") or "").upper().strip()
            dst_p = str(os.getenv("CW_PAIR_DST") or "").upper().strip()
            inst = "default"
            if "_cw_provider_instance" in self.raw_cfg:
                inst = str(self.raw_cfg["_cw_provider_instance"] or "default").strip() or "default"
            elif src_p == "TRAKT":
                inst = str(os.getenv("CW_PAIR_SRC_INSTANCE") or "default").strip() or "default"
            elif dst_p == "TRAKT":
                inst = str(os.getenv("CW_PAIR_DST_INSTANCE") or "default").strip() or "default"

            res = AUTH_TRAKT.refresh(None, instance_id=inst)
            ok = bool(isinstance(res, dict) and res.get("ok"))
            if ok:
                try:
                    from cw_platform.config_base import load_config
                    from cw_platform.provider_instances import get_provider_block, normalize_instance_id

                    cfg = load_config() or {}
                    blk = get_provider_block(cfg, "trakt", normalize_instance_id(inst))
                    tok = str((blk or {}).get("access_token") or "").strip()
                    if tok and tok != (self.cfg.access_token or ""):
                        self.cfg.access_token = tok
                        self._apply_headers(tok)
                        _info("auth", "token_refreshed")
                except Exception:
                    pass
            else:
                _warn("auth", "token_refresh_failed", result=repr(res))
            return ok
        except Exception as e:
            _warn("auth", "token_refresh_error", error=str(e))
            return False

    def _preflight(self) -> None:
        if self._about_to_expire():
            self._try_refresh()

    def _do(self, method: str, url: str, **kw: Any):
        max_retries = kw.pop("max_retries", self.cfg.max_retries)
        self._preflight()
        r = request_with_retries(
            self.session,
            method,
            url,
            timeout=self.cfg.timeout,
            max_retries=max_retries,
            **kw,
        )
        if r.status_code in (401, 403):
            if self._try_refresh():
                r = request_with_retries(
                    self.session,
                    method,
                    url,
                    timeout=self.cfg.timeout,
                    max_retries=max_retries,
                    **kw,
                )
        return r

    def connect(self) -> TRAKTClient:
        try:
            r = self._do("GET", f"{self.BASE}/sync/last_activities")
            if r.status_code in (401, 403):
                raise TRAKTAuthError("Trakt auth failed")
            
        except Exception as e:
            raise TRAKTError(f"Trakt connect failed: {e}") from e
        return self

    def get(self, url: str, **kw: Any):
        return self._do("GET", url, **kw)

    def post(self, url: str, json: Mapping[str, Any], **kw: Any):
        return self._do("POST", url, json=json, **kw)

    def delete(self, url: str, json: Mapping[str, Any] | None = None, **kw: Any):
        return self._do("DELETE", url, json=json, **kw)


class TRAKTModule:
    def __init__(self, cfg: Mapping[str, Any], *, connect: bool = True):
        t = dict(cfg.get("trakt") or {})
        raw_types = t.get("history_collection_types")
        allowed = {"movies", "shows"}
        types: list[str] = []
        if isinstance(raw_types, str):
            types = [x.strip().lower() for x in raw_types.split(",") if x and x.strip()]
        elif isinstance(raw_types, list):
            types = [str(x).strip().lower() for x in raw_types if str(x).strip()]
        types = [x for x in types if x in allowed]
        if bool(t.get("history_collection")) and not types:
            types = ["movies"]

        rl = t.get("rate_limit")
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

        rate_get = _rate("get_per_sec", 1.66)
        rate_post = _rate("post_per_sec", 1.0)

        self.cfg = TRAKTConfig(
            client_id=str(t.get("client_id") or "").strip(),
            access_token=str(t.get("access_token") or "").strip(),
            timeout=float(t.get("timeout", cfg.get("timeout", 15.0))),
            max_retries=int(t.get("max_retries", cfg.get("max_retries", 3))),
            rate_get_per_sec=rate_get,
            rate_post_per_sec=rate_post,
            watchlist_batch_size=int(t.get("watchlist_batch_size", 500) or 500),
            ratings_per_page=int(t.get("ratings_per_page", 250) or 250),
            ratings_chunk_size=int(t.get("ratings_chunk_size", 500) or 500),
            history_per_page=int(t.get("history_per_page", 250) or 250),
            progress_per_page=int(t.get("progress_per_page", 250) or 250),
            history_chunk_size=int(t.get("history_chunk_size", 500) or 500),
            history_collection=bool(t.get("history_collection")),
            history_collection_types=types or None,
            collection_batch_size=int(t.get("collection_batch_size", t.get("watchlist_batch_size", 500)) or 500),
            collection_use_etag=bool(t.get("collection_use_etag", True)),
            collection_shadow_ttl_hours=int(t.get("collection_shadow_ttl_hours", 168) or 168),
        )
        if not self.cfg.client_id or not self.cfg.access_token:
            raise TRAKTAuthError("Missing Trakt client_id/access_token")

        if t.get("debug") in (True, "1", 1):
            os.environ.setdefault("CW_TRAKT_DEBUG", "1")

        self.client = TRAKTClient(self.cfg, cfg)
        if connect:
            self.client = self.client.connect()
        self.raw_cfg = cfg
        self.config = cfg
        self.instance_id = "default"
        self.progress_factory = (
            lambda feature, total=None, throttle_ms=300: make_snapshot_progress(
                ctx,
                dst="TRAKT",
                feature=str(feature),
                total=total,
                throttle_ms=int(throttle_ms),
            )
        )

    @staticmethod
    def supported_features() -> dict[str, bool]:
        toggles = {
            "watchlist": True,
            "ratings": True,
            "history": True,
            "progress": True,
            "collection": True,
            "playlists": True,
        }
        present = _features_flags()
        return {k: bool(toggles.get(k, False) and present.get(k, False)) for k in toggles.keys()}

    def _is_enabled(self, feature: str) -> bool:
        return bool(self.supported_features().get(feature, False))

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    @staticmethod
    def normalize(obj: Any) -> dict[str, Any]:
        return trakt_normalize(obj)

    @staticmethod
    def key_of(obj: Any) -> str:
        return trakt_key_of(obj)

    def health(self) -> Mapping[str, Any]:
        enabled = self.supported_features()
        need_core = any(enabled.values())
        need_wl = bool(enabled.get("watchlist"))

        tmo = max(3.0, min(self.cfg.timeout, 15.0))
        base = self.client.BASE
        sess = self.client.session

        start = time.perf_counter()

        core_ok = False
        core_reason: str | None = None
        core_code: int | None = None
        retry_after: int | None = None
        rate: dict[str, int | None] = {"limit": None, "remaining": None, "reset": None}

        if need_core:
            try:
                r = request_with_retries(
                    sess,
                    "GET",
                    f"{base}/sync/last_activities",
                    timeout=tmo,
                    max_retries=self.cfg.max_retries,
                )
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
            except Exception as e:
                core_reason = f"exception:{e.__class__.__name__}"

        wl_ok = False
        wl_reason: str | None = None
        wl_code: int | None = None
        if need_wl and core_ok:
            try:
                r2 = request_with_retries(
                    sess,
                    "GET",
                    f"{base}/sync/watchlist",
                    params={"limit": 1, "page": 1},
                    timeout=tmo,
                    max_retries=self.cfg.max_retries,
                )
                wl_code = r2.status_code
                if 200 <= r2.status_code < 300:
                    wl_ok = True
                elif r2.status_code in (401, 403):
                    wl_reason = "unauthorized"
                elif r2.status_code == 429:
                    wl_reason = "rate_limited"
                    ra2 = r2.headers.get("Retry-After")
                    if ra2:
                        try:
                            retry_after = int(ra2)
                        except Exception:
                            pass
                else:
                    wl_reason = f"http:{r2.status_code}"
            except Exception as e:
                wl_reason = f"exception:{e.__class__.__name__}"

        latency_ms = int((time.perf_counter() - start) * 1000)

        features = {
            "watchlist": (core_ok and wl_ok) if (need_wl and "watchlist" in _FEATURES) else False,
            "ratings": (core_ok if (enabled.get("ratings") and "ratings" in _FEATURES) else False),
            "history": (core_ok if (enabled.get("history") and "history" in _FEATURES) else False),
            "progress": (core_ok if (enabled.get("progress") and "progress" in _FEATURES) else False),
            "collection": (core_ok if (enabled.get("collection") and "collection" in _FEATURES) else False),
            "playlists": (core_ok if enabled.get("playlists") else False),
        }

        checks: list[bool] = []
        if need_core:
            checks.append(core_ok)
        if need_wl:
            checks.append(wl_ok)

        core_auth_failed = need_core and (core_code in (401, 403) or core_reason == "unauthorized")
        wl_auth_failed = need_wl and (wl_code in (401, 403) or wl_reason == "unauthorized")

        if not checks:
            status = "ok"
        elif all(checks):
            status = "ok"
        elif any(checks):
            status = "degraded"
        else:
            status = "auth_failed" if (core_auth_failed or wl_auth_failed) else "down"

        ok = status in ("ok", "degraded")

        details: dict[str, Any] = {}
        disabled = [k for k, v in enabled.items() if not v]
        if disabled:
            details["disabled"] = disabled

        reasons: list[str] = []
        if need_core and not core_ok:
            reasons.append(f"core:{core_reason or 'down'}")
        if need_wl and not wl_ok:
            reasons.append(f"watchlist:{wl_reason or 'down'}")
        if reasons:
            details["reason"] = "; ".join(reasons)
        if retry_after is not None:
            details["retry_after_s"] = retry_after

        api = {
            "last_activities": {
                "status": core_code if need_core else None,
                "retry_after": retry_after if need_core else None,
                "rate": rate if need_core else {"limit": None, "remaining": None, "reset": None},
            },
            "watchlist": {
                "status": wl_code if need_wl else None,
                "retry_after": retry_after if need_wl else None,
            },
        }

        _info("health", "health", status=status, ok=ok, latency_ms=latency_ms)
        return {
            "ok": ok,
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details or None,
            "api": api,
        }

    def dropped_show_tokens(self) -> set[str]:
        try:
            return set(trakt_load_dropped_show_tokens(self) or set())
        except Exception as e:
            _warn("common", "dropped_load_failed", error=str(e))
            return set()

    def tag_dropped_shows(self, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        return trakt_tag_dropped_shows(self, items)

    def feature_names(self) -> tuple[str, ...]:
        return tuple(k for k, v in self.supported_features().items() if v and k in _FEATURES)

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _dbg(feature, "index_skipped", reason="disabled_or_missing")
            return {}
        mod = _FEATURES.get(feature)
        return mod.build_index(self, **kwargs) if mod else {}

    def prepare_source_snapshot(self, feature: str, items: Any) -> int:
        if str(feature or "").lower() != "history" or feature not in _FEATURES:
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
            _warn(feature, "prepare_source_snapshot_failed", error=str(e))
            return 0

    def add(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info(feature, "write_skipped", op="add", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _warn(feature, "write_skipped", op="add", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            skipped_keys: list[str] = []
            res = mod.add(self, lst)

            if isinstance(res, dict) and isinstance(res.get("confirmed_keys"), list):
                exact = [str(x) for x in (res.get("confirmed_keys") or []) if x]
                out: dict[str, Any] = dict(res)
                out["ok"] = bool(res.get("ok", True))
                out["count"] = len(exact)
                out["unresolved"] = res.get("unresolved") or []
                out["confirmed_keys"] = exact
                sk = out.get("skipped_keys")
                if isinstance(sk, list) and sk:
                    out["skipped"] = len(sk)
                return out

            if isinstance(res, tuple):
                if len(res) == 2:
                    cnt, unresolved = res
                elif len(res) == 3:
                    cnt, unresolved, skipped_keys = res
                else:
                    cnt, unresolved = 0, []
            elif isinstance(res, dict):
                cnt = int(res.get("count", 0) or 0)
                unresolved = res.get("unresolved") or []
                raw_sk = res.get("skipped_keys") or []
                if isinstance(raw_sk, list):
                    skipped_keys = [str(x) for x in raw_sk if x]
            else:
                cnt, unresolved = 0, []

            confirmed_keys: list[str] = []
            if int(cnt or 0) > 0 or skipped_keys:
                confirmed_keys = _confirmed_keys(self.key_of, lst, unresolved)
                if skipped_keys:
                    sk = set(skipped_keys)
                    confirmed_keys = [k for k in confirmed_keys if k not in sk]

            out = {"ok": True, "count": int(cnt), "unresolved": unresolved, "confirmed_keys": confirmed_keys}
            if skipped_keys:
                out["skipped_keys"] = skipped_keys
                out["skipped"] = len(skipped_keys)
            return out
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def remove(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info(feature, "write_skipped", op="remove", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _warn(feature, "write_skipped", op="remove", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            raw = mod.remove(self, lst)
            if isinstance(raw, Mapping):
                out = dict(raw)
                out.setdefault("ok", True)
                out.setdefault("confirmed_keys", [])
                return out
            cnt, unresolved = raw
            confirmed_keys = _confirmed_keys(self.key_of, lst, unresolved)
            return {"ok": True, "count": int(cnt), "unresolved": unresolved, "confirmed_keys": confirmed_keys}
        except Exception as e:
            return {"ok": False, "error": str(e)}


class _TraktOPS:
    def name(self) -> str:
        return "TRAKT"

    def label(self) -> str:
        return "Trakt"

    def features(self) -> Mapping[str, bool]:
        return TRAKTModule.supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": True,
            },
            "history": {
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                "upsert": True,
                "remove": True,
                "from_date": True,
                "event_history": True,
                "rewatches": {"read": True, "write": True, "account_gate": False},
                "unknown_dates": _UNKNOWN_DATES,
                "lagging_reads": True,
            },
            "watchlist": {"cleared_by": {"history": {"movies": True, "shows": True}}},
            "progress": {
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                "upsert": True,
                "remove": True,
                "completion_policy": {
                    "progress_write": {"mode": "none"},
                    "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "recommended_percent": 90},
                },
            },
            "collection": {
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "media_updates": True,
            },
            "playlists": _PLAYLIST_CAPABILITIES,
        }

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        c = cfg or {}
        tr = c.get("trakt") or {}
        au = (c.get("auth") or {}).get("trakt") or {}

        token = (
            tr.get("access_token")
            or tr.get("token")
            or (tr.get("oauth") or {}).get("access_token")
            or au.get("access_token")
            or au.get("token")
            or (au.get("oauth") or {}).get("access_token")
            or ""
        )
        return bool(str(token).strip())

    def _adapter(self, cfg: Mapping[str, Any]) -> TRAKTModule:
        return TRAKTModule(cfg)

    def build_index(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
    ) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

    def read_titles(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
    ) -> Mapping[str, dict[str, Any]] | None:
        return feat_history.read_titles(self._adapter(cfg), items) if feature == "history" and feat_history else None

    def same_watch_adds(self, cfg, items, *, feature):
        if feature != "history" or not feat_history:
            return list(items), []
        from providers.scrobble.routes import REWATCH_WINDOW_HOURS

        return feat_history.same_watch_adds(list(items), REWATCH_WINDOW_HOURS * 3600)

    def prepare_source_snapshot(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
        items: Any,
    ) -> int:
        return TRAKTModule(cfg, connect=False).prepare_source_snapshot(feature, items)

    def destination_comparison_view(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
        index: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        if str(feature or "").lower() != "history":
            return index
        mod = _FEATURES.get(feature)
        hook = getattr(mod, "destination_comparison_view", None)
        if not callable(hook):
            return index
        try:
            adapter = None
            try:
                adapter = self._adapter(cfg)
            except Exception as e:
                _warn(feature, "destination_comparison_adapter_failed", error=str(e))
            out = hook(index, adapter)
            return out if isinstance(out, Mapping) else index
        except Exception as e:
            _warn(feature, "destination_comparison_failed", error=str(e))
            return index

    def add(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).add(feature, items, dry_run=dry_run)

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

    def dropped_show_tokens(self, cfg: Mapping[str, Any]) -> set[str]:
        return self._adapter(cfg).dropped_show_tokens()

    def tag_dropped_shows(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        return self._adapter(cfg).tag_dropped_shows(items)

    def rewatch_resets(self, cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
        from .trakt._resets import load_rewatch_resets

        return load_rewatch_resets(self._adapter(cfg))

    def _pl(self) -> Any:
        if feat_playlists is None:
            raise TRAKTError("Trakt playlists feature is unavailable")
        return feat_playlists

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None):
        from cw_platform.provider_instances import normalize_instance_id

        ad = self._adapter(cfg)
        try:
            ad.instance_id = normalize_instance_id(instance)
        except Exception:
            ad.instance_id = "default"
        return ad

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None):
        if feat_playlists is None:
            return []
        return list(self._pl().list_resources(self._playlist_adapter(cfg, instance)))

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None):
        return self._pl().get_snapshot(self._playlist_adapter(cfg, instance), playlist_id)

    def resolve_playlist(self, cfg: Mapping[str, Any], ref: str, *, instance: str | None = None):
        return self._pl().resolve(self._playlist_adapter(cfg, instance), ref)

    def create_playlist(
        self,
        cfg: Mapping[str, Any],
        name: str,
        *,
        media_type: str | None = None,
        privacy: str | None = None,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        return self._pl().create(self._playlist_adapter(cfg, instance), name, media_type=media_type, privacy=privacy, dry_run=dry_run)

    def rename_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        name: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        return self._pl().rename(self._playlist_adapter(cfg, instance), playlist_id, name, dry_run=dry_run)

    def update_playlist_privacy(self, cfg: Mapping[str, Any], playlist_id: str, privacy: str, *, instance: str | None = None, dry_run: bool = False) -> Any:
        return self._pl().set_privacy(self._playlist_adapter(cfg, instance), playlist_id, privacy, dry_run=dry_run)

    def delete_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._pl().delete(self._playlist_adapter(cfg, instance), playlist_id, dry_run=dry_run)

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
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return self._pl().add(self._playlist_adapter(cfg, instance), playlist_id, lst)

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
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return self._pl().remove(self._playlist_adapter(cfg, instance), playlist_id, lst)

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
            return {"ok": True, "count": 0, "dry_run": True}
        return self._pl().reorder(self._playlist_adapter(cfg, instance), playlist_id, keys)

OPS = _TraktOPS()
