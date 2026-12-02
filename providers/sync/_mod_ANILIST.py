# /providers/sync/_mod_ANILIST.py
# CrossWatch AniList module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from ._mod_common import SimpleRateLimiter, build_session, make_snapshot_progress, request_with_retries
from ._log import log as cw_log
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.id_map import canonical_key, minimal as id_minimal


def _confirmed_keys(key_of, items: Iterable[Mapping[str, Any]], unresolved: Any) -> list[str]:
    attempted: list[str] = []
    for it in items or []:
        try:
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

_UNKNOWN_DATES = {
    "read": True, "write": True,
    "rewatches": {"read": False, "write": False},
    "multiple": {"read": False, "write": False},
}

__VERSION__ = "1.2"
_MANUAL_RATING_SCALE = {"step": 1}
os.environ.setdefault("CW_ANILIST_UA", http_user_agent("AniList", override_env="CW_ANILIST_UA"))
__all__ = ["get_manifest", "ANILISTModule", "OPS"]

def _health(status: str, ok: bool, latency_ms: int) -> None:
    cw_log("ANILIST", "health", "info", "health", latency_ms=latency_ms, ok=ok, status=status)


if "ctx" not in globals():
    class _NullCtx:
        def emit(self, *args: Any, **kwargs: Any) -> None:
            pass

    ctx = _NullCtx()  # type: ignore[assignment]


try:
    from .anilist import _watchlist as feat_watchlist
except Exception as e:
    feat_watchlist = None
    # NOTE: 'feature' is reserved in cw_log; use a different field key.
    cw_log(
        "ANILIST",
        "module",
        "warn",
        "feature_import_failed",
        import_feature="watchlist",
        error_type=e.__class__.__name__,
        error=str(e),
    )

try:
    from .anilist import _ratings as feat_ratings
except Exception as e:
    feat_ratings = None
    cw_log(
        "ANILIST",
        "module",
        "warn",
        "feature_import_failed",
        import_feature="ratings",
        error_type=e.__class__.__name__,
        error=str(e),
    )

try:
    from .anilist import _history as feat_history
except Exception as e:
    feat_history = None
    cw_log(
        "ANILIST",
        "module",
        "warn",
        "feature_import_failed",
        import_feature="history",
        error_type=e.__class__.__name__,
        error=str(e),
    )


GQL_URL = "https://graphql.anilist.co"
UA = os.environ.get("CW_ANILIST_UA") or os.environ.get("CW_UA") or http_user_agent("AniList", override_env="CW_ANILIST_UA")


class ANILISTError(RuntimeError):
    status_code: int | None = None


class ANILISTAuthError(ANILISTError):
    pass


def _dbg(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "module", "debug", msg, **fields)

def _info(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "module", "info", msg, **fields)

def _warn(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "module", "warn", msg, **fields)

def _error(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "module", "error", msg, **fields)


def label_anilist(method: str, url: str, kw: Mapping[str, Any]) -> str:
    try:
        payload = kw.get("json")
        if isinstance(payload, Mapping):
            q = str(payload.get("query") or "")
            variables_raw = payload.get("variables")
            variables = variables_raw if isinstance(variables_raw, Mapping) else {}
            if "Viewer" in q:
                return "viewer"
            if "SaveMediaListEntry" in q and "$progress" in q:
                return "progress:save"
            if "MediaListCollection" in q and "progress" in q:
                return "history:index"
            if "mediaListEntry" in q and "score(" in q:
                return "ratings:lookup"
            if "mediaListEntry" in q:
                return "progress:lookup"
            if "MediaListCollection" in q and "score(" in q:
                return "ratings:index"
            if "MediaListCollection" in q:
                return "watchlist:index"
            if "SaveMediaListEntry" in q and "scoreRaw" in q:
                try:
                    score_raw = variables.get("scoreRaw")
                    if score_raw is not None and int(score_raw) == 0:
                        return "ratings:remove"
                except Exception:
                    pass
                return "ratings:add"
            if "SaveMediaListEntry" in q:
                return "watchlist:add"
            if "DeleteMediaListEntry" in q:
                return "watchlist:remove"
            if "MediaList(" in q or " MediaList(" in q:
                return "watchlist:lookup"
            if "Media(idMal" in q:
                if "score(" in q:
                    return "ratings:resolve"
                return "watchlist:resolve"
    except Exception:
        pass
    return "graphql"



DEFAULT_POST_PER_SEC = 0.45


def _post_per_sec(raw_cfg: Mapping[str, Any]) -> float:
    rl_raw = raw_cfg.get("rate_limit")
    rl: Mapping[str, Any] = rl_raw if isinstance(rl_raw, Mapping) else {}
    try:
        value = float(rl.get("post_per_sec", DEFAULT_POST_PER_SEC))
    except (TypeError, ValueError):
        return DEFAULT_POST_PER_SEC
    return value if value > 0 else DEFAULT_POST_PER_SEC


@dataclass
class ANILISTConfig:
    access_token: str
    timeout: float = 15.0
    max_retries: int = 3


class ANILISTClient:
    def __init__(self, cfg: ANILISTConfig, raw_cfg: Mapping[str, Any]):
        self.cfg = cfg
        self.raw_cfg = raw_cfg
        self.session = build_session("ANILIST", ctx, feature_label=label_anilist)
        post_rps = _post_per_sec(raw_cfg)
        try:
            self.session._rate_limiter = SimpleRateLimiter(rates_per_sec={"POST": post_rps})
            self.session._rate_limiter_meta = {"post_per_sec": post_rps}
        except Exception:
            pass
        self._apply_headers(cfg.access_token)
        self._viewer_cache: dict[str, Any] | None = None

    def _apply_headers(self, tok: str) -> None:
        self.session.headers.update(
            {
                "Authorization": f"Bearer {tok}",
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": UA,
            }
        )

    def gql(
        self,
        query: str,
        variables: Mapping[str, Any] | None = None,
        *,
        feature: str | None = None,
        tolerate_errors: bool = False,
        max_retries: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"query": query}
        if variables is not None:
            payload["variables"] = dict(variables)

        r = request_with_retries(
            self.session,
            "POST",
            GQL_URL,
            json=payload,
            timeout=self.cfg.timeout,
            max_retries=self.cfg.max_retries if max_retries is None else max_retries,
        )

        try:
            j = r.json() or {}
        except Exception:
            j = {}

        if r.status_code in (401, 403):
            raise ANILISTAuthError("AniList unauthorized")
        if r.status_code >= 400:
            error = ANILISTError(f"AniList http:{r.status_code}")
            error.status_code = r.status_code
            raise error

        errs = j.get("errors")
        if errs and not tolerate_errors:
            msg = None
            if isinstance(errs, list) and errs:
                first = errs[0]
                if isinstance(first, Mapping):
                    msg = first.get("message")
            raise ANILISTError(str(msg or "AniList GraphQL error"))

        data = j.get("data")
        return data if isinstance(data, dict) else {}

    def viewer(self) -> dict[str, Any]:
        if isinstance(self._viewer_cache, dict) and self._viewer_cache.get("id"):
            return self._viewer_cache
        q = "query { Viewer { id name } }"
        data = self.gql(q, feature="viewer", tolerate_errors=True)
        v = (data or {}).get("Viewer")
        self._viewer_cache = dict(v) if isinstance(v, Mapping) else {}
        return self._viewer_cache

    @staticmethod
    def normalize(obj: Any) -> dict[str, Any]:
        return id_minimal(obj)

    @staticmethod
    def key_of(obj: Any) -> str:
        m = id_minimal(obj)
        return canonical_key(m) or ""


def supported_features() -> dict[str, bool]:
    return {"watchlist": bool(feat_watchlist), "ratings": bool(feat_ratings), "history": bool(feat_history), "playlists": False}


_HISTORY_CAPS: dict[str, Any] = {
    "unknown_dates": _UNKNOWN_DATES,
    "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
    "upsert": False,
    "remove": True,
    "observed_deletes": False,
    "rewatches": {"read": False, "write": False},
    "watch_dates": {"movies": True, "episodes": False},
}


def _feature_modules() -> dict[str, Any]:
    return {"watchlist": feat_watchlist, "ratings": feat_ratings, "history": feat_history}


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "ANILIST",
        "label": "AniList",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": supported_features(),
        "requires": [],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "observed_deletes": False,
            "anime_only": True,
            "watchlist": {"types": {"movies": True, "shows": True, "seasons": False, "episodes": False}, "excludes_watched": True,
                          "cleared_by": {"history": {"movies": True, "shows": False}}},
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "upsert": True,
                "unrate": True,
                "from_date": False,
            },
            "history": dict(_HISTORY_CAPS),
        },
    }


class ANILISTModule:
    def __init__(self, cfg: Mapping[str, Any]):
        an = dict(cfg.get("anilist") or {})
        au = (cfg.get("auth") or {}).get("anilist") or {}

        tok = str(
            an.get("access_token")
            or an.get("token")
            or (an.get("oauth") or {}).get("access_token")
            or (au.get("access_token") if isinstance(au, Mapping) else "")
            or (au.get("token") if isinstance(au, Mapping) else "")
            or (au.get("oauth") or {}).get("access_token")
            or ""
        ).strip()
        if not tok:
            raise ANILISTError("ANILIST requires access_token")

        if an.get("debug") in (True, "1", 1):
            os.environ.setdefault("CW_ANILIST_DEBUG", "1")

        self.cfg = ANILISTConfig(
            access_token=tok,
            timeout=float(an.get("timeout", cfg.get("timeout", 15.0))),
            max_retries=int(an.get("max_retries", cfg.get("max_retries", 3))),
        )

        self.client = ANILISTClient(self.cfg, an)
        self.raw_cfg = cfg
        self.progress_factory = (
            lambda feature, total=None, throttle_ms=300: make_snapshot_progress(
                ctx,
                dst="ANILIST",
                feature=str(feature),
                total=total,
                throttle_ms=int(throttle_ms),
            )
        )

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def health(self) -> Mapping[str, Any]:
        start = time.perf_counter()
        code: int | None = None
        retry_after: int | None = None
        rate: dict[str, Any] = {"limit": None, "remaining": None, "reset": None}

        ok = False
        status = "down"
        reason: str | None = None
        try:
            r = request_with_retries(
                self.client.session,
                "POST",
                GQL_URL,
                json={"query": "query { Viewer { id } }"},
                timeout=max(3.0, min(self.cfg.timeout, 15.0)),
                max_retries=max(0, min(self.cfg.max_retries, 3)),
            )
            code = r.status_code
            if code in (401, 403):
                status = "auth_failed"
                reason = "unauthorized"
            elif 200 <= code < 300:
                j = {}
                try:
                    j = r.json() or {}
                except Exception:
                    j = {}
                if j.get("errors"):
                    status = "degraded"
                    reason = "graphql_errors"
                else:
                    status = "ok"
                ok = status in ("ok", "degraded")
            else:
                status = "down"
                reason = f"http:{code}"

            ra = r.headers.get("Retry-After")
            if ra:
                try:
                    retry_after = int(ra)
                except Exception:
                    pass
            rate = {
                "limit": r.headers.get("X-RateLimit-Limit"),
                "remaining": r.headers.get("X-RateLimit-Remaining"),
                "reset": r.headers.get("X-RateLimit-Reset"),
            }
        except ANILISTAuthError:
            status = "auth_failed"
            reason = "unauthorized"
        except Exception as e:
            status = "down"
            reason = f"exception:{e.__class__.__name__}"

        latency_ms = int((time.perf_counter() - start) * 1000)
        feats = supported_features()
        features = {
            "watchlist": bool(feats.get("watchlist") and ok),
            "ratings": bool(feats.get("ratings") and ok),
            "history": bool(feats.get("history") and ok),
            "playlists": False,
        }

        details: dict[str, Any] = {}
        if reason:
            details["reason"] = reason
        if retry_after is not None:
            details["retry_after_s"] = retry_after

        _health(status, bool(ok), int(latency_ms))
        return {
            "ok": bool(ok),
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details or None,
            "api": {"graphql": {"status": code, "retry_after": retry_after, "rate": rate}},
        }

    @staticmethod
    def normalize(obj: Any) -> dict[str, Any]:
        return ANILISTClient.normalize(obj)

    @staticmethod
    def key_of(obj: Any) -> str:
        return ANILISTClient.key_of(obj)

    def feature_names(self) -> tuple[str, ...]:
        feats = supported_features()
        return tuple(k for k, v in feats.items() if v)

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        mod = _feature_modules().get(str(feature or "").strip().lower())
        if not mod:
            _info("index_skipped", sync_feature=feature, reason="disabled_or_missing")
            return {}
        return mod.build_index(self)

    def add(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if not lst:
            return {"ok": True, "count": 0}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        feature_name = str(feature or "").strip().lower()
        mod = _feature_modules().get(feature_name)
        if not mod:
            _info("write_skipped", op="add", sync_feature=feature, reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if hasattr(mod, "add_detailed"):
            res = mod.add_detailed(self, lst)  # type: ignore[attr-defined]
            confirmed_keys = (res or {}).get("confirmed_keys") or []
            skipped_keys = (res or {}).get("skipped_keys") or []
            unresolved = (res or {}).get("unresolved") or []
            count = int((res or {}).get("confirmed", (res or {}).get("count", 0)) or 0)
            return {
                "ok": True,
                "count": int(count),
                "confirmed": int(count),
                "confirmed_keys": list(confirmed_keys) if isinstance(confirmed_keys, list) else [],
                "skipped_keys": list(skipped_keys) if isinstance(skipped_keys, list) else [],
                "unresolved": list(unresolved) if isinstance(unresolved, list) else [],
            }
        count, unresolved = mod.add(self, lst)
        confirmed_keys = _confirmed_keys(self.key_of, lst, unresolved)
        return {"ok": True, "count": int(count), "unresolved": unresolved, "confirmed_keys": confirmed_keys}

    def remove(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if not lst:
            return {"ok": True, "count": 0}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        feature_name = str(feature or "").strip().lower()
        mod = _feature_modules().get(feature_name)
        if not mod:
            _info("write_skipped", op="remove", sync_feature=feature, reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        detailed = getattr(mod, "remove_detailed", None)
        if callable(detailed):
            result = detailed(self, lst)
            if not isinstance(result, dict):
                raise TypeError("AniList detailed removal returned an invalid result")
            return result
        count, unresolved = mod.remove(self, lst)
        confirmed_keys = _confirmed_keys(self.key_of, lst, unresolved)
        return {"ok": True, "count": int(count), "unresolved": unresolved, "confirmed_keys": confirmed_keys}

class _ANILISTOPS:
    def name(self) -> str:
        return "ANILIST"

    def label(self) -> str:
        return "AniList"

    def features(self) -> Mapping[str, bool]:
        return supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "observed_deletes": False,
            "anime_only": True,
            "watchlist": {"types": {"movies": True, "shows": True, "seasons": False, "episodes": False}, "excludes_watched": True,
                          "cleared_by": {"history": {"movies": True, "shows": False}}},
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "upsert": True,
                "unrate": True,
                "from_date": False,
            },
            "history": dict(_HISTORY_CAPS),
        }

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        c = cfg or {}
        an = c.get("anilist") or {}
        au = (c.get("auth") or {}).get("anilist") or {}

        token = (
            an.get("access_token")
            or an.get("token")
            or (an.get("oauth") or {}).get("access_token")
            or (au.get("access_token") if isinstance(au, Mapping) else "")
            or (au.get("token") if isinstance(au, Mapping) else "")
            or (au.get("oauth") or {}).get("access_token")
            or ""
        )
        return bool(str(token).strip())

    def _adapter(self, cfg: Mapping[str, Any]) -> ANILISTModule:
        return ANILISTModule(cfg)

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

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

    def order_remove_items(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> list[Mapping[str, Any]]:
        return feat_history.order_removals(cfg, items) if feature == "history" and feat_history is not None else list(items)


OPS = _ANILISTOPS()
