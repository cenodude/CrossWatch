# /providers/sync/_mod_MDBLIST.py
# CrossWatch MDBLIST module
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping

from cw_platform import capture_mode, manual_mode
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.run_control import cancel_requested

from ._log import log as cw_log
from .mdblist._common import CursorPager, MDBListFetchError, read_json as mdblist_read_json, state_file as mdblist_state_file, write_json as mdblist_write_json
from .mdblist import _auth as mdblist_auth

from ._mod_common import (
    HitSession,
    SimpleRateLimiter,
    build_session,
    request_with_retries,
    parse_rate_limit,
    make_snapshot_progress,
)


def _unresolved_keys(key_of, unresolved: Any) -> list[str]:
    keys: list[str] = []
    seen: set[str] = set()

    def add(value: Any) -> None:
        key = str(value or "").strip()
        if key and key not in seen:
            seen.add(key)
            keys.append(key)

    if unresolved:
        for u in unresolved:
            obj: Any = u
            if isinstance(u, Mapping):
                add(u.get("key"))
                if isinstance(u.get("unresolved_key"), str):
                    add(u.get("unresolved_key"))
                if "item" in u:
                    obj = u.get("item")
            if isinstance(obj, str) and obj:
                add(obj)
                continue
            if isinstance(obj, Mapping):
                if obj.get("_cw_rewatch_sync") is True:
                    add(obj.get("_cw_event_key"))
                try:
                    add(key_of(obj))
                except Exception:
                    pass
    return keys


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

    unresolved_key_set = set(_unresolved_keys(key_of, unresolved))

    out: list[str] = []
    seen: set[str] = set()
    for k in attempted:
        if k in unresolved_key_set or k in seen:
            continue
        out.append(k)
        seen.add(k)
    return out


def _write_result(raw: Any, items: list[Mapping[str, Any]]) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        out = dict(raw)
        out.setdefault("ok", True)
        out.setdefault("unresolved", [])
    else:
        _cnt, unresolved = raw
        out = {"ok": True, "unresolved": unresolved}

    unresolved_keys = _unresolved_keys(_mdblist_key_of, out.get("unresolved") or [])
    confirmed_keys = (
        [str(x) for x in (out.get("confirmed_keys") or []) if x]
        if isinstance(out.get("confirmed_keys"), list)
        else _confirmed_keys(_mdblist_key_of, items, out.get("unresolved") or [])
    )
    unresolved_set = set(unresolved_keys)
    out["unresolved_keys"] = unresolved_keys
    out["confirmed_keys"] = [k for k in confirmed_keys if k not in unresolved_set]
    out["count"] = len(out["confirmed_keys"])
    return out

def _mdblist_key_of(obj: Any) -> str:
    try:
        if isinstance(obj, Mapping):
            if obj.get("_cw_rewatch_sync") is True:
                key = str(obj.get("_cw_event_key") or "").strip()
                if key:
                    return key
            return str(canonical_key(id_minimal(obj)) or "").strip()
    except Exception:
        pass
    return ""


def _dropped_cache_path() -> Any:
    return mdblist_state_file("mdblist_dropped.index.json")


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

try:  # type: ignore[name-defined]
    ctx  # type: ignore[misc]
except Exception:
    ctx = None  # type: ignore[assignment]

__VERSION__ = "2.9"
_MANUAL_RATING_SCALE = {"step": 0.5, "min": 1}
__all__ = ["get_manifest", "MDBLISTModule", "OPS"]

def _health(status: str, ok: bool, latency_ms: int) -> None:
    cw_log("MDBLIST", "health", "info", "health", latency_ms=latency_ms, ok=ok, status=status)

def _dbg(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "module", "debug", msg, **fields)


def _info(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "module", "info", msg, **fields)


def _warn(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "module", "warn", msg, **fields)


def _error(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "module", "error", msg, **fields)


def _log(msg: str, *, level: str = "debug", **fields: Any) -> None:
    cw_log("MDBLIST", "module", level, msg, **fields)


def _label_mdblist(*_args: Any, **_kwargs: Any) -> str:
    return "MDBLIST"


try:
    from .mdblist import _watchlist as feat_watchlist
except Exception as e:
    _warn("feature_import_failed", import_feature="watchlist", error=f"{type(e).__name__}: {e}")
    feat_watchlist = None

try:
    from .mdblist import _ratings as feat_ratings
except Exception as e:
    _warn("feature_import_failed", import_feature="ratings", error=f"{type(e).__name__}: {e}")
    feat_ratings = None

try:
    from .mdblist import _history as feat_history
except Exception as e:
    _warn("feature_import_failed", import_feature="history", error=f"{type(e).__name__}: {e}")
    feat_history = None

try:
    from .mdblist import _progress as feat_progress
except Exception as e:
    _warn("feature_import_failed", import_feature="progress", error=f"{type(e).__name__}: {e}")
    feat_progress = None

try:
    from .mdblist import _collection as feat_collection
except Exception as e:
    _warn("feature_import_failed", import_feature="collection", error=f"{type(e).__name__}: {e}")
    feat_collection = None

try:
    from .mdblist import _playlists as feat_playlists
except Exception as e:
    _warn("feature_import_failed", import_feature="playlists", error=f"{type(e).__name__}: {e}")
    feat_playlists = None


_PLAYLIST_CAPABILITIES: dict[str, Any] = {
    "read": True,
    "create": True,
    "rename": True,
    "delete": True,
    "add": True,
    "remove": True,
    "reorder": False,
    "smart": True,
    "smart_writable": False,
    "discovery": True,
    "resolve": True,
    "link_example": "https://mdblist.com/lists/name/list-name",
    "media_types": ["movies", "shows"],
    "create_privacy": {"values": ["private", "public"], "default": "private", "editable": True},
}


_FEATURES: dict[str, Any] = {}
if feat_watchlist:
    _FEATURES["watchlist"] = feat_watchlist
if feat_ratings:
    _FEATURES["ratings"] = feat_ratings
if feat_history:
    _FEATURES["history"] = feat_history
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
        "name": "MDBLIST",
        "label": "MDBList",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": _features_flags(),
        "requires": [],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "watchlist": {
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "cleared_by": {"history": {"movies": True, "shows": False}},
                "upsert": True,
                "remove": True,
            },
            "history": {
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "from_date": True,
                "event_history": True,
                "rewatches": {"read": True, "write": True, "account_gate": False},
                "keeps_plays_on_remove": True,
            },
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "step": 0.5,
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": True,
            },
            "progress": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                "upsert": True,
                "remove": True,
                "completion_policy": {
                    "progress_write": {"mode": "none"},
                    "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "follows_threshold_from": 50, "recommended_percent": 90},
                },
            },
            "collection": {
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "media_updates": True,
            },
            "playlists": _PLAYLIST_CAPABILITIES,
        },
    }


@dataclass
class MDBLISTConfig:
    api_key: str
    auth_method: str = "device_code"
    timeout: float = 15.0
    max_retries: int = 3
    rate_get_per_sec: float = 10.0
    rate_post_per_sec: float = 1.0


class MDBLISTError(RuntimeError):
    pass


class MDBLISTAuthError(MDBLISTError):
    pass


def _pick_instance_id(cfg: Mapping[str, Any] | None = None) -> str:
    explicit_instance = (cfg or {}).get("_cw_provider_instance")
    if explicit_instance is not None:
        return mdblist_auth.normalize_instance_id_value(explicit_instance)
    for scope in (capture_mode.current(), manual_mode.current()):
        if scope is not None and scope.provider == "MDBLIST" and scope.instance:
            return mdblist_auth.normalize_instance_id_value(scope.instance)
    src_p = str(os.getenv("CW_PAIR_SRC") or "").upper().strip()
    dst_p = str(os.getenv("CW_PAIR_DST") or "").upper().strip()
    if src_p == "MDBLIST":
        return str(os.getenv("CW_PAIR_SRC_INSTANCE") or "default").strip() or "default"
    if dst_p == "MDBLIST":
        return str(os.getenv("CW_PAIR_DST_INSTANCE") or "default").strip() or "default"
    return str(os.getenv("CW_PROVIDER_INSTANCE") or os.getenv("CW_INSTANCE_ID") or "default").strip() or "default"


class MDBLISTClient:
    BASE = "https://api.mdblist.com"

    def __init__(self, cfg: MDBLISTConfig, raw_cfg: Mapping[str, Any], *, instance_id: Any = None):
        self.cfg = cfg
        self.raw_cfg = raw_cfg
        self.instance_id = mdblist_auth.normalize_instance_id_value(instance_id)
        self.session: HitSession = build_session("MDBLIST", ctx, feature_label=_label_mdblist)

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
            self.session._read_posts = ("/sync/state/",)
        except Exception:
            pass

    def connect(self) -> MDBLISTClient:
        if not mdblist_auth.is_configured(mdblist_auth.provider_block(self.raw_cfg, self.instance_id)):
            raise MDBLISTAuthError("Missing MDBList authentication")
        try:
            self.session.trust_env = False
        except Exception:
            pass
        try:
            self.session.headers.setdefault("Accept", "application/json")
            self.session.headers["User-Agent"] = http_user_agent("MDBLIST", override_env="CW_MDBLIST_UA")
        except Exception:
            pass
        return self

    def get(self, url: str, **kw: Any):
        timeout = float(kw.pop("timeout", self.cfg.timeout))
        max_retries = int(kw.pop("max_retries", self.cfg.max_retries))
        return mdblist_auth.request_with_auth(
            self.session,
            "GET",
            url,
            cfg=self.raw_cfg,
            instance_id=self.instance_id,
            timeout=timeout,
            max_retries=max_retries,
            **kw,
        )

    def post(self, url: str, **kw: Any):
        timeout = float(kw.pop("timeout", self.cfg.timeout))
        max_retries = int(kw.pop("max_retries", self.cfg.max_retries))
        return mdblist_auth.request_with_auth(
            self.session,
            "POST",
            url,
            cfg=self.raw_cfg,
            instance_id=self.instance_id,
            timeout=timeout,
            max_retries=max_retries,
            **kw,
        )

    def last_activities(self) -> Mapping[str, Any]:
        r = self.get(f"{self.BASE}/sync/last_activities", params={"apikey": self.cfg.api_key})
        if 200 <= r.status_code < 300:
            try:
                data = r.json() if (r.text or "").strip() else {}
                return dict(data) if isinstance(data, Mapping) else {}
            except Exception:
                return {}
        return {"status": r.status_code}

    def journal_page(
        self,
        *,
        since: str | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> Mapping[str, Any]:
        params: dict[str, Any] = {"apikey": self.cfg.api_key, "limit": max(1, min(int(limit or 100), 1000)), "statuses": "partial"}
        if cursor:
            params["cursor"] = str(cursor)
        elif since:
            params["since"] = str(since)
        r = self.get(f"{self.BASE}/sync/journal", params=params)
        if not (200 <= r.status_code < 300 or r.status_code == 409):
            raise MDBListFetchError(f"MDBList journal HTTP {r.status_code}")
        try:
            data = r.json()
        except Exception as exc:
            raise MDBListFetchError("Invalid MDBList journal JSON") from exc
        if not isinstance(data, Mapping):
            raise MDBListFetchError("Invalid MDBList journal response")
        if data.get("requires_full_sync") is True:
            return dict(data)
        if r.status_code == 409 or not isinstance(data.get("journal"), list):
            raise MDBListFetchError("Incomplete MDBList journal response")
        data = dict(data)
        pagination = dict(data.get("pagination") or {})
        headers = {str(k).lower(): v for k, v in (getattr(r, "headers", None) or {}).items()}
        if "has_more" not in pagination and "x-has-more" in headers:
            pagination["has_more"] = headers["x-has-more"]
        if not pagination.get("next_cursor"):
            pagination["next_cursor"] = data.get("next_cursor") or headers.get("x-next-cursor")
        data["pagination"] = pagination
        return data


class MDBLISTModule:
    def __init__(self, cfg: Mapping[str, Any]):
        m = dict(cfg.get("mdblist") or {})
        self.instance_id = _pick_instance_id(cfg)
        rl = m.get("rate_limit")
        if not isinstance(rl, dict):
            rl = {}
        try:
            get_rps = float(rl.get("get_per_sec", 10.0))
        except Exception:
            get_rps = 10.0
        try:
            post_rps = float(rl.get("post_per_sec", 1.0))
        except Exception:
            post_rps = 1.0

        self.cfg = MDBLISTConfig(
            api_key=str(m.get("api_key") or "").strip(),
            auth_method=mdblist_auth.active_method(m),
            timeout=float(m.get("timeout", cfg.get("timeout", 15.0))),
            max_retries=int(m.get("max_retries", cfg.get("max_retries", 3))),
            rate_get_per_sec=get_rps,
            rate_post_per_sec=post_rps,
        )
        if not mdblist_auth.is_configured(m):
            raise MDBLISTAuthError("Missing MDBList authentication")

        if m.get("debug") in (True, "1", 1):
            os.environ.setdefault("CW_MDBLIST_DEBUG", "1")

        self.client = MDBLISTClient(self.cfg, cfg, instance_id=self.instance_id).connect()
        self.raw_cfg = cfg
        self.config = cfg

        def _mk_prog(feature: str):
            try:
                return make_snapshot_progress(ctx, dst="MDBLIST", feature=feature)
            except Exception:
                class _Noop:
                    def tick(self, *args: Any, **kwargs: Any) -> None:
                        pass

                    def done(self, *args: Any, **kwargs: Any) -> None:
                        pass

                return _Noop()

        self.progress_factory: Callable[[str], Any] = _mk_prog

    @staticmethod
    def supported_features() -> dict[str, bool]:
        toggles = {"watchlist": True, "ratings": True, "history": True, "progress": True, "collection": True, "playlists": True}
        present = _features_flags()
        return {k: bool(toggles.get(k, False) and present.get(k, False)) for k in toggles.keys()}

    def _is_enabled(self, feature: str) -> bool:
        return bool(self.supported_features().get(feature, False))

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def health(self) -> Mapping[str, Any]:
        enabled = self.supported_features()
        need_any = any(enabled.values())
        if not need_any:
            return {
                "ok": True,
                "status": "ok",
                "latency_ms": 0,
                "features": {},
                "details": {"disabled": ["watchlist", "ratings", "history", "progress", "collection"]},
                "api": {},
            }

        m = dict(self.raw_cfg.get("mdblist") or {})
        tmo = float(m.get("health_timeout", max(2.0, min(self.cfg.timeout, 8.0))))
        hr = int(m.get("health_max_retries", 1))
        hr = max(1, min(hr, self.cfg.max_retries))

        base = self.client.BASE
        sess = self.client.session
        start = time.perf_counter()

        user_ok = False
        user_code: int | None = None
        user_ra: int | None = None
        user_rate: dict[str, int | None] = {"limit": None, "remaining": None, "reset": None}
        user_err: str | None = None
        user_reason: str | None = None
        try:
            r = self.client.get(
                f"{base}/user",
                params={"apikey": self.cfg.api_key},
                timeout=tmo,
                max_retries=hr,
            )
            user_code = r.status_code
            if 200 <= r.status_code < 300:
                user_ok = True
            elif r.status_code in (401, 403):
                user_reason = "unauthorized"
            else:
                user_reason = f"http:{r.status_code}"
            if r.status_code == 429:
                ra = r.headers.get("Retry-After")
                if ra:
                    try:
                        user_ra = int(ra)
                    except Exception:
                        pass
            user_rate = parse_rate_limit(r.headers)
        except Exception as e:
            user_err = f"{type(e).__name__}: {e}"
            user_reason = f"exception:{type(e).__name__}"

        latency_ms = int((time.perf_counter() - start) * 1000)

        features = {
            "watchlist": bool(enabled.get("watchlist") and user_ok),
            "ratings": bool(enabled.get("ratings") and user_ok),
            "history": bool(enabled.get("history") and user_ok),
            "progress": bool(enabled.get("progress") and user_ok),
            "collection": bool(enabled.get("collection") and user_ok),
            "playlists": bool(enabled.get("playlists") and user_ok),
        }

        if not need_any:
            status = "ok"
        elif user_ok:
            status = "ok"
        else:
            status = "auth_failed" if user_code in (401, 403) else "down"

        ok = status == "ok"

        details: dict[str, Any] = {}
        disabled = [k for k, v in enabled.items() if not v]
        if disabled:
            details["disabled"] = disabled
        if user_err:
            details["errors"] = {"user": user_err}
        if need_any and not user_ok:
            details["reason"] = f"user:{user_reason or 'down'}"
        if user_ra is not None:
            details["retry_after_s"] = user_ra

        api = {
            "user": {
                "status": user_code,
                "retry_after": user_ra,
                "rate": user_rate,
            },
        }

        _health(status, ok, latency_ms)
        return {
            "ok": ok,
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details or None,
            "api": api,
        }

    def feature_names(self) -> tuple[str, ...]:
        return tuple(k for k, v in self.supported_features().items() if v and k in _FEATURES)

    def fetch_journal(
        self,
        *,
        since: str | None = None,
        limit: int = 250,
        category: str | None = None,
    ) -> dict[str, Any]:
        rows: list[dict[str, Any]] = []
        journal_oldest_at = ""
        latest_action_at = ""
        pager = CursorPager(limit)

        while True:
            try:
                data = self.client.journal_page(since=since if pager.cursor is None else None, cursor=pager.cursor, limit=pager.limit)
            except Exception as e:
                _warn("journal_fetch_failed", page=pager.pages + 1, since=since or "", error=str(e))
                raise MDBListFetchError("MDBList journal read incomplete") from e

            if not isinstance(data, Mapping):
                raise MDBListFetchError("Invalid MDBList journal page")
            if data.get("requires_full_sync") is True:
                return {"rows": [], "requires_full_sync": True}
            status = data.get("status")
            if status is not None:
                _warn("journal_fetch_http", page=pager.pages + 1, since=since or "", status=status)
                raise MDBListFetchError(f"MDBList journal HTTP {status}")
            if not isinstance(data.get("journal"), list):
                raise MDBListFetchError("MDBList journal page is missing rows")
            more = pager.advance(data, None)

            oldest = str(data.get("journal_oldest_at") or "").strip()
            if oldest and not journal_oldest_at:
                journal_oldest_at = oldest

            raw_journal = data.get("journal") if isinstance(data, Mapping) else None
            page_rows = raw_journal if isinstance(raw_journal, list) else []
            for row in page_rows:
                if not isinstance(row, Mapping):
                    continue
                if category and str(row.get("category") or "").strip().lower() != str(category).strip().lower():
                    continue
                row_dict = dict(row)
                rows.append(row_dict)
                act = str(row_dict.get("action_at") or "").strip()
                if act:
                    latest_action_at = act if not latest_action_at else str(max(latest_action_at, act))

            if not more:
                break

        return {
            "rows": rows,
            "journal_oldest_at": journal_oldest_at,
            "latest_action_at": latest_action_at,
        }

    def dropped_show_tokens(self) -> set[str]:
        cache_path = _dropped_cache_path()
        acts_raw = self.client.last_activities()
        acts = acts_raw if isinstance(acts_raw, Mapping) else {}
        remote_ts = ""
        try:
            shows_raw = acts.get("shows")
            shows_blk = shows_raw if isinstance(shows_raw, Mapping) else {}
            remote_ts = str(
                acts.get("dropped_at")
                or shows_blk.get("dropped_at")
                or acts.get("updated_at")
                or ""
            ).strip()
        except Exception:
            remote_ts = ""

        cached = mdblist_read_json(cache_path)
        raw_cached_tokens = cached.get("tokens") if isinstance(cached, Mapping) else None
        cached_tokens = raw_cached_tokens if isinstance(raw_cached_tokens, list) else []
        cache_version = int(cached.get("version") or 0) if isinstance(cached, Mapping) else 0
        if cache_version >= 3 and remote_ts and str(cached.get("updated_at") or "").strip() == remote_ts:
            return {str(x) for x in cached_tokens if str(x).strip()}
        if cache_version >= 3 and not remote_ts and cached_tokens:
            return {str(x) for x in cached_tokens if str(x).strip()}

        tokens: set[str] = set()
        pager = CursorPager(1000)
        while True:
            try:
                r = self.client.get(
                    f"{self.client.BASE}/sync/dropped",
                    params={"apikey": self.cfg.api_key, **pager.params(), "status": "dropped"},
                )
            except Exception as e:
                _warn("dropped_fetch_failed", page=pager.pages, error=str(e))
                raise

            if not (200 <= r.status_code < 300):
                _warn("dropped_fetch_http", page=pager.pages, status=r.status_code)
                raise RuntimeError(f"mdblist_dropped_http_{r.status_code}")

            data = r.json() if (r.text or "").strip() else {}
            raw_rows = data.get("shows") if isinstance(data, Mapping) else None
            if not isinstance(raw_rows, list):
                raise RuntimeError("mdblist_dropped_invalid_page")
            for row in raw_rows:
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
            if not pager.advance(data, r):
                break

        mdblist_write_json(
            cache_path,
            {
                "version": 3,
                "updated_at": remote_ts,
                "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "tokens": sorted(tokens),
            },
        )
        return tokens

    def tag_dropped_shows(self, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        shows: list[dict[str, Any]] = []
        skipped = 0
        for item in items:
            raw = dict(item.get("ids") or {})
            ids: dict[str, Any] = {}
            imdb = str(raw.get("imdb") or "").strip()
            if imdb.startswith("tt"):
                ids["imdb"] = imdb
            mdblist_id = str(raw.get("mdblist") or "").strip()
            if mdblist_id:
                ids["mdblist"] = mdblist_id
            for key in ("tmdb", "tvdb", "trakt"):
                value = str(raw.get(key) or "").strip()
                if value.isdigit():
                    ids[key] = int(value)
            if ids:
                shows.append({"ids": ids})
            else:
                skipped += 1
        confirmed = 0
        not_found = 0
        errors = 0
        for start in range(0, len(shows), 200):
            if cancel_requested():
                break
            part = shows[start:start + 200]
            try:
                r = self.client.post(f"{self.client.BASE}/sync/dropped", params={"apikey": self.cfg.api_key}, json={"shows": part})
            except Exception as e:
                _warn("dropped_tag_failed", count=len(part), error=str(e))
                errors += len(part)
                continue
            if not (200 <= r.status_code < 300):
                _warn("dropped_tag_http", count=len(part), status=r.status_code)
                errors += len(part)
                continue
            try:
                data = r.json() if (r.text or "").strip() else {}
            except Exception:
                data = {}
            updated = data.get("updated") if isinstance(data, Mapping) else None
            missing = data.get("not_found") if isinstance(data, Mapping) else None
            shows_updated = updated.get("shows") if isinstance(updated, Mapping) else None
            shows_missing = missing.get("shows") if isinstance(missing, Mapping) else None
            item_errors = data.get("errors") if isinstance(data, Mapping) else None
            confirmed += len(shows_updated) if isinstance(shows_updated, list) else int(shows_updated or 0)
            not_found += len(shows_missing) if isinstance(shows_missing, list) else int(shows_missing or 0)
            if isinstance(item_errors, list) and item_errors:
                errors += len(item_errors)
                _warn("dropped_tag_item_errors", count=len(item_errors), first=str(item_errors[0])[:200])
        _info("dropped_tagged", attempted=len(shows), confirmed=confirmed, skipped=skipped, not_found=not_found, errors=errors)
        return {"attempted": len(shows), "confirmed": confirmed, "skipped": skipped, "not_found": not_found, "errors": errors}

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _log("index_skipped", sync_feature=feature, reason="disabled_or_missing")
            return {}
        mod = _FEATURES.get(feature)
        return mod.build_index(self, **kwargs) if mod else {}

    def destination_comparison_view(
        self,
        feature: str,
        index: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        if str(feature or "").strip().lower() != "history":
            return index
        mod = _FEATURES.get("history")
        hook = getattr(mod, "destination_comparison_view", None)
        if not callable(hook):
            return index
        out = hook(index, self)
        return out if isinstance(out, Mapping) else index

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
            _log("write_skipped", sync_feature=feature, level="info", op="add", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _log("write_skipped", sync_feature=feature, level="warn", op="add", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            raw = mod.add(self, lst)
            return _write_result(raw, lst)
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
            _log("write_skipped", sync_feature=feature, level="info", op="remove", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _log("write_skipped", sync_feature=feature, level="warn", op="remove", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            raw = mod.remove(self, lst)
            return _write_result(raw, lst)
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def clear_all(self, feature: str) -> bool:
        if str(feature or "").strip().lower() != "history" or not self._is_enabled("history") or not feat_history:
            return False
        return bool(feat_history.clear_all(self))

    def clear_titles(self, feature: str, items: Iterable[Mapping[str, Any]]) -> dict[str, Any] | None:
        if str(feature or "").strip().lower() != "history" or not self._is_enabled("history") or not feat_history:
            return None
        return feat_history.clear_titles(self, items)


class _MDBLISTOPS:
    def name(self) -> str:
        return "MDBLIST"

    def label(self) -> str:
        return "MDBList"

    def features(self) -> Mapping[str, bool]:
        return MDBLISTModule.supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "watchlist": {
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "cleared_by": {"history": {"movies": True, "shows": False}},
                "upsert": True,
                "remove": True,
            },
            "history": {
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "from_date": True,
                "event_history": True,
                "rewatches": {"read": True, "write": True, "account_gate": False},
                "keeps_plays_on_remove": True,
            },
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "step": 0.5,
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": True,
            },
            "progress": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                "upsert": True,
                "remove": True,
                "completion_policy": {
                    "progress_write": {"mode": "none"},
                    "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "follows_threshold_from": 50, "recommended_percent": 90},
                },
            },
            "collection": {
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "media_updates": True,
            },
            "playlists": _PLAYLIST_CAPABILITIES,
        }


    _acts_memo: dict[str, tuple[float, dict[str, Any]]] = {}

    def activities(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        try:
            c = cfg or {}
            m = c.get("mdblist") or {}
            if not mdblist_auth.is_configured(m):
                return {}

            now = time.time()
            memo_key = str(m.get("auth_method") or "") + ":" + str(m.get("api_key") or m.get("access_token") or "")[-6:]
            ent = self._acts_memo.get(memo_key)
            if ent and (now - float(ent[0])) < 10.0:
                return dict(ent[1])

            sess: HitSession = build_session("MDBLIST", ctx, feature_label=_label_mdblist)
            # Apply provider rate limits
            rl = m.get("rate_limit")
            if not isinstance(rl, dict):
                rl = {}
            try:
                get_rps = float(rl.get("get_per_sec", 10.0))
            except Exception:
                get_rps = 10.0
            try:
                post_rps = float(rl.get("post_per_sec", 1.0))
            except Exception:
                post_rps = 1.0
            try:
                sess._rate_limiter = SimpleRateLimiter(
                    rates_per_sec={
                        "GET": float(get_rps or 0.0),
                        "POST": float(post_rps or 0.0),
                    }
                )
                sess._rate_limiter_meta = {"get_per_sec": float(get_rps or 0.0), "post_per_sec": float(post_rps or 0.0)}
            except Exception:
                pass
            try:
                sess.trust_env = False
            except Exception:
                pass
            try:
                sess.headers.setdefault("Accept", "application/json")
                sess.headers["User-Agent"] = http_user_agent("MDBLIST", override_env="CW_MDBLIST_UA")
            except Exception:
                pass

            r = mdblist_auth.request_with_auth(
                sess,
                "GET",
                f"{MDBLISTClient.BASE}/sync/last_activities",
                cfg=c,
                instance_id=_pick_instance_id(c),
                params={"apikey": str(m.get("api_key") or "").strip()},
                timeout=8.0,
                max_retries=1,
            )
            if not (200 <= r.status_code < 300):
                return {}

            raw = r.json() if (r.text or "").strip() else {}
            if not isinstance(raw, Mapping):
                return {}

            acts = dict(raw)
            watch = acts.get("watchlisted_at") or acts.get("watchlist") or acts.get("updated_at")
            rated = acts.get("rated_at") or acts.get("ratings") or acts.get("updated_at")
            hist_candidates = [
                acts.get("watched_at"),
                acts.get("season_watched_at"),
                acts.get("episode_watched_at"),
                acts.get("history"),
                acts.get("updated_at"),
            ]
            hist: Any = None
            for candidate in hist_candidates:
                if not candidate:
                    continue
                if not hist:
                    hist = candidate
                    continue
                try:
                    hist = candidate if str(candidate) > str(hist) else hist
                except Exception:
                    hist = hist or candidate
            updated = acts.get("updated_at") or hist or rated or watch

            out = {
                "watchlist": watch,
                "ratings": rated,
                "history": hist,
                "updated_at": updated,
            }
            self._acts_memo[memo_key] = (now, dict(out))
            return out
        except Exception:
            return {}

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        c = cfg or {}
        m = c.get("mdblist") or {}
        return mdblist_auth.is_configured(m)

    def _adapter(self, cfg: Mapping[str, Any]) -> MDBLISTModule:
        return MDBLISTModule(cfg)

    def build_index(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
    ) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

    def same_watch_adds(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
        mod = _FEATURES.get("history")
        if feature != "history" or not mod:
            return list(items), []
        from providers.scrobble.routes import REWATCH_WINDOW_HOURS

        return mod.same_watch_adds(self._adapter(cfg), list(items), REWATCH_WINDOW_HOURS * 3600)

    def read_titles(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> Mapping[str, dict[str, Any]] | None:
        mod = _FEATURES.get("history")
        return mod.read_titles(self._adapter(cfg), items) if feature == "history" and mod else None

    def clear_titles(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> dict[str, Any] | None:
        return self._adapter(cfg).clear_titles(feature, items)

    def destination_comparison_view(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
        index: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        try:
            return self._adapter(cfg).destination_comparison_view(feature, index)
        except Exception as e:
            _warn("destination_comparison_failed", sync_feature=feature, error=str(e))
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

    def fetch_journal(
        self,
        cfg: Mapping[str, Any],
        *,
        since: str | None = None,
        limit: int = 250,
        category: str | None = None,
    ) -> Mapping[str, Any]:
        return self._adapter(cfg).fetch_journal(since=since, limit=limit, category=category)

    def _pl(self) -> Any:
        if feat_playlists is None:
            raise MDBLISTError("MDBList playlists feature is unavailable")
        return feat_playlists

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None):
        ad = self._adapter(cfg)
        try:
            ad.instance_id = mdblist_auth.normalize_instance_id_value(instance)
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
        items: Iterable[Mapping[str, Any]] | None = None,
        privacy: str | None = None,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        return self._pl().create(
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
        return {"ok": True, "count": 0, "reordered": 0, "unsupported": True}

OPS = _MDBLISTOPS()
