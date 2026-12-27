# /providers/sync/_mod_EMBY.py
# CrossWatch EMBY module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from ._path_matching import enrich_snapshot, path_presence

import json
import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping

import requests

from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.provider_instances import is_sync_user_instance, normalize_instance_id, resolve_sync_user_block
from cw_platform.value_coercion import coerce_bool

from ._log import log as cw_log

from .emby._common import normalize as emby_normalize, key_of as emby_key_of
from .emby._common import _pair_scope as _emby_pair_scope, state_file as _emby_state_file, _is_capture_mode as _emby_capture_mode
from .emby import _watchlist as feat_watchlist
from .emby import _history as feat_history
from .emby import _ratings as feat_ratings
from .emby import _progress as feat_progress
try:
    from .emby import _collection as feat_collection
except Exception as e:
    feat_collection = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_EMBY_DEBUG"):
        cw_log("EMBY", "collection", "warn", "feature_import_failed", error=str(e))
try:
    from .emby import _playlists as feat_playlists
except Exception as e:
    feat_playlists = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_EMBY_DEBUG"):
        cw_log("EMBY", "playlists", "warn", "feature_import_failed", error=str(e))

from ._mod_common import (
    build_session,
    request_with_retries,
    parse_rate_limit,  # parity
    label_emby,
    make_snapshot_progress,
    unresolved_keys as _unresolved_keys,
    build_op_result,
)

_HISTORY_META_FIELDS = ("confirmed_keys", "unresolved_keys", "results", "reason_counts")


def _finalize_result(adapter: Any, key_of, feature: str, items, cnt: int, unresolved: Any, *, op: str = "add") -> dict[str, Any]:
    meta = getattr(adapter, "_history_write_meta", None) if feature == "history" else None
    if isinstance(meta, Mapping):
        rc = meta.get("reason_counts")
        confirmed = list(meta.get("confirmed_keys") or [])
        skipped = {
            str(row.get("key")) for row in (meta.get("results") or [])
            if isinstance(row, Mapping) and row.get("action") == "skip" and row.get("key")
        } if op == "add" else set()
        skipped_keys = [key for key in confirmed if key in skipped]
        return build_op_result(
            ok=True,
            count=int(cnt),
            confirmed_keys=[key for key in confirmed if key not in skipped],
            unresolved_keys=meta.get("unresolved_keys") or _unresolved_keys(unresolved, key_of),
            unresolved=unresolved,
            results=meta.get("results") or [],
            reason_counts=(dict(rc) if isinstance(rc, Mapping) else None),
            **({"skipped_keys": skipped_keys, "skipped": len(skipped_keys)} if op == "add" else {}),
        )
    results = list(getattr(adapter, "_progress_write_results", [])) if feature == "progress" else []
    confirmed = _confirmed_keys(key_of, items, unresolved)
    applied = {str(row.get("key")) for row in results if row.get("status") == "applied"}
    skipped = {
        str(row.get("key")) for row in results
        if row.get("status") == "skipped" and row.get("key")
    } - applied if op == "add" else set()
    skipped_keys = [key for key in confirmed if key in skipped]
    return build_op_result(
        ok=True,
        count=int(cnt),
        confirmed_keys=[key for key in confirmed if key not in skipped],
        unresolved_keys=_unresolved_keys(unresolved, key_of),
        unresolved=unresolved,
        results=results,
        **({"skipped_keys": skipped_keys, "skipped": len(skipped_keys)} if feature == "progress" and op == "add" else {}),
    )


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

try:  # type: ignore[name-defined]
    ctx  # type: ignore[misc]
except Exception:
    ctx = None  # type: ignore[assignment]

__VERSION__ = "3.1"
os.environ.setdefault("CW_EMBY_UA", http_user_agent("Emby", override_env="CW_EMBY_UA"))
__all__ = ["get_manifest", "EMBYModule", "OPS"]

_DEF_UA = os.environ.get("CW_EMBY_UA") or os.environ.get("CW_UA") or http_user_agent("Emby", override_env="CW_EMBY_UA")


def _pick_instance_id(provider: str, cfg: Mapping[str, Any] | None = None) -> str:
    explicit_instance = (cfg or {}).get("_cw_provider_instance")
    if explicit_instance is not None:
        return normalize_instance_id(explicit_instance)
    prov = str(provider or "").upper().strip()
    for k in ("CW_SNAPSHOT_INSTANCE", "CW_INSTANCE_ID", "CW_PROFILE", "CW_PROVIDER_INSTANCE", "CW_INSTANCE"):
        v = (os.environ.get(k) or "").strip()
        if v:
            return normalize_instance_id(v)
    if (os.environ.get("CW_PAIR_SRC") or "").upper().strip() == prov:
        v = (os.environ.get("CW_PAIR_SRC_INSTANCE") or os.environ.get("CW_SRC_INSTANCE") or "").strip()
        if v:
            return normalize_instance_id(v)
    if (os.environ.get("CW_PAIR_DST") or "").upper().strip() == prov:
        v = (os.environ.get("CW_PAIR_DST_INSTANCE") or os.environ.get("CW_DST_INSTANCE") or "").strip()
        if v:
            return normalize_instance_id(v)
    v = (os.environ.get("CW_PAIR_INSTANCE") or "").strip()
    return normalize_instance_id(v)

def _merge_instance_block(raw: Any, inst: str) -> dict[str, Any]:
    base = dict(raw or {}) if isinstance(raw, Mapping) else {}
    if is_sync_user_instance(inst):
        return resolve_sync_user_block(base, inst)
    if inst == "default":
        base.pop("instances", None)
        return base
    insts = base.get("instances")
    if isinstance(insts, Mapping) and isinstance(insts.get(inst), Mapping):
        merged = dict(base)
        merged.update(dict(insts.get(inst) or {}))
        merged.pop("instances", None)
        return merged
    base.pop("instances", None)
    return base



def _dbg(msg: str, **fields: Any) -> None:
    cw_log("EMBY", "core", "debug", msg, **fields)


def _info(msg: str, **fields: Any) -> None:
    cw_log("EMBY", "core", "info", msg, **fields)


def _warn(msg: str, **fields: Any) -> None:
    cw_log("EMBY", "core", "warn", msg, **fields)


def _error(msg: str, **fields: Any) -> None:
    cw_log("EMBY", "core", "error", msg, **fields)
    
def _health(status: str, ok: bool, latency_ms: int) -> None:
    cw_log("EMBY", "health", "info", "health", latency_ms=latency_ms, ok=ok, status=status)


_FEATURES: dict[str, Any] = {
    "watchlist": feat_watchlist,
    "history": feat_history,
    "ratings": feat_ratings,
    "progress": feat_progress,
    "collection": feat_collection,
}

_HISTORY_CAPABILITIES: dict[str, Any] = {
    "index_semantics": "present",
    "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
    "observed_deletes": True,
    "aggregated": True,
    "event_history": False,
    "rewatches": {"read": False, "write": False, "account_gate": False},
}

_PLAYLIST_CAPABILITIES: dict[str, Any] = {
    "read": True,
    "create": True,
    "create_endpoint_types": ["playlist", "collection", "tag"],
    "rename": True,
    "delete": True,
    "add": True,
    "remove": True,
    "reorder": True,
    "smart": False,
    "smart_writable": False,
    "media_types": ["movie", "show", "episode"],
    "endpoint_types": ["playlist", "collection", "tag"],
    "ordered_endpoint_types": ["playlist"],
    "unordered_endpoint_types": ["collection", "tag"],
}

_PROGRESS_CAPABILITIES: dict[str, Any] = {
    "index_semantics": "present",
    "observed_deletes": True,
    "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
    "upsert": True,
    "remove": True,
    "requires_duration": True,
    "completion_policy": {
        "progress_write": {
            "mode": "server_configurable",
            "setting": "LibraryOptions.MaxResumePct",
        },
    },
}

_COLLECTION_CAPABILITIES: dict[str, Any] = {
    "index_semantics": "present",
    "observed_deletes": True,
    "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
    "read": True,
    "write": False,
    "add": False,
    "remove": False,
    "source_only": True,
}

_HEALTH_SHADOW_NAME = "emby.health.shadow.json"


def _present_flags() -> dict[str, bool]:
    return {k: bool(v) for k, v in _FEATURES.items()}


def _save_health_shadow(payload: Mapping[str, Any]) -> None:
    if _emby_pair_scope() is None or _emby_capture_mode():
        return
    try:
        path = _emby_state_file(_HEALTH_SHADOW_NAME)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "EMBY",
        "label": "Emby",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": {
            "watchlist": True,
            "history": True,
            "ratings": False,
            "playlists": feat_playlists is not None,
            "progress": True,
            "collection": feat_collection is not None,
        },
        "requires": ["requests"],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": False,
            "index_semantics": "present",
            "history": _HISTORY_CAPABILITIES,
            "ratings": {
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": False,
            },
            "progress": _PROGRESS_CAPABILITIES,
            "collection": _COLLECTION_CAPABILITIES,
            "playlists": _PLAYLIST_CAPABILITIES,
            "library_presence": {"features": ["history", "progress", "watchlist"]},
        },
    }


@dataclass
class EMBYConfig:
    server: str
    access_token: str
    user_id: str
    device_id: str = "crosswatch"
    verify_ssl: bool = True
    timeout: float = 15.0
    max_retries: int = 3
    strict_id_matching: bool = False
    watchlist_mode: str = "favorites"
    watchlist_playlist_name: str = "Watchlist"
    watchlist_query_limit: int = 25
    watchlist_write_delay_ms: int = 0
    watchlist_guid_priority: list[str] | None = None
    history_query_limit: int = 25
    history_write_delay_ms: int = 0
    history_guid_priority: list[str] | None = None
    history_force_overwrite: bool = False
    history_backdate: bool = False
    history_backdate_tolerance_s: int = 300
    history_libraries: list[str] | None = None
    progress_libraries: list[str] | None = None
    ratings_libraries: list[str] | None = None
    collection_libraries: list[str] | None = None
    collection_media_info: bool = False
    progress_replay_enabled: bool = False
    progress_timestamp_tolerance_seconds: int = 30


class EMBYClient:
    BASE_PATH_PING = "/System/Ping"
    BASE_PATH_INFO = "/System/Info"
    BASE_PATH_USER = "/Users/{user_id}"

    def __init__(self, cfg: EMBYConfig):
        if not cfg.server or not cfg.access_token or not cfg.user_id:
            raise RuntimeError("Emby config requires server, access_token, user_id")
        self.cfg = cfg
        self.base = cfg.server.rstrip("/")
        self.session = build_session("EMBY", ctx, feature_label=label_emby)
        self.session.verify = bool(cfg.verify_ssl)
        auth_val = (
            f'MediaBrowser Client="CrossWatch", Device="CrossWatch", '
            f'DeviceId="{cfg.device_id}", Version="{app_version()}", Token="{cfg.access_token}"'
        )
        self.session.headers.update(
            {
                "Accept": "application/json",
                "User-Agent": _DEF_UA,
                "Authorization": auth_val,
                "X-Emby-Authorization": auth_val,
                "X-MediaBrowser-Token": cfg.access_token,
            }
        )

    def _url(self, path: str) -> str:
        return self.base + (path if path.startswith("/") else ("/" + path))

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
    ) -> requests.Response:
        return request_with_retries(
            self.session,
            method,
            self._url(path),
            params=params or {},
            json=json,
            timeout=self.cfg.timeout,
            max_retries=self.cfg.max_retries,
            verify=self.cfg.verify_ssl,
        )

    def get(self, path: str, *, params: dict[str, Any] | None = None) -> requests.Response:
        return self._request("GET", path, params=params)

    def post(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
    ) -> requests.Response:
        return self._request("POST", path, params=params, json=json)

    def delete(self, path: str, *, params: dict[str, Any] | None = None) -> requests.Response:
        return self._request("DELETE", path, params=params)

    def ping(self) -> requests.Response:
        return self.get(self.BASE_PATH_PING)

    def system_info(self) -> requests.Response:
        return self.get(self.BASE_PATH_INFO)

    def user_probe(self) -> requests.Response:
        path = self.BASE_PATH_USER.format(user_id=self.cfg.user_id)
        return self.get(path)


class EMBYModule:
    def __init__(self, cfg: Mapping[str, Any]):
        self.path_matching = coerce_bool(cfg.get("_cw_path_matching", False))
        inst = _pick_instance_id("EMBY", cfg)
        self.instance_id = inst
        em = _merge_instance_block((cfg or {}).get("emby") or {}, inst)
        auth = _merge_instance_block(dict((cfg or {}).get("auth") or {}).get("emby") or {}, inst)
        em.setdefault("server", auth.get("server"))
        em.setdefault("access_token", auth.get("access_token"))
        em.setdefault("user_id", auth.get("user_id"))

        wl = dict(em.get("watchlist") or {})
        wl_mode = str(wl.get("mode") or "favorites").strip().lower()
        wl_pname = (wl.get("playlist_name") or "Watchlist").strip() or "Watchlist"
        wl_qlim = int(wl.get("watchlist_query_limit", 25) or 25)
        wl_wdel = int(wl.get("watchlist_write_delay_ms", 0) or 0)
        wl_gprio = wl.get("watchlist_guid_priority") or [
            "tmdb",
            "imdb",
            "tvdb",
            "agent:themoviedb:en",
            "agent:themoviedb",
            "agent:imdb",
        ]

        hi = dict(em.get("history") or {})
        hi_qlim = int(hi.get("history_query_limit", 25) or 25)
        hi_wdel = int(hi.get("history_write_delay_ms", 0) or 0)
        hi_gprio = hi.get("history_guid_priority") or wl_gprio
        pr = dict(em.get("progress") or {})
        ra = dict(em.get("ratings") or {})
        co = dict(em.get("collection") or {})

        def _list_str(v: Any) -> list[str] | None:
            if not v:
                return None
            rows = [str(x).strip() for x in v if str(x).strip()]
            return rows or None

        def _b(v: Any) -> bool:
            if isinstance(v, bool):
                return v
            if isinstance(v, (int, float)):
                return v != 0
            if isinstance(v, str):
                return v.strip().lower() in ("1", "true", "yes", "y", "on")
            return False

        def _i(v: Any, d: int) -> int:
            try:
                return int(v)
            except Exception:
                return int(d)

        force_overwrite = _b(em.get("history_force_overwrite", False) or hi.get("force_overwrite", False))
        backdate = _b(em.get("history_backdate", False) or hi.get("backdate", False))
        bd_tolerance = _i(
            hi.get("backdate_tolerance_s", em.get("history_backdate_tolerance_s", 300)),
            300,
        )

        self.cfg = EMBYConfig(
            server=str(em.get("server") or "").strip(),
            access_token=str(em.get("access_token") or "").strip(),
            user_id=str(em.get("user_id") or "").strip(),
            device_id=str(em.get("device_id") or "crosswatch"),
            verify_ssl=coerce_bool(em.get("verify_ssl", True), True),
            timeout=float((cfg or {}).get("timeout", em.get("timeout", 15.0))),
            max_retries=int((cfg or {}).get("max_retries", em.get("max_retries", 3))),
            strict_id_matching=coerce_bool(em.get("strict_id_matching", False)),
            watchlist_mode=wl_mode,
            watchlist_playlist_name=wl_pname,
            watchlist_query_limit=wl_qlim,
            watchlist_write_delay_ms=wl_wdel,
            watchlist_guid_priority=list(wl_gprio),
            history_query_limit=hi_qlim,
            history_write_delay_ms=hi_wdel,
            history_guid_priority=list(hi_gprio),
            history_libraries=_list_str(hi.get("libraries")),
            progress_libraries=_list_str(pr.get("libraries")),
            ratings_libraries=_list_str(ra.get("libraries")),
            collection_libraries=_list_str(co.get("libraries")),
            collection_media_info=coerce_bool(co.get("media_info", False)),
            progress_replay_enabled=coerce_bool(pr.get("replay_enabled", em.get("progress_replay_enabled", False))),
            progress_timestamp_tolerance_seconds=_i(pr.get("timestamp_tolerance_seconds", em.get("progress_clock_drift_seconds", 30)), 30),
            history_force_overwrite=force_overwrite,
            history_backdate=backdate,
            history_backdate_tolerance_s=bd_tolerance,
        )
        self.client = EMBYClient(self.cfg)

        def _mk_prog(feature: str):
            try:
                return make_snapshot_progress(ctx, dst="EMBY", feature=feature)
            except Exception:
                class _Noop:
                    def tick(self, *args: Any, **kwargs: Any) -> None:
                        pass

                    def done(self, *args: Any, **kwargs: Any) -> None:
                        pass

                return _Noop()

        self.progress_factory: Callable[[str], Any] = _mk_prog

    @staticmethod
    def normalize(obj: Any) -> dict[str, Any]:
        return emby_normalize(obj)

    @staticmethod
    def key_of(obj: Any) -> str:
        return emby_key_of(obj)

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    @staticmethod
    def supported_features() -> dict[str, bool]:
        toggles = {"watchlist": True, "history": True, "ratings": False, "playlists": feat_playlists is not None, "progress": True, "collection": feat_collection is not None}
        present = _present_flags()
        out = {k: bool(toggles.get(k, False) and present.get(k, False)) for k in toggles.keys()}
        out["playlists"] = bool(feat_playlists is not None)
        return out

    def _is_enabled(self, feature: str) -> bool:
        return bool(self.supported_features().get(feature, False))

    def health(self) -> Mapping[str, Any]:
        enabled = self.supported_features()
        need_any = any(enabled.values())
        start = time.perf_counter()

        if not need_any:
            latency_ms = int((time.perf_counter() - start) * 1000)
            details: dict[str, Any] = {
                "server_ok": False,
                "auth_ok": False,
                "server": {"product": None, "version": None},
                "disabled": [k for k, v in enabled.items() if not v],
            }
            features = {k: False for k in ("watchlist", "history", "ratings", "playlists", "progress", "collection")}
            api = {
                "ping": {"status": None},
                "info": {"status": None},
                "user": {"status": None},
            }
            return {
                "ok": True,
                "status": "ok",
                "latency_ms": latency_ms,
                "features": features,
                "details": details,
                "api": api,
            }

        retry_after: int | None = None
        rate: dict[str, int | None] = {"limit": None, "remaining": None, "reset": None}

        try:
            ru = self.client.user_probe()
            user_code = ru.status_code
            user_ok = bool(ru.ok)
            ra = ru.headers.get("Retry-After")
            if ra:
                try:
                    retry_after = int(ra)
                except Exception:
                    pass
            rate = parse_rate_limit(ru.headers)
        except Exception:
            ru = None
            user_code = None
            user_ok = False

        latency_ms = int((time.perf_counter() - start) * 1000)

        server_ok = bool(user_ok and user_code is not None and user_code < 500)
        auth_ok = bool(user_ok and user_code == 200)
        product = "Emby Server"
        version = None

        base_ready = bool(server_ok and auth_ok)
        features = {
            "watchlist": base_ready if enabled.get("watchlist") else False,
            "history": base_ready if enabled.get("history") else False,
            "ratings": base_ready if enabled.get("ratings") else False,
            "playlists": base_ready if enabled.get("playlists") else False,
            "progress": base_ready if enabled.get("progress") else False,
            "collection": base_ready if enabled.get("collection") else False,
        }

        checks: list[bool] = [features[k] for k, on in enabled.items() if on]
        if checks and all(checks):
            status = "ok"
        elif checks and any(checks):
            status = "degraded"
        else:
            status = "auth_failed" if (user_code in (401, 403)) else "down"

        ok = status in ("ok", "degraded")

        reasons: list[str] = []
        if not server_ok:
            if user_code and user_code >= 500:
                reasons.append(f"user:http:{user_code}")
            else:
                reasons.append("server_unreachable")
        if not auth_ok:
            if user_code in (401, 403):
                reasons.append("user:unauthorized")
            elif user_code and user_code < 500:
                reasons.append(f"user:http:{user_code}")
            else:
                reasons.append("user:unreachable")

        details: dict[str, Any] = {
            "server_ok": server_ok,
            "auth_ok": auth_ok,
            "server": {"product": product, "version": version},
        }
        disabled = [k for k, v in enabled.items() if not v]
        if disabled:
            details["disabled"] = disabled
        if reasons:
            details["reason"] = "; ".join(reasons)

        api = {
            "user": {
                "status": user_code,
                "retry_after": retry_after,
                "rate": rate,
            }
        }

        try:
            _save_health_shadow(
                {
                    "ts": int(time.time()),
                    "status": status,
                    "api": api,
                    "server_ok": server_ok,
                    "auth_ok": auth_ok,
                    "disabled": disabled,
                }
            )
        except Exception:
            pass

        _health(status, ok, latency_ms)


        return {
            "ok": ok,
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details if details else None,
            "api": api,
        }

    def feature_names(self) -> tuple[str, ...]:
        enabled = self.supported_features()
        return tuple(k for k, v in enabled.items() if v)

    def build_index(self, feature: str, **kwargs: Any) -> Mapping[str, dict[str, Any]]:
        f = (feature or "watchlist").lower()
        if not self._is_enabled(f):
            _info("index_skipped", sync_feature=f, reason="feature_disabled")
            return {}
        mod = _FEATURES.get(f)
        if not mod:
            return {}
        return enrich_snapshot(self, mod.build_index(self, **kwargs), "EMBY", feature)

    def read_titles(self, feature: str, items: Iterable[Mapping[str, Any]]) -> Mapping[str, dict[str, Any]] | None:
        mod = _FEATURES.get("history")
        if (feature or "").lower() != "history" or not mod or not self._is_enabled("history"):
            return None
        item_ids = mod.title_item_ids(self, list(items))
        if item_ids is None:
            return None
        return enrich_snapshot(self, mod.build_index(self, item_ids=item_ids), "EMBY", feature)

    def _dry_result(self, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        lst = list(items)
        return {"ok": True, "count": len(lst), "dry_run": True}

    def add(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> Mapping[str, Any]:
        f = (feature or "watchlist").lower()
        if not self._is_enabled(f):
            _info("write_skipped", op="add", sync_feature=f, reason="feature_disabled")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return self._dry_result(items)
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        mod = _FEATURES.get(f)
        if not mod:
            return {
                "ok": False,
                "count": 0,
                "unresolved": [],
                "error": f"unknown_feature:{feature}",
            }
        try:
            setattr(self, "_history_write_meta", None)
        except Exception:
            pass
        cnt, unresolved = mod.add(self, lst)
        return _finalize_result(self, self.key_of, f, lst, cnt, unresolved)
    def remove(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> Mapping[str, Any]:
        f = (feature or "watchlist").lower()
        if not self._is_enabled(f):
            _info("write_skipped", op="remove", sync_feature=f, reason="feature_disabled")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return self._dry_result(items)
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        mod = _FEATURES.get(f)
        if not mod:
            return {
                "ok": False,
                "count": 0,
                "unresolved": [],
                "error": f"unknown_feature:{feature}",
            }
        try:
            setattr(self, "_history_write_meta", None)
        except Exception:
            pass
        cnt, unresolved = mod.remove(self, lst)
        return _finalize_result(self, self.key_of, f, lst, cnt, unresolved, op="remove")

    def library_presence(self, feature: str, items: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        from .emby import _presence

        rows = list(items)
        feature = (feature or "history").lower()
        results = _presence.presence(self, rows, feature=feature)
        return path_presence(self, rows, results, "EMBY", feature)

class _EmbyOPS:
    def name(self) -> str:
        return "EMBY"

    def label(self) -> str:
        return "Emby"

    def features(self) -> Mapping[str, bool]:
        return EMBYModule.supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return {
            "bidirectional": True,
            "provides_ids": False,
            "index_semantics": "present",
            "history": _HISTORY_CAPABILITIES,
            "ratings": {
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": False,
            },
            "progress": _PROGRESS_CAPABILITIES,
            "collection": _COLLECTION_CAPABILITIES,
            "playlists": _PLAYLIST_CAPABILITIES,
            "library_presence": {"features": ["history", "progress", "watchlist"]},
        }

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        c = cfg or {}
        em = c.get("emby") or {}
        au = (c.get("auth") or {}).get("emby") or {}
        server = (em.get("server") or au.get("server") or "").strip()
        token = (em.get("access_token") or au.get("access_token") or "").strip()
        user_id = (em.get("user_id") or au.get("user_id") or "").strip()
        return bool(server and token and user_id)

    def _adapter(self, cfg: Mapping[str, Any]) -> EMBYModule:
        return EMBYModule(cfg)

    def build_index(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
    ) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

    def read_titles(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> Mapping[str, dict[str, Any]] | None:
        if (feature or "").lower() != "history":
            return None
        return self._adapter(cfg).read_titles(feature, items)

    def add(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> Mapping[str, Any]:
        return self._adapter(cfg).add(feature, items, dry_run=dry_run)

    def remove(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> Mapping[str, Any]:
        return self._adapter(cfg).remove(feature, items, dry_run=dry_run)

    def library_presence(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
    ) -> list[dict[str, Any]]:
        return self._adapter(cfg).library_presence(feature, items)

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._adapter(cfg).health()

    def _pl(self) -> Any:
        if feat_playlists is None:
            raise RuntimeError("Emby playlists feature is unavailable")
        return feat_playlists

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None):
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

    def create_playlist(
        self,
        cfg: Mapping[str, Any],
        name: str,
        *,
        media_type: str | None = None,
        items: Iterable[Mapping[str, Any]] | None = None,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        return self._pl().create(
            self._playlist_adapter(cfg, instance),
            name,
            media_type=media_type,
            items=list(items or []),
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

OPS = _EmbyOPS()
