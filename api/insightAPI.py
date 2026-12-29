# /api/insightAPI.py
# CrossWatch - Insights API for multiple services
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from api.view_cache import background_view

import datetime as _dt
import json
import re
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from cw_platform.memory_release import register_cache
from cw_platform.modules_registry import provider_names, sync_provider_names
from cw_platform.provider_instances import (
    ensure_instance_block,
    get_provider_block,
    instances_for_user_profile,
    list_instance_ids,
    normalize_instance_id,
    provider_display_key,
    sanitize_instance_label,
)
from cw_platform.config_base import CONFIG
from cw_platform.tracker_store import TrackerStore, tracker_context

_SHADOW_CACHE_LOCK = threading.Lock()
_SHADOW_CACHE: dict[str, tuple[tuple[int, int], dict[str, Any] | None]] = {}
_SHADOW_CACHE_MAX = 64


def _load_shadow_state(path: Path) -> dict[str, Any] | None:
    try:
        stat = path.stat()
        signature = (stat.st_mtime_ns, stat.st_size)
    except Exception:
        return None

    key = str(path)
    with _SHADOW_CACHE_LOCK:
        cached = _SHADOW_CACHE.get(key)
        if cached is not None and cached[0] == signature:
            return cached[1]

    try:
        parsed = json.loads(path.read_text(encoding="utf-8") or "{}")
    except Exception:
        parsed = None
    if not isinstance(parsed, dict):
        parsed = None

    with _SHADOW_CACHE_LOCK:
        if len(_SHADOW_CACHE) >= _SHADOW_CACHE_MAX:
            _SHADOW_CACHE.clear()
        _SHADOW_CACHE[key] = (signature, parsed)
    return parsed


def _env() -> tuple[
    Any | None,
    Callable[[], dict[str, Any]],
    Callable[[dict[str, Any]], None],
    Callable[..., Any],
]:
    try:
        import crosswatch as CW
        from cw_platform.config_base import load_config as _load_cfg, save_config as _save_cfg
        from .metaAPI import get_runtime as _get_runtime
        return CW, _load_cfg, _save_cfg, _get_runtime
    except Exception:
        return None, (lambda: {}), (lambda _cfg: None), (lambda *a, **k: None)


def _load_state_features(features: set[str] | list[str] | tuple[str, ...], include_sync_users: bool = True) -> dict[str, Any]:
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.orchestrator._state_store import StateStore

        state = StateStore(CONFIG).load_state_features(features, include_sync_users=include_sync_users)
        return state if isinstance(state, dict) else {}
    except Exception:
        from services.view_cache import STRICT_READ
        if STRICT_READ.get():
            raise
        return {}


_DERIVED_LOCK = threading.RLock()
_DERIVED_CACHE: "OrderedDict[Any, Any]" = OrderedDict()
_DERIVED_CACHE_MAX = 6
_REAL_LOAD_STATE_FEATURES = _load_state_features


def _state_fingerprint(features: set[str] | list[str] | tuple[str, ...]) -> Any:
    if _load_state_features is not _REAL_LOAD_STATE_FEATURES:
        return None
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.local_db import state as sqlite_state

        return sqlite_state.fingerprint(CONFIG, features)
    except Exception:
        return None


def _state_provider_names(features: set[str] | list[str] | tuple[str, ...]) -> list[str]:
    if _load_state_features is not _REAL_LOAD_STATE_FEATURES:
        return list((_load_state_features(features) or {}).get("providers") or {})
    try:
        from cw_platform.config_base import CONFIG
        from cw_platform.local_db import state as sqlite_state

        return sqlite_state.provider_names(CONFIG, features)
    except Exception:
        return []


def _provider_instances(
    features: set[str] | list[str] | tuple[str, ...],
    state_getter: Callable[[], dict[str, Any]],
) -> dict[str, list[str]]:
    wanted = {str(f or "").strip().lower() for f in features or [] if str(f or "").strip()}
    out: dict[str, list[str]] = {}
    if _load_state_features is _REAL_LOAD_STATE_FEATURES:
        try:
            from cw_platform.config_base import CONFIG
            from cw_platform.local_db import state as sqlite_state

            for row in sqlite_state.feature_inventory(CONFIG):
                if wanted and str(row.get("feature") or "").lower() not in wanted:
                    continue
                key = str(row.get("provider") or "").strip().lower()
                if not key:
                    continue
                insts = out.setdefault(key, ["default"])
                iid = str(row.get("instance") or "").strip()
                if iid and iid != "default" and iid not in insts:
                    insts.append(iid)
            return out
        except Exception:
            out = {}
    for provider, pdata in ((state_getter() or {}).get("providers") or {}).items():
        key = str(provider or "").strip().lower()
        if not key:
            continue
        insts = ["default"]
        inst_block = (pdata or {}).get("instances") if isinstance(pdata, dict) else None
        if isinstance(inst_block, dict):
            for iid in inst_block.keys():
                sid = str(iid or "").strip()
                if sid and sid not in insts:
                    insts.append(sid)
        out[key] = insts
    return out


def _lru_get(cache: "OrderedDict[Any, Any]", key: Any) -> Any:
    if key is None:
        return None
    with _DERIVED_LOCK:
        if key not in cache:
            return None
        cache.move_to_end(key)
        return cache[key]


def _lru_put(cache: "OrderedDict[Any, Any]", limit: int, key: Any, value: Any) -> None:
    if key is None:
        return
    with _DERIVED_LOCK:
        for stale in [k for k in cache if isinstance(k, tuple) and isinstance(key, tuple) and k[1:] == key[1:]]:
            cache.pop(stale, None)
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > limit:
            cache.popitem(last=False)


def _clear_insight_caches() -> None:
    with _DERIVED_LOCK:
        _DERIVED_CACHE.clear()
    with _SHADOW_CACHE_LOCK:
        _SHADOW_CACHE.clear()


register_cache("insights", _clear_insight_caches)


def _derived_cache_get(key: Any) -> Any:
    return _lru_get(_DERIVED_CACHE, key)


def _derived_cache_put(key: Any, value: Any) -> None:
    _lru_put(_DERIVED_CACHE, _DERIVED_CACHE_MAX, key, value)


_AUTH_KEYS = {
    "plex": ("account_token", "token", "access_token"),
    "emby": ("access_token", "api_key", "token"),
    "jellyfin": ("access_token", "api_key", "token"),
    "trakt": ("access_token", "refresh_token"),
    "simkl": ("access_token", "refresh_token"),
    "wetrakr": ("access_token", "refresh_token"),
    "anilist": ("access_token", "token"),
    "mdblist": ("api_key", "access_token"),
    "publicmetadb": ("api_key",),
    "nuvio": ("access_token", "refresh_token", "profile_id"),
}


def _txt(v: Any) -> str:
    return str(v or "").strip()


def _dict(v: Any) -> dict[str, Any]:
    return v if isinstance(v, dict) else {}


def _has(block: Any, *keys: str) -> bool:
    return any(_txt(_dict(block).get(k)) for k in keys)


def _uniq(values: list[Any]) -> list[str]:
    return list(dict.fromkeys(x for x in (_txt(v).lower() for v in values) if x))


def _positive_epoch(v: Any) -> int | None:
    try:
        n = int(v or 0)
    except Exception:
        return None
    return n if n > 0 else None


def _settings_auth_summary(cfg: dict[str, Any]) -> dict[str, Any]:
    def configured(provider: str, block: Any) -> bool:
        if provider == "tmdb":
            b = _dict(block)
            return _has(b, "api_key") and bool(_txt(b.get("session_id") or b.get("session")))
        if provider == "tautulli":
            tb = _dict(block) or _dict(cfg.get("tautulli")) or _dict(_dict(cfg.get("auth")).get("tautulli"))
            return bool(_txt(tb.get("server_url") or tb.get("server")))
        if provider == "fetcher":
            return bool(_dict(block).get("browsers"))
        if provider == "tracearr":
            b = _dict(block)
            return bool(_txt(b.get("server_url") or b.get("server"))) and _has(b, "api_key")
        if provider == "nuvio":
            b = _dict(block)
            return bool(_txt(b.get("profile_id"))) and _has(b, "access_token", "refresh_token")
        if provider == "silo":
            b = _dict(block)
            return bool(_txt(b.get("server_url")) and _txt(b.get("profile_id"))) and _has(b, "access_token", "refresh_token")
        if provider == "tofa":
            b = _dict(block)
            return bool(_txt(b.get("server_url")) and _txt(b.get("server_id")) and _txt(b.get("profile_id"))) and _has(b, "access_token", "refresh_token")
        return _has(block, *_AUTH_KEYS.get(provider, ("access_token", "api_key", "token")))

    profiles: list[dict[str, Any]] = []
    for provider in provider_names(upper=False):
        base = _dict(cfg.get(provider))
        instances = _dict(base.get("instances"))
        blocks = [base, *instances.values()]
        count = sum(1 for block in blocks if configured(provider, block))
        if not count and provider == "tmdb":
            count = 1 if configured(provider, _dict(cfg.get("tmdb_sync")) or _dict(_dict(cfg.get("auth")).get("tmdb_sync"))) else 0
        if count:
            profiles.append({"provider": provider, "count": count})
    return {"configured": len(profiles), "profiles": profiles}


def _settings_pairs_summary(cfg: dict[str, Any]) -> dict[str, Any]:
    items = cfg.get("pairs") if isinstance(cfg.get("pairs"), list) else cfg.get("connections")
    items = items if isinstance(items, list) else []
    enabled = sum(1 for item in items if not isinstance(item, dict) or item.get("enabled") is not False)
    return {"count": len(items), "total": len(items), "enabled": enabled, "active": enabled, "disabled": max(0, len(items) - enabled)}


def _settings_metadata_summary(cfg: dict[str, Any]) -> dict[str, Any]:
    try:
        from .metaAPI import metadata_providers_manifests

        providers = [p for p in metadata_providers_manifests() if isinstance(p, dict)]
    except Exception:
        providers = []
    tmdb_cfg = _dict(cfg.get("tmdb"))
    metadata_cfg = _dict(cfg.get("metadata"))
    has_tmdb = bool(_txt(tmdb_cfg.get("api_key") or metadata_cfg.get("tmdb_api_key")))
    configured = sum(
        1 for p in providers
        if (p.get("enabled") is not False or ("tmdb" in _txt(p.get("id") or p.get("name")).lower() and has_tmdb))
        and (p.get("ready") is True or p.get("ok") or ("tmdb" in _txt(p.get("id") or p.get("name")).lower() and has_tmdb))
    )
    if has_tmdb and not any("tmdb" in _txt(p.get("id") or p.get("name")).lower() for p in providers):
        configured += 1
    detected = len(providers) or (1 if has_tmdb else 0)
    return {"detected": detected, "configured": configured or (1 if has_tmdb and not providers else 0), "tmdb": has_tmdb}


def _settings_scheduling_summary(cfg: dict[str, Any]) -> dict[str, Any]:
    scfg = _dict(cfg.get("scheduling"))
    st: dict[str, Any] = {}
    try:
        from .schedulingAPI import _env as _sched_env

        _, _, scheduler, hint, *_ = _sched_env()
        st = scheduler.status() if scheduler is not None and hasattr(scheduler, "status") else {}
        st = st if isinstance(st, dict) else {}
        if isinstance(hint, dict) and not _positive_epoch(st.get("next_run_at")):
            st["next_run_at"] = _positive_epoch(hint.get("next_run_at")) or 0
    except Exception:
        pass
    scfg = _dict(st.get("config")) or scfg
    adv = _dict(scfg.get("advanced"))
    rules = adv.get("event_rules") or adv.get("eventRules") or []
    jobs = adv.get("capture_jobs") or adv.get("captureJobs") or []
    next_run = _positive_epoch(st.get("next_run_at") or st.get("next_run") or scfg.get("next_run_at") or scfg.get("next_run"))
    return {
        "enabled": bool(scfg.get("enabled") or adv.get("enabled")),
        "advanced": bool(adv.get("enabled")),
        "running": bool(st.get("running")),
        "nextRun": next_run,
        "next_run_at": next_run or 0,
        "eventTriggers": sum(
            1 for r in rules
            if isinstance(r, dict) and r.get("active") is not False
            and _txt(_dict(r.get("action")).get("kind") or "sync_pair") == "sync_pair"
            and _txt(_dict(r.get("action")).get("pair_id") or _dict(r.get("action")).get("pairId") or r.get("pair_id"))
            and _txt(_dict(r.get("filters")).get("route_id") or _dict(r.get("filters")).get("routeId"))
        ),
        "captureSchedules": sum(
            1 for j in jobs
            if isinstance(j, dict) and j.get("active") is not False
            and _txt(j.get("provider")) and _txt(j.get("feature")) and _txt(j.get("at"))
        ),
    }


def _settings_scrobbler_summary(cfg: dict[str, Any], request: Request) -> dict[str, Any]:
    sc = _dict(cfg.get("scrobble"))
    enabled = bool(sc.get("enabled"))
    mode = _txt(sc.get("mode") or "webhook").lower()
    raw_sources = _dict(sc.get("sources"))
    sources = {
        "webhook": bool(raw_sources.get("webhook")) if raw_sources else mode == "webhook",
        "watcher": bool(raw_sources.get("watcher", raw_sources.get("watch"))) if raw_sources else mode == "watch",
    }
    watch = _dict(sc.get("watch"))
    routes = watch.get("routes")
    out = {
        "enabled": enabled,
        "mode": mode if enabled else "",
        "sources": sources,
        "watcher": {"alive": False},
        "providers": _uniq([r.get("provider") for r in routes if isinstance(r, dict)]) if enabled and isinstance(routes, list) else [],
        "sinks": _uniq([r.get("sink") for r in routes if isinstance(r, dict)]) if enabled and isinstance(routes, list) else [],
    }
    if enabled and sources["watcher"]:
        try:
            from .scrobbleAPI import debug_watch_status

            st = debug_watch_status(request)
            st = st if isinstance(st, dict) else {}
            out["watcher"] = {"alive": bool(st.get("alive"))}
            out["providers"] = _uniq([g.get("provider") for g in st.get("groups", []) if isinstance(g, dict)]) or out["providers"]
            out["sinks"] = _uniq(st.get("sinks", [])) or out["sinks"]
        except Exception:
            pass
    return out


def _settings_last_sync_at() -> int:
    try:
        from cw_platform.event_archive.db import get_conn

        conn = get_conn()
        if conn is None:
            return 0
        row = conn.execute(
            "SELECT MAX(finished_at) FROM sync_runs WHERE status='done' AND COALESCE(errors,0)=0 AND COALESCE(dry_run,0)=0"
        ).fetchone()
        return int(row[0] or 0) if row else 0
    except Exception:
        return 0


def _title_activity(cfg: dict[str, Any], wanted: dict[str, set[str]], tz_minutes: Any, day: Any) -> dict[str, Any]:
    from cw_platform.event_archive.stats import title_activity

    try:
        offset = max(-14 * 3600, min(14 * 3600, int(tz_minutes or 0) * 60))
        now = int(time.time())
        local_day = int(day or 0)
        anchor = local_day * 86400 - offset + 43200 if abs(local_day - (now + offset) // 86400) <= 1 else now
        routes = None if not wanted else [f"{provider}/{inst}" for provider, insts in wanted.items() for inst in insts]
        out = title_activity(tz_offset=offset, routes=routes, now=anchor)
    except Exception:
        return {"available": False}
    out["art"] = bool(str(_dict(cfg.get("tmdb")).get("api_key") or "").strip())
    return out


def register_insights(app: FastAPI) -> None:
    @app.get("/api/settings/overview", tags=["settings"])
    def api_settings_overview(request: Request) -> JSONResponse:
        _, load_config, _, _ = _env()
        try:
            cfg = load_config() or {}
        except Exception:
            cfg = {}
        auth = _settings_auth_summary(cfg)
        pairs = _settings_pairs_summary(cfg)
        metadata = _settings_metadata_summary(cfg)
        scheduling = _settings_scheduling_summary(cfg)
        scrobbler = _settings_scrobbler_summary(cfg, request)
        last_sync_at = _settings_last_sync_at()
        payload = {
            "ok": True,
            "auth": auth,
            "pairs": pairs,
            "metadata": metadata,
            "scheduling": scheduling,
            "scrobbler": scrobbler,
            "last_sync_at": last_sync_at,
        }
        return JSONResponse(payload, headers={"Cache-Control": "no-store"})

    @app.post("/api/crosswatch/select-snapshot", tags=["insight"])
    def api_select_snapshot(
        feature: str = Query(..., pattern="^(watchlist|history|ratings|progress|collection)$"),
        snapshot: str = Query(...),
        provider_instance: str = Query("default"),
    ) -> dict[str, Any]:
        _, load_config, save_config, _ = _env()
        try:
            cfg = load_config() or {}
        except Exception:
            cfg = {}

        inst = normalize_instance_id(provider_instance)
        key = f"restore_{feature}"
        block = ensure_instance_block(cfg, "crosswatch", inst)
        block[key] = snapshot

        try:
            save_config(cfg)
        except Exception:
            return {"ok": False, "error": "save_config_failed"}

        return {"ok": True, "feature": feature, "snapshot": snapshot, "provider_instance": inst}

    @app.get("/api/insights", tags=["insight"])
    @background_view
    def api_insights(
        request: Request,
        history: int = Query(3),
        runtime: int = Query(0),
        user_profile: str = Query(""),
        activity: int = Query(0),
        tz: int = Query(0),
        day: int = Query(0),
    ) -> JSONResponse:
        CW, load_config, _, get_runtime = _env()
        REPORT_DIR = getattr(CW, "REPORT_DIR", None)
        CACHE_DIR = getattr(CW, "CACHE_DIR", None)
        _append_log = getattr(CW, "_append_log", lambda *a, **k: None)
        
        base_feats: tuple[str, ...] = ("watchlist", "ratings", "history", "progress", "playlists", "collection")

        feature_keys = list(base_feats)
        state_features = set(feature_keys)
        cfg = load_config() or {}
        scoped_profile = ""
        user_filter: dict[str, list[str]] = {}

        try:
            from api.appAuthAPI import effective_request_profile_id

            scoped_profile = effective_request_profile_id(cfg, request, user_profile)
        except Exception:
            scoped_profile = "__none__"

        if str(scoped_profile or "").strip():
            user_filter = instances_for_user_profile(cfg, scoped_profile)
            if not user_filter:
                user_filter = {"__NONE__": ["__NONE__"]}

        wanted_instances: dict[str, set[str]] = {}
        for provider, instances in user_filter.items():
            prov = provider_display_key(provider)
            vals = {
                normalize_instance_id(inst)
                for inst in (instances if isinstance(instances, list) else [instances])
                if normalize_instance_id(inst)
            }
            if prov and vals:
                wanted_instances[prov] = vals

        def _allows_instance(provider: Any, instance: Any) -> bool:
            if not wanted_instances:
                return True
            prov = provider_display_key(provider)
            inst = normalize_instance_id(instance)
            return bool(prov and inst and inst in wanted_instances.get(prov, set()))

        def _item_matches_scope(item: dict[str, Any]) -> bool:
            if not wanted_instances:
                return True
            sources = item.get("sources_by_provider") or item.get("sourcesByProvider")
            if isinstance(sources, dict):
                for provider, raw_instances in sources.items():
                    values = raw_instances if isinstance(raw_instances, list) else [raw_instances]
                    if any(_allows_instance(provider, inst) for inst in values):
                        return True
            return _allows_instance(
                item.get("provider") or item.get("source") or item.get("added_src"),
                item.get("provider_instance") or item.get("source_instance") or item.get("added_instance") or item.get("instance"),
            )

        def _scope_state(src: dict[str, Any] | None) -> dict[str, Any] | None:
            if not wanted_instances or not isinstance(src, dict):
                return src
            out = dict(src)
            providers = src.get("providers")
            if isinstance(providers, dict):
                scoped_providers: dict[str, Any] = {}
                for provider, pdata in providers.items():
                    prov = provider_display_key(provider)
                    allowed = wanted_instances.get(prov)
                    if not allowed or not isinstance(pdata, dict):
                        continue
                    next_data: dict[str, Any] = {}
                    if "default" in allowed:
                        next_data.update({k: v for k, v in pdata.items() if k != "instances"})
                    insts = pdata.get("instances")
                    if isinstance(insts, dict):
                        keep = {
                            str(iid): idata
                            for iid, idata in insts.items()
                            if normalize_instance_id(iid) in allowed and isinstance(idata, dict)
                        }
                        if keep:
                            next_data["instances"] = keep
                    if next_data:
                        scoped_providers[str(provider)] = next_data
                out["providers"] = scoped_providers
            wall_items = src.get("wall")
            if isinstance(wall_items, list):
                out["wall"] = [item for item in wall_items if isinstance(item, dict) and _item_matches_scope(item)]
            return out

        from services.media_scope import MediaScope

        media_scope = MediaScope(cfg)
        _state_holder: dict[str, Any] = {}

        def _state() -> dict[str, Any]:
            if "v" not in _state_holder:
                loaded = _load_state_features(state_features)
                scoped = _scope_state(media_scope.state(loaded if isinstance(loaded, dict) else {}))
                _state_holder["v"] = scoped if isinstance(scoped, dict) else {}
            value = _state_holder["v"]
            return value if isinstance(value, dict) else {}

        derived_key = None
        try:
            fp = _state_fingerprint(state_features)
            if fp is not None:
                derived_key = (
                    fp,
                    tuple(feature_keys),
                    media_scope.fingerprint(),
                    tuple(sorted((p, tuple(sorted(v))) for p, v in wanted_instances.items())),
                )
        except Exception:
            derived_key = None

        derived = _derived_cache_get(derived_key)

        def _is_presence_stub(rec: dict[str, Any]) -> bool:
            if not rec:
                return True
            if set(rec.keys()) <= {"watched"}:
                return True
            if rec.get("watched") is True and not any(
                rec.get(k)
                for k in (
                    "type", "title", "name", "ids", "show_ids", "series_title", "show_title",
                    "season", "episode", "year", "series_year",
                    "watched_at", "last_watched_at",
                    "rated_at", "user_rated_at", "rating", "user_rating",
                )
            ):
                return True
            return False

        def _norm_identity_text(value: Any) -> str:
            return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", str(value or "").lower())).strip()

        def _year_identity(value: Any) -> str:
            try:
                year = int(value or 0)
            except Exception:
                return ""
            return str(year) if year > 0 else ""

        def _id_map(rec: dict[str, Any], key: str) -> dict[str, Any]:
            value = rec.get(key)
            return value if isinstance(value, dict) else {}

        def _pick_identity(
            *,
            title: Any,
            year: Any,
            ids: dict[str, Any],
            id_keys: tuple[str, ...],
            prefix: str,
            suffix: str = "",
        ) -> str | None:
            norm_title = _norm_identity_text(title)
            norm_year = _year_identity(year)
            if norm_title:
                return f"{prefix}:title:{norm_title}|year:{norm_year}{suffix}"
            for idk in id_keys:
                value = ids.get(idk)
                if value:
                    return f"{prefix}:{idk}:{str(value).strip().lower()}{suffix}"
            return None

        def _compute_history_breakdown(
            state_obj: dict[str, Any] | None,
            feature: str = "history",
        ) -> dict[str, int]:
            movies: set[str] = set()
            shows: set[str] = set()
            seasons: set[str] = set()
            anime: set[str] = set()
            episodes: set[str] = set()

            def _iter_feature_nodes(prov_data: dict[str, Any]) -> list[dict[str, Any]]:
                out: list[dict[str, Any]] = []
                node = (prov_data or {}).get(feature)
                if isinstance(node, dict):
                    out.append(node)
                insts = (prov_data or {}).get("instances")
                if isinstance(insts, dict):
                    for _iid, idata in insts.items():
                        if not isinstance(idata, dict):
                            continue
                        node2 = idata.get(feature)
                        if isinstance(node2, dict):
                            out.append(node2)
                return out

            try:
                prov_block = (state_obj or {}).get("providers") or {}
                for _prov_name, prov_data in prov_block.items():
                    if not isinstance(prov_data, dict):
                        continue

                    for feat_block in _iter_feature_nodes(prov_data):
                        node = feat_block.get("baseline") or feat_block
                        items = (node.get("items") if isinstance(node, dict) else None) or {}

                        if isinstance(items, dict):
                            it = items.values()
                        elif isinstance(items, list):
                            it = items
                        else:
                            continue

                        for rec in it:
                            if not isinstance(rec, dict):
                                continue
                            if _is_presence_stub(rec):
                                continue

                            if feature == "history" and not (
                                rec.get("watched_at")
                                or rec.get("last_watched_at")
                                or rec.get("last_watched")
                                or rec.get("watched") is True
                            ):
                                continue
                            if feature == "ratings" and not (
                                rec.get("rated_at") or rec.get("user_rated_at") or rec.get("rating") or rec.get("user_rating")
                            ):
                                continue

                            typ = str(rec.get("type") or "").strip().lower()
                            ids = _id_map(rec, "ids")
                            show_ids_field = _id_map(rec, "show_ids")
                            has_show_meta = bool(
                                show_ids_field
                                or rec.get("series_title")
                                or rec.get("show_title")
                            )
                            is_anime = bool(
                                typ == "anime"
                                or ids.get("anilist") or ids.get("mal") or ids.get("kitsu")
                                or show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")
                            )

                            if typ == "episode":
                                s = int(rec.get("season") or 0)
                                ep = int(rec.get("episode") or 0)
                                show_title = rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name")
                                show_year = rec.get("series_year") or rec.get("year")
                                ep_sig = _pick_identity(
                                    title=show_title,
                                    year=show_year,
                                    ids=show_ids_field or ids,
                                    id_keys=("tmdb", "imdb", "tvdb", "anilist", "mal", "kitsu", "slug"),
                                    prefix="episode",
                                    suffix=f"|s{s}e{ep}",
                                )
                                if ep_sig:
                                    episodes.add(ep_sig)

                                show_sig = _pick_identity(
                                    title=show_title,
                                    year=show_year,
                                    ids=show_ids_field or ids,
                                    id_keys=("tmdb", "imdb", "tvdb", "anilist", "mal", "kitsu", "slug"),
                                    prefix="show",
                                )
                                if show_sig:
                                    (anime if is_anime else shows).add(show_sig)
                                continue

                            if is_anime:
                                ids_anime = show_ids_field if (show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")) else ids
                                sig = _pick_identity(
                                    title=rec.get("title") or rec.get("name"),
                                    year=rec.get("year"),
                                    ids=ids_anime,
                                    id_keys=("anilist", "mal", "kitsu", "slug", "tmdb", "imdb", "tvdb"),
                                    prefix="anime",
                                )
                                if sig:
                                    anime.add(sig)
                                continue

                            if typ == "movie" and not has_show_meta:
                                sig = _pick_identity(
                                    title=rec.get("title") or rec.get("name"),
                                    year=rec.get("year"),
                                    ids=ids,
                                    id_keys=("tmdb", "imdb", "tvdb", "slug"),
                                    prefix="movie",
                                )
                                if sig:
                                    movies.add(sig)
                                continue

                            if typ == "show" or (typ == "movie" and has_show_meta):
                                ids_show = show_ids_field or ids
                                show_sig = _pick_identity(
                                    title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                                    year=rec.get("series_year") or rec.get("year"),
                                    ids=ids_show,
                                    id_keys=("tmdb", "imdb", "tvdb", "slug"),
                                    prefix="show",
                                )
                                if show_sig:
                                    shows.add(show_sig)
                                continue

                            if has_show_meta:
                                ids_show = show_ids_field or ids
                                show_sig = _pick_identity(
                                    title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                                    year=rec.get("series_year") or rec.get("year"),
                                    ids=ids_show,
                                    id_keys=("tmdb", "imdb", "tvdb", "slug"),
                                    prefix="show",
                                )
                                if show_sig:
                                    shows.add(show_sig)
            except Exception as exc:
                _append_log(
                    "INSIGHTS",
                    f"[!] {feature} breakdown failed: {exc}",
                )

            return {
                "movies": len(movies),
                "shows": len(shows),
                "seasons": len(seasons),
                "anime": len(anime),
                "episodes": len(episodes),
            }

        def _compute_collection_breakdown(state_obj: dict[str, Any] | None) -> dict[str, int]:
            movies: set[str] = set()
            shows: set[str] = set()
            seasons: set[str] = set()
            anime: set[str] = set()
            episodes: set[str] = set()

            try:
                prov_block = (state_obj or {}).get("providers") or {}
                for _prov_name, prov_data in prov_block.items():
                    if not isinstance(prov_data, dict):
                        continue

                    for _inst_id, feat_block in _iter_provider_feature_nodes(prov_data, "collection"):
                        node = feat_block.get("baseline") or feat_block
                        items = (node.get("items") if isinstance(node, dict) else None) or {}

                        if isinstance(items, dict):
                            it = items.values()
                        elif isinstance(items, list):
                            it = items
                        else:
                            continue

                        for rec in it:
                            if not isinstance(rec, dict) or _is_presence_stub(rec):
                                continue
                            sig = _collection_identity(rec)
                            if not sig:
                                continue
                            typ = str(rec.get("type") or "").strip().lower()
                            ids = _id_map(rec, "ids")
                            show_ids_field = _id_map(rec, "show_ids")
                            is_anime = bool(
                                typ == "anime"
                                or ids.get("anilist") or ids.get("mal") or ids.get("kitsu")
                                or show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")
                            )
                            if typ == "episode":
                                episodes.add(sig)
                            elif typ == "season":
                                seasons.add(sig)
                            elif is_anime:
                                anime.add(sig)
                            elif typ == "movie" and not (show_ids_field or rec.get("series_title") or rec.get("show_title")):
                                movies.add(sig)
                            else:
                                shows.add(sig)
            except Exception as exc:
                _append_log("INSIGHTS", f"[!] collection breakdown failed: {exc}")

            return {
                "movies": len(movies),
                "shows": len(shows),
                "seasons": len(seasons),
                "anime": len(anime),
                "episodes": len(episodes),
            }

        def _collection_identity(rec: dict[str, Any]) -> str | None:
            typ = str(rec.get("type") or "").strip().lower()
            ids = _id_map(rec, "ids")
            show_ids_field = _id_map(rec, "show_ids")
            has_show_meta = bool(
                show_ids_field
                or rec.get("series_title")
                or rec.get("show_title")
            )
            is_anime = bool(
                typ == "anime"
                or ids.get("anilist") or ids.get("mal") or ids.get("kitsu")
                or show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")
            )
            if typ == "episode":
                s = int(rec.get("season") or 0)
                ep = int(rec.get("episode") or 0)
                return _pick_identity(
                    title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                    year=rec.get("series_year") or rec.get("year"),
                    ids=show_ids_field or ids,
                    id_keys=("tmdb", "imdb", "tvdb", "anilist", "mal", "kitsu", "slug"),
                    prefix="episode",
                    suffix=f"|s{s}e{ep}",
                )
            if typ == "season":
                s = int(rec.get("season") or rec.get("number") or 0)
                return _pick_identity(
                    title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                    year=rec.get("series_year") or rec.get("year"),
                    ids=show_ids_field or ids,
                    id_keys=("tmdb", "imdb", "tvdb", "anilist", "mal", "kitsu", "slug"),
                    prefix="season",
                    suffix=f"|s{s}",
                )
            if is_anime:
                ids_anime = show_ids_field if (show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")) else ids
                return _pick_identity(
                    title=rec.get("title") or rec.get("name"),
                    year=rec.get("year"),
                    ids=ids_anime,
                    id_keys=("anilist", "mal", "kitsu", "slug", "tmdb", "imdb", "tvdb"),
                    prefix="anime",
                )
            if typ == "movie" and not has_show_meta:
                return _pick_identity(
                    title=rec.get("title") or rec.get("name"),
                    year=rec.get("year"),
                    ids=ids,
                    id_keys=("tmdb", "imdb", "tvdb", "slug"),
                    prefix="movie",
                )
            return _pick_identity(
                title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                year=rec.get("series_year") or rec.get("year"),
                ids=show_ids_field or ids,
                id_keys=("tmdb", "imdb", "tvdb", "slug"),
                prefix="show",
            )

        def _identity_item_count(recs: list[dict[str, Any]], feature: str | None = None) -> int:
            identities: set[str] = set()
            for idx, rec in enumerate(recs):
                if not isinstance(rec, dict):
                    continue
                if feature == "collection":
                    sig = _collection_identity(rec)
                    identities.add(sig or f"raw:{idx}")
                    continue
                typ = str(rec.get("type") or "").strip().lower()
                ids = _id_map(rec, "ids")
                show_ids_field = _id_map(rec, "show_ids")
                has_show_meta = bool(
                    show_ids_field
                    or rec.get("series_title")
                    or rec.get("show_title")
                )
                is_anime = bool(
                    typ == "anime"
                    or ids.get("anilist") or ids.get("mal") or ids.get("kitsu")
                    or show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")
                )
                sig: str | None = None

                if typ == "episode":
                    s = int(rec.get("season") or 0)
                    ep = int(rec.get("episode") or 0)
                    sig = _pick_identity(
                        title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                        year=rec.get("series_year") or rec.get("year"),
                        ids=show_ids_field or ids,
                        id_keys=("tmdb", "imdb", "tvdb", "anilist", "mal", "kitsu", "slug"),
                        prefix="episode",
                        suffix=f"|s{s}e{ep}",
                    )
                elif is_anime:
                    ids_anime = show_ids_field if (show_ids_field.get("anilist") or show_ids_field.get("mal") or show_ids_field.get("kitsu")) else ids
                    sig = _pick_identity(
                        title=rec.get("title") or rec.get("name"),
                        year=rec.get("year"),
                        ids=ids_anime,
                        id_keys=("anilist", "mal", "kitsu", "slug", "tmdb", "imdb", "tvdb"),
                        prefix="anime",
                    )
                elif typ == "movie" and not has_show_meta:
                    sig = _pick_identity(
                        title=rec.get("title") or rec.get("name"),
                        year=rec.get("year"),
                        ids=ids,
                        id_keys=("tmdb", "imdb", "tvdb", "slug"),
                        prefix="movie",
                    )
                else:
                    sig = _pick_identity(
                        title=rec.get("series_title") or rec.get("show_title") or rec.get("title") or rec.get("name"),
                        year=rec.get("series_year") or rec.get("year"),
                        ids=show_ids_field or ids,
                        id_keys=("tmdb", "imdb", "tvdb", "slug"),
                        prefix="show",
                    )

                identities.add(sig or f"raw:{idx}")
            return len(identities)

        rows: list[dict[str, Any]] = []
        try:
            history_limit = max(0, int(history))
            if not wanted_instances:
                def _history_rows() -> list[dict[str, Any]]:
                    from cw_platform.local_db.sync_reports import base_path_from_report_dir, list_reports

                    return list_reports(
                        base_path_from_report_dir(REPORT_DIR),
                        limit=history_limit,
                        feature_keys=feature_keys,
                    )

                rows = _history_rows() if history_limit > 0 else []
        except Exception as e:
            _append_log("INSIGHTS", f"[!] report load failed: {e}")

        if media_scope.active({"watchlist"}):
            from services.watchlist import build_watchlist

            wall_raw = build_watchlist(_state(), tmdb_ok=False)
        else:
            cached_wall = (derived or {}).get("wall")
            wall_raw = list(cached_wall) if isinstance(cached_wall, list) else list((_state() or {}).get("wall") or [])
        wall: list[Any]
        if isinstance(wall_raw, list):
            wall = wall_raw
        else:
            wall = []
        if wanted_instances:
            wall = [item for item in wall if isinstance(item, dict) and _item_matches_scope(item)]

        api_key = str(((cfg.get("tmdb") or {}).get("api_key") or "")).strip()
        use_tmdb = bool(api_key) and bool(int(runtime)) and CACHE_DIR is not None

        def _build_crosswatch_snapshot_info() -> dict[str, Any]:
            info: dict[str, Any] = {}
            try:
                def _label(inst: str, block: dict[str, Any]) -> str:
                    if inst == "default":
                        return "Default"
                    label = sanitize_instance_label(block.get("label") if isinstance(block, dict) else "")
                    return label or inst

                def _profile_snapshot_info(inst: str, block: dict[str, Any]) -> dict[str, Any]:
                    selected: dict[str, str] = {
                        feat: str((block or {}).get(f"restore_{feat}") or "latest").strip() or "latest"
                        for feat in ("watchlist", "history", "ratings", "progress", "collection")
                    }

                    from services.tracker_migration import migrating

                    tracker_root = tracker_context(cfg, CONFIG, inst)[1]
                    store = TrackerStore(tracker_root)
                    by_feat: dict[str, list[str]] = {
                        feat: [] if migrating(tracker_root) else [point.name for point in store.restore_points(feat)]
                        for feat in ("watchlist", "history", "ratings", "progress", "playlists", "collection")
                    }

                    profile_info: dict[str, Any] = {}
                    for feat, arr in by_feat.items():
                        arr.sort()
                        sel = selected.get(feat, "latest")
                        actual: str | None = None
                        if arr:
                            if sel == "latest":
                                actual = arr[-1]
                            elif sel in arr:
                                actual = sel
                            else:
                                actual = arr[-1]

                        human: str | None = None
                        iso_ts: str | None = None
                        if actual:
                            try:
                                stem = actual.split("-", 1)[0]
                                dt = _dt.datetime.strptime(stem, "%Y%m%dT%H%M%SZ").replace(
                                    tzinfo=_dt.timezone.utc
                                )
                                iso_ts = dt.isoformat()
                                human = dt.strftime("%d-%b-%y")
                            except Exception:
                                pass

                        profile_info[feat] = {
                            "selected": sel,
                            "actual": actual,
                            "human": human,
                            "ts": iso_ts,
                            "has_snapshots": bool(arr),
                            "provider_instance": inst,
                        }
                    return profile_info

                by_profile: dict[str, Any] = {}
                profiles: list[dict[str, str]] = []
                for inst in list_instance_ids(cfg, "crosswatch"):
                    norm = normalize_instance_id(inst)
                    if wanted_instances and not _allows_instance("crosswatch", norm):
                        continue
                    block = get_provider_block(cfg, "crosswatch", norm)
                    if not block and norm != "default":
                        continue
                    profiles.append({"id": norm, "label": _label(norm, block)})
                    by_profile[norm] = _profile_snapshot_info(norm, block)

                info["_profiles"] = profiles
                info["_by_profile"] = by_profile
                info.update(by_profile.get("default") or (by_profile.get(profiles[0]["id"]) if profiles else {}) or {})
            except Exception:
                pass
            return info

        def _try_runtime_both(api_key_val: str, typ: str, tmdb_id: int) -> int | None:
            for t in (typ, ("movie" if typ == "tv" else "tv")):
                try:
                    m = get_runtime(api_key_val, t, int(tmdb_id), CACHE_DIR)
                    if m is not None:
                        return int(m)
                except Exception:
                    pass
            return None

        movies = 0
        shows = 0
        total_min = 0
        tmdb_hits = 0
        tmdb_misses = 0
        fetched = 0
        fetch_cap = 50 if use_tmdb else 0

        for meta in wall:
            if not isinstance(meta, dict):
                continue
            typ = "movie" if str((meta.get("type") or "")).lower() == "movie" else "tv"
            if typ == "movie":
                movies += 1
            else:
                shows += 1

            minutes: int | None = None
            tmdb_id = (meta.get("ids") or {}).get("tmdb")
            if use_tmdb and tmdb_id and fetched < fetch_cap:
                try:
                    minutes = _try_runtime_both(api_key, typ, int(str(tmdb_id)))
                except Exception:
                    minutes = None
                fetched += 1
                if minutes is not None:
                    tmdb_hits += 1
                else:
                    tmdb_misses += 1
            if minutes is None:
                minutes = 115 if typ == "movie" else 45
            total_min += int(minutes)

        watchtime = {
            "movies": int(movies),
            "shows": int(shows),
            "minutes": total_min,
            "hours": round(total_min / 60, 1),
            "days": round(total_min / 1440, 1),
            "method": "tmdb" if tmdb_hits and not tmdb_misses else ("mixed" if tmdb_hits else "estimate"),
        }

        providers_set: set[str] = {provider.lower() for provider in wanted_instances} if wanted_instances else set(sync_provider_names(upper=False))
        if not wanted_instances:
            try:
                providers_set.update(
                    str(k).strip().lower()
                    for k in _state_provider_names(state_features)
                    if isinstance(k, str) and str(k).strip()
                )
            except Exception:
                pass

        try:
            raw_pairs = (cfg.get("pairs") or cfg.get("connections") or [])
            cfg_pairs: list[Any] = raw_pairs if isinstance(raw_pairs, list) else []
            if wanted_instances:
                from cw_platform.access_policy import profile_allows_pair

                cfg_pairs = [p for p in cfg_pairs if isinstance(p, dict) and profile_allows_pair(user_filter, p)]
            for p in cfg_pairs:
                if not isinstance(p, dict):
                    continue
                s = str(p.get("source") or "").strip().lower()
                t = str(p.get("target") or "").strip().lower()
                if s:
                    providers_set.add(s)
                if t:
                    providers_set.add(t)
        except Exception:
            cfg_pairs = []

        active: dict[str, bool] = {k: bool(wanted_instances) for k in providers_set}
        try:
            for p in (cfg_pairs or []):
                if not isinstance(p, dict):
                    continue
                s = str(p.get("source") or "").strip().lower()
                t = str(p.get("target") or "").strip().lower()
                if s in active:
                    active[s] = True
                if t in active:
                    active[t] = True
        except Exception:
            pass

        def _iter_feature_items(node: Any) -> list[dict[str, Any]]:
            try:
                if not isinstance(node, dict):
                    return []
                base = node.get("baseline")
                if isinstance(base, dict):
                    items = base.get("items")
                    if isinstance(items, dict):
                        return [v for v in items.values() if isinstance(v, dict)]
                    if isinstance(items, list):
                        return [v for v in items if isinstance(v, dict)]
                items = node.get("items")
                if isinstance(items, dict):
                    return [v for v in items.values() if isinstance(v, dict)]
                if isinstance(items, list):
                    return [v for v in items if isinstance(v, dict)]
            except Exception:
                pass
            return []

        def _count_items(node: Any, feature: str | None = None) -> int:
            try:
                if feature in ("watchlist", "history", "ratings", "progress", "collection") and isinstance(node, dict):
                    recs = _iter_feature_items(node)
                    if feature == "history":
                        recs = [
                            r
                            for r in recs
                            if (not _is_presence_stub(r))
                            and (
                                r.get("watched_at")
                                or r.get("last_watched_at")
                                or r.get("last_watched")
                                or r.get("watched") is True
                            )
                        ]
                    elif feature == "ratings":
                        recs = [
                            r
                            for r in recs
                            if (not _is_presence_stub(r))
                            and (r.get("rated_at") or r.get("user_rated_at") or r.get("rating") or r.get("user_rating"))
                        ]
                    else:
                        recs = [r for r in recs if not _is_presence_stub(r)]

                    return _identity_item_count(recs, feature)

                if isinstance(node, dict):
                    base = node.get("baseline") or {}
                    chk = node.get("checkpoint") or {}
                    pres = node.get("present") or {}

                    for cand in (
                        (chk.get("items") if isinstance(chk, dict) else None),
                        (base.get("items") if isinstance(base, dict) else None),
                        (pres.get("items") if isinstance(pres, dict) else None),
                        node.get("items"),
                    ):
                        if isinstance(cand, dict):
                            return len(cand)
                        if isinstance(cand, list):
                            return len(cand)
                        if isinstance(cand, (int, str)):
                            try:
                                return int(cand)
                            except Exception:
                                return 0
                    return 0
                if isinstance(node, list):
                    return len(node)
                if isinstance(node, (int, str)):
                    return int(node)
            except Exception:
                return 0
            return 0

        def _iter_provider_feature_nodes(
            pdata: dict[str, Any] | None,
            feature: str,
        ) -> list[tuple[str, dict[str, Any]]]:
            out: list[tuple[str, dict[str, Any]]] = []
            pdata = pdata or {}
            node = pdata.get(feature)
            if isinstance(node, dict):
                out.append(("default", node))

            insts = pdata.get("instances")
            if isinstance(insts, dict):
                for iid, idata in insts.items():
                    if not isinstance(idata, dict):
                        continue
                    node2 = idata.get(feature)
                    if isinstance(node2, dict):
                        inst_id = str(iid or "").strip() or "default"
                        out.append((inst_id, node2))

            if not out:
                out.append(("default", {}))
            return out

        def _sum_mse(parts: list[dict[str, int]]) -> dict[str, int]:
            out = {"movies": 0, "shows": 0, "seasons": 0, "anime": 0, "episodes": 0}
            for p in parts:
                if not isinstance(p, dict):
                    continue
                out["movies"] += int(p.get("movies") or 0)
                out["shows"] += int(p.get("shows") or 0)
                out["seasons"] += int(p.get("seasons") or 0)
                out["anime"] += int(p.get("anime") or 0)
                out["episodes"] += int(p.get("episodes") or 0)
            return out

        instances_by_provider: dict[str, list[str]] = {k: ["default"] for k in providers_set}
        try:
            for key, insts in _provider_instances(state_features, _state).items():
                instances_by_provider[key] = list(insts)
        except Exception:
            pass
        if wanted_instances:
            instances_by_provider = {
                provider.lower(): sorted(instances)
                for provider, instances in wanted_instances.items()
            }

        providers_instances_by_feature: dict[str, dict[str, dict[str, int]]] = {
            feat: {k: {"default": 0} for k in providers_set} for feat in feature_keys
        }
        providers_by_feature: dict[str, dict[str, int]] = {
            feat: {k: 0 for k in providers_set} for feat in feature_keys
        }

        if derived is None:
            raw_counts: dict[str, dict[str, dict[str, int]]] = {}
            raw_mse: dict[str, dict[str, dict[str, dict[str, int]]]] = {}
            prov_block: dict[str, Any] = (_state() or {}).get("providers") or {}
            try:
                for prov_upper, pdata in (prov_block or {}).items():
                    key = str(prov_upper or "").strip().lower()
                    if not key:
                        continue
                    for feat in feature_keys:
                        inst_counts: dict[str, int] = {}
                        inst_mse: dict[str, dict[str, int]] = {}
                        for inst_id, node in _iter_provider_feature_nodes(pdata, feat):
                            inst_counts[inst_id] = _count_items(node, feat)
                            try:
                                if feat == "collection":
                                    per_counts = _compute_collection_breakdown({"providers": {prov_upper: {feat: node}}}) or {}
                                else:
                                    per_counts = _compute_history_breakdown(
                                        {"providers": {prov_upper: {feat: node}}},
                                        feat,
                                    ) or {}
                            except Exception:
                                per_counts = {}
                            inst_mse[inst_id] = {
                                "movies": int(per_counts.get("movies") or 0),
                                "shows": int(per_counts.get("shows") or 0),
                                "seasons": int(per_counts.get("seasons") or 0),
                                "anime": int(per_counts.get("anime") or 0),
                                "episodes": int(per_counts.get("episodes") or 0),
                            }
                        raw_counts.setdefault(feat, {})[key] = inst_counts
                        raw_mse.setdefault(feat, {})[key] = inst_mse
            except Exception:
                pass
            derived = {
                "counts": raw_counts,
                "mse": raw_mse,
                "history_counts": _compute_history_breakdown(_state()),
                "wall": list((_state() or {}).get("wall") or []),
            }
            _derived_cache_put(derived_key, derived)

        try:
            for feat, provs in (derived.get("counts") or {}).items():
                if feat not in providers_instances_by_feature:
                    continue
                for key, stored in provs.items():
                    inst_counts = dict(stored)
                    if "default" not in inst_counts and not wanted_instances:
                        inst_counts["default"] = 0
                    providers_instances_by_feature[feat][key] = inst_counts
                    providers_by_feature[feat][key] = sum(int(v or 0) for v in inst_counts.values())
        except Exception:
            pass

        if "playlists" in feature_keys:
            pl_counts: dict[str, int] = {}
            pl_inst_counts: dict[str, dict[str, int]] = {}
            try:
                from services import playlists as playlists_svc

                summary = playlists_svc.provider_count_summary(cfg) or {}
                pl_counts = dict(summary.get("providers") or {})
                pl_inst_counts = dict(summary.get("providers_instances") or {})
            except Exception:
                pass
            if pl_counts:
                lane_counts = providers_by_feature.setdefault("playlists", {})
                lane_inst_counts = providers_instances_by_feature.setdefault("playlists", {})
                for provider, count in pl_counts.items():
                    lane_counts[provider] = max(int(lane_counts.get(provider) or 0), count)
                    existing = lane_inst_counts.setdefault(provider, {})
                    for inst, inst_count in (pl_inst_counts.get(provider) or {"default": count}).items():
                        existing[inst] = max(int(existing.get(inst) or 0), int(inst_count or 0))

        providers_instances_mse_by_feature: dict[str, dict[str, dict[str, dict[str, int]]]] = {
            feat: {k: {"default": {"movies": 0, "shows": 0, "seasons": 0, "anime": 0, "episodes": 0}} for k in providers_set}
            for feat in feature_keys
        }
        providers_mse_by_feature: dict[str, dict[str, dict[str, int]]] = {
            feat: {k: {"movies": 0, "shows": 0, "seasons": 0, "anime": 0, "episodes": 0} for k in providers_set}
            for feat in feature_keys
        }

        try:
            for feat, provs in (derived.get("mse") or {}).items():
                if feat not in providers_instances_mse_by_feature:
                    continue
                for key, stored in provs.items():
                    inst_mse = {inst: dict(vals) for inst, vals in stored.items()}
                    if "default" not in inst_mse and not wanted_instances:
                        inst_mse["default"] = {"movies": 0, "shows": 0, "seasons": 0, "anime": 0, "episodes": 0}
                    providers_instances_mse_by_feature[feat][key] = inst_mse
                    providers_mse_by_feature[feat][key] = _sum_mse(list(inst_mse.values()))
        except Exception:
            pass


        def _last_run_lane(feat: str) -> dict[str, Any]:
            for row in rows:
                try:
                    en = row.get("features_enabled") or {}
                    if isinstance(en, dict) and en.get(feat) is False:
                        continue
                    feats_map = row.get("features") or {}
                    lane = feats_map.get(feat) if isinstance(feats_map, dict) else {}
                    if not isinstance(lane, dict):
                        lane = {}
                    return {
                        "added": int(lane.get("added") or 0),
                        "removed": int(lane.get("removed") or 0),
                        "updated": int(lane.get("updated") or 0),
                        "spotlight_add": list(lane.get("spotlight_add") or []),
                        "spotlight_remove": list(lane.get("spotlight_remove") or []),
                        "spotlight_update": list(lane.get("spotlight_update") or []),
                    }
                except Exception:
                    continue
            return {
                "added": 0,
                "removed": 0,
                "updated": 0,
                "spotlight_add": [],
                "spotlight_remove": [],
                "spotlight_update": [],
            }

        def _union_now(feat: str) -> int:
            counts = providers_by_feature.get(feat) or {}
            return max(counts.values()) if counts else 0

        history_counts = derived.get("history_counts") or {}

        feats_out: dict[str, dict[str, Any]] = {}
        for feat in feature_keys:
            last_lane = _last_run_lane(feat)
            add_last = int(last_lane.get("added") or 0)
            rem_last = int(last_lane.get("removed") or 0)
            upd_last = int(last_lane.get("updated") or 0)

            feats_out[feat] = {
                "now": _union_now(feat),
                "added": add_last,
                "removed": rem_last,
                "updated": upd_last,
                "spotlight_add": list(last_lane.get("spotlight_add") or []),
                "spotlight_remove": list(last_lane.get("spotlight_remove") or []),
                "spotlight_update": list(last_lane.get("spotlight_update") or []),
                "providers": providers_by_feature.get(feat, {}),
                "providers_active": active.copy(),
                "providers_mse": providers_mse_by_feature.get(feat, {}),
                "providers_instances": providers_instances_by_feature.get(feat, {}),
                "providers_instances_mse": providers_instances_mse_by_feature.get(feat, {}),
            }

            if feat == "history":
                feats_out[feat]["breakdown"] = history_counts

        wl = feats_out.get(
            "watchlist",
            {"now": 0, "added": 0, "removed": 0},
        )
        cw_snapshots = _build_crosswatch_snapshot_info()
        payload: dict[str, Any] = {
            "history": rows,
            "watchtime": watchtime,
            "providers": feats_out.get("watchlist", {}).get("providers", {}),
            "providers_by_feature": providers_by_feature,
            "instances_by_provider": instances_by_provider,
            "providers_instances_by_feature": providers_instances_by_feature,
            "providers_instances_mse_by_feature": providers_instances_mse_by_feature,
            "providers_active": active,
            "features": feats_out,
            "crosswatch_snapshots": cw_snapshots,
            "now": int(wl.get("now", 0) or 0),
            "added": int(wl.get("added", 0) or 0),
            "removed": int(wl.get("removed", 0) or 0),
        }
        if scoped_profile:
            payload["user_profile"] = str(scoped_profile or "").strip()
        if int(activity or 0):
            payload["activity"] = _title_activity(cfg, wanted_instances, tz, day)
        return JSONResponse(payload)
