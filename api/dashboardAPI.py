# /api/dashboardAPI.py
# CrossWatch - Main dashboard widget API
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from api.view_cache import background_view

import copy
import hashlib
import json
import threading
import time
import traceback
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Mapping, cast

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from services.dashboard_widgets import dashboard_widgets_payload
from services.media_scope import MediaScope

try:
    from _logging import log as _base_log

    LOG = _base_log.child("DASH")
except Exception:  # pragma: no cover
    LOG = None

router = APIRouter(prefix="/api/dashboard", tags=["dashboard"])

_PAYLOAD_CACHE: "OrderedDict[str, dict[str, Any]]" = OrderedDict()
_PAYLOAD_CACHE_LOCK = threading.Lock()
_PAYLOAD_CACHE_MAX = 8


def _cached_widgets_payload(version: str) -> dict[str, Any] | None:
    if not version:
        return None
    with _PAYLOAD_CACHE_LOCK:
        payload = _PAYLOAD_CACHE.get(version)
        if payload is None:
            return None
        _PAYLOAD_CACHE.move_to_end(version)
        return copy.deepcopy(payload)


def _store_widgets_payload(version: str, payload: Mapping[str, Any]) -> None:
    if not version:
        return
    with _PAYLOAD_CACHE_LOCK:
        _PAYLOAD_CACHE[version] = copy.deepcopy(dict(payload))
        _PAYLOAD_CACHE.move_to_end(version)
        while len(_PAYLOAD_CACHE) > _PAYLOAD_CACHE_MAX:
            _PAYLOAD_CACHE.popitem(last=False)


_PAYLOAD_INFLIGHT: dict[str, threading.Event] = {}
_PAYLOAD_BUILD_WAIT_SECONDS = 55.0
_STATE_RECENT_LIMIT = 400
_COUNT_FEATURES = {
    "history": "recent_history",
    "ratings": "latest_ratings",
}


def _feature_library_totals(base_path: Any, requested: set[str], user_filter: Mapping[str, Any]) -> dict[str, int]:
    wanted = requested & set(_COUNT_FEATURES)
    if not wanted:
        return {}
    scoped = {str(provider or "").strip().upper() for provider in (user_filter or {})}
    try:
        from cw_platform.orchestrator._state_store import StateStore

        store = StateStore(base_path)
    except Exception:
        return {}
    totals: dict[str, int] = {}
    for feature in sorted(wanted):
        try:
            counts = (store.provider_feature_counts(feature, instances=user_filter) if user_filter else store.provider_feature_counts(feature, include_sync_users=True)) or {}
        except Exception:
            continue
        values = [
            int(value or 0)
            for provider, value in counts.items()
            if not scoped or str(provider or "").strip().upper() in scoped
        ]
        totals[feature] = max(values) if values else 0
    return totals


def _begin_widgets_build(version: str) -> tuple[threading.Event, bool]:
    with _PAYLOAD_CACHE_LOCK:
        event = _PAYLOAD_INFLIGHT.get(version)
        if event is not None:
            return event, False
        event = threading.Event()
        _PAYLOAD_INFLIGHT[version] = event
        return event, True


def _finish_widgets_build(version: str) -> None:
    with _PAYLOAD_CACHE_LOCK:
        event = _PAYLOAD_INFLIGHT.pop(version, None)
    if event is not None:
        event.set()


def clear_dashboard_payload_cache() -> None:
    with _PAYLOAD_CACHE_LOCK:
        _PAYLOAD_CACHE.clear()
        for event in _PAYLOAD_INFLIGHT.values():
            event.set()
        _PAYLOAD_INFLIGHT.clear()
    with _WARM_LOCK:
        _WARM_REQUESTS.clear()


def _dashboard_alias_stamp(requested: set[str]) -> list[tuple[str, int, int]]:
    if "history" not in requested:
        return []
    try:
        from services.analyzer import CWS_DIR

        if not CWS_DIR.is_dir():
            return []
        stamp: list[tuple[str, int, int]] = []
        for path in sorted(CWS_DIR.glob("*history.pair_alias*.json")):
            try:
                st = path.stat()
                stamp.append((path.name, int(st.st_mtime_ns), int(st.st_size)))
            except OSError:
                stamp.append((path.name, 0, 0))
        return stamp
    except Exception:
        return []


def _dashboard_activity_stamp(base_path: Any, requested: set[str]) -> tuple[Any, ...] | None:
    if "scrobble" not in requested:
        return None
    try:
        from cw_platform.local_db import activity as sqlite_activity

        return sqlite_activity.fingerprint(base_path)
    except Exception:
        return None


def _dashboard_config_stamp(base_path: Any) -> str:
    from services.view_cache import config_file_digest

    return config_file_digest(base_path)


def _dashboard_tracker_stamp(
    base_path: Any,
    cfg: Mapping[str, Any],
    requested: set[str],
) -> list[tuple[str, int, int]]:
    tracker_features = requested & {"history", "ratings"}
    if not tracker_features:
        return []
    try:
        from cw_platform.tracker_store import TrackerStore, tracker_roots
        from services.tracker_migration import migrating

        return [
            (f"{inst}:{feature}", mtime, size)
            for inst, base in tracker_roots(cfg, base_path)
            if not migrating(base)
            for feature, mtime, size in TrackerStore(base).stamp(tracker_features)
        ]
    except Exception:
        return []


def _dashboard_widgets_version(
    base_path: Any,
    *,
    cfg: Mapping[str, Any],
    requested: set[str],
    state_features: set[str],
    profile: str,
    limits: dict[str, int],
    config_stamp: Callable[[Any], str] | None = None,
) -> str:
    try:
        from cw_platform.local_db import state as sqlite_state
        from cw_platform.local_db import manual_policy as sqlite_manual_policy

        state_fp = sqlite_state.fingerprint(base_path, state_features) if state_features else None
        policy_fp = sqlite_manual_policy.fingerprint(base_path, state_features) if state_features else None
    except Exception:
        state_fp = None
        policy_fp = None
    source = {
        "requested": sorted(requested),
        "state_features": sorted(state_features),
        "profile": str(profile or ""),
        "limits": limits,
        "state": state_fp,
        "policy": policy_fp,
        "activity": _dashboard_activity_stamp(base_path, requested),
        "config": (config_stamp or _dashboard_config_stamp)(base_path),
        "media_scope": MediaScope(cfg).fingerprint(),
        "tracker": _dashboard_tracker_stamp(base_path, cfg, requested),
        "alias": _dashboard_alias_stamp(requested),
    }
    blob = json.dumps(source, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


_WARM_REQUESTS: "OrderedDict[tuple[str, str, int, int, int], float]" = OrderedDict()
_WARM_LOCK = threading.Lock()
_WARM_STATE = {"running": False, "again": False, "listening": False}
_WARM_MAX = 4
_WARM_RETENTION_SECONDS = 24 * 60 * 60
_WARM_DELAY_SECONDS = 3.0


def _widgets_version(cfg: Mapping[str, Any], requested: set[str], profile: str, limits: dict[str, int]) -> str:
    from cw_platform.config_base import CONFIG

    return _dashboard_widgets_version(
        CONFIG,
        cfg=cfg,
        requested=requested,
        state_features=requested & {"history", "ratings"},
        profile=profile,
        limits=limits,
    )


def _widgets_payload(
    cfg: Mapping[str, Any],
    version: str,
    requested: set[str],
    profile: str,
    limits: dict[str, int],
) -> dict[str, Any]:
    from cw_platform.config_base import CONFIG
    from cw_platform.orchestrator._state_store import StateStore
    from cw_platform.provider_instances import instances_for_user_profile

    state_features = requested & {"history", "ratings"}
    scoped = bool(profile)
    payload = _cached_widgets_payload(version)
    if payload is not None:
        return payload
    build_event, build_owner = _begin_widgets_build(version)
    try:
        if not build_owner:
            build_event.wait(timeout=_PAYLOAD_BUILD_WAIT_SECONDS)
            payload = _cached_widgets_payload(version)
        if payload is None:
            media_scope = MediaScope(cfg)
            scoped_features = {feature for feature in state_features if media_scope.active({feature})}
            user_filter = instances_for_user_profile(cfg, profile) if scoped else {}
            if scoped and not user_filter:
                user_filter = {"__NONE__": ["__NONE__"]}
            state = (
                StateStore(CONFIG).load_state_features(
                    state_features,
                    recent_limit=None if scoped_features else _STATE_RECENT_LIMIT,
                    include_sync_users=True,
                )
                if state_features
                else {}
            )
            state = media_scope.state(state)
            payload = dashboard_widgets_payload(
                state,
                history_limit=limits["history"],
                ratings_limit=limits["ratings"],
                scrobble_limit=limits["scrobble"],
                include=requested,
                user_filter=user_filter,
                media_scope=media_scope,
                config=cfg,
            )
            totals = _feature_library_totals(CONFIG, requested - scoped_features, user_filter)
            totals.update(media_scope.totals(state, scoped_features, user_filter))
            for feature, total in totals.items():
                block = payload.get(_COUNT_FEATURES[feature])
                if isinstance(block, dict):
                    block["library_total"] = total
            _store_widgets_payload(version, payload)
    finally:
        if build_owner:
            _finish_widgets_build(version)
    return payload


def _remember_widgets_request(requested: set[str], profile: str, limits: dict[str, int]) -> None:
    key = (",".join(sorted(requested)), profile, limits["history"], limits["ratings"], limits["scrobble"])
    with _WARM_LOCK:
        _WARM_REQUESTS[key] = time.time()
        _WARM_REQUESTS.move_to_end(key)
        while len(_WARM_REQUESTS) > _WARM_MAX:
            _WARM_REQUESTS.popitem(last=False)


def _sync_running() -> bool:
    try:
        from api.syncAPI import _is_sync_running

        return bool(_is_sync_running())
    except Exception:
        return False


def _warm_pass() -> None:
    from cw_platform.config_base import load_config

    cutoff = time.time() - _WARM_RETENTION_SECONDS
    with _WARM_LOCK:
        for key in [key for key, seen in _WARM_REQUESTS.items() if seen < cutoff]:
            _WARM_REQUESTS.pop(key, None)
        wanted = list(_WARM_REQUESTS)
    for include, profile, history_limit, ratings_limit, scrobble_limit in wanted:
        if _sync_running():
            return
        try:
            cfg = load_config() or {}
            requested = {part for part in include.split(",") if part}
            limits = {"history": history_limit, "ratings": ratings_limit, "scrobble": scrobble_limit}
            _widgets_payload(cfg, _widgets_version(cfg, requested, profile, limits), requested, profile, limits)
        except Exception as exc:
            try:
                if LOG is not None:
                    LOG.debug("dashboard widgets warm failed", extra={"error": f"{type(exc).__name__}: {exc}"})
            except Exception:
                pass


def _warm_loop() -> None:
    while True:
        time.sleep(_WARM_DELAY_SECONDS)
        with _WARM_LOCK:
            _WARM_STATE["again"] = False
        try:
            _warm_pass()
        finally:
            with _WARM_LOCK:
                if not _WARM_STATE["again"]:
                    _WARM_STATE["running"] = False
                    return


def warm_dashboard_widgets() -> None:
    with _WARM_LOCK:
        if not _WARM_REQUESTS:
            return
        if _WARM_STATE["running"]:
            _WARM_STATE["again"] = True
            return
        _WARM_STATE["running"] = True
    try:
        threading.Thread(target=_warm_loop, name="dashboard-warm", daemon=True).start()
    except Exception:
        with _WARM_LOCK:
            _WARM_STATE["running"] = False


def _on_store_change(_kind: str = "") -> None:
    if _WARM_STATE["listening"] and not _sync_running():
        warm_dashboard_widgets()


def _on_tracker_items_change() -> None:
    _on_store_change("tracker")


def start_widgets_warm() -> None:
    from cw_platform import change_signal
    from cw_platform.tracker_store import add_item_listener

    _WARM_STATE["listening"] = True
    change_signal.subscribe(_on_store_change)
    add_item_listener(_on_tracker_items_change)


def stop_widgets_warm() -> None:
    from cw_platform import change_signal

    _WARM_STATE["listening"] = False
    change_signal.unsubscribe(_on_store_change)


@router.get("/widgets")
@background_view
def dashboard_widgets(
    request: Request = cast(Request, None),
    history_limit: int = Query(8, ge=1, le=24),
    ratings_limit: int = Query(12, ge=1, le=24),
    scrobble_limit: int = Query(8, ge=1, le=24),
    include: str = Query("history,ratings,scrobble"),
    user_profile: str = Query("", alias="user_profile"),
    known_version: str = Query("", alias="known_version"),
) -> JSONResponse:
    try:
        from cw_platform.config_base import load_config
        from api.appAuthAPI import effective_request_profile_id

        requested = {part.strip() for part in include.split(",") if part.strip()}
        cfg = load_config() or {}
        profile = str(effective_request_profile_id(cfg, request, user_profile) or "").strip()
        limits = {
            "history": history_limit,
            "ratings": ratings_limit,
            "scrobble": scrobble_limit,
        }
        version = _widgets_version(cfg, requested, profile, limits)
        _remember_widgets_request(requested, profile, limits)
        if known_version and str(known_version).strip() == version:
            return JSONResponse({"ok": True, "not_modified": True, "version": version}, headers={"Cache-Control": "no-store"})
        payload = _widgets_payload(cfg, version, requested, profile, limits)
        payload["version"] = version
        if profile:
            payload["user_profile"] = profile
        return JSONResponse(payload, headers={"Cache-Control": "no-store"})
    except Exception as exc:
        try:
            if LOG is not None:
                LOG.error(
                    "dashboard widgets payload failed",
                    extra={"error": f"{type(exc).__name__}: {exc}", "traceback": traceback.format_exc()},
                )
        except Exception:
            pass
        return JSONResponse(
            {"ok": False, "error": "dashboard_widgets_failed"},
            status_code=200,
            headers={"Cache-Control": "no-store"},
        )
