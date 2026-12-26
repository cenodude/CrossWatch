# api/view_cache.py
# CrossWatch - Opt-in background snapshots for Hub and Tracker reads
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import inspect
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse

from services.view_cache import AIRING_CACHE, CACHE, ViewSuperseded, config_digest, digest

_STABLE_VIEWS = frozenset({"/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist"})
_AGED_VIEWS = _STABLE_VIEWS | {"/api/profile/airing"}
_WATCHED_VIEWS = _STABLE_VIEWS | {"/api/profile/collection", "/api/dashboard/widgets", "/api/state/wall", "/api/insights"}
_STABLE_MAX_AGE = 6 * 60 * 60
_STABLE_FORMAT = 2
_AIRING_FORMAT = 4
_OPTIONAL_ARGUMENTS = frozenset({"missing", "sort", "tracker_status", "tracker_tag", "tracker_instance", "download"})


def _stamp(path: Path) -> tuple[int, int]:
    try:
        stat = path.stat()
        return stat.st_mtime_ns, stat.st_size
    except OSError:
        return 0, 0


def _insights_revision(base: Path) -> Any:
    from cw_platform.event_archive.stats import activity_revision
    from cw_platform.local_db.sync_reports import revision

    return revision(base), activity_revision()


def _settling(raw: Any) -> bool:
    value = raw[1] if isinstance(raw, tuple) and len(raw) > 1 else None
    return isinstance(value, tuple) and bool(value) and value[-1] is True


def _context(request: Request, arguments: dict[str, Any]) -> Any:
    from api import profileAPI
    from api.appAuthAPI import effective_request_profile_id
    from cw_platform.config_base import CONFIG, load_config
    from cw_platform.provider_instances import instances_for_user_profile
    from services import hub_tracker, shelf_store

    ctx = profileAPI._profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg = ctx[0]
    if request.url.path == "/api/profile/watchlist" and ctx[2] != profileAPI.ADMIN_USER_ID and not profileAPI.clean_managed_permissions(ctx[4].get("permissions")).get("watchlist"):
        return JSONResponse({"ok": False, "error": "Watchlist access required"}, status_code=403)
    owner = profileAPI._shelf_owner(ctx)
    path = request.url.path
    profile = effective_request_profile_id(cfg, request, arguments.get("user_profile", ""))
    access = (ctx[2] == profileAPI.ADMIN_USER_ID, profileAPI.clean_managed_permissions(ctx[4].get("permissions")),
              profile, instances_for_user_profile(cfg, profile))
    scope: Any = (str(Path(CONFIG).resolve()), ctx[2], digest(access), profile)
    shelf = lambda: _stamp(shelf_store._path(owner))
    source: Callable[[], Any]
    settling: Callable[[Any], bool] | None = None
    if path.startswith("/api/tracker/"):
        from api import trackerAPI

        _, instance, store = trackerAPI._store(arguments.get("provider_instance") or "default", request, fallback=path.endswith("/summary"))
        user = trackerAPI._user(request)
        allowed = sorted(row["id"] for row in trackerAPI._instances(cfg, user))
        scope = (*scope, instance, str(store.root.resolve()), digest((user.get("profile_id") if user else "", allowed)))
        source = lambda: (store.revision(), shelf())
    else:
        from api.dashboardAPI import _dashboard_widgets_version
        from cw_platform.local_db import state as sqlite_state

        if path == "/api/profile/airing":
            settling = _settling

            def airing_source() -> Any:
                synced = profileAPI.history_cache_version(cfg, "synced", profile)
                scrobble = profileAPI.history_cache_version(cfg, "scrobble", profile)
                ready = profileAPI.history_index_ready(cfg, "synced", profile, synced) and profileAPI.history_index_ready(cfg, "scrobble", profile, scrobble)
                return (_AIRING_FORMAT, synced, scrobble,
                        hub_tracker.revision(cfg, request, arguments.get("user_profile", ""), arguments.get("tracker_instance", "")), not ready)

            source = airing_source
        elif path == "/api/profile/collection":
            unwatched = arguments.get("shelf") == "unwatched"
            settling = _settling

            def collection_source() -> Any:
                synced = profileAPI.history_cache_version(cfg, "synced", profile) if unwatched else None
                ready = profileAPI.collection_index_ready(profile) and (not unwatched or profileAPI.history_index_ready(cfg, "synced", profile, synced))
                return (profileAPI.collection_cache_fingerprint(), shelf(), synced,
                        hub_tracker.revision(cfg, request, arguments.get("user_profile", ""), arguments.get("tracker_instance", "")), not ready)

            source = collection_source
        elif path in {"/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist"}:
            from cw_platform.access_policy import request_user
            from services import profile_history
            from services.request_servers import library
            download = (lambda: library.revision(cfg, request_user(request))) if path.endswith("/watchlist") else str
            kind = arguments.get("source", "synced") if path.endswith("/history") else path.rsplit("/", 1)[1]
            settling = _settling

            def history_source() -> Any:
                version = profileAPI.history_cache_version(cfg, kind, profile)
                if not version:
                    return ""
                ready = profileAPI.history_index_ready(cfg, kind, profile, version) and (
                    profile_history.normalize_source(kind) != "synced" or profileAPI.history_index_ready(cfg, "ratings", profile))
                return (_STABLE_FORMAT, version, hub_tracker.revision(cfg, request, arguments.get("user_profile", ""), arguments.get("tracker_instance", "")), profile_history.review_revision(), download(), not ready)

            source = history_source
        else:
            features = {"history", "ratings", "watchlist", "collection", "progress", "playlists"}
            source = lambda: (sqlite_state.fingerprint(CONFIG, features), _insights_revision(CONFIG) if path == "/api/insights" else None, _dashboard_widgets_version(
                CONFIG, cfg=cfg, requested=features | {"scrobble"}, state_features=features, profile=profile, limits={}))

    from api.versionAPI import CURRENT_VERSION

    config_revision = config_digest(cfg)

    def revision():
        if config_digest(load_config() or {}) != config_revision:
            raise ViewSuperseded("view_scope_changed")
        value = source()
        if value is None or value == "":
            raise RuntimeError("view_source_unavailable")
        return config_revision, value, CURRENT_VERSION

    return Path(CONFIG), scope, revision, settling


def _identity_moved(request: Request) -> bool:
    from api.apiTokensAPI import extract_api_token, resolve_api_token
    from api.appAuthAPI import COOKIE_NAME, current_user
    from cw_platform.config_base import load_config
    from cw_platform.provider_instances import normalize_user_profile_id

    snapshot = getattr(request.state, "cw_user", None)
    if not isinstance(snapshot, dict) or snapshot.get("is_admin"):
        return False
    cfg = load_config() or {}
    raw = extract_api_token(request)
    fresh = resolve_api_token(cfg, raw) if raw else current_user(cfg, request.cookies.get(COOKIE_NAME))
    if not isinstance(fresh, dict) or fresh.get("is_admin"):
        return True
    return normalize_user_profile_id(fresh.get("profile_id")) != normalize_user_profile_id(snapshot.get("profile_id"))


def _watchable(path: str, arguments: dict[str, Any]) -> bool:
    if path not in _WATCHED_VIEWS or str(arguments.get("search") or "").strip():
        return False
    if path in _STABLE_VIEWS and any(arguments.get(name) for name in _OPTIONAL_ARGUMENTS):
        return False
    try:
        return int(arguments.get("page") or 1) <= 1
    except (TypeError, ValueError):
        return False


def background_view(function):
    signature = inspect.signature(function, eval_str=True)

    @wraps(function)
    def wrapped(*args, **kwargs):
        arguments = signature.bind(*args, **kwargs).arguments
        request = arguments.get("request")
        if not isinstance(request, Request) or request.query_params.get("background") != "1" or arguments.get("include_keys") is True:
            return function(*args, **kwargs)
        context = _context(request, arguments)
        if isinstance(context, JSONResponse):
            return context
        base, scope, revision, settling = context
        optional = _OPTIONAL_ARGUMENTS | {"include_keys"} if request.url.path == "/api/profile/ratings" else _OPTIONAL_ARGUMENTS
        query = (request.url.path, {
            key: value for key, value in arguments.items()
            if key not in {"request", "known_version"} and (value or key not in optional)
        })
        build_kwargs = dict(kwargs)
        if "known_version" in build_kwargs:
            build_kwargs["known_version"] = ""
        path = request.url.path
        cache = AIRING_CACHE if path == "/api/profile/airing" else CACHE

        def reload():
            if _identity_moved(request):
                return None
            fresh = _context(request, arguments)
            return None if isinstance(fresh, JSONResponse) else fresh[:3]

        return cache.get(base, scope, query, revision, lambda: function(*args, **build_kwargs), retry=request.query_params.get("retry_view") == "1",
                         max_age=_STABLE_MAX_AGE if path in _AGED_VIEWS else None, reload=reload, watch=_watchable(path, arguments),
                         known=str(request.query_params.get("view_version") or "").strip(), settling=settling)

    setattr(wrapped, "__signature__", signature)
    return wrapped
