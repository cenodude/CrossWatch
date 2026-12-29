from __future__ import annotations

from typing import Callable
from fastapi import FastAPI

from .configAPI import router as config_router
from .healthAPI import router as health_router
from .tlsAPI import router as tls_router
from .maintenanceAPI import router as maintenance_router
from .activityAPI import router as activity_router
from .dashboardAPI import router as dashboard_router
from .metaAPI import router as meta_router
from .animeMappingAPI import router as anime_mapping_router
from .manualAPI import router as manual_router
from .insightAPI import register_insights
from .watchlistAPI import router as watchlist_router
from .playlistsAPI import router as playlists_router
from .trackerAPI import router as tracker_router
from .publishedListsAPI import public_router as published_public_router, router as published_lists_router
from .snapshotsAPI import router as snapshots_router
from .backupsAPI import router as backups_router
from .schedulingAPI import router as scheduling_router
from .probesAPI import (
    register_probes,
    PROBE_CACHE as PROBES_CACHE,
    STATUS_CACHE as PROBES_STATUS_CACHE,
)
from .scrobbleAPI import router as scrobble_router
from .kodiSyncAPI import router as kodi_sync_router
from .fetcherAPI import router as fetcher_router
from .scrobblerManagementAPI import router as scrobbler_management_router
from .authenticationAPI import register_auth
from .wallAPI import register_wall
from .versionAPI import router as version_router
from .editorAPI import router as editor_router
from .interactiveSyncAPI import router as interactive_sync_router
from .eventsAPI import router as events_router
from .logsAPI import router as logs_router
from .mcpAPI import router as mcp_router
from .assistantAPI import router as assistant_router
from .providerInstancesAPI import router as provider_instances_router
from .requestServersAPI import router as request_servers_router
from .downloadsAPI import router as downloads_router
from .myRequestsAPI import router as my_requests_router
from .requestsAPI import router as requests_router
from .playbackProgressAPI import router as playback_progress_router
from .profileAPI import router as profile_router
from .notificationsAPI import router as notifications_router
from .syncAPI import (
    router as sync_router,
    _is_sync_running,
    _load_state,
    api_run_sync,
)

from services.analyzer import router as analyzer_router
from services.export import router as export_router
from services.importer import router as importer_router
from services.plex_history_recovery import router as plex_recovery_router

__all__ = [
    "config_router",
    "health_router",
    "tls_router",
    "maintenance_router",
    "activity_router",
    "dashboard_router",
    "meta_router",
    "anime_mapping_router",
    "manual_router",
    "watchlist_router",
    "playlists_router",
    "published_lists_router",
    "published_public_router",
    "snapshots_router",
    "backups_router",
    "scheduling_router",
    "scrobble_router",
    "scrobbler_management_router",
    "sync_router",
    "version_router",
    "analyzer_router",
    "export_router",
    "importer_router",
    "editor_router",
    "events_router",
    "provider_instances_router",
    "request_servers_router",
    "downloads_router",
    "my_requests_router",
    "requests_router",
    "playback_progress_router",
    "profile_router",
    "notifications_router",
    "register_probes",
    "register_insights",
    "register_wall",
    "register_auth",
    "PROBES_CACHE",
    "PROBES_STATUS_CACHE",
    "_is_sync_running",
    "_load_state",
    "api_run_sync",
    "register",
]

def register(
    app: FastAPI,
    load_config: Callable[[], dict],
    *,
    log_fn: Callable[[str, str], None] | None = None,
) -> None:
    app.include_router(config_router)
    app.include_router(health_router)
    app.include_router(tls_router)
    app.include_router(meta_router)
    app.include_router(anime_mapping_router)
    app.include_router(manual_router)
    app.include_router(watchlist_router)
    app.include_router(published_lists_router)
    app.include_router(published_public_router)
    app.include_router(playlists_router)
    app.include_router(tracker_router)
    app.include_router(snapshots_router)
    app.include_router(backups_router)
    app.include_router(maintenance_router)
    app.include_router(activity_router)
    app.include_router(dashboard_router)
    app.include_router(scheduling_router)
    app.include_router(scrobble_router)
    app.include_router(kodi_sync_router)
    app.include_router(fetcher_router)
    app.include_router(scrobbler_management_router)
    app.include_router(sync_router)
    app.include_router(version_router)
    app.include_router(analyzer_router)
    app.include_router(export_router)
    app.include_router(plex_recovery_router)
    app.include_router(importer_router)
    app.include_router(editor_router)
    app.include_router(interactive_sync_router)
    app.include_router(events_router)
    app.include_router(logs_router)
    app.include_router(mcp_router)
    app.include_router(assistant_router)
    app.include_router(provider_instances_router)
    app.include_router(request_servers_router)
    app.include_router(downloads_router)
    app.include_router(my_requests_router)
    app.include_router(requests_router)
    app.include_router(playback_progress_router)
    app.include_router(profile_router)
    app.include_router(notifications_router)

    register_probes(app, load_config)
    register_insights(app)
    register_wall(app)

    if log_fn is not None:
        register_auth(app, log_fn=log_fn, probe_cache=PROBES_CACHE)
