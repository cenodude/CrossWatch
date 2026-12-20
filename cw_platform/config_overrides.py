# cw_platform/config_overrides.py
# configuration overrides for migration compatibility and other non-default settings
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations

MIGRATION_OVERRIDE_KEYS: tuple[str, ...] = (
    # Plex
    "plex.watchlist_page_size",
    "plex.watchlist_query_limit",
    "plex.watchlist_write_delay_ms",
    "plex.watchlist_guid_priority",

    # Simkl
    "simkl.rate_limit.post_per_sec",
    "simkl.rate_limit.get_per_sec",

    # MDBList
    "mdblist.rate_limit.post_per_sec",
    "mdblist.rate_limit.get_per_sec",
    "mdblist.ratings_since",
    "mdblist.history_since",

    # AniList
    "anilist.rate_limit.post_per_sec",

    # Trakt
    "trakt.rate_limit.get_per_sec",
    "trakt.rate_limit.post_per_sec",

    # Jellyfin
    "jellyfin.watchlist.watchlist_query_limit",
    "jellyfin.watchlist.watchlist_write_delay_ms",
    "jellyfin.watchlist.watchlist_guid_priority",
    "jellyfin.history.history_query_limit",
    "jellyfin.history.history_write_delay_ms",
    "jellyfin.history.history_guid_priority",
    "jellyfin.ratings.ratings_query_limit",

    # Emby
    "emby.watchlist.watchlist_query_limit",
    "emby.watchlist.watchlist_write_delay_ms",
    "emby.watchlist.watchlist_guid_priority",
    "emby.history.history_query_limit",
    "emby.history.history_write_delay_ms",
    "emby.history.history_guid_priority",
    "emby.ratings.ratings_query_limit",

    # Runtime
    "runtime.snapshot_ttl_sec",
    "runtime.history_timestamp_tolerance_seconds",
)
