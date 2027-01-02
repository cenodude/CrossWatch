# cw_platform/local_db/schema.py
# CrossWatch - Local database schema
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3
import time
from collections.abc import Iterable

SCHEMA_VERSION = 8

ID_KEYS = (
    "tmdb",
    "imdb",
    "tvdb",
    "trakt",
    "simkl",
    "mal",
    "anilist",
    "kitsu",
    "anidb",
    "plex",
    "jellyfin",
    "mdblist",
    "emby",
    "guid",
    "slug",
    "wetrakr",
)


def _id_columns(prefix: str) -> str:
    return ",\n".join(f"    {prefix}_{key} TEXT" for key in ID_KEYS)


_CREATE_SCHEMA_MIGRATIONS = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     INTEGER PRIMARY KEY,
    applied_at  INTEGER NOT NULL,
    name        TEXT NOT NULL
)
"""

_CREATE_STATE_META = """
CREATE TABLE IF NOT EXISTS state_meta (
    key          TEXT PRIMARY KEY,
    value_text   TEXT,
    value_int    INTEGER,
    value_real   REAL,
    value_type   TEXT NOT NULL DEFAULT 'text',
    updated_at   INTEGER NOT NULL
)
"""

_CREATE_LOCAL_META = """
CREATE TABLE IF NOT EXISTS local_meta (
    key          TEXT PRIMARY KEY,
    value_text   TEXT,
    value_int    INTEGER,
    value_real   REAL,
    value_type   TEXT NOT NULL DEFAULT 'text',
    updated_at   INTEGER NOT NULL
)
"""

_CREATE_PROVIDER_FEATURE_STATE = """
CREATE TABLE IF NOT EXISTS provider_feature_state (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    provider          TEXT NOT NULL,
    instance          TEXT NOT NULL DEFAULT 'default',
    feature           TEXT NOT NULL,
    mode              TEXT NOT NULL DEFAULT 'collapsed',
    checkpoint_text   TEXT,
    checkpoint_int    INTEGER,
    checkpoint_real   REAL,
    checkpoint_type   TEXT,
    updated_at        INTEGER NOT NULL,
    UNIQUE(provider, instance, feature)
)
"""

_CREATE_BASELINE_ITEMS = f"""
CREATE TABLE IF NOT EXISTS baseline_items (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_state_id        INTEGER NOT NULL,
    item_key                 TEXT NOT NULL,
    base_key                 TEXT,
    event_key                TEXT,
    media_type               TEXT,
    title                    TEXT,
    year                     INTEGER,
    season                   INTEGER,
    episode                  INTEGER,
    series_title             TEXT,
{_id_columns("ids")},
{_id_columns("show_ids")},
    watched                  INTEGER,
    watched_at               TEXT,
    collected_at             TEXT,
    rating                   REAL,
    rated_at                 TEXT,
    progress_ms              INTEGER,
    progress_percent         REAL,
    duration_ms              INTEGER,
    progress_at              TEXT,
    progress_at_source       TEXT,
    history_id               TEXT,
    trakt_history_id         TEXT,
    simkl_bucket             TEXT,
    anime_type               TEXT,
    simkl_episode_number     INTEGER,
    floppy_consumption_id    TEXT,
    floppy_list_item_id      TEXT,
    floppy_season            INTEGER,
    floppy_episode           INTEGER,
    trakt_number_abs         INTEGER,
    cw_marked                INTEGER,
    cw_instance              TEXT,
    provider_item_id         TEXT,
    provider_event_id        TEXT,
    updated_at               INTEGER NOT NULL,
    UNIQUE(provider_state_id, item_key),
    FOREIGN KEY(provider_state_id) REFERENCES provider_feature_state(id) ON DELETE CASCADE
)
"""

_CREATE_LAST_SYNC_SUMMARY = """
CREATE TABLE IF NOT EXISTS last_sync_summary (
    id             INTEGER PRIMARY KEY CHECK(id=1),
    started_at     INTEGER,
    finished_at    INTEGER,
    updated_at     INTEGER NOT NULL
)
"""

_CREATE_LAST_SYNC_FIELDS = """
CREATE TABLE IF NOT EXISTS last_sync_fields (
    key          TEXT PRIMARY KEY,
    value_text   TEXT,
    value_int    INTEGER,
    value_real   REAL,
    value_type   TEXT NOT NULL DEFAULT 'text',
    updated_at   INTEGER NOT NULL
)
"""

_CREATE_LAST_SYNC_RESULT_METRICS = """
CREATE TABLE IF NOT EXISTS last_sync_result_metrics (
    key          TEXT PRIMARY KEY,
    value_text   TEXT,
    value_int    INTEGER,
    value_real   REAL,
    value_type   TEXT NOT NULL DEFAULT 'text',
    updated_at   INTEGER NOT NULL
)
"""

_CREATE_LAST_SYNC_TIMELINE = """
CREATE TABLE IF NOT EXISTS last_sync_timeline (
    flag        TEXT PRIMARY KEY,
    value       INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL
)
"""

_STATISTICS_TABLES = (
    "statistics_current_providers",
    "statistics_current_members",
    "statistics_alias_owners",
    "statistics_current_aliases",
    "statistics_current_items",
    "statistics_events",
    "statistics_samples",
    "statistics_counters",
    "statistics_last_run",
    "statistics_http_events",
    "statistics_http_counters",
    "statistics_http_last",
    "statistics_feature_totals",
    "statistics_ingested_runs",
    "statistics_meta",
)

_CREATE_MANUAL_POLICY_FEATURES = """
CREATE TABLE IF NOT EXISTS manual_policy_features (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    provider    TEXT NOT NULL,
    instance    TEXT NOT NULL DEFAULT 'default',
    feature     TEXT NOT NULL,
    ordinal     INTEGER NOT NULL DEFAULT 0,
    updated_at  INTEGER NOT NULL,
    UNIQUE(provider, instance, feature)
)
"""

_CREATE_MANUAL_POLICY_BLOCKS = """
CREATE TABLE IF NOT EXISTS manual_policy_blocks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    feature_id  INTEGER NOT NULL,
    item_key    TEXT NOT NULL,
    ordinal     INTEGER NOT NULL DEFAULT 0,
    updated_at  INTEGER NOT NULL,
    UNIQUE(feature_id, item_key),
    FOREIGN KEY(feature_id) REFERENCES manual_policy_features(id) ON DELETE CASCADE
)
"""

_CREATE_MANUAL_POLICY_ADD_ITEMS = f"""
CREATE TABLE IF NOT EXISTS manual_policy_add_items (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    feature_id               INTEGER NOT NULL,
    item_key                 TEXT NOT NULL,
    ordinal                  INTEGER NOT NULL DEFAULT 0,
    media_type               TEXT,
    title                    TEXT,
    name                     TEXT,
    year                     INTEGER,
    season                   INTEGER,
    episode                  INTEGER,
    series_title             TEXT,
    show_title               TEXT,
{_id_columns("ids")},
{_id_columns("show_ids")},
    watched                  INTEGER,
    watched_at               TEXT,
    last_watched_at          TEXT,
    collected_at             TEXT,
    rating                   REAL,
    user_rating              REAL,
    rated_at                 TEXT,
    user_rated_at            TEXT,
    progress_ms              INTEGER,
    progress_percent         REAL,
    duration_ms              INTEGER,
    progress_at              TEXT,
    progress_at_source       TEXT,
    provider_item_id         TEXT,
    provider_event_id        TEXT,
    updated_at               INTEGER NOT NULL,
    UNIQUE(feature_id, item_key),
    FOREIGN KEY(feature_id) REFERENCES manual_policy_features(id) ON DELETE CASCADE
)
"""

_CREATE_WATCHLIST_HIDDEN_ITEMS = """
CREATE TABLE IF NOT EXISTS watchlist_hidden_items (
    item_key    TEXT PRIMARY KEY,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL
)
"""

_CREATE_CURRENTLY_WATCHING_STREAMS = """
CREATE TABLE IF NOT EXISTS currently_watching_streams (
    stream_key         TEXT PRIMARY KEY,
    source             TEXT NOT NULL,
    provider_instance  TEXT,
    media_type         TEXT,
    title              TEXT,
    year               INTEGER,
    season             INTEGER,
    episode            INTEGER,
    progress           INTEGER,
    duration_ms        INTEGER,
    cover              TEXT,
    state              TEXT,
    updated            INTEGER,
    started            INTEGER,
    account            TEXT,
    server_uuid        TEXT,
    session_key        TEXT,
    stored_at          INTEGER NOT NULL
)
"""

_CREATE_CURRENTLY_WATCHING_IDS = """
CREATE TABLE IF NOT EXISTS currently_watching_stream_ids (
    stream_key  TEXT NOT NULL,
    id_type     TEXT NOT NULL,
    id_value    TEXT NOT NULL,
    PRIMARY KEY(stream_key, id_type),
    FOREIGN KEY(stream_key) REFERENCES currently_watching_streams(stream_key) ON DELETE CASCADE
)
"""

_CREATE_ACTIVITY_EVENTS = """
CREATE TABLE IF NOT EXISTS activity_events (
    event_id         TEXT PRIMARY KEY,
    kind             TEXT NOT NULL,
    method           TEXT,
    event            TEXT,
    status           TEXT NOT NULL DEFAULT 'ok',
    source           TEXT,
    source_instance  TEXT,
    target           TEXT,
    target_instance  TEXT,
    media_type       TEXT,
    title            TEXT,
    year             INTEGER,
    season           INTEGER,
    episode          INTEGER,
    progress         INTEGER,
    account          TEXT,
    watched_at       INTEGER,
    captured_at      INTEGER,
    updated_at       INTEGER NOT NULL
)
"""

_CREATE_ACTIVITY_EVENT_IDS = """
CREATE TABLE IF NOT EXISTS activity_event_ids (
    event_id  TEXT NOT NULL,
    id_type   TEXT NOT NULL,
    id_value  TEXT NOT NULL,
    PRIMARY KEY(event_id, id_type),
    FOREIGN KEY(event_id) REFERENCES activity_events(event_id) ON DELETE CASCADE
)
"""

_CREATE_TTL_DEDUPE_ENTRIES = """
CREATE TABLE IF NOT EXISTS ttl_dedupe_entries (
    namespace   TEXT NOT NULL,
    dedupe_key  TEXT NOT NULL,
    seen_at     REAL NOT NULL,
    expires_at  REAL NOT NULL,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY(namespace, dedupe_key)
)
"""

_CREATE_SYNC_RUN_REPORTS = """
CREATE TABLE IF NOT EXISTS sync_run_reports (
    run_id          TEXT PRIMARY KEY,
    started_at      TEXT,
    finished_at     TEXT,
    raw_started_ts  REAL,
    duration_sec    REAL,
    result          TEXT,
    exit_code       INTEGER,
    cmd             TEXT,
    running         INTEGER,
    added_last      INTEGER NOT NULL DEFAULT 0,
    removed_last    INTEGER NOT NULL DEFAULT 0,
    updated_last    INTEGER NOT NULL DEFAULT 0,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
)
"""

_CREATE_SYNC_RUN_TIMELINE = """
CREATE TABLE IF NOT EXISTS sync_run_timeline (
    run_id      TEXT NOT NULL,
    flag        TEXT NOT NULL,
    value       INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY(run_id, flag),
    FOREIGN KEY(run_id) REFERENCES sync_run_reports(run_id) ON DELETE CASCADE
)
"""

_CREATE_SYNC_RUN_PROVIDER_COUNTS = """
CREATE TABLE IF NOT EXISTS sync_run_provider_counts (
    run_id      TEXT NOT NULL,
    phase       TEXT NOT NULL,
    provider    TEXT NOT NULL,
    value       INTEGER NOT NULL DEFAULT 0,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY(run_id, phase, provider),
    FOREIGN KEY(run_id) REFERENCES sync_run_reports(run_id) ON DELETE CASCADE
)
"""

_CREATE_SYNC_RUN_FEATURE_LANES = """
CREATE TABLE IF NOT EXISTS sync_run_feature_lanes (
    run_id      TEXT NOT NULL,
    feature     TEXT NOT NULL,
    enabled     INTEGER NOT NULL DEFAULT 1,
    added       INTEGER NOT NULL DEFAULT 0,
    removed     INTEGER NOT NULL DEFAULT 0,
    updated     INTEGER NOT NULL DEFAULT 0,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY(run_id, feature),
    FOREIGN KEY(run_id) REFERENCES sync_run_reports(run_id) ON DELETE CASCADE
)
"""

_CREATE_SYNC_RUN_SPOTLIGHT_ITEMS = f"""
CREATE TABLE IF NOT EXISTS sync_run_spotlight_items (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         TEXT NOT NULL,
    feature        TEXT NOT NULL,
    bucket         TEXT NOT NULL,
    ordinal        INTEGER NOT NULL DEFAULT 0,
    item_key       TEXT,
    title          TEXT,
    name           TEXT,
    display_title  TEXT,
    media_type     TEXT,
    year           INTEGER,
    season         INTEGER,
    episode        INTEGER,
    series_title   TEXT,
    show_title     TEXT,
    source         TEXT,
    ts             INTEGER,
{_id_columns("ids")},
{_id_columns("show_ids")},
    updated_at     INTEGER NOT NULL,
    FOREIGN KEY(run_id) REFERENCES sync_run_reports(run_id) ON DELETE CASCADE
)
"""

_INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_request_titles_tmdb ON request_titles(tmdb,kind,instance,state) WHERE tmdb<>0",
    "CREATE INDEX IF NOT EXISTS idx_request_titles_tvdb ON request_titles(tvdb,kind,instance,state) WHERE tvdb<>0",
    "CREATE INDEX IF NOT EXISTS idx_request_asks_owner ON request_asks(owner,kind,instance,tmdb)",
    "CREATE INDEX IF NOT EXISTS idx_request_asks_place ON request_asks(kind,instance,tmdb)",
    "CREATE INDEX IF NOT EXISTS idx_pfs_provider_feature ON provider_feature_state(provider, instance, feature)",
    "CREATE INDEX IF NOT EXISTS idx_bi_state_key ON baseline_items(provider_state_id, item_key)",
    "CREATE INDEX IF NOT EXISTS idx_bi_state_base ON baseline_items(provider_state_id, base_key)",
    "CREATE INDEX IF NOT EXISTS idx_bi_state_event ON baseline_items(provider_state_id, event_key)",
    "CREATE INDEX IF NOT EXISTS idx_bi_state_watched ON baseline_items(provider_state_id, watched_at)",
    "CREATE INDEX IF NOT EXISTS idx_manual_policy_feature ON manual_policy_features(provider, instance, feature)",
    "CREATE INDEX IF NOT EXISTS idx_manual_policy_blocks_key ON manual_policy_blocks(item_key)",
    "CREATE INDEX IF NOT EXISTS idx_manual_policy_add_items_key ON manual_policy_add_items(item_key)",
    "CREATE INDEX IF NOT EXISTS idx_watchlist_hidden_updated ON watchlist_hidden_items(updated_at)",
    "CREATE INDEX IF NOT EXISTS idx_cw_streams_updated ON currently_watching_streams(updated)",
    "CREATE INDEX IF NOT EXISTS idx_cw_streams_state_updated ON currently_watching_streams(state, updated)",
    "CREATE INDEX IF NOT EXISTS idx_cw_streams_source_instance ON currently_watching_streams(source, provider_instance)",
    "CREATE INDEX IF NOT EXISTS idx_cw_stream_ids_type_value ON currently_watching_stream_ids(id_type, id_value)",
    "CREATE INDEX IF NOT EXISTS idx_activity_captured ON activity_events(captured_at DESC, watched_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_activity_kind_captured ON activity_events(kind, captured_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_activity_status_captured ON activity_events(status, captured_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_activity_media_captured ON activity_events(media_type, captured_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_activity_ids_type_value ON activity_event_ids(id_type, id_value)",
    "CREATE INDEX IF NOT EXISTS idx_ttl_dedupe_expires ON ttl_dedupe_entries(expires_at)",
    "CREATE INDEX IF NOT EXISTS idx_ttl_dedupe_namespace_seen ON ttl_dedupe_entries(namespace, seen_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_sync_reports_created ON sync_run_reports(created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_sync_feature_run ON sync_run_feature_lanes(feature, run_id)",
    "CREATE INDEX IF NOT EXISTS idx_sync_spotlight_run_feature ON sync_run_spotlight_items(run_id, feature, bucket, ordinal)",
)


_REQUEST_LIBRARY_COLUMNS = (("detailed", "INTEGER NOT NULL DEFAULT 0"), ("edits", "INTEGER NOT NULL DEFAULT 0"), ("options", "TEXT NOT NULL DEFAULT ''"))
_REQUEST_TITLE_COLUMNS = (
    *((name, "TEXT NOT NULL DEFAULT ''") for name in ("title", "sort_title", "find", "imdb", "quality", "folder")),
    ("tags", "TEXT NOT NULL DEFAULT ' '"),
    *((name, "INTEGER NOT NULL DEFAULT 0") for name in ("year", "monitored", "released", "have", "total", "aired", "size", "added", "quality_id", "ended", "new_seasons")),
)


def _ensure_columns(conn: sqlite3.Connection, table: str, columns: Iterable[tuple[str, str]]) -> None:
    known = {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    for column, definition in columns:
        if column not in known:
            _ensure_column(conn, table, column, definition)


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    def exists() -> bool:
        return any(row[1] == column for row in conn.execute(f"PRAGMA table_info({table})").fetchall())

    if exists():
        return
    try:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
    except sqlite3.OperationalError as exc:
        if "duplicate column name" not in str(exc).lower() or not exists():
            raise


def apply_schema(conn: sqlite3.Connection) -> int:
    with conn:
        conn.execute(_CREATE_SCHEMA_MIGRATIONS)
        conn.execute(_CREATE_STATE_META)
        conn.execute(_CREATE_LOCAL_META)
        conn.execute("""CREATE TABLE IF NOT EXISTS media_path_catalogues (
            cache_key TEXT PRIMARY KEY, revision TEXT, refreshed_at REAL NOT NULL,
            items_json TEXT NOT NULL
        )""")
        conn.execute(_CREATE_PROVIDER_FEATURE_STATE)
        conn.execute(_CREATE_BASELINE_ITEMS)
        conn.execute(_CREATE_PROVIDER_FEATURE_STATE.replace("provider_feature_state", "pair_feature_state").replace(
            "provider          TEXT", "pair_scope        TEXT NOT NULL,\n    provider          TEXT"
        ).replace("UNIQUE(provider, instance, feature)", "UNIQUE(pair_scope, provider, instance, feature)"))
        conn.execute(_CREATE_BASELINE_ITEMS.replace("baseline_items", "pair_baseline_items").replace(
            "REFERENCES provider_feature_state", "REFERENCES pair_feature_state"
        ))
        conn.execute("DROP INDEX IF EXISTS idx_pair_items_state_key")
        conn.execute("""CREATE TABLE IF NOT EXISTS pair_scope_owners (
            pair_scope TEXT PRIMARY KEY, pair_id TEXT NOT NULL, feature TEXT NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS pair_scope_moves (
            old_scope TEXT PRIMARY KEY, new_scope TEXT NOT NULL, created_at INTEGER NOT NULL
        )""")
        _ensure_column(conn, "baseline_items", "collected_at", "TEXT")
        for table in ("baseline_items", "pair_baseline_items"):
            _ensure_column(conn, table, "path_metadata_json", "TEXT")
            _ensure_column(conn, table, "media_json", "TEXT")
            _ensure_column(conn, table, "plex_cloud_history", "INTEGER")
            _ensure_column(conn, table, "added_at", "TEXT")
        conn.execute(_CREATE_LAST_SYNC_SUMMARY)
        conn.execute(_CREATE_LAST_SYNC_FIELDS)
        conn.execute(_CREATE_LAST_SYNC_RESULT_METRICS)
        conn.execute(_CREATE_LAST_SYNC_TIMELINE)
        for table in _STATISTICS_TABLES:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        conn.execute(_CREATE_MANUAL_POLICY_FEATURES)
        conn.execute("""CREATE TABLE IF NOT EXISTS manual_policy_pairs (
            pair_id TEXT PRIMARY KEY, policy_json TEXT NOT NULL, updated_at INTEGER NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS episode_group_state (
            pair_scope TEXT NOT NULL, group_id TEXT NOT NULL, state_json TEXT NOT NULL,
            PRIMARY KEY(pair_scope,group_id)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS episode_group_scrobbles (
            pair_scope TEXT NOT NULL, delivery_scope TEXT NOT NULL, state_json TEXT NOT NULL,
            PRIMARY KEY(pair_scope,delivery_scope)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS pair_analyzer_skips (
            pair_scope TEXT NOT NULL, feature TEXT NOT NULL, state_json TEXT NOT NULL, updated_at INTEGER NOT NULL,
            PRIMARY KEY(pair_scope,feature)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS pair_continue_rows (
            pair_scope TEXT NOT NULL, provider TEXT NOT NULL, instance TEXT NOT NULL, state_json TEXT NOT NULL,
            updated_at INTEGER NOT NULL, PRIMARY KEY(pair_scope,provider,instance)
        )""")
        conn.execute(_CREATE_MANUAL_POLICY_BLOCKS)
        conn.execute(_CREATE_MANUAL_POLICY_ADD_ITEMS)
        _ensure_column(conn, "manual_policy_add_items", "collected_at", "TEXT")
        _ensure_column(conn, "manual_policy_features", "mappings_json", "TEXT")
        conn.execute(_CREATE_WATCHLIST_HIDDEN_ITEMS)
        conn.execute("""CREATE TABLE IF NOT EXISTS ignored_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT, batch TEXT NOT NULL, pair_id TEXT NOT NULL, provider TEXT NOT NULL,
            instance TEXT NOT NULL, feature TEXT NOT NULL, kind TEXT NOT NULL, item_key TEXT NOT NULL, media_type TEXT NOT NULL,
            title TEXT NOT NULL, series_title TEXT NOT NULL, year INTEGER, season INTEGER, episode INTEGER, part INTEGER,
            ids_json TEXT NOT NULL, show_ids_json TEXT NOT NULL, events_json TEXT NOT NULL, watched_at INTEGER,
            origin TEXT NOT NULL, identity TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL, used INTEGER NOT NULL DEFAULT 0
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_ignored_scope ON ignored_items(pair_id,provider,instance,feature)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_ignored_batch ON ignored_items(batch)")
        conn.execute("""CREATE TABLE IF NOT EXISTS ignored_releases (
            id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, feature TEXT NOT NULL, rule_json TEXT NOT NULL,
            created_at INTEGER NOT NULL
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_ignored_releases ON ignored_releases(scope,feature)")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_libraries (
            kind TEXT NOT NULL, instance TEXT NOT NULL, address TEXT NOT NULL, checked_at INTEGER NOT NULL,
            changed INTEGER NOT NULL, PRIMARY KEY(kind,instance)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_titles (
            kind TEXT NOT NULL, instance TEXT NOT NULL, item_id INTEGER NOT NULL, tmdb INTEGER NOT NULL, tvdb INTEGER NOT NULL,
            state TEXT NOT NULL, PRIMARY KEY(kind,instance,item_id)
        ) WITHOUT ROWID""")
        _ensure_columns(conn, "request_libraries", _REQUEST_LIBRARY_COLUMNS)
        _ensure_columns(conn, "request_titles", _REQUEST_TITLE_COLUMNS)
        conn.execute("""CREATE TABLE IF NOT EXISTS request_marks (
            profile TEXT NOT NULL, token TEXT NOT NULL, seen INTEGER NOT NULL DEFAULT 0, last_at INTEGER NOT NULL DEFAULT 0,
            rating REAL NOT NULL DEFAULT 0, wanted INTEGER NOT NULL DEFAULT 0, dropped INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(profile,token)
        ) WITHOUT ROWID""")
        conn.execute("CREATE TABLE IF NOT EXISTS request_mark_sources (profile TEXT PRIMARY KEY, signal TEXT NOT NULL) WITHOUT ROWID")
        conn.execute("CREATE TABLE IF NOT EXISTS request_filters (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, query TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS request_hidden_notes (kind TEXT NOT NULL, instance TEXT NOT NULL, text TEXT NOT NULL, PRIMARY KEY(kind,instance,text)) WITHOUT ROWID")
        conn.execute("""CREATE TABLE IF NOT EXISTS discover_hidden (
            profile TEXT NOT NULL, token TEXT NOT NULL, title TEXT NOT NULL, year INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY(profile,token)
        ) WITHOUT ROWID""")
        conn.execute("CREATE TABLE IF NOT EXISTS discover_picks (profile TEXT PRIMARY KEY, signal TEXT NOT NULL, body TEXT NOT NULL) WITHOUT ROWID")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_dropped (
            kind TEXT NOT NULL, instance TEXT NOT NULL, title_key TEXT NOT NULL, address TEXT NOT NULL, item_id INTEGER NOT NULL,
            tmdb INTEGER NOT NULL, tvdb INTEGER NOT NULL, state INTEGER NOT NULL, PRIMARY KEY(kind,instance,title_key)
        ) WITHOUT ROWID""")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_autopilot_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, rule TEXT NOT NULL, kind TEXT NOT NULL, instance TEXT NOT NULL,
            media TEXT NOT NULL, outcome TEXT NOT NULL, reason TEXT NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_autopilot_seen (
            rule TEXT NOT NULL, kind TEXT NOT NULL, instance TEXT NOT NULL, item TEXT NOT NULL, at INTEGER NOT NULL,
            PRIMARY KEY(rule,kind,instance,item)
        ) WITHOUT ROWID""")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_watchlist (
            account TEXT NOT NULL, item TEXT NOT NULL, kind TEXT NOT NULL, tmdb INTEGER NOT NULL, tvdb INTEGER NOT NULL, imdb TEXT NOT NULL,
            state TEXT NOT NULL, reason TEXT NOT NULL, title TEXT NOT NULL, year INTEGER NOT NULL, ids TEXT NOT NULL, at INTEGER NOT NULL,
            gone INTEGER NOT NULL, tried INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(account,item)
        ) WITHOUT ROWID""")
        _ensure_column(conn, "request_watchlist", "tried", "INTEGER NOT NULL DEFAULT 0")
        for name, real in (("tmdb", "tmdb>0"), ("tvdb", "tvdb>0"), ("imdb", "imdb<>''"), ("state", "state<>'old'")):
            conn.execute(f"CREATE INDEX IF NOT EXISTS idx_request_watchlist_{name} ON request_watchlist({name}) WHERE {real}")
        conn.execute("CREATE TABLE IF NOT EXISTS request_watchlist_accounts (account TEXT PRIMARY KEY, since INTEGER NOT NULL, marker INTEGER NOT NULL) WITHOUT ROWID")
        conn.execute("""CREATE TABLE IF NOT EXISTS request_asks (
            id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL, instance TEXT NOT NULL,
            media_type TEXT NOT NULL, tmdb INTEGER NOT NULL, tvdb INTEGER NOT NULL, title TEXT NOT NULL, year INTEGER NOT NULL,
            parts TEXT NOT NULL, via TEXT NOT NULL, asked_at INTEGER NOT NULL, state TEXT NOT NULL, have INTEGER NOT NULL DEFAULT 0,
            total INTEGER NOT NULL DEFAULT 0, more INTEGER NOT NULL DEFAULT 0, day TEXT NOT NULL DEFAULT '', got TEXT NOT NULL DEFAULT '',
            done_at INTEGER NOT NULL DEFAULT 0, checked_at INTEGER NOT NULL DEFAULT 0
        )""")
        conn.execute(_CREATE_CURRENTLY_WATCHING_STREAMS)
        conn.execute(_CREATE_CURRENTLY_WATCHING_IDS)
        conn.execute(_CREATE_ACTIVITY_EVENTS)
        conn.execute(_CREATE_ACTIVITY_EVENT_IDS)
        conn.execute(_CREATE_TTL_DEDUPE_ENTRIES)
        conn.execute(_CREATE_SYNC_RUN_REPORTS)
        _ensure_column(conn, "sync_run_reports", "pair_summary_json", "TEXT")
        conn.execute(_CREATE_SYNC_RUN_TIMELINE)
        conn.execute(_CREATE_SYNC_RUN_PROVIDER_COUNTS)
        conn.execute(_CREATE_SYNC_RUN_FEATURE_LANES)
        conn.execute(_CREATE_SYNC_RUN_SPOTLIGHT_ITEMS)
        _ensure_column(conn, "sync_run_spotlight_items", "rating", "TEXT")
        for table in ("baseline_items", "pair_baseline_items", "manual_policy_add_items", "sync_run_spotlight_items"):
            for prefix in ("ids", "show_ids"):
                _ensure_column(conn, table, f"{prefix}_wetrakr", "TEXT")
        for stmt in _INDEXES:
            conn.execute(stmt)
        if conn.execute("SELECT 1 FROM schema_migrations WHERE version=?", (SCHEMA_VERSION,)).fetchone() is None:
            conn.execute(
                "INSERT OR IGNORE INTO schema_migrations(version, applied_at, name) VALUES(?,?,?)",
                (SCHEMA_VERSION, int(time.time()), "local_state"),
            )
    return SCHEMA_VERSION
