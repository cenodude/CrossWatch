# tests/test_local_db_state_roundtrip.py
# CrossWatch - SQLite state round-trip tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3

from cw_platform.local_db import get_conn
from cw_platform.local_db import state as sqlite_state
from cw_platform.local_db import schema as sqlite_schema
from cw_platform.local_db.db import connect
from cw_platform.orchestrator._state_store import StateStore


def test_feature_fingerprint_tracks_changes_without_scanning_items(tmp_path) -> None:
    item = {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}
    def save(items, **kwargs):
        sqlite_state.save_feature_baseline(tmp_path, provider="PLEX", feature="collection", items=items, **kwargs)

    save({"tmdb:1": item})
    conn = get_conn(tmp_path)
    statements = []
    conn.set_trace_callback(statements.append)
    try:
        initial = sqlite_state.fingerprint(tmp_path, {"collection"})
        sqlite_state.fingerprint(tmp_path)
    finally:
        conn.set_trace_callback(None)
    assert not any("baseline_items" in sql.lower() for sql in statements)

    save({"tmdb:1": item}, last_sync_epoch=123)
    sqlite_state.save_feature_baseline(tmp_path, provider="PLEX", feature="history", items={"tmdb:1": item})
    assert sqlite_state.fingerprint(tmp_path, {"collection"}) == initial

    save({"tmdb:1": {**item, "title": "Changed"}})
    updated = sqlite_state.fingerprint(tmp_path, {"collection"})
    assert updated != initial
    save({"tmdb:1": item, "tmdb:2": {**item, "ids": {"tmdb": "2"}}})
    inserted = sqlite_state.fingerprint(tmp_path, {"collection"})
    assert inserted != updated
    sqlite_state.remove_baseline_items(tmp_path, "PLEX", "default", "collection", ["tmdb:2"])
    removed = sqlite_state.fingerprint(tmp_path, {"collection"})
    assert removed != inserted
    sqlite_state.remove_baseline_items(tmp_path, "PLEX", "default", "collection", ["missing"])
    assert sqlite_state.fingerprint(tmp_path, {"collection"}) == removed
    sqlite_state.remove_feature_states(tmp_path, [("PLEX", "default", "collection")])
    assert sqlite_state.fingerprint(tmp_path, {"collection"}) != removed


def test_manual_removal_invalidates_loaded_state(tmp_path) -> None:
    sqlite_state.save_feature_baseline(
        tmp_path, provider="PLEX", feature="history",
        items={"tmdb:1": {"type": "movie", "ids": {"tmdb": "1"}}},
    )
    before = sqlite_state.fingerprint(tmp_path)
    assert sqlite_state.load_state(tmp_path)["providers"]["PLEX"]["history"]["baseline"]["items"]
    sqlite_state.remove_baseline_items(tmp_path, "PLEX", "default", "history", ["tmdb:1"])
    assert sqlite_state.fingerprint(tmp_path) != before
    assert not sqlite_state.load_state(tmp_path)["providers"]["PLEX"]["history"]["baseline"]["items"]


def test_state_database_preserves_current_sync_item_fields(tmp_path) -> None:
    item = {
        "type": "episode",
        "title": "Pilot",
        "_plex_cloud_history": True,
        "year": 2026,
        "season": 1,
        "episode": 2,
        "series_title": "Series",
        "ids": {
            "tmdb": "1",
            "imdb": "tt0000001",
            "tvdb": "2",
            "trakt": "3",
            "simkl": "4",
            "mal": "5",
            "anilist": "6",
            "kitsu": "7",
            "anidb": "8",
            "plex": "9",
            "jellyfin": "10",
            "mdblist": "list",
            "emby": "11",
            "guid": "plex://episode",
            "slug": "pilot",
        },
        "show_ids": {
            "tmdb": "100",
            "imdb": "tt0000100",
            "tvdb": "200",
            "trakt": "300",
            "simkl": "400",
        },
        "watched": True,
        "watched_at": "2026-01-02T03:04:05Z",
        "rating": 8.5,
        "rated_at": "2026-01-03T03:04:05Z",
        "progress_ms": 120000,
        "progress_percent": 45.25,
        "duration_ms": 3600000,
        "progress_at": "2026-01-04T03:04:05Z",
        "progress_at_source": "PLEX",
        "history_id": "history-1",
        "_trakt_history_id": "trakt-history-1",
        "simkl_bucket": "completed",
        "anime_type": "anime",
        "_simkl_episode_number": 12,
        "_floppy_consumption_id": "floppy-consumption-1",
        "_floppy_list_item_id": "floppy-list-1",
        "_floppy_season": 1,
        "_floppy_episode": 2,
        "_trakt_number_abs": 14,
        "_cw_marked": True,
        "_cw_instance": "home",
        "provider_item_id": "provider-item-1",
        "provider_event_id": "provider-event-1",
    }
    state = {
        "providers": {
            "TRAKT": {
                "history": {
                    "baseline": {"items": {"tmdb:1#s01e02": item}},
                    "checkpoint": "checkpoint-1",
                }
            }
        },
        "last_sync_epoch": 123,
    }

    store = StateStore(tmp_path)
    store.save_state(state)
    loaded = store.load_state()

    loaded_item = loaded["providers"]["TRAKT"]["history"]["baseline"]["items"]["tmdb:1#s01e02"]
    assert loaded_item == item
    assert loaded["providers"]["TRAKT"]["history"]["checkpoint"] == "checkpoint-1"
    assert loaded["last_sync_epoch"] == 123


def test_schema_upgrade_adds_collected_at_to_existing_baseline_items(tmp_path) -> None:
    db_path = tmp_path / "old-crosswatch.sqlite3"
    old_schema = sqlite_schema._CREATE_BASELINE_ITEMS.replace("    collected_at             TEXT,\n", "")
    raw = sqlite3.connect(db_path)
    try:
        raw.execute(old_schema)
        raw.commit()
    finally:
        raw.close()

    conn = connect(db_path, base_path=tmp_path)
    try:
        columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(baseline_items)").fetchall()}
    finally:
        conn.close()

    assert "collected_at" in columns


def test_schema_upgrade_preserves_existing_manual_mappings(tmp_path) -> None:
    db_path = tmp_path / "old-manual-policy.sqlite3"
    old_schema = sqlite_schema._CREATE_MANUAL_POLICY_ADD_ITEMS.replace("    collected_at             TEXT,\n", "")
    raw = sqlite3.connect(db_path)
    try:
        raw.execute(sqlite_schema._CREATE_MANUAL_POLICY_FEATURES)
        raw.execute(old_schema)
        raw.execute("INSERT INTO manual_policy_features(id,provider,feature,updated_at) VALUES(1,'SRC','collection',0)")
        raw.execute("INSERT INTO manual_policy_add_items(feature_id,item_key,title,updated_at) VALUES(1,'tmdb:1','Existing mapping',0)")
        raw.commit()
    finally:
        raw.close()
    conn = connect(db_path, base_path=tmp_path)
    try:
        row = conn.execute("SELECT item_key,title,collected_at FROM manual_policy_add_items").fetchone()
        assert tuple(row) == ("tmdb:1", "Existing mapping", None)
    finally:
        conn.close()


def _feature_row_ids(base_path) -> dict[tuple[str, str, str], int]:
    conn = get_conn(base_path)
    assert conn is not None
    rows = conn.execute("SELECT id,provider,instance,feature FROM provider_feature_state").fetchall()
    return {
        (str(row["provider"]), str(row["instance"]), str(row["feature"])): int(row["id"])
        for row in rows
    }


def _baseline_item_rows(base_path, provider="TRAKT", instance="default", feature="watchlist") -> dict[str, dict]:
    conn = get_conn(base_path)
    assert conn is not None
    rows = conn.execute(
        "SELECT b.item_key,b.id,b.updated_at,b.title,p.id AS pfs_id,p.updated_at AS pfs_updated_at,p.checkpoint_text "
        "FROM provider_feature_state p "
        "JOIN baseline_items b ON b.provider_state_id=p.id "
        "WHERE p.provider=? AND p.instance=? AND p.feature=? "
        "ORDER BY b.item_key",
        (provider, instance, feature),
    ).fetchall()
    return {str(row["item_key"]): dict(row) for row in rows}


def test_state_save_keeps_unchanged_feature_rows(tmp_path) -> None:
    store = StateStore(tmp_path)
    store.save_state(
        {
            "providers": {
                "TRAKT": {"watchlist": {"baseline": {"items": {"movie:1": {"title": "One"}}}}},
                "SIMKL": {"ratings": {"baseline": {"items": {"movie:2": {"title": "Two", "rating": 8}}}}},
            },
            "last_sync_epoch": 100,
        }
    )
    before = _feature_row_ids(tmp_path)

    store.save_state(
        {
            "providers": {
                "TRAKT": {
                    "watchlist": {
                        "baseline": {
                            "items": {
                                "movie:1": {"title": "One"},
                                "movie:3": {"title": "Three"},
                            }
                        }
                    }
                },
                "SIMKL": {"ratings": {"baseline": {"items": {"movie:2": {"title": "Two", "rating": 8}}}}},
            },
            "last_sync_epoch": 101,
        }
    )
    after = _feature_row_ids(tmp_path)

    assert after[("SIMKL", "default", "ratings")] == before[("SIMKL", "default", "ratings")]
    assert after[("TRAKT", "default", "watchlist")] == before[("TRAKT", "default", "watchlist")]
    assert store.load_state()["last_sync_epoch"] == 101


def test_feature_save_updates_only_changed_item_rows(tmp_path, monkeypatch) -> None:
    ticks = iter([1000, 2000])
    monkeypatch.setattr(sqlite_state, "_now", lambda: next(ticks))
    store = StateStore(tmp_path)
    store.save_feature_baseline(
        provider="TRAKT",
        feature="watchlist",
        items={
            "movie:1": {"title": "One"},
            "movie:2": {"title": "Two"},
            "movie:3": {"title": "Three"},
        },
    )
    before = _baseline_item_rows(tmp_path)

    store.save_feature_baseline(
        provider="TRAKT",
        feature="watchlist",
        items={
            "movie:1": {"title": "One"},
            "movie:2": {"title": "Two updated"},
            "movie:4": {"title": "Four"},
        },
    )
    after = _baseline_item_rows(tmp_path)

    assert set(after) == {"movie:1", "movie:2", "movie:4"}
    assert after["movie:1"]["id"] == before["movie:1"]["id"]
    assert after["movie:1"]["updated_at"] == before["movie:1"]["updated_at"]
    assert after["movie:2"]["id"] == before["movie:2"]["id"]
    assert after["movie:2"]["updated_at"] == 2000
    assert after["movie:2"]["title"] == "Two updated"
    assert after["movie:4"]["updated_at"] == 2000
    assert after["movie:1"]["pfs_id"] == before["movie:1"]["pfs_id"]


def test_feature_checkpoint_update_does_not_rewrite_item_rows(tmp_path, monkeypatch) -> None:
    ticks = iter([1000, 2000])
    monkeypatch.setattr(sqlite_state, "_now", lambda: next(ticks))
    store = StateStore(tmp_path)
    store.save_feature_baseline(
        provider="TRAKT",
        feature="watchlist",
        items={"movie:1": {"title": "One"}},
        checkpoint="a",
    )
    before = _baseline_item_rows(tmp_path)

    store.save_feature_baseline(
        provider="TRAKT",
        feature="watchlist",
        items={"movie:1": {"title": "One"}},
        checkpoint="b",
    )
    after = _baseline_item_rows(tmp_path)

    assert after["movie:1"]["id"] == before["movie:1"]["id"]
    assert after["movie:1"]["updated_at"] == before["movie:1"]["updated_at"]
    assert after["movie:1"]["pfs_updated_at"] == 2000
    assert after["movie:1"]["checkpoint_text"] == "b"


def test_partial_feature_save_updates_only_target_feature(tmp_path) -> None:
    store = StateStore(tmp_path)
    store.save_state(
        {
            "providers": {
                "TRAKT": {"watchlist": {"baseline": {"items": {"movie:1": {"title": "One"}}}}},
                "SIMKL": {"ratings": {"baseline": {"items": {"movie:2": {"title": "Two", "rating": 8}}}}},
            },
            "last_sync_epoch": 100,
        }
    )
    before = _feature_row_ids(tmp_path)

    store.save_feature_baseline(
        provider="TRAKT",
        feature="watchlist",
        items={"movie:1": {"title": "One"}, "movie:4": {"title": "Four"}},
        last_sync_epoch=200,
    )
    after = _feature_row_ids(tmp_path)
    loaded = store.load_state()

    assert after[("SIMKL", "default", "ratings")] == before[("SIMKL", "default", "ratings")]
    assert set(loaded["providers"]["TRAKT"]["watchlist"]["baseline"]["items"]) == {"movie:1", "movie:4"}
    assert loaded["providers"]["SIMKL"]["ratings"]["baseline"]["items"]["movie:2"]["rating"] == 8
    assert loaded["last_sync_epoch"] == 200


def test_state_feature_read_helpers_load_only_requested_features(tmp_path) -> None:
    store = StateStore(tmp_path)
    store.save_state(
        {
            "providers": {
                "TRAKT": {
                    "watchlist": {"baseline": {"items": {"movie:1": {"title": "One"}}}},
                    "history": {"baseline": {"items": {"movie:2@1700000000": {"title": "Two", "watched_at": "2026-01-01T00:00:00Z"}}}},
                },
                "SIMKL": {
                    "watchlist": {"baseline": {"items": {"show:3": {"title": "Three", "type": "show"}}}},
                    "instances": {
                        "anime": {
                            "watchlist": {"baseline": {"items": {"show:3": {"title": "Three", "type": "show"}}}},
                        }
                    }
                },
            },
            "last_sync_epoch": 300,
        }
    )

    watchlist = store.load_state_features({"watchlist"})
    counts = store.provider_feature_counts("watchlist")

    assert "history" not in watchlist["providers"]["TRAKT"]
    assert set(watchlist["providers"]["TRAKT"]["watchlist"]["baseline"]["items"]) == {"movie:1"}
    assert set(watchlist["providers"]["SIMKL"]["instances"]["anime"]["watchlist"]["baseline"]["items"]) == {"show:3"}
    assert counts["TRAKT"] == 1
    assert counts["SIMKL"] == 1
    assert watchlist["last_sync_epoch"] == 300


def test_scoped_feature_read_loads_one_provider_instance(tmp_path) -> None:
    store = StateStore(tmp_path)
    for provider, instance, key in (("TRAKT", "default", "movie:1"), ("SIMKL", "default", "movie:2"),
                                    ("SIMKL", "anime", "show:3"), ("SIMKL", "alice~1", "movie:4")):
        store.save_feature_baseline(provider=provider, instance=instance, feature="history",
                                    items={key: {"title": key, "watched_at": "2026-01-01T00:00:00Z"}})

    def items(scope):
        return {provider: {inst: set(node["history"]["baseline"]["items"])
                           for inst, node in [("default", data), *(data.get("instances") or {}).items()] if "history" in node}
                for provider, data in store.load_state_features({"history"}, scope=scope)["providers"].items()}

    assert items(("simkl", "anime")) == {"SIMKL": {"anime": {"show:3"}}}
    assert items(("SIMKL", "")) == {"SIMKL": {"default": {"movie:2"}}}
    assert items(("SIMKL", "alice~1")) == {}
    assert items(("PLEX", "default")) == {}


def test_state_database_preserves_collection_media_info(tmp_path) -> None:
    item = {
        "type": "movie",
        "title": "Dune: Part Two",
        "year": 2024,
        "ids": {"tmdb": "693134"},
        "collected_at": "2026-01-02T03:04:05Z",
        "format": "digital",
        "media_info": {"resolution": "uhd_4k", "hdr": "dolby_vision", "audio": "dolby_atmos", "audio_channels": "7.1", "is_3d": True},
    }
    plain = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}}
    state = {"providers": {"PLEX": {"collection": {"baseline": {"items": {"tmdb:693134": item, "tmdb:329865": plain}}}}}}

    store = StateStore(tmp_path)
    store.save_state(state)
    items = store.load_state()["providers"]["PLEX"]["collection"]["baseline"]["items"]

    assert items["tmdb:693134"] == item
    assert items["tmdb:329865"] == plain


def test_schema_upgrade_adds_media_json_to_existing_baseline_tables(tmp_path) -> None:
    db_path = tmp_path / "old-crosswatch.sqlite3"
    raw = sqlite3.connect(db_path)
    try:
        raw.execute(sqlite_schema._CREATE_BASELINE_ITEMS)
        raw.commit()
    finally:
        raw.close()

    conn = connect(db_path, base_path=tmp_path)
    try:
        tables = {table: {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()} for table in ("baseline_items", "pair_baseline_items")}
    finally:
        conn.close()

    assert all("media_json" in columns for columns in tables.values())


def test_cloud_history_column_upgrades_existing_state_schema():
    conn = sqlite3.connect(":memory:")
    sqlite_schema.apply_schema(conn)
    for table in ("baseline_items", "pair_baseline_items"):
        conn.execute(f"ALTER TABLE {table} DROP COLUMN plex_cloud_history")
    conn.execute("DELETE FROM schema_migrations WHERE version=7")
    sqlite_schema.apply_schema(conn)
    sqlite_schema.apply_schema(conn)
    for table in ("baseline_items", "pair_baseline_items"):
        assert "plex_cloud_history" in {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
