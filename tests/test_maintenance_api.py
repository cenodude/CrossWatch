from __future__ import annotations

import json
from importlib import import_module
from types import SimpleNamespace

import pytest

from api import maintenanceAPI
from cw_platform.local_db.legacy_files import STATE_JSON, legacy_path, legacy_root
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.tracker_store import TrackerStore


def _save_state(base, payload) -> None:
    StateStore(base).save_state(payload)


def _load_state(base) -> dict:
    return StateStore(base).load_state()


def test_clear_provider_cache_preserves_user_runtime_files(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()

    preserved = {
        "plex_recovery.sqlite3",
        "plex_recovery.sqlite3-journal",
        "plex_recovery.sqlite3-wal",
        "plex_recovery.sqlite3-shm",
        "fetcher.sqlite3",
        "fetcher.sqlite3-journal",
        "notifications.sqlite3",
        "notifications.sqlite3-journal",
        "notifications.sqlite3-wal",
        "notifications.sqlite3-shm",
        "playlists_state.json",
        "anilist_show_scores.json",
        "kodi_addon.json",
        "stremio_addon.json",
        "shelf.json",
    }
    sync_recovery_state = {
        "auto_remove_seen.json",
        "watchlist_wl_autoremove.json",
        "activity_history.json",
        "plex_history.default.phantoms.json",
        "plex_history.default.last_success.json",
        "emby.health.shadow.json",
        "trakt_dropped.index.json",
        "currently_watching.json",
    }
    sync_owned_state = {
        "tombstones.json",
        "trakt_history.unresolved.json",
    }

    for name in preserved | sync_recovery_state | sync_owned_state:
        (state_dir / name).write_text("{}", encoding="utf-8")

    identity_dir = state_dir / "id"
    identity_dir.mkdir()
    (identity_dir / "index.json").write_text("{}", encoding="utf-8")

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    inventory = maintenanceAPI._scan_provider_cache()
    assert not preserved.intersection(item["name"] for item in inventory["files"])
    assert inventory["preserved"] == len(preserved)
    removed = set(maintenanceAPI._clear_cw_state_files())

    assert removed == sync_recovery_state
    assert all((state_dir / name).exists() for name in preserved)
    assert (identity_dir / "index.json").exists()


def test_clear_cache_also_removes_provider_cache_subfolders(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    cleared = [
        state_dir / "playlist_memo" / "trakt.aaaa.bbbb.json",
        state_dir / "playlist_memo" / "lists" / "trakt.aaaa.json",
        state_dir / "punchplay" / "written.cccc.history.json",
        tmp_path / "state" / "movieparadise" / "dddd.capture.json",
        tmp_path / "state" / "bingebase" / "eeee.capture.json",
    ]
    kept = [
        state_dir / "punchplay" / "feed.cccc.json",
        tmp_path / "state" / "movieparadise" / "dddd.json",
        tmp_path / "state" / "bingebase" / "eeee.json",
    ]
    for path in cleared + kept:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path, state_dir, None))

    scanned = {item["name"] for item in maintenanceAPI._scan_provider_cache()["files"]}
    assert {p.name for p in cleared} <= scanned
    assert not {p.name for p in kept} & scanned
    removed = set(maintenanceAPI._clear_cw_state_files())

    assert removed == {p.name for p in cleared}
    assert not any(p.exists() for p in cleared)
    assert all(p.exists() for p in kept)


def test_clear_provider_cache_returns_cleanup_receipt(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    (state_dir / "emby.health.shadow.json").write_bytes(b"12345")
    (state_dir / "currently_watching.json").write_bytes(b"keep")

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.clear_cache()

    assert result["ok"] is True
    assert result["summary"] == {
        "removed_files": 2,
        "removed_items": 0,
        "freed_bytes": 9,
    }
    assert not (state_dir / "currently_watching.json").exists()


def test_clear_state_returns_cleanup_receipt(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    _save_state(tmp_path, {"providers": {"TRAKT": {"watchlist": {"baseline": {"items": {"a": {"title": "A"}}}}}}})

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.clear_state_minimal()

    assert result["ok"] is True
    assert result["existed"] is True
    assert result["summary"]["removed_items"] == 0
    assert _load_state(tmp_path)["providers"] == {}
    assert not legacy_path(tmp_path, STATE_JSON).exists()


def test_metadata_action_status_reports_recursive_storage(tmp_path, monkeypatch) -> None:
    cache_dir = tmp_path / "cache"
    nested = cache_dir / "artwork" / "posters"
    nested.mkdir(parents=True)
    (nested / "one.jpg").write_bytes(b"x" * 1536)
    (cache_dir / "metadata.json").write_bytes(b"{}")
    state_dir = tmp_path / ".cw_state"

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (
            cache_dir,
            tmp_path,
            state_dir,
            None,
        ),
    )

    result = maintenanceAPI.maintenance_action_status("metadata")
    metrics = {item["label"]: item for item in result["metrics"]}

    assert result["ok"] is True
    assert metrics["Cached files"]["value"] == 2
    assert metrics["Cache storage"]["value"] == 1538
    assert metrics["Cache storage"]["format"] == "bytes"


def test_clear_metadata_cache_receipt_includes_nested_files(tmp_path, monkeypatch) -> None:
    cache_dir = tmp_path / "cache"
    nested = cache_dir / "artwork" / "posters"
    nested.mkdir(parents=True)
    (nested / "one.jpg").write_bytes(b"x" * 1536)
    (cache_dir / "metadata.json").write_bytes(b"{}")

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (cache_dir, tmp_path, tmp_path / ".cw_state", None),
    )

    result = maintenanceAPI.clear_metadata_cache()

    assert result["ok"] is True
    assert result["summary"] == {
        "removed_files": 2,
        "removed_items": 0,
        "freed_bytes": 1538,
    }


def test_state_action_status_counts_provider_feature_baselines(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    state = {
        "providers": {
            "TRAKT": {
                "history": {"baseline": {"items": {}}},
                "watchlist": {"baseline": {"items": {}}},
            },
            "PLEX": {
                "ratings": {"baseline": {"items": {}}},
            },
        }
    }
    _save_state(tmp_path, state)

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (
            tmp_path / "cache",
            tmp_path,
            state_dir,
            None,
        ),
    )

    result = maintenanceAPI.maintenance_action_status("state")
    metrics = {item["label"]: item["value"] for item in result["metrics"]}

    assert metrics["Providers"] == 2
    assert metrics["Feature baselines"] == 3
    assert metrics["State storage"] > 0


def test_state_file_action_status_reports_largest_baseline(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    state = {
        "providers": {
            "TRAKT": {
                "history": {"baseline": {"items": {"a": {}, "b": {}}}},
            },
            "SIMKL": {
                "watchlist": {"baseline": {"items": {"c": {}}}},
            },
        }
    }
    _save_state(tmp_path, state)

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (
            tmp_path / "cache",
            tmp_path,
            state_dir,
            None,
        ),
    )

    result = maintenanceAPI.maintenance_action_status("state-file")
    metrics = {item["label"]: item["value"] for item in result["metrics"]}

    assert result["ok"] is True
    assert metrics["Providers"] == 2
    assert metrics["Feature baselines"] == 2
    assert metrics["Baseline items"] == 3
    assert metrics["Largest baseline"] == "TRAKT history"


def test_database_health_action_status_reports_local_db_counts(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    _save_state(
        tmp_path,
        {"providers": {"TRAKT": {"watchlist": {"baseline": {"items": {"a": {"title": "A"}}}}}}},
    )

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (
            tmp_path / "cache",
            tmp_path,
            state_dir,
            None,
        ),
    )

    result = maintenanceAPI.maintenance_action_status("database-health")
    metrics = {item["label"]: item["value"] for item in result["metrics"]}

    assert result["ok"] is True
    assert metrics["Integrity"] == "ok"
    assert metrics["Feature baselines"] == 1
    assert metrics["Baseline items"] == 1
    assert metrics["Orphan rows"] == 0


def test_database_health_endpoint_is_read_only(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    _save_state(
        tmp_path,
        {"providers": {"TRAKT": {"watchlist": {"baseline": {"items": {"a": {"title": "A"}}}}}}},
    )

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.maintenance_database_health()

    assert result["ok"] is True
    assert result["healthy"] is True
    assert result["table_counts"]["provider_feature_state"] == 1
    assert _load_state(tmp_path)["providers"]["TRAKT"]["watchlist"]["baseline"]["items"]["a"]["title"] == "A"


def _rebuild_setup(tmp_path, monkeypatch, running: bool = False):
    import sqlite3

    from cw_platform.local_db.db import close_conn, crosswatch_db_path

    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    _save_state(
        tmp_path,
        {"providers": {"TRAKT": {"watchlist": {"baseline": {"items": {"a": {"title": "A"}}}}}}},
    )
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path, state_dir, None))
    monkeypatch.setattr("api.syncAPI._is_sync_running", lambda: running)
    return sqlite3, close_conn, crosswatch_db_path(tmp_path)


def test_database_rebuild_needs_confirmation(tmp_path, monkeypatch) -> None:
    _, _, db_path = _rebuild_setup(tmp_path, monkeypatch)

    assert maintenanceAPI.maintenance_database_rebuild({}) == {"ok": False, "error": "confirmation_required", "confirm": False}
    assert _load_state(tmp_path)["providers"]["TRAKT"]["watchlist"]["baseline"]["items"]["a"]["title"] == "A"
    assert not (db_path.parent / "backups").exists()


def test_database_rebuild_is_refused_while_a_sync_runs(tmp_path, monkeypatch) -> None:
    _, _, db_path = _rebuild_setup(tmp_path, monkeypatch, running=True)

    assert maintenanceAPI.maintenance_database_rebuild({"confirm": True}) == {"ok": False, "error": "sync_running"}
    assert not (db_path.parent / "backups").exists()


def test_database_rebuild_backs_up_files_and_starts_fresh(tmp_path, monkeypatch) -> None:
    sqlite3, close_conn, db_path = _rebuild_setup(tmp_path, monkeypatch)

    result = maintenanceAPI.maintenance_database_rebuild({"confirm": True})

    assert result["ok"] is True
    backup = result["backup"]
    assert backup and backup.startswith(str(db_path.parent / "backups" / "crosswatch-"))
    assert backup in result["moved"]
    assert _load_state(tmp_path).get("providers") in (None, {})
    old = sqlite3.connect(backup)
    try:
        assert old.execute("SELECT COUNT(*) FROM baseline_items").fetchone()[0] == 1
    finally:
        old.close()
    close_conn()


def test_database_rebuild_action_status_describes_the_backup(tmp_path, monkeypatch) -> None:
    _rebuild_setup(tmp_path, monkeypatch)

    result = maintenanceAPI.maintenance_action_status("database-rebuild")
    metrics = {item["label"]: item["value"] for item in result["metrics"]}

    assert result["title"] == "Rebuild local database"
    assert ".cw_databases/backups" in result["note"]
    assert metrics["Database size"] > 0
    assert metrics["Active writes"] == 0


def test_compact_state_file_creates_backup_and_rewrites_database(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    payload = {"providers": {"TRAKT": {"watchlist": {"baseline": {"items": {"a": {"title": "A", "type": "movie", "ids": {}}}}}}}}
    state_path = legacy_path(tmp_path, STATE_JSON)
    _save_state(tmp_path, payload)
    backups: list[dict] = []

    def fake_backup(**kwargs):
        backups.append(kwargs)
        return {"ok": True, "path": "2026/pre-state-compact.zip"}

    import services.backups as backups_svc

    monkeypatch.setattr(backups_svc, "create_backup", fake_backup)
    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.compact_state_file()

    assert result["ok"] is True
    assert result["backup"]["path"] == "2026/pre-state-compact.zip"
    assert backups and backups[0]["scope"] == "app_state"
    assert backups[0]["trigger"] == "maintenance_state_compact"
    assert not state_path.exists()
    assert _load_state(tmp_path)["providers"]["TRAKT"]["watchlist"]["baseline"]["items"]["a"]["title"] == "A"


def test_compact_state_file_returns_missing_without_database_or_legacy_state(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()

    def fail_backup(**_kwargs):
        raise AssertionError("backup should not be created without state")

    import services.backups as backups_svc

    monkeypatch.setattr(backups_svc, "create_backup", fail_backup)
    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.compact_state_file()

    assert result["ok"] is True
    assert result["existed"] is False


def test_prune_state_file_reports_stale_baselines(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    payload = {
        "providers": {
            "TRAKT": {"watchlist": {"baseline": {"items": {"a": {}}}}},
            "SIMKL": {"history": {"baseline": {"items": {"b": {}}}}},
            "PLEX": {"history": {"baseline": {"items": {"c": {}}}}},
        }
    }
    _save_state(tmp_path, payload)
    cfg = {"pairs": [{"source": "SIMKL", "target": "TRAKT"}]}

    monkeypatch.setattr(maintenanceAPI, "_load_config_for_state_prune", lambda _config_dir: cfg)
    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.maintenance_action_status("state-file-prune")
    metrics = {item["label"]: item["value"] for item in result["metrics"]}

    assert result["ok"] is True
    assert metrics["Stale providers"] == 1
    assert metrics["Stale baselines"] == 1
    assert metrics["Stale items"] == 1


def test_prune_state_file_creates_backup_and_removes_unconfigured_state(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    payload = {
        "providers": {
            "TRAKT": {"watchlist": {"baseline": {"items": {"keep-trakt": {}}}}},
            "SIMKL": {"history": {"baseline": {"items": {"keep-simkl": {}}}}},
            "PLEX": {"history": {"baseline": {"items": {"drop-plex": {}}}}},
            "JELLYFIN": {
                "instances": {
                    "home": {"history": {"baseline": {"items": {"keep-jf": {}}}}},
                    "old": {"history": {"baseline": {"items": {"drop-jf": {}}}}},
                }
            },
            "MDBLIST": {"ratings": {"baseline": {"items": {"keep-mdblist": {}}}}},
        }
    }
    state_path = legacy_path(tmp_path, STATE_JSON)
    _save_state(tmp_path, payload)
    cfg = {
        "pairs": [{"source": "SIMKL", "target": "TRAKT"}],
        "scrobble": {
            "watch": {
                "routes": [
                    {"provider": "jellyfin", "provider_instance": "home", "sink": "mdblist"}
                ]
            }
        },
    }
    backups: list[dict] = []

    def fake_backup(**kwargs):
        backups.append(kwargs)
        return {"ok": True, "path": "2026/pre-state-prune.zip"}

    import services.backups as backups_svc

    monkeypatch.setattr(backups_svc, "create_backup", fake_backup)
    monkeypatch.setattr(maintenanceAPI, "_load_config_for_state_prune", lambda _config_dir: cfg)
    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.prune_state_file()
    pruned = _load_state(tmp_path)

    assert result["ok"] is True
    assert result["backup"]["path"] == "2026/pre-state-prune.zip"
    assert backups and backups[0]["trigger"] == "maintenance_state_prune"
    assert result["removed"]["removed_providers"] == 1
    assert result["removed"]["removed_instances"] == 1
    assert result["removed"]["removed_baselines"] == 2
    assert result["removed"]["removed_items"] == 2
    assert "PLEX" not in pruned["providers"]
    assert "old" not in pruned["providers"]["JELLYFIN"]["instances"]
    assert "home" in pruned["providers"]["JELLYFIN"]["instances"]
    assert "TRAKT" in pruned["providers"]
    assert "SIMKL" in pruned["providers"]
    assert "MDBLIST" in pruned["providers"]
    assert not state_path.exists()


def test_clear_provider_cache_preserves_pair_scoped_history_mapping_state(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()

    sync_owned_state = {
        "trakt_history.pair_alias.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.source_alias.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.anime_episode_alias.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.anime_episode_map.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.anime_resolve.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.unresolved.one-way_SIMKL_default-TRAKT_default_p1.json",
        "trakt_history.unresolved.pending.one-way_SIMKL_default-TRAKT_default_p1.json",
        "trakt.history.cache.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl.history.cache.one-way_SIMKL_default-TRAKT_default_p1.json",
        "plex_history.playback.owner.digest.cw2_test_pair.json",
        "watermarks.json",
        "tombstones.json",
    }
    runtime_cache = {
        "auto_remove_seen.json",
        "watchlist_wl_autoremove.json",
        "activity_history.json",
        "simkl_history.unscoped.flap.json",
        "plex_history.default.phantoms.json",
        "emby.health.shadow.json",
        "currently_watching.json",
    }
    preserved = {"anime_mapping_overrides.json"}

    for name in sync_owned_state | runtime_cache | preserved:
        (state_dir / name).write_text("{}", encoding="utf-8")

    identity_dir = state_dir / "id"
    identity_dir.mkdir()
    (identity_dir / "index.json").write_text("{}", encoding="utf-8")

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    scanned = {item["name"] for item in maintenanceAPI._scan_provider_cache()["files"]}
    assert scanned == runtime_cache

    result = maintenanceAPI.clear_cache()

    assert result["ok"] is True
    assert set(result["removed"]) == runtime_cache
    for name in sync_owned_state | preserved:
        assert (state_dir / name).exists()
    for name in runtime_cache:
        assert not (state_dir / name).exists()
    assert (identity_dir / "index.json").exists()


def _seed_rebuild_state(state_dir):
    scoped = {
        "trakt_history.pair_alias.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.source_alias.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.anime_episode_alias.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.anime_episode_map.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.anime_resolve.one-way_SIMKL_default-TRAKT_default_p1.json",
        "simkl_history.unresolved.one-way_SIMKL_default-TRAKT_default_p1.json",
        "trakt_history.unresolved.pending.one-way_SIMKL_default-TRAKT_default_p1.json",
        "trakt.history.cache.one-way_SIMKL_default-TRAKT_default_p1.json",
        "plex_history.playback.owner.digest.cw2_test_pair.json",
        "watermarks.json",
        "tombstones.json",
    }
    unrelated = {
        "activity_history.json",
        "currently_watching.json",
        "auto_remove_seen.json",
        "watchlist_wl_autoremove.json",
        "emby.health.shadow.json",
        "plex_history.default.phantoms.json",
        "simkl_history.unscoped.flap.json",
    }
    for name in scoped | unrelated:
        (state_dir / name).write_text("{}", encoding="utf-8")
    return scoped, unrelated


def test_rebuild_sync_state_removes_pair_scoped_history_mapping_files(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    scoped, unrelated = _seed_rebuild_state(state_dir)
    moved_legacy = {
        "activity_history.json",
        "currently_watching.json",
        "auto_remove_seen.json",
        "watchlist_wl_autoremove.json",
    }
    provider_runtime = unrelated - moved_legacy
    legacy_path(tmp_path, STATE_JSON).write_text("{}", encoding="utf-8")

    identity_dir = state_dir / "id"
    identity_dir.mkdir()
    (identity_dir / "index.json").write_text("{}", encoding="utf-8")

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    result = maintenanceAPI.clear_state_minimal()

    assert result["ok"] is True
    assert not legacy_path(tmp_path, STATE_JSON).exists()
    assert set(result["removed_sync_state"]) == scoped
    for name in scoped:
        assert not (state_dir / name).exists()
    for name in provider_runtime:
        assert (state_dir / name).exists()
    for name in moved_legacy:
        assert not (state_dir / name).exists()
        assert (legacy_root(tmp_path) / ".cw_state" / name).exists()
    assert (identity_dir / "index.json").exists()


def test_rebuild_sync_state_reports_pair_mapping_metric(tmp_path, monkeypatch) -> None:
    state_dir = tmp_path / ".cw_state"
    state_dir.mkdir()
    scoped, _ = _seed_rebuild_state(state_dir)
    legacy_path(tmp_path, STATE_JSON).write_text("{}", encoding="utf-8")

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, state_dir, None),
    )

    status = maintenanceAPI.maintenance_action_status("state")

    metric = next(m for m in status["metrics"] if m["label"] == "Pair mapping files")
    assert metric["value"] == len(scoped)


def test_crosswatch_tracker_clear_rejects_profile_path_input(tmp_path, monkeypatch) -> None:
    root = tmp_path / ".cw_provider"
    snaps = root / "snapshots"
    profile_root = root / "profiles" / "CW-P01"
    outside = tmp_path / "outside"
    snaps.mkdir(parents=True)
    profile_root.mkdir(parents=True)
    outside.mkdir()
    (root / "watchlist.json").write_text("{}", encoding="utf-8")
    (snaps / "20260101T000000Z-watchlist.json").write_text("{}", encoding="utf-8")
    (profile_root / "watchlist.json").write_text("{}", encoding="utf-8")
    (outside / "watchlist.json").write_text("{}", encoding="utf-8")
    (tmp_path / "config.json").write_text(
        json.dumps({"crosswatch": {"root_dir": str(root), "instances": {"CW-P01": {}}}}),
        encoding="utf-8",
    )

    monkeypatch.setattr(
        maintenanceAPI,
        "_cw",
        lambda: (tmp_path / "cache", tmp_path, tmp_path / ".cw_state", None),
    )

    result = maintenanceAPI.crosswatch_tracker_clear(
        clear_state=True,
        clear_snapshots=True,
        provider_instance="../outside",
        clear_notes=False,
    )

    assert result["ok"] is True
    assert result["provider_instance"] == "default"
    # Feature state is emptied in place so the tracker cannot restore it from a snapshot.
    assert TrackerStore(root).read_current("watchlist")["items"] == {}
    assert TrackerStore(root).restore_points("watchlist") == []
    assert (profile_root / "watchlist.json").exists()
    assert (outside / "watchlist.json").exists()


@pytest.mark.parametrize("feature", ["history", "ratings", "watchlist", "progress", "collection"])
@pytest.mark.parametrize("pair_scoped", [False, True])
@pytest.mark.parametrize("instance", ["default", "CW-P01"])
def test_tracker_clear_keeps_missing_state_empty_with_retained_snapshots(
    tmp_path, monkeypatch, feature, pair_scoped, instance,
) -> None:
    base = tmp_path / ".cw_provider"
    profile = base / "profiles" / "CW-P01"
    root, other = (base, profile) if instance == "default" else (profile, base)
    snapshots = root / "snapshots"
    snapshots.mkdir(parents=True)
    other.mkdir(parents=True, exist_ok=True)
    item = {
        "type": "movie", "ids": {"tmdb": "1"}, "watched_at": "2026-09-19T12:00:00Z",
        "rating": 8, "progress_percent": 20,
    }
    payload = json.dumps({"ts": 1, "items": {"tmdb:1": item}})
    snapshot = snapshots / f"20260919T120000Z-{feature}.json"
    snapshot.write_text(payload, encoding="utf-8")
    other_state = other / f"{feature}.json"
    other_state.write_text(payload, encoding="utf-8")
    (tmp_path / "config.json").write_text(
        json.dumps({"crosswatch": {"root_dir": str(base), "instances": {"CW-P01": {}}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path, tmp_path / ".cw_state", None))
    monkeypatch.setattr(maintenanceAPI, "clear_caches", lambda: None)
    monkeypatch.setattr(maintenanceAPI, "release_memory", lambda: None)
    monkeypatch.setenv("CW_CROSSWATCH_PAIR_SCOPED", "1" if pair_scoped else "0")
    monkeypatch.setenv("CW_PAIR_SCOPE", "test-pair")
    monkeypatch.setenv("CW_PAIR_SRC", "SIMKL")
    monkeypatch.delenv("CW_CAPTURE_MODE", raising=False)
    module = import_module(f"providers.sync.crosswatch._{feature}")
    adapter = SimpleNamespace(cfg=SimpleNamespace(base_path=root, auto_snapshot=False), config={"_cw_readonly": True})
    assert module._load_state(adapter)["items"]
    assert not TrackerStore(root).has_state(feature)

    result = maintenanceAPI.crosswatch_tracker_clear(clear_state=True, clear_snapshots=False, provider_instance=instance, clear_notes=False)

    assert result["ok"] is True
    assert f"{feature}.json" in result["removed"]["emptied_state_files"]
    assert module._load_state(adapter)["items"] == {}
    assert TrackerStore(root).read_restore_point(feature, snapshot.name)["items"] == {"tmdb:1": item}
    assert other_state.read_text(encoding="utf-8") == payload
    if feature == "history":
        adapter.config = {}
        assert module.add(adapter, [item]) == (1, [])
        assert len(module.build_index(adapter)) == 1


def test_tracker_clear_snapshots_only_preserves_current_state(tmp_path, monkeypatch) -> None:
    root = tmp_path / ".cw_provider"
    snapshots = root / "snapshots"
    snapshots.mkdir(parents=True)
    payload = json.dumps({"items": {"tmdb:1": {"type": "movie", "ids": {"tmdb": "1"}}}})
    state = root / "history.json"
    state.write_text(payload, encoding="utf-8")
    snapshot = snapshots / "20260919T120000Z-history.json"
    snapshot.write_text(payload, encoding="utf-8")
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path, tmp_path / ".cw_state", None))
    monkeypatch.setattr(maintenanceAPI, "clear_caches", lambda: None)
    monkeypatch.setattr(maintenanceAPI, "release_memory", lambda: None)

    result = maintenanceAPI.crosswatch_tracker_clear(clear_state=False, clear_snapshots=True, provider_instance="default", clear_notes=False)

    assert result["ok"] is True
    store = TrackerStore(root)
    assert store.read_current("history")["items"] == {"tmdb:1": {"type": "movie", "ids": {"tmdb": "1"}}}
    assert store.restore_points("history") == []
    assert not store.has_state("ratings")


def test_full_reset_removes_state_folder_and_tracker_snapshots_but_keeps_captures(config_base, monkeypatch) -> None:
    state_dir = config_base / ".cw_state"
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (config_base / "cache", config_base, state_dir, None))
    removed = [
        "state/status-mapping.sqlite3",
        "state/reviewed-issues.sqlite3",
        "state/connections/trakt.aaaa.json",
        "state/bingebase/bbbb.json",
        "state/movieparadise/cccc.merged.json",
        "state/wetrakr/dddd.json",
        ".cw_provider/snapshots/history.json",
    ]
    kept = ["snapshots/capture.json", "backups/backup.zip", ".cw_master_key", "published_lists.json"]
    for name in [*removed, *kept, "config.json"]:
        path = config_base / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}", encoding="utf-8")

    preview = maintenanceAPI.maintenance_action_status("defaults")
    result = maintenanceAPI.reset_all_to_default({})

    assert result["ok"] and "state" in result["removed_dirs"]
    assert preview["metrics"][0]["value"] >= len(removed)
    assert not any((config_base / name).exists() for name in removed)
    assert not (config_base / "state").exists()
    assert all((config_base / name).exists() for name in kept)
    assert not (config_base / "config.json").exists()
    assert len(list(config_base.glob("config.json.backup_*"))) == 1
