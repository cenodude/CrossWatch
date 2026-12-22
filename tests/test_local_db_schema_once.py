# tests/test_local_db_schema_once.py
# CrossWatch - Schema setup runs once per database file
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3
import threading
from unittest.mock import Mock

import pytest

from cw_platform.event_archive import db as event_db
from cw_platform.event_archive import schema as event_schema
from cw_platform.local_db import db
from cw_platform.local_db import schema as local_schema


@pytest.fixture(autouse=True)
def _private_config(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("CROSSWATCH_DB", raising=False)
    monkeypatch.setattr(db, "_config_base", lambda: tmp_path)


def _count(monkeypatch, module) -> list[int]:
    calls: list[int] = []
    real = module.apply_schema

    def spy(conn):
        calls.append(1)
        return real(conn)

    monkeypatch.setattr(module, "apply_schema", spy)
    return calls


def _tables(path) -> set[str]:
    conn = sqlite3.connect(str(path))
    try:
        return {str(row[0]) for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        conn.close()


def test_concurrent_worker_adds_column_after_schema_check(tmp_path) -> None:
    path = tmp_path / "state.db"
    first = sqlite3.connect(path)
    second = sqlite3.connect(path)
    try:
        first.execute("CREATE TABLE items (id INTEGER)")
        worker = Mock(wraps=first)

        def execute(sql):
            if sql.startswith("ALTER TABLE"):
                second.execute(sql)
                second.commit()
            return first.execute(sql)

        worker.execute.side_effect = execute
        local_schema._ensure_column(worker, "items", "path_metadata_json", "TEXT")
        assert [row[1] for row in first.execute("PRAGMA table_info(items)")] == ["id", "path_metadata_json"]
        with pytest.raises(sqlite3.OperationalError, match="no such table"):
            local_schema._ensure_column(first, "missing", "extra", "TEXT")
    finally:
        first.close()
        second.close()


def test_new_connections_to_a_ready_database_skip_schema_setup(tmp_path, monkeypatch) -> None:
    calls = _count(monkeypatch, local_schema)
    path = tmp_path / "state.db"
    db.connect(path).close()
    db.connect(path).close()
    db.connect(path).close()
    assert len(calls) == 1
    assert "baseline_items" in _tables(path)


def test_schema_setup_runs_again_after_any_schema_change(tmp_path, monkeypatch) -> None:
    calls = _count(monkeypatch, local_schema)
    path = tmp_path / "state.db"
    db.connect(path).close()
    other = sqlite3.connect(str(path))
    other.execute("DROP TABLE sync_run_reports")
    other.close()
    assert "sync_run_reports" not in _tables(path)

    db.connect(path).close()
    assert len(calls) == 2
    assert "sync_run_reports" in _tables(path)


def test_schema_setup_runs_for_a_recreated_database_file(tmp_path, monkeypatch) -> None:
    calls = _count(monkeypatch, local_schema)
    path = tmp_path / "state.db"
    db.connect(path).close()
    for suffix in ("", "-wal", "-shm"):
        (tmp_path / f"state.db{suffix}").unlink(missing_ok=True)

    conn = db.connect(path)
    try:
        assert len(calls) == 2
        assert conn.execute("SELECT count(*) FROM baseline_items").fetchone()[0] == 0
    finally:
        conn.close()


def test_memory_databases_always_get_the_schema(monkeypatch) -> None:
    calls = _count(monkeypatch, local_schema)
    for _ in range(2):
        conn = db.connect(":memory:")
        try:
            assert conn.execute("SELECT count(*) FROM baseline_items").fetchone()[0] == 0
        finally:
            conn.close()
    assert len(calls) == 2


def test_event_schema_is_not_rerun_on_every_get_conn(tmp_path, monkeypatch) -> None:
    calls = _count(monkeypatch, event_schema)

    def worker() -> None:
        try:
            for _ in range(3):
                assert event_db.get_conn() is not None
        finally:
            db.close_conn()

    for _ in range(2):
        thread = threading.Thread(target=worker)
        thread.start()
        thread.join()
    assert len(calls) == 1
    assert "events" in _tables(db.crosswatch_db_path())


def test_old_statistics_tables_are_dropped(tmp_path) -> None:
    path = tmp_path / "state.db"
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("CREATE TABLE statistics_current_items (feature TEXT, item_key TEXT, PRIMARY KEY(feature, item_key))")
    conn.execute(
        "CREATE TABLE statistics_current_providers (feature TEXT, item_key TEXT, provider TEXT, "
        "FOREIGN KEY(feature, item_key) REFERENCES statistics_current_items(feature, item_key) ON DELETE CASCADE)"
    )
    conn.execute("CREATE TABLE statistics_meta (key TEXT PRIMARY KEY, updated_at INTEGER)")
    conn.execute("INSERT INTO statistics_current_items VALUES ('watchlist', 'tmdb:1')")
    conn.execute("INSERT INTO statistics_current_providers VALUES ('watchlist', 'tmdb:1', 'PLEX')")
    conn.commit()
    conn.close()

    db.connect(path).close()

    tables = _tables(path)
    assert not {name for name in tables if name.startswith("statistics_")}
    assert "sync_run_reports" in tables
