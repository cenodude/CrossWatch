# tests/test_event_archive_indexes.py
# CrossWatch - Event archive index set on new and existing databases
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3

from cw_platform.event_archive import schema

DROPPED = {"idx_events_run_id", "idx_events_event_type", "idx_events_source_kind_created", "idx_events_severity_created"}
KEPT = {"idx_events_run_type_group", "idx_events_type_created", "idx_events_group_id", "idx_events_group_created_id"}


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='events'")}


def test_new_database_has_no_dropped_indexes(tmp_path):
    conn = sqlite3.connect(tmp_path / "new.sqlite3")
    schema.apply_schema(conn)
    names = _indexes(conn)
    assert not names & DROPPED
    assert KEPT <= names


def test_existing_database_drops_unused_indexes_and_keeps_events(tmp_path):
    conn = sqlite3.connect(tmp_path / "old.sqlite3")
    schema.apply_schema(conn)
    conn.executescript("""
        CREATE INDEX idx_events_run_id ON events(run_id);
        CREATE INDEX idx_events_event_type ON events(event_type);
        CREATE INDEX idx_events_source_kind_created ON events(source_kind, created_at);
        CREATE INDEX idx_events_severity_created ON events(severity, created_at);
    """)
    conn.execute("INSERT INTO events (event_hash, created_at, run_id, event_type) VALUES ('h1', 1, 'r1', 'write_failed')")
    conn.commit()
    assert DROPPED <= _indexes(conn)

    schema.apply_schema(conn)
    schema.apply_schema(conn)

    names = _indexes(conn)
    assert not names & DROPPED
    assert KEPT <= names
    assert conn.execute("SELECT COUNT(*) FROM events WHERE run_id='r1' AND event_type='write_failed'").fetchone()[0] == 1
    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
