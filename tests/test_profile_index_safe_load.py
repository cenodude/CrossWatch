# /tests/test_profile_index_safe_load.py
# Hub index files never run code when they are opened.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import pickle
import sqlite3
import zlib

import pytest

from services import profile_history_store as store

RAN: list[str] = []


class Payload:
    def __reduce__(self):
        return RAN.append, ("ran",)


@pytest.fixture(autouse=True)
def index_dir(monkeypatch, tmp_path):
    monkeypatch.setattr(store, "STORE_DIR", tmp_path)
    RAN.clear()
    return tmp_path


@pytest.mark.parametrize("name", ["_store_schema", "extra"])
def test_crafted_index_is_removed_without_running(index_dir, name):
    group = ("collection", "")
    path = index_dir / f"{store._prefix(group)}crafted.sqlite3"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE meta (name TEXT PRIMARY KEY, value BLOB)")
    conn.execute("INSERT INTO meta VALUES ('_store_schema', ?)", (pickle.dumps(store.SCHEMA),))
    conn.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (name, pickle.dumps(Payload())))
    conn.commit()
    conn.close()

    assert store.open_latest(group) is None
    assert RAN == []
    assert not path.exists()


@pytest.mark.parametrize("compress", [False, True])
def test_crafted_row_does_not_run(compress):
    data = pickle.dumps({"title": Payload()}, protocol=pickle.HIGHEST_PROTOCOL)

    with pytest.raises(pickle.UnpicklingError):
        store.unpack(zlib.compress(data) if compress else data)
    assert RAN == []


def test_plain_rows_are_unchanged():
    row = {"ids": {"tmdb": 1}, "refs": [("PLEX", "default")], "seen": {1, 2}, "kept": frozenset({"a"}),
           "rating": 7.5, "raw": b"x", "none": None, "on": True, "big": 1 << 80}

    assert store.unpack(store.pack(row)) == row
