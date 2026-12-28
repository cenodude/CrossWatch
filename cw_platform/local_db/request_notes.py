# cw_platform/local_db/request_notes.py
# CrossWatch - Messages of movie and show servers that were hidden on the Downloads page
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3
from collections.abc import Collection
from pathlib import Path

from .db import get_conn
from .request_titles import Place


def _open(base: str | Path) -> sqlite3.Connection:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    return conn


def hidden(base: str | Path, place: Place, current: Collection[str]) -> set[str]:
    conn = _open(base)
    saved = {str(row[0]) for row in conn.execute("SELECT text FROM request_hidden_notes WHERE kind=? AND instance=?", place)}
    if gone := saved.difference(current):
        with conn:
            conn.executemany("DELETE FROM request_hidden_notes WHERE kind=? AND instance=? AND text=?", [(*place, text) for text in gone])
    return saved - gone


def hide(base: str | Path, place: Place, text: str) -> None:
    conn = _open(base)
    with conn:
        conn.execute("INSERT OR IGNORE INTO request_hidden_notes(kind,instance,text) VALUES(?,?,?)", (*place, text))


def show(base: str | Path, place: Place, text: str) -> None:
    conn = _open(base)
    with conn:
        conn.execute("DELETE FROM request_hidden_notes WHERE kind=? AND instance=? AND text=?", (*place, text))
