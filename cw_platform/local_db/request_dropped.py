# cw_platform/local_db/request_dropped.py
# CrossWatch - Dropped shows already passed on to Sonarr
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import NamedTuple

from .db import get_conn
from .request_titles import Place

LEFT_ALONE = 0
STOPPED = 1
SENDING = 2


class Handled(NamedTuple):
    item_id: int
    tmdb: int
    tvdb: int
    state: int


def load(base: str | Path, place: Place, address: str) -> dict[str, Handled]:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    with conn:
        conn.execute("DELETE FROM request_dropped WHERE kind=? AND instance=? AND address<>?", (*place, address))
    rows = conn.execute("SELECT title_key,item_id,tmdb,tvdb,state FROM request_dropped WHERE kind=? AND instance=?", place)
    return {str(row[0]): Handled(*row[1:]) for row in rows}


def save(base: str | Path, place: Place, address: str, rows: Iterable[tuple[str, Handled]]) -> None:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    with conn:
        conn.executemany("INSERT OR REPLACE INTO request_dropped(kind,instance,title_key,address,item_id,tmdb,tvdb,state) VALUES(?,?,?,?,?,?,?,?)",
                         [(*place, key, address, *row) for key, row in rows])


def remove(base: str | Path, place: Place, keys: Iterable[str]) -> None:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    with conn:
        conn.executemany("DELETE FROM request_dropped WHERE kind=? AND instance=? AND title_key=?", [(*place, key) for key in keys])


def stopped(base: str | Path, place: Place, address: str, item_id: int) -> bool:
    conn = get_conn(base)
    return conn is not None and conn.execute(
        "SELECT 1 FROM request_dropped WHERE kind=? AND instance=? AND address=? AND item_id=? AND state=?", (*place, address, item_id, STOPPED)
    ).fetchone() is not None
