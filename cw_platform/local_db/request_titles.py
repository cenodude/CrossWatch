# cw_platform/local_db/request_titles.py
# CrossWatch - Titles known on Radarr and Sonarr, kept for watchlist labels
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from itertools import islice
from pathlib import Path
from typing import Any

from .db import get_conn

BATCH = 500
Row = tuple[int, int, int, str]
Place = tuple[str, str]

_SAVE = """INSERT INTO request_titles(kind,instance,item_id,tmdb,tvdb,state) VALUES(?,?,?,?,?,?)
    ON CONFLICT(kind,instance,item_id) DO UPDATE SET tmdb=excluded.tmdb,tvdb=excluded.tvdb,state=excluded.state
    WHERE tmdb<>excluded.tmdb OR tvdb<>excluded.tvdb OR state<>excluded.state"""
_TOUCH = "UPDATE request_libraries SET changed=changed+1 WHERE kind=? AND instance=?"


def _batches(rows: Iterable[Row]) -> Iterator[list[Row]]:
    source = iter(rows)
    while batch := list(islice(source, BATCH)):
        yield batch


def libraries(base: str | Path) -> dict[Place, dict[str, Any]]:
    conn = get_conn(base)
    if conn is None:
        return {}
    rows = conn.execute("SELECT kind,instance,address,checked_at,changed FROM request_libraries").fetchall()
    return {(row["kind"], row["instance"]): {"address": row["address"], "checked_at": row["checked_at"], "changed": row["changed"]} for row in rows}


def replace(base: str | Path, place: Place, address: str, rows: Iterable[Row], now: int) -> int:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    kind, instance = place
    known = libraries(base).get(place)
    if known is not None and known["address"] != address:
        forget(base, [place])
    gone = {int(row[0]) for row in conn.execute("SELECT item_id FROM request_titles WHERE kind=? AND instance=?", place)}
    total = 0
    for batch in _batches(rows):
        with conn:
            before = conn.total_changes
            conn.executemany(_SAVE, [(kind, instance, *row) for row in batch])
            if conn.total_changes > before:
                conn.execute(_TOUCH, place)
        gone.difference_update(row[0] for row in batch)
        total += len(batch)
    with conn:
        conn.executemany("DELETE FROM request_titles WHERE kind=? AND instance=? AND item_id=?", [(kind, instance, item_id) for item_id in gone])
        conn.execute("""INSERT INTO request_libraries(kind,instance,address,checked_at,changed) VALUES(?,?,?,?,1)
            ON CONFLICT(kind,instance) DO UPDATE SET address=excluded.address,checked_at=excluded.checked_at,changed=changed+?""",
                     (kind, instance, address, now, 1 if gone else 0))
    return total


def put(base: str | Path, place: Place, row: Row) -> None:
    conn = get_conn(base)
    if conn is None:
        return
    with conn:
        if conn.execute(_SAVE, (*place, *row)).rowcount > 0:
            conn.execute(_TOUCH, place)


def drop(base: str | Path, place: Place, tmdb: int, tvdb: int) -> None:
    conn = get_conn(base)
    if conn is None:
        return
    with conn:
        if conn.execute("DELETE FROM request_titles WHERE kind=? AND instance=? AND ((tmdb<>0 AND tmdb=?) OR (tvdb<>0 AND tvdb=?))", (*place, tmdb, tvdb)).rowcount > 0:
            conn.execute(_TOUCH, place)


def finder(base: str | Path) -> Callable[[Place, int, int], str]:
    conn = get_conn(base)

    def find(place: Place, tmdb: int, tvdb: int) -> str:
        for column, value in (("tmdb", tmdb), ("tvdb", tvdb)):
            if value and conn is not None:
                row = conn.execute(f"SELECT state FROM request_titles WHERE kind=? AND instance=? AND {column}=? AND {column}<>0", (*place, value)).fetchone()
                if row is not None:
                    return str(row[0])
        return ""

    return find


def item_id(base: str | Path, place: Place, tmdb: int, tvdb: int) -> int:
    conn = get_conn(base)
    for column, value in (("tvdb", tvdb), ("tmdb", tmdb)):
        if value and conn is not None:
            row = conn.execute(f"SELECT item_id FROM request_titles WHERE kind=? AND instance=? AND {column}=? AND {column}<>0", (*place, value)).fetchone()
            if row is not None:
                return int(row[0])
    return 0


def forget(base: str | Path, places: Iterable[Place]) -> None:
    wanted = list(places)
    conn = get_conn(base) if wanted else None
    if conn is None:
        return
    with conn:
        for table in ("request_titles", "request_libraries"):
            conn.executemany(f"DELETE FROM {table} WHERE kind=? AND instance=?", wanted)
