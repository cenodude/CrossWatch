# cw_platform/local_db/request_titles.py
# CrossWatch - Titles known on Radarr and Sonarr, kept for watchlist labels and the Library tab
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from itertools import islice
from pathlib import Path
from typing import Any, NamedTuple

from .db import get_conn

BATCH = 500
Row = tuple[int, int, int, str]
Place = tuple[str, str]


class Entry(NamedTuple):
    item_id: int
    tmdb: int = 0
    tvdb: int = 0
    state: str = ""
    title: str = ""
    sort_title: str = ""
    find: str = ""
    year: int = 0
    imdb: str = ""
    monitored: int = 0
    released: int = 0
    have: int = 0
    total: int = 0
    aired: int = 0
    size: int = 0
    added: int = 0
    quality_id: int = 0
    quality: str = ""
    tags: str = " "
    folder: str = ""
    ended: int = 0
    new_seasons: int = 0


_FIELDS = Entry._fields
_REST = _FIELDS[1:]
_SAVE_ALL = f"""INSERT INTO request_titles(kind,instance,{",".join(_FIELDS)}) VALUES({",".join("?" * (len(_FIELDS) + 2))})
    ON CONFLICT(kind,instance,item_id) DO UPDATE SET {",".join(f"{name}=excluded.{name}" for name in _REST)}
    WHERE ({",".join(_REST)}) IS NOT ({",".join(f"excluded.{name}" for name in _REST)})"""
_SAVE = """INSERT INTO request_titles(kind,instance,item_id,tmdb,tvdb,state) VALUES(?,?,?,?,?,?)
    ON CONFLICT(kind,instance,item_id) DO UPDATE SET tmdb=excluded.tmdb,tvdb=excluded.tvdb,state=excluded.state
    WHERE tmdb<>excluded.tmdb OR tvdb<>excluded.tvdb OR state<>excluded.state"""
_CHANGED = "UPDATE request_libraries SET changed=changed+1 WHERE kind=? AND instance=?"
_EDITED = "UPDATE request_libraries SET edits=edits+1 WHERE kind=? AND instance=?"
_STALE = "UPDATE request_libraries SET edits=edits+1,detailed=0 WHERE kind=? AND instance=?"


def _batches(rows: Iterable[Row | Entry]) -> Iterator[list[Entry]]:
    source = (row if isinstance(row, Entry) else Entry(*row) for row in rows)
    while batch := list(islice(source, BATCH)):
        yield batch


def libraries(base: str | Path) -> dict[Place, dict[str, Any]]:
    conn = get_conn(base)
    if conn is None:
        return {}
    rows = conn.execute("SELECT kind,instance,address,checked_at,changed,detailed,options FROM request_libraries").fetchall()
    return {(row["kind"], row["instance"]): {name: row[name] for name in ("address", "checked_at", "changed", "detailed", "options")} for row in rows}


def _labels(conn: Any, place: Place, ids: list[int]) -> dict[int, tuple[Any, ...]]:
    marks = ",".join("?" * len(ids))
    return {int(row[0]): tuple(row) for row in conn.execute(f"SELECT item_id,tmdb,tvdb,state FROM request_titles WHERE kind=? AND instance=? AND item_id IN ({marks})", (*place, *ids))}


def replace(base: str | Path, place: Place, address: str, rows: Iterable[Row | Entry], now: int, options: str = "") -> int:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    kind, instance = place
    known = libraries(base).get(place)
    if known is not None and known["address"] != address:
        forget(base, [place])
    started = conn.execute("SELECT edits FROM request_libraries WHERE kind=? AND instance=?", place).fetchone()
    edits = int(started[0]) if started is not None else 0
    gone = {int(row[0]) for row in conn.execute("SELECT item_id FROM request_titles WHERE kind=? AND instance=?", place)}
    total = 0
    for batch in _batches(rows):
        with conn:
            before = _labels(conn, place, [row.item_id for row in batch])
            conn.executemany(_SAVE_ALL, [(kind, instance, *row) for row in batch])
            if any(before.get(row.item_id) != row[:4] for row in batch):
                conn.execute(_CHANGED, place)
        gone.difference_update(row[0] for row in batch)
        total += len(batch)
    with conn:
        conn.executemany("DELETE FROM request_titles WHERE kind=? AND instance=? AND item_id=?", [(kind, instance, item_id) for item_id in gone])
        conn.execute("""INSERT INTO request_libraries(kind,instance,address,checked_at,changed,detailed,options) VALUES(?,?,?,?,1,1,?)
            ON CONFLICT(kind,instance) DO UPDATE SET address=excluded.address,checked_at=excluded.checked_at,changed=changed+?,
            detailed=CASE WHEN edits=? THEN 1 ELSE 0 END,options=CASE WHEN excluded.options<>'' THEN excluded.options ELSE options END""",
                     (kind, instance, address, now, options, 1 if gone else 0, edits))
    return total


def put(base: str | Path, place: Place, row: Row, monitored: bool | None = None) -> None:
    conn = get_conn(base)
    if conn is None:
        return
    with conn:
        if conn.execute(_SAVE, (*place, *row)).rowcount > 0:
            conn.execute(_CHANGED, place)
            conn.execute(_STALE, place)
        if monitored is not None and conn.execute("UPDATE request_titles SET monitored=? WHERE kind=? AND instance=? AND item_id=? AND monitored<>?", (int(monitored), *place, row[0], int(monitored))).rowcount > 0:
            conn.execute(_EDITED, place)


def drop(base: str | Path, place: Place, tmdb: int, tvdb: int) -> None:
    conn = get_conn(base)
    if conn is None:
        return
    with conn:
        if conn.execute("DELETE FROM request_titles WHERE kind=? AND instance=? AND ((tmdb<>0 AND tmdb=?) OR (tvdb<>0 AND tvdb=?))", (*place, tmdb, tvdb)).rowcount > 0:
            conn.execute(_CHANGED, place)
            conn.execute(_EDITED, place)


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
        conn.executemany("DELETE FROM request_autopilot_seen WHERE rule='deleted' AND kind=? AND instance=?", wanted)
