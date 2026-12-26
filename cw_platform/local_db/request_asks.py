# cw_platform/local_db/request_asks.py
# CrossWatch - Who asked for which movie or show, and how far it is
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from .db import get_conn
from .request_titles import Place

KEEP = 3000
READY = "available"
ENDED = ("available", "not_monitored", "not_requested")
COLUMNS = (
    "id", "owner", "name", "kind", "instance", "media_type", "tmdb", "tvdb", "title", "year", "parts", "via", "asked_at",
    "state", "have", "total", "more", "day", "got", "done_at", "checked_at",
)
CHECKED = ("title", "year", "state", "have", "total", "more", "day", "got", "done_at", "checked_at")
_SELECT = f"SELECT {','.join(COLUMNS)} FROM request_asks"
_SAVING = threading.Lock()


def _open(base: str | Path) -> sqlite3.Connection:
    conn = get_conn(base)
    if conn is None:
        raise sqlite3.OperationalError("Local database is unavailable")
    return conn


def _parts(seasons: Iterable[int], episodes: Iterable[Sequence[int]]) -> str:
    chosen = sorted(set(seasons))
    single = sorted({(int(season), int(number)) for season, number in episodes if season not in chosen})
    return json.dumps({"seasons": chosen, "episodes": single}, separators=(",", ":")) if chosen or single else ""


def _row(row: sqlite3.Row) -> dict[str, Any]:
    out = {name: row[name] for name in COLUMNS}
    held = json.loads(out.pop("parts") or "{}")
    return {**out, "seasons": held.get("seasons") or [], "episodes": [tuple(part) for part in held.get("episodes") or []]}


def _same(tmdb: int, tvdb: int) -> tuple[str, tuple[int, int]]:
    return "((tmdb<>0 AND tmdb=?) OR (tvdb<>0 AND tvdb=?))", (tmdb, tvdb)


def _where(owner: str, place: Place | None) -> tuple[str, list[Any]]:
    tests, values = [], []
    if owner:
        tests.append("owner=?")
        values.append(owner)
    if place:
        tests.append("kind=? AND instance=?")
        values.extend(place)
    return f" WHERE {' AND '.join(tests)}" if tests else "", values


def save(base: str | Path, owner: str, name: str, place: Place, media: Mapping[str, Any], seasons: Sequence[int], episodes: Sequence[Sequence[int]], *, via: str, state: str, now: int) -> None:
    conn = _open(base)
    test, ids = _same(media["tmdb"], media["tvdb"])
    with _SAVING, conn:
        found = conn.execute(f"{_SELECT} WHERE owner=? AND kind=? AND instance=? AND media_type=? AND {test} ORDER BY id LIMIT 1", (owner, *place, media["type"], *ids)).fetchone()
        if found is None:
            conn.execute(
                "INSERT INTO request_asks(owner,name,kind,instance,media_type,tmdb,tvdb,title,year,parts,via,asked_at,state) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (owner, name, *place, media["type"], *ids, media["title"], media["year"], _parts(seasons, episodes), via, now, state),
            )
            conn.execute(
                "DELETE FROM request_asks WHERE owner=? AND id NOT IN (SELECT id FROM request_asks WHERE owner=? ORDER BY (state IN (?,?,?)), asked_at DESC, id DESC LIMIT ?)",
                (owner, owner, *ENDED, KEEP),
            )
            return
        old = _row(found)
        whole = not (seasons or episodes) or not (old["seasons"] or old["episodes"])
        parts = "" if whole else _parts([*old["seasons"], *seasons], [*old["episodes"], *episodes])
        fresh = parts != (found["parts"] or "") or old["state"] in ENDED
        conn.execute(
            "UPDATE request_asks SET name=?,tmdb=?,tvdb=?,title=?,year=?,parts=?,via=?,asked_at=?,state=?,got='',done_at=0,checked_at=0 WHERE id=?",
            (name, old["tmdb"] or media["tmdb"], old["tvdb"] or media["tvdb"], media["title"] or old["title"], media["year"] or old["year"], parts,
             via if fresh else old["via"], now if fresh else old["asked_at"], state if fresh else old["state"], old["id"]),
        )


def known(base: str | Path, place: Place, media_type: str, tmdb: int, tvdb: int) -> bool:
    test, ids = _same(tmdb, tvdb)
    return _open(base).execute(f"SELECT 1 FROM request_asks WHERE kind=? AND instance=? AND media_type=? AND {test} LIMIT 1", (*place, media_type, *ids)).fetchone() is not None


def read(base: str | Path, owner: str = "", place: Place | None = None, *, limit: int) -> list[dict[str, Any]]:
    test, values = _where(owner, place)
    rows = _open(base).execute(f"{_SELECT}{test} ORDER BY (state=?), asked_at DESC, id DESC LIMIT ?", (*values, READY, limit))
    return [_row(row) for row in rows.fetchall()]


def due(base: str | Path, owner: str, place: Place, before: int, limit: int) -> tuple[list[dict[str, Any]], int]:
    test, values = _where(owner, place)
    test += " AND (state<>? OR more=1) AND checked_at<?"
    values.extend((READY, before))
    conn = _open(base)
    total = int(conn.execute(f"SELECT COUNT(*) FROM request_asks{test}", values).fetchone()[0])
    rows = conn.execute(f"{_SELECT}{test} ORDER BY (state=?), checked_at, asked_at DESC LIMIT ?", (*values, READY, limit)) if total else None
    found = [_row(row) for row in rows.fetchall()] if rows is not None else []
    return found, total - len(found)


def pick(base: str | Path, owner: str, ids: Sequence[int], place: Place | None = None) -> list[dict[str, Any]]:
    test, values = _where(owner, place)
    marks = ",".join("?" * len(ids))
    if not marks:
        return []
    rows = _open(base).execute(f"{_SELECT}{test}{' AND' if test else ' WHERE'} id IN ({marks})", (*values, *ids))
    return [_row(row) for row in rows.fetchall()]


def checked(base: str | Path, rows: Iterable[Mapping[str, Any]]) -> None:
    conn = _open(base)
    fields = ",".join(f"{name}=?" for name in CHECKED)
    with conn:
        conn.executemany(f"UPDATE request_asks SET {fields} WHERE id=? AND asked_at=?", [(*(row[name] for name in CHECKED), row["id"], row["asked_at"]) for row in rows])


def absorb(base: str | Path, owner: str, now: int) -> None:
    conn = _open(base)
    test, values = _where(owner, None)
    with conn:
        conn.execute(
            f"""UPDATE request_asks SET state=?,have=1,total=1,done_at=?{test}{' AND' if test else ' WHERE'} media_type='movie' AND state<>? AND tmdb<>0 AND EXISTS(
                SELECT 1 FROM request_titles t JOIN request_libraries l ON l.kind=t.kind AND l.instance=t.instance
                WHERE t.kind=request_asks.kind AND t.instance=request_asks.instance AND t.tmdb=request_asks.tmdb AND t.tmdb<>0 AND t.state=? AND l.checked_at>request_asks.asked_at)""",
            (READY, now, *values, READY, READY),
        )


def people(base: str | Path, place: Place) -> list[tuple[str, str, str, int, int]]:
    rows = _open(base).execute("SELECT owner,name,media_type,tmdb,tvdb FROM request_asks WHERE kind=? AND instance=? AND (state<>? OR more=1) ORDER BY asked_at", (*place, READY))
    return [tuple(row) for row in rows.fetchall()]


def owners(base: str | Path) -> dict[str, str]:
    rows = _open(base).execute("SELECT owner,name,MAX(asked_at) FROM request_asks GROUP BY owner").fetchall()
    return {row[0]: row[1] for row in rows}


def remove(base: str | Path, owner: str, ids: Sequence[int]) -> int:
    conn = _open(base)
    test, values = _where(owner, None)
    with conn:
        return sum(conn.execute(f"DELETE FROM request_asks{test}{' AND' if test else ' WHERE'} id=?", (*values, number)).rowcount for number in ids)


def forget(base: str | Path, owner: str) -> None:
    conn = get_conn(base) if owner else None
    if conn is not None:
        with conn:
            conn.execute("DELETE FROM request_asks WHERE owner=?", (owner,))
