# cw_platform/local_db/request_library.py
# CrossWatch - Search, filter and change the saved Radarr and Sonarr titles
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from itertools import islice
from pathlib import Path
from typing import Any

from .db import get_conn
from .request_titles import Place

BATCH = 500
CHUNK = 60
MAX_FILTERS = 30
STATUS = {
    "complete": "(total>0 AND have>=total)", "partly": "(have>0 AND have<total)",
    "missing": "(have=0 AND released=1)", "soon": "(have=0 AND released=0)",
}
WATCHED = {
    "yes": "(seen>0 AND (kind='radarr' OR (aired>0 AND seen>=aired)))", "partly": "(seen>0 AND kind<>'radarr' AND (aired=0 OR seen<aired))", "no": "(seen=0)",
}
RATED = {"high": "rating>=8", "middle": "(rating>5 AND rating<8)", "low": "(rating>0 AND rating<=5)", "none": "rating=0"}
FLAGS = {
    "monitored": {"yes": "monitored=1", "no": "monitored=0"}, "wanted": {"yes": "wanted=1", "no": "wanted=0"}, "dropped": {"yes": "dropped=1", "no": "dropped=0"},
    "run": {"ended": "(kind='sonarr' AND ended=1)", "running": "(kind='sonarr' AND ended=0)"},
    "seasons": {"yes": "(kind='sonarr' AND new_seasons=1)", "no": "(kind='sonarr' AND new_seasons=0)"},
    "status": STATUS, "watched": WATCHED, "rating": RATED,
}
ADDED = {"month": (">=", 30), "year": (">=", 365), "older": ("<", 365)}
PERSONAL = ("watched", "wanted", "rating", "dropped")
ORDERS = {"title": "sort_title", "added": "added", "year": "year", "size": "size", "rating": "rating", "watched": "last_at"}
SHOWN = ("kind", "instance", "item_id", "tmdb", "tvdb", "title", "year", "monitored", "released", "have", "total", "size", "added", "quality_id", "quality", "tags", "ended", "new_seasons", "seen", "last_at", "rating", "wanted", "dropped")

_PREFIX = "(CASE t.kind WHEN 'radarr' THEN 'movie:' ELSE 'show:' END)"
_BEST = ",".join(f"MAX(COALESCE(a.{name},0),COALESCE(b.{name},0)) AS {name}" for name in ("seen", "last_at", "rating", "wanted"))
_TITLES = f"""(SELECT t.*,{_BEST},MAX(COALESCE(a.dropped,0),COALESCE(b.dropped,0),COALESCE(c.dropped,0)) AS dropped
    FROM request_titles t
    LEFT JOIN request_marks a ON a.profile=? AND a.token={_PREFIX}||t.tmdb
    LEFT JOIN request_marks b ON b.profile=? AND b.token={_PREFIX}||'imdb:'||t.imdb
    LEFT JOIN request_marks c ON c.profile=? AND c.token={_PREFIX}||'tvdb:'||t.tvdb
    WHERE t.title<>'' AND ({{places}}))"""


def _either(choices: Mapping[str, str], wanted: Any) -> str:
    found = [choices[name] for name in str(wanted).split(",") if name in choices]
    return f"({' OR '.join(found)})" if found else ""


def _placed(rules: Iterable[tuple[Place, int]], test: str) -> tuple[str, list[Any]]:
    parts = list(rules)
    return f"({' OR '.join([f'(kind=? AND instance=? AND {test})'] * len(parts)) or '0'})", [value for place, number in parts for value in (*place, number)]


def _where(filters: Mapping[str, Any], now: int) -> tuple[str, list[Any]]:
    parts, args = [], []
    for word in filters.get("words") or ():
        parts.append("instr(find,?)>0")
        args.append(word)
    for name, choices in FLAGS.items():
        if filters.get(name) and (rule := _either(choices, filters[name])):
            parts.append(rule)
    if filters.get("added") in ADDED:
        sign, days = ADDED[filters["added"]]
        parts.append(f"added>0 AND added{sign}?")
        args.append(now - days * 86400)
    if filters.get("folder"):
        parts.append("folder=?")
        args.append(filters["folder"])
    if filters.get("quality") is not None:
        rule, values = _placed(filters["quality"], "quality_id=?")
        parts.append(rule)
        args.extend(values)
    if filters.get("tag") is not None:
        rule, values = _placed(filters["tag"], "instr(tags,' '||?||' ')>0")
        parts.append(rule)
        args.extend(values)
    if filters.get("untagged"):
        parts.append("tags=' '")
    return " AND ".join(parts) or "1", args


def _source(places: Sequence[Place], profile: str) -> tuple[str, list[Any]]:
    return _TITLES.format(places=" OR ".join(["(t.kind=? AND t.instance=?)"] * len(places))), [profile] * 3 + [value for place in places for value in place]


def search(base: str | Path, places: Sequence[Place], profile: str, filters: Mapping[str, Any], *, order: str = "title", down: bool = False, offset: int = 0, limit: int = 60, now: int = 0) -> dict[str, Any]:
    conn = get_conn(base)
    if conn is None or not places:
        return {"total": 0, "size": 0, "rows": []}
    source, first = _source(places, profile)
    where, args = _where(filters, now)
    total, size = conn.execute(f"SELECT COUNT(*),COALESCE(SUM(size),0) FROM {source} WHERE {where}", (*first, *args)).fetchone() if not offset else (0, 0)
    column, way = ORDERS.get(order, ORDERS["title"]), "DESC" if down else "ASC"
    ranked = f"{column} {way}" if column == "sort_title" else f"({column}=0),{column} {way},sort_title"
    keys = [tuple(row) for row in conn.execute(f"SELECT kind,instance,item_id FROM {source} WHERE {where} ORDER BY {ranked},kind,instance,item_id LIMIT ? OFFSET ?", (*first, *args, limit, offset))]
    status = " ".join(f"WHEN {rule} THEN {name!r}" for name, rule in STATUS.items())
    found: dict[tuple[Any, ...], dict[str, Any]] = {}
    for start in range(0, len(keys), CHUNK):
        part = keys[start:start + CHUNK]
        exact = _TITLES.format(places=" OR ".join(["(t.kind=? AND t.instance=? AND t.item_id=?)"] * len(part)))
        for row in conn.execute(f"SELECT {','.join(SHOWN)},{WATCHED['yes']} AS done,CASE {status} ELSE 'missing' END AS status FROM {exact}", (*[profile] * 3, *(value for key in part for value in key))):
            found[tuple(row)[:3]] = dict(zip((*SHOWN, "done", "status"), row, strict=True))
    return {"total": int(total), "size": int(size), "rows": [found[key] for key in keys if key in found]}


def ids(base: str | Path, places: Sequence[Place], profile: str, filters: Mapping[str, Any], *, now: int = 0) -> dict[Place, list[int]]:
    conn = get_conn(base)
    if conn is None or not places:
        return {}
    source, first = _source(places, profile)
    where, args = _where(filters, now)
    out: dict[Place, list[int]] = {}
    for kind, instance, item_id in conn.execute(f"SELECT kind,instance,item_id FROM {source} WHERE {where}", (*first, *args)):
        out.setdefault((kind, instance), []).append(int(item_id))
    return out


def current(base: str | Path, place: Place, wanted: Sequence[int]) -> dict[int, dict[str, Any]]:
    conn = get_conn(base)
    if conn is None or not wanted:
        return {}
    marks = ",".join("?" * len(wanted))
    rows = conn.execute(f"SELECT item_id,tmdb,tvdb,monitored,quality_id,tags,new_seasons FROM request_titles WHERE kind=? AND instance=? AND item_id IN ({marks})", (*place, *wanted))
    return {int(row["item_id"]): {name: row[name] for name in ("tmdb", "tvdb", "monitored", "quality_id", "tags", "new_seasons")} for row in rows}


def change(base: str | Path, place: Place, wanted: Sequence[int], field: str, value: int) -> None:
    conn = get_conn(base)
    if conn is None or not wanted:
        return
    sets = {
        "monitored": "monitored=?1,state=CASE WHEN ?1=0 AND have=0 THEN 'not_monitored' WHEN ?1=1 AND state='not_monitored' THEN CASE WHEN released=1 THEN 'requested' ELSE 'waiting' END ELSE state END",
        "quality_id": "quality_id=?1", "new_seasons": "new_seasons=?1",
        "tag_add": "tags=CASE WHEN instr(tags,' '||?1||' ')>0 THEN tags ELSE tags||?1||' ' END", "tag_remove": "tags=replace(tags,' '||?1||' ',' ')",
    }[field]
    with conn:
        conn.executemany(f"UPDATE request_titles SET {sets} WHERE kind=?2 AND instance=?3 AND item_id=?4", [(int(value), *place, item_id) for item_id in wanted])
        conn.execute(f"UPDATE request_libraries SET edits=edits+1{',changed=changed+1' if field == 'monitored' else ''} WHERE kind=? AND instance=?", place)


def _each(base: str | Path, place: Place, wanted: Sequence[int], statement: str) -> None:
    conn = get_conn(base)
    if conn is None or not wanted:
        return
    with conn:
        conn.executemany(f"{statement} WHERE kind=? AND instance=? AND item_id=?", [(*place, item_id) for item_id in wanted])
        conn.execute("UPDATE request_libraries SET edits=edits+1,changed=changed+1 WHERE kind=? AND instance=?", place)


def removed(base: str | Path, place: Place, wanted: Sequence[int]) -> None:
    _each(base, place, wanted, "DELETE FROM request_titles")


def emptied(base: str | Path, place: Place, wanted: Sequence[int]) -> None:
    _each(base, place, wanted, "UPDATE request_titles SET have=0,size=0,quality='',monitored=0,state='not_monitored'")


def weight(base: str | Path, place: Place, wanted: Sequence[int]) -> tuple[int, int]:
    conn = get_conn(base)
    held = size = 0
    if conn is None:
        return held, size
    for start in range(0, len(wanted), BATCH):
        part = wanted[start:start + BATCH]
        row = conn.execute(f"SELECT COUNT(*),COALESCE(SUM(size),0) FROM request_titles WHERE kind=? AND instance=? AND have>0 AND item_id IN ({','.join('?' * len(part))})", (*place, *part)).fetchone()
        held, size = held + int(row[0]), size + int(row[1])
    return held, size


def stale(base: str | Path, place: Place) -> None:
    conn = get_conn(base)
    if conn is None:
        return
    with conn:
        conn.execute("UPDATE request_libraries SET edits=edits+1,detailed=0 WHERE kind=? AND instance=?", place)


def set_options(base: str | Path, place: Place, options: str) -> None:
    conn = get_conn(base)
    if conn is None:
        return
    with conn:
        conn.execute("UPDATE request_libraries SET options=? WHERE kind=? AND instance=?", (options, *place))


def marked(base: str | Path, profile: str) -> str | None:
    conn = get_conn(base)
    row = conn.execute("SELECT signal FROM request_mark_sources WHERE profile=?", (profile,)).fetchone() if conn is not None else None
    return str(row[0]) if row is not None else None


Mark = tuple[str, int, int, float, int, int]


def save_marks(base: str | Path, profile: str, signal: str, rows: Iterable[Mark]) -> None:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    conn.execute("CREATE TEMP TABLE IF NOT EXISTS new_marks (token TEXT PRIMARY KEY, seen INTEGER, last_at INTEGER, rating REAL, wanted INTEGER, dropped INTEGER) WITHOUT ROWID")
    try:
        source = iter(rows)
        while batch := list(islice(source, BATCH)):
            with conn:
                conn.executemany("""INSERT INTO new_marks(token,seen,last_at,rating,wanted,dropped) VALUES(?,?,?,?,?,?)
                    ON CONFLICT(token) DO UPDATE SET seen=MAX(seen,excluded.seen),last_at=MAX(last_at,excluded.last_at),rating=MAX(rating,excluded.rating),
                    wanted=MAX(wanted,excluded.wanted),dropped=MAX(dropped,excluded.dropped)""", batch)
        with conn:
            conn.execute("DELETE FROM request_marks WHERE profile=?", (profile,))
            conn.execute("INSERT INTO request_marks(profile,token,seen,last_at,rating,wanted,dropped) SELECT ?,token,seen,last_at,rating,wanted,dropped FROM new_marks", (profile,))
            conn.execute("INSERT INTO request_mark_sources(profile,signal) VALUES(?,?) ON CONFLICT(profile) DO UPDATE SET signal=excluded.signal", (profile, signal))
    finally:
        conn.execute("DROP TABLE IF EXISTS temp.new_marks")


def forget_marks(base: str | Path, keep: Iterable[str]) -> None:
    conn, known = get_conn(base), set(keep)
    if conn is None:
        return
    gone = [(str(row[0]),) for row in conn.execute("SELECT profile FROM request_mark_sources") if str(row[0]) not in known]
    if gone:
        with conn:
            conn.executemany("DELETE FROM request_marks WHERE profile=?", gone)
            conn.executemany("DELETE FROM request_mark_sources WHERE profile=?", gone)


def filters(base: str | Path) -> list[dict[str, Any]]:
    conn = get_conn(base)
    return [dict(row) for row in conn.execute("SELECT id,name,query FROM request_filters ORDER BY name COLLATE NOCASE,id")] if conn is not None else []


def save_filter(base: str | Path, name: str, query: str) -> bool:
    conn = get_conn(base)
    if conn is None:
        return False
    with conn:
        if conn.execute("UPDATE request_filters SET query=? WHERE name=? COLLATE NOCASE", (query, name)).rowcount > 0:
            return True
        return conn.execute("INSERT INTO request_filters(name,query) SELECT ?,? WHERE (SELECT COUNT(*) FROM request_filters)<?", (name, query, MAX_FILTERS)).rowcount > 0


def delete_filter(base: str | Path, filter_id: int) -> None:
    conn = get_conn(base)
    if conn is not None:
        with conn:
            conn.execute("DELETE FROM request_filters WHERE id=?", (filter_id,))
