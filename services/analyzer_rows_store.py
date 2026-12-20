# services/analyzer_rows_store.py
# CrossWatch - Analyzer item list kept in a cache file
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

_LOCK = threading.Lock()
_SORTS = ("title", "provider", "feature", "type")


def store_path() -> Path:
    from cw_platform.config_base import CONFIG_BASE

    return CONFIG_BASE() / "cache" / "analyzer" / "rows.sqlite3"


def _drop(path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        try:
            Path(str(path) + suffix).unlink()
        except OSError:
            pass


@contextmanager
def _db() -> Iterator[sqlite3.Connection]:
    path = store_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=10)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS scopes (scope TEXT PRIMARY KEY, signature TEXT NOT NULL, counts TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS rows (scope TEXT NOT NULL, pos INTEGER NOT NULL, feature TEXT, "
            "s_title TEXT, s_provider TEXT, s_feature TEXT, s_type TEXT, haystack TEXT, data TEXT NOT NULL, "
            "PRIMARY KEY(scope, pos))"
        )
        conn.execute("CREATE TABLE IF NOT EXISTS detail_scopes (scope TEXT PRIMARY KEY, signature TEXT NOT NULL)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS details (scope TEXT NOT NULL, ref TEXT NOT NULL, data TEXT NOT NULL, "
            "PRIMARY KEY(scope, ref))"
        )
        yield conn
    except sqlite3.OperationalError:
        raise
    except sqlite3.DatabaseError:
        conn.close()
        _drop(path)
        raise
    finally:
        conn.close()


def signature(scope: str) -> str | None:
    try:
        with _db() as conn:
            row = conn.execute("SELECT signature FROM scopes WHERE scope=?", (scope,)).fetchone()
    except (sqlite3.Error, OSError):
        return None
    return str(row[0]) if row else None


def save_details(scope: str, sig: str, details: Sequence[tuple[str, str]], keep: Iterable[str]) -> None:
    keep_scopes = sorted({str(s) for s in keep} | {scope})
    marks = ",".join("?" for _ in keep_scopes)
    with _LOCK, _db() as conn:
        with conn:
            conn.execute("DELETE FROM details WHERE scope=?", (scope,))
            conn.execute(f"DELETE FROM details WHERE scope NOT IN ({marks})", keep_scopes)
            conn.execute(f"DELETE FROM detail_scopes WHERE scope NOT IN ({marks})", keep_scopes)
            conn.executemany("INSERT OR REPLACE INTO details VALUES(?,?,?)", [(scope, ref, data) for ref, data in details])
            conn.execute(
                "INSERT INTO detail_scopes(scope, signature) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET "
                "signature=excluded.signature",
                (scope, sig),
            )


def detail(scope: str, sig: str, ref: str) -> dict[str, Any] | None:
    try:
        with _db() as conn:
            row = conn.execute(
                "SELECT d.data FROM details d JOIN detail_scopes s ON s.scope=d.scope "
                "WHERE d.scope=? AND s.signature=? AND d.ref=?",
                (scope, sig, ref),
            ).fetchone()
    except (sqlite3.Error, OSError):
        return None
    return json.loads(row[0]) if row else None


def save(
    scope: str,
    sig: str,
    rows: Iterable[Mapping[str, Any]],
    counts: Mapping[str, Any],
    describe: Callable[[Mapping[str, Any]], tuple[str, str, str, str, str]],
    keep: Iterable[str],
) -> None:
    def values() -> Iterator[tuple[Any, ...]]:
        for pos, row in enumerate(rows):
            title, provider, feature, typ, haystack = describe(row)
            yield (scope, pos, str(row.get("feature") or ""), title, provider, feature, typ, haystack,
                   json.dumps(row, separators=(",", ":"), default=str))

    keep_scopes = sorted({str(s) for s in keep} | {scope})
    marks = ",".join("?" for _ in keep_scopes)
    with _LOCK, _db() as conn:
        with conn:
            conn.execute("DELETE FROM rows WHERE scope=?", (scope,))
            conn.execute(f"DELETE FROM rows WHERE scope NOT IN ({marks})", keep_scopes)
            conn.execute(f"DELETE FROM scopes WHERE scope NOT IN ({marks})", keep_scopes)
            conn.executemany("INSERT INTO rows VALUES(?,?,?,?,?,?,?,?,?)", values())
            conn.execute(
                "INSERT INTO scopes(scope, signature, counts) VALUES(?,?,?) ON CONFLICT(scope) DO UPDATE SET "
                "signature=excluded.signature, counts=excluded.counts",
                (scope, sig, json.dumps(counts, separators=(",", ":"))),
            )


def counts(scopes: Sequence[str]) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    marks = ",".join("?" for _ in scopes)
    with _db() as conn:
        rows = conn.execute(f"SELECT counts FROM scopes WHERE scope IN ({marks})", list(scopes)).fetchall()
    for (raw,) in rows:
        for provider, values in (json.loads(raw) or {}).items():
            cur = out.setdefault(provider, {})
            for name, value in (values or {}).items():
                cur[name] = int(cur.get(name, 0)) + int(value or 0)
    return out


def page(
    scopes: Sequence[str],
    *,
    feature: str,
    terms: Sequence[str],
    sort: str,
    descending: bool,
    offset: int,
    limit: int,
) -> tuple[list[dict[str, Any]], int]:
    rank = "CASE scope " + " ".join(f"WHEN ? THEN {i}" for i in range(len(scopes))) + " END"
    where = [f"scope IN ({','.join('?' for _ in scopes)})"]
    params: list[Any] = list(scopes)
    if feature:
        where.append("feature=?")
        params.append(feature)
    for term in terms:
        where.append("instr(haystack, ?) > 0")
        params.append(term)
    clause = " AND ".join(where)
    order = f"{rank}, pos"
    if sort in _SORTS:
        order = f"s_{sort} {'DESC' if descending else 'ASC'}, {order}"
    with _db() as conn:
        total = int(conn.execute(f"SELECT COUNT(*) FROM rows WHERE {clause}", params).fetchone()[0])
        if limit <= 0:
            return [], total
        found = conn.execute(
            f"SELECT data FROM rows WHERE {clause} ORDER BY {order} LIMIT ? OFFSET ?",
            [*params, *scopes, limit, offset],
        ).fetchall()
    return [json.loads(raw) for (raw,) in found], total
