# cw_platform/local_db/ignored_items.py
# CrossWatch - SQLite storage for items the user ignores
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from ..change_signal import notify as notify_change
from .db import get_conn

_FIELDS = (
    "batch", "pair_id", "provider", "instance", "feature", "kind", "item_key", "media_type", "title", "series_title",
    "year", "season", "episode", "part", "ids_json", "show_ids_json", "events_json", "watched_at", "origin", "identity", "created_at",
)
_JSON_FIELDS = {"ids": "ids_json", "show_ids": "show_ids_json", "events": "events_json"}
_CHUNK = 400


class StorageUnavailable(RuntimeError):
    pass


def _conn(base_path: str | Path) -> sqlite3.Connection:
    conn = get_conn(base_path)
    if conn is None:
        raise StorageUnavailable("The CrossWatch database is not available")
    return conn


def _pack(rule: Mapping[str, Any], batch: str, now: int) -> tuple[Any, ...]:
    values = {name: rule.get(name) for name in _FIELDS}
    for name, column in _JSON_FIELDS.items():
        values[column] = json.dumps(rule.get(name) or ([] if name == "events" else {}), ensure_ascii=False, sort_keys=True)
    values.update(batch=batch, created_at=int(rule.get("created_at") or now))
    for name in ("pair_id", "provider", "feature", "kind", "item_key", "media_type", "title", "series_title", "origin"):
        values[name] = str(values[name] or "")
    values["instance"] = str(values["instance"] or "default")
    return tuple(values[name] for name in _FIELDS)


def unpack(row: Any) -> dict[str, Any]:
    out = {name: row[name] for name in ("id", *_FIELDS, "used") if not name.endswith("_json")}
    for name, column in _JSON_FIELDS.items():
        out[name] = json.loads(row[column] or "null") or ([] if name == "events" else {})
    return out


def add(base_path: str | Path, rules: Iterable[Mapping[str, Any]], batch: str) -> int:
    conn = _conn(base_path)
    now = int(time.time())
    marks = ",".join("?" for _ in _FIELDS)
    with conn:
        before = conn.total_changes
        conn.executemany(f"INSERT OR IGNORE INTO ignored_items({','.join(_FIELDS)}) VALUES({marks})",
                         (_pack(rule, batch, now) for rule in rules))
        added = conn.total_changes - before
    if added:
        notify_change("ignored_items")
    return added


def _scope(pair_id: str | None, accounts: Sequence[tuple[str, str]] | None, feature: str | None) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    args: list[Any] = []
    if pair_id is not None or accounts is not None:
        places: list[str] = []
        if pair_id:
            places.append("pair_id=?")
            args.append(pair_id)
        for provider, instance in accounts or ():
            places.append("(pair_id='' AND provider=? AND instance=?)")
            args.extend((provider, instance))
        clauses.append(f"({' OR '.join(places)})" if places else "0")
    if feature is not None:
        clauses.append("feature IN ('',?)" if feature != "playlists" else "feature=?")
        args.append(feature)
    return " AND ".join(clauses) or "1", args


def rows(base_path: str | Path, *, pair_id: str | None = None, accounts: Sequence[tuple[str, str]] | None = None,
         feature: str | None = None) -> Iterator[dict[str, Any]]:
    where, args = _scope(pair_id, accounts, feature)
    for row in _conn(base_path).execute(f"SELECT * FROM ignored_items WHERE {where} ORDER BY id DESC", args).fetchall():
        yield unpack(row)


def accounts(base_path: str | Path) -> list[tuple[str, str]]:
    return [(row[0], row[1]) for row in _conn(base_path).execute("SELECT DISTINCT provider,instance FROM ignored_items").fetchall()]


def search(base_path: str | Path, *, accounts: Iterable[tuple[str, str]], pairs: Iterable[str], pair_id: str | None = None, feature: str = "",
           text: str = "", offset: int = 0, limit: int = -1) -> tuple[int, list[dict[str, Any]]]:
    places, pair_ids = list(accounts), ["", *pairs]
    if not places:
        return 0, []
    clauses = [f"({' OR '.join('(provider=? AND instance=?)' for _ in places)})", "pair_id IN (SELECT value FROM json_each(?))"]
    args: list[Any] = [value for place in places for value in place] + [json.dumps(pair_ids)]
    if pair_id is not None:
        clauses.append("pair_id=?")
        args.append(pair_id)
    if feature:
        clauses.append("feature=?" if feature == "playlists" else "feature IN ('',?)")
        args.append(feature)
    if text:
        clauses.append("instr(lower(title||' '||series_title||' '||item_key||' '||ids_json||' '||show_ids_json),?)>0")
        args.append(text.lower())
    where = " AND ".join(clauses)
    conn = _conn(base_path)
    total = conn.execute(f"SELECT COUNT(*) FROM ignored_items WHERE {where}", args).fetchone()[0]
    found = conn.execute(f"SELECT * FROM ignored_items WHERE {where} ORDER BY id DESC LIMIT ? OFFSET ?", (*args, limit, offset)).fetchall()
    return int(total), [unpack(row) for row in found]


def mark_used(base_path: str | Path, pair_id: str, accounts: Sequence[tuple[str, str]], feature: str) -> None:
    where, args = _scope(pair_id, accounts, feature)
    conn = _conn(base_path)
    with conn:
        conn.execute(f"UPDATE ignored_items SET used=1 WHERE used=0 AND {where}", args)


def find(base_path: str | Path, *, ids: Iterable[int] = (), batch: str = "") -> list[dict[str, Any]]:
    conn = _conn(base_path)
    if batch:
        return [unpack(row) for row in conn.execute("SELECT * FROM ignored_items WHERE batch=? ORDER BY id", (batch,)).fetchall()]
    wanted = list(dict.fromkeys(int(value) for value in ids))
    out: list[dict[str, Any]] = []
    for start in range(0, len(wanted), _CHUNK):
        part = wanted[start:start + _CHUNK]
        out.extend(unpack(row) for row in conn.execute(f"SELECT * FROM ignored_items WHERE id IN ({','.join('?' for _ in part)})", part).fetchall())
    return out


def remove(base_path: str | Path, ids: Iterable[int], releases: Iterable[tuple[str, str, Mapping[str, Any]]] = ()) -> int:
    conn = _conn(base_path)
    now = int(time.time())
    with conn:
        before = conn.total_changes
        conn.executemany("DELETE FROM ignored_items WHERE id=?", ((int(value),) for value in ids))
        removed = conn.total_changes - before
        conn.executemany("INSERT INTO ignored_releases(scope,feature,rule_json,created_at) VALUES(?,?,?,?)",
                         ((scope, feature, json.dumps(rule, ensure_ascii=False, default=str), now) for scope, feature, rule in releases))
    if removed:
        notify_change("ignored_items")
    return removed


def releases(base_path: str | Path, scope: str, feature: str) -> tuple[list[dict[str, Any]], int]:
    if not scope:
        return [], 0
    found = _conn(base_path).execute("SELECT id,rule_json FROM ignored_releases WHERE scope=? AND feature=? ORDER BY id",
                                     (scope, feature)).fetchall()
    return [json.loads(row["rule_json"]) for row in found], int(found[-1]["id"]) if found else 0


def settle_releases(base_path: str | Path, scope: str, feature: str, last: int) -> None:
    conn = _conn(base_path)
    with conn:
        conn.execute("DELETE FROM ignored_releases WHERE scope=? AND feature=? AND id<=?", (scope, feature, int(last)))


def forget(base_path: str | Path, *, pairs: Iterable[str], scopes: Iterable[str]) -> int:
    conn = get_conn(base_path)
    if conn is None:
        return 0
    removed = 0
    for table, column, keep in (("ignored_items", "pair_id", {"", *map(str, pairs)}), ("ignored_releases", "scope", set(map(str, scopes)))):
        gone = [(row[0],) for row in conn.execute(f"SELECT DISTINCT {column} FROM {table}").fetchall() if row[0] not in keep]
        if gone:
            with conn:
                removed += conn.executemany(f"DELETE FROM {table} WHERE {column}=?", gone).rowcount
    if removed:
        notify_change("ignored_items")
    return removed


def fingerprint(base_path: str | Path) -> tuple[int, int]:
    conn = get_conn(base_path)
    if conn is None:
        return 0, 0
    row = conn.execute("SELECT COUNT(*),COALESCE(MAX(id),0) FROM ignored_items").fetchone()
    return int(row[0]), int(row[1])
