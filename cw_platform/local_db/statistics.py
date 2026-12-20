# cw_platform/local_db/statistics.py
# CrossWatch - SQLite-backed statistics storage
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .db import get_conn

_LOCK = threading.RLock()

_EVENT_COLUMNS = (
    "ts",
    "action",
    "feature",
    "item_key",
    "source",
    "title",
    "name",
    "media_type",
    "year",
    "season",
    "episode",
    "series_title",
    "show_title",
    "ids_tmdb",
    "ids_imdb",
    "ids_tvdb",
    "ids_simkl",
    "ids_slug",
    "show_ids_tmdb",
    "show_ids_imdb",
    "show_ids_tvdb",
    "show_ids_simkl",
    "show_ids_slug",
    "added_at",
    "listed_at",
    "watched_at",
    "rated_at",
    "last_watched_at",
    "user_rated_at",
    "sync_ts",
    "ingested_ts",
    "seen_ts",
    "updated_at",
)

_HTTP_COLUMNS = (
    "ts",
    "provider",
    "endpoint",
    "method",
    "status",
    "ok",
    "ms",
    "bytes_in",
    "bytes_out",
    "rate_remaining",
    "rate_reset",
    "updated_at",
)


def _now() -> int:
    return int(time.time_ns())


def _s(value: Any) -> str | None:
    if value in (None, ""):
        return None
    return str(value)


def _i(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except Exception:
        return None


def _scalar_parts(value: Any) -> tuple[str | None, int | None, float | None, str | None]:
    if isinstance(value, bool):
        return None, 1 if value else 0, None, "bool"
    if isinstance(value, int):
        return None, int(value), None, "int"
    if isinstance(value, float):
        return None, None, float(value), "real"
    if value in (None, ""):
        return None, None, None, None
    return str(value), None, None, "text"


def _scalar_from_values(value_text: Any, value_int: Any, value_real: Any, value_type: Any) -> Any:
    typ = str(value_type or "")
    if typ == "bool":
        return bool(value_int)
    if typ == "int":
        return value_int
    if typ == "real":
        return value_real
    if typ == "text":
        return value_text
    return None


def _set_statistics_meta(conn: Any, key: str, value: Any, ts: int) -> None:
    text, iv, rv, typ = _scalar_parts(value)
    if typ is None:
        conn.execute("DELETE FROM statistics_meta WHERE key=?", (key,))
        return
    conn.execute(
        "INSERT INTO statistics_meta(key,value_text,value_int,value_real,value_type,updated_at) VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET value_text=excluded.value_text,value_int=excluded.value_int,"
        "value_real=excluded.value_real,value_type=excluded.value_type,updated_at=excluded.updated_at",
        (key, text, iv, rv, typ, ts),
    )


def _get_statistics_meta(conn: Any, key: str) -> Any:
    row = conn.execute(
        "SELECT value_text,value_int,value_real,value_type FROM statistics_meta WHERE key=?",
        (key,),
    ).fetchone()
    if row is None:
        return None
    return _scalar_from_values(row["value_text"], row["value_int"], row["value_real"], row["value_type"])


def default_statistics() -> dict[str, Any]:
    return {
        "events": [],
        "samples": [],
        "counters": {"added": 0, "removed": 0},
        "last_run": {"added": 0, "removed": 0, "ts": 0},
        "http": {"events": [], "counters": {}, "last": {}},
        "feature_totals": [],
        "ingested_runs": [],
    }


def ensure_shape(data: Mapping[str, Any] | None) -> dict[str, Any]:
    out = dict(data or {})
    defaults = default_statistics()
    for key, value in defaults.items():
        if key not in out or not isinstance(out.get(key), type(value)):
            out[key] = value
    http = out.get("http")
    if not isinstance(http, dict):
        http = {"events": [], "counters": {}, "last": {}}
        out["http"] = http
    http.setdefault("events", [])
    http.setdefault("counters", {})
    http.setdefault("last", {})
    counters = out.get("counters")
    if not isinstance(counters, dict):
        counters = {"added": 0, "removed": 0}
        out["counters"] = counters
    counters.setdefault("added", 0)
    counters.setdefault("removed", 0)
    last_run = out.get("last_run")
    if not isinstance(last_run, dict):
        last_run = {"added": 0, "removed": 0, "ts": 0}
        out["last_run"] = last_run
    last_run.setdefault("added", 0)
    last_run.setdefault("removed", 0)
    last_run.setdefault("ts", 0)
    return out


def _event_to_row(event: Mapping[str, Any], ts: int) -> tuple[Any, ...]:
    raw_ids = event.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    raw_show_ids = event.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show_ids if isinstance(raw_show_ids, Mapping) else {}
    return (
        _i(event.get("ts")) or 0,
        _s(event.get("action")),
        _s(event.get("feature")),
        _s(event.get("key")),
        _s(event.get("source")),
        _s(event.get("title")),
        _s(event.get("name")),
        _s(event.get("type")),
        _i(event.get("year")),
        _i(event.get("season")),
        _i(event.get("episode")),
        _s(event.get("series_title")),
        _s(event.get("show_title")),
        _s(ids.get("tmdb")),
        _s(ids.get("imdb")),
        _s(ids.get("tvdb")),
        _s(ids.get("simkl")),
        _s(ids.get("slug")),
        _s(show_ids.get("tmdb")),
        _s(show_ids.get("imdb")),
        _s(show_ids.get("tvdb")),
        _s(show_ids.get("simkl")),
        _s(show_ids.get("slug")),
        _s(event.get("added_at")),
        _s(event.get("listed_at")),
        _s(event.get("watched_at")),
        _s(event.get("rated_at")),
        _s(event.get("last_watched_at")),
        _s(event.get("user_rated_at")),
        _i(event.get("sync_ts")),
        _i(event.get("ingested_ts")),
        _i(event.get("seen_ts")),
        ts,
    )


def _row_to_event(row: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"ts": int(row["ts"] or 0)}
    for col, key in (
        ("action", "action"),
        ("feature", "feature"),
        ("item_key", "key"),
        ("source", "source"),
        ("title", "title"),
        ("name", "name"),
        ("media_type", "type"),
        ("year", "year"),
        ("season", "season"),
        ("episode", "episode"),
        ("series_title", "series_title"),
        ("show_title", "show_title"),
        ("added_at", "added_at"),
        ("listed_at", "listed_at"),
        ("watched_at", "watched_at"),
        ("rated_at", "rated_at"),
        ("last_watched_at", "last_watched_at"),
        ("user_rated_at", "user_rated_at"),
        ("sync_ts", "sync_ts"),
        ("ingested_ts", "ingested_ts"),
        ("seen_ts", "seen_ts"),
    ):
        value = row[col]
        if value not in (None, ""):
            out[key] = value
    ids = {
        key: row[f"ids_{key}"]
        for key in ("tmdb", "imdb", "tvdb", "simkl", "slug")
        if row[f"ids_{key}"] not in (None, "")
    }
    show_ids = {
        key: row[f"show_ids_{key}"]
        for key in ("tmdb", "imdb", "tvdb", "simkl", "slug")
        if row[f"show_ids_{key}"] not in (None, "")
    }
    if ids:
        out["ids"] = ids
    if show_ids:
        out["show_ids"] = show_ids
    return out


def _row_to_http(row: Any) -> dict[str, Any]:
    out: dict[str, Any] = {
        "ts": int(row["ts"] or 0),
        "provider": str(row["provider"] or "UNKNOWN"),
        "endpoint": row["endpoint"] or "",
        "method": row["method"] or "",
        "status": int(row["status"] or 0),
        "ok": bool(row["ok"]),
        "ms": int(row["ms"] or 0),
        "bytes_in": int(row["bytes_in"] or 0),
        "bytes_out": int(row["bytes_out"] or 0),
    }
    if row["rate_remaining"] is not None:
        out["rate_remaining"] = int(row["rate_remaining"])
    if row["rate_reset"]:
        out["rate_reset"] = row["rate_reset"]
    return out


def load_statistics(base_path: str | Path) -> dict[str, Any]:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return default_statistics()
        out = default_statistics()
        generated_at = _get_statistics_meta(conn, "generated_at")
        if generated_at:
            out["generated_at"] = generated_at
        events = conn.execute("SELECT * FROM statistics_events ORDER BY id").fetchall()
        out["events"] = [_row_to_event(row) for row in events]
        samples = conn.execute(
            "SELECT ts,count FROM statistics_samples WHERE feature='watchlist' ORDER BY id"
        ).fetchall()
        out["samples"] = [{"ts": int(row["ts"] or 0), "count": int(row["count"] or 0)} for row in samples]
        counters = conn.execute("SELECT name,value FROM statistics_counters ORDER BY name").fetchall()
        if counters:
            out["counters"] = {str(row["name"]): int(row["value"] or 0) for row in counters}
        last_run = conn.execute("SELECT added,removed,updated,ts FROM statistics_last_run WHERE id=1").fetchone()
        if last_run is not None:
            out["last_run"] = {
                "added": int(last_run["added"] or 0),
                "removed": int(last_run["removed"] or 0),
                "updated": int(last_run["updated"] or 0),
                "ts": int(last_run["ts"] or 0),
            }
        out["http"] = _load_http(conn)
        feature_totals = conn.execute("SELECT * FROM statistics_feature_totals ORDER BY id").fetchall()
        out["feature_totals"] = [
            {
                "ts": int(row["ts"] or 0),
                "feature": row["feature"] or "",
                "added": int(row["added"] or 0),
                "removed": int(row["removed"] or 0),
                "updated": int(row["updated"] or 0),
                "src": row["src"] or "",
                "run_id": row["run_id"] or "",
                "kind": row["kind"] or "",
            }
            for row in feature_totals
        ]
        ingested = conn.execute("SELECT run_id FROM statistics_ingested_runs ORDER BY id").fetchall()
        out["ingested_runs"] = [str(row["run_id"] or "") for row in ingested if row["run_id"]]
        return ensure_shape(out)


def _load_http(conn: Any) -> dict[str, Any]:
    http_events = conn.execute("SELECT * FROM statistics_http_events ORDER BY id").fetchall()
    http_counters = conn.execute("SELECT * FROM statistics_http_counters ORDER BY provider").fetchall()
    http_last = conn.execute("SELECT * FROM statistics_http_last ORDER BY request_key").fetchall()
    return {
        "events": [_row_to_http(row) for row in http_events],
        "counters": {
            str(row["provider"]): {
                "calls": int(row["calls"] or 0),
                "ok": int(row["ok"] or 0),
                "err": int(row["err"] or 0),
                "bytes_in": int(row["bytes_in"] or 0),
                "bytes_out": int(row["bytes_out"] or 0),
                "ms_sum": int(row["ms_sum"] or 0),
                "last_status": int(row["last_status"] or 0),
                "last_ok": bool(row["last_ok"]),
                "last_at": int(row["last_at"] or 0),
                "last_rate_remaining": row["last_rate_remaining"],
            }
            for row in http_counters
        },
        "last": {str(row["request_key"]): _row_to_http(row) for row in http_last},
    }


def load_insight_statistics(base_path: str | Path, *, samples: int, http: bool) -> dict[str, Any]:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return {}
        out: dict[str, Any] = {}
        generated_at = _get_statistics_meta(conn, "generated_at")
        if generated_at:
            out["generated_at"] = generated_at
        if samples > 0:
            rows = conn.execute(
                "SELECT ts,count FROM statistics_samples WHERE feature='watchlist' ORDER BY ts DESC, id DESC LIMIT ?",
                (int(samples),),
            ).fetchall()
            out["samples"] = [{"ts": int(row["ts"] or 0), "count": int(row["count"] or 0)} for row in reversed(rows)]
        out["events"] = [_row_to_event(row) for row in conn.execute("SELECT * FROM statistics_events ORDER BY id").fetchall()]
        if http:
            out["http"] = _load_http(conn)
        return out


_TRIM = (
    ("statistics_events", "", 5000),
    ("statistics_samples", "feature='watchlist'", 4000),
    ("statistics_feature_totals", "", 400),
    ("statistics_ingested_runs", "", 50),
)


def _trim(conn: Any, table: str, scope: str, keep: int) -> None:
    where = f" WHERE {scope}" if scope else ""
    also = f" AND {scope}" if scope else ""
    conn.execute(f"DELETE FROM {table} WHERE id NOT IN (SELECT id FROM {table}{where} ORDER BY id DESC LIMIT ?){also}", (keep,))


def record(
    base_path: str | Path,
    *,
    events: Iterable[Mapping[str, Any]] = (),
    samples: Iterable[Mapping[str, Any]] = (),
    counters: Mapping[str, int] | None = None,
    last_run: Mapping[str, Any] | None = None,
    feature_totals: Iterable[Mapping[str, Any]] = (),
    ingested_runs: Iterable[str] = (),
) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        with conn:
            _write_rows(conn, events=events, samples=samples, counters=counters, last_run=last_run,
                        feature_totals=feature_totals, ingested_runs=ingested_runs)


def _write_rows(
    conn: Any,
    *,
    events: Iterable[Mapping[str, Any]] = (),
    samples: Iterable[Mapping[str, Any]] = (),
    counters: Mapping[str, int] | None = None,
    last_run: Mapping[str, Any] | None = None,
    feature_totals: Iterable[Mapping[str, Any]] = (),
    ingested_runs: Iterable[str] = (),
) -> None:
    event_rows = [e for e in events if isinstance(e, Mapping)]
    sample_rows = [s for s in samples if isinstance(s, Mapping)]
    total_rows = [r for r in feature_totals if isinstance(r, Mapping)]
    run_ids = [str(r) for r in ingested_runs if str(r or "")]
    ts = _now()
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    _set_statistics_meta(conn, "generated_at", generated_at, ts)
    if event_rows:
        conn.executemany(
            f"INSERT INTO statistics_events({','.join(_EVENT_COLUMNS)}) VALUES({','.join('?' for _ in _EVENT_COLUMNS)})",
            [_event_to_row(e, ts) for e in event_rows],
        )
    if sample_rows:
        conn.executemany(
            "INSERT INTO statistics_samples(feature,ts,count,updated_at) VALUES('watchlist',?,?,?)",
            [(_i(row.get("ts")) or 0, _i(row.get("count")) or 0, ts) for row in sample_rows],
        )
    for name, value in (counters or {}).items():
        conn.execute(
            "INSERT INTO statistics_counters(name,value,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(name) DO UPDATE SET value=value+excluded.value,updated_at=excluded.updated_at",
            (str(name), _i(value) or 0, ts),
        )
    if last_run is not None:
        conn.execute(
            "INSERT INTO statistics_last_run(id,added,removed,updated,ts,updated_at) VALUES(1,?,?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET added=excluded.added,removed=excluded.removed,"
            "updated=excluded.updated,ts=excluded.ts,updated_at=excluded.updated_at",
            (
                _i(last_run.get("added")) or 0,
                _i(last_run.get("removed")) or 0,
                _i(last_run.get("updated")) or 0,
                _i(last_run.get("ts")) or 0,
                ts,
            ),
        )
    if total_rows:
        conn.executemany(
            "INSERT INTO statistics_feature_totals(ts,feature,added,removed,updated,src,run_id,kind,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
            [
                (
                    _i(row.get("ts")) or 0,
                    str(row.get("feature") or ""),
                    _i(row.get("added")) or 0,
                    _i(row.get("removed")) or 0,
                    _i(row.get("updated")) or 0,
                    _s(row.get("src")),
                    _s(row.get("run_id")),
                    _s(row.get("kind")),
                    ts,
                )
                for row in total_rows
            ],
        )
    if run_ids:
        conn.executemany(
            "INSERT OR IGNORE INTO statistics_ingested_runs(run_id,updated_at) VALUES(?,?)",
            [(run_id, ts) for run_id in run_ids],
        )
    for table, where, keep in _TRIM:
        _trim(conn, table, where, keep)


def ingested_runs(base_path: str | Path) -> list[str]:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return []
        rows = conn.execute("SELECT run_id FROM statistics_ingested_runs ORDER BY id").fetchall()
        return [str(row["run_id"]) for row in rows if row["run_id"]]


def counters_and_last_run(base_path: str | Path) -> tuple[dict[str, int], dict[str, int]]:
    counters = {"added": 0, "removed": 0}
    last_run = {"added": 0, "removed": 0, "ts": 0}
    conn = get_conn(base_path)
    if conn is None:
        return counters, last_run
    for row in conn.execute("SELECT name,value FROM statistics_counters").fetchall():
        counters[str(row["name"])] = int(row["value"] or 0)
    row = conn.execute("SELECT added,removed,ts FROM statistics_last_run WHERE id=1").fetchone()
    if row is not None:
        last_run = {"added": int(row["added"] or 0), "removed": int(row["removed"] or 0), "ts": int(row["ts"] or 0)}
    return counters, last_run


def count_at(base_path: str | Path, ts_floor: int) -> int:
    conn = get_conn(base_path)
    if conn is None:
        return 0
    row = conn.execute(
        "SELECT count FROM statistics_samples WHERE feature='watchlist' AND ts<=? ORDER BY ts DESC, id DESC LIMIT 1",
        (int(ts_floor),),
    ).fetchone()
    if row is None:
        row = conn.execute(
            "SELECT count FROM statistics_samples WHERE feature='watchlist' ORDER BY ts, id LIMIT 1"
        ).fetchone()
    return int(row["count"] or 0) if row is not None else 0


def current_inventories(base_path: str | Path) -> dict[str, dict[str, dict[str, Any]]]:
    conn = get_conn(base_path)
    if conn is None:
        return {}
    out: dict[str, dict[str, dict[str, Any]]] = {}
    rows = conn.execute(
        "SELECT i.feature AS feature,i.item_key AS item_key,i.src AS src,i.title AS title,i.media_type AS media_type,"
        "group_concat(p.provider, char(31)) AS providers FROM statistics_current_items i "
        "LEFT JOIN statistics_current_providers p ON p.feature=i.feature AND p.item_key=i.item_key "
        "GROUP BY i.feature,i.item_key ORDER BY i.feature,i.item_key"
    )
    for row in rows:
        out.setdefault(str(row["feature"] or "watchlist"), {})[str(row["item_key"])] = {
            "src": row["src"] or "",
            "title": row["title"] or "",
            "type": row["media_type"] or "",
            "providers": sorted(str(p).lower() for p in str(row["providers"] or "").split(_SEP) if p),
        }
    return out


def current_items(base_path: str | Path, feature: str) -> Iterator[dict[str, Any]]:
    conn = get_conn(base_path)
    if conn is None:
        return iter(())
    rows = conn.execute(
        "SELECT i.src AS src, group_concat(p.provider, char(31)) AS providers "
        "FROM statistics_current_items i LEFT JOIN statistics_current_providers p "
        "ON p.feature=i.feature AND p.item_key=i.item_key WHERE i.feature=? GROUP BY i.item_key",
        (feature,),
    ).fetchall()
    return (
        {"src": row["src"] or "", "providers": [p for p in str(row["providers"] or "").split(_SEP) if p]}
        for row in rows
    )


_SEP = "\x1f"

Describe = Callable[[Mapping[str, Any], str, str], tuple[list[str], str, str, str]]


class _SplitBuckets(sqlite3.DatabaseError):
    pass


def _id_sets(aliases: Iterable[str]) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for alias in aliases:
        if alias and not alias.startswith("title:") and ":" in alias:
            namespace, value = alias.rsplit(":", 1)
            out.setdefault(namespace, set()).add(value)
    return out


def _ids_conflict(left: Mapping[str, set[str]], right: Mapping[str, set[str]]) -> bool:
    return any(namespace in right and not values & right[namespace] for namespace, values in left.items())


def _join_linked(
    buckets: dict[str, list[Any]], members: list[tuple[Any, ...]], alias_of: dict[str, str]
) -> tuple[dict[str, list[Any]], list[tuple[Any, ...]], dict[str, str]]:
    order = {bucket: position for position, bucket in enumerate(buckets)}
    parent = {bucket: bucket for bucket in buckets}

    def root(bucket: str) -> str:
        while parent[bucket] != bucket:
            parent[bucket] = parent[parent[bucket]]
            bucket = parent[bucket]
        return bucket

    joined = False
    for member in members:
        for alias in str(member[4]).split(_SEP):
            if not alias or alias.startswith("title:") or alias not in alias_of:
                continue
            left, right = root(str(member[3])), root(alias_of[alias])
            if left == right:
                continue
            if order[right] < order[left]:
                left, right = right, left
            parent[right] = left
            joined = True
    if not joined:
        return buckets, members, alias_of
    merged: dict[str, list[Any]] = {}
    for bucket, (title, typ, provs) in buckets.items():
        target = merged.setdefault(root(bucket), ["", "", set()])
        target[0] = target[0] or title
        target[1] = target[1] or typ
        target[2] |= provs
    return (
        merged,
        [(*member[:3], root(str(member[3])), *member[4:]) for member in members],
        {alias: root(bucket) for alias, bucket in alias_of.items()},
    )


class _Buckets:
    def __init__(self, conn: Any, feature: str) -> None:
        self.conn = conn
        self.feature = feature
        self.before: dict[str, dict[str, Any] | None] = {}

    def _info(self, key: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT src,title,media_type FROM statistics_current_items WHERE feature=? AND item_key=?",
            (self.feature, key),
        ).fetchone()
        if row is None:
            return None
        providers = self.conn.execute(
            "SELECT provider FROM statistics_current_providers WHERE feature=? AND item_key=? ORDER BY provider",
            (self.feature, key),
        ).fetchall()
        return {
            "src": row["src"] or "",
            "title": row["title"] or "",
            "type": row["media_type"] or "",
            "providers": [str(p["provider"]) for p in providers],
        }

    def touch(self, key: str) -> None:
        if key not in self.before:
            self.before[key] = self._info(key)

    def rebuild(self) -> None:
        for table in ("statistics_current_items", "statistics_current_members", "statistics_alias_owners"):
            self.conn.execute(f"DELETE FROM {table} WHERE feature=?", (self.feature,))

    def drop_missing(self, provider: str, state_id: int | None) -> None:
        if state_id is None:
            rows = self.conn.execute(
                "SELECT member_key,item_key FROM statistics_current_members WHERE feature=? AND provider=?",
                (self.feature, provider),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT m.member_key AS member_key,m.item_key AS item_key FROM statistics_current_members m "
                "WHERE m.feature=? AND m.provider=? AND NOT EXISTS "
                "(SELECT 1 FROM baseline_items b WHERE b.provider_state_id=? AND b.item_key=m.member_key)",
                (self.feature, provider, state_id),
            ).fetchall()
        for row in rows:
            self.touch(str(row["item_key"]))
        self.conn.executemany(
            "DELETE FROM statistics_current_members WHERE feature=? AND provider=? AND member_key=?",
            [(self.feature, provider, str(row["member_key"])) for row in rows],
        )
        for bucket in {str(row["item_key"]) for row in rows}:
            self._prune(bucket)

    def _prune(self, bucket: str) -> None:
        members = self.conn.execute(
            "SELECT aliases FROM statistics_current_members WHERE feature=? AND item_key=?", (self.feature, bucket)
        ).fetchall()
        if not members:
            return
        keep = {alias for m in members for alias in str(m["aliases"] or "").split(_SEP) if alias}
        owned = self.conn.execute(
            "SELECT alias FROM statistics_alias_owners WHERE feature=? AND item_key=?", (self.feature, bucket)
        ).fetchall()
        self.conn.executemany(
            "DELETE FROM statistics_alias_owners WHERE feature=? AND alias=? AND item_key=?",
            [(self.feature, str(row["alias"]), bucket) for row in owned if str(row["alias"]) not in keep],
        )

    def _bucket_ids(self, bucket: str) -> dict[str, set[str]]:
        rows = self.conn.execute(
            "SELECT aliases FROM statistics_current_members WHERE feature=? AND item_key=?", (self.feature, bucket)
        ).fetchall()
        return _id_sets(alias for row in rows for alias in str(row["aliases"] or "").split(_SEP))

    def _bucket_for(self, aliases: list[str], key: str) -> str:
        found: str | None = None
        own = _id_sets(aliases)
        for alias in aliases:
            owners = [str(row["item_key"]) for row in self.conn.execute(
                "SELECT item_key FROM statistics_alias_owners WHERE feature=? AND alias=? ORDER BY rowid",
                (self.feature, alias),
            ).fetchall()]
            if alias.startswith("title:") and own:
                owners = [owner for owner in owners if not _ids_conflict(own, self._bucket_ids(owner))]
            if not owners:
                continue
            if found is None:
                found = owners[0]
            if not alias.startswith("title:") and any(owner != found for owner in owners):
                raise _SplitBuckets(alias)
        if found is not None:
            return found
        exists = "SELECT 1 FROM statistics_current_items WHERE feature=? AND item_key=?"
        bucket, n = key, 2
        while self.conn.execute(exists, (self.feature, bucket)).fetchone() is not None:
            bucket, n = f"{key}#{n}", n + 1
        self.touch(bucket)
        self.conn.execute(
            "INSERT INTO statistics_current_items(feature,item_key,src,title,media_type,updated_at) VALUES(?,?,?,?,?,?)",
            (self.feature, bucket, "", "", "", _now()),
        )
        return bucket

    def upsert(self, provider: str, state_id: int, since: int | None, describe: Describe) -> int:
        from .state import _item_reader

        cur = self.conn.execute(
            "SELECT * FROM baseline_items WHERE provider_state_id=? AND updated_at>? ORDER BY item_key",
            (state_id, -1 if since is None else since),
        )
        read = _item_reader([column[0] for column in cur.description])
        pool: dict[Any, Any] = {}
        seen = 0
        while rows := cur.fetchmany(500):
            for row in rows:
                seen += 1
                member = str(row["item_key"])
                aliases, key, title, typ = describe(read(row, pool), provider, member)
                packed = _SEP.join(aliases)
                old = self.conn.execute(
                    "SELECT item_key,aliases FROM statistics_current_members WHERE feature=? AND provider=? AND member_key=?",
                    (self.feature, provider, member),
                ).fetchone()
                if old is not None and str(old["aliases"] or "") == packed:
                    self.touch(str(old["item_key"]))
                    self.conn.execute(
                        "UPDATE statistics_current_members SET title=?,media_type=? WHERE feature=? AND provider=? AND member_key=?",
                        (title, typ, self.feature, provider, member),
                    )
                    continue
                if old is not None:
                    self.touch(str(old["item_key"]))
                    self.conn.execute(
                        "DELETE FROM statistics_current_members WHERE feature=? AND provider=? AND member_key=?",
                        (self.feature, provider, member),
                    )
                    self._prune(str(old["item_key"]))
                bucket = self._bucket_for(aliases, key)
                self.touch(bucket)
                self.conn.execute(
                    "INSERT INTO statistics_current_members(feature,provider,member_key,item_key,aliases,title,media_type) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (self.feature, provider, member, bucket, packed, title, typ),
                )
                self.conn.executemany(
                    "INSERT OR IGNORE INTO statistics_alias_owners(feature,alias,item_key) VALUES(?,?,?)",
                    [(self.feature, alias, bucket) for alias in aliases],
                )
        return seen

    def collect(
        self, states: Mapping[str, tuple[int, int]], describe: Describe, prefer: Mapping[str, str] | None = None
    ) -> tuple[dict[str, Any], list[tuple[Any, ...]], dict[str, str]]:
        from .state import _item_reader

        alias_of: dict[str, str] = {}
        buckets: dict[str, list[Any]] = {}
        members: list[tuple[Any, ...]] = []
        bucket_ids: dict[str, dict[str, set[str]]] = {}
        for provider in sorted(states):
            cur = self.conn.execute(
                "SELECT * FROM baseline_items WHERE provider_state_id=? ORDER BY item_key", (states[provider][0],)
            )
            read = _item_reader([column[0] for column in cur.description])
            pool: dict[Any, Any] = {}
            while rows := cur.fetchmany(1000):
                for row in rows:
                    member = str(row["item_key"])
                    aliases, key, title, typ = describe(read(row, pool), provider, member)
                    own = _id_sets(aliases)
                    bucket = next((alias_of[a] for a in aliases if a in alias_of and not (
                        a.startswith("title:") and own and _ids_conflict(own, bucket_ids.get(alias_of[a], {}))
                    )), None)
                    if bucket is None and prefer:
                        bucket = next((prefer[a] for a in aliases if a in prefer and prefer[a] not in buckets), None)
                        if bucket is not None:
                            buckets[bucket] = ["", "", set()]
                    if bucket is None:
                        bucket, n = key, 2
                        while bucket in buckets:
                            bucket, n = f"{key}#{n}", n + 1
                        buckets[bucket] = ["", "", set()]
                    entry = buckets[bucket]
                    entry[0] = entry[0] or title
                    entry[1] = entry[1] or typ
                    entry[2].add(provider.lower())
                    ids = bucket_ids.setdefault(bucket, {})
                    for namespace, values in own.items():
                        ids.setdefault(namespace, set()).update(values)
                    for alias in aliases:
                        alias_of.setdefault(alias, bucket)
                    members.append((self.feature, provider, member, bucket, _SEP.join(aliases), title, typ))
        buckets, members, alias_of = _join_linked(buckets, members, alias_of)
        after: dict[str, dict[str, Any]] = {}
        for key, (title, typ, provs) in buckets.items():
            providers = sorted(provs)
            after[key] = {"src": "both" if len(providers) >= 2 else providers[0], "title": title, "type": typ, "providers": providers}
        return after, members, alias_of

    def write(self, after: Mapping[str, Any], members: list[tuple[Any, ...]], alias_of: Mapping[str, str]) -> dict[str, Any]:
        ts = _now()
        self.conn.executemany(
            "INSERT INTO statistics_current_items(feature,item_key,src,title,media_type,updated_at) VALUES(?,?,?,?,?,?)",
            [(self.feature, key, v["src"], v["title"], v["type"], ts) for key, v in after.items()],
        )
        self.conn.executemany(
            "INSERT INTO statistics_current_providers(feature,item_key,provider) VALUES(?,?,?)",
            [(self.feature, key, provider) for key, v in after.items() for provider in v["providers"]],
        )
        self.conn.executemany(
            "INSERT INTO statistics_current_members(feature,provider,member_key,item_key,aliases,title,media_type) VALUES(?,?,?,?,?,?,?)",
            members,
        )
        owners = dict.fromkeys((alias, key) for alias, key in alias_of.items())
        owners.update(dict.fromkeys(
            (alias, str(member[3])) for member in members for alias in str(member[4]).split(_SEP) if alias
        ))
        self.conn.executemany(
            "INSERT INTO statistics_alias_owners(feature,alias,item_key) VALUES(?,?,?)",
            [(self.feature, alias, key) for alias, key in owners],
        )
        return {"added": {}, "removed": {}, "processed": len(members)}

    def finish(self) -> dict[str, Any]:
        after: dict[str, dict[str, Any]] = {}
        ts = _now()
        groups: dict[str, list[Any]] = {}
        for key in self.before:
            members = self.conn.execute(
                "SELECT provider,title,media_type,aliases FROM statistics_current_members "
                "WHERE feature=? AND item_key=? ORDER BY rowid",
                (self.feature, key),
            ).fetchall()
            if members:
                groups[key] = members
                continue
            self.conn.execute("DELETE FROM statistics_current_items WHERE feature=? AND item_key=?", (self.feature, key))
            self.conn.execute("DELETE FROM statistics_alias_owners WHERE feature=? AND item_key=?", (self.feature, key))
        for key, members in groups.items():
            providers = sorted({str(m["provider"]).lower() for m in members})
            title = next((str(m["title"]) for m in members if m["title"]), "")
            typ = next((str(m["media_type"]) for m in members if m["media_type"]), "")
            src = "both" if len(providers) >= 2 else providers[0]
            self.conn.execute(
                "UPDATE statistics_current_items SET src=?,title=?,media_type=?,updated_at=? WHERE feature=? AND item_key=?",
                (src, title, typ, ts, self.feature, key),
            )
            self.conn.execute("DELETE FROM statistics_current_providers WHERE feature=? AND item_key=?", (self.feature, key))
            self.conn.executemany(
                "INSERT INTO statistics_current_providers(feature,item_key,provider) VALUES(?,?,?)",
                [(self.feature, key, provider) for provider in providers],
            )
            keep = {alias for m in members for alias in str(m["aliases"] or "").split(_SEP) if alias}
            owned = {
                str(row["alias"])
                for row in self.conn.execute(
                    "SELECT alias FROM statistics_alias_owners WHERE feature=? AND item_key=?", (self.feature, key)
                ).fetchall()
            }
            self.conn.executemany(
                "DELETE FROM statistics_alias_owners WHERE feature=? AND alias=? AND item_key=?",
                [(self.feature, alias, key) for alias in owned - keep],
            )
            self.conn.executemany(
                "INSERT OR IGNORE INTO statistics_alias_owners(feature,alias,item_key) VALUES(?,?,?)",
                [(self.feature, alias, key) for alias in keep - owned],
            )
            after[key] = {"src": src, "title": title, "type": typ, "providers": providers}
        added = {k: v for k, v in after.items() if self.before.get(k) is None}
        removed = {k: v for k, v in self.before.items() if v is not None and k not in after}
        return {"added": added, "removed": removed}


def _state_stamps(conn: Any, feature: str) -> dict[str, tuple[int, int]]:
    rows = conn.execute(
        "SELECT id,provider,updated_at FROM provider_feature_state WHERE feature=? AND instance='default' ORDER BY id",
        (feature,),
    ).fetchall()
    return {str(row["provider"]).upper(): (int(row["id"]), int(row["updated_at"] or 0)) for row in rows}


_INCREMENTAL_LIMIT = 500


def _pending_changes(conn: Any, feature: str, current: Mapping[str, tuple[int, int]], stored: Mapping[str, Any]) -> int:
    total = 0
    for provider in sorted(set(stored) | set(current)):
        state = current.get(provider)
        since = stored.get(provider)
        if state is not None and since == state[1]:
            continue
        if state is None:
            row = conn.execute(
                "SELECT COUNT(*) FROM statistics_current_members WHERE feature=? AND provider=?", (feature, provider)
            ).fetchone()
            total += int(row[0] or 0)
            continue
        row = conn.execute(
            "SELECT COUNT(*) FROM baseline_items WHERE provider_state_id=? AND updated_at>?",
            (state[0], since if isinstance(since, int) else -1),
        ).fetchone()
        total += int(row[0] or 0)
        row = conn.execute(
            "SELECT COUNT(*) FROM statistics_current_members m WHERE m.feature=? AND m.provider=? AND NOT EXISTS "
            "(SELECT 1 FROM baseline_items b WHERE b.provider_state_id=? AND b.item_key=m.member_key)",
            (feature, provider, state[0]),
        ).fetchone()
        total += int(row[0] or 0)
        if total > _INCREMENTAL_LIMIT:
            break
    return total


def _current_snapshot(conn: Any, feature: str) -> dict[str, dict[str, Any]]:
    rows = conn.execute(
        "SELECT i.item_key AS item_key,i.src AS src,i.title AS title,i.media_type AS media_type,"
        "group_concat(p.provider, char(31)) AS providers FROM statistics_current_items i "
        "LEFT JOIN statistics_current_providers p ON p.feature=i.feature AND p.item_key=i.item_key "
        "WHERE i.feature=? GROUP BY i.item_key",
        (feature,),
    ).fetchall()
    return {
        str(row["item_key"]): {
            "src": row["src"] or "",
            "title": row["title"] or "",
            "type": row["media_type"] or "",
            "providers": sorted(p for p in str(row["providers"] or "").split(_SEP) if p),
        }
        for row in rows
    }


def _apply_changes(
    buckets: _Buckets, current: Mapping[str, tuple[int, int]], stored: Mapping[str, Any], describe: Describe
) -> dict[str, Any]:
    processed = 0
    for provider in sorted(set(stored) | set(current)):
        state = current.get(provider)
        since = stored.get(provider)
        if state is not None and since == state[1]:
            continue
        buckets.drop_missing(provider, state[0] if state else None)
        if state is not None:
            processed += buckets.upsert(provider, state[0], since if isinstance(since, int) else None, describe)
    result = buckets.finish()
    result["processed"] = processed
    return result


Changes = Callable[[Mapping[str, Any]], Mapping[str, Any]]


def refresh_feature(
    base_path: str | Path,
    feature: str,
    describe: Describe,
    *,
    passive: bool = False,
    on_changes: Changes | None = None,
) -> dict[str, Any] | None:
    meta_key = f"stats_stamps:{feature}"
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return None
        current = _state_stamps(conn, feature)
        stamps = {provider: stamp for provider, (_, stamp) in current.items()}
        raw = _get_statistics_meta(conn, meta_key)
        try:
            stored = json.loads(raw) if isinstance(raw, str) else None
        except ValueError:
            stored = None
        if not isinstance(stored, dict):
            stored = None
        if stored == stamps:
            return None
        if passive and (stored is None or set(stored) - set(current)):
            return None
        result: dict[str, Any] | None = None
        rewound = stored is not None and any(
            isinstance(stored.get(provider), int) and stamp < stored[provider] for provider, stamp in stamps.items()
        )
        large = stored is not None and (rewound or _pending_changes(conn, feature, current, stored) > _INCREMENTAL_LIMIT)
        if passive and large:
            return None

        def save(changed: Mapping[str, Any], rows: Mapping[str, Any] | None = None) -> None:
            _set_statistics_meta(conn, meta_key, json.dumps(stamps, sort_keys=True), _now())
            if rows is None and on_changes is not None:
                rows = on_changes(changed)
            if rows:
                _write_rows(conn, **rows)

        if stored is not None and not large:
            try:
                with conn:
                    result = _apply_changes(_Buckets(conn, feature), current, stored, describe)
                    save(result)
            except sqlite3.OperationalError:
                raise
            except sqlite3.DatabaseError:
                result = None
        if result is None:
            diff = stored is not None
            before = _current_snapshot(conn, feature) if diff else {}
            prefer: dict[str, str] | None = None
            if diff:
                prefer = {}
                for row in conn.execute("SELECT alias,item_key FROM statistics_alias_owners WHERE feature=? ORDER BY rowid", (feature,)):
                    if str(row["item_key"]) in before:
                        prefer.setdefault(str(row["alias"]), str(row["item_key"]))
            buckets = _Buckets(conn, feature)
            after, members, alias_of = buckets.collect(current, describe, prefer)
            del prefer
            changed = {
                "added": {key: value for key, value in after.items() if key not in before} if diff else {},
                "removed": {key: value for key, value in before.items() if key not in after},
            }
            rows = on_changes(changed) if on_changes is not None else {}
            with conn:
                buckets.rebuild()
                result = buckets.write(after, members, alias_of)
                result.update(changed)
                save(result, rows)
            del rows
            del before, after, members, alias_of
        count = conn.execute("SELECT COUNT(*) FROM statistics_current_items WHERE feature=?", (feature,)).fetchone()
        result["count"] = int(count[0] or 0) if count else 0
        return result


def feature_count(base_path: str | Path, feature: str) -> int:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return 0
        row = conn.execute("SELECT COUNT(*) FROM statistics_current_items WHERE feature=?", (feature,)).fetchone()
        return int(row[0] or 0) if row else 0


def clear_statistics(base_path: str | Path) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        with conn:
            for table in (
                "statistics_events",
                "statistics_samples",
                "statistics_current_providers",
                "statistics_current_items",
                "statistics_current_members",
                "statistics_alias_owners",
                "statistics_counters",
                "statistics_last_run",
                "statistics_http_events",
                "statistics_http_counters",
                "statistics_http_last",
                "statistics_feature_totals",
                "statistics_ingested_runs",
                "statistics_meta",
            ):
                conn.execute(f"DELETE FROM {table}")
