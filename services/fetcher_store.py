# services/fetcher_store.py
# CrossWatch - Stored entries and matches for CrossWatch Fetcher
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any

from cw_platform.config_base import CONFIG_BASE, load_config
from cw_platform.provider_instances import get_instance_block

SCHEMA = 4
WATCHED_PERCENT = 80
WATCHED_RANGE = (50, 95)
RESUME_FROM_PERCENT = 3
RESUME_SECONDS = 30 * 86400
STATUSES = ("ready", "unclear_title", "unclear_episode", "no_progress", "unfinished", "reading", "matching",
            "playing", "extra")
UNCERTAIN = ("unclear_title", "unclear_episode", "no_progress")
NEXT_EPISODE_SECONDS = (15 * 60, 30 * 86400)
_LOCK = threading.RLock()

_SQL = f"""
CREATE TABLE IF NOT EXISTS entries (
  id INTEGER PRIMARY KEY,
  instance TEXT NOT NULL, service TEXT NOT NULL, profile TEXT NOT NULL,
  video_id TEXT NOT NULL, title_id TEXT NOT NULL, kind TEXT NOT NULL,
  started_at INTEGER NOT NULL, watched_at INTEGER NOT NULL, history_at INTEGER,
  progress REAL, resume REAL, duration REAL,
  season INTEGER, number INTEGER, title TEXT NOT NULL DEFAULT '', show_title TEXT NOT NULL DEFAULT '',
  season_label TEXT NOT NULL DEFAULT '', source TEXT NOT NULL DEFAULT 'history',
  detail_at INTEGER NOT NULL DEFAULT 0, open_until INTEGER NOT NULL DEFAULT 0,
  m_season INTEGER, m_episode INTEGER, m_title TEXT NOT NULL DEFAULT '', m_state TEXT NOT NULL DEFAULT '',
  UNIQUE (instance, service, profile, video_id, started_at)
);
CREATE INDEX IF NOT EXISTS entries_title ON entries (instance, service, title_id);
CREATE INDEX IF NOT EXISTS entries_order ON entries (instance, watched_at);
CREATE TABLE IF NOT EXISTS titles (
  instance TEXT NOT NULL, service TEXT NOT NULL, title_id TEXT NOT NULL,
  kind TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', year INTEGER,
  state TEXT NOT NULL DEFAULT '',
  seasons TEXT NOT NULL DEFAULT '', other_title TEXT NOT NULL DEFAULT '', tries INTEGER NOT NULL DEFAULT 0,
  match TEXT NOT NULL DEFAULT '', match_state TEXT NOT NULL DEFAULT '', reason TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (instance, service, title_id)
);
CREATE TABLE IF NOT EXISTS services (
  instance TEXT NOT NULL, service TEXT NOT NULL, info TEXT NOT NULL,
  PRIMARY KEY (instance, service)
);
DROP TABLE IF EXISTS batches;
DROP VIEW IF EXISTS rows;
CREATE VIEW rows AS
SELECT e.*, t.title AS t_title, t.year AS t_year, t.match, t.match_state, t.reason, t.state AS t_state,
  CASE
    WHEN e.open_until > CAST(strftime('%s', 'now') AS INTEGER) THEN 'playing'
    WHEN e.detail_at = 0 THEN 'reading'
    WHEN t.state = 'extra' THEN 'extra'
    WHEN e.progress IS NOT NULL AND e.progress < watched_percent(e.instance) THEN 'unfinished'
    WHEN t.match_state = '' THEN 'matching'
    WHEN t.match_state = 'unclear' THEN 'unclear_title'
    WHEN e.kind = 'episode' AND e.m_state = '' THEN 'matching'
    WHEN e.kind = 'episode' AND e.m_state = 'unclear' THEN 'unclear_episode'
    WHEN e.progress IS NULL AND NOT EXISTS (SELECT 1 FROM entries n WHERE n.instance = e.instance AND n.service = e.service
      AND n.profile = e.profile AND n.title_id = e.title_id AND n.kind = 'episode'
      AND n.started_at - e.started_at BETWEEN {NEXT_EPISODE_SECONDS[0]} AND {NEXT_EPISODE_SECONDS[1]}
      AND ((n.m_state = 'ok' AND n.m_season = e.m_season AND n.m_episode = e.m_episode + 1) OR (n.season = e.season + 1 AND n.number = 1
        AND e.number = CASE WHEN json_valid(t.seasons) THEN json_extract(t.seasons, '$."' || e.season || '"') END))) THEN 'no_progress'
    ELSE 'ready'
  END AS status
FROM entries e JOIN titles t USING (instance, service, title_id);
"""


class StoreUnreadable(RuntimeError):
    pass


def percent_of(block: Mapping[str, Any]) -> int:
    value = block.get("watched_percent")
    return min(max(value, WATCHED_RANGE[0]), WATCHED_RANGE[1]) if isinstance(value, int) and not isinstance(value, bool) else WATCHED_PERCENT


def _percents() -> Callable[[str], int]:
    known: dict[str, int] = {}
    cfg: dict[str, Any] | None = None

    def percent(instance: str) -> int:
        nonlocal cfg
        if instance not in known:
            cfg = (load_config() or {}) if cfg is None else cfg
            known[instance] = percent_of(get_instance_block(cfg, "fetcher", instance))
        return known[instance]

    return percent


def path() -> Path:
    return Path(CONFIG_BASE()) / ".cw_state" / "fetcher.sqlite3"


def _upgrade(conn: sqlite3.Connection) -> None:
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    if version >= SCHEMA:
        return
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(entries)")}
    for name in ("resume", "duration"):
        if columns and name not in columns:
            conn.execute(f"ALTER TABLE entries ADD COLUMN {name} REAL")
    if columns and "resume" not in columns:
        conn.execute("UPDATE entries SET resume=progress WHERE watched_at>=?", (now() - RESUME_SECONDS,))
    if columns and version < 3:
        conn.execute("UPDATE entries SET m_state='' WHERE m_state='unclear'")
        conn.execute("UPDATE titles SET match_state='', reason='', tries=0 WHERE match_state='unclear'")
    for statement in _SQL.split(";\n"):
        if statement.strip():
            conn.execute(statement)
    conn.execute(f"PRAGMA user_version={SCHEMA}")


def _connect() -> sqlite3.Connection:
    target = path()
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(target, timeout=30, isolation_level=None)
    try:
        conn.row_factory = sqlite3.Row
        conn.create_function("watched_percent", 1, _percents())
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA:
            raise StoreUnreadable("The streaming history file is from a newer CrossWatch version.")
        if version < SCHEMA:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            _upgrade(conn)
            conn.execute("COMMIT")
        return conn
    except BaseException:
        conn.close()
        raise


@contextmanager
def reading() -> Generator[sqlite3.Connection]:
    try:
        conn = _connect()
    except (sqlite3.Error, OSError) as exc:
        raise StoreUnreadable("The streaming history file could not be read.") from exc
    try:
        yield conn
    except sqlite3.DatabaseError as exc:
        raise StoreUnreadable("The streaming history file could not be read.") from exc
    finally:
        conn.close()


@contextmanager
def writing() -> Generator[sqlite3.Connection]:
    with _LOCK, reading() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")


def now() -> int:
    return int(time.time())


def _loads(value: Any) -> dict[str, Any]:
    try:
        data = json.loads(value or "{}")
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def service_info(conn: sqlite3.Connection, instance: str, service: str) -> dict[str, Any]:
    row = conn.execute("SELECT info FROM services WHERE instance=? AND service=?", (instance, service)).fetchone()
    return _loads(row["info"]) if row else {}


def save_service_info(conn: sqlite3.Connection, instance: str, service: str, **values: Any) -> dict[str, Any]:
    info = {**service_info(conn, instance, service), **values}
    info = {key: value for key, value in info.items() if value is not None}
    conn.execute("INSERT INTO services VALUES (?, ?, ?) ON CONFLICT(instance, service) DO UPDATE SET info=excluded.info",
                 (instance, service, json.dumps(info, ensure_ascii=False)))
    return info


def put_title(conn: sqlite3.Connection, instance: str, service: str, title_id: str, kind: str, title: str, year: int | None = None) -> None:
    conn.execute(
        "INSERT INTO titles (instance, service, title_id, kind, title, year) VALUES (?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(instance, service, title_id) DO UPDATE SET "
        "title=CASE WHEN titles.title='' THEN excluded.title ELSE titles.title END, year=COALESCE(titles.year, excluded.year)",
        (instance, service, title_id, kind, title, year))


def match_of(row: Mapping[str, Any]) -> dict[str, Any]:
    return _loads(row["match"])


def watched_percent(conn: sqlite3.Connection, instance: str) -> int:
    return int(conn.execute("SELECT watched_percent(?)", (instance,)).fetchone()[0])


def counts(conn: sqlite3.Connection, instance: str, service: str = "") -> dict[str, int]:
    where, args = ("instance=? AND service=?", (instance, service)) if service else ("instance=?", (instance,))
    out = dict.fromkeys(STATUSES, 0)
    out.update({row[0]: row[1] for row in conn.execute(f"SELECT status, COUNT(*) FROM rows WHERE {where} GROUP BY status", args)})
    out["total"] = sum(out[status] for status in STATUSES)
    return out


def match_again(conn: sqlite3.Connection, instance: str, service: str = "", reason: str = "") -> None:
    args = (instance, service, service, reason, reason)
    conn.execute("UPDATE entries SET m_state='' WHERE m_state='unclear' AND instance=? AND (?='' OR service=?) AND EXISTS (SELECT 1 FROM titles t "
                 "WHERE t.instance=entries.instance AND t.service=entries.service AND t.title_id=entries.title_id AND (?='' OR t.reason=?))", args)
    conn.execute("UPDATE titles SET match_state='', reason='', tries=0 WHERE match_state='unclear' AND instance=? AND (?='' OR service=?) AND (?='' OR reason=?)", args)


def delete_instance(instance: str, service: str = "") -> None:
    if not path().exists():
        return
    with writing() as conn:
        for table in ("entries", "titles", "services"):
            if service:
                conn.execute(f"DELETE FROM {table} WHERE instance=? AND service=?", (instance, service))
            else:
                conn.execute(f"DELETE FROM {table} WHERE instance=?", (instance,))


__all__ = ["RESUME_FROM_PERCENT", "RESUME_SECONDS", "STATUSES", "StoreUnreadable", "UNCERTAIN", "WATCHED_PERCENT", "WATCHED_RANGE", "counts", "delete_instance", "match_again", "match_of", "now", "path",
           "percent_of", "put_title", "reading", "save_service_info", "service_info", "watched_percent", "writing"]
