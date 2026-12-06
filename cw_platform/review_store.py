# cw_platform/review_store.py
# CrossWatch - Reviewed sync issues that later runs no longer report.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from collections.abc import Iterable
from contextlib import closing
from pathlib import Path

from .config_base import CONFIG_BASE

ISSUE_RETENTION_SECONDS = 30 * 86400
_CHUNK = 500
_RUN_SIGNATURES = "SELECT m.signature FROM run_sets r JOIN set_members m ON m.set_id=r.set_id WHERE r.run_id=?"


class ReviewedIssueStore:
    def __init__(self, path: Path | None = None):
        self.path = (path or CONFIG_BASE() / "state" / "reviewed-issues.sqlite3").resolve()

    @staticmethod
    def _ensure_schema(conn: sqlite3.Connection) -> None:
        conn.execute("CREATE TABLE IF NOT EXISTS issues(signature TEXT PRIMARY KEY, scope TEXT NOT NULL, title TEXT NOT NULL, "
                     "reason TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS set_members(set_id TEXT NOT NULL, signature TEXT NOT NULL, "
                     "PRIMARY KEY(set_id, signature)) WITHOUT ROWID")
        conn.execute("CREATE TABLE IF NOT EXISTS run_sets(run_id TEXT NOT NULL, set_id TEXT NOT NULL, created_at INTEGER NOT NULL, "
                     "PRIMARY KEY(run_id, set_id)) WITHOUT ROWID")
        conn.execute("CREATE INDEX IF NOT EXISTS run_sets_set ON run_sets(set_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS set_members_signature ON set_members(signature)")
        conn.execute("CREATE TABLE IF NOT EXISTS reviewed(signature TEXT PRIMARY KEY, scope TEXT NOT NULL, title TEXT NOT NULL, "
                     "reason TEXT NOT NULL, created_at INTEGER NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS review_sources(signature TEXT NOT NULL, source TEXT NOT NULL, "
                     "PRIMARY KEY(signature, source)) WITHOUT ROWID")
        conn.execute("CREATE INDEX IF NOT EXISTS review_sources_source ON review_sources(source)")

    def _read(self) -> sqlite3.Connection | None:
        if not self.path.exists():
            return None
        return sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=30)

    def _write(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=30)
        self._ensure_schema(conn)
        return conn

    def reviewed_among(self, signatures: Iterable[str]) -> set[str]:
        wanted = sorted({str(value) for value in signatures if value})
        conn = self._read() if wanted else None
        if conn is None:
            return set()
        found: set[str] = set()
        with closing(conn):
            try:
                for start in range(0, len(wanted), _CHUNK):
                    chunk = wanted[start:start + _CHUNK]
                    marks = ",".join("?" for _ in chunk)
                    found.update(row[0] for row in conn.execute(f"SELECT signature FROM reviewed WHERE signature IN ({marks})", chunk))
            except sqlite3.OperationalError:
                return set()
        return found

    def reviewed_signatures(self) -> set[str]:
        conn = self._read()
        if conn is None:
            return set()
        with closing(conn):
            return {row[0] for row in conn.execute("SELECT signature FROM reviewed")}

    def reviewed_in(self, scope: str) -> set[str]:
        conn = self._read()
        if conn is None:
            return set()
        with closing(conn):
            try:
                return {row[0] for row in conn.execute("SELECT signature FROM reviewed WHERE scope=?", (scope,))}
            except sqlite3.OperationalError:
                return set()

    def record_issues(self, run_id: str, scope: str, issues: list[dict]) -> None:
        rows = {str(row["signature"]): row for row in issues if row.get("signature")}
        if not run_id or not rows:
            return
        now = int(time.time())
        set_id = hashlib.sha256(json.dumps([scope, sorted(rows)]).encode()).hexdigest()
        with closing(self._write()) as conn, conn:
            if conn.execute("DELETE FROM run_sets WHERE created_at<?", (now - ISSUE_RETENTION_SECONDS,)).rowcount:
                conn.execute("DELETE FROM set_members WHERE set_id NOT IN (SELECT set_id FROM run_sets)")
                conn.execute("DELETE FROM issues WHERE signature NOT IN (SELECT signature FROM set_members)")
            conn.executemany("INSERT INTO issues VALUES (?,?,?,?) ON CONFLICT(signature) DO UPDATE SET scope=excluded.scope, "
                             "title=excluded.title, reason=excluded.reason WHERE scope<>excluded.scope OR title<>excluded.title "
                             "OR reason<>excluded.reason",
                             [(signature, scope, str(row.get("title") or ""), str(row.get("reason") or "")) for signature, row in rows.items()])
            if not conn.execute("SELECT 1 FROM set_members WHERE set_id=? LIMIT 1", (set_id,)).fetchone():
                conn.executemany("INSERT INTO set_members VALUES (?,?)", [(set_id, signature) for signature in rows])
            conn.execute("INSERT OR REPLACE INTO run_sets VALUES (?,?,?)", (run_id, set_id, now))

    def run_issues(self, run_id: str) -> dict[str, int]:
        conn = self._read() if run_id else None
        if conn is None:
            return {"open": 0, "reviewed": 0}
        with closing(conn):
            try:
                row = conn.execute(f"SELECT COUNT(*), COUNT(r.signature) FROM ({_RUN_SIGNATURES} GROUP BY m.signature) i "
                                   "JOIN issues s ON s.signature=i.signature LEFT JOIN reviewed r ON r.signature=i.signature", (run_id,)).fetchone()
            except sqlite3.OperationalError:
                return {"open": 0, "reviewed": 0}
        return {"open": int(row[0]) - int(row[1]), "reviewed": int(row[1])}

    def review_run(self, run_id: str) -> dict[str, int]:
        if run_id and self.path.exists():
            with closing(self._write()) as conn, conn:
                conn.execute(f"INSERT OR IGNORE INTO reviewed SELECT signature, scope, title, reason, ? FROM issues "
                             f"WHERE signature IN ({_RUN_SIGNATURES})", (int(time.time()), run_id))
                conn.execute(f"INSERT OR IGNORE INTO review_sources SELECT signature, ? FROM issues WHERE signature IN ({_RUN_SIGNATURES})",
                             (f"run:{run_id}", run_id))
        return self.run_issues(run_id)

    def unreview_run(self, run_id: str) -> dict[str, int]:
        if run_id and self.path.exists():
            with closing(self._write()) as conn, conn:
                conn.execute(f"DELETE FROM reviewed WHERE signature IN (SELECT signature FROM review_sources WHERE source=?) "
                             f"OR signature IN ({_RUN_SIGNATURES})", (f"run:{run_id}", run_id))
                self._drop_orphan_sources(conn)
        return self.run_issues(run_id)

    def review_items(self, issues: Iterable[dict], source: str = "") -> None:
        rows = {str(row["signature"]): row for row in issues if row.get("signature")}
        if not rows:
            return
        now = int(time.time())
        with closing(self._write()) as conn, conn:
            conn.executemany("INSERT OR IGNORE INTO reviewed VALUES (?,?,?,?,?)",
                             [(signature, str(row.get("scope") or ""), str(row.get("title") or ""), str(row.get("reason") or ""), now)
                              for signature, row in rows.items()])
            conn.executemany("INSERT OR IGNORE INTO review_sources VALUES (?,?)",
                             [(signature, str(row.get("source") or source)) for signature, row in rows.items()])

    def unreview_items(self, signatures: Iterable[str]) -> None:
        wanted = sorted({str(value) for value in signatures if value})
        if not wanted or not self.path.exists():
            return
        with closing(self._write()) as conn, conn:
            for start in range(0, len(wanted), _CHUNK):
                chunk = wanted[start:start + _CHUNK]
                conn.execute(f"DELETE FROM reviewed WHERE signature IN ({','.join('?' for _ in chunk)})", chunk)
            self._drop_orphan_sources(conn)

    def purge(self, scope: str) -> None:
        if scope and self.path.exists():
            with closing(self._write()) as conn, conn:
                conn.execute("DELETE FROM issues WHERE scope=?", (scope,))
                conn.execute("DELETE FROM reviewed WHERE scope=?", (scope,))
                self._drop_orphan_sources(conn)

    @staticmethod
    def _drop_orphan_sources(conn: sqlite3.Connection) -> None:
        conn.execute("DELETE FROM review_sources WHERE signature NOT IN (SELECT signature FROM reviewed)")
