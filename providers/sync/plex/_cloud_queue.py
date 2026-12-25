# /providers/sync/plex/_cloud_queue.py
# Queues per pair and per manual send target for Plex cloud history writes that exceed the account's date edit limit
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from typing import Any

from cw_platform.orchestrator._scope import scope_safe
from cw_platform.provider_instances import is_sync_user_instance, normalize_instance_id

from .._mod_common import single_write_active
from . import _common as common
from ._discover_history import enabled

PREFIX = "plex_cloud_queue."
SUFFIX = ".sqlite3"
QUEUED = "queued"
MANUAL = "manual"
_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)",
    "CREATE TABLE IF NOT EXISTS items (signature TEXT PRIMARY KEY, position INTEGER NOT NULL, epoch INTEGER NOT NULL, "
    "item TEXT NOT NULL, run_id TEXT, attempts INTEGER NOT NULL DEFAULT 0)",
    "CREATE INDEX IF NOT EXISTS items_position ON items(position)",
    "CREATE TABLE IF NOT EXISTS failed (signature TEXT PRIMARY KEY, reason TEXT NOT NULL)",
)


def _pack(item: Mapping[str, Any]) -> str:
    row = {**common.id_minimal(item), "_cw_queue_key": common.canonical_key(item) or ""}
    return json.dumps(row, ensure_ascii=False, separators=(",", ":"), default=str)


class CloudQueue:
    def __init__(self, path: Path):
        self.path = path

    @contextmanager
    def _open(self, *, create: bool = False) -> Iterator[sqlite3.Connection | None]:
        if not create and not self.path.exists():
            yield None
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            for statement in _SCHEMA:
                conn.execute(statement)
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            conn.close()

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection | None]:
        try:
            with self._open() as conn:
                yield conn
        except sqlite3.DatabaseError as exc:
            if type(exc) is sqlite3.DatabaseError:
                self.discard()
            raise

    def discard(self) -> None:
        for path in (self.path, self.path.with_name(self.path.name + "-journal")):
            path.unlink(missing_ok=True)

    def meta(self) -> dict[str, str]:
        with self._read() as conn:
            return dict(conn.execute("SELECT key, value FROM meta")) if conn else {}

    def count(self) -> int:
        with self._read() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]) if conn else 0

    def signatures(self) -> set[str]:
        with self._read() as conn:
            return {row[0] for row in conn.execute("SELECT signature FROM items")} if conn else set()

    def put(self, rows: Iterable[tuple[str, Mapping[str, Any], int]], *, meta: Mapping[str, str], run_id: str = "",
            replace: bool = False) -> dict[str, str]:
        failed: dict[str, str] = {}
        try:
            self.count()
        except sqlite3.DatabaseError:
            pass
        with self._open(create=True) as conn:
            assert conn is not None
            stored = dict(conn.execute("SELECT key, value FROM meta"))
            if stored.get("account") not in (None, meta.get("account")):
                conn.execute("DELETE FROM items")
                conn.execute("DELETE FROM failed")
            conn.executemany("INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                             [(key, str(value)) for key, value in meta.items()])
            position = int(conn.execute("SELECT COALESCE(MAX(position), 0) FROM items").fetchone()[0])
            queued = {row[0] for row in conn.execute("SELECT signature FROM items")} if replace else set()
            for signature, item, epoch in rows:
                if signature in queued:
                    queued.discard(signature)
                    conn.execute("UPDATE items SET item=?, epoch=? WHERE signature=?", (_pack(item), int(epoch), signature))
                    continue
                position += 1
                known = conn.execute("SELECT reason FROM failed WHERE signature=?", (signature,)).fetchone()
                if known:
                    failed[signature] = str(known[0])
                    conn.execute("DELETE FROM failed WHERE signature=?", (signature,))
                conn.execute("INSERT OR IGNORE INTO items(signature, position, epoch, item, run_id) VALUES(?, ?, ?, ?, ?)",
                             (signature, position, int(epoch), _pack(item), run_id))
        return failed

    def next(self) -> dict[str, Any] | None:
        with self._read() as conn:
            row = conn.execute("SELECT signature, epoch, item, run_id, attempts FROM items ORDER BY position LIMIT 1").fetchone() if conn else None
        if row is None:
            return None
        return {"signature": row[0], "epoch": int(row[1]), "item": json.loads(row[2]), "run_id": row[3] or "", "attempts": int(row[4])}

    def drop(self, signatures: Iterable[str]) -> None:
        with self._read() as conn:
            if conn is not None:
                conn.executemany("DELETE FROM items WHERE signature=?", ((value,) for value in signatures))

    def finish(self, signature: str, reason: str = "") -> None:
        with self._read() as conn:
            if conn is None:
                return
            removed = conn.execute("DELETE FROM items WHERE signature=?", (signature,)).rowcount
            if reason and removed:
                conn.execute("INSERT OR REPLACE INTO failed(signature, reason) VALUES(?, ?)", (signature, reason))

    def postpone(self, signature: str, *, attempt: bool = True) -> None:
        with self._read() as conn:
            if conn is not None:
                conn.execute("UPDATE items SET position=(SELECT MAX(position) + 1 FROM items), attempts=attempts + ? WHERE signature=?",
                             (int(attempt), signature))

    def settle(self, planned: Mapping[str, list[tuple[Mapping[str, Any], int | None]]]) -> int:
        with self._read() as conn:
            if conn is None:
                return 0
            conn.execute("CREATE TEMP TABLE wanted (signature TEXT PRIMARY KEY)")
            conn.executemany("INSERT OR IGNORE INTO wanted VALUES(?)", ((value,) for value in planned))
            conn.execute("DELETE FROM failed WHERE signature NOT IN (SELECT signature FROM wanted)")
            dropped = int(conn.execute("DELETE FROM items WHERE signature NOT IN (SELECT signature FROM wanted)").rowcount)
            changed = []
            for signature, epoch in conn.execute("SELECT signature, epoch FROM items"):
                dated = [(item, at) for item, at in planned[signature] if at is not None]
                if dated and all(at != epoch for _item, at in dated):
                    changed.append((_pack(dated[0][0]), int(dated[0][1]), signature))
            conn.executemany("UPDATE items SET item=?, epoch=? WHERE signature=?", changed)
            return dropped


def queue_path(scope: str, instance: str) -> Path:
    return common._state_dir() / f"{PREFIX}{scope_safe(normalize_instance_id(instance), pair=scope)}{SUFFIX}"


def identity(config: Mapping[str, Any]) -> tuple[str, str]:
    target = config.get("_cw_cloud_queue")
    if target:
        return MANUAL, normalize_instance_id(target)
    return str(config.get("_cw_pair_scope") or ""), normalize_instance_id(config.get("_cw_provider_instance"))


def for_adapter(adapter: Any) -> CloudQueue | None:
    config = getattr(adapter, "config", None)
    if not isinstance(config, Mapping) or not enabled(adapter) or common._is_capture_mode():
        return None
    scope, instance = identity(config)
    if is_sync_user_instance(instance) or scope != MANUAL and (single_write_active() or not scope.startswith("cw2_")):
        return None
    return CloudQueue(queue_path(scope, instance))


def stored() -> list[CloudQueue]:
    return [CloudQueue(path) for path in sorted(common._state_dir().glob(f"{PREFIX}*{SUFFIX}"))]
