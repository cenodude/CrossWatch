# /services/profile_history_store.py
# CrossWatch - SQLite storage for profile history indexes
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import hashlib
import io
import os
import pickle
import re
import secrets
import sqlite3
import threading
import time
import zlib
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

SCHEMA = 4
BYTES_MAX = 1 << 30
STORE_DIR: Path | None = None
CHUNK = 500
COLUMNS = (
    "key", "type", "show", "month", "epoch", "anime", "mismatch", "comparable", "settled", "rating",
    "title_sort", "season0", "episode0", "season_raw", "episode_raw", "endpoints", "skip", "search", "ident",
)
_TABLES = (
    "CREATE TABLE meta (name TEXT PRIMARY KEY, value BLOB)",
    "CREATE TABLE rows (pos INTEGER PRIMARY KEY, key TEXT, type TEXT, show TEXT, month TEXT, epoch INTEGER, anime INTEGER,"
    " mismatch INTEGER, comparable INTEGER, settled INTEGER, rating, title_sort TEXT, season0 INTEGER, episode0 INTEGER,"
    " season_raw, episode_raw, endpoints TEXT, skip TEXT, search TEXT, ident TEXT, data BLOB)",
    "CREATE TABLE lookup (id INTEGER PRIMARY KEY, token TEXT, pos INTEGER)",
    "CREATE TABLE rating_alias (alias TEXT PRIMARY KEY, rating)",
    "CREATE INDEX rows_key ON rows(key)",
    "CREATE INDEX lookup_token ON lookup(token)",
)
COLLECTION_SCHEMA = "collection-3"
COLLECTION_COLUMNS = ("key", "type", "epoch", "year", "title_sort", "providers", "gaps", "search", "shelf", "on_server")
COLLECTION_TABLES = (
    "CREATE TABLE meta (name TEXT PRIMARY KEY, value BLOB)",
    "CREATE TABLE rows (pos INTEGER PRIMARY KEY, key TEXT, type TEXT, epoch REAL, year INTEGER, title_sort TEXT,"
    " providers TEXT, gaps TEXT, search TEXT, shelf TEXT, on_server INTEGER, data BLOB)",
    "CREATE TABLE lookup (id INTEGER PRIMARY KEY, token TEXT, pos INTEGER)",
    "CREATE INDEX lookup_token ON lookup(token)",
    "CREATE INDEX rows_shelf ON rows(shelf)",
)
_SAFE = re.compile(r"[^a-z0-9_]+")
_DIR_LOCK = threading.Lock()
_WRITING: set[Path] = set()


_EDITED: dict[str, float] = {"at": 0.0}
_HOLDERS: list[Callable[[], Iterable[Path | None]]] = []
_SPARES: set[Path] = set()


class _PlainUnpickler(pickle.Unpickler):
    def find_class(self, module: str, name: str) -> Any:
        raise pickle.UnpicklingError(f"Index data may not load {module}.{name}")


def _load(data: bytes) -> Any:
    return _PlainUnpickler(io.BytesIO(data)).load()


def pack(row: Mapping[str, Any]) -> bytes:
    return pickle.dumps(dict(row), protocol=pickle.HIGHEST_PROTOCOL)


def unpack(data: bytes) -> dict[str, Any]:
    return _load(data if data[:1] == b"\x80" else zlib.decompress(data))


def edited() -> None:
    _EDITED["at"] = time.time()


def settle_allowed(built: Any) -> bool:
    try:
        return float(built) > _EDITED["at"]
    except (TypeError, ValueError):
        return False


def store_dir() -> Path:
    if STORE_DIR is not None:
        return STORE_DIR
    from cw_platform.config_base import CONFIG_BASE

    return CONFIG_BASE() / "cache" / "profile_index"


def encode_endpoints(endpoints: Iterable[Sequence[str]]) -> str:
    return "".join(f"\x1e{endpoint[0]}\x1f{endpoint[1]}" for endpoint in endpoints) + "\x1e"


def endpoint_token(provider: str, instance: str | None = None) -> str:
    return f"\x1e{provider}\x1f" if instance is None else f"\x1e{provider}\x1f{instance}\x1e"


def decode_endpoints(text: str | None) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for part in str(text or "").split("\x1e"):
        if part:
            provider, _sep, instance = part.partition("\x1f")
            out.append((provider, instance))
    return out


def _digest(value: Any) -> str:
    return hashlib.sha256(repr(value).encode("utf-8", "backslashreplace")).hexdigest()[:24]


def _prefix(group: Sequence[Any]) -> str:
    source = _SAFE.sub("_", str(group[0] if group else "").lower())[:24] or "index"
    return f"{source}-{_digest(group[1] if len(group) > 1 else '')}-"


def file_for(cache_key: Sequence[Any], group: Sequence[Any] | None) -> Path:
    return store_dir() / f"{_prefix(group or tuple(cache_key)[:2])}{_digest(tuple(cache_key))}.sqlite3"


def _files() -> list[Path]:
    try:
        return [path for path in store_dir().glob("*.sqlite3") if path.is_file()]
    except OSError:
        return []


def _stray_temps() -> list[Path]:
    try:
        return [path for path in store_dir().glob("*.sqlite3.*.tmp") if path not in _WRITING]
    except OSError:
        return []


def hold(holder: Callable[[], Iterable[Path | None]]) -> None:
    if holder not in _HOLDERS:
        _HOLDERS.append(holder)


def _held() -> set[Path]:
    found: set[Path] = set()
    for holder in list(_HOLDERS):
        try:
            found.update(path for path in holder() if path is not None)
        except Exception:
            continue
    return found


def _unlink(path: Path) -> None:
    _SPARES.discard(path)
    for item in (path, Path(f"{path}-journal")):
        try:
            item.unlink(missing_ok=True)
        except OSError:
            pass


def drop_files(*, source: str | None = None, profile: Any = None, keep: Iterable[Path] = (),
               group: Sequence[Any] | None = None, spare: Iterable[Path] = ()) -> None:
    spares = set(spare)
    kept = set(keep) | spares
    with _DIR_LOCK:
        for path in _files():
            if path in kept:
                continue
            name = path.name
            if group is not None and not name.startswith(_prefix(group)):
                continue
            if source is not None and not name.startswith(_prefix((source,))[:-25]):
                continue
            if profile is not None and name.split("-")[1:2] != [_digest(profile)]:
                continue
            _unlink(path)
        _SPARES.update(path for path in spares if path.is_file())


def prune(keep: Iterable[Path]) -> None:
    kept = set(keep) | _held()
    with _DIR_LOCK:
        for path in _stray_temps():
            _unlink(path)
        files = []
        for path in _files():
            try:
                stat = path.stat()
            except OSError:
                continue
            files.append((path not in kept, path in _SPARES, -stat.st_mtime_ns, stat.st_size, path))
        files.sort()
        used = 0
        for other, _spare, _stamp, size, path in files:
            used += size
            if other and used > BYTES_MAX:
                _unlink(path)


def touch(path: Path) -> None:
    try:
        os.utime(path)
    except OSError:
        pass


class IndexStore:
    def __init__(self, path: Path | None, conn: sqlite3.Connection | None = None) -> None:
        self.path = path
        self.stamp: Any = None
        self._conn = conn
        self._lock = threading.RLock()

    @contextmanager
    def db(self) -> Iterator[sqlite3.Connection]:
        if self._conn is not None:
            with self._lock:
                yield self._conn
                self._conn.commit()
            return
        if self.path is None or not self.path.exists():
            raise FileNotFoundError(str(self.path))
        conn = sqlite3.connect(str(self.path), timeout=10)
        try:
            conn.execute("PRAGMA cache_size=-256")
            yield conn
            conn.commit()
        except sqlite3.DatabaseError as exc:
            if type(exc) is sqlite3.DatabaseError:
                conn.close()
                _unlink(self.path)
            raise
        finally:
            conn.close()

    def available(self) -> bool:
        return self._conn is not None or (self.path is not None and self.path.exists())

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        with self.db() as conn:
            return conn.execute(sql, params).fetchall()

    def scan(self, sql: str, params: Sequence[Any] = ()) -> Iterator[tuple[Any, ...]]:
        with self.db() as conn:
            cursor = conn.execute(sql, params)
            while True:
                batch = cursor.fetchmany(CHUNK)
                if not batch:
                    return
                yield from batch

    def meta(self, name: str) -> Any:
        found = self.query("SELECT value FROM meta WHERE name = ?", (name,))
        return _load(found[0][0]) if found else None

    def rows(self, positions: Iterable[int]) -> dict[int, dict[str, Any]]:
        wanted = list(dict.fromkeys(int(pos) for pos in positions))
        out: dict[int, dict[str, Any]] = {}
        with self.db() as conn:
            for start in range(0, len(wanted), CHUNK):
                part = wanted[start:start + CHUNK]
                marks = ",".join("?" * len(part))
                for pos, data in conn.execute(f"SELECT pos, data FROM rows WHERE pos IN ({marks})", part):
                    out[pos] = unpack(data)
        return out

    def rows_for_keys(self, keys: Iterable[str]) -> list[tuple[int, dict[str, Any]]]:
        wanted = list(dict.fromkeys(str(key) for key in keys))
        found: list[tuple[int, dict[str, Any]]] = []
        with self.db() as conn:
            for start in range(0, len(wanted), CHUNK):
                part = wanted[start:start + CHUNK]
                marks = ",".join("?" * len(part))
                for pos, data in conn.execute(f"SELECT pos, data FROM rows WHERE key IN ({marks})", part):
                    found.append((pos, unpack(data)))
        found.sort(key=lambda entry: entry[0])
        return found

    def save_rows(self, rows: Mapping[int, Mapping[str, Any]],
                  columns: Callable[[Mapping[str, Any]], tuple[Any, ...]],
                  tokens: Callable[[Mapping[str, Any]], Iterable[str]],
                  aliases: Callable[[Mapping[str, Any]], Iterable[tuple[str, Any]]]) -> None:
        if not rows:
            return
        update = f"UPDATE rows SET {', '.join(f'{name} = ?' for name in COLUMNS)}, data = ? WHERE pos = ?"
        with self.db() as conn:
            conn.executemany(update, [(*columns(row), pack(row), int(pos)) for pos, row in rows.items()])
            conn.executemany("INSERT INTO lookup (token, pos) SELECT ?, ? WHERE NOT EXISTS"
                             " (SELECT 1 FROM lookup WHERE token = ? AND pos = ?)",
                             [(token, int(pos), token, int(pos)) for pos, row in rows.items() for token in dict.fromkeys(tokens(row))])
            conn.executemany("INSERT OR IGNORE INTO rating_alias (alias, rating) VALUES (?, ?)",
                             [entry for row in rows.values() for entry in aliases(row)])

    def token_positions(self, token: str) -> list[int]:
        return [pos for (pos,) in self.query("SELECT pos FROM lookup WHERE token = ? GROUP BY pos ORDER BY MIN(id)", (token,))]

    def link_token(self, token: str, existing: str) -> None:
        with self.db() as conn:
            conn.execute("INSERT INTO lookup (token, pos) SELECT ?, pos FROM lookup WHERE token = ?"
                         " AND pos NOT IN (SELECT pos FROM lookup WHERE token = ?) GROUP BY pos ORDER BY MIN(id)",
                         (token, existing, token))

    def tokens_like(self, marker: str) -> list[str]:
        return [token for (token,) in self.query("SELECT DISTINCT token FROM lookup WHERE instr(token, ?) > 0", (marker,))]

    def ratings_for(self, aliases: Iterable[str]) -> dict[str, Any]:
        wanted = list(dict.fromkeys(str(alias) for alias in aliases))
        found: dict[str, Any] = {}
        with self.db() as conn:
            for start in range(0, len(wanted), CHUNK):
                part = wanted[start:start + CHUNK]
                marks = ",".join("?" * len(part))
                found.update(conn.execute(f"SELECT alias, rating FROM rating_alias WHERE alias IN ({marks})", part).fetchall())
        return found

    def has_ratings(self) -> bool:
        return bool(self.query("SELECT 1 FROM rating_alias LIMIT 1"))


def _fill(conn: sqlite3.Connection, summary: Mapping[str, Any], rows: Sequence[Mapping[str, Any]],
          columns: Callable[[Mapping[str, Any]], tuple[Any, ...]],
          tokens: Callable[[Mapping[str, Any]], Iterable[str]],
          aliases: Callable[[Mapping[str, Any]], Iterable[tuple[str, Any]]] | None = None,
          tables: Sequence[str] = _TABLES, names: Sequence[str] = COLUMNS) -> None:
    for statement in tables:
        conn.execute(statement)
    conn.executemany("INSERT INTO meta (name, value) VALUES (?, ?)",
                     [(name, pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)) for name, value in summary.items()])
    marks = ",".join("?" * (len(names) + 2))
    insert = f"INSERT INTO rows (pos, {', '.join(names)}, data) VALUES ({marks})"
    for start in range(0, len(rows), CHUNK):
        part = rows[start:start + CHUNK]
        conn.executemany(insert, [
            (start + offset, *columns(row), pack(row))
            for offset, row in enumerate(part)
        ])
        conn.executemany("INSERT INTO lookup (token, pos) VALUES (?, ?)",
                         [(token, start + offset) for offset, row in enumerate(part) for token in tokens(row)])
        if aliases is not None:
            conn.executemany("INSERT OR IGNORE INTO rating_alias (alias, rating) VALUES (?, ?)",
                             [entry for row in part for entry in aliases(row)])


def write_memory(summary: Mapping[str, Any], rows: Sequence[Mapping[str, Any]], **builders: Any) -> IndexStore:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    _fill(conn, summary, rows, **builders)
    conn.commit()
    return IndexStore(None, conn)


def write_file(path: Path, summary: Mapping[str, Any], rows: Sequence[Mapping[str, Any]], **builders: Any) -> IndexStore:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{secrets.token_hex(4)}.tmp")
    with _DIR_LOCK:
        _WRITING.add(tmp)
    conn = sqlite3.connect(str(tmp))
    try:
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        _fill(conn, summary, rows, **builders)
        conn.commit()
        conn.close()
        with open(tmp, "rb+") as handle:
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        conn.close()
        _unlink(tmp)
        raise
    finally:
        with _DIR_LOCK:
            _WRITING.discard(tmp)
    return IndexStore(path)


def open_latest(group: Sequence[Any], schema: Any = SCHEMA) -> tuple[IndexStore, dict[str, Any]] | None:
    prefix = _prefix(group)
    found = []
    for path in _files():
        if not path.name.startswith(prefix):
            continue
        try:
            found.append((path.stat().st_mtime_ns, path))
        except OSError:
            continue
    for _stamp, path in sorted(found, reverse=True):
        opened = open_file(path, None, schema)
        if opened is not None:
            return opened
    return None


def open_file(path: Path, cache_key: Any, schema: Any = SCHEMA) -> tuple[IndexStore, dict[str, Any]] | None:
    if not path.is_file():
        return None
    store = IndexStore(path)
    try:
        if store.meta("_store_schema") != schema or (cache_key is not None and store.meta("_store_key") != repr(cache_key)):
            return None
        summary = {name: _load(value) for name, value in store.query("SELECT name, value FROM meta")}
    except sqlite3.OperationalError:
        return None
    except (OSError, sqlite3.Error, pickle.PickleError, EOFError, AttributeError, ValueError, TypeError):
        _unlink(path)
        return None
    touch(path)
    return store, summary
