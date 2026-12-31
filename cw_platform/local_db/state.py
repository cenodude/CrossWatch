# cw_platform/local_db/state.py
# CrossWatch - SQLite-backed state storage
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import json
import re
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..change_signal import notify as notify_change
from ..provider_instances import is_sync_user_instance, normalize_instance_id
from .db import get_conn
from .schema import ID_KEYS

_LOCK = threading.RLock()
_EVENT_KEY_RE = re.compile(r"^(?P<base>.+)@(?P<event>(?:\d{7,}|id:.+))$")
_CACHE: dict[str, Any] = {"entry": None}
_BASELINE_ITEM_COLUMNS = [
    "provider_state_id",
    "item_key",
    "base_key",
    "event_key",
    "media_type",
    "title",
    "year",
    "season",
    "episode",
    "series_title",
    *[f"ids_{k}" for k in ID_KEYS],
    *[f"show_ids_{k}" for k in ID_KEYS],
    "watched",
    "watched_at",
    "collected_at",
    "rating",
    "rated_at",
    "progress_ms",
    "progress_percent",
    "duration_ms",
    "progress_at",
    "progress_at_source",
    "history_id",
    "trakt_history_id",
    "simkl_bucket",
    "anime_type",
    "simkl_episode_number",
    "floppy_consumption_id",
    "floppy_list_item_id",
    "floppy_season",
    "floppy_episode",
    "trakt_number_abs",
    "cw_marked",
    "cw_instance",
    "provider_item_id",
    "provider_event_id",
    "path_metadata_json",
    "media_json",
    "plex_cloud_history",
    "added_at",
    "updated_at",
]
_BASELINE_ITEM_COMPARE_COLUMNS = _BASELINE_ITEM_COLUMNS[1:-1]
_BASELINE_ITEM_INSERT_SQL = (
    f"INSERT INTO baseline_items({','.join(_BASELINE_ITEM_COLUMNS)}) "
    f"VALUES({','.join('?' for _ in _BASELINE_ITEM_COLUMNS)})"
)
_BASELINE_ITEM_UPDATE_COLUMNS = _BASELINE_ITEM_COLUMNS[2:]
_BASELINE_ITEM_UPDATE_SQL = (
    "UPDATE baseline_items SET "
    + ",".join(f"{column}=?" for column in _BASELINE_ITEM_UPDATE_COLUMNS)
    + " WHERE provider_state_id=? AND item_key=?"
)
_PATH_METADATA_FIELDS = ("media_paths", "part", "library_id")
_POOLED_ITEM_COLUMNS = frozenset({
    "media_type", "title", "year", "series_title", "progress_at_source", "simkl_bucket", "anime_type", "cw_instance",
})
_NO_IDS: tuple[None, ...] = (None,) * len(ID_KEYS)
_SIMPLE_ITEM_COLUMNS = (
    ("media_type", "type"),
    ("title", "title"),
    ("year", "year"),
    ("season", "season"),
    ("episode", "episode"),
    ("series_title", "series_title"),
    ("watched_at", "watched_at"),
    ("collected_at", "collected_at"),
    ("rated_at", "rated_at"),
    ("progress_at", "progress_at"),
    ("progress_at_source", "progress_at_source"),
    ("history_id", "history_id"),
    ("trakt_history_id", "_trakt_history_id"),
    ("simkl_bucket", "simkl_bucket"),
    ("anime_type", "anime_type"),
    ("simkl_episode_number", "_simkl_episode_number"),
    ("floppy_consumption_id", "_floppy_consumption_id"),
    ("floppy_list_item_id", "_floppy_list_item_id"),
    ("floppy_season", "_floppy_season"),
    ("floppy_episode", "_floppy_episode"),
    ("trakt_number_abs", "_trakt_number_abs"),
    ("cw_instance", "_cw_instance"),
    ("provider_item_id", "provider_item_id"),
    ("provider_event_id", "provider_event_id"),
    ("added_at", "added_at"),
)
_PFS_INSERT_SQL = (
    "INSERT INTO provider_feature_state(provider,instance,feature,mode,checkpoint_text,"
    "checkpoint_int,checkpoint_real,checkpoint_type,updated_at) VALUES(?,?,?,?,?,?,?,?,?)"
)


def _now() -> int:
    return int(time.time_ns())


def _s(value: Any) -> str | None:
    if value is None:
        return None
    if type(value) is str:
        return value or None
    if value in (None, ""):
        return None
    return str(value)


def _i(value: Any) -> int | None:
    if value is None:
        return None
    if type(value) is int:
        return value
    if value in (None, ""):
        return None
    try:
        return int(value)
    except Exception:
        return None


def _f(value: Any) -> float | None:
    if value is None:
        return None
    if value in (None, ""):
        return None
    try:
        return float(value)
    except Exception:
        return None


def _b(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, str):
        return 0 if value.strip().lower() in {"0", "false", "no", "off", ""} else 1
    if isinstance(value, (int, float)):
        return 0 if value == 0 else 1
    return 1 if bool(value) else 0


def _event_parts(key: str) -> tuple[str, str | None]:
    m = _EVENT_KEY_RE.match(str(key or ""))
    if not m:
        return str(key or ""), None
    return m.group("base"), str(key)


def _iso_from_event_key(key: str) -> str | None:
    m = _EVENT_KEY_RE.match(str(key or ""))
    if not m:
        return None
    event = str(m.group("event") or "").split("~", 1)[0]
    if not event.isdigit():
        return None
    try:
        return datetime.fromtimestamp(int(event), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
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


def _scalar_from_row(row: sqlite3.Row, prefix: str) -> Any:
    typ = row[f"{prefix}_type"]
    if typ == "bool":
        return bool(row[f"{prefix}_int"])
    if typ == "int":
        return row[f"{prefix}_int"]
    if typ == "real":
        return row[f"{prefix}_real"]
    if typ == "text":
        return row[f"{prefix}_text"]
    return None


def _set_meta(conn: sqlite3.Connection, key: str, value: Any, ts: int) -> None:
    text, iv, rv, typ = _scalar_parts(value)
    if typ is None:
        conn.execute("DELETE FROM state_meta WHERE key=?", (key,))
        return
    conn.execute(
        "INSERT INTO state_meta(key,value_text,value_int,value_real,value_type,updated_at) VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET value_text=excluded.value_text,value_int=excluded.value_int,"
        "value_real=excluded.value_real,value_type=excluded.value_type,updated_at=excluded.updated_at",
        (key, text, iv, rv, typ, ts),
    )


def _get_meta(conn: sqlite3.Connection, key: str) -> Any:
    row = conn.execute(
        "SELECT value_text,value_int,value_real,value_type FROM state_meta WHERE key=?",
        (key,),
    ).fetchone()
    if row is None:
        return None
    return _scalar_from_row(row, "value")


def _path_metadata(item: Mapping[str, Any]) -> str | None:
    fields = [k for k in ("media_paths", "part") if k in item] if item.get("media_paths") else []
    if item.get("library_id") not in (None, ""):
        fields.append("library_id")
    return json.dumps({k: item[k] for k in fields}, separators=(",", ":")) if fields else None


def _item_to_row(provider_state_id: int, key: str, item: Mapping[str, Any], ts: int) -> tuple[Any, ...]:
    base_key, event_key = _event_parts(key)
    raw_ids = item.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    raw_show_ids = item.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show_ids if isinstance(raw_show_ids, Mapping) else {}
    watched_at = _s(item.get("watched_at")) or _iso_from_event_key(key)
    id_values = [_s(ids.get(k)) for k in ID_KEYS] if ids else _NO_IDS
    show_id_values = [_s(show_ids.get(k)) for k in ID_KEYS] if show_ids else _NO_IDS
    return (
        provider_state_id,
        str(key),
        base_key,
        event_key,
        _s(item.get("type")),
        _s(item.get("title")),
        _i(item.get("year")),
        _i(item.get("season")),
        _i(item.get("episode")),
        _s(item.get("series_title")),
        *id_values,
        *show_id_values,
        _b(item.get("watched")) if "watched" in item else None,
        watched_at,
        _s(item.get("collected_at")),
        _f(item.get("rating")),
        _s(item.get("rated_at")),
        _i(item.get("progress_ms")),
        _f(item.get("progress_percent")),
        _i(item.get("duration_ms")),
        _s(item.get("progress_at")),
        _s(item.get("progress_at_source")),
        _s(item.get("history_id")),
        _s(item.get("_trakt_history_id")),
        _s(item.get("simkl_bucket")),
        _s(item.get("anime_type")),
        _i(item.get("_simkl_episode_number")),
        _s(item.get("_floppy_consumption_id")),
        _s(item.get("_floppy_list_item_id")),
        _i(item.get("_floppy_season")),
        _i(item.get("_floppy_episode")),
        _i(item.get("_trakt_number_abs")),
        _b(item.get("_cw_marked")) if "_cw_marked" in item else None,
        _s(item.get("_cw_instance")),
        _s(item.get("provider_item_id")),
        _s(item.get("provider_event_id") or item.get("_simkl_rewatch_id") or item.get("rewatch_id") or item.get("_publicmetadb_history_id") or item.get("_wetrakr_history_id")),
        _path_metadata(item),
        json.dumps({k: item[k] for k in ("format", "media_info") if item.get(k)}, separators=(",", ":"), sort_keys=True) if item.get("format") or item.get("media_info") else None,
        1 if item.get("_plex_cloud_history") is True else None,
        _s(item.get("added_at")),
        ts,
    )


def _item_reader(columns: Sequence[str]) -> Callable[[sqlite3.Row, dict[Any, Any]], dict[str, Any]]:
    at = {name: position for position, name in enumerate(columns)}
    simple = tuple((at[col], key, col in _POOLED_ITEM_COLUMNS) for col, key in _SIMPLE_ITEM_COLUMNS)
    id_at = tuple((key, at[f"ids_{key}"]) for key in ID_KEYS)
    show_id_at = tuple((key, at[f"show_ids_{key}"]) for key in ID_KEYS)
    path_at, media_at, cloud_at = at["path_metadata_json"], at["media_json"], at["plex_cloud_history"]
    watched_at, rating_at, marked_at = at["watched"], at["rating"], at["cw_marked"]
    progress_ms_at, progress_percent_at, duration_at = at["progress_ms"], at["progress_percent"], at["duration_ms"]

    def read(row: sqlite3.Row, pool: dict[Any, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for position, key, pooled in simple:
            value = row[position]
            if value is not None and value != "":
                out[key] = pool.setdefault(value, value) if pooled else value
        value = row[path_at]
        if value:
            try:
                metadata = json.loads(value)
                if isinstance(metadata, dict):
                    for key in _PATH_METADATA_FIELDS:
                        if key in metadata:
                            out[key] = metadata[key]
            except (TypeError, ValueError):
                pass
        value = row[media_at]
        if value:
            try:
                media = json.loads(value)
                if isinstance(media, dict):
                    for key in ("format", "media_info"):
                        if media.get(key):
                            out[key] = media[key]
            except (TypeError, ValueError):
                pass
        if row[cloud_at] == 1:
            out["_plex_cloud_history"] = True
        value = row[watched_at]
        if value is not None:
            out["watched"] = bool(value)
        value = row[rating_at]
        if value is not None:
            out["rating"] = value
        value = row[progress_ms_at]
        if value is not None:
            out["progress_ms"] = value
        value = row[progress_percent_at]
        if value is not None:
            out["progress_percent"] = value
        value = row[duration_at]
        if value is not None:
            out["duration_ms"] = value
        value = row[marked_at]
        if value is not None:
            out["_cw_marked"] = bool(value)
        ids: dict[str, Any] = {}
        for key, position in id_at:
            value = row[position]
            if value is not None and value != "":
                ids[key] = value
        show_ids: dict[str, Any] = {}
        for key, position in show_id_at:
            value = row[position]
            if value is not None and value != "":
                show_ids[key] = pool.setdefault(value, value)
        if ids:
            out["ids"] = ids
        if show_ids:
            out["show_ids"] = show_ids
        if "type" not in out:
            out["type"] = "movie"
        if "ids" not in out:
            out["ids"] = {}
        return out

    return read


def _row_to_item(row: sqlite3.Row, pool: dict[Any, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for col, key in _SIMPLE_ITEM_COLUMNS:
        value = row[col]
        if value not in (None, ""):
            if pool is not None and col in _POOLED_ITEM_COLUMNS:
                value = pool.setdefault(value, value)
            out[key] = value
    if row["path_metadata_json"]:
        try:
            metadata = json.loads(row["path_metadata_json"])
            if isinstance(metadata, dict):
                for key in _PATH_METADATA_FIELDS:
                    if key in metadata:
                        out[key] = metadata[key]
        except (TypeError, ValueError):
            pass
    if row["media_json"]:
        try:
            media = json.loads(row["media_json"])
            if isinstance(media, dict):
                for key in ("format", "media_info"):
                    if media.get(key):
                        out[key] = media[key]
        except (TypeError, ValueError):
            pass
    if row["plex_cloud_history"] == 1:
        out["_plex_cloud_history"] = True
    if row["watched"] is not None:
        out["watched"] = bool(row["watched"])
    if row["rating"] is not None:
        out["rating"] = row["rating"]
    if row["progress_ms"] is not None:
        out["progress_ms"] = row["progress_ms"]
    if row["progress_percent"] is not None:
        out["progress_percent"] = row["progress_percent"]
    if row["duration_ms"] is not None:
        out["duration_ms"] = row["duration_ms"]
    if row["cw_marked"] is not None:
        out["_cw_marked"] = bool(row["cw_marked"])
    ids = {k: row[f"ids_{k}"] for k in ID_KEYS if row[f"ids_{k}"] not in (None, "")}
    show_ids = {k: row[f"show_ids_{k}"] for k in ID_KEYS if row[f"show_ids_{k}"] not in (None, "")}
    if pool is not None:
        show_ids = {k: pool.setdefault(v, v) for k, v in show_ids.items()}
    if ids:
        out["ids"] = ids
    if show_ids:
        out["show_ids"] = show_ids
    if "type" not in out:
        out["type"] = "movie"
    if "ids" not in out:
        out["ids"] = {}
    return out


def _iter_feature_blocks(state: Mapping[str, Any]) -> list[tuple[str, str, str, Mapping[str, Any]]]:
    out: list[tuple[str, str, str, Mapping[str, Any]]] = []
    providers = state.get("providers")
    if not isinstance(providers, Mapping):
        return out
    for provider_raw, provider_node in providers.items():
        provider = str(provider_raw or "").upper().strip()
        if not provider or not isinstance(provider_node, Mapping):
            continue
        _collect_node(out, provider, "default", provider_node)
        instances = provider_node.get("instances")
        if isinstance(instances, Mapping):
            for inst_raw, inst_node in instances.items():
                inst = str(inst_raw or "default").strip() or "default"
                if isinstance(inst_node, Mapping):
                    _collect_node(out, provider, inst, inst_node)
    return out


def _collect_node(out: list[tuple[str, str, str, Mapping[str, Any]]], provider: str, instance: str, node: Mapping[str, Any]) -> None:
    for feature_raw, block in node.items():
        feature = str(feature_raw or "").strip().lower()
        if feature in ("instances", "manual") or not isinstance(block, Mapping):
            continue
        if "baseline" not in block and "checkpoint" not in block:
            continue
        out.append((provider, instance, feature, block))


def _feature_key(provider: str, instance: str, feature: str) -> tuple[str, str, str]:
    return (
        str(provider or "").upper().strip(),
        str(instance or "default").strip() or "default",
        str(feature or "").lower().strip(),
    )


def _baseline_items(block: Mapping[str, Any]) -> Mapping[str, Any]:
    baseline = block.get("baseline")
    baseline = baseline if isinstance(baseline, Mapping) else {}
    raw_items = baseline.get("items")
    return raw_items if isinstance(raw_items, Mapping) else {}


def _feature_mode(items: Mapping[str, Any]) -> str:
    return "event" if any(_event_parts(str(k))[1] for k in items.keys()) else "collapsed"


def _stored_item_compare_map(conn: sqlite3.Connection, provider_state_id: int, *, pair: bool = False) -> dict[str, tuple[Any, ...]]:
    columns = ",".join(_BASELINE_ITEM_COMPARE_COLUMNS)
    rows = conn.execute(
        f"SELECT {columns} FROM {'pair_baseline_items' if pair else 'baseline_items'} WHERE provider_state_id=?",
        (provider_state_id,),
    )
    return {str(row["item_key"]): tuple(row) for row in rows}


def _incoming_items(items: Mapping[Any, Any]) -> tuple[list[str], Mapping[str, Any]]:
    if all(isinstance(key, str) for key in items):
        source: Mapping[str, Any] = items
    else:
        source = {str(key): value for key, value in items.items() if isinstance(value, Mapping)}
    keys = sorted(key for key, value in source.items() if key and isinstance(value, Mapping))
    return keys, source


def _stored_item_rows(conn: sqlite3.Connection, provider_state_id: int, *, pair: bool = False) -> Iterator[tuple[str, tuple[Any, ...]]]:
    columns = ",".join(_BASELINE_ITEM_COMPARE_COLUMNS)
    rows = conn.execute(
        f"SELECT {columns} FROM {'pair_baseline_items' if pair else 'baseline_items'} "
        "WHERE provider_state_id=? ORDER BY item_key, id",
        (provider_state_id,),
    )
    pending: tuple[str, tuple[Any, ...]] | None = None
    for row in rows:
        values = tuple(row)
        key = str(values[0])
        if pending is not None and pending[0] != key:
            yield pending
        pending = (key, values)
    if pending is not None:
        yield pending


def _diff_item_rows(
    conn: sqlite3.Connection,
    provider_state_id: int,
    keys: list[str],
    source: Mapping[str, Any],
    ts: int,
    *,
    pair: bool = False,
) -> tuple[list[str], list[tuple[Any, ...]], list[tuple[Any, ...]]] | None:
    delete_keys: list[str] = []
    insert_rows: list[tuple[Any, ...]] = []
    update_rows: list[tuple[Any, ...]] = []
    position = 0
    total = len(keys)
    previous = ""
    for key, stored in _stored_item_rows(conn, provider_state_id, pair=pair):
        if key < previous:
            return None
        previous = key
        while position < total and keys[position] < key:
            insert_rows.append(_item_to_row(0, keys[position], source[keys[position]], ts))
            position += 1
        if position < total and keys[position] == key:
            row = _item_to_row(0, key, source[key], ts)
            if stored != row[1:-1]:
                update_rows.append(row)
            position += 1
        else:
            delete_keys.append(key)
    while position < total:
        insert_rows.append(_item_to_row(0, keys[position], source[keys[position]], ts))
        position += 1
    return delete_keys, insert_rows, update_rows


def _diff_item_rows_by_map(
    conn: sqlite3.Connection,
    provider_state_id: int,
    keys: list[str],
    source: Mapping[str, Any],
    ts: int,
    *,
    pair: bool = False,
) -> tuple[list[str], list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    existing = _stored_item_compare_map(conn, provider_state_id, pair=pair)
    incoming = set(keys)
    delete_keys = sorted(set(existing) - incoming)
    insert_rows = [_item_to_row(0, key, source[key], ts) for key in keys if key not in existing]
    update_rows = []
    for key in keys:
        if key in existing:
            row = _item_to_row(0, key, source[key], ts)
            if existing[key] != row[1:-1]:
                update_rows.append(row)
    return delete_keys, insert_rows, update_rows


def _replace_feature(
    conn: sqlite3.Connection,
    provider: str,
    instance: str,
    feature: str,
    block: Mapping[str, Any],
    ts: int,
    *,
    pair_scope: str | None = None,
) -> bool:
    def sql(statement: str) -> str:
        if pair_scope is None:
            return statement
        return statement.replace("provider_feature_state", "pair_feature_state").replace("baseline_items", "pair_baseline_items")

    provider, instance, feature = _feature_key(provider, instance, feature)
    if not provider or not feature:
        return False
    items = _baseline_items(block)
    mode = _feature_mode(items)
    checkpoint = _scalar_parts(block.get("checkpoint"))
    pfs = conn.execute(
        sql("SELECT * FROM provider_feature_state WHERE provider=? AND instance=? AND feature=?") + (" AND pair_scope=?" if pair_scope is not None else ""),
        (provider, instance, feature, pair_scope) if pair_scope is not None else (provider, instance, feature),
    ).fetchone()
    cp_text, cp_int, cp_real, cp_type = checkpoint
    if pfs is None:
        statement = sql(_PFS_INSERT_SQL)
        values: tuple[Any, ...] = (provider, instance, feature, mode, cp_text, cp_int, cp_real, cp_type, ts)
        if pair_scope is not None:
            statement = statement.replace("(provider,", "(pair_scope,provider,").replace("VALUES(", "VALUES(?,")
            values = (pair_scope, *values)
        cur = conn.execute(statement, values)
        pfs_id_raw = cur.lastrowid
        if pfs_id_raw is None:
            return False
        pfs_id = int(pfs_id_raw)
        conn.executemany(
            sql(_BASELINE_ITEM_INSERT_SQL),
            ((pfs_id, *_item_to_row(0, str(k), v, ts)[1:-1], ts) for k, v in items.items() if isinstance(v, Mapping)),
        )
        return True

    pfs_id = int(pfs["id"])
    current_checkpoint = (
        pfs["checkpoint_text"],
        pfs["checkpoint_int"],
        pfs["checkpoint_real"],
        pfs["checkpoint_type"],
    )
    metadata_changed = str(pfs["mode"] or "") != mode or current_checkpoint != checkpoint
    keys, source = _incoming_items(items)
    diff = _diff_item_rows(conn, pfs_id, keys, source, ts, pair=pair_scope is not None)
    if diff is None:
        diff = _diff_item_rows_by_map(conn, pfs_id, keys, source, ts, pair=pair_scope is not None)
    delete_keys, insert_rows, update_rows = diff
    del diff
    if not (metadata_changed or delete_keys or insert_rows or update_rows):
        return False

    conn.execute(
        sql("UPDATE provider_feature_state SET mode=?,checkpoint_text=?,checkpoint_int=?,"
        "checkpoint_real=?,checkpoint_type=?,updated_at=? WHERE id=?"),
        (mode, cp_text, cp_int, cp_real, cp_type, ts, pfs_id),
    )
    for offset in range(0, len(delete_keys), 500):
        chunk = delete_keys[offset:offset + 500]
        placeholders = ",".join("?" for _ in chunk)
        conn.execute(
            sql(f"DELETE FROM baseline_items WHERE provider_state_id=? AND item_key IN ({placeholders})"),
            (pfs_id, *chunk),
        )
    if insert_rows:
        conn.executemany(
            sql(_BASELINE_ITEM_INSERT_SQL),
            [(pfs_id, *row[1:-1], ts) for row in insert_rows],
        )
    if update_rows:
        conn.executemany(
            sql(_BASELINE_ITEM_UPDATE_SQL),
            [(*row[2:-1], ts, pfs_id, str(row[1])) for row in update_rows],
        )
    return True


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    if conn.in_transaction:
        yield conn
        return
    conn.execute("BEGIN")
    try:
        yield conn
    finally:
        conn.rollback()


def _fingerprint(conn: sqlite3.Connection) -> tuple[Any, ...]:
    rows = conn.execute("SELECT id,updated_at FROM provider_feature_state ORDER BY id").fetchall()
    c = conn.execute("SELECT value_int,value_text,updated_at FROM state_meta WHERE key='last_sync_epoch'").fetchone()
    return (tuple(tuple(row) for row in rows), tuple(c) if c else None)


def fingerprint(base_path: str | Path, features: set[str] | list[str] | tuple[str, ...] | None = None) -> tuple[Any, ...] | None:
    wanted = sorted({str(feature or "").strip().lower() for feature in features or [] if str(feature or "").strip()})
    conn = get_conn(base_path)
    if conn is None:
        from services.view_cache import STRICT_READ
        if STRICT_READ.get():
            raise RuntimeError("State database is unavailable")
        return None
    if not wanted:
        with _read_snapshot(conn):
            return _fingerprint(conn)
    placeholders = ",".join("?" for _ in wanted)
    rows = conn.execute(
        f"SELECT id,updated_at FROM provider_feature_state WHERE feature IN ({placeholders}) ORDER BY id",
        wanted,
    ).fetchall()
    return (str(Path(base_path).resolve()), tuple(wanted), tuple(tuple(row) for row in rows))


def _invalidate() -> None:
    _CACHE["entry"] = None
    notify_change("state")


def has_state(base_path: str | Path) -> bool:
    conn = get_conn(base_path)
    if conn is None:
        return False
    row = conn.execute("SELECT COUNT(*) FROM provider_feature_state").fetchone()
    return bool(row and int(row[0] or 0) > 0)


_RECENT_ORDER_COLUMNS = {
    "history": "watched_at",
    "ratings": "rated_at",
}


def _build_state_from_feature_rows(
    conn: sqlite3.Connection,
    rows: list[sqlite3.Row],
    *,
    recent_limit: int | None = None,
    pair: bool = False,
) -> dict[str, Any]:
    table = "pair_baseline_items" if pair else "baseline_items"
    providers: dict[str, Any] = {}
    wall: list[dict[str, Any]] = []
    pool: dict[Any, Any] = {}
    for pfs in rows:
        pnode = providers.setdefault(str(pfs["provider"]).upper(), {})
        target = pnode
        inst = str(pfs["instance"] or "default")
        if inst != "default":
            insts = pnode.setdefault("instances", {})
            target = insts.setdefault(inst, {})
        feature = str(pfs["feature"])
        feat_node: dict[str, Any] = {"baseline": {"items": {}}}
        checkpoint = _scalar_from_row(pfs, "checkpoint")
        if checkpoint is not None:
            feat_node["checkpoint"] = checkpoint
        order_column = _RECENT_ORDER_COLUMNS.get(feature) if recent_limit else None
        if order_column and recent_limit is not None:
            items = conn.execute(
                f"SELECT * FROM {table} WHERE provider_state_id=? ORDER BY {order_column} DESC LIMIT ?",
                (int(pfs["id"]), int(recent_limit)),
            )
        else:
            items = conn.execute(
                f"SELECT * FROM {table} WHERE provider_state_id=? ORDER BY item_key",
                (int(pfs["id"]),),
            )
        read = _item_reader([column[0] for column in items.description])
        for row in items:
            item = read(row, pool)
            feat_node["baseline"]["items"][str(row["item_key"])] = item
            if feature == "watchlist":
                wall.append(item)
        target[feature] = feat_node
    return {
        "providers": providers,
        "wall": _dedupe_wall(wall),
        "last_sync_epoch": _get_meta(conn, "last_sync_epoch"),
    }


def _without_sync_users(rows: list[sqlite3.Row], include_sync_users: bool) -> list[sqlite3.Row]:
    if include_sync_users:
        return rows
    return [row for row in rows if not is_sync_user_instance(row["instance"])]


def load_state(base_path: str | Path, *, include_sync_users: bool = False) -> dict[str, Any]:
    conn = get_conn(base_path)
    if conn is None:
        return {"providers": {}, "wall": [], "last_sync_epoch": None}
    with _read_snapshot(conn):
        if include_sync_users:
            rows = conn.execute("SELECT * FROM provider_feature_state ORDER BY provider, instance, feature").fetchall()
            return _build_state_from_feature_rows(conn, rows)
        path_key = str(Path(base_path).resolve())
        fp = _fingerprint(conn)
        entry = _CACHE.get("entry")
        if entry is not None and entry[0] == path_key and entry[1] == fp:
            return copy.deepcopy(entry[2])
        rows = _without_sync_users(conn.execute(
            "SELECT * FROM provider_feature_state ORDER BY provider, instance, feature"
        ).fetchall(), False)
        state = _build_state_from_feature_rows(conn, rows)
    _CACHE["entry"] = (path_key, fp, copy.deepcopy(state))
    return state


def load_state_features(
    base_path: str | Path,
    features: set[str] | list[str] | tuple[str, ...],
    *,
    recent_limit: int | None = None,
    include_sync_users: bool = False,
    scope: tuple[str, str] | None = None,
) -> dict[str, Any]:
    wanted = sorted({str(feature or "").strip().lower() for feature in features or [] if str(feature or "").strip()})
    if not wanted:
        return {"providers": {}, "wall": [], "last_sync_epoch": None}
    conn = get_conn(base_path)
    if conn is None:
        from services.view_cache import STRICT_READ
        if STRICT_READ.get():
            raise RuntimeError("State database is unavailable")
        return {"providers": {}, "wall": [], "last_sync_epoch": None}
    with _read_snapshot(conn):
        placeholders = ",".join("?" for _ in wanted)
        rows = _without_sync_users(conn.execute(
            f"SELECT * FROM provider_feature_state WHERE feature IN ({placeholders}) ORDER BY provider, instance, feature",
            wanted,
        ).fetchall(), include_sync_users)
        if scope is not None:
            provider, instance = str(scope[0] or "").upper(), normalize_instance_id(scope[1])
            rows = [row for row in rows if str(row["provider"]).upper() == provider and str(row["instance"] or "default") == instance]
        return _build_state_from_feature_rows(conn, rows, recent_limit=recent_limit)


def provider_feature_counts(
    base_path: str | Path,
    feature: str = "watchlist",
    *,
    include_sync_users: bool = False,
    instances: Mapping[str, Any] | None = None,
) -> dict[str, int]:
    feat = str(feature or "").strip().lower()
    if not feat:
        return {}
    where = "WHERE p.feature=? "
    params: list[Any] = [feat]
    if instances is not None:
        refs = [
            (str(provider or "").strip().upper(), normalize_instance_id(inst))
            for provider, values in instances.items()
            for inst in (values if isinstance(values, (list, set, tuple)) else [values])
        ]
        if not refs:
            return {}
        where += "AND (" + " OR ".join("(UPPER(p.provider)=? AND p.instance=?)" for _ in refs) + ") "
        params.extend(value for ref in refs for value in ref)
    elif not include_sync_users:
        where += "AND instr(p.instance, '~')=0 "
    conn = get_conn(base_path)
    if conn is None:
        return {}
    rows = conn.execute(
        "SELECT p.provider AS provider, COUNT(DISTINCT b.item_key) AS count "
        "FROM provider_feature_state p "
        "LEFT JOIN baseline_items b ON b.provider_state_id=p.id "
        + where +
        "GROUP BY p.provider",
        params,
    ).fetchall()
    return {
        str(row["provider"] or "").upper(): int(row["count"] or 0)
        for row in rows
        if str(row["provider"] or "").strip()
    }


def provider_names(base_path: str | Path, features: set[str] | list[str] | tuple[str, ...] | None = None) -> list[str]:
    conn = get_conn(base_path)
    if conn is None:
        return []
    wanted = sorted({str(feature or "").strip().lower() for feature in features or [] if str(feature or "").strip()})
    if wanted:
        placeholders = ",".join("?" for _ in wanted)
        rows = conn.execute(
            f"SELECT DISTINCT provider FROM provider_feature_state WHERE feature IN ({placeholders}) ORDER BY provider",
            wanted,
        ).fetchall()
    else:
        rows = conn.execute("SELECT DISTINCT provider FROM provider_feature_state ORDER BY provider").fetchall()
    return [str(row["provider"] or "").upper() for row in rows if str(row["provider"] or "").strip()]


def feature_inventory(base_path: str | Path, *, include_sync_users: bool = False) -> list[dict[str, Any]]:
    conn = get_conn(base_path)
    if conn is None:
        return []
    rows = conn.execute(
        "SELECT p.provider AS provider,p.instance AS instance,p.feature AS feature,p.mode AS mode,"
        "p.checkpoint_text AS checkpoint_text,p.checkpoint_int AS checkpoint_int,"
        "p.checkpoint_real AS checkpoint_real,p.checkpoint_type AS checkpoint_type,"
        "p.updated_at AS updated_at,COUNT(b.item_key) AS items "
        "FROM provider_feature_state p "
        "LEFT JOIN baseline_items b ON b.provider_state_id=p.id "
        "GROUP BY p.id ORDER BY p.provider,p.instance,p.feature"
    ).fetchall()
    rows = _without_sync_users(rows, include_sync_users)
    return [
        {
            "provider": str(row["provider"] or "").upper(),
            "instance": str(row["instance"] or "default"),
            "feature": str(row["feature"] or "").lower(),
            "mode": str(row["mode"] or ""),
            "checkpoint": _scalar_from_row(row, "checkpoint"),
            "items": int(row["items"] or 0),
            "updated_at": row["updated_at"],
        }
        for row in rows
    ]


def last_sync_epoch(base_path: str | Path) -> Any:
    conn = get_conn(base_path)
    if conn is None:
        return None
    return _get_meta(conn, "last_sync_epoch")


def save_state(base_path: str | Path, state: Mapping[str, Any]) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        ts = _now()
        blocks = _iter_feature_blocks(state)
        incoming = {_feature_key(provider, instance, feature) for provider, instance, feature, _ in blocks}
        for provider, instance, feature, block in blocks:
            with conn:
                _replace_feature(conn, provider, instance, feature, block, ts)
        with conn:
            existing = conn.execute(
                "SELECT id,provider,instance,feature FROM provider_feature_state"
            ).fetchall()
            stale_ids = [
                int(row["id"])
                for row in existing
                if _feature_key(row["provider"], row["instance"], row["feature"]) not in incoming
            ]
            if stale_ids:
                placeholders = ",".join("?" for _ in stale_ids)
                conn.execute(
                    f"DELETE FROM provider_feature_state WHERE id IN ({placeholders})",
                    stale_ids,
                )
            if isinstance(state, Mapping):
                _set_meta(conn, "last_sync_epoch", state.get("last_sync_epoch"), ts)
        _invalidate()


def save_feature_baseline(
    base_path: str | Path,
    *,
    provider: str,
    instance: str = "default",
    feature: str,
    items: Mapping[str, Any],
    checkpoint: Any = None,
    last_sync_epoch: Any = None,
) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        ts = _now()
        block = {"baseline": {"items": items if isinstance(items, Mapping) else {}}, "checkpoint": checkpoint}
        with conn:
            _replace_feature(conn, provider, instance, feature, block, ts)
            if last_sync_epoch is not None:
                _set_meta(conn, "last_sync_epoch", last_sync_epoch, ts)
        _invalidate()


def remove_baseline_items(base_path: str | Path, provider: str, instance: str, feature: str, keys: Iterable[str]) -> None:
    """Refresh current inventory after a manual removal; retain pair comparison history."""
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            raise RuntimeError("State database is unavailable")
        with conn:
            removed = conn.executemany(
                "DELETE FROM baseline_items WHERE item_key=? AND provider_state_id IN "
                "(SELECT id FROM provider_feature_state WHERE provider=? AND instance=? AND feature=?)",
                [(key, provider, instance, feature) for key in set(keys)],
            )
            if removed.rowcount:
                conn.execute(
                    "UPDATE provider_feature_state SET updated_at=? WHERE provider=? AND instance=? AND feature=?",
                    (_now(), provider, instance, feature),
                )
        _invalidate()


def clear_baseline_items(base_path: str | Path, provider: str, instance: str, feature: str, *,
                         gone: Iterable[str] | None = None, left: Iterable[str] = ()) -> int:
    wanted = _feature_key(provider, instance, feature)
    bases = None if gone is None else {_event_parts(key)[0] for key in gone} - {_event_parts(key)[0] for key in left}
    if bases is not None and not bases:
        return 0
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            raise RuntimeError("State database is unavailable")
        rows = conn.execute("SELECT id,provider,instance,feature FROM provider_feature_state").fetchall()
        ids = [int(row["id"]) for row in rows if _feature_key(row["provider"], row["instance"], row["feature"]) == wanted]
        removed = 0
        with conn:
            for state_id in ids:
                if bases is None:
                    count = conn.execute("DELETE FROM baseline_items WHERE provider_state_id=?", (state_id,)).rowcount
                else:
                    count = conn.executemany("DELETE FROM baseline_items WHERE provider_state_id=? AND base_key=?",
                                             [(state_id, base) for base in bases]).rowcount
                if count > 0:
                    conn.execute("UPDATE provider_feature_state SET updated_at=? WHERE id=?", (_now(), state_id))
                    removed += count
        if removed:
            _invalidate()
        return removed


def remove_feature_states(base_path: str | Path, keys: Iterable[tuple[str, str, str]]) -> tuple[int, int]:
    wanted = {_feature_key(provider, instance, feature) for provider, instance, feature in keys}
    if not wanted:
        return 0, 0
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            raise RuntimeError("State database is unavailable")
        rows = conn.execute("SELECT id,provider,instance,feature FROM provider_feature_state").fetchall()
        ids = [int(row["id"]) for row in rows if _feature_key(row["provider"], row["instance"], row["feature"]) in wanted]
        if not ids:
            return 0, 0
        placeholders = ",".join("?" for _ in ids)
        items = conn.execute(f"SELECT COUNT(*) FROM baseline_items WHERE provider_state_id IN ({placeholders})", ids).fetchone()[0]
        with conn:
            conn.execute(f"DELETE FROM provider_feature_state WHERE id IN ({placeholders})", ids)
        _invalidate()
        return len(ids), int(items or 0)


def remove_provider_instance_state(base_path: str | Path, provider: str, instance: str) -> tuple[int, int]:
    wanted = _feature_key(provider, instance, "")[:2]
    removed = items = 0
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            raise RuntimeError("State database is unavailable")
        for state_table, item_table in (("provider_feature_state", "baseline_items"), ("pair_feature_state", "pair_baseline_items")):
            rows = conn.execute(f"SELECT id,provider,instance FROM {state_table}").fetchall()
            ids = [int(row["id"]) for row in rows if _feature_key(row["provider"], row["instance"], "")[:2] == wanted]
            if not ids:
                continue
            placeholders = ",".join("?" for _ in ids)
            items += int(conn.execute(f"SELECT COUNT(*) FROM {item_table} WHERE provider_state_id IN ({placeholders})", ids).fetchone()[0] or 0)
            with conn:
                conn.execute(f"DELETE FROM {item_table} WHERE provider_state_id IN ({placeholders})", ids)
                conn.execute(f"DELETE FROM {state_table} WHERE id IN ({placeholders})", ids)
            removed += len(ids)
        _invalidate()
    return removed, items


def save_feature_blocks(
    base_path: str | Path,
    blocks: Mapping[tuple[str, str, str], Mapping[str, Any]],
    *,
    last_sync_epoch: Any = None,
) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        ts = _now()
        with conn:
            for key, block in blocks.items():
                if not isinstance(key, tuple) or len(key) != 3 or not isinstance(block, Mapping):
                    continue
                provider, instance, feature = key
                _replace_feature(conn, provider, instance, feature, block, ts)
            if last_sync_epoch is not None:
                _set_meta(conn, "last_sync_epoch", last_sync_epoch, ts)
        _invalidate()


def load_pair_state(base_path: str | Path, pair_scope: str, features: Iterable[str] | None = None) -> dict[str, Any]:
    conn = get_conn(base_path)
    if conn is None:
        raise RuntimeError("Pair state database is unavailable")
    with _read_snapshot(conn):
        params: list[Any] = [pair_scope]
        query = "SELECT * FROM pair_feature_state WHERE pair_scope=?"
        if features is not None:
            wanted = sorted(set(features))
            if not wanted:
                return {"providers": {}, "wall": [], "last_sync_epoch": None}
            query += " AND feature IN (" + ",".join("?" for _ in wanted) + ")"
            params.extend(wanted)
        rows = conn.execute(query + " ORDER BY provider,instance,feature", params).fetchall()
        state = _build_state_from_feature_rows(conn, rows, pair=True)
        state["last_sync_epoch"] = max((int(row["updated_at"]) for row in rows), default=0) / 1_000_000_000 or None
        return state


_MATCH_CHUNK = 400


def baseline_rows_matching(
    base_path: str | Path,
    features: Sequence[str],
    item_keys: Iterable[str],
    ids: Mapping[str, Iterable[str]],
    pair_scopes: Sequence[tuple[str, str]] | None,
) -> list[tuple[str, dict[str, Any]]]:
    order = [str(feature).strip().lower() for feature in features if str(feature).strip()]
    keys = sorted({str(key) for key in item_keys if key})
    values = {ns: sorted({str(v).strip().lower() for v in vals if str(v).strip()}) for ns, vals in ids.items() if ns in ID_KEYS}
    values = {ns: vals for ns, vals in values.items() if vals}
    if not order or not (keys or values) or (pair_scopes is not None and not pair_scopes):
        return []
    rank = {feature: position for position, feature in enumerate(order)}
    scope_rank = {(str(scope), str(feature).lower()): position for position, (scope, feature) in enumerate(pair_scopes or ())}
    out: list[tuple[tuple[Any, ...], str, dict[str, Any]]] = []
    conn = get_conn(base_path)
    if conn is None:
        return []
    with _read_snapshot(conn):
        marks = ",".join("?" for _ in order)
        if pair_scopes is None:
            table = "baseline_items"
            states = [row for row in conn.execute(
                f"SELECT id, provider, instance, feature FROM provider_feature_state WHERE feature IN ({marks})", order
            ).fetchall() if not is_sync_user_instance(row["instance"])]
            place = {int(row["id"]): (0,) for row in states}
        else:
            table = "pair_baseline_items"
            scopes = sorted({scope for scope, _ in scope_rank})
            states = [row for row in conn.execute(
                f"SELECT id, pair_scope, provider, instance, feature FROM pair_feature_state WHERE feature IN ({marks}) "
                f"AND pair_scope IN ({','.join('?' for _ in scopes)})", [*order, *scopes]
            ).fetchall() if (str(row["pair_scope"]), str(row["feature"])) in scope_rank]
            place = {int(row["id"]): (scope_rank[(str(row["pair_scope"]), str(row["feature"]))],) for row in states}
        if states:
            place = {
                int(row["id"]): (*place[int(row["id"])], str(row["provider"]).upper(), str(row["instance"] or "default") != "default",
                                 str(row["instance"] or "default"), rank.get(str(row["feature"]), len(rank)), int(row["id"]))
                for row in states
            }
        state_ids = sorted(place) if states else []
        seen: set[tuple[int, str]] = set()
        pool: dict[Any, Any] = {}

        def collect(sql: str, params: list[Any]) -> None:
            cur = conn.execute(sql, params)
            read = _item_reader([column[0] for column in cur.description])
            for row in cur:
                mark = (int(row["provider_state_id"]), str(row["item_key"]))
                if mark in seen:
                    continue
                seen.add(mark)
                out.append(((*place[mark[0]], mark[1]), mark[1], read(row, pool)))

        wanted = {ns: set(vals) for ns, vals in values.items()}
        columns = [(ns, f"{prefix}ids_{ns}") for ns in wanted for prefix in ("", "show_")]
        for start in range(0, len(state_ids), _MATCH_CHUNK):
            part = state_ids[start:start + _MATCH_CHUNK]
            in_states = ",".join("?" for _ in part)
            for k in range(0, len(keys), _MATCH_CHUNK):
                chunk = keys[k:k + _MATCH_CHUNK]
                collect(f"SELECT * FROM {table} WHERE provider_state_id IN ({in_states}) AND item_key IN ({','.join('?' for _ in chunk)})",
                        [*part, *chunk])
            if not columns:
                continue
            found: dict[int, set[str]] = {}
            scan = conn.execute(
                f"SELECT provider_state_id, item_key, {', '.join(column for _, column in columns)} FROM {table} "
                f"WHERE provider_state_id IN ({in_states})",
                part,
            )
            for row in scan:
                if any(str(row[column] or "").strip().lower() in wanted[ns] for ns, column in columns):
                    found.setdefault(int(row["provider_state_id"]), set()).add(str(row["item_key"]))
            for state_id, matched in found.items():
                listed = sorted(matched)
                for k in range(0, len(listed), _MATCH_CHUNK):
                    chunk = listed[k:k + _MATCH_CHUNK]
                    collect(f"SELECT * FROM {table} WHERE provider_state_id=? AND item_key IN ({','.join('?' for _ in chunk)})",
                            [state_id, *chunk])
    out.sort(key=lambda row: row[0])
    return [(key, item) for _, key, item in out]


def history_watch_rows(base_path: str | Path, endpoints: Iterable[tuple[str, str]], episodes: Iterable[int], *,
                       movies: bool, ids: set[str]) -> Iterator[dict[str, Any]]:
    numbers = sorted({int(number) for number in episodes})
    kinds = []
    if numbers:
        kinds.append(f"episode IN ({','.join('?' for _ in numbers)})" if len(numbers) <= _MATCH_CHUNK else "episode IS NOT NULL")
    if movies:
        kinds.append("media_type='movie'")
    conn = get_conn(base_path) if kinds else None
    if conn is None:
        return
    params = numbers if len(numbers) <= _MATCH_CHUNK else []
    columns = [(field, ns, f"{prefix}ids_{ns}") for field, prefix in (("ids", ""), ("show_ids", "show_")) for ns in ID_KEYS]
    with _read_snapshot(conn):
        for provider, instance in endpoints:
            state = conn.execute("SELECT id FROM provider_feature_state WHERE provider=? AND instance=? AND feature='history'",
                                 (provider, instance)).fetchone()
            if state is None:
                continue
            for row in conn.execute(
                f"SELECT media_type, season, episode, watched_at, {', '.join(column for _, _, column in columns)} FROM baseline_items "
                f"WHERE provider_state_id=? AND watched_at IS NOT NULL AND instr(item_key, '#part:')=0 AND ({' OR '.join(kinds)})",
                [state["id"], *params],
            ):
                if ids.isdisjoint(row[4:]):
                    continue
                item: dict[str, Any] = {"type": row["media_type"], "season": row["season"], "episode": row["episode"],
                                        "watched_at": row["watched_at"], "ids": {}, "show_ids": {}}
                for field, ns, column in columns:
                    if row[column] not in (None, ""):
                        item[field][ns] = row[column]
                yield item


def pair_state_updated_at(base_path: str | Path, pair_scope: str, features: Iterable[str]) -> int:
    wanted = sorted(set(features))
    if not wanted:
        return 0
    conn = get_conn(base_path)
    if conn is None:
        raise RuntimeError("Pair state database is unavailable")
    row = conn.execute(
        "SELECT MAX(updated_at) FROM pair_feature_state WHERE pair_scope=? AND feature IN (" + ",".join("?" for _ in wanted) + ")",
        [pair_scope, *wanted],
    ).fetchone()
    return int(row[0] or 0) if row else 0


def save_pair_blocks(base_path: str | Path, pair_scope: str, blocks: Mapping[tuple[str, str, str], Mapping[str, Any]], *, last_sync_epoch: Any = None) -> None:
    if not pair_scope:
        raise ValueError("Pair scope is required")
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            raise RuntimeError("Pair state database is unavailable")
        ts = _now()
        for (provider, instance, feature), block in blocks.items():
            with conn:
                _replace_feature(conn, provider, instance, feature, block, ts, pair_scope=pair_scope)
                _replace_feature(conn, provider, instance, feature, block, ts)
        if last_sync_epoch is not None:
            with conn:
                _set_meta(conn, "last_sync_epoch", last_sync_epoch, ts)
        _invalidate()


def pair_state_counts(base_path: str | Path, pair_scope: str | None = None) -> tuple[int, int]:
    conn = get_conn(base_path)
    if conn is None:
        return 0, 0
    with _read_snapshot(conn):
        where, params = (" WHERE pair_scope=?", (pair_scope,)) if pair_scope is not None else ("", ())
        baselines = conn.execute(f"SELECT COUNT(*) FROM pair_feature_state{where}", params).fetchone()[0]
        items = conn.execute(
            f"SELECT COUNT(*) FROM pair_baseline_items WHERE provider_state_id IN (SELECT id FROM pair_feature_state{where})",
            params,
        ).fetchone()[0]
        return int(baselines or 0), int(items or 0)


def clear_pair_state(base_path: str | Path, pair_scope: str) -> tuple[int, int]:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            raise RuntimeError("Pair state database is unavailable")
        removed = pair_state_counts(base_path, pair_scope)
        while True:
            with conn:
                count = conn.execute(
                    "DELETE FROM pair_baseline_items WHERE id IN ("
                    "SELECT b.id FROM pair_baseline_items b JOIN pair_feature_state p ON p.id=b.provider_state_id "
                    "WHERE p.pair_scope=? LIMIT 1000)", (pair_scope,),
                ).rowcount
            if count < 1000:
                break
        with conn:
            conn.execute("DELETE FROM pair_feature_state WHERE pair_scope=?", (pair_scope,))
            conn.execute("DELETE FROM pair_scope_owners WHERE pair_scope=?", (pair_scope,))
            conn.execute("DELETE FROM episode_group_state WHERE pair_scope=?", (pair_scope,))
            conn.execute("DELETE FROM episode_group_scrobbles WHERE pair_scope=?", (pair_scope,))
            conn.execute("DELETE FROM pair_analyzer_skips WHERE pair_scope=?", (pair_scope,))
            conn.execute("DELETE FROM pair_scope_moves WHERE old_scope=? OR new_scope=?", (pair_scope, pair_scope))
        _invalidate()
        return removed


def rename_pair_scope(base_path: str | Path, old: str, new: str, tables: tuple[str, ...]) -> bool:
    if not old or not new or old == new:
        return False
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return False
        if conn.execute("SELECT 1 FROM pair_feature_state WHERE pair_scope=? LIMIT 1", (new,)).fetchone() is not None:
            return False
        if conn.execute("SELECT 1 FROM pair_feature_state WHERE pair_scope=? LIMIT 1", (old,)).fetchone() is None:
            return False
        with conn:
            for table in tables:
                conn.execute(f"UPDATE OR IGNORE {table} SET pair_scope=? WHERE pair_scope=?", (new, old))
                conn.execute(f"DELETE FROM {table} WHERE pair_scope=?", (old,))
            conn.execute("INSERT OR REPLACE INTO pair_scope_moves(old_scope,new_scope,created_at) VALUES(?,?,?)",
                         (old, new, _now()))
        _invalidate()
        return True


def pending_scope_moves(base_path: str | Path) -> list[tuple[str, str]]:
    conn = get_conn(base_path)
    if conn is None:
        return []
    return [(str(r[0]), str(r[1])) for r in conn.execute("SELECT old_scope, new_scope FROM pair_scope_moves").fetchall()]


def finish_scope_move(base_path: str | Path, old: str) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        with conn:
            conn.execute("DELETE FROM pair_scope_moves WHERE old_scope=?", (old,))


def set_last_sync_epoch(base_path: str | Path, value: Any) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        with conn:
            _set_meta(conn, "last_sync_epoch", value, _now())
        _invalidate()


def clear_state(base_path: str | Path) -> None:
    with _LOCK:
        conn = get_conn(base_path)
        if conn is None:
            return
        with conn:
            conn.execute("DELETE FROM episode_group_state")
            conn.execute("DELETE FROM episode_group_scrobbles")
            conn.execute("DELETE FROM pair_analyzer_skips")
            conn.execute("DELETE FROM pair_baseline_items")
            conn.execute("DELETE FROM pair_scope_owners")
            conn.execute("DELETE FROM pair_scope_moves")
            conn.execute("DELETE FROM pair_feature_state")
            conn.execute("DELETE FROM baseline_items")
            conn.execute("DELETE FROM provider_feature_state")
            conn.execute("DELETE FROM state_meta")
        _invalidate()


def _dedupe_wall(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    try:
        from ..id_map import canonical_key
    except Exception:
        canonical_key = None  # type: ignore[assignment]
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for item in items:
        key = ""
        if canonical_key is not None:
            try:
                key = str(canonical_key(item) or "")
            except Exception:
                key = ""
        if not key:
            key = str(item.get("title") or id(item))
        if key in seen:
            continue
        seen.add(key)
        out.append(dict(item))
    return out
