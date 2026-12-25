# providers/sync/stremio/_feed.py
# CrossWatch - Saved copy of large Stremio libraries, kept current with the Stremio change list
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from cw_platform.config_base import state_dir
from providers.sync._log import log

from . import _common

SCHEMA = 1
KEEP_ABOVE = 1000
MAX_CHANGED = 1000
UNUSED_FIELDS = frozenset({"background", "logo", "posterShape", "behaviorHints"})

Rows = dict[str, dict[str, Any]]

_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:32]


def _account(adapter: Any) -> str:
    reader = getattr(getattr(adapter, "client", None), "auth_key", None)
    key = str(reader() or "") if callable(reader) else ""
    return _digest(key) if key else ""


def library_path(adapter: Any) -> Path:
    identity = json.dumps([str(getattr(adapter, "instance_id", "default")), _common.stremio_profile_id(adapter)])
    return state_dir() / f"stremio_library.{_digest(identity)}.json"


def _lock(path: Path) -> threading.Lock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(str(path), threading.Lock())


def _keyed(rows: Iterable[Mapping[str, Any]]) -> Rows:
    return {_common.record_id(row): {key: value for key, value in row.items() if key not in UNUSED_FIELDS}
            for row in rows if _common.record_id(row)}


def _load(path: Path, account: str) -> Rows | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data["schema"] != SCHEMA or data["account"] != account or not data["rows"]:
            return None
        return {str(row["_id"]): row for row in data["rows"]}
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _forget(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        log("STREMIO", "feed", "warn", "feed_file_delete_failed")


def _save(path: Path, account: str, rows: Rows) -> None:
    if len(rows) <= KEEP_ABOVE:
        _forget(path)
        return
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=path.stem, suffix=".tmp", delete=False) as handle:
            temporary = handle.name
            json.dump({"schema": SCHEMA, "account": account, "rows": list(rows.values())}, handle, ensure_ascii=False, separators=(",", ":"))
        os.replace(temporary, path)
        temporary = None
    except OSError:
        log("STREMIO", "feed", "warn", "feed_file_save_failed")
    finally:
        if temporary is not None:
            try:
                Path(temporary).unlink(missing_ok=True)
            except OSError:
                pass


def _change_list(adapter: Any) -> dict[str, int] | None:
    data = adapter.client.request_json("datastoreMeta", {"collection": _common.COLLECTION})
    rows = data.get("result") if isinstance(data, Mapping) else data
    if not isinstance(rows, list) or not rows:
        return None
    out: dict[str, int] = {}
    for row in rows:
        if not isinstance(row, list) or len(row) != 2 or not isinstance(row[0], str) or not row[0] or type(row[1]) is not int:
            return None
        out[row[0]] = row[1]
    return out


def _follow(adapter: Any, rows: Rows) -> tuple[Rows, int] | None:
    current = _change_list(adapter)
    if current is None:
        return None
    changed = [key for key, stamp in current.items() if key not in rows or _common.epoch_ms(rows[key].get("_mtime")) != stamp]
    if len(changed) > MAX_CHANGED:
        return None
    kept = {key: row for key, row in rows.items() if key in current}
    for start in range(0, len(changed), _common.WRITE_CHUNK):
        kept.update(_keyed(_common.datastore_get(adapter, ids=changed[start:start + _common.WRITE_CHUNK])))
    if kept.keys() != current.keys():
        return None
    return kept, len(changed) + len(rows.keys() - current.keys())


def library_records(adapter: Any) -> list[Mapping[str, Any]]:
    account = "" if _common.is_capture_mode() else _account(adapter)
    if not account:
        return _common.datastore_get(adapter, all_records=True)
    path = library_path(adapter)
    with _lock(path):
        saved = _load(path, account)
        if saved is not None:
            try:
                followed = _follow(adapter, saved)
            except Exception as exc:
                log("STREMIO", "feed", "warn", "feed_unavailable", error_type=exc.__class__.__name__)
                followed = None
            if followed is not None:
                rows, changes = followed
                if changes:
                    _save(path, account, rows)
                log("STREMIO", "feed", "info", "feed_caught_up", rows=len(rows), changes=changes)
                return list(rows.values())
        records = _common.datastore_get(adapter, all_records=True)
        rows = _keyed(records)
        _save(path, account, rows)
        log("STREMIO", "feed", "info", "feed_full_read", rows=len(rows))
        return records
