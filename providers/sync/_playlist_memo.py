# /providers/sync/_playlist_memo.py
# Playlist snapshot files keyed by list change stamp
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from cw_platform import capture_mode
from cw_platform.config_base import state_dir
from cw_platform.playlists import PlaylistItem


def _memo_dir() -> Path:
    return state_dir() / "playlist_memo"


def _digest(value: str, size: int) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:size]


def _memo_path(provider: str, instance: str, list_id: str) -> Path:
    return _memo_dir() / f"{provider.lower()}.{_digest(str(instance), 16)}.{_digest(str(list_id), 24)}.json"


def _lists_path(provider: str, instance: str) -> Path:
    return _memo_dir() / "lists" / f"{provider.lower()}.{_digest(str(instance), 16)}.json"


def _write_file(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(body)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def memo_get(provider: str, instance: str, list_id: str, stamp: Sequence[Any] | None, *,
             max_age: float | None = None) -> list[PlaylistItem] | None:
    if stamp is None:
        return None
    try:
        data = json.loads(_memo_path(provider, instance, list_id).read_text("utf-8"))
        if data.get("stamp") != list(stamp):
            return None
        if max_age is not None and (time.time() - float(data.get("at") or 0)) > max_age:
            return None
        return [PlaylistItem.from_dict(row) for row in data.get("items") or []]
    except Exception:
        return None


def memo_put(provider: str, instance: str, list_id: str, stamp: Sequence[Any] | None, items: Sequence[PlaylistItem]) -> None:
    if stamp is None or capture_mode.active(provider):
        return
    try:
        body = json.dumps({"at": time.time(), "stamp": list(stamp), "items": [item.to_dict() for item in items]}, ensure_ascii=False)
        _write_file(_memo_path(provider, instance, list_id), body)
    except Exception:
        memo_drop(provider, instance, list_id)


def memo_drop(provider: str, instance: str, list_id: str) -> None:
    if capture_mode.active(provider):
        return
    try:
        _memo_path(provider, instance, list_id).unlink(missing_ok=True)
    except Exception:
        pass


def memo_lists(provider: str, instance: str, list_ids: Iterable[str]) -> None:
    if capture_mode.active(provider):
        return
    current = sorted({str(lid) for lid in list_ids if str(lid or "").strip()})
    path = _lists_path(provider, instance)
    try:
        data = json.loads(path.read_text("utf-8"))
        previous = [str(lid) for lid in data.get("lists") or []] if isinstance(data, dict) else []
    except Exception:
        previous = []
    for lid in set(previous) - set(current):
        memo_drop(provider, instance, lid)
    _drop_legacy(provider)
    if previous != current:
        try:
            _write_file(path, json.dumps({"lists": current}, ensure_ascii=False))
        except Exception:
            pass


def _drop_legacy(provider: str) -> None:
    legacy = re.compile(rf"{re.escape(provider.lower())}\.[0-9a-f]{{24}}\.json")
    try:
        files = [p for p in _memo_dir().glob(f"{provider.lower()}.*.json") if legacy.fullmatch(p.name)]
    except Exception:
        return
    for old in files:
        try:
            old.unlink(missing_ok=True)
        except Exception:
            pass
