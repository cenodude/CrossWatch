# providers/scrobble/_play_window.py
# CrossWatch - Minimum time between finished plays of one title, kept across restarts and shared by watchers and webhooks
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import threading
import time
from collections.abc import Iterable

from cw_platform.local_db.db import get_conn
from providers.scrobble.routes import REWATCH_WINDOW_HOURS

WINDOW_SECONDS = REWATCH_WINDOW_HOURS * 3600

_LOCKS: dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


def account_lock(sink: str, account: str) -> threading.RLock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(json.dumps([sink, account]), threading.RLock())


def _namespace(sink: str) -> str:
    return f"{sink}_scrobble_play"


def _keys(account: str, tokens: Iterable[str]) -> list[str]:
    return [json.dumps([account, token]) for token in sorted(set(tokens))]


def recent_play(sink: str, account: str, tokens: Iterable[str]) -> bool:
    keys = _keys(account, tokens)
    if not keys:
        return False
    try:
        conn = get_conn(None)
        if conn is None:
            return False
        marks = ",".join("?" * len(keys))
        row = conn.execute(
            f"SELECT 1 FROM ttl_dedupe_entries WHERE namespace=? AND expires_at>? AND dedupe_key IN ({marks}) LIMIT 1",
            (_namespace(sink), time.time(), *keys),
        ).fetchone()
    except Exception:
        return False
    return row is not None


def note_play(sink: str, account: str, tokens: Iterable[str]) -> None:
    keys = _keys(account, tokens)
    if not keys:
        return
    now = time.time()
    try:
        conn = get_conn(None)
        if conn is None:
            return
        with conn:
            conn.execute("DELETE FROM ttl_dedupe_entries WHERE namespace=? AND expires_at<=?", (_namespace(sink), now))
            conn.executemany(
                "INSERT INTO ttl_dedupe_entries(namespace,dedupe_key,seen_at,expires_at,updated_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(namespace,dedupe_key) DO UPDATE SET seen_at=excluded.seen_at,"
                "expires_at=excluded.expires_at,updated_at=excluded.updated_at",
                [(_namespace(sink), key, now, now + WINDOW_SECONDS, time.time_ns()) for key in keys],
            )
    except Exception:
        return
