# cw_platform/local_db/request_autopilot.py
# CrossWatch - What the download rules did and already looked at
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from .db import get_conn
from .request_titles import Place

KEEP = 500


def _open(base: str | Path) -> sqlite3.Connection:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    return conn


def write(base: str | Path, rule: str, place: Place, media: Mapping[str, Any], outcome: str, reason: str, now: int) -> None:
    conn = _open(base)
    with conn:
        conn.execute("INSERT INTO request_autopilot_log(at,rule,kind,instance,media,outcome,reason) VALUES(?,?,?,?,?,?,?)",
                     (now, rule, *place, json.dumps(dict(media), ensure_ascii=False, separators=(",", ":")), outcome, reason))
        conn.execute("DELETE FROM request_autopilot_log WHERE id <= (SELECT MAX(id) FROM request_autopilot_log) - ?", (KEEP,))


def read(base: str | Path, limit: int) -> list[dict[str, Any]]:
    rows = _open(base).execute("SELECT id,at,rule,kind,instance,media,outcome,reason FROM request_autopilot_log ORDER BY id DESC LIMIT ?", (limit,))
    return [{**{key: row[key] for key in ("id", "at", "rule", "kind", "instance", "outcome", "reason")}, "media": json.loads(row["media"])} for row in rows.fetchall()]


def done_since(base: str | Path, rule: str, since: int) -> int:
    row = _open(base).execute("SELECT COUNT(*) FROM request_autopilot_log WHERE rule=? AND at>=? AND outcome<>'failed'", (rule, since)).fetchone()
    return int(row[0])


def seen(base: str | Path, rule: str, place: Place) -> dict[str, int]:
    rows = _open(base).execute("SELECT item,at FROM request_autopilot_seen WHERE rule=? AND kind=? AND instance=?", (rule, *place))
    return {str(row[0]): int(row[1]) for row in rows}


def older(base: str | Path, rule: str, before: int) -> bool:
    return _open(base).execute("SELECT 1 FROM request_autopilot_seen WHERE rule=? AND at<=? LIMIT 1", (rule, before)).fetchone() is not None


def mark(base: str | Path, rule: str, place: Place, items: Iterable[str], now: int) -> None:
    conn = _open(base)
    with conn:
        conn.executemany("INSERT OR REPLACE INTO request_autopilot_seen(rule,kind,instance,item,at) VALUES(?,?,?,?,?)", [(rule, *place, item, now) for item in items])


def unmark(base: str | Path, rule: str, place: Place, items: Iterable[str]) -> None:
    conn = _open(base)
    with conn:
        conn.executemany("DELETE FROM request_autopilot_seen WHERE rule=? AND kind=? AND instance=? AND item=?", [(rule, *place, item) for item in items])


def forget_rule(base: str | Path, rule: str) -> None:
    conn = _open(base)
    with conn:
        conn.execute("DELETE FROM request_autopilot_seen WHERE rule=?", (rule,))


def forget_before(base: str | Path, rule: str, before: int) -> None:
    conn = _open(base)
    with conn:
        conn.execute("DELETE FROM request_autopilot_seen WHERE rule=? AND at<?", (rule, before))
