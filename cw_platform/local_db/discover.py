# cw_platform/local_db/discover.py
# CrossWatch - SQLite storage for Hub Discover suggestions and titles a profile does not want to see
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .db import get_conn


def hidden(base_path: str | Path, profile: str) -> list[dict[str, Any]]:
    conn = get_conn(base_path)
    if conn is None:
        return []
    rows = conn.execute("SELECT token,title,year FROM discover_hidden WHERE profile=? ORDER BY at DESC, token", (profile,)).fetchall()
    return [{"token": str(row["token"]), "title": str(row["title"]), "year": int(row["year"]) or None} for row in rows]


def set_hidden(base_path: str | Path, profile: str, token: str, on: bool, title: str = "", year: int = 0) -> None:
    conn = get_conn(base_path)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    with conn:
        if on:
            conn.execute("INSERT OR IGNORE INTO discover_hidden(profile,token,title,year,at) VALUES(?,?,?,?,?)", (profile, token, title, year, int(time.time())))
        else:
            conn.execute("DELETE FROM discover_hidden WHERE profile=? AND token=?", (profile, token))


def saved(base_path: str | Path, profile: str) -> tuple[str, dict[str, Any]] | None:
    conn = get_conn(base_path)
    row = conn.execute("SELECT signal,body FROM discover_picks WHERE profile=?", (profile,)).fetchone() if conn is not None else None
    if row is None:
        return None
    try:
        body = json.loads(row["body"])
    except ValueError:
        return None
    return (str(row["signal"]), body) if isinstance(body, dict) else None


def save(base_path: str | Path, profile: str, signal: str, body: Mapping[str, Any]) -> None:
    conn = get_conn(base_path)
    if conn is None:
        return
    with conn:
        conn.execute("INSERT INTO discover_picks(profile,signal,body) VALUES(?,?,?) ON CONFLICT(profile) DO UPDATE SET signal=excluded.signal,body=excluded.body",
                     (profile, signal, json.dumps(body, ensure_ascii=False, separators=(",", ":"))))


def forget(base_path: str | Path, profile: str) -> None:
    conn = get_conn(base_path)
    if conn is None:
        return
    with conn:
        for table in ("discover_hidden", "discover_picks"):
            conn.execute(f"DELETE FROM {table} WHERE profile=?", (profile,))
