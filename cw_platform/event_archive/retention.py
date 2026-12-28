# cw_platform/event_archive/retention.py
# CrossWatch - Event archive and sync report retention
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from typing import Any

from .db import get_conn
from .titles import drop_orphans, mark_dirty_for_events, mark_dirty_for_groups, prune as prune_titles, refresh_dirty

_LOG = logging.getLogger("crosswatch.event_archive")

DAY = 86400
THREAD_DAYS = {"sync": 365, "scrobble": 365, "audit": 90, "capture": 180, "backup": 365, "download": 365}
KEEP_OPEN_DOMAINS = ("sync", "scrobble")
OPEN_STATUSES = ("failed", "unresolved", "blackboxed")
REPORT_KEEP = 500
THREAD_EVENT_CAP = 50
INTERVAL = DAY
STARTUP_DELAY = 600

_CHUNK = 500
_TRIM_BATCH = 500
_worker: threading.Thread | None = None
_worker_lock = threading.Lock()
_stop = threading.Event()


def _chunks(ids: list[Any]) -> list[list[Any]]:
    return [ids[i:i + _CHUNK] for i in range(0, len(ids), _CHUNK)]


def _prune_threads(c: sqlite3.Connection, domain: str, cutoff: int) -> tuple[int, int]:
    sql = "SELECT id FROM event_groups WHERE COALESCE(domain,'sync')=? AND COALESCE(last_event_at, created_at, 0)<?"
    params: list[Any] = [domain, cutoff]
    if domain in KEEP_OPEN_DOMAINS:
        sql += f" AND NOT (acknowledged_at IS NULL AND status IN ({','.join('?' for _ in OPEN_STATUSES)}))"
        params.extend(OPEN_STATUSES)
    gids = [int(r[0]) for r in c.execute(sql, params).fetchall()]
    events = 0
    for part in _chunks(gids):
        qm = ",".join("?" for _ in part)
        with c:
            mark_dirty_for_groups(c, part)
            events += int(c.execute(f"DELETE FROM events WHERE group_id IN ({qm})", part).rowcount or 0)
            c.execute(f"DELETE FROM event_groups WHERE id IN ({qm})", part)
    return len(gids), events


def _trim_threads(c: sqlite3.Connection, cap: int) -> tuple[int, int]:
    from .groups import _GROUP_LOCK, _recompute, run_owned

    gids = [int(r[0]) for r in c.execute(
        "SELECT id FROM event_groups WHERE COALESCE(domain,'sync')='sync' AND COALESCE(operation,'')<>'run' "
        "AND COALESCE(item_key,'')<>'' AND event_count>?",
        (cap,),
    ).fetchall()]
    events = 0
    for gid in gids:
        while not _stop.is_set():
            with _GROUP_LOCK, c:
                ids = [int(r[0]) for r in c.execute(
                    "SELECT id FROM events WHERE group_id=? ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
                    (gid, _TRIM_BATCH, cap),
                )]
                if ids:
                    mark_dirty_for_events(c, ids)
                    qm = ",".join("?" for _ in ids)
                    events += int(c.execute(f"DELETE FROM events WHERE id IN ({qm})", ids).rowcount or 0)
                c.execute("UPDATE event_groups SET run_owned=? WHERE id=?", (int(run_owned(c, gid)), gid))
                if len(ids) < _TRIM_BATCH:
                    _recompute(c, gid, int(time.time()), incremental=True)
                    break
        if _stop.is_set():
            break
    return len(gids), events


def _prune_runs(c: sqlite3.Connection, cutoff: int) -> int:
    run_ids = [str(r[0]) for r in c.execute(
        "SELECT run_id FROM sync_runs WHERE COALESCE(finished_at, started_at, 0)<? "
        "AND NOT EXISTS (SELECT 1 FROM events e WHERE e.run_id=sync_runs.run_id)",
        (cutoff,),
    ).fetchall()]
    for part in _chunks(run_ids):
        qm = ",".join("?" for _ in part)
        with c:
            c.execute(f"DELETE FROM run_pairs WHERE run_id IN ({qm})", part)
            c.execute(f"DELETE FROM sync_runs WHERE run_id IN ({qm})", part)
    return len(run_ids)


def apply_retention(*, conn: sqlite3.Connection | None = None, now: int | None = None) -> dict[str, Any]:
    c = conn or get_conn()
    if c is None:
        return {"ok": False, "available": False}
    ts = int(now or time.time())
    out: dict[str, Any] = {"ok": True, "threads": {}, "events": 0, "runs": 0, "reports": 0}
    report_rows = 0
    from .groups import _GROUP_LOCK, correlate, refresh_group_flags, refresh_run_owned

    try:
        refresh_group_flags(conn=c)
        correlate(conn=c)
        with _GROUP_LOCK:
            with c:
                refresh_run_owned(c)
            for domain, days in THREAD_DAYS.items():
                groups, events = _prune_threads(c, domain, ts - days * DAY)
                out["threads"][domain] = groups
                out["events"] += events
                with c:
                    out["titles"] = out.get("titles", 0) + prune_titles(c, domain, ts - days * DAY)
            if out["events"]:
                with c:
                    refresh_run_owned(c)
                    c.execute("DELETE FROM run_issue_counts WHERE run_id NOT IN "
                              "(SELECT run_id FROM events WHERE run_id IS NOT NULL)")
            out["runs"] = _prune_runs(c, ts - THREAD_DAYS["sync"] * DAY)
        out["trimmed_threads"], trimmed = _trim_threads(c, THREAD_EVENT_CAP)
        out["events"] += trimmed
        if out["events"]:
            with _GROUP_LOCK, c:
                drop_orphans(c)
            refresh_dirty(c)
    except Exception as exc:
        _LOG.warning("event retention failed: %s", exc, exc_info=True)
        return {"ok": False, "error": "internal_error"}
    try:
        from ..local_db.sync_reports import prune_reports

        out["reports"], report_rows = prune_reports(REPORT_KEEP, conn=c)
    except Exception as exc:
        _LOG.warning("sync report retention failed: %s", exc, exc_info=True)
    removed = out["events"] + out["runs"] + report_rows
    if removed:
        _LOG.info(
            "retention removed events=%s threads=%s runs=%s reports=%s",
            out["events"], out["threads"], out["runs"], out["reports"],
        )
    return out


def _loop() -> None:
    try:
        from .groups import refresh_group_flags, refresh_hide_summaries, refresh_run_summaries

        refresh_run_summaries()
        refresh_hide_summaries()
        refresh_group_flags()
    except Exception as exc:
        _LOG.warning("run summary refresh failed: %s", exc, exc_info=True)
    if _stop.wait(STARTUP_DELAY):
        return
    try:
        from .scrobble_recorder import prune_superseded_backfill

        prune_superseded_backfill()
    except Exception as exc:
        _LOG.warning("scrobble prune backfill failed: %s", exc, exc_info=True)
    while not _stop.is_set():
        apply_retention()
        _stop.wait(INTERVAL)


def start_worker() -> bool:
    global _worker
    with _worker_lock:
        if _worker is not None and _worker.is_alive():
            return False
        _stop.clear()
        _worker = threading.Thread(target=_loop, name="event-retention", daemon=True)
        _worker.start()
        return True


def stop_worker() -> None:
    _stop.set()
