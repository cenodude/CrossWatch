# cw_platform/event_archive/stats.py
# CrossWatch - Operational statistics aggregation
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import math
import threading
import time
from collections import Counter, OrderedDict, defaultdict
from collections.abc import Iterable
from typing import Any, Callable

from .db import get_conn
from .groups import _ensure_correlated, _ensure_activity_hashes, _read_snapshot
from ..reason_labels import friendly_reason

_HOUR = 3600
_DAY = 86400
_CACHE: dict[tuple[Any, ...], tuple[float, dict[str, Any]]] = {}
_CACHE_TTL = 30.0
_CACHE_CAP = 48
_LOCK = threading.RLock()
_TYPES = {"sync": "Sync runs", "watching": "Watching", "ratings": "Ratings", "capture": "Captures", "backup": "Backups", "download": "Downloads", "audit": "Audits"}
_DOWNLOADS = ("request", "replace")
_OUTCOMES = {"completed": "Completed", "warning": "Needs attention", "failed": "Failed", "active": "In progress", "skipped": "Skipped", "stopped": "Stopped before completion", "informational": "Informational"}
_EVENT_COLUMNS = "id,domain,event_type,created_at,run_id,group_id,severity,reason_code,pair_key,item_key,source_provider,source_instance,destination_provider,destination_instance,origin_provider,origin_instance"
_ACTIVITY_CACHE: OrderedDict[tuple[Any, ...], Any] = OrderedDict()
_ACTIVITY_CAP = 24
_ACTIVITY_TITLES = 3
_ACTIVITY_SQL = """
WITH s AS MATERIALIZED (
  SELECT t.item_key k, t.run_id run, t.title, t.media_type mt, t.ids, t.rating, t.season, t.episode,
         lower(json_extract(j.value, '$[2]')) f, json_extract(j.value, '$[3]') op,
         CAST(json_extract(j.value, '$[4]') AS INTEGER) at{route}
  FROM event_titles t, json_each(t.ok_dests) j
  WHERE {rows}
), d AS (
  SELECT *, (at + :tz) / 86400 - :first di FROM s WHERE coalesce(f, '') <> '' AND at >= :lo AND at < :hi{scope}
), p AS (
  SELECT f, di, coalesce(CASE WHEN mt IN ('episode', 'season') THEN json_extract(ids, '$.show_tmdb') ELSE json_extract(ids, '$.tmdb') END, lower(title), k) pk,
         MAX(at) at, title, mt, ids, op, rating, season, episode, COUNT(DISTINCT k) kn
  FROM d GROUP BY f, di, pk
)
SELECT 'day', f, di, COUNT(DISTINCT CASE WHEN op = 'add' THEN k END), COUNT(DISTINCT CASE WHEN op = 'remove' THEN k END),
       COUNT(DISTINCT CASE WHEN op = 'update' THEN k END), NULL, NULL, NULL, NULL
FROM d GROUP BY f, di
UNION ALL
SELECT 'title', f, di, n, rn, NULL, title, mt, ids, json_array(op, rating, season, episode, kn) FROM (
  SELECT p.*, ROW_NUMBER() OVER (PARTITION BY f, di ORDER BY at DESC) rn, COUNT(*) OVER (PARTITION BY f, di) n FROM p
) WHERE rn <= :top
UNION ALL
SELECT 'runs', NULL, di, COUNT(DISTINCT run), NULL, NULL, NULL, NULL, NULL, NULL FROM d GROUP BY di
"""
_ACTIVITY_ROWS = "t.domain = 'sync' AND t.last_event_at >= :lo AND t.ok_dests IS NOT NULL AND t.item_key IS NOT NULL"
_ACTIVITY_RUN_ROWS = "t.run_id = :run AND t.domain = 'sync' AND t.ok_dests IS NOT NULL AND t.item_key IS NOT NULL"
_ACTIVITY_LAST_SQL = """
WITH s AS (
  SELECT t.item_key k, lower(json_extract(j.value, '$[2]')) f, json_extract(j.value, '$[3]') op{route}
  FROM event_titles t, json_each(t.ok_dests) j
  WHERE {rows}
)
SELECT f, COUNT(DISTINCT CASE WHEN op = 'add' THEN k END), COUNT(DISTINCT CASE WHEN op = 'remove' THEN k END),
       COUNT(DISTINCT CASE WHEN op = 'update' THEN k END)
FROM s WHERE coalesce(f, '') <> ''{scope} GROUP BY f
"""
_ACTIVITY_ROUTE = """,
         upper(json_extract(j.value, '$[0]')) || '/' || coalesce(nullif(json_extract(j.value, '$[1]'), ''), 'default') route,
         CASE WHEN coalesce(t.source_provider, '') = '' THEN NULL
              ELSE upper(t.source_provider) || '/' || coalesce(nullif(t.source_instance, ''), 'default') END src"""
_ACTIVITY_SCOPE = " AND route IN (SELECT value FROM json_each(:routes)) AND (src IS NULL OR src IN (SELECT value FROM json_each(:routes)))"


def default_bucket(span: int) -> int:
    return _HOUR if span <= 2 * _DAY else _DAY if span <= 120 * _DAY else 7 * _DAY


def _delta(cur: Any, prev: Any) -> float | None:
    cur, prev = float(cur or 0), float(prev or 0)
    return (None if cur == 0 else 100.0) if prev <= 0 else round((cur - prev) / prev * 100.0, 1)


def _kpi(cur: Any, prev: Any) -> dict[str, Any]:
    return {"value": round(cur, 2) if isinstance(cur, float) else int(cur), "prev": round(prev, 2) if isinstance(prev, float) else int(prev), "delta": _delta(cur, prev)}


def _outcome(status: Any) -> str:
    status = str(status or "").lower()
    if status in ("completed", "rated", "resolved", "done", "success"):
        return "completed"
    if status in ("warning", "unresolved", "blackboxed"):
        return "warning"
    if status in ("running", "pending", "paused"):
        return "active"
    if status in ("failed", "error"):
        return "failed"
    return status if status in _OUTCOMES else "informational"


def _success(rows: list[dict[str, Any]]) -> float | None:
    counts = Counter(row["outcome"] for row in rows if row["type"] != "audit")
    total = sum(counts[key] for key in ("completed", "warning", "failed"))
    return round(counts["completed"] / total * 100.0, 1) if total else None


def _downloads(groups: list[dict[str, Any]]) -> dict[str, Any]:
    sent = Counter(
        (str(group["source_kind"] or ""), str(group["source_provider"] or ""), str(group["source_instance"] or ""))
        for group in groups if group["operation"] in _DOWNLOADS and group["status"] != "failed"
    )
    return {
        "sources": [{"how": how, "provider": provider, "instance": instance, "count": count} for (how, provider, instance), count in sent.most_common()],
        "deleted": sum(group["operation"] == "remove" and group["status"] != "failed" for group in groups),
    }


def _compute(conn: Any, since: int, until: int, bucket: int, row_filter: Callable | None = None) -> dict[str, Any]:
    previous = since - max(1, until - since)
    allowed = row_filter or (lambda row: True)
    events = [dict(row) for row in conn.execute(
        f"SELECT {_EVENT_COLUMNS} FROM events WHERE created_at>=? AND created_at<?", (previous, until),
    ) if allowed(dict(row))]
    groups = [dict(row) for row in conn.execute(
        "SELECT g.*, (SELECT e.source_kind FROM events e WHERE e.group_id=g.id ORDER BY e.id LIMIT 1) source_kind "
        "FROM event_groups g WHERE g.domain IN ('scrobble','capture','backup','audit','download') AND g.last_event_at>=? AND g.last_event_at<?",
        (previous, until),
    ) if allowed(dict(row))]
    run_ids = {row["run_id"] for row in events if row["run_id"] and row["domain"] == "sync"}
    runs = [dict(row) for row in conn.execute("SELECT * FROM sync_runs WHERE started_at>=? AND started_at<?", (previous, until))
            if row_filter is None or row["run_id"] in run_ids]
    run_events: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in events:
        if row["run_id"] and row["domain"] == "sync":
            run_events[row["run_id"]].append(row)
    activities = []
    for run in runs:
        types = {row["event_type"] for row in run_events[run["run_id"]]}
        if run["finished_at"] is None:
            outcome = "active"
        elif "write_failed" in types or (row_filter is None and (run["errors"] or run["status"] in ("failed", "error"))):
            outcome = "failed"
        elif types & {"unresolved_recorded", "blackbox_promoted", "blackbox_blocked", "guard_triggered"} or (row_filter is None and (run["unresolved"] or run["blocked"])):
            outcome = "warning"
        else:
            outcome = _outcome(run["status"])
        activities.append({"type": "sync", "outcome": outcome, "at": run["started_at"]})
    bundles: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for group in groups:
        if group["domain"] == "scrobble":
            bundles[group["activity_hash"] or str(group["id"])].append(group)
        elif group["domain"] != "download" or group["operation"] in _DOWNLOADS:
            activities.append({"type": group["domain"], "outcome": _outcome(group["status"]), "at": group["last_event_at"]})
    for rows in bundles.values():
        latest = max(rows, key=lambda row: (row["last_event_at"], row["id"]))
        statuses = {row["status"] for row in rows}
        status = "failed" if "failed" in statuses else "rated" if "rated" in statuses else latest["status"]
        activities.append({
            "type": "ratings" if latest["feature"] == "ratings" else "watching",
            "outcome": _outcome(status), "at": latest["last_event_at"],
            "source": "webhook" if latest["source_kind"] == "webhook" else "watcher",
        })

    def period(a: int, b: int) -> list[dict[str, Any]]:
        return [row for row in activities if a <= row["at"] < b]

    current, old = period(since, until), period(previous, since)
    counts, prev_counts = Counter(row["type"] for row in current), Counter(row["type"] for row in old)
    kpis = {key: _kpi(counts[kind], prev_counts[kind]) for key, kind in (
        ("sync_runs", "sync"), ("scrobbles", "watching"), ("ratings", "ratings"), ("captures", "capture"), ("backups", "backup"), ("audits", "audit"), ("downloads", "download"),
    )}
    kpis["activities"] = _kpi(len(current), len(old))
    kpis["failures"] = _kpi(sum(row["outcome"] == "failed" for row in current), sum(row["outcome"] == "failed" for row in old))
    kpis["skipped"] = _kpi(sum(row["outcome"] == "skipped" for row in current), sum(row["outcome"] == "skipped" for row in old))
    kpis["delivery_skips"] = _kpi(*[sum(row["domain"] == "scrobble" and row["status"] == "skipped" and a <= row["last_event_at"] < b for row in groups) for a, b in ((since, until), (previous, since))])
    rate, prev_rate = _success(current), _success(old)
    kpis["success_rate"] = {"value": rate, "prev": prev_rate, "delta": _delta(rate, prev_rate) if rate is not None and prev_rate is not None else None}

    def blocked(a: int, b: int) -> int:
        rows = [row for row in events if a <= row["created_at"] < b and row["event_type"] in ("blackbox_promoted", "blackbox_blocked") and row["pair_key"] and row["run_id"] and row["item_key"]]
        latest = {}
        for row in rows:
            latest[row["pair_key"]] = max(latest.get(row["pair_key"], 0), row["created_at"])
        latest_runs = {(row["pair_key"], row["run_id"]) for row in rows if row["created_at"] == latest[row["pair_key"]]}
        return len({(row["pair_key"], row["item_key"]) for row in rows if (row["pair_key"], row["run_id"]) in latest_runs})

    kpis["blocked"] = _kpi(blocked(since, until), blocked(previous, since))
    durations = [(row["started_at"], row["finished_at"] - row["started_at"]) for row in runs if row["finished_at"] is not None and row["finished_at"] >= row["started_at"]]
    cur_durations = [duration for at, duration in durations if at >= since]
    prev_durations = [duration for at, duration in durations if at < since]
    kpis["avg_duration"] = _kpi(sum(cur_durations) / len(cur_durations) if cur_durations else 0.0, sum(prev_durations) / len(prev_durations) if prev_durations else 0.0)
    ordered = sorted(cur_durations)
    percentiles = {key: ordered[min(len(ordered) - 1, math.floor(p * (len(ordered) - 1)))] if ordered else None for key, p in (("p50", .5), ("p90", .9), ("p99", .99))}
    duration_buckets = defaultdict(list)
    for at, duration in durations:
        if at >= since:
            duration_buckets[at // bucket * bucket].append(duration)
    activity_buckets = defaultdict(list)
    for row in current:
        activity_buckets[row["at"] // bucket * bucket].append(row)
    trend = []
    for at, rows in sorted(activity_buckets.items()):
        trend.append({"t": at, **{kind: sum(row["type"] == kind for row in rows) for kind in _TYPES},
                      **{source: sum(row.get("source") == source for row in rows) for source in ("watcher", "webhook")},
                      "failed": sum(row["outcome"] == "failed" for row in rows), "rate": _success(rows)})
    outcome_counts = Counter(row["outcome"] for row in current)
    routes = defaultdict(list)
    for group in groups:
        if group["domain"] == "scrobble" and group["last_event_at"] >= since and group["destination_provider"]:
            routes[(group["source_provider"], group["destination_provider"])].append({"type": "scrobble", "outcome": _outcome(group["status"])})
    for run in runs:
        if run["started_at"] < since:
            continue
        per_route = defaultdict(set)
        for row in run_events[run["run_id"]]:
            if row["destination_provider"]:
                per_route[(row["source_provider"], row["destination_provider"])].add(row["event_type"])
        for route, types in per_route.items():
            status = "active" if run["finished_at"] is None else "failed" if "write_failed" in types else "warning" if types & {"unresolved_recorded", "blackbox_promoted", "blackbox_blocked", "guard_triggered"} else "completed"
            routes[route].append({"type": "sync", "outcome": status})
    route_rows = [{"source": src, "destination": dst, "volume": len(rows), "runs": sum(row["type"] == "sync" for row in rows),
                   "scrobbles": sum(row["type"] == "scrobble" for row in rows), "skipped": sum(row["outcome"] == "skipped" for row in rows), "success_rate": _success(rows)}
                  for (src, dst), rows in routes.items()]
    route_rows.sort(key=lambda row: row["volume"], reverse=True)
    reasons = []
    failure_counts = []
    for a, b in ((since, until), (previous, since)):
        unique = {(row["reason_code"], row["group_id"] or row["id"]) for row in events if a <= row["created_at"] < b and row["severity"] == "error" and row["reason_code"]}
        failure_counts.append(Counter(reason for reason, _ in unique))
    total = sum(failure_counts[0].values()) or 1
    for reason, count in failure_counts[0].most_common(8):
        prev = failure_counts[1][reason]
        reasons.append({"reason": reason, "label": friendly_reason(reason), "count": count, "prev": prev, "share": round(count / total * 100, 1), "delta": _delta(count, prev)})
    return {
        "ok": True, "range": {"since": since, "until": until, "bucket": bucket}, "kpis": kpis, "trend": trend,
        "duration_series": [{"t": at, "avg": round(sum(values) / len(values), 2), "n": len(values)} for at, values in sorted(duration_buckets.items())],
        "duration_percentiles": percentiles,
        "outcomes": [{"key": key, "label": label, "value": outcome_counts[key]} for key, label in _OUTCOMES.items() if outcome_counts[key]],
        "types": [{"key": key, "label": label, "value": counts[key]} for key, label in _TYPES.items()],
        "routes": route_rows[:8], "failure_reasons": reasons, "downloads": _downloads([group for group in groups if group["domain"] == "download" and group["last_event_at"] >= since]),
    }


def statistics(*, since: int, until: int, bucket: int | None = None, conn: Any = None, row_filter: Callable | None = None) -> dict[str, Any]:
    until = int(until)
    since = int(min(since, until))
    bs = max(60, int(bucket or default_bucket(until - since)))
    c = conn if conn is not None else get_conn()
    if c is None:
        return {"ok": False, "available": False, "range": {"since": since, "until": until, "bucket": bs}}
    _ensure_correlated(c)
    _ensure_activity_hashes(c)
    now = time.monotonic()
    key = (c, since, until, bs, c.total_changes, c.execute("PRAGMA data_version").fetchone()[0])
    cached = conn is None and row_filter is None
    with _LOCK:
        hit = _CACHE.get(key) if cached else None
        if hit and hit[0] > now:
            return hit[1]
    with _read_snapshot(c):
        payload = _compute(c, since, until, bs, row_filter)
    if cached:
        with _LOCK:
            if len(_CACHE) >= _CACHE_CAP:
                for old in sorted(_CACHE, key=lambda k: _CACHE[k][0])[:_CACHE_CAP // 2]:
                    _CACHE.pop(old, None)
            _CACHE[key] = (now + _CACHE_TTL, payload)
    return payload


def _activity_art(media_type: Any, raw_ids: Any) -> list[str]:
    try:
        ids = json.loads(raw_ids) if isinstance(raw_ids, str) and raw_ids else {}
    except (ValueError, TypeError):
        ids = {}
    if not isinstance(ids, dict):
        return []
    kind = str(media_type or "").lower()
    tmdb = ids.get("show_tmdb") if kind in ("episode", "season") else ids.get("tmdb")
    if not str(tmdb or "").isdigit():
        return []
    return ["movie" if kind == "movie" else "tv", str(tmdb)]


def _activity_detail(feature: Any, media_type: Any, raw: Any) -> dict[str, Any]:
    op, rating, season, episode, count = json.loads(raw)
    out: dict[str, Any] = {}
    if op in ("remove", "update"):
        out["op"] = op
    if feature == "ratings" and rating not in (None, ""):
        out["rating"] = str(rating)
    if str(media_type or "").lower() == "episode":
        if int(count or 0) > 1:
            out["episodes"] = int(count)
        elif season is not None and episode is not None:
            out["season"], out["episode"] = season, episode
    return out


def _activity_cached(key: tuple[Any, ...], build: Callable[[], Any]) -> Any:
    with _LOCK:
        if key in _ACTIVITY_CACHE:
            _ACTIVITY_CACHE.move_to_end(key)
            return _ACTIVITY_CACHE[key]
    value = build()
    with _LOCK:
        _ACTIVITY_CACHE[key] = value
        while len(_ACTIVITY_CACHE) > _ACTIVITY_CAP:
            _ACTIVITY_CACHE.popitem(last=False)
    return value


def _activity_days(c: Any, params: dict[str, Any], scoped: bool) -> dict[str, Any]:
    sql = _ACTIVITY_SQL.format(
        route=_ACTIVITY_ROUTE if scoped else "", scope=_ACTIVITY_SCOPE if scoped else "", rows=_ACTIVITY_ROWS,
    )
    days: dict[str, dict[int, list[Any]]] = {}
    runs: dict[int, int] = {}
    for kind, f, di, n1, n2, n3, title, media_type, raw_ids, raw_detail in sorted(
        c.execute(sql, params).fetchall(), key=lambda r: (r[0], str(r[1]), r[2] or 0, r[4] or 0)
    ):
        if kind == "runs":
            runs[int(di)] = int(n1 or 0)
            continue
        slot = days.setdefault(f, {}).setdefault(int(di), [0, 0, 0, 0, []])
        if kind == "day":
            slot[0], slot[1], slot[2] = int(n1 or 0), int(n2 or 0), int(n3 or 0)
        else:
            slot[3] = int(n1 or 0)
            item: list[Any] = [str(title or ""), *_activity_art(media_type, raw_ids)]
            detail = _activity_detail(f, media_type, raw_detail)
            slot[4].append([*item, "", ""][:3] + [detail] if detail else item)
    return {"days": days, "runs": runs}


def _activity_last(c: Any, run_id: Any, scope: Any) -> dict[str, list[int]]:
    if run_id is None:
        return {}
    sql = _ACTIVITY_LAST_SQL.format(
        route="" if scope is None else _ACTIVITY_ROUTE, scope="" if scope is None else _ACTIVITY_SCOPE, rows=_ACTIVITY_RUN_ROWS,
    )
    params: dict[str, Any] = {"run": run_id}
    if scope is not None:
        params["routes"] = json.dumps(scope)
    return {f: [int(a or 0), int(r or 0), int(u or 0)] for f, a, r, u in c.execute(sql, params)}


def activity_revision(*, conn: Any = None) -> tuple[Any, ...] | None:
    c = conn if conn is not None else get_conn()
    if c is None:
        return None
    with _read_snapshot(c):
        runs = c.execute("SELECT COUNT(*), MAX(started_at), MAX(finished_at) FROM sync_runs").fetchone()
        titles = c.execute("SELECT MAX(id) FROM event_titles").fetchone()
    return (*tuple(runs), titles[0])


def title_activity(
    *,
    days: int = 30,
    tz_offset: int = 0,
    routes: Iterable[str] | None = None,
    now: int | None = None,
    conn: Any = None,
) -> dict[str, Any]:
    span = max(7, min(90, int(days)))
    tz = max(-14 * _HOUR, min(14 * _HOUR, int(tz_offset)))
    first = (int(now if now is not None else time.time()) + tz) // _DAY - span + 1
    since = first * _DAY - tz
    today = since + (span - 1) * _DAY
    c = conn if conn is not None else get_conn()
    if c is None:
        return {"available": False, "days": span}
    scope = None if routes is None else sorted({str(r).strip() for r in routes if str(r).strip()})
    scope_key = None if scope is None else tuple(scope)
    base = (c.execute("PRAGMA database_list").fetchone()[2] or id(c), span, tz, first, scope_key)
    with _read_snapshot(c):
        past_signal = tuple(c.execute(
            "SELECT COUNT(*), MIN(id), MAX(id) FROM event_titles WHERE domain = 'sync' AND last_event_at >= ? AND last_event_at < ?",
            (since, today),
        ).fetchone())
        today_signal = tuple(c.execute(
            "SELECT COUNT(*), MAX(id) FROM event_titles WHERE domain = 'sync' AND last_event_at >= ?",
            (today,),
        ).fetchone())
        run_signal = tuple(c.execute("SELECT COUNT(*), MIN(started_at), MAX(started_at), MAX(finished_at) FROM sync_runs").fetchone())
        params: dict[str, Any] = {"tz": tz, "first": first, "top": _ACTIVITY_TITLES}
        if scope is not None:
            params["routes"] = json.dumps(scope)
        past = _activity_cached(("past", *base, past_signal), lambda: _activity_days(c, {**params, "lo": since, "hi": today}, scope is not None))
        now_part = _activity_cached(("today", *base, today_signal, run_signal), lambda: _activity_days(c, {**params, "lo": today, "hi": today + 2 * _DAY}, scope is not None))

        def tail() -> dict[str, Any]:
            last_run = c.execute(
                "SELECT run_id FROM sync_runs WHERE finished_at IS NOT NULL AND coalesce(dry_run, 0) = 0 ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
            counts = [0] * span
            if scope is None:
                for di, n in c.execute(
                    "SELECT (started_at + ?) / 86400 - ? di, COUNT(*) FROM sync_runs WHERE started_at >= ? AND coalesce(dry_run, 0) = 0 GROUP BY di",
                    (tz, first, since),
                ):
                    if 0 <= int(di) < span:
                        counts[int(di)] = int(n or 0)
            return {"runs": counts, "last": _activity_last(c, last_run[0] if last_run else None, scope)}

        runs_part = _activity_cached(("runs", *base, run_signal, today_signal), tail)
    features: dict[str, dict[str, Any]] = {}
    runs = list(runs_part["runs"])
    for part in (past, now_part):
        if scope is not None:
            for di, n in part["runs"].items():
                if 0 <= di < span:
                    runs[di] = n
        for f, by_day in part["days"].items():
            lane = features.setdefault(f, {"added": [0] * span, "removed": [0] * span, "updated": [0] * span, "titles": {}})
            for di, (a, r, u, n, items) in by_day.items():
                if not 0 <= di < span:
                    continue
                lane["added"][di], lane["removed"][di], lane["updated"][di] = a, r, u
                if items:
                    lane["titles"][str(di)] = {"count": n, "items": items}
    for f, counts in runs_part["last"].items():
        features.setdefault(f, {"added": [0] * span, "removed": [0] * span, "updated": [0] * span, "titles": {}})
    for f, lane in features.items():
        totals = [a + r + u for a, r, u in zip(lane["added"], lane["removed"], lane["updated"])]
        lane["week"], lane["month"] = sum(totals[-7:]), sum(totals)
        lane["last"] = runs_part["last"].get(f, [0, 0, 0])
    oldest = run_signal[1]
    start = span if oldest is None else max(0, min(span, (int(oldest) + tz) // _DAY - first))
    return {"available": True, "days": span, "start": start, "runs": runs, "features": features}
