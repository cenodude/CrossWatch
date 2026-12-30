# services/scheduling.py
# CrossWatch - Scheduling module for automated sync tasks
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import random
import threading
import time
import os
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from cw_platform.local_db import get_conn
from cw_platform.run_control import consume_queue_stop_requested_at
from services.scheduler_webhooks import (
    DEFAULT_WEBHOOKS,
    keep_reported_failures,
    normalize_scheduler_webhooks,
    notify_scheduler_webhook,
    payload_format_label,
    scheduler_webhooks_configured,
)

try:
    from zoneinfo import ZoneInfo  # py39+
except Exception:
    ZoneInfo = None  # type: ignore[assignment]

def _env_timezone_name() -> str:
    tz = os.environ.get("TZ", "").strip().lstrip("/")
    return tz

# safety config defaults due to autostart and potential for misconfiguration
DEFAULT_SCHEDULING: dict[str, Any] = {
    "enabled": False,
    "mode": "disabled",
    "every_n_hours": 12,
    "daily_time": "03:30",
    "custom_interval_minutes": 60,
    "timezone": "",
    "jitter_seconds": 300,
    "webhooks": dict(DEFAULT_WEBHOOKS),
    "advanced": {
        "enabled": False,
        "jobs": [],
        "capture_jobs": [],
        "backup_jobs": [],
        "event_rules": [],
        "workflows": [],
    },
}

def _now_ts() -> int:
    return int(time.time())


def _now_local_naive() -> datetime:
    return datetime.now()

def _tz_from_cfg(sch: dict[str, Any]) -> Any | None:
    name = (sch.get("timezone") or "").strip()
    if not name or ZoneInfo is None:
        return None
    try:
        return ZoneInfo(name)
    except Exception:
        return None


def _display_tz_from_cfg(sch: dict[str, Any]) -> Any | None:
    name = (sch.get("timezone") or _env_timezone_name() or "").strip().lstrip("/")
    if not name or ZoneInfo is None:
        return None
    try:
        return ZoneInfo(name)
    except Exception:
        return None

def _as_now_in_tz(tz: Any | None) -> datetime:
    if tz is None:
        return _now_local_naive()
    try:
        return datetime.now(tz).replace(tzinfo=None)
    except Exception:
        return _now_local_naive()


def _apply_jitter(dt_local: datetime, sch: dict[str, Any]) -> datetime:
    raw_js = sch.get("jitter_seconds", DEFAULT_SCHEDULING.get("jitter_seconds", 0))
    try:
        js = int(raw_js if raw_js is not None else 0)
    except Exception:
        js = 0
    if js <= 0:
        return dt_local
    return dt_local + timedelta(seconds=random.randint(0, js))

def _parse_hhmm(val: str) -> tuple[int, int] | None:
    try:
        hh, mm = map(int, (val or "").strip().split(":"))
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return hh, mm
    except Exception:
        pass
    return None


def _as_int(value: Any, default: int = 0, *, minimum: int | None = None, maximum: int | None = None) -> int:
    try:
        out = int(value)
    except Exception:
        out = int(default)
    if minimum is not None:
        out = max(int(minimum), out)
    if maximum is not None:
        out = min(int(maximum), out)
    return out


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    s = str(value).strip().lower()
    if s in {"1", "true", "yes", "on"}:
        return True
    if s in {"0", "false", "no", "off"}:
        return False
    return bool(default)


def _normalize_event_name(value: Any) -> str:
    raw = str(value or "").strip().lower()
    if raw.startswith("/scrobble/"):
        raw = raw.rsplit("/", 1)[-1]
    if raw.startswith("media."):
        raw = raw.split(".", 1)[-1]
    aliases = {
        "playing": "start",
        "play": "start",
        "resume": "start",
        "paused": "pause",
        "pause": "pause",
        "stopped": "stop",
        "stop": "stop",
        "scrobble": "stop",
        "finished": "stop",
    }
    return aliases.get(raw, raw)

def merge_defaults(s: dict[str, Any]) -> dict[str, Any]:
    out = dict(DEFAULT_SCHEDULING)
    if isinstance(s, dict):
        for k, v in s.items():
            if v is None:
                continue
            if k == "advanced":
                continue
            out[k] = v

        adv = s.get("advanced")
        if isinstance(adv, dict):
            out_adv = dict(DEFAULT_SCHEDULING["advanced"])
            for k, v in adv.items():
                if v is None:
                    continue
                out_adv[k] = v
            if not isinstance(out_adv.get("jobs"), list):
                out_adv["jobs"] = []
            if not isinstance(out_adv.get("capture_jobs"), list):
                out_adv["capture_jobs"] = []
            if not isinstance(out_adv.get("backup_jobs"), list):
                out_adv["backup_jobs"] = []
            if not isinstance(out_adv.get("event_rules"), list):
                out_adv["event_rules"] = []
            if not isinstance(out_adv.get("workflows"), list):
                out_adv["workflows"] = []
            out["advanced"] = out_adv
    if not isinstance(out.get("advanced"), dict):
        out["advanced"] = dict(DEFAULT_SCHEDULING["advanced"])
    out["webhooks"] = normalize_scheduler_webhooks(out.get("webhooks"))
    return out

def _align_next_hour_in_tz(now_tz: datetime) -> datetime:
    base = now_tz.replace(minute=0, second=0, microsecond=0)
    return base + timedelta(hours=1)

def _to_local_naive(dt_tzaware: datetime) -> datetime:
    return dt_tzaware.astimezone().replace(tzinfo=None)


def _format_display_datetime(ts: int, sch: dict[str, Any]) -> str:
    try:
        display_tz = _display_tz_from_cfg(sch)
        if display_tz is not None:
            dt = datetime.fromtimestamp(int(ts), tz=display_tz)
        else:
            dt = datetime.fromtimestamp(int(ts), tz=timezone.utc).astimezone()
        text = dt.strftime("%Y-%m-%d %H:%M:%S %Z").strip()
        return text or dt.isoformat(timespec="seconds")
    except Exception:
        try:
            return datetime.fromtimestamp(int(ts), tz=timezone.utc).astimezone().isoformat(timespec="seconds")
        except Exception:
            return ""

def _interval_delta(sch: dict[str, Any]) -> timedelta | None:
    mode = (sch.get("mode") or "").lower()
    if mode == "every_n_hours":
        try:
            return timedelta(hours=max(1, int(sch.get("every_n_hours") or 2)))
        except Exception:
            return timedelta(hours=2)
    if mode == "custom_interval":
        try:
            return timedelta(minutes=max(15, int(sch.get("custom_interval_minutes", 60) or 60)))
        except Exception:
            return timedelta(minutes=60)
    return None


def next_run_after_last(now: datetime, sch: dict[str, Any], last_run_at: int) -> datetime:
    interval = _interval_delta(sch)
    if last_run_at > 0 and interval is not None and sch.get("enabled"):
        anchor = datetime.fromtimestamp(last_run_at).replace(second=0, microsecond=0)
        return _apply_jitter(anchor + interval, sch)
    return compute_next_run(now, sch)


def compute_next_run(now: datetime, sch: dict[str, Any]) -> datetime:
    mode = (sch.get("mode") or "disabled").lower()
    if not sch.get("enabled") or mode == "disabled":
        return _now_local_naive() + timedelta(days=365 * 100)

    tz = _tz_from_cfg(sch)

    if mode == "hourly":
        if tz is not None:
            nxt_tz = _align_next_hour_in_tz(datetime.now(tz))
            return _apply_jitter(_to_local_naive(nxt_tz), sch)
        base = _now_local_naive().replace(minute=0, second=0, microsecond=0)
        return _apply_jitter(base + timedelta(hours=1), sch)

    interval = _interval_delta(sch)
    if interval is not None:
        anchor = (now if isinstance(now, datetime) else _now_local_naive()).replace(second=0, microsecond=0)
        if tz is not None:
            anchor = _to_local_naive(anchor.replace(tzinfo=tz))
        return _apply_jitter(anchor + interval, sch)

    if mode == "daily_time":
        hh, mm = (_parse_hhmm((sch.get("daily_time") or "").strip()) or (3, 30))
        if tz is not None:
            base_tz = datetime.now(tz)
            today = base_tz.replace(hour=hh, minute=mm, second=0, microsecond=0)
            nxt_tz = today if today > base_tz else today + timedelta(days=1)
            return _apply_jitter(_to_local_naive(nxt_tz), sch)
        base = _now_local_naive()
        today = base.replace(hour=hh, minute=mm, second=0, microsecond=0)
        nxt = today if today > base else today + timedelta(days=1)
        return _apply_jitter(nxt, sch)

    return _now_local_naive() + timedelta(days=365 * 100)


PROFILE_SCHEDULE_MODES = ("hourly", "every_n_hours", "daily_time", "custom_interval")
PROFILE_MIN_INTERVAL_MINUTES = 60


def normalize_profile_schedule(raw: Any) -> dict[str, Any]:
    src = raw if isinstance(raw, dict) else {}
    mode = str(src.get("mode") or "every_n_hours").strip().lower()
    daily = str(src.get("daily_time") or "03:30").strip()
    return {
        "enabled": _as_bool(src.get("enabled"), False),
        "mode": mode if mode in PROFILE_SCHEDULE_MODES else "every_n_hours",
        "every_n_hours": _as_int(src.get("every_n_hours"), 12, minimum=1, maximum=168),
        "daily_time": daily if _parse_hhmm(daily) else "03:30",
        "custom_interval_minutes": _as_int(src.get("custom_interval_minutes"), 120, minimum=PROFILE_MIN_INTERVAL_MINUTES, maximum=10080),
    }


def profile_schedules(cfg: dict[str, Any]) -> dict[str, dict[str, Any]]:
    from cw_platform.provider_instances import list_user_profiles, normalize_user_profile_id

    sch_raw = cfg.get("scheduling")
    sch: dict[str, Any] = sch_raw if isinstance(sch_raw, dict) else {}
    profiles_raw = sch.get("profiles")
    raw: dict[str, Any] = profiles_raw if isinstance(profiles_raw, dict) else {}
    valid = {normalize_user_profile_id(row.get("id")) for row in list_user_profiles(cfg)}
    out: dict[str, dict[str, Any]] = {}
    for key, value in raw.items():
        pid = normalize_user_profile_id(key)
        if pid and pid in valid:
            out[pid] = normalize_profile_schedule(value)
    return out


def enabled_profile_schedules(cfg: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {pid: s for pid, s in profile_schedules(cfg).items() if s["enabled"]}


def profile_pair_ids(cfg: dict[str, Any], profile_id: str) -> list[str]:
    from cw_platform.provider_instances import normalize_user_profile_id

    pid = normalize_user_profile_id(profile_id)
    pairs_raw = cfg.get("pairs")
    pairs: list[Any] = pairs_raw if isinstance(pairs_raw, list) else []
    return [
        str(p.get("id") or "").strip()
        for p in pairs
        if isinstance(p, dict) and str(p.get("id") or "").strip() and pid and normalize_user_profile_id(p.get("profile_id")) == pid
    ]


def profile_scheduled_pair_ids(cfg: dict[str, Any]) -> set[str]:
    out: set[str] = set()
    for pid in enabled_profile_schedules(cfg):
        out.update(profile_pair_ids(cfg, pid))
    return out


def scheduler_should_run(cfg: dict[str, Any]) -> bool:
    sch_raw = cfg.get("scheduling")
    sch: dict[str, Any] = sch_raw if isinstance(sch_raw, dict) else {}
    adv_raw = sch.get("advanced")
    adv: dict[str, Any] = adv_raw if isinstance(adv_raw, dict) else {}
    return bool(sch.get("enabled") or adv.get("enabled") or _iter_adv_backup_jobs(sch) or enabled_profile_schedules(cfg))


def _normalize_job(j: dict[str, Any]) -> dict[str, Any]:
    days = j.get("days")
    if not isinstance(days, list):
        days = []
    days2: list[int] = []
    for d in days:
        try:
            n = int(d)
            if 1 <= n <= 7 and n not in days2:
                days2.append(n)
        except Exception:
            continue
    days2.sort()
    return {
        "id": str(j.get("id") or "").strip() or f"job_{_now_ts()}",
        "pair_id": (str(j.get("pair_id") or "").strip() or None),
        "at": (str(j.get("at") or "").strip() or None),
        "days": days2,
        "after": (str(j.get("after") or "").strip() or None),
        "active": bool(j.get("active", True)),
    }


def _normalize_workflow_step(step: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(step.get("id") or "").strip() or f"step_{_now_ts()}",
        "pair_id": (str(step.get("pair_id") or "").strip() or None),
        "active": _as_bool(step.get("active"), True),
    }


def _normalize_workflow(raw: dict[str, Any]) -> dict[str, Any]:
    mode = str(raw.get("mode") or "hourly").strip().lower()
    if mode not in {"hourly", "every_n_hours", "daily_time", "custom_interval"}:
        mode = "hourly"
    steps_raw = raw.get("steps") or []
    steps: list[dict[str, Any]] = []
    if isinstance(steps_raw, list):
        for item in steps_raw:
            if not isinstance(item, dict):
                continue
            step = _normalize_workflow_step(item)
            if step["active"] and step["pair_id"]:
                steps.append(step)
    return {
        "id": str(raw.get("id") or "").strip() or f"workflow_{_now_ts()}",
        "name": str(raw.get("name") or "").strip(),
        "mode": mode,
        "every_n_hours": _as_int(raw.get("every_n_hours"), 1, minimum=1),
        "daily_time": str(raw.get("daily_time") or "03:30").strip() or "03:30",
        "custom_interval_minutes": _as_int(raw.get("custom_interval_minutes"), 60, minimum=15),
        "steps": steps,
        "active": _as_bool(raw.get("active"), True),
    }


def _normalize_capture_job(j: dict[str, Any]) -> dict[str, Any]:
    days = j.get("days")
    if not isinstance(days, list):
        days = []
    days2: list[int] = []
    for d in days:
        try:
            n = int(d)
            if 1 <= n <= 7 and n not in days2:
                days2.append(n)
        except Exception:
            continue
    days2.sort()
    feature = str(j.get("feature") or "").strip().lower()
    if feature not in {"watchlist", "ratings", "history", "progress", "collection", "all"}:
        feature = ""
    instance = str(j.get("instance") or j.get("instance_id") or j.get("profile") or "default").strip() or "default"
    return {
        "id": str(j.get("id") or "").strip() or f"capture_job_{_now_ts()}",
        "provider": str(j.get("provider") or "").strip().upper(),
        "instance": instance,
        "feature": feature,
        "label_template": str(j.get("label_template") or j.get("labelTemplate") or "").strip(),
        "retention_days": _as_int(j.get("retention_days", j.get("retentionDays", j.get("keep_days", 0))), 0, minimum=0),
        "max_captures": _as_int(j.get("max_captures", j.get("maxCaptures", j.get("keep_count", 0))), 0, minimum=0),
        "auto_delete_old": _as_bool(j.get("auto_delete_old", j.get("autoDeleteOld")), False),
        "at": (str(j.get("at") or "").strip() or None),
        "days": days2,
        "active": _as_bool(j.get("active"), True),
    }


def _normalize_backup_job(j: dict[str, Any]) -> dict[str, Any]:
    days = j.get("days")
    if not isinstance(days, list):
        days = []
    days2: list[int] = []
    for d in days:
        try:
            n = int(d)
            if 1 <= n <= 7 and n not in days2:
                days2.append(n)
        except Exception:
            continue
    days2.sort()
    scope = str(j.get("scope") or "app_state").strip().lower()
    if scope not in {"config_only", "app_state", "full"}:
        scope = "app_state"
    return {
        "id": str(j.get("id") or "").strip() or f"backup_job_{_now_ts()}",
        "scope": scope,
        "managed": _as_bool(j.get("managed"), False),
        "label_template": str(j.get("label_template") or j.get("labelTemplate") or "").strip(),
        "retention_days": _as_int(j.get("retention_days", j.get("retentionDays", j.get("keep_days", 0))), 0, minimum=0),
        "max_backups": _as_int(j.get("max_backups", j.get("maxBackups", j.get("keep_count", 0))), 0, minimum=0),
        "auto_delete_old": _as_bool(j.get("auto_delete_old", j.get("autoDeleteOld")), False),
        "include_snapshots": _as_bool(j.get("include_snapshots", j.get("includeSnapshots")), False),
        "include_reports": _as_bool(j.get("include_reports", j.get("includeReports")), False),
        "include_cache": _as_bool(j.get("include_cache", j.get("includeCache")), False),
        "at": (str(j.get("at") or "").strip() or None),
        "days": days2,
        "active": _as_bool(j.get("active"), True),
    }


def _normalize_event_rule(rule: dict[str, Any]) -> dict[str, Any]:
    source = str(rule.get("source") or "").strip().lower()
    if source not in {"watcher", "webhook"}:
        source = ""
    event_name = _normalize_event_name(rule.get("event"))
    if event_name not in {"start", "pause", "stop"}:
        event_name = ""
    filters_raw = rule.get("filters")
    filters: dict[str, Any] = filters_raw if isinstance(filters_raw, dict) else {}
    action_raw = rule.get("action")
    action: dict[str, Any] = action_raw if isinstance(action_raw, dict) else {}
    guards_raw = rule.get("guardrails")
    guards: dict[str, Any] = guards_raw if isinstance(guards_raw, dict) else {}
    media_type = str(filters.get("media_type") or "").strip().lower()
    return {
        "id": str(rule.get("id") or "").strip() or f"event_rule_{_now_ts()}",
        "source": source,
        "event": event_name,
        "filters": {
            "route_id": str(filters.get("route_id") or filters.get("routeId") or "").strip(),
            "provider": str(filters.get("provider") or "").strip().lower(),
            "provider_instance": str(filters.get("provider_instance") or filters.get("providerInstance") or "").strip(),
            "account": str(filters.get("account") or "").strip(),
            "media_type": media_type if media_type in {"movie", "episode"} else "",
            "min_progress": None if filters.get("min_progress") in (None, "") else _as_int(filters.get("min_progress"), 0, minimum=0, maximum=100),
        },
        "action": {
            "kind": "sync_pair",
            "pair_id": str(action.get("pair_id") or action.get("pairId") or rule.get("pair_id") or "").strip() or None,
        },
        "guardrails": {
            "cooldown_minutes": _as_int(guards.get("cooldown_minutes"), 0, minimum=0, maximum=24 * 60),
            "dedupe_window_seconds": _as_int(guards.get("dedupe_window_seconds"), 0, minimum=0, maximum=24 * 3600),
            "max_runs_per_hour": _as_int(guards.get("max_runs_per_hour"), 0, minimum=0, maximum=500),
        },
        "active": _as_bool(rule.get("active"), True),
    }


def _iter_adv_jobs(sch: dict[str, Any]) -> list[dict[str, Any]]:
    adv = sch.get("advanced") or {}
    if not isinstance(adv, dict) or not adv.get("enabled"):
        return []
    jobs = adv.get("jobs") or []
    if not isinstance(jobs, list):
        return []
    out: list[dict[str, Any]] = []
    for raw in jobs:
        if not isinstance(raw, dict):
            continue
        j = _normalize_job(raw)
        if not j["active"]:
            continue
        if not j["pair_id"]:
            continue
        if not j["at"] or _parse_hhmm(j["at"]) is None:
            continue
        out.append(j)
    return out


def _iter_adv_workflows(sch: dict[str, Any]) -> list[dict[str, Any]]:
    adv = sch.get("advanced") or {}
    if not isinstance(adv, dict) or not adv.get("enabled"):
        return []
    workflows = adv.get("workflows") or []
    if not isinstance(workflows, list):
        return []
    out: list[dict[str, Any]] = []
    for raw in workflows:
        if not isinstance(raw, dict):
            continue
        workflow = _normalize_workflow(raw)
        if not workflow["active"]:
            continue
        if not workflow["steps"]:
            continue
        if workflow["mode"] == "daily_time" and _parse_hhmm(workflow["daily_time"]) is None:
            continue
        out.append(workflow)
    return out


def _iter_event_rules(sch: dict[str, Any]) -> list[dict[str, Any]]:
    adv = sch.get("advanced") or {}
    if not isinstance(adv, dict) or not adv.get("enabled"):
        return []
    rules = adv.get("event_rules") or adv.get("eventRules") or []
    if not isinstance(rules, list):
        return []
    out: list[dict[str, Any]] = []
    for raw in rules:
        if not isinstance(raw, dict):
            continue
        rule = _normalize_event_rule(raw)
        action = rule.get("action") or {}
        if not rule.get("active"):
            continue
        if str(rule.get("source") or "") not in {"watcher", "webhook"}:
            continue
        if str(rule.get("event") or "") not in {"start", "pause", "stop"}:
            continue
        if str(action.get("kind") or "") != "sync_pair":
            continue
        if not action.get("pair_id"):
            continue
        if not str(((rule.get("filters") or {}).get("route_id") or "")).strip():
            continue
        out.append(rule)
    return out


def _iter_adv_capture_jobs(sch: dict[str, Any]) -> list[dict[str, Any]]:
    adv = sch.get("advanced") or {}
    if not isinstance(adv, dict) or not adv.get("enabled"):
        return []
    jobs = adv.get("capture_jobs") or adv.get("captureJobs") or []
    if not isinstance(jobs, list):
        return []
    out: list[dict[str, Any]] = []
    for raw in jobs:
        if not isinstance(raw, dict):
            continue
        job = _normalize_capture_job(raw)
        if not job["active"]:
            continue
        if not job["provider"] or not job["feature"]:
            continue
        if not job["at"] or _parse_hhmm(job["at"]) is None:
            continue
        out.append(job)
    return out


def _iter_adv_backup_jobs(sch: dict[str, Any]) -> list[dict[str, Any]]:
    adv = sch.get("advanced") or {}
    if not isinstance(adv, dict):
        return []
    jobs = adv.get("backup_jobs") or adv.get("backupJobs") or []
    if not isinstance(jobs, list):
        return []
    out: list[dict[str, Any]] = []
    for raw in jobs:
        if not isinstance(raw, dict):
            continue
        job = _normalize_backup_job(raw)
        if not job["active"]:
            continue
        if not job["at"] or _parse_hhmm(job["at"]) is None:
            continue
        out.append(job)
    return out


def normalize_scheduler_event(event: dict[str, Any] | None) -> dict[str, Any]:
    src = event if isinstance(event, dict) else {}
    progress_raw = src.get("progress")
    progress: int | None = None
    if progress_raw not in (None, ""):
        progress = _as_int(progress_raw, 0, minimum=0, maximum=100)

    media_type = str(src.get("media_type") or src.get("mediaType") or "").strip().lower()
    if media_type not in {"movie", "episode"}:
        media_type = ""

    ids = src.get("ids")
    if not isinstance(ids, dict):
        ids = {}

    title = str(src.get("title") or "").strip()
    session_key = str(src.get("session_key") or src.get("sessionKey") or "").strip()
    route_id = str(src.get("route_id") or src.get("routeId") or "").strip()
    provider = str(src.get("provider") or "").strip().lower()
    provider_instance = str(src.get("provider_instance") or src.get("providerInstance") or "").strip()
    source = str(src.get("source") or "").strip().lower()
    if source not in {"watcher", "webhook"}:
        source = ""

    event_name = _normalize_event_name(src.get("event"))
    finished = _as_bool(src.get("finished"), False)
    if not finished and event_name == "stop" and isinstance(progress, int) and progress >= 95:
        finished = True

    out = {
        "source": source,
        "route_id": route_id,
        "provider": provider,
        "provider_instance": provider_instance,
        "event": event_name,
        "account": str(src.get("account") or "").strip(),
        "media_type": media_type,
        "progress": progress,
        "finished": finished,
        "session_key": session_key,
        "title": title,
        "ids": ids,
        "ts": _as_int(src.get("ts"), _now_ts(), minimum=0),
    }
    return out


def _job_due_today(now_local: datetime, job: dict[str, Any]) -> datetime | None:
    hhmm = _parse_hhmm(job.get("at") or "")
    if not hhmm:
        return None
    hh, mm = hhmm
    days = job.get("days") or []
    # Empty days = every day
    allowed = set(days) if days else {1, 2, 3, 4, 5, 6, 7}
    dow = now_local.weekday() + 1  # Mon=1 .. Sun=7
    if dow not in allowed:
        return None
    return now_local.replace(hour=hh, minute=mm, second=0, microsecond=0)


def _next_job_time(now_local: datetime, job: dict[str, Any]) -> datetime | None:
    hhmm = _parse_hhmm(job.get("at") or "")
    if not hhmm:
        return None
    hh, mm = hhmm
    days = job.get("days") or []
    allowed = set(days) if days else {1, 2, 3, 4, 5, 6, 7}

    base = now_local.replace(second=0, microsecond=0)
    for off in range(0, 8):  # next 7 days inclusive
        d = base + timedelta(days=off)
        dow = d.weekday() + 1
        if dow not in allowed:
            continue
        cand = d.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if cand > base:
            return cand
    return None


def _workflow_slot(now_local: datetime, workflow: dict[str, Any]) -> datetime | None:
    base = now_local.replace(second=0, microsecond=0)
    mode = workflow.get("mode")
    if mode == "daily_time":
        hhmm = _parse_hhmm(workflow.get("daily_time") or "")
        if not hhmm:
            return None
        hh, mm = hhmm
        cand = base.replace(hour=hh, minute=mm, second=0, microsecond=0)
        return cand if cand <= base else None

    if mode == "every_n_hours":
        interval = max(1, _as_int(workflow.get("every_n_hours"), 1, minimum=1)) * 60
    elif mode == "custom_interval":
        interval = max(15, _as_int(workflow.get("custom_interval_minutes"), 60, minimum=15))
    else:
        interval = 60

    midnight = base.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = int((base - midnight).total_seconds() // 60)
    return midnight + timedelta(minutes=(elapsed // interval) * interval)


def _next_workflow_time(now_local: datetime, workflow: dict[str, Any]) -> datetime | None:
    base = now_local.replace(second=0, microsecond=0)
    mode = workflow.get("mode")
    if mode == "daily_time":
        hhmm = _parse_hhmm(workflow.get("daily_time") or "")
        if not hhmm:
            return None
        hh, mm = hhmm
        cand = base.replace(hour=hh, minute=mm, second=0, microsecond=0)
        return cand if cand > base else cand + timedelta(days=1)

    if mode == "every_n_hours":
        interval = max(1, _as_int(workflow.get("every_n_hours"), 1, minimum=1)) * 60
    elif mode == "custom_interval":
        interval = max(15, _as_int(workflow.get("custom_interval_minutes"), 60, minimum=15))
    else:
        interval = 60

    midnight = base.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = int((base - midnight).total_seconds() // 60)
    return midnight + timedelta(minutes=((elapsed // interval) + 1) * interval)


def _workflow_key(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d@%H:%M")


def _topo_order(jobs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_id = {j["id"]: j for j in jobs}
    pending = list(jobs)
    out: list[dict[str, Any]] = []
    emitted: set[str] = set()

    while pending:
        progress = False
        for j in list(pending):
            dep = j.get("after")
            if not dep or dep not in by_id or dep in emitted:
                out.append(j)
                emitted.add(j["id"])
                pending.remove(j)
                progress = True
        if progress:
            continue
        out.extend(pending)
        break
    return out


_ITEM_RUNS_LOCK = threading.Lock()
_ITEM_RUN_STATUSES = ("ok", "failed", "cancelled", "skipped")
_ITEM_RUN_LIMIT = 500


def _item_run_keys(context: dict[str, Any]) -> tuple[str, str]:
    if str(context.get("source") or "").strip().lower() not in ("scheduler", "scheduler_event"):
        return "", ""
    mode = str(context.get("scheduler_mode") or "").strip().lower()

    def value(name: str) -> str:
        return str(context.get(name) or "").strip()

    if mode == "advanced" and value("job_id"):
        return f"job:{value('job_id')}", ""
    if mode == "advanced_workflow" and value("workflow_id") and value("workflow_step_id"):
        return f"step:{value('workflow_id')}:{value('workflow_step_id')}", f"workflow:{value('workflow_id')}"
    if mode == "advanced_capture" and value("capture_job_id"):
        return f"capture:{value('capture_job_id')}", ""
    if mode == "advanced_backup" and value("backup_job_id"):
        return f"backup:{value('backup_job_id')}", ""
    if mode == "event" and value("scheduler_rule_id"):
        return f"rule:{value('scheduler_rule_id')}", ""
    return "", ""


_TASK_ERROR_KINDS = {
    "advanced job failed": "job:",
    "advanced workflow step failed": "step:",
    "advanced capture job failed": "capture:",
    "advanced backup job failed": "backup:",
    "event rule failed": "rule:",
    "event_rule_failed": "rule:",
    "standard run failed": "standard",
}


def _capture_target(job: dict[str, Any]) -> str:
    from cw_platform.provider_instances import normalize_instance_id

    return f"{job.get('provider') or ''}:{normalize_instance_id(job.get('instance'))}:{job.get('feature') or ''}"


def _task_ref(payload: dict[str, Any] | None) -> tuple[str, str]:
    data = payload if isinstance(payload, dict) else {}
    if data.get("scheduler_mode") == "standard":
        return "standard", ""
    key = _item_run_keys(data)[0]
    if key.startswith("capture:"):
        return key, _capture_target(data.get("capture") or {})
    if key.startswith("backup:"):
        return key, str((data.get("backup") or {}).get("scope") or "")
    return key, str(data.get("pair_id") or "") if key else ""


def _task_targets(sch: dict[str, Any]) -> dict[str, str]:
    out = {f"job:{j['id']}": str(j["pair_id"] or "") for j in _iter_adv_jobs(sch)}
    for workflow in _iter_adv_workflows(sch):
        out.update({f"step:{workflow['id']}:{step['id']}": str(step["pair_id"] or "") for step in workflow["steps"]})
    out.update({f"rule:{rule['id']}": str(rule["action"].get("pair_id") or "") for rule in _iter_event_rules(sch)})
    out.update({f"capture:{j['id']}": _capture_target(j) for j in _iter_adv_capture_jobs(sch)})
    out.update({f"backup:{j['id']}": str(j["scope"]) for j in _iter_adv_backup_jobs(sch)})
    if sch.get("enabled") and str(sch.get("mode") or "").lower() != "disabled":
        out["standard"] = ""
    return out


def _task_is_gone(sch: dict[str, Any], task: tuple[str, str]) -> bool:
    key, target = task
    if not key:
        return False
    targets = _task_targets(sch)
    if key.endswith(":"):
        return not any(name.startswith(key) for name in targets)
    return key not in targets or bool(target and targets[key] != target)


def _failed_task_from_history(error: str, at: int) -> tuple[str, str]:
    kind = _TASK_ERROR_KINDS.get(error, "")
    if not kind.endswith(":"):
        return kind, ""
    failed = [
        (_as_int(row.get("at"), 0), key)
        for key, row in scheduler_item_runs().items()
        if key.startswith(kind) and row.get("status") == "failed" and 0 <= at - _as_int(row.get("at"), 0) <= 5
    ]
    return (max(failed)[1] if failed else kind), ""


def scheduler_item_runs() -> dict[str, dict[str, Any]]:
    try:
        conn = get_conn()
        if conn is None:
            return {}
        row = conn.execute("SELECT value_text FROM local_meta WHERE key='scheduler_item_runs'").fetchone()
        saved = json.loads(row["value_text"]) if row is not None else {}
    except Exception:
        return {}
    if not isinstance(saved, dict):
        return {}
    return {str(key): value for key, value in saved.items() if isinstance(value, dict)}


def record_scheduler_item_run(
    context: dict[str, Any] | None,
    *,
    status: str,
    duration_sec: Any = None,
    counts: dict[str, Any] | None = None,
) -> None:
    key, parent = _item_run_keys(dict(context or {}))
    if not key:
        return
    status = status if status in _ITEM_RUN_STATUSES else "failed"
    finished = _now_ts()
    tallies = {name: _as_int((counts or {}).get(name), 0, minimum=0) for name in ("added", "removed", "updated")}
    record: dict[str, Any] = {"at": finished, "status": status, **tallies}
    try:
        if duration_sec is not None:
            record["duration_sec"] = round(max(0.0, float(duration_sec)), 1)
    except (TypeError, ValueError):
        pass
    with _ITEM_RUNS_LOCK:
        runs = scheduler_item_runs()
        runs[key] = record
        if parent:
            try:
                started = round(float((context or {}).get("workflow_started_at") or 0), 3)
            except (TypeError, ValueError):
                started = 0.0
            previous = runs.get(parent) or {}
            same_run = started > 0 and previous.get("started_at") == started
            whole: dict[str, Any] = {
                "at": finished,
                "started_at": started,
                "status": previous.get("status") if same_run and previous.get("status") != "ok" else status,
            }
            for name, count in tallies.items():
                whole[name] = count + (_as_int(previous.get(name), 0, minimum=0) if same_run else 0)
            if started > 0:
                whole["duration_sec"] = round(max(0.0, time.time() - started), 1)
            elif "duration_sec" in record:
                whole["duration_sec"] = record["duration_sec"]
            runs[parent] = whole
        if len(runs) > _ITEM_RUN_LIMIT:
            runs = dict(sorted(runs.items(), key=lambda item: _as_int(item[1].get("at"), 0), reverse=True)[:_ITEM_RUN_LIMIT])
        try:
            conn = get_conn()
            if conn is None:
                return
            with conn:
                conn.execute(
                    "INSERT INTO local_meta(key,value_text,value_type,updated_at) VALUES('scheduler_item_runs',?,'text',?) "
                    "ON CONFLICT(key) DO UPDATE SET value_text=excluded.value_text,updated_at=excluded.updated_at",
                    (json.dumps(runs, separators=(",", ":")), time.time_ns()),
                )
        except Exception:
            pass


class SyncScheduler:
    def __init__(
        self,
        load_config: Callable[[], dict[str, Any]],
        save_config: Callable[[dict[str, Any]], None],
        run_sync_fn: Callable[..., bool],
        is_sync_running_fn: Callable[[], bool] | None = None,
        log_fn: Callable[..., Any] | None = None,
    ) -> None:
        self.load_config_cb = load_config
        self.save_config_cb = save_config
        self.run_sync_fn = run_sync_fn
        self.is_sync_running_fn = is_sync_running_fn or (lambda: False)
        self.log_fn = log_fn

        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._poke = threading.Event()
        self._lock = threading.Lock()
        self._std_dispatched_pairs: set[str] = set()
        self._std_cancelled = False

        self._status: dict[str, Any] = {
            "running": False,
            "busy": False,
            "last_tick": 0,
            "last_run_ok": None,
            "last_run_at": 0,
            "next_run_at": 0,
            "next_run_iso": "",
            "last_error": "",
            "last_job_id": "",
            "last_pair_id": "",
            "last_capture_job_id": "",
            "last_capture_provider": "",
            "last_capture_feature": "",
            "last_backup_job_id": "",
            "last_backup_scope": "",
            "last_rule_id": "",
            "last_event_source": "",
            "last_event_name": "",
            "effective_mode": "",
        }

        self._adv_last_key: dict[str, str] = {}
        self._adv_seed_key: str = ""
        self._last_logged_next: int = 0
        self._last_logged_webhook_state: str = ""
        self._event_last_run_at: dict[str, int] = {}
        self._event_last_fingerprint: dict[str, tuple[int, str]] = {}
        self._event_run_history: dict[str, list[int]] = {}
        self._event_pending: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = {}

        self._last_task: tuple[str, str] = ("", "")

        self._std_next_ts: int = 0
        self._std_cfg_key: str = ""
        self._std_last_at: int = 0
        self._wf_resume: dict[str, tuple[str, int, float]] = {}
        self._prof_next: dict[str, tuple[int, str]] = {}
        self._prof_status: dict[str, dict[str, Any]] = {}
        self._restore_last_runs()

    def _restore_last_runs(self) -> None:
        try:
            conn = get_conn()
            if conn is None:
                return
            row = conn.execute("SELECT value_text FROM local_meta WHERE key='scheduler_last_runs'").fetchone()
            if row is None:
                return
            saved = json.loads(row["value_text"])
            if not isinstance(saved, dict):
                return
            for scope, value in saved.items():
                if not isinstance(value, dict):
                    continue
                standard_at = value.get("standard_run_at") if scope == "" else None
                if type(standard_at) is int and standard_at > 0:
                    self._std_last_at = standard_at
                if type(value.get("last_run_at")) is not int or value["last_run_at"] <= 0:
                    continue
                if type(value.get("last_run_ok")) is not bool:
                    continue
                record = {"last_run_at": value["last_run_at"], "last_run_ok": value["last_run_ok"]}
                if scope == "":
                    self._status.update(record)
                    last_error = value.get("last_error")
                    last_error = last_error if isinstance(last_error, str) else ""
                    self._status["last_error"] = last_error
                    if isinstance(value.get("task"), str):
                        self._last_task = (value["task"], str(value.get("target") or ""))
                    elif not value["last_run_ok"]:
                        self._last_task = _failed_task_from_history(last_error, value["last_run_at"])
                else:
                    self._prof_status[scope] = record
        except Exception as exc:
            self._log(f"could not restore scheduler run history ({type(exc).__name__})", level="WARN")

    def _save_last_runs(self) -> None:
        try:
            conn = get_conn()
            if conn is None:
                return
            main = {key: self._status[key] for key in ("last_run_at", "last_run_ok", "last_error")}
            main["task"], main["target"] = self._last_task
            if self._std_last_at > 0:
                main["standard_run_at"] = self._std_last_at
            saved = {"": main, **self._prof_status}
            with conn:
                conn.execute(
                    "INSERT INTO local_meta(key,value_text,value_type,updated_at) VALUES('scheduler_last_runs',?,'text',?) "
                    "ON CONFLICT(key) DO UPDATE SET value_text=excluded.value_text,updated_at=excluded.updated_at",
                    (json.dumps(saved, separators=(",", ":")), time.time_ns()),
                )
        except Exception as exc:
            self._log(f"could not save scheduler run history ({type(exc).__name__})", level="WARN")

    def _log(self, msg: str, *, level: str = "INFO") -> None:
        if not self.log_fn:
            return
        try:
            self.log_fn(msg, level=level)
        except TypeError:
            try:
                self.log_fn(msg)
            except Exception:
                pass
        except Exception:
            pass

    def _get_sched_cfg(self) -> dict[str, Any]:
        cfg = self.load_config_cb() or {}
        return merge_defaults(cfg.get("scheduling") or {})

    def _log_webhook_state(self, sch: dict[str, Any] | None = None) -> None:
        hooks = (sch or self._get_sched_cfg()).get("webhooks") or {}
        if not isinstance(hooks, dict) or hooks.get("enabled") is not True:
            self._last_logged_webhook_state = "off"
            return

        label = payload_format_label(hooks.get("payload_format") or hooks.get("format"))
        configured = scheduler_webhooks_configured(hooks)
        state = f"on:{label}:{int(configured)}"
        if state == self._last_logged_webhook_state:
            return
        self._last_logged_webhook_state = state
        if configured:
            self._log(f"scheduler webhooks enabled ({label})", level="INFO")
        else:
            self._log(f"scheduler webhooks enabled but no callback URL configured ({label})", level="INFO")

    def _set_sched_cfg(self, s: dict[str, Any]) -> None:
        cfg = self.load_config_cb() or {}
        cfg["scheduling"] = merge_defaults(s or {})
        self.save_config_cb(cfg)

    def ensure_defaults(self) -> dict[str, Any]:
        cfg = self.load_config_cb() or {}
        cfg["scheduling"] = merge_defaults(cfg.get("scheduling") or {})
        self.save_config_cb(cfg)
        return cfg["scheduling"]

    def _effective(self, sch: dict[str, Any]) -> dict[str, Any]:
        adv = sch.get("advanced") if isinstance(sch.get("advanced"), dict) else {}
        adv_enabled = bool((adv or {}).get("enabled"))
        std_enabled = bool(sch.get("enabled")) and (sch.get("mode") or "").lower() != "disabled"
        if std_enabled and adv_enabled:
            return {"enabled": True, "mode": "combined"}
        if adv_enabled:
            return {"enabled": True, "mode": "advanced"}
        if std_enabled:
            return {"enabled": True, "mode": (sch.get("mode") or "every_n_hours").lower()}
        if _iter_adv_backup_jobs(sch):
            return {"enabled": True, "mode": "backup"}
        return {"enabled": False, "mode": "disabled"}

    def _adv_signature(self, sch: dict[str, Any]) -> str:
        jobs = _iter_adv_jobs(sch)
        workflows = _iter_adv_workflows(sch)
        capture_jobs = _iter_adv_capture_jobs(sch)
        backup_jobs = _iter_adv_backup_jobs(sch)
        pairs = [
            ("sync", str(j.get("id") or ""), str(j.get("pair_id") or ""), str(j.get("at") or ""), tuple(j.get("days") or []), str(j.get("after") or ""))
            for j in jobs
        ]
        pairs += [
            (
                "workflow",
                str(w.get("id") or ""),
                str(w.get("mode") or ""),
                int(w.get("every_n_hours") or 1),
                str(w.get("daily_time") or ""),
                int(w.get("custom_interval_minutes") or 60),
                tuple((str(s.get("id") or ""), str(s.get("pair_id") or ""), bool(s.get("active", True))) for s in (w.get("steps") or [])),
            )
            for w in workflows
        ]
        pairs += [
            (
                "capture",
                str(j.get("id") or ""),
                str(j.get("provider") or ""),
                str(j.get("instance") or "default"),
                str(j.get("feature") or ""),
                str(j.get("at") or ""),
                tuple(j.get("days") or []),
                int(j.get("retention_days") or 0),
                int(j.get("max_captures") or 0),
                bool(j.get("auto_delete_old")),
            )
            for j in capture_jobs
        ]
        pairs += [
            (
                "backup",
                str(j.get("id") or ""),
                str(j.get("scope") or ""),
                str(j.get("at") or ""),
                tuple(j.get("days") or []),
                int(j.get("retention_days") or 0),
                int(j.get("max_backups") or 0),
                bool(j.get("auto_delete_old")),
                bool(j.get("include_snapshots")),
                bool(j.get("include_reports")),
                bool(j.get("include_cache")),
            )
            for j in backup_jobs
        ]
        return repr((str(sch.get("timezone") or "").strip(), sorted(pairs)))

    def _adv_seed_past_due_today(self, sch: dict[str, Any], tz: Any | None) -> None:
        now = _as_now_in_tz(tz)
        base = now.replace(second=0, microsecond=0)
        current = now.replace(microsecond=0)
        today = base.date().isoformat()
        sig = self._adv_signature(sch)
        if self._adv_seed_key == sig:
            return

        for job in _iter_adv_jobs(sch):
            dt = _job_due_today(base, job)
            if dt is None or dt >= current:
                continue
            self._adv_last_key[job["id"]] = f"{today}@{job.get('at')}"

        for workflow in _iter_adv_workflows(sch):
            dt = _workflow_slot(base, workflow)
            if dt is None or dt >= current:
                continue
            self._adv_last_key[f"workflow:{workflow['id']}"] = _workflow_key(dt)

        for job in _iter_adv_capture_jobs(sch):
            dt = _job_due_today(base, job)
            if dt is None or dt >= current:
                continue
            self._adv_last_key[job["id"]] = f"{today}@{job.get('at')}"

        for job in _iter_adv_backup_jobs(sch):
            dt = _job_due_today(base, job)
            if dt is None or dt >= current:
                continue
            self._adv_last_key[job["id"]] = f"{today}@{job.get('at')}"

        self._adv_seed_key = sig

    def set_enabled(self, enabled: bool) -> None:
        s = self._get_sched_cfg()
        s["enabled"] = bool(enabled)
        self._set_sched_cfg(s)
        self.refresh()

    def set_mode(
        self,
        *,
        mode: str,
        every_n_hours: int | None = None,
        daily_time: str | None = None,
        custom_interval_minutes: int | None = None,
    ) -> None:
        s = self._get_sched_cfg()
        s["mode"] = str(mode or "disabled").lower()
        if every_n_hours is not None:
            try:
                s["every_n_hours"] = max(1, int(every_n_hours))
            except Exception:
                pass
        if daily_time is not None:
            s["daily_time"] = str(daily_time).strip()
        if custom_interval_minutes is not None:
            try:
                s["custom_interval_minutes"] = max(15, int(custom_interval_minutes))
            except Exception:
                pass
        self._set_sched_cfg(s)
        self.refresh()

    def status(self) -> dict[str, Any]:
        with self._lock:
            st = dict(self._status)
            last_task = self._last_task
            prof_next = dict(self._prof_next)
            prof_status = {pid: dict(row) for pid, row in self._prof_status.items()}
        cfg = self._get_sched_cfg()
        st["config"] = cfg
        st["effective"] = self._effective(cfg)
        if st["last_run_ok"] is False and _task_is_gone(cfg, last_task):
            st["last_run_ok"] = None
            st["last_error"] = ""
        profiles: dict[str, Any] = {}
        for pid, schedule in profile_schedules(self.load_config_cb() or {}).items():
            row = dict(prof_status.get(pid) or {})
            next_ts = int(prof_next.get(pid, (0, ""))[0] or 0) if schedule["enabled"] else 0
            row.update({"enabled": schedule["enabled"], "next_run_at": next_ts, "next_run_iso": _format_display_datetime(next_ts, cfg) if next_ts else ""})
            profiles[pid] = row
        st["profiles"] = profiles
        st["items"] = scheduler_item_runs()
        return st

    def _event_match(self, rule: dict[str, Any], event: dict[str, Any]) -> bool:
        source = str(rule.get("source") or "")
        event_name = str(rule.get("event") or "")
        if source and source != str(event.get("source") or ""):
            return False
        if event_name and event_name != str(event.get("event") or ""):
            return False

        filters = rule.get("filters") or {}
        if str(filters.get("route_id") or "").strip() and str(filters.get("route_id") or "").strip() != str(event.get("route_id") or "").strip():
            return False
        if str(filters.get("provider") or "") and str(filters.get("provider") or "") != str(event.get("provider") or ""):
            return False
        if str(filters.get("provider_instance") or "") and str(filters.get("provider_instance") or "") != str(event.get("provider_instance") or ""):
            return False
        if str(filters.get("account") or "").strip().lower() and str(filters.get("account") or "").strip().lower() != str(event.get("account") or "").strip().lower():
            return False
        if str(filters.get("media_type") or "") and str(filters.get("media_type") or "") != str(event.get("media_type") or ""):
            return False

        min_progress = filters.get("min_progress")
        if isinstance(min_progress, int):
            prog = event.get("progress")
            if not isinstance(prog, int) or prog < min_progress:
                return False

        return True

    def _event_fingerprint(self, rule: dict[str, Any], event: dict[str, Any]) -> str:
        payload = {
            "rule_id": str(rule.get("id") or ""),
            "source": str(event.get("source") or ""),
            "route_id": str(event.get("route_id") or ""),
            "provider": str(event.get("provider") or ""),
            "provider_instance": str(event.get("provider_instance") or ""),
            "event": str(event.get("event") or ""),
            "account": str(event.get("account") or "").strip().lower(),
            "media_type": str(event.get("media_type") or ""),
            "session_key": str(event.get("session_key") or ""),
            "title": str(event.get("title") or ""),
            "ids": event.get("ids") or {},
        }
        try:
            return json.dumps(payload, sort_keys=True, separators=(",", ":"))
        except Exception:
            return str(payload)

    def _event_guard_reason(self, rule: dict[str, Any], event: dict[str, Any]) -> str:
        guards = rule.get("guardrails") or {}
        rule_id = str(rule.get("id") or "")
        now_ts = _now_ts()

        cooldown_minutes = _as_int(guards.get("cooldown_minutes"), 0, minimum=0)
        if cooldown_minutes > 0:
            last_run = int(self._event_last_run_at.get(rule_id) or 0)
            if last_run and (now_ts - last_run) < (cooldown_minutes * 60):
                return "cooldown"

        dedupe_window = _as_int(guards.get("dedupe_window_seconds"), 0, minimum=0)
        if dedupe_window > 0:
            prev = self._event_last_fingerprint.get(rule_id)
            fp = self._event_fingerprint(rule, event)
            if prev and prev[1] == fp and (now_ts - int(prev[0] or 0)) < dedupe_window:
                return "dedupe"

        max_runs_per_hour = _as_int(guards.get("max_runs_per_hour"), 0, minimum=0)
        if max_runs_per_hour > 0:
            hist = [ts for ts in (self._event_run_history.get(rule_id) or []) if (now_ts - int(ts or 0)) < 3600]
            self._event_run_history[rule_id] = hist
            if len(hist) >= max_runs_per_hour:
                return "rate_limit"

        if self.is_sync_running_fn():
            return "busy"
        return ""

    def _record_event_fire(self, rule: dict[str, Any], event: dict[str, Any]) -> None:
        rule_id = str(rule.get("id") or "")
        now_ts = _now_ts()
        self._event_last_run_at[rule_id] = now_ts
        self._event_last_fingerprint[rule_id] = (now_ts, self._event_fingerprint(rule, event))
        hist = [ts for ts in (self._event_run_history.get(rule_id) or []) if (now_ts - int(ts or 0)) < 3600]
        hist.append(now_ts)
        self._event_run_history[rule_id] = hist

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._poke.clear()
            self._thread = threading.Thread(target=self._loop, name="SyncScheduler", daemon=True)
            self._thread.start()
        self._log("scheduler thread started", level="INFO")
        self._log_webhook_state()

    def stop(self) -> None:
        self._drop_inactive_failures()
        t = self._thread
        if not t or not t.is_alive():
            self._thread = None
            return

        self._stop.set()
        self._poke.set()
        t.join(timeout=3.0)
        if self._thread is t:
            self._thread = None
        self._log("scheduler thread stopped", level="INFO")

    def _drop_inactive_failures(self) -> None:
        try:
            keep_reported_failures(set(_task_targets(self._get_sched_cfg())))
        except Exception:
            pass

    def refresh(self) -> None:
        self._drop_inactive_failures()
        self._poke.set()
        self._log_webhook_state()
        if not self._thread or not self._thread.is_alive():
            self.start()

    def trigger_payload(self, payload: dict[str, Any] | None = None) -> bool:
        if self.is_sync_running_fn():
            self._log("trigger skipped: sync already running", level="INFO")
            return False
        ok, err = False, ""
        try:
            if payload:
                ok = bool(self._run_sync(payload))
            else:
                ok = bool(self._run_sync(None))
        except Exception as e:
            self._log(f"trigger_payload failed: {e}", level="ERROR")
            ok, err = False, "trigger_failed"
        finally:
            with self._lock:
                self._status["last_run_ok"] = ok
                self._last_task = _task_ref(payload)
                self._status["last_run_at"] = _now_ts()
                self._status["last_error"] = err
                self._save_last_runs()
        return ok

    def handle_event(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        event = normalize_scheduler_event(payload)
        sch = self._get_sched_cfg()
        rules = _iter_event_rules(sch)
        if not rules:
            return {"ok": False, "matched": 0, "triggered": 0, "reason": "no_rules"}
        if not bool(((sch.get("advanced") or {}).get("enabled"))):
            return {"ok": False, "matched": 0, "triggered": 0, "reason": "advanced_disabled"}
        if not event.get("source") or not event.get("event"):
            return {"ok": False, "matched": 0, "triggered": 0, "reason": "invalid_event"}

        matched = 0
        triggered = 0
        queued = 0
        skipped: list[dict[str, str]] = []
        started_pairs: set[str] = set()

        for rule in rules:
            if not self._event_match(rule, event):
                continue
            matched += 1

            reason = self._event_guard_reason(rule, event)
            if reason and reason != "busy":
                skipped.append({"rule_id": str(rule.get("id") or ""), "reason": reason})
                self._log(
                    f"event rule {rule.get('id')} skipped ({reason}) for {event.get('source')}:{event.get('event')}",
                    level="INFO",
                )
                continue

            action = rule.get("action") or {}
            pair_id = str(action.get("pair_id") or "").strip()
            if not pair_id:
                skipped.append({"rule_id": str(rule.get("id") or ""), "reason": "missing_pair"})
                continue
            if pair_id in started_pairs:
                skipped.append({"rule_id": str(rule.get("id") or ""), "reason": "busy"})
                continue

            sync_payload = {
                "source": "scheduler_event",
                "scheduler_mode": "event",
                "scheduler_rule_id": str(rule.get("id") or ""),
                "scheduler_event_source": str(event.get("source") or ""),
                "scheduler_event_name": str(event.get("event") or ""),
                "scheduler_event_route_id": str(event.get("route_id") or ""),
                "pair_id": pair_id,
                "trigger_event": {
                    "source": event.get("source"),
                    "route_id": event.get("route_id"),
                    "provider": event.get("provider"),
                    "provider_instance": event.get("provider_instance"),
                    "event": event.get("event"),
                    "account": event.get("account"),
                    "media_type": event.get("media_type"),
                    "progress": event.get("progress"),
                    "finished": event.get("finished"),
                    "title": event.get("title"),
                    "ids": event.get("ids") or {},
                },
            }

            if reason == "busy":
                self._queue_event_run(rule, event, sync_payload)
                queued += 1
                continue

            started = self._start_event_run(rule, event, sync_payload)
            if started is None:
                queued += 1
            elif started:
                triggered += 1
                started_pairs.add(pair_id)
            else:
                skipped.append({"rule_id": str(rule.get("id") or ""), "reason": "run_failed"})

        return {"ok": True, "matched": matched, "triggered": triggered, "queued": queued, "skipped": skipped}

    def _queue_event_run(self, rule: dict[str, Any], event: dict[str, Any], payload: dict[str, Any]) -> None:
        with self._lock:
            self._event_pending[payload["pair_id"]] = (rule, event, payload)
        self._log(
            f"event rule {rule.get('id')} queued for pair {payload['pair_id']}: sync is busy; running when it finishes",
            level="INFO",
        )

    def _start_event_run(self, rule: dict[str, Any], event: dict[str, Any], payload: dict[str, Any]) -> bool | None:
        pair_id = payload["pair_id"]
        self._log(
            f"event rule {rule.get('id')} triggering pair {pair_id} from {event.get('source')}:{event.get('event')}",
            level="INFO",
        )
        ok = False
        err = ""
        try:
            ok = bool(self._run_sync(payload))
        except Exception as e:
            self._log(f"event rule {rule.get('id')} run failed: {e}", level="ERROR")
            err = "event_rule_failed"
        if not ok and not err and self.is_sync_running_fn():
            self._queue_event_run(rule, event, payload)
            return None
        if not ok:
            self._record_start_failure(payload)

        with self._lock:
            self._status["last_run_ok"] = ok
            self._last_task = _task_ref(payload)
            self._status["last_run_at"] = _now_ts()
            self._status["last_error"] = err if err else ("" if ok else "event rule failed")
            self._status["last_job_id"] = ""
            self._status["last_pair_id"] = pair_id
            self._status["last_capture_job_id"] = ""
            self._status["last_capture_provider"] = ""
            self._status["last_capture_feature"] = ""
            self._status["last_backup_job_id"] = ""
            self._status["last_backup_scope"] = ""
            self._status["last_rule_id"] = str(rule.get("id") or "")
            self._status["last_event_source"] = str(event.get("source") or "")
            self._status["last_event_name"] = str(event.get("event") or "")
            self._save_last_runs()

        if not ok:
            self._log(f"event rule {rule.get('id')} failed", level="ERROR")
            return False

        self._record_event_fire(rule, event)
        return True

    def _run_pending_event(self, sch: dict[str, Any]) -> bool:
        with self._lock:
            if not self._event_pending:
                return False
        if self.is_sync_running_fn():
            return False
        with self._lock:
            pair_id = next(iter(self._event_pending))
            rule, event, payload = self._event_pending.pop(pair_id)
        current = None
        if bool((sch.get("advanced") or {}).get("enabled")):
            current = next((r for r in _iter_event_rules(sch) if r.get("id") == rule.get("id")), None)
        if current is None or str((current.get("action") or {}).get("pair_id") or "").strip() != pair_id:
            self._log(f"event rule {rule.get('id')} changed or removed; dropping queued run for pair {pair_id}", level="INFO")
            return True
        self._set_busy(True)
        try:
            started = self._start_event_run(current, event, payload)
        finally:
            self._set_busy(False)
        return started is not None

    def _run_sync(self, payload: dict[str, Any] | None) -> bool:
        if payload is None:
            return bool(self.run_sync_fn())
        try:
            return bool(self.run_sync_fn(payload))
        except TypeError:
            return bool(self.run_sync_fn())

    def _record_start_failure(self, payload: dict[str, Any]) -> None:
        try:
            busy = bool(self.is_sync_running_fn())
        except Exception:
            busy = False
        record_scheduler_item_run(payload, status="skipped" if busy else "failed")

    def _notify_sync_start_rejected(self, payload: dict[str, Any], reason: str) -> None:
        summary = {
            "exit_code": 1,
            "errors": 1,
            "finished_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "reason": str(reason or "scheduler_rejected"),
        }
        try:
            notify_scheduler_webhook(
                self.load_config_cb() or {},
                "failure",
                payload,
                summary,
                log_fn=lambda msg: self._log(msg, level="INFO"),
            )
        except Exception:
            pass

    def _update_next(self, nxt: datetime | None, *, effective_mode: str) -> None:
        sch = self._get_sched_cfg()
        with self._lock:
            self._status["effective_mode"] = effective_mode
            if nxt is None:
                self._status["next_run_at"] = 0
                self._status["next_run_iso"] = ""
                return
            self._status["next_run_at"] = int(nxt.timestamp())
            try:
                iso = _format_display_datetime(self._status["next_run_at"], sch)
            except Exception:
                iso = ""
            self._status["next_run_iso"] = iso

        nxt_ts = int(nxt.timestamp()) if nxt else 0
        if nxt_ts and abs(nxt_ts - self._last_logged_next) >= 60:
            self._last_logged_next = nxt_ts
            self._log(f"next run scheduled at {self._status['next_run_iso'] or nxt.isoformat()}", level="INFO")

    def _adv_next(self, sch: dict[str, Any], now_local: datetime, tz: Any | None) -> datetime | None:
        jobs = _iter_adv_jobs(sch)
        workflows = _iter_adv_workflows(sch)
        capture_jobs = _iter_adv_capture_jobs(sch)
        backup_jobs = _iter_adv_backup_jobs(sch)
        if not jobs and not workflows and not capture_jobs and not backup_jobs:
            return None

        now = _as_now_in_tz(tz)
        base = now.replace(second=0, microsecond=0)
        today = base.date().isoformat()
        best: datetime | None = None
        for j in jobs:
            cand = _next_job_time(base, j)
            if cand is None:
                continue
            dep = j.get("after")
            if dep:
                dep_key = self._adv_last_key.get(dep, "")
                if not dep_key.startswith(today):
                    cand2 = _next_job_time(base + timedelta(days=1), j)
                    cand = cand2 or cand
            if best is None or cand < best:
                best = cand
        for workflow in workflows:
            cand = _workflow_slot(base, workflow)
            if cand is None or self._adv_last_key.get(f"workflow:{workflow['id']}") == _workflow_key(cand):
                cand = _next_workflow_time(base, workflow)
            if cand is None:
                continue
            if best is None or cand < best:
                best = cand
        for j in capture_jobs:
            cand = _next_job_time(base, j)
            if cand is None:
                continue
            if best is None or cand < best:
                best = cand
        for j in backup_jobs:
            cand = _next_job_time(base, j)
            if cand is None:
                continue
            if best is None or cand < best:
                best = cand
        if best is None:
            return None
        nxt = _apply_jitter(best, sch)
        return _to_local_naive(nxt.replace(tzinfo=tz)) if tz is not None else nxt

    def _adv_due_jobs(self, sch: dict[str, Any], tz: Any | None) -> list[tuple[datetime, dict[str, Any]]]:
        jobs = _iter_adv_jobs(sch)
        if not jobs:
            return []

        now = _as_now_in_tz(tz)
        base = now.replace(second=0, microsecond=0)
        today = base.date().isoformat()

        due: list[tuple[datetime, dict[str, Any]]] = []
        for j in jobs:
            dt = _job_due_today(base, j)
            if dt is None:
                continue
            if dt > base:
                continue
            key = f"{today}@{j.get('at')}"
            if self._adv_last_key.get(j["id"]) == key:
                continue
            due.append((dt, j))

        due.sort(key=lambda x: (x[0], str(x[1].get("id") or "")))
        return due

    def _adv_due_workflows(self, sch: dict[str, Any], tz: Any | None) -> list[tuple[datetime, dict[str, Any]]]:
        workflows = _iter_adv_workflows(sch)
        if not workflows:
            return []

        now = _as_now_in_tz(tz)
        base = now.replace(second=0, microsecond=0)

        due: list[tuple[datetime, dict[str, Any]]] = []
        for workflow in workflows:
            dt = _workflow_slot(base, workflow)
            if dt is None:
                continue
            key = _workflow_key(dt)
            if self._adv_last_key.get(f"workflow:{workflow['id']}") == key:
                continue
            due.append((dt, workflow))

        due.sort(key=lambda x: (x[0], str(x[1].get("id") or "")))
        return due

    def _adv_due_capture_jobs(self, sch: dict[str, Any], tz: Any | None) -> list[tuple[datetime, dict[str, Any]]]:
        jobs = _iter_adv_capture_jobs(sch)
        if not jobs:
            return []

        now = _as_now_in_tz(tz)
        base = now.replace(second=0, microsecond=0)
        today = base.date().isoformat()

        due: list[tuple[datetime, dict[str, Any]]] = []
        for j in jobs:
            dt = _job_due_today(base, j)
            if dt is None:
                continue
            if dt > base:
                continue
            key = f"{today}@{j.get('at')}"
            if self._adv_last_key.get(j["id"]) == key:
                continue
            due.append((dt, j))

        due.sort(key=lambda x: (x[0], str(x[1].get("id") or "")))
        return due

    def _adv_due_backup_jobs(self, sch: dict[str, Any], tz: Any | None) -> list[tuple[datetime, dict[str, Any]]]:
        jobs = _iter_adv_backup_jobs(sch)
        if not jobs:
            return []

        now = _as_now_in_tz(tz)
        base = now.replace(second=0, microsecond=0)
        today = base.date().isoformat()

        due: list[tuple[datetime, dict[str, Any]]] = []
        for j in jobs:
            dt = _job_due_today(base, j)
            if dt is None:
                continue
            if dt > base:
                continue
            key = f"{today}@{j.get('at')}"
            if self._adv_last_key.get(j["id"]) == key:
                continue
            due.append((dt, j))

        due.sort(key=lambda x: (x[0], str(x[1].get("id") or "")))
        return due

    def _wait_for_advanced_sync(self, sch: dict[str, Any], pending: dict[str, Any], iterator: Callable, message: str) -> bool:
        waited = False
        while not self._stop.is_set():
            current = self._get_sched_cfg()
            job = next((job for job in iterator(current) if job["id"] == pending["id"]), None)
            if job != pending or _tz_from_cfg(current) != _tz_from_cfg(sch):
                return False
            if not self.is_sync_running_fn():
                return True
            if not waited:
                self._log(message, level="INFO")
                waited = True
            self._sleep_or_poke(2.0)
        return False

    def _adv_run_due(self, sch: dict[str, Any], tz: Any | None, *, overlap_pairs: set[str] | None = None, standard_due_at: int = 0) -> bool:
        due = self._adv_due_jobs(sch, tz)
        due_workflows = self._adv_due_workflows(sch, tz)
        due_capture = self._adv_due_capture_jobs(sch, tz)
        due_backup = self._adv_due_backup_jobs(sch, tz)
        if not due and not due_workflows and not due_capture and not due_backup:
            return False

        now = _as_now_in_tz(tz)
        today = now.date().isoformat()
        jobs = [j for _, j in due]
        ordered = _topo_order(jobs)
        executed: set[str] = set()
        ok_all = True
        cancelled = False
        sync_due_at = min((dt.replace(tzinfo=tz).timestamp() for dt, _ in due + due_workflows), default=float("inf"))

        def queue_cancelled() -> bool:
            nonlocal cancelled
            requested_at = consume_queue_stop_requested_at()
            if requested_at is not None:
                cancelled = cancelled or requested_at >= sync_due_at
                if standard_due_at and requested_at >= standard_due_at:
                    self._std_cancelled = True
            return cancelled

        for j in ordered:
            if self._stop.is_set():
                break
            if queue_cancelled():
                self._log("advanced: sync cancelled by user; skipping remaining jobs", level="INFO")
                ok_all = False
                break

            dep = j.get("after")
            if dep and dep in {x.get("id") for x in jobs} and dep not in executed:
                continue

            if not self._wait_for_advanced_sync(sch, j, _iter_adv_jobs, "advanced: sync is busy; waiting to run due job(s)"):
                continue
            if queue_cancelled():
                break

            payload = {
                "source": "scheduler",
                "scheduler_mode": "advanced",
                "job_id": j["id"],
                "pair_id": j["pair_id"],
            }

            self._log(f"advanced: running job {j['id']} for pair {j['pair_id']}", level="INFO")
            ok = self._run_sync(payload)
            if not ok and self.is_sync_running_fn():
                self._log(f"advanced: job {j['id']} lost its start to another sync; running when it finishes", level="INFO")
                self._record_start_failure(payload)
                continue
            if not ok:
                ok_all = False
                self._log(f"advanced: job {j['id']} failed", level="ERROR")
                self._notify_sync_start_rejected(payload, "advanced job failed")
                self._record_start_failure(payload)
            else:
                self._log(f"advanced: job {j['id']} ok", level="INFO")
                if overlap_pairs is not None and _now_ts() >= standard_due_at:
                    overlap_pairs.add(j["pair_id"])

            with self._lock:
                self._status["last_run_ok"] = ok
                self._last_task = _task_ref(payload)
                self._status["last_run_at"] = _now_ts()
                self._status["last_error"] = "" if ok else "advanced job failed"
                self._status["last_job_id"] = j["id"]
                self._status["last_pair_id"] = j["pair_id"] or ""
                self._status["last_capture_job_id"] = ""
                self._status["last_capture_provider"] = ""
                self._status["last_capture_feature"] = ""
                self._status["last_backup_job_id"] = ""
                self._status["last_backup_scope"] = ""
                self._status["last_rule_id"] = ""
                self._status["last_event_source"] = ""
                self._status["last_event_name"] = ""
                self._save_last_runs()

            self._adv_last_key[j["id"]] = f"{today}@{j.get('at')}"
            executed.add(j["id"])

        for due_at, workflow in due_workflows:
            if self._stop.is_set():
                break

            workflow_ok = True
            slot = _workflow_key(due_at)
            resume = self._wf_resume.pop(workflow["id"], None)
            first_step, workflow_started_at = (resume[1], resume[2]) if resume and resume[0] == slot else (0, round(time.time(), 3))
            held = False
            steps = list(workflow.get("steps") or [])
            for index, step in enumerate(steps):
                if index < first_step:
                    continue
                if self._stop.is_set():
                    break
                if queue_cancelled():
                    self._log(
                        f"advanced workflow: sync cancelled by user; skipping remaining steps of {workflow['id']}",
                        level="INFO",
                    )
                    ok_all = False
                    workflow_ok = False
                    break

                if not self._wait_for_advanced_sync(sch, workflow, _iter_adv_workflows, "advanced workflow: sync is busy; waiting to run due workflow"):
                    workflow_ok = False
                    break
                if queue_cancelled():
                    workflow_ok = False
                    break

                payload = {
                    "source": "scheduler",
                    "scheduler_mode": "advanced_workflow",
                    "workflow_id": workflow["id"],
                    "workflow_step_id": step["id"],
                    "workflow_started_at": workflow_started_at,
                    "pair_id": step["pair_id"],
                }

                self._log(f"advanced workflow: running {workflow['id']} step {step['id']} for pair {step['pair_id']}", level="INFO")
                ok = self._run_sync(payload)
                if not ok and self.is_sync_running_fn():
                    self._log(f"advanced workflow: step {step['id']} lost its start to another sync; running when it finishes", level="INFO")
                    self._record_start_failure(payload)
                    self._wf_resume[workflow["id"]] = (slot, index, workflow_started_at)
                    held = True
                    break
                if not ok:
                    ok_all = False
                    workflow_ok = False
                    self._log(f"advanced workflow: step {step['id']} failed", level="ERROR")
                    self._notify_sync_start_rejected(payload, "advanced workflow step failed")
                    self._record_start_failure(payload)
                else:
                    self._log(f"advanced workflow: step {step['id']} ok", level="INFO")
                    if overlap_pairs is not None and _now_ts() >= standard_due_at:
                        overlap_pairs.add(step["pair_id"])

                with self._lock:
                    self._status["last_run_ok"] = ok
                    self._last_task = _task_ref(payload)
                    self._status["last_run_at"] = _now_ts()
                    self._status["last_error"] = "" if ok else "advanced workflow step failed"
                    self._status["last_job_id"] = step["id"]
                    self._status["last_pair_id"] = step["pair_id"] or ""
                    self._status["last_capture_job_id"] = ""
                    self._status["last_capture_provider"] = ""
                    self._status["last_capture_feature"] = ""
                    self._status["last_backup_job_id"] = ""
                    self._status["last_backup_scope"] = ""
                    self._status["last_rule_id"] = ""
                    self._status["last_event_source"] = ""
                    self._status["last_event_name"] = ""
                    self._save_last_runs()

                if not ok:
                    break

            if held:
                continue
            self._adv_last_key[f"workflow:{workflow['id']}"] = slot
            if workflow_ok:
                self._log(f"advanced workflow: workflow {workflow['id']} ok", level="INFO")

        for _, j in due_capture:
            if self._stop.is_set():
                break

            if not self._wait_for_advanced_sync(sch, j, _iter_adv_capture_jobs, "advanced capture: sync is busy; waiting to run due capture job(s)"):
                continue

            payload = {
                "source": "scheduler",
                "scheduler_mode": "advanced_capture",
                "capture_job_id": j["id"],
                "capture": {
                    "provider": j["provider"],
                    "instance": j.get("instance") or "default",
                    "feature": j["feature"],
                    "label_template": j.get("label_template") or "",
                    "retention_days": int(j.get("retention_days") or 0),
                    "max_captures": int(j.get("max_captures") or 0),
                    "auto_delete_old": bool(j.get("auto_delete_old")),
                },
            }

            self._log(
                f"advanced capture: running job {j['id']} for {j['provider']}:{j['feature']}",
                level="INFO",
            )
            started = time.monotonic()
            ok = self._run_sync(payload)
            record_scheduler_item_run(payload, status="ok" if ok else "failed", duration_sec=time.monotonic() - started)
            if not ok:
                ok_all = False
                self._log(f"advanced capture: job {j['id']} failed", level="ERROR")
            else:
                self._log(f"advanced capture: job {j['id']} ok", level="INFO")

            with self._lock:
                self._status["last_run_ok"] = ok
                self._last_task = _task_ref(payload)
                self._status["last_run_at"] = _now_ts()
                self._status["last_error"] = "" if ok else "advanced capture job failed"
                self._status["last_job_id"] = ""
                self._status["last_pair_id"] = ""
                self._status["last_capture_job_id"] = j["id"]
                self._status["last_capture_provider"] = j["provider"] or ""
                self._status["last_capture_feature"] = j["feature"] or ""
                self._status["last_backup_job_id"] = ""
                self._status["last_backup_scope"] = ""
                self._status["last_rule_id"] = ""
                self._status["last_event_source"] = ""
                self._status["last_event_name"] = ""
                self._save_last_runs()

            self._adv_last_key[j["id"]] = f"{today}@{j.get('at')}"
        for due_at, pending_job in due_backup:
            occurrence_key = f"{due_at.date().isoformat()}@{pending_job.get('at')}"
            waited = 0
            j = None
            while not self._stop.is_set():
                current_sch = self._get_sched_cfg()
                j = next((job for job in _iter_adv_backup_jobs(current_sch) if job["id"] == pending_job["id"]), None)
                if j is not None and (
                    j["at"] != pending_job["at"]
                    or j["days"] != pending_job["days"]
                    or _tz_from_cfg(current_sch) != tz
                    or self._adv_last_key.get(j["id"]) == occurrence_key
                ):
                    j = None
                if j is None or not self.is_sync_running_fn():
                    break
                if waited == 0:
                    self._log("advanced backup: sync is busy; waiting to run due backup job(s)", level="INFO")
                waited += 1
                self._sleep_or_poke(2.0)

            if self._stop.is_set():
                return False
            if j is None:
                continue
            payload = {
                "source": "scheduler",
                "scheduler_mode": "advanced_backup",
                "backup_job_id": j["id"],
                "backup": {
                    "scope": j["scope"],
                    **({"managed": True} if j.get("managed") else {}),
                    "label_template": j.get("label_template") or "",
                    "retention_days": int(j.get("retention_days") or 0),
                    "max_backups": int(j.get("max_backups") or 0),
                    "auto_delete_old": bool(j.get("auto_delete_old")),
                    "include_snapshots": bool(j.get("include_snapshots")),
                    "include_reports": bool(j.get("include_reports")),
                    "include_cache": bool(j.get("include_cache")),
                },
            }

            self._log(
                f"advanced backup: running job {j['id']} for {j['scope']}",
                level="INFO",
            )
            started = time.monotonic()
            ok = self._run_sync(payload)
            record_scheduler_item_run(payload, status="ok" if ok else "failed", duration_sec=None if j.get("managed") else time.monotonic() - started)
            if not ok:
                ok_all = False
                self._log(f"advanced backup: job {j['id']} failed", level="ERROR")
            else:
                self._log(f"advanced backup: job {j['id']} ok", level="INFO")

            with self._lock:
                self._status["last_run_ok"] = ok
                self._last_task = _task_ref(payload)
                self._status["last_run_at"] = _now_ts()
                self._status["last_error"] = "" if ok else "advanced backup job failed"
                self._status["last_job_id"] = ""
                self._status["last_pair_id"] = ""
                self._status["last_capture_job_id"] = ""
                self._status["last_capture_provider"] = ""
                self._status["last_capture_feature"] = ""
                self._status["last_backup_job_id"] = j["id"]
                self._status["last_backup_scope"] = j["scope"] or ""
                self._status["last_rule_id"] = ""
                self._status["last_event_source"] = ""
                self._status["last_event_name"] = ""
                self._save_last_runs()

            self._adv_last_key[j["id"]] = occurrence_key
        if queue_cancelled():
            for due_at, job in due:
                self._adv_last_key[job["id"]] = f"{due_at.date().isoformat()}@{job.get('at')}"
            for due_at, workflow in due_workflows:
                self._adv_last_key[f"workflow:{workflow['id']}"] = _workflow_key(due_at)
        return ok_all and not cancelled

    def _std_run_due(self, dispatched_pairs: set[str] | None = None) -> bool | None:
        payload: dict[str, Any] = {"source": "scheduler", "scheduler_mode": "standard"}
        cfg = self.load_config_cb() or {}
        pairs_raw = cfg.get("pairs")
        pairs: list[dict[str, Any]] = [p for p in pairs_raw if isinstance(p, dict) and _as_bool(p.get("enabled", True), True)] if isinstance(pairs_raw, list) else []
        if not pairs:
            self._log("standard: no enabled pairs; skipping scheduled run", level="INFO")
            return True
        skipped = profile_scheduled_pair_ids(cfg) | (dispatched_pairs or set())
        if skipped:
            scope = [str(p.get("id") or "").strip() for p in pairs if str(p.get("id") or "").strip() and str(p.get("id") or "").strip() not in skipped]
            if not scope:
                self._log("standard: no remaining pairs after profile schedules and overlapping advanced runs", level="INFO")
                return True
            payload["pair_scope_ids"] = scope
            self._log(f"standard: skipping {len(skipped)} pair(s) covered by profile schedules or overlapping advanced runs", level="INFO")
        self._log("standard: triggering sync run", level="INFO")
        ok = self._run_sync(payload)
        if not ok and self.is_sync_running_fn():
            self._log("standard: another sync started first; running when it finishes", level="INFO")
            return None
        if not ok:
            self._notify_sync_start_rejected(payload, "standard run failed")
        with self._lock:
            self._status["last_run_ok"] = ok
            self._last_task = _task_ref(payload)
            self._status["last_run_at"] = _now_ts()
            self._status["last_error"] = "" if ok else "standard run failed"
            self._status["last_job_id"] = ""
            self._status["last_pair_id"] = ""
            self._status["last_capture_job_id"] = ""
            self._status["last_capture_provider"] = ""
            self._status["last_capture_feature"] = ""
            self._status["last_backup_job_id"] = ""
            self._status["last_backup_scope"] = ""
            self._status["last_rule_id"] = ""
            self._status["last_event_source"] = ""
            self._status["last_event_name"] = ""
            self._save_last_runs()
        self._log("standard: run ok" if ok else "standard: run failed", level="INFO" if ok else "ERROR")
        return ok

    def _loop(self) -> None:
        with self._lock:
            self._status["running"] = True
        try:
            while not self._stop.is_set():
                with self._lock:
                    self._status["last_tick"] = _now_ts()

                sch = self._get_sched_cfg()
                eff = self._effective(sch)
                tz = _tz_from_cfg(sch)

                if self._run_pending_event(sch):
                    self._sleep_or_poke(0.5)
                    continue

                if self._profiles_tick(sch, tz):
                    self._sleep_or_poke(0.5)
                    continue

                if not eff["enabled"]:
                    self._update_next(None, effective_mode="disabled")
                    with self._lock:
                        self._std_next_ts = 0
                        self._std_cfg_key = ""
                        self._std_dispatched_pairs.clear()
                        self._std_cancelled = False
                        self._adv_seed_key = ""
                    self._sleep_or_poke(1.0)
                    continue

                now_local = _as_now_in_tz(tz)
                if eff["mode"] in {"advanced", "backup"}:
                    with self._lock:
                        self._std_next_ts = 0
                        self._std_cfg_key = ""
                        self._std_dispatched_pairs.clear()
                        self._std_cancelled = False

                    self._adv_seed_past_due_today(sch, tz)
                    self._set_busy(True)
                    try:
                        ran = self._adv_run_due(sch, tz)
                        now_local = _as_now_in_tz(tz)
                        nxt = self._adv_next(sch, now_local, tz)
                        self._update_next(nxt, effective_mode=eff["mode"])
                    finally:
                        self._set_busy(False)

                    if ran:
                        # after running, re-evaluate
                        self._sleep_or_poke(0.5)
                        continue

                    remaining = max(0.0, nxt.timestamp() - _now_ts()) if nxt else 1.0
                    self._sleep_or_poke(min(30.0, remaining if remaining > 0 else 0.5))
                    continue

                frequency_field = {
                    "every_n_hours": "every_n_hours", "daily_time": "daily_time",
                    "custom_interval": "custom_interval_minutes",
                }.get(str(sch.get("mode") or "").lower())
                std_key = "|".join([
                    str(sch.get("enabled") or ""),
                    str(sch.get("mode") or ""),
                    str(sch.get(frequency_field) if frequency_field else ""),
                    str(sch.get("timezone") or ""),
                    str(sch.get("jitter_seconds") or ""),
                ])

                with self._lock:
                    cached_key = self._std_cfg_key
                    cached_next = int(self._std_next_ts or 0)

                if cached_next <= 0 or cached_key != std_key:
                    nxt = next_run_after_last(now_local, sch, self._std_last_at)
                    cached_next = int(nxt.timestamp())
                    with self._lock:
                        self._std_cfg_key = std_key
                        self._std_next_ts = cached_next
                        self._std_dispatched_pairs.clear()
                        self._std_cancelled = False
                else:
                    nxt = datetime.fromtimestamp(cached_next)

                self._adv_seed_past_due_today(sch, tz)
                self._set_busy(True)
                try:
                    self._adv_run_due(sch, tz, overlap_pairs=self._std_dispatched_pairs, standard_due_at=cached_next)
                finally:
                    self._set_busy(False)
                if self._stop.is_set():
                    break
                if self._get_sched_cfg() != sch:
                    continue
                now_ts = _now_ts()
                timed_next = self._adv_next(sch, _as_now_in_tz(tz), tz)
                next_run = min(nxt, timed_next, key=lambda dt: dt.timestamp()) if timed_next else nxt
                self._update_next(next_run, effective_mode=eff["mode"])

                if now_ts >= cached_next:
                    if self.is_sync_running_fn():
                        self._log("standard: sync is busy; delaying scheduled run", level="INFO")
                        self._sleep_or_poke(2.0)
                        continue

                    self._set_busy(True)
                    try:
                        requested_at = consume_queue_stop_requested_at()
                        if requested_at is not None and requested_at >= cached_next:
                            self._std_cancelled = True
                        if self._std_cancelled:
                            self._log("standard: sync cancelled by user; skipping overlapping occurrence", level="INFO")
                        elif self._std_run_due(self._std_dispatched_pairs) is None:
                            self._sleep_or_poke(2.0)
                            continue

                        now_local = _as_now_in_tz(tz)
                        nxt2 = compute_next_run(now_local, sch)
                        with self._lock:
                            self._std_next_ts = int(nxt2.timestamp())
                            self._std_dispatched_pairs.clear()
                            self._std_cancelled = False
                            self._std_last_at = _now_ts()
                            self._save_last_runs()
                        timed_next = self._adv_next(sch, now_local, tz)
                        self._update_next(min(nxt2, timed_next, key=lambda dt: dt.timestamp()) if timed_next else nxt2, effective_mode=eff["mode"])
                    finally:
                        self._set_busy(False)

                    self._sleep_or_poke(0.5)
                    continue

                remaining = max(0.0, next_run.timestamp() - _now_ts())
                self._sleep_or_poke(min(30.0, remaining if remaining > 0 else 0.5))
        finally:
            with self._lock:
                self._status["running"] = False

    def _profiles_tick(self, sch: dict[str, Any], tz: Any | None) -> bool:
        cfg = self.load_config_cb() or {}
        schedules = enabled_profile_schedules(cfg)
        with self._lock:
            for pid in list(self._prof_next):
                if pid not in schedules:
                    self._prof_next.pop(pid, None)
        now_ts = _now_ts()
        for pid, schedule in schedules.items():
            timer = {**sch, **schedule}
            key = repr(sorted(schedule.items())) + f"|{sch.get('timezone') or ''}|{sch.get('jitter_seconds') or ''}"
            with self._lock:
                next_ts, cached_key = self._prof_next.get(pid, (0, ""))
            if not next_ts or cached_key != key:
                with self._lock:
                    last_at = int((self._prof_status.get(pid) or {}).get("last_run_at") or 0)
                next_ts = int(next_run_after_last(_as_now_in_tz(tz), timer, last_at).timestamp())
                with self._lock:
                    self._prof_next[pid] = (next_ts, key)
            if now_ts < next_ts:
                continue
            if self.is_sync_running_fn():
                self._log(f"profile {pid}: sync is busy; delaying scheduled run", level="INFO")
                return False
            after = int(compute_next_run(_as_now_in_tz(tz), timer).timestamp())
            assigned = profile_pair_ids(cfg, pid)
            if not assigned:
                with self._lock:
                    self._prof_next[pid] = (after, key)
                self._log(f"profile {pid}: no pairs assigned; skipping scheduled run", level="INFO")
                continue
            enabled = {
                str(p.get("id") or "").strip()
                for p in (cfg.get("pairs") or [])
                if isinstance(p, dict) and _as_bool(p.get("enabled", True), True)
            }
            pair_ids = [pair_id for pair_id in assigned if pair_id in enabled]
            if not pair_ids:
                with self._lock:
                    self._prof_next[pid] = (after, key)
                self._log(f"profile {pid}: no enabled pairs; skipping scheduled run", level="INFO")
                continue
            payload = {"source": "scheduler", "scheduler_mode": "profile", "profile_id": pid, "pair_scope_ids": pair_ids}
            self._log(f"profile {pid}: triggering sync run for {len(pair_ids)} pair(s)", level="INFO")
            self._set_busy(True)
            try:
                ok = self._run_sync(payload)
            finally:
                self._set_busy(False)
            if not ok and self.is_sync_running_fn():
                self._log(f"profile {pid}: another sync started first; running when it finishes", level="INFO")
                return False
            with self._lock:
                self._prof_next[pid] = (after, key)
            if not ok:
                self._notify_sync_start_rejected(payload, "profile run failed")
            with self._lock:
                self._prof_status[pid] = {"last_run_at": _now_ts(), "last_run_ok": ok}
                self._save_last_runs()
            self._log(f"profile {pid}: run ok" if ok else f"profile {pid}: run failed", level="INFO" if ok else "ERROR")
            return True
        return False

    def _set_busy(self, busy: bool) -> None:
        with self._lock:
            self._status["busy"] = busy

    def _sleep_or_poke(self, seconds: float) -> None:
        if seconds <= 0 or self._stop.is_set():
            return
        self._poke.wait(timeout=seconds)
        self._poke.clear()
