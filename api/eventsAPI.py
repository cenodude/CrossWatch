# /api/eventsAPI.py
# CrossWatch - Events archive API (SQLite-backed diagnostic history)
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import logging
from typing import Any, Callable, cast

from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import JSONResponse

_LOG = logging.getLogger("crosswatch.api.events")

import time as _time

from cw_platform.event_archive import (
    DOWNLOAD_DOMAIN,
    JOB_DOMAINS,
    get_conn,
    statistics as _statistics,
    recent as _recent,
    search as _search,
    by_item as _by_item,
    by_run as _by_run,
    status as _status,
    acknowledge as _acknowledge,
    unacknowledge as _unacknowledge,
    build_context as _build_context,
    build_group_context as _build_group_context,
    import_all as _import_all,
    correlate as _correlate,
    list_groups as _list_groups,
    list_tree as _list_tree,
    get_group as _get_group,
    group_events as _group_events,
    acknowledge_group as _acknowledge_group,
    unacknowledge_group as _unacknowledge_group,
    events_db_path,
    calendar as _calendar,
    day_runs as _day_runs,
    CalendarScope,
    CALENDAR_ALL,
    scope_key as _scope_key,
    invalidate_calendar as _invalidate_calendar,
    purge as _purge_events,
)
from cw_platform.event_archive.groups import _UNRESOLVED_TYPES_SQL, _run_feature_issues, _run_routes, run_problem_items as _run_problem_items, run_route_endpoints
from cw_platform.event_archive import titles as _titles
from cw_platform.access_policy import filter_pairs_for_profile, filter_pairs_for_user, pair_refs, profile_label_for_id, request_is_monitor, request_user, user_can_access_instance
from cw_platform.config_base import load_config
from cw_platform.provider_instances import DEFAULT_OVERVIEW_SCOPE, instances_for_user_profile, normalize_instance_id, normalize_overview_scope, place_display_label, provider_display_key
from cw_platform.modules_registry import provider_display_label
from cw_platform.reason_labels import friendly_reason

router = APIRouter(prefix="/api/events", tags=["events"])


def _ok(payload: dict[str, Any], status_code: int = 200) -> JSONResponse:
    return JSONResponse(payload, status_code=status_code)


def _scope_denied() -> JSONResponse:
    return _ok({"ok": False, "error": "profile_scope_denied"}, status_code=403)


def _provider_key(value: Any) -> str:
    return str(value or "").strip().upper()


def _pair_key_for(a: Any, b: Any) -> str:
    vals = sorted(v for v in (_provider_key(a), _provider_key(b)) if v)
    return "-".join(vals) if len(vals) == 2 else ""


def _configured_pairs(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    pairs = cfg.get("pairs")
    return [pair for pair in pairs if isinstance(pair, dict)] if isinstance(pairs, list) else []


def _allowed_pair_keys(cfg: dict[str, Any], user: Any) -> set[str]:
    out: set[str] = set()
    for pair in filter_pairs_for_user(cfg, user, _configured_pairs(cfg)):
        pid = str(pair.get("id") or "").strip()
        if pid:
            out.add(pid)
        (src, _src_inst), (dst, _dst_inst) = pair_refs(pair)
        key = _pair_key_for(src, dst)
        if key:
            out.add(key)
    return out


def _row_pair_allowed(cfg: dict[str, Any], user: Any, row: dict[str, Any]) -> bool:
    allowed = _allowed_pair_keys(cfg, user)
    if not allowed:
        return False
    keys = {str(row.get("pair_key") or "").strip().upper(), str(row.get("pair_id") or "").strip()}
    keys.add(_pair_key_for(row.get("source_provider"), row.get("destination_provider")))
    keys.add(_pair_key_for(row.get("origin_provider"), row.get("destination_provider")))
    return any(key and key in allowed for key in keys)


def _event_refs(row: dict[str, Any]) -> list[tuple[Any, Any]]:
    refs: list[tuple[Any, Any]] = []
    for prefix in ("source", "destination", "origin"):
        provider = row.get(f"{prefix}_provider")
        instance = row.get(f"{prefix}_instance")
        if provider:
            refs.append((provider, normalize_instance_id(instance or "default")))
    if not refs:
        provider = row.get("provider")
        instance = row.get("instance")
        if provider:
            refs.append((provider, normalize_instance_id(instance or "default")))
    return refs


def _has_explicit_instance(row: dict[str, Any]) -> bool:
    for key in ("source_instance", "destination_instance", "origin_instance", "instance"):
        if str(row.get(key) or "").strip():
            return True
    return False


def _group_has_allowed_event(cfg: dict[str, Any], request: Request | None, group_id: Any) -> bool:
    try:
        gid = int(group_id)
    except Exception:
        return False
    rows = _group_events(gid, order="asc", limit=1000, offset=0).get("items") or []
    return any(isinstance(row, dict) and _event_row_allowed(cfg, request, row, False) for row in rows)


_ADMIN_ONLY_DOMAINS = ("audit", "backup", "download")


def _admin_only_row(row: Any) -> bool:
    return isinstance(row, dict) and str(row.get("domain") or "").strip().lower() in _ADMIN_ONLY_DOMAINS


def _backup_row(row: Any) -> bool:
    return isinstance(row, dict) and str(row.get("domain") or "").strip().lower() == "backup"


def _default_overview_requested(request: Request | None) -> bool:
    user = request_user(request)
    if user and not user.get("is_admin"):
        return False
    return request is not None and normalize_overview_scope(request.query_params.get("user_profile")) == DEFAULT_OVERVIEW_SCOPE


def _event_row_allowed(cfg: dict[str, Any], request: Request | None, row: dict[str, Any] | None, allow_group_children: bool = True) -> bool:
    user = request_user(request)
    if _default_overview_requested(request):
        if _backup_row(row):
            return not request_is_monitor(request)
        if not isinstance(row, dict) or _admin_only_row(row):
            return False
        refs = _event_refs(row)
        if refs:
            return all(normalize_instance_id(instance) == "default" for _, instance in refs)
        return bool(allow_group_children and "group_hash" in row and _group_has_allowed_event(cfg, request, row.get("id")))
    if not user or bool(user.get("is_admin")):
        return not (request_is_monitor(request) and _admin_only_row(row))
    if not isinstance(row, dict) or _admin_only_row(row):
        return False
    refs = _event_refs(row)
    if refs and all(user_can_access_instance(cfg, user, provider, instance) for provider, instance in refs):
        return True
    if refs and _has_explicit_instance(row):
        return False
    if _row_pair_allowed(cfg, user, row):
        return True
    if allow_group_children and "group_hash" in row and row.get("id") is not None:
        return _group_has_allowed_event(cfg, request, row.get("id"))
    return False


_ROW_LIST_TOTALS = {"items": "total", "events": None, "groups": None, "children": None, "related_groups": None, "run_items": "run_items_total"}


def _rows_scoped(request: Request | None) -> bool:
    user = request_user(request)
    return bool(user and not bool(user.get("is_admin"))) or _default_overview_requested(request)


_ROUTE_FIELDS = (
    "domain", "provider", "instance", "source_provider", "source_instance", "destination_provider",
    "destination_instance", "origin_provider", "origin_instance", "pair_key", "pair_id",
)


def _scoped_row_filter(cfg: dict[str, Any], request: Request | None) -> Callable[[Any], bool]:
    decided: dict[tuple[Any, ...], bool] = {}

    def allowed(row: Any) -> bool:
        if not isinstance(row, dict):
            return False
        if not _has_explicit_instance(row) or not _event_refs(row):
            return _event_row_allowed(cfg, request, row)
        key = tuple(row.get(field) for field in _ROUTE_FIELDS)
        if key not in decided:
            decided[key] = _event_row_allowed(cfg, request, row)
        return decided[key]

    return allowed


def _filter_event_payload(cfg: dict[str, Any], request: Request | None, payload: dict[str, Any]) -> dict[str, Any]:
    unscoped = not _rows_scoped(request)
    if unscoped and not request_is_monitor(request):
        return payload
    scoped_allowed = _scoped_row_filter(cfg, request)

    def keep(row: Any) -> bool:
        if unscoped:
            return not _admin_only_row(row)
        return scoped_allowed(row)

    def nested(row: Any) -> Any:
        children = row.get("children") if isinstance(row, dict) else None
        if not isinstance(children, list) or not children:
            return row
        kept = [child for child in children if keep(child)]
        if len(kept) == len(children):
            return row
        total = row.get("children_total")
        return {**row, "children": kept, "children_total": max(0, total - (len(children) - len(kept))) if isinstance(total, int) else len(kept)}

    out = dict(payload or {})
    for key, total_key in _ROW_LIST_TOTALS.items():
        rows = out.get(key)
        if not isinstance(rows, list):
            continue
        kept = [nested(row) for row in rows if keep(row)]
        if total_key and not unscoped:
            out[total_key] = len(kept)
        elif total_key and isinstance(out.get(total_key), int):
            out[total_key] = max(0, out[total_key] - (len(rows) - len(kept)))
        out[key] = kept
    related = out.get("related")
    if isinstance(related, dict):
        out["related"] = {name: [row for row in rows if keep(row)] if isinstance(rows, list) else rows for name, rows in related.items()}
    return out


def _scope_context(cfg: dict[str, Any], request: Request | None, payload: dict[str, Any]) -> dict[str, Any]:
    ctx = payload.get("context") if isinstance(payload, dict) else None
    if not isinstance(ctx, dict) or not _rows_scoped(request):
        return payload
    ctx = dict(ctx)
    findings = ctx.get("analyzer_findings")
    if isinstance(findings, dict):
        hits = [hit for hit in findings.get("present_in") or [] if isinstance(hit, dict)
                and _event_row_allowed(cfg, request, {"provider": hit.get("provider"), "instance": hit.get("instance") or "default"}, False)]
        ctx["analyzer_findings"] = {**findings, "present_in": hits, "count": len(hits)}
        if isinstance(ctx.get("item_state"), dict):
            ctx["item_state"] = {**ctx["item_state"], "present_somewhere": bool(hits)}
    pair = ctx.get("pair_state")
    if isinstance(pair, dict) and pair.get("matched") and not _pair_visible(cfg, request, pair.get("id")):
        ctx["pair_state"] = {"matched": False, "raw_pair_key": pair.get("raw_pair_key")}
    for key in ("unresolved_state", "blackbox_state", "tombstone_state", "manual_block"):
        if isinstance(ctx.get(key), dict):
            ctx[key] = {k: v for k, v in ctx[key].items() if k not in ("total", "count")}
    return {**payload, "context": ctx}


def _pair_visible(cfg: dict[str, Any], request: Request | None, pair_id: Any) -> bool:
    pid = str(pair_id or "").strip()
    if not pid:
        return False
    pairs = _configured_pairs(cfg)
    if _default_overview_requested(request):
        visible = filter_pairs_for_profile(cfg, DEFAULT_OVERVIEW_SCOPE, pairs)
    else:
        visible = filter_pairs_for_user(cfg, request_user(request), pairs)
    return any(str(pair.get("id") or "").strip() == pid for pair in visible)


def _effective_profile_from_request(request: Request | None, requested: str) -> str:
    try:
        from api.appAuthAPI import effective_request_profile_id

        cfg = load_config() or {}
        return effective_request_profile_id(cfg, request, requested)
    except Exception:
        return "__none__"


def _profile_filter(cfg: dict[str, Any], profile: str) -> dict[str, set[str]]:
    pid = str(profile or "").strip()
    if not pid:
        return {}
    try:
        raw = instances_for_user_profile(cfg, pid)
    except Exception:
        raw = {}
    return {
        provider_display_key(provider): {normalize_instance_id(inst) for inst in (instances or [])}
        for provider, instances in raw.items()
    }


def _row_matches_profile_filter(row: dict[str, Any], user_filter: dict[str, set[str]]) -> bool:
    if not user_filter:
        return True
    for provider, instance in _event_refs(row):
        prov = provider_display_key(provider)
        if prov and normalize_instance_id(instance) in user_filter.get(prov, set()):
            return True
    return False


def _detail_map(row: dict[str, Any]) -> dict[str, Any]:
    detail = row.get("detail")
    if isinstance(detail, dict):
        return detail
    if isinstance(detail, str) and detail:
        try:
            parsed = json.loads(detail)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _provider_route(row: dict[str, Any], events: list[dict[str, Any]]) -> str:
    def pick(key: str) -> str:
        val = str(row.get(key) or "").strip()
        if val:
            return val.upper()
        for event in events:
            val = str(event.get(key) or "").strip()
            if val:
                return val.upper()
        return ""

    src = pick("source_provider") or pick("origin_provider")
    dst = pick("destination_provider")
    if src and dst and src != dst:
        return f"{src} -> {dst}"
    return dst or src


def _event_source_kind(events: list[dict[str, Any]]) -> str:
    for event in reversed(events):
        kind = str(event.get("source_kind") or "").strip().lower()
        if kind:
            return kind
    return ""


def _scheduler_source(events: list[dict[str, Any]]) -> str:
    for event in events:
        detail = _detail_map(event)
        source = str(detail.get("source") or "").strip().lower()
        mode = str(detail.get("scheduler_mode") or "").strip().lower()
        if source in {"scheduler", "scheduler_event"} or mode:
            return mode or source
    return ""


def _first_text(row: dict[str, Any], events: list[dict[str, Any]], key: str) -> str:
    val = str(row.get(key) or "").strip()
    if val:
        return val
    for event in events:
        val = str(event.get(key) or "").strip()
        if val:
            return val
    return ""


def _first_int(row: dict[str, Any], events: list[dict[str, Any]], key: str) -> int | None:
    for source in (row, *events):
        val = source.get(key)
        if val is None or val == "":
            continue
        try:
            return int(val)
        except (TypeError, ValueError):
            continue
    return None


def _scrobble_summary_parts(summary: str) -> dict[str, str]:
    text = str(summary or "").strip()
    if not text:
        return {}
    action = "Watching" if text.lower().startswith("watching ") else ""
    body = text[len(action):].strip() if action else text
    title = body
    destination = ""
    progress = ""
    if " -> " in body:
        title, rest = body.split(" -> ", 1)
    elif " \u2192 " in body:
        title, rest = body.split(" \u2192 ", 1)
    else:
        rest = ""
    if rest:
        bits = [part.strip() for part in rest.split(",") if part.strip()]
        destination = bits[0] if bits else ""
        progress = next((part for part in bits[1:] if part.endswith("%")), "")
    return {"action": action, "title": title.strip(), "destination": destination, "progress": progress}


def _capture_in_feed(group: dict[str, Any], events: list[dict[str, Any]]) -> bool:
    if str(group.get("status") or "").strip().lower() == "failed":
        return True
    last = events[-1] if events else {}
    if str(group.get("domain") or "") == DOWNLOAD_DOMAIN:
        return str(last.get("source_kind") or "") != "manual" and str(group.get("operation") or "") in ("request", "replace")
    return (
        str(last.get("source_kind") or "").strip().lower() == "scheduler"
        and str(last.get("event_type") or "") in ("capture_completed", "backup_completed")
    )


def _feed_item(group: dict[str, Any], events: list[dict[str, Any]]) -> dict[str, Any]:
    domain = str(group.get("domain") or "").strip().lower()
    operation = str(group.get("operation") or "").strip().lower()
    status = str(group.get("status") or "").strip().lower()
    severity = str(group.get("severity") or "").strip().lower()
    summary = str(group.get("summary") or "").strip()
    source_kind = _event_source_kind(events)
    scheduler_mode = _scheduler_source(events)
    route = _provider_route(group, events)
    item_title = _first_text(group, events, "title")
    media_type = _first_text(group, events, "media_type")
    scrobble_parts = _scrobble_summary_parts(summary)

    kind = "sync"
    icon = "sync"
    badge = "Sync"
    title = summary or "Sync activity"

    if domain == "scrobble":
        kind = "webhook" if source_kind == "webhook" else "watcher"
        icon = "rss_feed" if kind == "webhook" else "sensors"
        badge = "Webhook" if kind == "webhook" else "Watcher"
        item_title = item_title or scrobble_parts.get("title", "")
        title = item_title or summary or ("Webhook activity" if kind == "webhook" else "Watcher activity")
    elif domain in ("capture", "backup"):
        is_backup = domain == "backup"
        kind = "backup" if is_backup else "capture"
        icon = "backup" if is_backup else "photo_camera"
        badge = "Backup" if is_backup else "Capture"
        title = summary or badge
    elif domain == DOWNLOAD_DOMAIN:
        kind = "download"
        icon = "download"
        badge = "Download"
        title = summary or badge
    elif scheduler_mode:
        kind = "scheduler"
        icon = "event_available"
        badge = "Scheduler"
        if operation == "run" and status in {"completed", "failed", "warning"}:
            title = "Scheduler sync completed" if status == "completed" else "Scheduler sync needs attention"
    elif operation == "run":
        icon = "sync"
        badge = "Sync"
        if status == "running":
            title = "Sync run started"
        elif status == "failed":
            title = "Sync run failed"
        elif status == "warning":
            title = "Sync run completed with issues"
        else:
            title = "Sync run completed"
    elif str(group.get("feature") or "").strip().lower() == "playlists":
        kind = "playlist"
        icon = "playlist_play"
        badge = "Playlist"

    created = int(group.get("last_event_at") or group.get("updated_at") or group.get("created_at") or 0)
    meta = route or str(group.get("feature") or "").strip().title()
    if summary and title != summary:
        meta = f"{meta} - {summary}" if meta else summary

    return {
        "id": group.get("id"),
        "kind": kind,
        "icon": icon,
        "badge": badge,
        "title": title,
        "item_title": item_title,
        "summary": summary,
        "meta": meta,
        "status": status,
        "severity": severity,
        "domain": domain,
        "operation": operation,
        "feature": group.get("feature"),
        "media_type": media_type,
        "season": _first_int(group, events, "season") if domain == "scrobble" else None,
        "episode": _first_int(group, events, "episode") if domain == "scrobble" else None,
        "route": route,
        "source_kind": source_kind,
        "scrobble_action": scrobble_parts.get("action", ""),
        "scrobble_destination": scrobble_parts.get("destination", ""),
        "progress": scrobble_parts.get("progress", ""),
        "event_count": group.get("event_count"),
        "created_at": created,
    }


def _managed_request(request: Request | None) -> bool:
    user = request_user(request)
    return bool(user and not bool(user.get("is_admin")))


def _admin_only_domain_requested(domain: Any) -> bool:
    return str(domain or "").strip().lower() in _ADMIN_ONLY_DOMAINS


def _admin_only_hidden(request: Request | None) -> bool:
    return _managed_request(request) or request_is_monitor(request)


@router.get("/status")
def events_status(request: Request = cast(Request, None)) -> JSONResponse:
    payload = _status()
    if request_is_monitor(request) and isinstance(payload.get("by_type"), dict):
        payload = {**payload, "by_type": {key: value for key, value in payload["by_type"].items() if not str(key).startswith("audit_")}}
    return _ok(payload)


_RANGE_SECONDS = {"24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400, "90d": 90 * 86400}
_BUCKETS = {"hour": 3600, "day": 86400, "week": 7 * 86400}
def _scoped_statistics(cfg: dict[str, Any], request: Request | None, since: int, until: int, bucket: int | None) -> dict[str, Any]:
    return _statistics(
        since=since, until=until, bucket=bucket, conn=get_conn(),
        row_filter=lambda row: _event_row_allowed(cfg, request, row),
    )


def _with_downloads(cfg: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    found = payload.get("downloads")
    if not isinstance(found, dict):
        return payload
    from services.request_servers.service import list_servers

    sources = [
        {**row, "label": place_display_label(cfg, row["provider"], provider_display_label(row["provider"]), row["instance"]) if row["provider"] else ""}
        for row in found["sources"]
    ]
    count = (payload.get("kpis") or {}).get("downloads") or {}
    shown = bool(sources or found["deleted"] or count.get("value") or count.get("prev") or list_servers(cfg))
    return {**payload, "downloads": {**found, "sources": sources, "shown": shown}}


@router.get("/statistics")
def events_statistics(
    range: str = Query("30d"),
    since: int | None = Query(None, ge=0),
    until: int | None = Query(None, ge=0),
    bucket: str | None = Query(None),
    request: Request = cast(Request, None),
) -> JSONResponse:
    now = int(_time.time())
    if since is not None:
        s, u = int(since), int(until or now)
    else:
        span = _RANGE_SECONDS.get(str(range).lower(), _RANGE_SECONDS["30d"])
        s, u = now - span, now
    bs = _BUCKETS.get(str(bucket or "").lower()) if bucket else None
    if _admin_only_hidden(request) or _default_overview_requested(request):
        return _ok(_scoped_statistics(load_config() or {}, request, s, u, bs))
    return _ok(_with_downloads(load_config() or {}, _statistics(since=s, until=u, bucket=bs)))


_CALENDAR_MIN_DAYS = 7
_CALENDAR_MAX_DAYS = 400


def _calendar_scope(cfg: dict[str, Any], request: Request | None) -> CalendarScope:
    user = request_user(request)
    defaults = _default_overview_requested(request)
    if not defaults and (not user or bool(user.get("is_admin"))):
        return CALENDAR_ALL
    pair_ids: set[str] = set()
    scope_keys: set[str] = set()
    pairs = filter_pairs_for_profile(cfg, DEFAULT_OVERVIEW_SCOPE, _configured_pairs(cfg)) if defaults else filter_pairs_for_user(cfg, user, _configured_pairs(cfg))
    for pair in pairs:
        pid = str(pair.get("id") or "").strip()
        if pid:
            pair_ids.add(pid)
        (src, src_inst), (dst, dst_inst) = pair_refs(pair)
        key = _scope_key(src, src_inst, dst, dst_inst)
        if key:
            scope_keys.add(key)
    return CalendarScope(unrestricted=False, pair_ids=pair_ids, scope_keys=scope_keys)


def _name_run_triggers(cfg: dict[str, Any], runs: list[dict[str, Any]]) -> None:
    advanced = ((cfg.get("scheduling") or {}).get("advanced") or {}) if isinstance(cfg.get("scheduling"), dict) else {}
    raw_workflows = advanced.get("workflows") if isinstance(advanced, dict) else None
    workflows = {str(w.get("id") or ""): str(w.get("name") or "").strip() for w in raw_workflows or [] if isinstance(w, dict)}
    for run in runs:
        trigger = run.get("trigger")
        if not isinstance(trigger, dict):
            continue
        kind = trigger.get("kind")
        name = ""
        if kind == "profile_schedule":
            name = profile_label_for_id(cfg, trigger.get("profile_id"))
        elif kind == "workflow":
            name = workflows.get(str(trigger.get("workflow_id") or ""), "")
        elif kind == "event_rule":
            name = str(trigger.get("title") or "").strip()
        if name:
            trigger["name"] = name


@router.get("/calendar")
def events_calendar(
    days: int = Query(371, ge=_CALENDAR_MIN_DAYS, le=_CALENDAR_MAX_DAYS),
    tz: int = Query(0),
    request: Request = cast(Request, None),
) -> JSONResponse:
    scope = _calendar_scope(load_config() or {}, request)
    now = int(_time.time())
    until = now + 86400
    since = until - int(days) * 86400
    payload = _calendar(since=since, until=until, tz_offset=tz, scope=scope)
    payload["scoped"] = not scope.unrestricted
    return _ok(payload)


@router.get("/calendar/day")
def events_calendar_day(
    since: int = Query(..., ge=0),
    until: int = Query(..., ge=0),
    limit: int = Query(200, ge=1, le=500),
    request: Request = cast(Request, None),
) -> JSONResponse:
    if until <= since or until - since > 7 * 86400:
        return _ok({"ok": False, "error": "invalid_range"}, status_code=400)
    cfg = load_config() or {}
    scope = _calendar_scope(cfg, request)
    payload = _day_runs(since=since, until=until, scope=scope, limit=limit)
    _name_run_triggers(cfg, payload.get("runs") or [])
    payload["scoped"] = not scope.unrestricted
    return _ok(payload)


@router.get("/recent")
def events_recent(
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    visibility: str = Query("open"),
    order: str = Query("newest"),
    view: str = Query("groups"),
    domain: str = Query("sync"),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if _admin_only_hidden(request) and _admin_only_domain_requested(domain):
        return _scope_denied()
    if str(view).lower() == "events":
        return _ok(_filter_event_payload(cfg, request, _recent(limit=limit, offset=offset, visibility=visibility, order=order, domain=domain)))
    return _ok(_filter_event_payload(cfg, request, _list_groups(visibility=visibility, order=order, limit=limit, offset=offset, domain=domain)))


_FEED_FEATURES = frozenset({"watchlist", "history", "ratings", "progress", "collection", "scrobble"})
_FEED_FEATURE_RUNS = 60
_FEED_ENDPOINT_RUNS = 20


def _endpoint_has_issues(conn: Any, run_id: str, feature: str, endpoint: tuple[str, str]) -> bool:
    try:
        rows = conn.execute(
            f"SELECT destination_provider, destination_instance FROM events WHERE run_id=? AND lower(feature)=? "
            f"AND event_type IN {_UNRESOLVED_TYPES_SQL} AND item_key IS NOT NULL AND item_key<>''",
            (run_id, feature),
        ).fetchall()
    except Exception:
        return True
    if not rows:
        return True
    return any(
        str(provider or "").strip().upper() == endpoint[0] and normalize_instance_id(instance) == endpoint[1]
        for provider, instance in rows
    )


def _feature_run_item(group: dict[str, Any], events: list[dict[str, Any]], plans: list[dict[str, Any]], feature: str,
                      endpoint: tuple[str, str] | None = None) -> dict[str, Any]:
    item = _feed_item(group, events)
    routes = _run_routes(plans)
    summary = str(item["summary"])
    if summary.startswith("Sync run completed with issues"):
        conn = get_conn()
        run_id = _first_text(group, events, "run_id")
        issues = _run_feature_issues(conn, run_id) if conn is not None else {}
        if issues and (feature not in issues or endpoint is not None and not _endpoint_has_issues(conn, run_id, feature, endpoint)):
            item.update(status="completed", severity="success")
    item.update(feature=feature, summary=f"{item['title']}, {routes} ({feature.title()})" if routes else summary)
    endpoints = run_route_endpoints(plans)
    if endpoints:
        item["routes"] = endpoints
    return item


def _plan_touches(event: dict[str, Any], endpoint: tuple[str, str] | None) -> bool:
    if endpoint is None:
        return True
    return any(
        str(event.get(f"{side}_provider") or "").strip().upper() == endpoint[0]
        and normalize_instance_id(event.get(f"{side}_instance")) == endpoint[1]
        for side in ("source", "destination")
    )


def _feature_runs(
    cfg: dict[str, Any], request: Request, visibility: str, feature: str, limit: int, profile_filter: dict[str, Any] | None,
    endpoint: tuple[str, str] | None = None,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    runs = _list_groups(visibility=visibility, order="newest", limit=_FEED_FEATURE_RUNS if endpoint is None else _FEED_ENDPOINT_RUNS, offset=0, domain="sync", operation="run")
    for group in runs.get("items") or []:
        if not isinstance(group, dict) or not _event_row_allowed(cfg, request, group):
            continue
        events = [
            event for event in (_group_events(group.get("id"), order="asc", limit=250, offset=0).get("items") or [])
            if isinstance(event, dict)
        ]
        plans = [
            event for event in events
            if event.get("event_type") == "plan_created" and str(event.get("feature") or "").strip().lower() == feature
            and _event_row_allowed(cfg, request, event)
            and (profile_filter is None or _row_matches_profile_filter(event, profile_filter))
            and _plan_touches(event, endpoint)
        ]
        if plans:
            out.append(_feature_run_item(group, events, plans, feature, endpoint))
        if len(out) >= limit:
            break
    return out


@router.get("/feed")
def events_feed(
    limit: int = Query(8, ge=1, le=50),
    visibility: str = Query("all"),
    user_profile: str = Query(""),
    feature: str = Query("", max_length=20),
    provider: str = Query("", max_length=40),
    instance: str = Query("", max_length=80),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    profile = _effective_profile_from_request(request, user_profile)
    scoped = bool(str(profile or "").strip())
    profile_filter = _profile_filter(cfg, profile) if scoped else {}
    if scoped and not profile_filter:
        return _ok({"ok": True, "items": [], "total": 0, "limit": limit, "user_profile": profile})

    wanted = feature.strip().lower() if isinstance(feature, str) else ""
    if wanted in _FEED_FEATURES and wanted != "scrobble":
        endpoint = (provider.strip().upper(), normalize_instance_id(instance)) if provider.strip() else None
        items = _feature_runs(cfg, request, visibility, wanted, limit, profile_filter if scoped else None, endpoint)
        return _ok({"ok": True, "items": items, "total": len(items), "limit": limit, **({"user_profile": profile} if scoped else {})})

    sample_limit = max(50, min(500, int(limit or 8) * 20))
    rows: list[dict[str, Any]] = []
    for domain in ("scrobble",) if wanted == "scrobble" else ("sync", "scrobble", *JOB_DOMAINS):
        payload = _list_groups(visibility=visibility, order="newest", limit=sample_limit, offset=0, domain=domain)
        for group in payload.get("items") or []:
            if not isinstance(group, dict):
                continue
            if not _event_row_allowed(cfg, request, group):
                continue
            events = [
                event for event in (_group_events(group.get("id"), order="asc", limit=250, offset=0).get("items") or [])
                if isinstance(event, dict)
            ]
            default_scope_backup = domain == "backup" and normalize_overview_scope(profile) == DEFAULT_OVERVIEW_SCOPE
            if scoped and not default_scope_backup and not (_row_matches_profile_filter(group, profile_filter) or any(_row_matches_profile_filter(event, profile_filter) for event in events)):
                continue
            if domain in JOB_DOMAINS and not _capture_in_feed(group, events):
                continue
            rows.append(_feed_item(group, events))

    rows.sort(key=lambda item: int(item.get("created_at") or 0), reverse=True)
    job_cap = max(2, int(limit or 8) // 3)
    picked: list[dict[str, Any]] = []
    jobs = 0
    for item in rows:
        if item.get("kind") in JOB_DOMAINS:
            if jobs >= job_cap:
                continue
            jobs += 1
        picked.append(item)
    return _ok({
        "ok": True,
        "items": picked[:limit],
        "total": len(picked),
        "limit": limit,
        **({"user_profile": profile} if scoped else {}),
    })


@router.get("/search")
def events_search(
    q: str | None = None,
    event_type: str | None = None,
    provider: str | None = None,
    origin_provider: str | None = None,
    destination_provider: str | None = None,
    source_provider: str | None = None,
    feature: str | None = None,
    pair_key: str | None = None,
    item_key: str | None = None,
    run_id: str | None = None,
    reason_code: str | None = None,
    status: str | None = None,
    category: str | None = None,
    since: int | None = None,
    until: int | None = None,
    visibility: str = Query("open"),
    order: str = Query("newest"),
    view: str = Query("groups"),
    domain: str = Query("sync"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if _admin_only_hidden(request) and _admin_only_domain_requested(domain):
        return _scope_denied()
    if str(view).lower() == "events":
        return _ok(_filter_event_payload(cfg, request, _search(
            q=q, event_type=event_type, provider=provider, origin_provider=origin_provider,
            destination_provider=destination_provider, source_provider=source_provider,
            feature=feature, pair_key=pair_key, run_id=run_id, reason_code=reason_code,
            since=since, until=until, visibility=visibility, order=order, domain=domain, limit=limit, offset=offset,
        )))
    return _ok(_filter_event_payload(cfg, request, _list_groups(
        q=q, status=status, category=category, event_type=event_type, provider=provider, origin_provider=origin_provider,
        destination_provider=destination_provider, source_provider=source_provider,
        feature=feature, pair_key=pair_key, item_key=item_key, run_id=run_id, reason_code=reason_code,
        since=since, until=until, visibility=visibility, order=order, domain=domain, limit=limit, offset=offset,
    )))


@router.get("/groups")
def events_groups(
    q: str | None = None,
    event_type: str | None = None,
    provider: str | None = None,
    origin_provider: str | None = None,
    destination_provider: str | None = None,
    source_provider: str | None = None,
    feature: str | None = None,
    pair_key: str | None = None,
    item_key: str | None = None,
    run_id: str | None = None,
    reason_code: str | None = None,
    status: str | None = None,
    category: str | None = None,
    since: int | None = None,
    until: int | None = None,
    visibility: str = Query("open"),
    order: str = Query("newest"),
    domain: str = Query("sync"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    activities: bool = False,
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if _admin_only_hidden(request) and _admin_only_domain_requested(domain):
        return _scope_denied()
    user = request_user(request)
    scoped = _default_overview_requested(request) or bool(user and not user.get("is_admin"))
    payload = _list_groups(
        q=q, status=status, category=category, event_type=event_type, provider=provider, origin_provider=origin_provider,
        destination_provider=destination_provider, source_provider=source_provider,
        feature=feature, pair_key=pair_key, item_key=item_key, run_id=run_id, reason_code=reason_code,
        since=since, until=until, visibility=visibility, order=order, domain=domain, limit=limit, offset=offset,
        activities=activities, row_filter=(lambda row: _event_row_allowed(cfg, request, row)) if scoped else None,
    )
    return _ok(payload if activities and domain == "scrobble" else _filter_event_payload(cfg, request, payload))


@router.get("/tree")
def events_tree(
    q: str | None = None,
    event_type: str | None = None,
    provider: str | None = None,
    origin_provider: str | None = None,
    destination_provider: str | None = None,
    source_provider: str | None = None,
    feature: str | None = None,
    pair_key: str | None = None,
    item_key: str | None = None,
    run_id: str | None = None,
    reason_code: str | None = None,
    status: str | None = None,
    category: str | None = None,
    since: int | None = None,
    until: int | None = None,
    visibility: str = Query("open"),
    order: str = Query("newest"),
    domain: str = Query("sync"),
    children: bool = Query(True),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if _admin_only_hidden(request) and _admin_only_domain_requested(domain):
        return _scope_denied()
    return _ok(_filter_event_payload(cfg, request, _list_tree(
        order=order, limit=limit, offset=offset, include_children=children, domain=domain,
        q=q, status=status, category=category, event_type=event_type, provider=provider, origin_provider=origin_provider,
        destination_provider=destination_provider, source_provider=source_provider,
        feature=feature, pair_key=pair_key, item_key=item_key, run_id=run_id, reason_code=reason_code,
        since=since, until=until, visibility=visibility,
    )))


@router.get("/groups/{group_id}")
def events_group_detail(
    group_id: int,
    run_items_limit: int = Query(100, ge=1, le=500),
    run_items_offset: int = Query(0, ge=0),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if not _event_row_allowed(cfg, request, _get_group(group_id)):
        return _scope_denied()
    row_filter = _scoped_row_filter(cfg, request) if _rows_scoped(request) else None
    res = _build_group_context(group_id, run_items_limit=run_items_limit, run_items_offset=run_items_offset, run_items_filter=row_filter)
    out = _scope_context(cfg, request, _filter_event_payload(cfg, request, res))
    if row_filter and "run_items_total" in res:
        out["run_items_total"] = res["run_items_total"]
    return _ok(out, status_code=200 if res.get("ok") else 404)


@router.get("/groups/{group_id}/run-items")
def events_group_run_items(
    group_id: int,
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    group = _get_group(group_id)
    if not group:
        return _ok({"ok": False}, status_code=404)
    if not _event_row_allowed(cfg, request, group):
        return _scope_denied()
    if str(group.get("operation") or "") != "run":
        return _ok({"ok": True, "items": [], "total": 0, "limit": limit, "offset": offset})
    events = _group_events(group_id, order="asc", limit=500, offset=0).get("items") or []
    run_id = next((e.get("run_id") for e in events if e.get("run_id")), None)
    row_filter = _scoped_row_filter(cfg, request) if _rows_scoped(request) else None
    res = _run_problem_items(run_id, group.get("first_event_at"), group.get("last_event_at"), limit=limit, offset=offset, row_filter=row_filter)
    out = _filter_event_payload(cfg, request, {
        "ok": True,
        "items": res.get("items") or [],
        "total": res.get("total") or 0,
        "limit": res.get("limit") or limit,
        "offset": res.get("offset") or offset,
    })
    if row_filter:
        out["total"] = int(res.get("total") or 0)
    return _ok(out)


@router.get("/groups/{group_id}/events")
def events_group_events(
    group_id: int,
    order: str = Query("asc"),
    limit: int = Query(500, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if not _event_row_allowed(cfg, request, _get_group(group_id)):
        return _scope_denied()
    return _ok(_filter_event_payload(cfg, request, _group_events(group_id, order=order, limit=limit, offset=offset)))


@router.post("/groups/{group_id}/acknowledge")
def events_group_acknowledge(group_id: int, payload: dict[str, Any] | None = Body(None), request: Request = cast(Request, None)) -> JSONResponse:
    if not _event_row_allowed(load_config() or {}, request, _get_group(group_id)):
        return _scope_denied()
    by = str((payload or {}).get("by") or "").strip() or None
    result = _acknowledge_group(group_id, by=by)
    if result.get("ok"):
        _set_run_issues_reviewed(group_id, True)
        _set_items_reviewed([group_id], True)
    return _ok(result)


@router.post("/groups/{group_id}/unacknowledge")
def events_group_unacknowledge(group_id: int, request: Request = cast(Request, None)) -> JSONResponse:
    if not _event_row_allowed(load_config() or {}, request, _get_group(group_id)):
        return _scope_denied()
    result = _unacknowledge_group(group_id)
    if result.get("ok"):
        _set_run_issues_reviewed(group_id, False)
        _set_items_reviewed([group_id], False)
    return _ok(result)


def _group_run_id(group: dict[str, Any] | None) -> str:
    if not group or str(group.get("operation") or "") != "run":
        return ""
    events = _group_events(group.get("id"), order="asc", limit=500, offset=0).get("items") or []
    return str(next((e.get("run_id") for e in events if e.get("run_id")), "") or "")


@router.get("/groups/{group_id}/run-issues")
def events_group_run_issues(group_id: int, request: Request = cast(Request, None)) -> JSONResponse:
    from cw_platform.review_store import ReviewedIssueStore
    group = _get_group(group_id)
    if not group:
        return _ok({"ok": False}, status_code=404)
    if not _event_row_allowed(load_config() or {}, request, group):
        return _scope_denied()
    return _ok({"ok": True, **ReviewedIssueStore().run_issues(_group_run_id(group))})


def _set_run_issues_reviewed(group_id: int, reviewed: bool) -> None:
    from cw_platform.review_store import ReviewedIssueStore
    run_id = _group_run_id(_get_group(group_id))
    if not run_id:
        return
    try:
        if reviewed:
            ReviewedIssueStore().review_run(run_id)
        else:
            ReviewedIssueStore().unreview_run(run_id)
    except Exception:
        _LOG.exception("run issue review update failed")


def _set_items_reviewed(group_ids: list[int], reviewed: bool) -> None:
    from cw_platform.event_archive.groups import group_problem_items
    from cw_platform.orchestrator._reviewed import issue_title, item_signature
    from cw_platform.review_store import ReviewedIssueStore
    try:
        rows = [{"signature": item_signature(row["feature"], row["destination_provider"], row["destination_instance"], row["item_key"]),
                 "title": issue_title(row, str(row["item_key"])), "reason": str(row.get("reason_code") or "unresolved"),
                 "source": f"group:{row['group_id']}"}
                for row in group_problem_items(group_ids)]
        if reviewed:
            ReviewedIssueStore().review_items(rows)
        else:
            ReviewedIssueStore().unreview_items(row["signature"] for row in rows)
    except Exception:
        _LOG.exception("item review update failed")


def _with_reviewed_items(result: dict[str, Any], reviewed: bool) -> dict[str, Any]:
    group_ids = result.pop("group_ids", None) or []
    if result.get("ok") and group_ids:
        _set_items_reviewed(group_ids, reviewed)
    return result


_TITLE_DOMAINS = ("sync", "scrobble")


def _title_scoped(request: Request | None) -> bool:
    user = request_user(request)
    return _default_overview_requested(request) or bool(user and not user.get("is_admin"))


def _title_visible(cfg: dict[str, Any], request: Request | None, item: dict[str, Any]) -> dict[str, Any] | None:
    if not _title_scoped(request):
        return item
    allowed = [d for d in item.get("destinations") or [] if _event_row_allowed(cfg, request, _titles._route(item, d))]
    base = {"domain": item.get("domain"), "source_provider": item.get("source_provider"), "source_instance": item.get("source_instance")}
    if not allowed and (item.get("destinations") or not _event_row_allowed(cfg, request, base)):
        return None
    return {**item, "destinations": allowed}


@router.get("/titles")
def events_titles(
    domain: str = Query("sync"),
    q: str | None = Query(None, max_length=200),
    outcome: str | None = Query(None, max_length=20),
    review: str | None = Query(None, max_length=20),
    attention: bool = False,
    source: str | None = Query(None, max_length=40),
    destination: str | None = Query(None, max_length=40),
    what: str | None = Query(None, max_length=20),
    run_id: str | None = Query(None, max_length=120),
    pair: str | None = Query(None, max_length=300),
    since: int | None = None,
    until: int | None = None,
    order: str = Query("newest"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    user_profile: str = Query("", max_length=120),
    request: Request = cast(Request, None),
) -> JSONResponse:
    dom = str(domain or "sync").strip().lower()
    if dom not in _TITLE_DOMAINS:
        return _ok({"ok": False, "error": "bad_domain"}, status_code=400)
    cfg = load_config() or {}
    requested = user_profile.strip()
    profile = _effective_profile_from_request(request, requested) if requested and requested.lower() != "all" else ""
    profile_filter = _profile_filter(cfg, profile) if profile else {}
    if profile and not profile_filter:
        return _ok({"ok": True, "items": [], "total": 0, "attention_total": 0, "limit": limit, "offset": offset, "preparing": False})
    scoped = _title_scoped(request)
    row_filter = (
        lambda row: (not scoped or _event_row_allowed(cfg, request, row))
        and (not profile_filter or _row_matches_profile_filter(row, profile_filter))
    ) if scoped or profile_filter else None
    payload = _titles.list_titles(
        domain=dom, q=q, outcome=outcome, review=review, attention=attention, source=source,
        destination=destination, what=what, run_id=run_id, pair=pair, since=since, until=until, order=order,
        limit=limit, offset=offset, row_filter=row_filter,
    )
    if profile_filter:
        for item in payload.get("items") or []:
            item["destinations"] = [
                dest for dest in item.get("destinations") or []
                if _row_matches_profile_filter({"provider": dest.get("provider"), "instance": dest.get("instance")}, profile_filter)
            ]
    return _ok({"ok": True, **payload})


@router.post("/titles/acknowledge")
def events_titles_acknowledge_all(payload: dict[str, Any] | None = Body(None), request: Request = cast(Request, None)) -> JSONResponse:
    body = payload if isinstance(payload, dict) else {}
    dom = str(body.get("domain") or "sync").strip().lower()
    if dom not in _TITLE_DOMAINS or body.get("confirm") is not True:
        return _ok({"ok": False, "error": "bad_request"}, status_code=400)

    def text(key: str, limit: int = 200) -> str | None:
        value = body.get(key)
        return str(value).strip()[:limit] or None if value not in (None, "") else None

    def number(key: str) -> int | None:
        try:
            return int(body[key]) if body.get(key) not in (None, "") else None
        except (TypeError, ValueError):
            return None

    cfg = load_config() or {}
    row_filter = (lambda row: _event_row_allowed(cfg, request, row)) if _title_scoped(request) else None
    return _ok(_with_reviewed_items(_titles.acknowledge_matching(
        domain=dom, q=text("q"), outcome=text("outcome", 20), source=text("source", 40), destination=text("destination", 40),
        what=text("what", 20), run_id=text("run_id", 120), since=number("since"), until=number("until"),
        by=text("by", 80), row_filter=row_filter,
    ), True))


@router.get("/titles/{title_id}")
def events_title_detail(title_id: int, request: Request = cast(Request, None)) -> JSONResponse:
    cfg = load_config() or {}
    item = _titles.get_title(title_id)
    visible = _title_visible(cfg, request, item) if item else None
    if not visible:
        return _ok({"ok": False, "found": False}, status_code=404)
    related = [r for r in (_title_visible(cfg, request, row) for row in visible.get("related") or []) if r]
    return _ok({"ok": True, "item": {**visible, "related": related}})


def _title_ack(title_id: int, request: Request | None, *, undo: bool, by: str | None = None) -> JSONResponse:
    cfg = load_config() or {}
    item = _titles.get_title(title_id, related_limit=1)
    visible = _title_visible(cfg, request, item) if item else None
    if not visible:
        return _scope_denied()
    return _ok(_with_reviewed_items(_titles.acknowledge(title_id, by=by, undo=undo, destinations=visible.get("destinations") or []), not undo))


@router.post("/titles/{title_id}/acknowledge")
def events_title_acknowledge(title_id: int, payload: dict[str, Any] | None = Body(None), request: Request = cast(Request, None)) -> JSONResponse:
    by = str((payload or {}).get("by") or "").strip()[:80] or None
    return _title_ack(title_id, request, undo=False, by=by)


@router.post("/titles/{title_id}/unacknowledge")
def events_title_unacknowledge(title_id: int, request: Request = cast(Request, None)) -> JSONResponse:
    return _title_ack(title_id, request, undo=True)


@router.post("/correlate")
def events_correlate(payload: dict[str, Any] | None = Body(None), request: Request = cast(Request, None)) -> JSONResponse:
    if _managed_request(request):
        return _scope_denied()
    return _ok(_correlate(reset=bool((payload or {}).get("reset"))))


@router.get("/item/{item_key:path}")
def events_item(
    item_key: str,
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    visibility: str = Query("all"),
    request: Request = cast(Request, None),
) -> JSONResponse:
    return _ok(_filter_event_payload(load_config() or {}, request, _by_item(item_key, limit=limit, offset=offset, visibility=visibility)))


@router.get("/run/{run_id}")
def events_run(
    run_id: str,
    limit: int = Query(500, ge=1, le=500),
    offset: int = Query(0, ge=0),
    visibility: str = Query("all"),
    request: Request = cast(Request, None),
) -> JSONResponse:
    return _ok(_filter_event_payload(load_config() or {}, request, _by_run(run_id, limit=limit, offset=offset, visibility=visibility)))


@router.post("/{event_id}/acknowledge")
def events_acknowledge(event_id: int, payload: dict[str, Any] | None = Body(None), request: Request = cast(Request, None)) -> JSONResponse:
    if _managed_request(request):
        return _scope_denied()
    by = str((payload or {}).get("by") or "").strip() or None
    return _ok(_acknowledge(event_id, by=by))


@router.post("/{event_id}/unacknowledge")
def events_unacknowledge(event_id: int, request: Request = cast(Request, None)) -> JSONResponse:
    if _managed_request(request):
        return _scope_denied()
    return _ok(_unacknowledge(event_id))


@router.get("/context")
def events_context(
    event_id: int | None = None,
    item_key: str | None = None,
    provider: str | None = None,
    feature: str | None = None,
    pair_key: str | None = None,
    run_id: str | None = None,
    source_provider: str | None = None,
    destination_provider: str | None = None,
    origin_provider: str | None = None,
    request: Request = cast(Request, None),
) -> JSONResponse:
    cfg = load_config() or {}
    if _managed_request(request):
        if event_id is None:
            return _scope_denied()
        res = _build_context(event_id=event_id)
    else:
        res = _build_context(
            event_id=event_id, item_key=item_key, provider=provider, feature=feature,
            pair_key=pair_key, run_id=run_id, source_provider=source_provider,
            destination_provider=destination_provider, origin_provider=origin_provider,
        )
    if event_id not in (None, "") and not _event_row_allowed(cfg, request, res.get("event")):
        return _scope_denied()
    return _ok(_scope_context(cfg, request, _filter_event_payload(cfg, request, res)))


@router.post("/import")
def events_import(request: Request = cast(Request, None)) -> JSONResponse:
    if _managed_request(request):
        return _scope_denied()
    return _ok(_import_all())


@router.post("/clear")
def events_clear(payload: dict[str, Any] | None = Body(None), request: Request = cast(Request, None)) -> JSONResponse:
    if _managed_request(request):
        return _scope_denied()
    if not bool((payload or {}).get("confirm")):
        return _ok({"ok": False, "error": "confirmation_required", "confirm": False}, status_code=400)
    domain = str((payload or {}).get("domain") or "").strip().lower()
    result = _purge_events(domain)
    if not result.get("ok"):
        if result.get("available") is False:
            return _ok(result)
        _LOG.error("events clear failed: %s", result.get("error"))
        return _ok({"ok": False, "error": "internal_error"}, status_code=500)
    return _ok(result)
