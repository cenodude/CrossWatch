# /api/downloadsAPI.py
# CrossWatch - Downloads page across all connected servers
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
import sqlite3
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any, cast

from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import JSONResponse

from _logging import log
from cw_platform import config_base
from cw_platform.access_policy import signed_in_user
from cw_platform.config_base import load_config
from cw_platform.local_db import request_library, request_notes
from cw_platform.modules_registry import REQUEST_SERVERS
from cw_platform.provider_instances import list_user_profiles, normalize_instance_id, normalize_overview_scope
from services.request_servers import asks, autopilot, catalog, events, library, marks, removal, service, watchlist
from services.request_servers.base import FAILED, NOT_SEARCHED, RequestServerError, Result, as_int, as_rows
from services.request_servers.personal import Viewer

router = APIRouter(prefix="/api/requests/center", tags=["downloads"])
NO_STORE = {"Cache-Control": "no-store"}
ACTIONS = ("retry", "remove", "cancel", "now", "search", "episodes")
MAX_ACTIONS = 100
MAX_DAYS = 45
ARRIVALS = 60
PAGE = 50
SHELF = 60
MAX_SHELF = 500
NEXT_SHOWS = 12
NEXT_EPISODES = 5
LOG_ROWS = 60
NOTE = 400
ORDERS = ("newest", "oldest", "title", "waiting")


def _reply(body: Mapping[str, Any], status: int = 200) -> JSONResponse:
    return JSONResponse(dict(body), status_code=status, headers=NO_STORE)


def _failed(code: str, status: int = 400) -> JSONResponse:
    return _reply({"ok": False, "error": code}, status)


def _is_admin(request: Request) -> bool:
    return service.is_admin(signed_in_user(request))


def _server(cfg: Mapping[str, Any], value: Any) -> service.Server | None:
    kind, _, instance = str(value or "").partition(":")
    return service.get_server(cfg, kind, normalize_instance_id(instance or "default"))


def _read(request: Request, server: str, feature: str, run: Callable[[dict[str, Any], Any], Mapping[str, Any]]) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg = load_config() or {}
    found = _server(cfg, server)
    if found is None:
        return _failed("not_configured", 404)
    client = found.client()
    if feature not in client.features:
        return _failed("not_supported")
    try:
        return _reply({"ok": True, **run(cfg, client)})
    except RequestServerError as exc:
        return _failed(exc.code, 200)


def _media_type(kind: str) -> str:
    return next((media for media, kinds in service.MEDIA_KINDS.items() if kind in kinds), "")


@router.get("/servers")
def api_downloads_servers(request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg = load_config() or {}
    library.refresh(cfg, None)
    return _reply({
        "ok": True,
        "servers": [
            {
                "id": f"{server.kind.upper()}:{server.instance}", "kind": server.kind, "name": REQUEST_SERVERS[server.kind], "label": server.label,
                "media_type": _media_type(server.kind), "features": list(server.client().features), "setup_needed": service.setup_needed(server.block),
            }
            for server in service.list_servers(cfg)
        ],
        "profiles": [{"id": str(row.get("id") or ""), "label": str(row.get("label") or "")} for row in list_user_profiles(cfg)],
    })


@router.get("/queue")
def api_downloads_queue(server: str = Query(..., max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    def run(cfg: dict[str, Any], client: Any) -> dict[str, Any]:
        data, found = client.queue(), _server(cfg, server)
        people = asks.names(cfg, found) if found is not None and data["transfers"] else {}
        for row in data["transfers"] if people else []:
            media = row["media"]
            row["asked_by"] = next((people[key] for name in ("tmdb", "tvdb") if (key := (media["type"], name, media[name])) in people), [])
        return data

    return _read(request, server, "queue", run)


@router.get("/state")
def api_downloads_state(server: str = Query(..., max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    def run(cfg: dict[str, Any], client: Any) -> dict[str, Any]:
        return {"health": _notes(cast(service.Server, _server(cfg, server)), client.health()), "storage": client.storage() if "storage" in client.features else []}

    return _read(request, server, "health", run)


def _notes(server: service.Server, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    try:
        hidden = request_notes.hidden(config_base.CONFIG, (server.kind, server.instance), {row["text"] for row in rows})
    except (sqlite3.Error, RuntimeError):
        hidden = set()
    return [{**row, "hidden": row["text"] in hidden} for row in rows]


@router.post("/notes")
def api_downloads_notes(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    server, text = _server(load_config() or {}, payload.get("server")), str(payload.get("text") or "")
    if server is None:
        return _failed("not_configured", 404)
    if not text or len(text) > NOTE:
        return _failed("item_required")
    change = request_notes.hide if payload.get("hidden") is True else request_notes.show
    try:
        change(config_base.CONFIG, (server.kind, server.instance), text)
    except (sqlite3.Error, RuntimeError):
        return _failed("not_saved", 200)
    return _reply({"ok": True})


@router.get("/arrivals")
def api_downloads_arrivals(server: str = Query(..., max_length=80), profile: str = Query("", max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    def run(cfg: dict[str, Any], client: Any) -> dict[str, Any]:
        rows, viewer = client.arrivals(ARRIVALS), Viewer(cfg, normalize_overview_scope(profile))
        return {"arrivals": [{**row, "watched": viewer.watched(row["media"])} for row in rows]}

    return _read(request, server, "arrivals", run)


@router.get("/upcoming")
def api_downloads_upcoming(
    server: str = Query(..., max_length=80), start: str = Query(..., max_length=10), end: str = Query(..., max_length=10), request: Request = cast(Request, None),
) -> JSONResponse:
    try:
        first, last = date.fromisoformat(start), date.fromisoformat(end)
    except ValueError:
        return _failed("wrong_period")
    if not 0 <= (last - first).days <= MAX_DAYS or not 1900 <= first.year <= 9000:
        return _failed("wrong_period")
    return _read(request, server, "upcoming", lambda _cfg, client: {"upcoming": client.upcoming(first, last)})


@router.get("/missing")
def api_downloads_missing(
    server: str = Query(..., max_length=80), page: int = Query(1, ge=1, le=100000), upgrades: bool = Query(False),
    order: str = Query("newest", max_length=20), profile: str = Query("", max_length=80), request: Request = cast(Request, None),
) -> JSONResponse:
    def run(cfg: dict[str, Any], client: Any) -> dict[str, Any]:
        data, viewer = client.missing(page, PAGE, upgrades=upgrades, order=order if order in ORDERS else ORDERS[0]), Viewer(cfg, normalize_overview_scope(profile))
        return {**data, "page": page, "page_size": PAGE, "items": [{**row, "why": viewer.why(row["media"])} for row in data["items"]]}

    return _read(request, server, "upgrades" if upgrades else "missing", run)


@router.get("/search")
def api_downloads_search(
    server: str = Query(..., max_length=80), commands: str = Query(..., max_length=1200), items: str = Query(..., max_length=2400),
    since: str = Query("", max_length=40), whole: bool = Query(False), request: Request = cast(Request, None),
) -> JSONResponse:
    return _read(request, server, "missing", lambda cfg, _client: events.followed(cast(service.Server, _server(cfg, server)), commands, items, since, whole=whole))


@router.get("/activity")
def api_downloads_activity(server: str = Query(..., max_length=80), page: int = Query(1, ge=1, le=100000), request: Request = cast(Request, None)) -> JSONResponse:
    return _read(request, server, "activity", lambda _cfg, client: {**client.activity(page, PAGE), "page": page, "page_size": PAGE})


@router.get("/next")
def api_downloads_next(profile: str = Query("", max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg = load_config() or {}
    gaps, unread = autopilot.upcoming_gaps(cfg, Viewer(cfg, normalize_overview_scope(profile)), NEXT_EPISODES, NEXT_SHOWS)
    return _reply({
        "ok": True, "unread": unread,
        "shows": [
            {
                "server": f"{gap['server'].kind.upper()}:{gap['server'].instance}", "label": gap["server"].label, "episodes": gap["episodes"],
                "media": {key: gap["show"][key] for key in ("type", "tmdb", "tvdb", "title", "year", "season", "episode")},
            }
            for gap in gaps
        ],
    })


def _action(client: Any, op: str, ids: list[int]) -> Result:
    if op == "retry":
        return client.settle(ids[0], again=True, block=True)
    if op == "remove":
        return client.settle(ids[0], again=False, block=True)
    if op == "cancel":
        return client.settle(ids[0], again=False, block=False)
    if op == "now":
        return client.grab_now(ids[0])
    if op == "search":
        return client.find_items(ids)
    if op == "episodes" and hasattr(client, "monitor_episodes"):
        return client.monitor_episodes(ids)
    return Result(FAILED, reason="wrong_action")


@router.post("/act")
def api_downloads_act(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg, op = load_config() or {}, str(payload.get("op") or "")
    if op not in ACTIONS:
        return _failed("wrong_action")
    wanted: dict[str, list[int]] = {}
    for row in as_rows(payload.get("items"))[:MAX_ACTIONS]:
        number, name = as_int(row.get("id")), str(row.get("server") or "")
        if number > 0 and number not in wanted.setdefault(name, []):
            wanted[name].append(number)
    if not any(wanted.values()):
        return _failed("item_required")
    single = op in ("retry", "remove", "cancel", "now")

    def send(name: str) -> list[dict[str, Any]]:
        server, ids = _server(cfg, name), wanted[name]
        batches = [[number] for number in ids] if single else [ids]
        if server is None:
            return [{"server": name, "ids": ids, "ok": False, "reason": "not_configured"}]
        client, out = server.client(), []
        for batch in batches:
            result = _action(client, op, batch)
            if op in ("episodes", "search", "retry"):
                events.asked_parts(cfg, signed_in_user(request), server, result, op=events.REPLACE if op == "retry" else events.REQUEST)
            ok = result.outcome != FAILED
            log(f"Downloads page: {op} {len(batch)}{f', {result.reason}' if result.reason else ''} ({server.instance})", level="INFO" if ok else "WARN", module=server.kind.upper())
            out.append({"server": name, "ids": batch, "ok": ok, "reason": result.reason, "message": result.message, "searching": result.searching, "search": result.search.as_dict() if result.search else None})
            if result.reason == NOT_SEARCHED or result.reason in service.STOP_AT_ONCE:
                break
        return out

    names = [name for name, ids in wanted.items() if ids]
    with ThreadPoolExecutor(max_workers=min(6, len(names)), thread_name_prefix="cw-downloads") as pool:
        rows = [row for task in [pool.submit(contextvars.copy_context().run, send, name) for name in names] for row in task.result()]
    done = sum(len(row["ids"]) for row in rows if row["ok"])
    return _reply({"ok": all(row["ok"] for row in rows) and done == sum(map(len, wanted.values())), "done": done, "results": rows})


def _shelf_query(request: Request) -> dict[str, str]:
    return {name: request.query_params.get(name, "")[:200] for name in ("q", "type", "server", "quality", "tag", *catalog.PLAIN)}


@router.get("/library")
def api_downloads_library(
    request: Request, profile: str = Query("", max_length=80), order: str = Query("title", max_length=20), down: bool = Query(False),
    offset: int = Query(0, ge=0, le=10_000_000), limit: int = Query(SHELF, ge=1, le=MAX_SHELF), wait: bool = Query(False), force: bool = Query(False),
) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg, person = load_config() or {}, normalize_overview_scope(profile)
    try:
        if not offset:
            library.refresh(cfg, None, force=force, view=True)
            if not wait:
                marks.refresh(cfg, person)
        shelf = catalog.Shelf(cfg, person)
        body = {"ok": True, "offset": offset, **shelf.page(_shelf_query(request), order, down, offset, limit)}
        if not offset:
            body.update(servers=library.overview(cfg, None), choices=shelf.choices(), reading=marks.reading(person), personal=marks.ready(person), filters=request_library.filters(config_base.CONFIG))
        return _reply(body)
    except sqlite3.Error:
        return _failed("not_saved", 200)


@router.get("/library/ids")
def api_downloads_library_ids(request: Request, profile: str = Query("", max_length=80)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    try:
        return _reply({"ok": True, "ids": catalog.Shelf(load_config() or {}, normalize_overview_scope(profile)).ids(_shelf_query(request))})
    except sqlite3.Error:
        return _failed("not_saved", 200)


def _removed(server: service.Server, op: str, value: Any, ids: list[int], person: str) -> dict[str, Any]:
    chosen = value if isinstance(value, dict) else {}
    out = removal.titles(server, op, ids, files=chosen.get("files") is True, block=chosen.get("block") is True, person=person)
    reason = out.error.reason if out.error else ""
    log(f"Downloads library: {op}{' with files' if op == 'remove' and chosen.get('files') is True else ''} {len(out.done)} of {len(ids)}{f', {reason}' if reason else ''} ({server.instance})", level="WARN" if reason else "INFO", module=server.kind.upper())
    return {"ok": not reason, "error": reason, "message": out.error.message if out.error else "", "undo": [], "search": None, "done": len(out.done), "skipped": out.skipped, "size": out.size, "stopped": out.stopped}


@router.post("/library/size")
def api_downloads_library_size(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg, raw = load_config() or {}, payload.get("ids")
    wanted = {name: [number for one in ids if (number := as_int(one)) > 0] for name, ids in raw.items() if isinstance(ids, list)} if isinstance(raw, dict) else {}
    try:
        rows = [request_library.weight(config_base.CONFIG, library.place_of(server), ids) for name, ids in wanted.items() if (server := _server(cfg, name)) is not None]
    except sqlite3.Error:
        return _failed("not_saved", 200)
    return _reply({"ok": True, "held": sum(row[0] for row in rows), "size": sum(row[1] for row in rows)})


@router.post("/library/act")
def api_downloads_library_act(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg, op, value, name = load_config() or {}, str(payload.get("op") or ""), payload.get("value"), str(payload.get("server") or "")
    raw = payload.get("ids")
    ids = list(dict.fromkeys(number for one in raw if (number := as_int(one)) > 0)) if isinstance(raw, list) else []
    if op not in (*catalog.OPS, *removal.OPS):
        return _failed("wrong_action")
    if not ids or len(ids) > (removal.AT_ONCE if op in removal.OPS else MAX_ACTIONS):
        return _failed("item_required")
    server = _server(cfg, name)
    if server is None:
        return _failed("not_configured", 404)
    if op in removal.OPS:
        return _reply(_removed(server, op, value, ids, events.person(cfg, signed_in_user(request))))
    result, undo = catalog.change(server, op, value, ids)
    if op == "search":
        events.asked_parts(cfg, signed_in_user(request), server, result)
    ok = result.outcome != FAILED
    log(f"Downloads library: {op} {len(ids)}{f', {result.reason}' if result.reason else ''} ({server.instance})", level="INFO" if ok else "WARN", module=server.kind.upper())
    return _reply({"ok": ok, "error": result.reason, "message": result.message, "undo": undo, "search": result.search.as_dict() if result.search else None})


@router.post("/library/filters")
def api_downloads_library_filters(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    name, query = str(payload.get("name") or "").strip()[:catalog.NAME], str(payload.get("query") or "")
    try:
        if as_int(payload.get("remove")):
            request_library.delete_filter(config_base.CONFIG, as_int(payload.get("remove")))
        elif not name or not query or len(query) > catalog.QUERY:
            return _failed("item_required")
        elif not request_library.save_filter(config_base.CONFIG, name, query):
            return _failed("too_many")
        return _reply({"ok": True, "filters": request_library.filters(config_base.CONFIG)})
    except sqlite3.Error:
        return _failed("not_saved", 200)


def _rules(cfg: Mapping[str, Any]) -> dict[str, Any]:
    chosen = autopilot.settings(cfg)
    return {
        "ok": True, "settings": chosen, "limits": autopilot.LIMITS, "running": autopilot.running(), "log": autopilot.journal(LOG_ROWS, service.list_servers(cfg)),
        "watchlist": {**watchlist.overview(cfg, chosen["watchlist"]), "waiting": watchlist.waiting(cfg, chosen["watchlist"]), "per_day": autopilot.PER_DAY["watchlist"]},
    }


@router.get("/autopilot")
def api_downloads_autopilot(request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    return _reply(_rules(load_config() or {}))


@router.post("/autopilot")
def api_downloads_autopilot_save(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    if not _is_admin(request):
        return _failed("admin_required", 403)
    cfg = load_config() or {}
    profile = str(payload.get("profile") or "")
    if profile and profile not in {str(row.get("id") or "") for row in list_user_profiles(cfg)}:
        return _failed("wrong_profile")
    autopilot.save(payload)
    return _reply(_rules(load_config() or {}))


@router.post("/autopilot/preview")
def api_downloads_autopilot_preview(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    rule, cfg = str(payload.get("rule") or ""), load_config() or {}
    if not _is_admin(request):
        return _failed("admin_required", 403)
    if rule not in autopilot.RULES:
        return _failed("wrong_rule")
    return _reply({"ok": True, **autopilot.preview(cfg, rule, autopilot.settings(cfg))})


@router.post("/autopilot/run")
def api_downloads_autopilot_run(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    rule, cfg = str(payload.get("rule") or ""), load_config() or {}
    if not _is_admin(request):
        return _failed("admin_required", 403)
    if rule not in autopilot.RULES or not autopilot.settings(cfg)[rule]["enabled"]:
        return _failed("wrong_rule")
    if not autopilot.start(cfg, rule, at_once=True):
        return _failed("busy", 409)
    return _reply({"ok": True})


@router.post("/autopilot/waiting")
def api_downloads_autopilot_waiting(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    op, cfg = str(payload.get("op") or ""), load_config() or {}
    if not _is_admin(request):
        return _failed("admin_required", 403)
    if op not in ("download", "skip"):
        return _failed("wrong_action")
    chosen = autopilot.settings(cfg)["watchlist"]
    media = watchlist.answer(cfg, chosen, op == "download", str(payload.get("account") or ""), str(payload.get("item") or ""))
    done = media["count"] if media else 0
    if media:
        events.record(events.APPROVE if op == "download" else events.SKIP, "watchlist", media, people=[events.person(cfg, signed_in_user(request))])
    log(f"Autopilot (watchlist): {done} waiting {'approved' if op == 'download' else 'skipped'}", level="INFO", module="DOWNLOADS")
    if done and op == "download":
        autopilot.wake("watchlist")
        autopilot.start(cfg, "watchlist")
    return _reply({**_rules(cfg), "done": done})


__all__ = ["router"]
