# /api/downloadsAPI.py
# CrossWatch - Downloads page across all connected servers
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any, cast

from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import JSONResponse

from _logging import log
from cw_platform.access_policy import signed_in_user
from cw_platform.config_base import load_config
from cw_platform.modules_registry import REQUEST_SERVERS
from cw_platform.provider_instances import list_user_profiles, normalize_instance_id, normalize_overview_scope
from services.request_servers import asks, autopilot, library, service
from services.request_servers.base import FAILED, RequestServerError, Result, as_int, as_rows
from services.request_servers.personal import Viewer

router = APIRouter(prefix="/api/requests/center", tags=["downloads"])
NO_STORE = {"Cache-Control": "no-store"}
MAX_ACTIONS = 100
MAX_DAYS = 45
ARRIVALS = 60
PAGE = 50
NEXT_SHOWS = 12
NEXT_EPISODES = 5
LOG_ROWS = 60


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
    def run(_cfg: dict[str, Any], client: Any) -> dict[str, Any]:
        return {"health": client.health(), "storage": client.storage() if "storage" in client.features else []}

    return _read(request, server, "health", run)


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
    profile: str = Query("", max_length=80), request: Request = cast(Request, None),
) -> JSONResponse:
    def run(cfg: dict[str, Any], client: Any) -> dict[str, Any]:
        data, viewer = client.missing(page, PAGE, upgrades=upgrades), Viewer(cfg, normalize_overview_scope(profile))
        return {**data, "page": page, "page_size": PAGE, "items": [{**row, "why": viewer.why(row["media"])} for row in data["items"]]}

    return _read(request, server, "upgrades" if upgrades else "missing", run)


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
            ok = result.outcome != FAILED
            log(f"Downloads page: {op} {len(batch)}{f', {result.reason}' if result.reason else ''} ({server.instance})", level="INFO" if ok else "WARN", module=server.kind.upper())
            out.append({"server": name, "ids": batch, "ok": ok, "reason": result.reason, "message": result.message, "searching": result.searching})
            if result.reason in service.STOP_AT_ONCE:
                break
        return out

    names = [name for name, ids in wanted.items() if ids]
    with ThreadPoolExecutor(max_workers=min(6, len(names)), thread_name_prefix="cw-downloads") as pool:
        rows = [row for task in [pool.submit(contextvars.copy_context().run, send, name) for name in names] for row in task.result()]
    done = sum(len(row["ids"]) for row in rows if row["ok"])
    return _reply({"ok": all(row["ok"] for row in rows) and done == sum(map(len, wanted.values())), "done": done, "results": rows})


def _rules(cfg: Mapping[str, Any]) -> dict[str, Any]:
    return {"ok": True, "settings": autopilot.settings(cfg), "limits": autopilot.LIMITS, "running": autopilot.running(), "log": autopilot.journal(LOG_ROWS, service.list_servers(cfg))}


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


__all__ = ["router"]
