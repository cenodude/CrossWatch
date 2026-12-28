# /api/requestsAPI.py
# CrossWatch - Download status and requests for titles and calendar episodes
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
from cw_platform.access_policy import request_user
from cw_platform.config_base import load_config
from cw_platform.provider_instances import normalize_instance_id
from services import action_jobs
from services.request_servers import asks, dropped, events, library, removal, service
from services.request_servers.base import FAILED, MAX_ID, NOT_REQUESTED, Choices, RequestServerError, Result, Title, as_int, as_rows

router = APIRouter(prefix="/api/requests", tags=["requests"])
NO_STORE = {"Cache-Control": "no-store"}
MAX_SERVERS = 20
MAX_NAME = 80
WORKERS = 6
MAX_DAYS = 45
MAX_EPISODES = 50
MAX_TITLES = 1000


def _reply(body: Mapping[str, Any], status: int = 200) -> JSONResponse:
    return JSONResponse(dict(body), status_code=status, headers=NO_STORE)


def _failed(code: str, status: int = 400) -> JSONResponse:
    return _reply({"ok": False, "error": code}, status)


def _each(run: Callable[[Any], Any], rows: list[Any]) -> list[Any]:
    if len(rows) < 2:
        return [run(row) for row in rows]
    with ThreadPoolExecutor(max_workers=min(WORKERS, len(rows)), thread_name_prefix="cw-requests") as pool:
        return [task.result() for task in [pool.submit(contextvars.copy_context().run, run, row) for row in rows]]


def _media_type(value: Any) -> str:
    kind = str(value or "").strip().lower()
    return kind if kind in service.MEDIA_KINDS else ""


def _server_id(value: Any) -> tuple[str, str]:
    kind, _, instance = "".join(char for char in str(value or "")[:MAX_NAME] if char.isprintable()).partition(":")
    return service.server_kind(kind), normalize_instance_id(instance or "default")


@router.get("/servers")
def api_requests_servers(request: Request = cast(Request, None)) -> JSONResponse:
    cfg, user = load_config() or {}, request_user(request)
    rows = [{**service.server_row(server), "media_type": kind} for kind in service.MEDIA_KINDS for server in service.servers_for(cfg, user, kind)]
    return _reply({"ok": True, "media_types": [kind for kind in service.MEDIA_KINDS if any(row["media_type"] == kind for row in rows)], "servers": rows})


@router.get("/library")
def api_requests_library(request: Request = cast(Request, None)) -> JSONResponse:
    cfg, user = load_config() or {}, request_user(request)
    library.refresh(cfg, user)
    return _reply({"ok": True, "servers": library.overview(cfg, user)})


@router.post("/library/refresh")
def api_requests_library_refresh(request: Request = cast(Request, None)) -> JSONResponse:
    cfg, user = load_config() or {}, request_user(request)
    library.refresh(cfg, user, force=True)
    return _reply({"ok": True, "servers": library.overview(cfg, user)})


def _download(row: Mapping[str, Any], admin: bool) -> dict[str, Any]:
    problem = row.get("problem") or {}
    shown = {key: row.get(key) for key in ("percent", "time_left", "episodes", "seasons", "episode")}
    return {**shown, "stuck": bool(problem), "problem": problem.get("text", "") if admin else "", **({"id": row.get("id"), "name": row.get("name"), "fix": problem.get("fix", "")} if admin else {})}


@router.get("/title")
def api_requests_title(
    media_type: str = Query(..., max_length=20),
    tmdb: int = Query(..., ge=1, le=MAX_ID),
    full: bool = Query(False),
    saved: bool = Query(False),
    request: Request = cast(Request, None),
) -> JSONResponse:
    kind = _media_type(media_type)
    if not kind:
        return _failed("wrong_media_type")
    cfg, user = load_config() or {}, request_user(request)
    servers = service.servers_for(cfg, user, kind)
    if not servers:
        return _reply({"ok": True, "servers": []})
    if saved:
        known: dict[str, Any] = {"type": kind, "tmdb": tmdb}
        library.attach(cfg, user, [known], absent=NOT_REQUESTED)
        return _reply({"ok": True, "saved": known.get("download", "")})
    title, admin = service.complete_title(Title(kind, tmdb=tmdb)), service.is_admin(user)

    def read(server: service.Server) -> dict[str, Any]:
        row = service.server_row(server)
        try:
            state = server.client().status(title, full=full)
        except RequestServerError as exc:
            return {**row, "state": "unavailable", "error": exc.code}
        library.remember(server, title, state)
        if state.get("downloads"):
            state["downloads"] = [_download(entry, admin) for entry in state["downloads"]]
        if admin and kind == "show" and state.get("monitored") is False and dropped.is_stopped(server, state.get("item_id")):
            state["dropped"] = True
        return {**row, **state}

    return _reply({"ok": True, "servers": _each(read, servers)})


@router.get("/calendar")
def api_requests_calendar(
    start: str = Query(..., max_length=10),
    end: str = Query(..., max_length=10),
    request: Request = cast(Request, None),
) -> JSONResponse:
    try:
        first, last = date.fromisoformat(start), date.fromisoformat(end)
    except ValueError:
        return _failed("wrong_period")
    if not 0 <= (last - first).days <= MAX_DAYS or not 1900 <= first.year <= 9000:
        return _failed("wrong_period")
    servers = service.servers_for(load_config() or {}, request_user(request), "show")

    def read(server: service.Server) -> tuple[list[dict[str, Any]], str]:
        try:
            return server.client().calendar(first, last), ""
        except RequestServerError as exc:
            return [], exc.code

    found = list(zip(servers, _each(read, servers), strict=True))
    return _reply({
        "ok": True,
        "servers": [{"server": f"{server.kind.upper()}:{server.instance}", "label": server.label, "error": error} for server, (_rows, error) in found],
        "episodes": service.calendar_rows([(server, rows) for server, (rows, _error) in found]),
    })


@router.get("/seasons")
def api_requests_seasons(
    server: str = Query(..., max_length=80),
    tmdb: int = Query(..., ge=1, le=MAX_ID),
    request: Request = cast(Request, None),
) -> JSONResponse:
    kind, instance = _server_id(server)
    try:
        rows = service.title_seasons(load_config() or {}, request_user(request), kind, instance, Title("show", tmdb=tmdb))
    except RequestServerError as exc:
        return _failed(exc.code, 200)
    return _reply({"ok": True, "seasons": rows})


@router.get("/episodes")
def api_requests_season_episodes(
    server: str = Query(..., max_length=80),
    tmdb: int = Query(..., ge=1, le=MAX_ID),
    season: int = Query(..., ge=0, le=100000),
    request: Request = cast(Request, None),
) -> JSONResponse:
    try:
        rows = service.season_episodes(load_config() or {}, request_user(request), *_server_id(server), Title("show", tmdb=tmdb), season)
    except RequestServerError as exc:
        return _failed(exc.code, 200)
    return _reply({"ok": True, "episodes": rows})


@router.get("/releases")
def api_requests_releases(
    server: str = Query(..., max_length=80),
    media_type: str = Query(..., max_length=20),
    tmdb: int = Query(..., ge=1, le=MAX_ID),
    season: int | None = Query(None, ge=0, le=100000),
    episode: int = Query(0, ge=0, le=MAX_ID),
    request: Request = cast(Request, None),
) -> JSONResponse:
    user, kind = request_user(request), _media_type(media_type)
    if not service.is_admin(user):
        return _failed("admin_required", 403)
    if not kind:
        return _failed("wrong_media_type")
    try:
        rows = service.title_releases(load_config() or {}, user, *_server_id(server), Title(kind, tmdb=tmdb), season, episode)
    except RequestServerError as exc:
        return _failed(exc.code, 200)
    return _reply({"ok": True, "releases": rows})


@router.get("/options")
def api_requests_options(server: str = Query(..., max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    if not service.is_admin(request_user(request)):
        return _failed("admin_required", 403)
    kind, instance = _server_id(server)
    found = service.get_server(load_config() or {}, kind, instance)
    if found is None:
        return _failed("not_configured", 404)
    try:
        options = found.client().options()
    except RequestServerError as exc:
        return _failed(exc.code, 200)
    block = found.block
    chosen = {
        "root_folder": str(block.get("root_folder") or ""),
        "quality_profile_id": as_int(block.get("quality_profile_id")),
        "tags": [as_int(tag) for tag in block.get("tags") or []],
        "search": block.get("search_on_add") is not False,
    }
    return _reply({"ok": True, "options": options, "chosen": chosen})


def _numbers(value: Any) -> tuple[int, ...]:
    return tuple(sorted({as_int(row) for row in value if row == 0 or as_int(row) > 0})) if isinstance(value, list) else ()


def _choices(row: Mapping[str, Any]) -> Choices:
    seasons = _numbers(row.get("seasons")) or None
    if row.get("op") == "search":
        return Choices(seasons=seasons, search=True)
    raw = row.get("options")
    options: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    search = options.get("search")
    return Choices(
        seasons=seasons,
        search=search if isinstance(search, bool) else None,
        root_folder=str(options.get("root_folder") or "").strip()[:500],
        quality_profile_id=max(0, as_int(options.get("quality_profile_id"))),
        tags=_numbers(options.get("tags")) if isinstance(options.get("tags"), list) else None,
    )


def _result_row(identity: tuple[str, str], result: Result, what: str, admin: bool) -> dict[str, Any]:
    name, instance = identity
    ok = result.outcome != FAILED
    log(f"{result.outcome}{f': {result.reason}' if result.reason else ''} ({what}, {instance})", level="INFO" if ok else "WARN", module=(name or "requests").upper())
    out = {"provider": name.upper(), "instance": instance, "ok": ok, **result.as_dict(), "search": result.search.as_dict() if result.search else None}
    if not admin:
        out["message"] = ""
    return out


def _deletion(payload: Mapping[str, Any], server: service.Server, person: str) -> tuple[str, Callable[[Any, Title], Result]] | None:
    if payload["op"] == "remove":
        files, block = payload.get("files") is True, payload.get("block") is True
        return f"remove{' with files' if files else ''}", lambda _client, title: removal.one(server, title, "remove", files=files, block=block, person=person)
    seasons, episodes = _numbers(payload.get("seasons")), _numbers(payload.get("episodes"))
    if not seasons and not episodes and payload.get("whole") is not True:
        return None
    return "delete files", lambda _client, title: removal.one(server, title, "delete_files", seasons=seasons, episodes=episodes, person=person)


def _management(payload: Mapping[str, Any], server: service.Server | None, person: str) -> tuple[str, Callable[[Any, Title], Result]] | None:
    op, number = str(payload.get("op") or ""), as_int(payload.get("id"))
    if op in removal.OPS and server is not None:
        return _deletion(payload, server, person)
    if op == "monitor" and isinstance(payload.get("monitored"), bool):
        on, seasons, episodes = payload["monitored"], _numbers(payload.get("seasons")), _numbers(payload.get("episodes"))
        return f"monitoring {'on' if on else 'off'}", lambda client, title: client.set_monitored(title, on, seasons, episodes)
    if op in ("cancel", "retry") and number > 0:
        return f"{op} download", lambda client, title: client.cancel(title, number, again=op == "retry")
    if op == "quality" and number > 0:
        return "quality profile", lambda client, title: client.set_quality(title, number)
    guid = str(payload.get("guid") or "")
    if op == "grab" and guid and number > 0:
        season, episode = as_int(payload.get("season")), as_int(payload.get("episode"))
        return "release", lambda client, title: client.grab(title, guid, number, [(season, episode)] if episode else [])
    return None


@router.post("/manage")
def api_requests_manage(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    user = request_user(request)
    if not service.is_admin(user):
        return _failed("admin_required", 403)
    cfg, identity, op = load_config() or {}, _server_id(payload.get("server")), payload.get("op")
    server = service.get_server(cfg, *identity)
    kind, tmdb, wanted = _media_type(payload.get("media_type")), as_int(payload.get("tmdb")), _management(payload, server, events.person(cfg, user))
    if not kind or tmdb <= 0:
        return _failed("title_required")
    if wanted is None:
        return _failed("wrong_action")
    what, run = wanted
    result = service.manage_title(cfg, user, *identity, Title(kind, tmdb=tmdb), run)
    if op in ("grab", "retry"):
        events.asked_parts(cfg, user, server, result, op=events.REPLACE if op == "retry" else events.REQUEST)
    return _reply(_result_row(identity, result, f"{what}, {kind} tmdb:{tmdb}", True))


@router.post("/episodes")
def api_requests_episodes(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    wanted: dict[tuple[str, str], list[int]] = {}
    for row in as_rows(payload.get("episodes"))[:MAX_EPISODES]:
        if as_int(row.get("id")) > 0:
            wanted.setdefault(_server_id(row.get("server")), []).append(as_int(row.get("id")))
    if not wanted:
        return _failed("episode_required")
    cfg, user = load_config() or {}, request_user(request)

    def send(identity: tuple[str, str]) -> dict[str, Any]:
        ids, server = sorted(set(wanted[identity])), service.get_server(cfg, *identity)
        result = service.monitor_episodes(cfg, user, *identity, ids)
        if server is not None and result.outcome != FAILED:
            asks.record_episodes(cfg, asks.owner_of(user), server, result)
        events.asked_parts(cfg, user, server, result)
        return _result_row(identity, result, f"{len(ids)} episode{'' if len(ids) == 1 else 's'}", service.is_admin(user))

    results = _each(send, list(wanted))
    return _reply({"ok": all(row["ok"] for row in results), "results": results})


@router.post("/add")
def api_requests_add(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    started = action_jobs.start(request, payload, lambda body: api_requests_add(body, request), audit="downloads")
    if started is not None:
        return _reply(started)
    kind, tmdb = _media_type(payload.get("media_type")), as_int(payload.get("tmdb"))
    rows = {_server_id(row.get("server")): row for row in as_rows(payload.get("servers"))[:MAX_SERVERS]}
    if not kind or tmdb <= 0:
        return _failed("title_required")
    if not rows:
        return _failed("server_required")
    cfg, user = load_config() or {}, request_user(request)
    title = service.complete_title(Title(kind, title=str(payload.get("title") or "").strip()[:300], year=as_int(payload.get("year")), tmdb=tmdb))

    def send(identity: tuple[str, str]) -> dict[str, Any]:
        row = rows[identity]
        run, choices = service.monitor_title if row.get("op") == "search" else service.request_title, _choices(row)
        try:
            result = run(cfg, user, *identity, title, choices)
        except RequestServerError as exc:
            result = Result(FAILED, reason=exc.code, message=exc.message)
        server = service.get_server(cfg, *identity)
        if server is not None and result.outcome != FAILED:
            library.remember_result(server, title, result)
            asks.record(cfg, asks.owner_of(user), server, title, result, seasons=(result.seasons or choices.seasons or ()) if kind == "show" else (), again=row.get("op") == "search")
        events.asked(cfg, user, server, title, result, result.seasons or choices.seasons or ())
        return _result_row(identity, result, f"{kind} tmdb:{tmdb}", service.is_admin(user))

    results = _each(lambda identity: action_jobs.account_run(identity, send), list(rows))
    return _reply({"ok": all(row["ok"] for row in results), "results": results})


def _title(row: Mapping[str, Any]) -> Title | None:
    kind, tmdb = _media_type(row.get("media_type")), as_int(row.get("tmdb"))
    tvdb = as_int(row.get("tvdb")) if kind == "show" else 0
    if not kind or (tmdb <= 0 and tvdb <= 0):
        return None
    return Title(kind, title=str(row.get("title") or "").strip()[:300], year=as_int(row.get("year")), tmdb=max(0, tmdb), tvdb=max(0, tvdb))


@router.post("/bulk")
def api_requests_bulk(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    started = action_jobs.start(request, payload, lambda body: api_requests_bulk(body, request), audit="downloads")
    if started is not None:
        return _reply(started)
    plan: dict[tuple[str, str], dict[tuple[str, int, int], Title]] = {}
    for group in as_rows(payload.get("groups")):
        titles = [title for row in as_rows(group.get("titles"))[:MAX_TITLES] if (title := _title(row)) is not None]
        for name in (group.get("servers") or [])[:MAX_SERVERS] if isinstance(group.get("servers"), list) else []:
            plan.setdefault(_server_id(name), {}).update({(title.media_type, title.tmdb, title.tvdb): title for title in titles})
    if not plan:
        return _failed("server_required")
    if not any(plan.values()):
        return _failed("title_required")
    cfg, user = load_config() or {}, request_user(request)

    def send(identity: tuple[str, str]) -> dict[str, Any]:
        titles, server = list(plan[identity].values()), service.get_server(cfg, *identity)

        def done(title: Title, result: Result) -> None:
            if server is not None:
                library.remember_result(server, title, result)
                asks.record(cfg, asks.owner_of(user), server, title, result)
            events.asked(cfg, user, server, title, result)

        out = service.request_titles(
            cfg, user, *identity, titles, done=done, failed=lambda title, result: events.asked(cfg, user, server, title, result), stopping=action_jobs.stopping,
            step=lambda at: action_jobs.account_step(identity, at, len(titles)),
        )
        action_jobs.account_step(identity, len(titles) - out["left"], len(titles))
        ok = not out["failed"] and not out["left"]
        log(f"Bulk download: {out['added']} added, {out['already']} already there, {out['failed']} failed, {out['left']} not sent ({identity[1]})",
            level="INFO" if ok else "WARN", module=(identity[0] or "requests").upper())
        return {"provider": identity[0].upper(), "instance": identity[1], "ok": ok, **out}

    results = _each(lambda identity: action_jobs.account_run(identity, send), list(plan))
    return _reply({"ok": all(row["ok"] for row in results), "results": results})


__all__ = ["router"]
