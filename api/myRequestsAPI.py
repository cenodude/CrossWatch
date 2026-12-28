# /api/myRequestsAPI.py
# CrossWatch - My requests page: what a person asked for and how far it is
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import JSONResponse

from _logging import log
from api.metaAPI import trending_titles
from cw_platform.access_policy import managed_profile_id, request_user
from cw_platform.config_base import load_config
from cw_platform.provider_instances import normalize_instance_id, normalize_overview_scope
from services.request_servers import asks, autopilot, events, library, service
from services.request_servers.base import FAILED, RequestServerError, as_int
from services.request_servers.personal import Viewer

router = APIRouter(prefix="/api/requests/mine", tags=["requests"])
NO_STORE = {"Cache-Control": "no-store"}
MAX_REMOVED = 500
NEXT_SHOWS = 8
NEXT_EPISODES = 3
POPULAR = 10


def _reply(body: Mapping[str, Any], status: int = 200) -> JSONResponse:
    return JSONResponse(dict(body), status_code=status, headers=NO_STORE)


def _answer(run: Callable[[], Mapping[str, Any]]) -> JSONResponse:
    try:
        return _reply({"ok": True, **run()})
    except RequestServerError as exc:
        return _reply({"ok": False, "error": exc.code}, 403 if exc.code in ("not_assigned", "no_profile") else 200)
    except sqlite3.Error:
        return _reply({"ok": False, "error": "not_saved"}, 503)


def _place(value: str) -> tuple[str, str]:
    kind, _, instance = value.partition(":")
    return service.server_kind(kind), normalize_instance_id(instance or "default")


@router.get("")
def api_my_requests(everyone: bool = Query(False), request: Request = cast(Request, None)) -> JSONResponse:
    cfg, user = load_config() or {}, request_user(request)
    library.refresh(cfg, user)
    return _answer(lambda: {**asks.overview(cfg, user, everyone), "admin": service.is_admin(user), "now": int(time.time())})


@router.get("/live")
def api_my_requests_live(server: str = Query(..., max_length=80), everyone: bool = Query(False), request: Request = cast(Request, None)) -> JSONResponse:
    return _answer(lambda: {"downloads": asks.live(load_config() or {}, request_user(request), _place(server), everyone)})


@router.get("/check")
def api_my_requests_check(
    server: str = Query(..., max_length=80), ids: str = Query("", max_length=400), since: int = Query(0, ge=0),
    everyone: bool = Query(False), request: Request = cast(Request, None),
) -> JSONResponse:
    chosen = [number for part in ids.split(",") if (number := as_int(part)) > 0]
    return _answer(lambda: asks.check(load_config() or {}, request_user(request), _place(server), everyone, chosen, since))


@router.get("/watched")
def api_my_requests_watched(profile: str = Query("", max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    return _answer(lambda: {"requests": asks.watched(load_config() or {}, request_user(request), normalize_overview_scope(profile))})


@router.get("/next")
def api_my_requests_next(profile: str = Query("", max_length=80), request: Request = cast(Request, None)) -> JSONResponse:
    def run() -> dict[str, Any]:
        cfg, user = load_config() or {}, request_user(request)
        asks.scope(user, False)
        viewer = Viewer(cfg, managed_profile_id(user) or normalize_overview_scope(profile))
        gaps, _unread = autopilot.upcoming_gaps(cfg, viewer, NEXT_EPISODES, NEXT_SHOWS, user)
        return {
            "shows": [
                {
                    "server": f"{gap['server'].kind.upper()}:{gap['server'].instance}",
                    "episodes": [{key: row[key] for key in ("id", "season", "episode", "title", "date")} for row in gap["episodes"]],
                    "media": {key: gap["show"][key] for key in ("type", "tmdb", "tvdb", "title", "year", "season", "episode")},
                }
                for gap in gaps
            ],
        }

    return _answer(run)


@router.get("/popular")
def api_my_requests_popular(request: Request = cast(Request, None)) -> JSONResponse:
    def run() -> dict[str, Any]:
        cfg, user = load_config() or {}, request_user(request)
        asks.scope(user, False)
        kinds = [kind for kind in service.MEDIA_KINDS if service.servers_for(cfg, user, kind)]
        with ThreadPoolExecutor(max_workers=len(service.MEDIA_KINDS)) as pool:
            lists = list(pool.map(lambda kind: trending_titles(cfg, kind, POPULAR, max_retries=0) or [], kinds))
        titles = [{**row, "rank": rank} for rows in lists for rank, row in enumerate(rows, 1)]
        library.attach(cfg, user, titles)
        return {"titles": titles}

    return _answer(run)


@router.get("/search")
def api_my_requests_search(
    server: str = Query(..., max_length=80), commands: str = Query(..., max_length=1200), items: str = Query(..., max_length=2400),
    since: str = Query("", max_length=40), whole: bool = Query(False), request: Request = cast(Request, None),
) -> JSONResponse:
    return _answer(lambda: events.followed(asks.assigned(load_config() or {}, request_user(request), _place(server)), commands, items, since, whole=whole))


@router.post("/again")
def api_my_requests_again(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    cfg, user = load_config() or {}, request_user(request)

    def run() -> dict[str, Any]:
        (kind, instance), result = asks.again(cfg, user, as_int(payload.get("id")))
        ok = result.outcome != FAILED
        log(f"Asked again: {result.outcome}{f', {result.reason}' if result.reason else ''} ({instance})", level="INFO" if ok else "WARN", module=kind.upper())
        return {"ok": ok, "reason": result.reason, "searching": result.searching, "server": f"{kind.upper()}:{instance}", "search": result.search.as_dict() if result.search else None, "message": result.message if service.is_admin(user) else ""}

    return _answer(run)


@router.post("/remove")
def api_my_requests_remove(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    raw = payload.get("ids")
    ids = [number for value in raw[:MAX_REMOVED] if (number := as_int(value)) > 0] if isinstance(raw, list) else []
    return _answer(lambda: {"removed": asks.remove(request_user(request), ids)})


__all__ = ["router"]
