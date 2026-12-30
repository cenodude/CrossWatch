# /api/fetcherAPI.py
# CrossWatch - CrossWatch Fetcher endpoints for the browser extension and the review
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
import json
from typing import Any, Literal

from fastapi import APIRouter, Body, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from cw_platform import i18n
from cw_platform.access_policy import request_user, user_can_access_instance
from cw_platform.app_version import app_version
from cw_platform.config_base import load_config
from cw_platform.provider_instances import instance_display_label, list_instance_ids, normalize_instance_id
from services import fetcher, fetcher_store as store
from services.fetcher import FetcherError

router = APIRouter(tags=["fetcher"])

BASE_PATH = "/webhook/fetcher/v1"
APP_PATH = "/api/import/fetcher"
TOKEN_HEADER = "x-crosswatch-token"
VERSION_HEADER = "x-crosswatch-fetcher"
FORMAT_HEADER = "x-crosswatch-format"
MAX_BODY_BYTES = 4 * 1024 * 1024
NO_STORE = {"Cache-Control": "no-store"}


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse({"ok": False, "error": {"code": code, "message": message}}, status_code=status, headers=NO_STORE)


async def _body(request: Request) -> dict[str, Any]:
    size, chunks = 0, []
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_BODY_BYTES:
            raise FetcherError(413, "payload_too_large", "Send fewer items at once.")
        chunks.append(chunk)
    try:
        data = json.loads(b"".join(chunks).decode("utf-8")) if size else {}
    except (ValueError, RecursionError) as exc:
        raise FetcherError(400, "invalid_request", "Body must be JSON.") from exc
    if not isinstance(data, dict):
        raise FetcherError(400, "invalid_request", "Body must be a JSON object.")
    return data


async def _answer(work: Any) -> JSONResponse:
    try:
        return JSONResponse({"ok": True, **(await work() or {})}, headers=NO_STORE)
    except FetcherError as exc:
        return _error(exc.status, exc.code, exc.message)
    except store.StoreUnreadable as exc:
        return _error(503, "storage_unreadable", str(exc))
    except Exception as exc:
        fetcher.log(f"request failed error={type(exc).__name__}", "ERROR")
        return _error(503, "temporarily_unavailable", "CrossWatch could not handle this request.")


def _about(cfg: Mapping[str, Any], instance: str) -> dict[str, Any]:
    return {"label": instance_display_label(cfg, "fetcher", instance), "server": app_version(), "min_version": fetcher.MIN_VERSION}


async def _with_token(request: Request, work: Any) -> JSONResponse:
    async def run() -> dict[str, Any]:
        cfg = load_config() or {}
        found = fetcher.browser_for_token(cfg, request.headers.get(TOKEN_HEADER))
        if found is None:
            raise FetcherError(401, "invalid_token", "This browser is no longer connected.")
        if str(request.headers.get(FORMAT_HEADER) or fetcher.FORMAT) != str(fetcher.FORMAT):
            raise FetcherError(426, "update_needed", "CrossWatch Fetcher needs an update.")
        instance, browser = found
        body = await _body(request)

        def call() -> dict[str, Any]:
            fetcher.seen(instance, browser, request.headers.get(VERSION_HEADER))
            return work(cfg, instance, browser, body)

        return await run_in_threadpool(call)

    return await _answer(run)


@router.get(f"{BASE_PATH}/hello")
async def fetcher_hello() -> JSONResponse:
    return JSONResponse({"ok": True, "app": "crosswatch", "format": fetcher.FORMAT, "min_version": fetcher.MIN_VERSION}, headers=NO_STORE)


@router.post(f"{BASE_PATH}/connect/start")
async def fetcher_connect_start(request: Request) -> JSONResponse:
    async def run() -> dict[str, Any]:
        body = await _body(request)
        return fetcher.connect_start(body.get("name"), body.get("version"))

    return await _answer(run)


@router.post(f"{BASE_PATH}/connect/poll")
async def fetcher_connect_poll(request: Request) -> JSONResponse:
    async def run() -> dict[str, Any]:
        body = await _body(request)
        return fetcher.connect_poll(body.get("id"), body.get("secret"))

    return await _answer(run)


@router.post(f"{BASE_PATH}/plan")
async def fetcher_plan(request: Request) -> JSONResponse:
    def work(cfg: dict[str, Any], instance: str, browser: str, body: dict[str, Any]) -> dict[str, Any]:
        with store.reading() as conn:
            waiting = store.counts(conn, instance)
        if waiting["matching"]:
            fetcher.wake()
        return {**fetcher.plan(cfg, instance), **_about(cfg, instance)}

    return await _with_token(request, work)


@router.post(f"{BASE_PATH}/asked")
async def fetcher_asked(request: Request) -> JSONResponse:
    return await _with_token(request, lambda cfg, instance, browser, body: {"asked_at": fetcher.last_asked(cfg, instance)})


@router.get(f"{BASE_PATH}/art/{{kind}}/{{tmdb_id}}")
def fetcher_art(request: Request, kind: Literal["movie", "tv"], tmdb_id: int, view: Literal["poster", "backdrop"] = "poster", ov: str = Query("", max_length=16)) -> Response:
    from api.metaAPI import _is_placeholder_art, api_tmdb_art

    if fetcher.browser_for_token(load_config() or {}, request.headers.get(TOKEN_HEADER)) is None:
        return _error(401, "invalid_token", "This browser is no longer connected.")
    found = api_tmdb_art(request, kind, tmdb_id, size="w342" if view == "poster" else "w780", kind=view, season=None, episode=None, locale=None,
                         title=None, year=None, av=None, ov=ov or None)
    if isinstance(found, FileResponse) and _is_placeholder_art(found.path):
        return _error(404, "no_artwork", "No artwork was found.")
    return found


@router.post(f"{BASE_PATH}/service")
async def fetcher_service(request: Request) -> JSONResponse:
    return await _with_token(request, lambda cfg, instance, browser, body: fetcher.set_service(cfg, instance, body))


@router.post(f"{BASE_PATH}/history")
async def fetcher_history(request: Request) -> JSONResponse:
    return await _with_token(request, lambda cfg, instance, browser, body: fetcher.ingest_history(cfg, instance, body))


@router.post(f"{BASE_PATH}/details")
async def fetcher_details(request: Request) -> JSONResponse:
    return await _with_token(request, lambda cfg, instance, browser, body: fetcher.ingest_details(cfg, instance, body))


@router.post(f"{BASE_PATH}/live")
async def fetcher_live(request: Request) -> JSONResponse:
    def work(cfg: dict[str, Any], instance: str, browser: str, body: dict[str, Any]) -> dict[str, Any]:
        from providers.scrobble.fetcher.watch import deliver

        event = fetcher.ingest_live(cfg, instance, body)
        return {"live": deliver(request.app, cfg, instance, event)}

    return await _with_token(request, work)


@router.post(f"{BASE_PATH}/report")
async def fetcher_report(request: Request) -> JSONResponse:
    return await _with_token(request, lambda cfg, instance, browser, body: fetcher.report(cfg, instance, body))


@router.post(f"{BASE_PATH}/disconnect")
async def fetcher_disconnect(request: Request) -> JSONResponse:
    return await _with_token(request, lambda cfg, instance, browser, body: {"removed": fetcher.remove_browser(instance, browser)})


class Approve(BaseModel):
    instance: str = Field("default", max_length=80)


def _fail(exc: Exception) -> HTTPException:
    if isinstance(exc, FetcherError):
        return HTTPException(exc.status, exc.message)
    return HTTPException(503, str(exc))


def _own(request: Request, instance: str) -> tuple[dict[str, Any], str]:
    cfg, inst = load_config() or {}, normalize_instance_id(instance)
    if inst not in list_instance_ids(cfg, "fetcher") or not user_can_access_instance(cfg, request_user(request), "FETCHER", inst):
        raise HTTPException(403, "This connection belongs to another user.")
    return cfg, inst


def _instances(cfg: dict[str, Any], request: Request) -> list[dict[str, Any]]:
    return [{"id": inst, "label": instance_display_label(cfg, "fetcher", inst) or "Default"} for inst in list_instance_ids(cfg, "fetcher")
            if user_can_access_instance(cfg, request_user(request), "FETCHER", inst)]


@router.get("/fetcher/connect", include_in_schema=False)
def connect_page(request: Request) -> HTMLResponse:
    from ui_frontend import _asset_version_token

    version = _asset_version_token()
    language = i18n.request_language(request, request_user(request))
    page = f"""<!doctype html>
<html lang="{language}"><head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{i18n.h(language, "connections.fetcher.connect.title")} | CrossWatch</title>
  {i18n.head_tags(language, version)}
  <link rel="icon" type="image/svg+xml" href="/favicon.svg">
  <link rel="stylesheet" href="/assets/themes/tokens.css?v={version}">
  <link rel="stylesheet" href="/assets/css/fetcher-connect.css?v={version}">
</head><body>
  <main id="fetcher-connect" aria-live="polite"></main>
  <script type="module" src="/assets/js/fetcher-connect.js?v={version}"></script>
</body></html>"""
    return HTMLResponse(page, headers=NO_STORE)


@router.get(f"{APP_PATH}/connect/{{request_id}}")
def connect_info(request_id: str, request: Request) -> dict[str, Any]:
    cfg = load_config() or {}
    try:
        info = fetcher.connect_info(request_id)
    except FetcherError as exc:
        raise _fail(exc) from exc
    return {**info, "instances": _instances(cfg, request)}


@router.post(f"{APP_PATH}/connect/{{request_id}}")
def connect_approve(request_id: str, payload: Approve, request: Request) -> dict[str, Any]:
    _, inst = _own(request, payload.instance)
    try:
        return fetcher.connect_decide(request_id, True, inst)
    except (FetcherError, store.StoreUnreadable) as exc:
        raise _fail(exc) from exc


@router.delete(f"{APP_PATH}/connect/{{request_id}}")
def connect_deny(request_id: str) -> dict[str, Any]:
    try:
        return fetcher.connect_decide(request_id, False)
    except FetcherError as exc:
        raise _fail(exc) from exc


@router.get(f"{APP_PATH}/status")
def status(request: Request, instance: str = Query("default")) -> dict[str, Any]:
    from services.fetcher_match import busy

    cfg, inst = _own(request, instance)
    block, services = fetcher.block_of(cfg, inst), []
    try:
        with store.reading() as conn:
            for service, about in fetcher.SERVICES.items():
                settings, info = fetcher.service_settings(block, service), store.service_info(conn, inst, service)
                counts = store.counts(conn, inst, service)
                services.append({"id": service, **{key: about[key] for key in ("label", "history", "live", "tested", "url")},
                                 "enabled": bool(settings.get("enabled")), "profile": (settings.get("profile") or {}).get("name", ""),
                                 "counts": counts, **{key: info.get(key) for key in (
                                     "total", "page", "full_done", "checked_at", "read_at", "live_at", "problem", "problem_at", "retry_at", "asked_at")}})
            browsers = [{"id": row.get("id"), "name": row.get("name"), "created_at": row.get("created_at"),
                         "seen_at": store.service_info(conn, inst, f"browser:{row.get('id')}").get("seen_at")}
                        for row in block.get("browsers") or [] if isinstance(row, Mapping)]
            totals = store.counts(conn, inst)
    except store.StoreUnreadable as exc:
        raise _fail(exc) from exc
    return {"instance": inst, "connected": bool(browsers), "browsers": browsers, "services": services, "counts": totals, "matching": busy(),
            "watched_percent": store.percent_of(block), "watched_range": store.WATCHED_RANGE}


@router.post(f"{APP_PATH}/service/{{service}}")
def service_change(service: str, request: Request, payload: dict[str, Any] = Body(...), instance: str = Query("default")) -> dict[str, Any]:
    _, inst = _own(request, instance)
    if service not in fetcher.SERVICES:
        raise HTTPException(404, "Unknown service.")
    try:
        if payload.get("enabled") is False:
            fetcher.turn_off(inst, service)
        if payload.get("check") is True:
            fetcher.ask_check(inst, service)
        if payload.get("forget") is True:
            fetcher.forget(inst, service)
    except (FetcherError, store.StoreUnreadable) as exc:
        raise _fail(exc) from exc
    return {"ok": True}


@router.post(f"{APP_PATH}/settings")
def settings_change(request: Request, payload: dict[str, Any] = Body(...), instance: str = Query("default")) -> dict[str, Any]:
    _, inst = _own(request, instance)
    try:
        return {"ok": True, "watched_percent": fetcher.set_watched_percent(inst, payload.get("watched_percent"))}
    except FetcherError as exc:
        raise _fail(exc) from exc


@router.delete(f"{APP_PATH}/browser/{{browser}}")
def browser_remove(browser: str, request: Request, instance: str = Query("default")) -> dict[str, Any]:
    _, inst = _own(request, instance)
    return {"removed": fetcher.remove_browser(inst, browser)}


@router.delete(f"{APP_PATH}/data")
def data_remove(request: Request, instance: str = Query("default")) -> dict[str, Any]:
    _, inst = _own(request, instance)
    try:
        fetcher.forget(inst)
    except store.StoreUnreadable as exc:
        raise _fail(exc) from exc
    return {"ok": True}
