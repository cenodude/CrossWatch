# /api/requestServersAPI.py
# CrossWatch - Radarr and Sonarr connections
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any, cast

from fastapi import APIRouter, Body, Request
from fastapi.responses import JSONResponse

from _logging import log
from api.provider_guard import usage_conflict_response
from api.providerInstancesAPI import _admin_required_response
from cw_platform.config_base import DEFAULT_CFG, load_config, update_config
from cw_platform.provider_instances import ensure_instance_block, instance_exists, normalize_instance_id
from services.request_servers import dropped, service
from services.request_servers.base import RequestServerError, is_configured

router = APIRouter(prefix="/api/request-servers", tags=["request-servers"])
NO_STORE = {"Cache-Control": "no-store"}


def _failed(code: str, message: str = "", status: int = 400) -> JSONResponse:
    return JSONResponse({"ok": False, "error": code, "message": message}, status_code=status, headers=NO_STORE)


def _start(kind: str, instance: Any, request: Request) -> tuple[dict[str, Any], str, str] | JSONResponse:
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    name = service.server_kind(kind)
    if not name:
        return _failed("unknown_server", status=404)
    inst = normalize_instance_id(instance)
    if not instance_exists(cfg, name, inst) and inst not in service.list_instance_ids(cfg, name):
        return _failed("unknown_instance", status=404)
    return cfg, name, inst


def _details(cfg: Mapping[str, Any], kind: str, inst: str) -> dict[str, Any]:
    block = service.server_block(cfg, kind, inst)
    out: dict[str, Any] = {
        "ok": True,
        "kind": kind,
        "instance": inst,
        "configured": is_configured(block),
        "connected": False,
        "server_url": str(block.get("server_url") or ""),
        "verify_ssl": block.get("verify_ssl") is True,
        "settings": service.settings_of(kind, block),
        "options": {},
        "problems": [],
        "several": len(service.list_servers(cfg, kind)) > 1,
    }
    if kind == "sonarr":
        out["trackers"] = dropped.trackers(cfg)
        out["settings"]["dropped_from"] = dropped.followed(cfg, block)
    server = service.get_server(cfg, kind, inst)
    if server is None:
        return out
    client = server.client()
    try:
        out["info"] = client.info()
        out["options"] = client.options()
        out["problems"] = service.missing_settings(block, out["options"])
        out["connected"] = True
    except RequestServerError as exc:
        out["error"], out["message"] = exc.code, exc.message
    return out


@router.get("/{kind}")
def api_request_server(kind: str, instance: str | None = None, request: Request = cast(Request, None)) -> JSONResponse:
    started = _start(kind, instance, request)
    if isinstance(started, JSONResponse):
        return started
    return JSONResponse(_details(*started), headers=NO_STORE)


@router.post("/{kind}/connect")
def api_request_server_connect(kind: str, payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = None, request: Request = cast(Request, None)) -> JSONResponse:
    started = _start(kind, instance, request)
    if isinstance(started, JSONResponse):
        return started
    cfg, name, inst = started
    before = service.server_block(cfg, name, inst)
    try:
        block = service.merge_connection(before, payload)
        client: Any = service.CLIENTS[name](block)
        client.info()
        options = client.options()
    except RequestServerError as exc:
        log(f"Connection failed: {exc.code} ({inst})", level="WARN", module=name.upper())
        return _failed(exc.code, exc.message)
    block = {**service.settings_of(name, block), **block}
    service.carry_settings(block, options)

    def apply(latest: dict[str, Any]) -> None:
        target = ensure_instance_block(latest, name, inst)
        target.update(block)

    saved, _ = update_config(apply)
    log(f"Connected ({inst})", level="INFO", module=name.upper())
    return JSONResponse(_details(saved, name, inst), headers=NO_STORE)


@router.post("/{kind}/settings")
def api_request_server_settings(kind: str, payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = None, request: Request = cast(Request, None)) -> JSONResponse:
    started = _start(kind, instance, request)
    if isinstance(started, JSONResponse):
        return started
    cfg, name, inst = started
    if not is_configured(service.server_block(cfg, name, inst)):
        return _failed("not_configured", status=409)
    clean = service.clean_settings(name, payload)
    if not clean:
        return _failed("nothing_to_update")

    def apply(latest: dict[str, Any]) -> None:
        ensure_instance_block(latest, name, inst).update(clean)

    saved, _ = update_config(apply)
    block = service.server_block(saved, name, inst)
    return JSONResponse({"ok": True, "settings": service.settings_of(name, block)}, headers=NO_STORE)


@router.post("/{kind}/disconnect")
def api_request_server_disconnect(kind: str, instance: str | None = None, request: Request = cast(Request, None)) -> JSONResponse:
    started = _start(kind, instance, request)
    if isinstance(started, JSONResponse):
        return started
    cfg, name, inst = started
    conflict = usage_conflict_response(cfg, name, inst)
    if conflict is not None:
        return conflict

    def apply(latest: dict[str, Any]) -> None:
        block = ensure_instance_block(latest, name, inst)
        keep = {key: block[key] for key in ("label", "instances") if key in block}
        block.clear()
        block.update({**(copy.deepcopy(DEFAULT_CFG[name]) if inst == "default" else {}), **keep})

    update_config(apply)
    log(f"Disconnected ({inst})", level="INFO", module=name.upper())
    return JSONResponse({"ok": True}, headers=NO_STORE)


__all__ = ["router"]
