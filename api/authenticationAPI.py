# /api/authenticationAPI.py
# CrossWatch - Authentication API for multiple services
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Callable, Optional

import base64
import copy

import importlib
import json
import logging
import re
import secrets
import threading
import time
import defusedxml.ElementTree as ET

import requests
from fastapi import Body, Request, HTTPException, Response, Query
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

from api.provider_guard import usage_conflict_response
from cw_platform.access_policy import managed_request, reconnect_payload
from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.config_base import DEFAULT_CFG, load_config, save_config
from cw_platform.provider_instances import apply_instance_defaults, ensure_instance_block, ensure_provider_block, normalize_instance_id
from cw_platform.tracker_storage import remove_crosswatch_storage
from cw_platform.value_coercion import coerce_bool
from providers.sync.emby._utils import (
    ensure_whitelist_defaults as emby_ensure_whitelist_defaults,
    fetch_libraries_from_cfg as emby_fetch_libraries_from_cfg,
    inspect_and_persist as emby_inspect_and_persist,
)
from providers.sync.jellyfin._utils import (
    ensure_whitelist_defaults as jf_ensure_whitelist_defaults,
    fetch_libraries_from_cfg as jf_fetch_libraries_from_cfg,
    inspect_and_persist as jf_inspect_and_persist,
)
from providers.sync.jellyfin._auth_http import JellyfinAuthError
from providers.auth._auth_KODI import KodiAuthError
from providers.auth._auth_STREMIO import StremioAuthError, StremioClient
from providers.sync.kodi._common import (
    KodiClient,
    ensure_whitelist_defaults as kodi_ensure_whitelist_defaults,
    fetch_libraries_from_cfg as kodi_fetch_libraries_from_cfg,
    make_config as kodi_make_config,
)
from providers.sync.plex._utils import (
    ensure_whitelist_defaults,
    fetch_libraries_from_cfg,
    inspect_and_persist,
)
from providers.sync.plex._common import stable_client_id as plex_stable_client_id
import providers.sync.plex._utils as plex_utils

__all__ = ["register_auth"]

_LOG = logging.getLogger("crosswatch.api.authentication")


def _apply_media_overrides(cfg: Any, provider: str, inst: str, server: str | None, verify_ssl: bool | None) -> dict[str, Any]:
    block = ensure_instance_block(cfg, provider, inst)
    s = str(server or "").strip()
    if s:
        key = "server_url" if provider == "plex" else "server"
        if provider == "plex" and plex_utils._norm_base(s) != plex_utils._norm_base(block.get(key)):
            block.pop("pms_token", None)
            block.pop("pms_token_server", None)
            block.pop("machine_id", None)
        block[key] = s
    if verify_ssl is not None:
        block["verify_ssl"] = coerce_bool(verify_ssl)
    return block


def _provider_auth():
    from providers.auth import runtime as provider_auth

    return provider_auth

# Helpers
def _status_from_msg(msg: str) -> int:
    m = (msg or "").lower()
    if "version too old" in m or "requires jellyfin" in m: return 400
    if any(x in m for x in ("401", "403", "invalid credential", "unauthor")): return 401
    if "timeout" in m: return 504
    if any(x in m for x in ("dns", "ssl", "connection", "refused", "unreachable", "getaddrinfo", "name or service")): return 502
    return 502

def _public_jellyfin_runtime_error(exc: RuntimeError) -> str:
    error_text = str(exc).lower()
    if "version too old" in error_text:
        return "Jellyfin version too old; CrossWatch requires Jellyfin 10.9 or newer."
    if "unable to determine jellyfin server version" in error_text:
        return "Unable to determine Jellyfin server version; CrossWatch requires Jellyfin 10.9 or newer."
    return "Login failed"


_JF_QC_REASON_STATUS: dict[str, int] = {
    "missing_server": 400,
    "version_too_old": 400,
    "version_unknown": 400,
    "disabled": 409,
    "not_authorized": 401,
    "unauthorized": 401,
    "expired": 410,
    "unreachable": 502,
    "initiate_failed": 502,
    "connect_failed": 502,
}


_JF_QC_PUBLIC_MESSAGES: dict[str, str] = {
    "missing_server": "Enter a Jellyfin server URL.",
    "version_too_old": "Jellyfin version too old. CrossWatch requires Jellyfin 10.9 or newer.",
    "version_unknown": "Unable to determine the Jellyfin server version.",
    "disabled": "Quick Connect is disabled on this Jellyfin server.",
    "not_authorized": "Quick Connect has not been authorized.",
    "unauthorized": "Jellyfin rejected the authentication request.",
    "expired": "Quick Connect request expired.",
    "unreachable": "The Jellyfin server could not be reached.",
    "initiate_failed": "Could not start Quick Connect.",
    "connect_failed": "Could not complete Quick Connect.",
}


def _jf_qc_error(exc: JellyfinAuthError) -> JSONResponse:
    reason = str(getattr(exc, "reason", "error"))

    if reason not in _JF_QC_PUBLIC_MESSAGES:
        reason = "error"

    status = _JF_QC_REASON_STATUS.get(reason, 502)
    error = _JF_QC_PUBLIC_MESSAGES.get(reason, "Quick Connect failed")

    return JSONResponse(
        {"ok": False, "reason": reason, "error": error},
        status_code=status,
    )

def _import_provider(modname: str, symbol: str = "PROVIDER"):
    try:
        mod = importlib.import_module(modname)
    except ImportError:
        return None
    return getattr(mod, symbol, None)

def _safe_log(fn: Optional[Callable[[str, str], None]], tag: str, msg: str) -> None:
    try:
        if callable(fn): fn(tag, msg)
    except Exception:
        pass

def _looks_masked_secret(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    if text in {"••••••••", "********", "**********"}:
        return True
    return len(text) >= 3 and all(ch in {"•", "*"} for ch in text)


def _validate_mdblist_api_key(api_key: str, *, timeout: float = 12.0) -> tuple[bool, str]:
    key = str(api_key or "").strip()
    if not key:
        return False, "api_key_required"
    try:
        r = requests.get(
            "https://api.mdblist.com/user",
            params={"apikey": key},
            headers={"Accept": "application/json", "User-Agent": http_user_agent("MDBListAuth", override_env="CW_MDBLIST_UA")},
            timeout=timeout,
        )
    except requests.Timeout:
        return False, "validation_timeout"
    except requests.RequestException:
        return False, "validation_failed"
    if r.status_code in (401, 403):
        return False, "invalid_api_key"
    if r.status_code >= 400:
        return False, f"validation_http_{int(r.status_code)}"
    try:
        data = r.json() or {}
    except ValueError:
        return False, "validation_bad_response"
    if not isinstance(data, dict) or not (data.get("user_id") or data.get("username")):
        return False, "invalid_api_key"
    return True, ""


def _validate_publicmetadb_api_key(api_key: str, *, base_url: str = "https://publicmetadb.com", timeout: float = 12.0) -> tuple[bool, str]:
    key = str(api_key or "").strip()
    if not key:
        return False, "api_key_required"
    base = str(base_url or "https://publicmetadb.com").strip().rstrip("/") or "https://publicmetadb.com"
    try:
        r = requests.get(
            f"{base}/api/external/lists",
            params={"page": 1, "perPage": 1},
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {key}",
                "User-Agent": http_user_agent("PublicMetaDBAuth", override_env="CW_PUBLICMETADB_UA"),
            },
            timeout=timeout,
        )
    except requests.Timeout:
        return False, "validation_timeout"
    except requests.RequestException:
        return False, "validation_failed"
    if r.status_code in (401, 403):
        return False, "invalid_api_key"
    if r.status_code >= 400:
        return False, f"validation_http_{int(r.status_code)}"
    try:
        data = r.json() or {}
    except ValueError:
        return False, "validation_bad_response"
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        return False, "validation_bad_response"
    return True, ""


def _validate_tautulli_credentials(server_url: str, api_key: str, *, timeout: float = 12.0, verify_ssl: bool = True) -> tuple[bool, str]:
    server = str(server_url or "").strip().rstrip("/")
    key = str(api_key or "").strip()
    if not server:
        return False, "server_url_required"
    if not key:
        return False, "api_key_required"
    if not server.startswith(("http://", "https://")):
        server = "http://" + server
    try:
        r = requests.get(
            f"{server}/api/v2",
            params={"apikey": key, "cmd": "get_server_info"},
            headers={"Accept": "application/json", "User-Agent": http_user_agent("TautulliAuth", override_env="CW_TAUTULLI_UA")},
            timeout=timeout,
            verify=coerce_bool(verify_ssl, True),
        )
    except requests.Timeout:
        return False, "validation_timeout"
    except requests.RequestException:
        return False, "validation_failed"
    if r.status_code in (401, 403):
        return False, "invalid_api_key"
    if r.status_code >= 400:
        return False, f"validation_http_{int(r.status_code)}"
    try:
        data = r.json() or {}
    except ValueError:
        return False, "validation_bad_response"
    resp = data.get("response") if isinstance(data, dict) else None
    if isinstance(resp, dict) and str(resp.get("result") or "").lower() == "success":
        return True, ""
    msg = str((resp or {}).get("message") or "").strip().lower() if isinstance(resp, dict) else ""
    if "apikey" in msg or "api key" in msg:
        return False, "invalid_api_key"
    return False, "validation_bad_response"


def _defaults_for_provider(provider_key: str) -> dict[str, Any]:
    blk = DEFAULT_CFG.get(provider_key)
    return copy.deepcopy(blk) if isinstance(blk, dict) else {}


def _reset_provider_block(cfg: dict[str, Any], provider_key: str, inst: str) -> bool:
    defaults = _defaults_for_provider(provider_key)
    if not defaults:
        return False
    base = cfg.get(provider_key)
    if not isinstance(base, dict):
        base = {}
        cfg[provider_key] = base
    if inst == "default":
        insts = base.get("instances")
        base.clear()
        base.update(copy.deepcopy(defaults))
        if provider_key == "plex":
            base["account_id"] = ""
        if isinstance(insts, dict) and insts:
            base["instances"] = insts
        return True
    insts = base.get("instances")
    if not isinstance(insts, dict) or inst not in insts or not isinstance(insts.get(inst), dict):
        return False
    blk = insts[inst]
    blk.clear()
    blk.update(copy.deepcopy(defaults))
    if provider_key == "plex":
        blk["account_id"] = ""
    return True


_PLEX_LEGACY_FIELDS = ("account_token", "pms_token", "server_url", "client_id", "machine_id", "username", "account_id")


def _plex_delete_falls_back_to_default(cfg: dict[str, Any], inst: str) -> bool:
    if inst == "default":
        return False
    base = cfg.get("plex")
    if not isinstance(base, dict):
        return False
    insts = base.get("instances")
    if not isinstance(insts, dict) or inst not in insts or not isinstance(insts.get(inst), dict):
        if not isinstance(insts, dict) or not insts:
            return any(str(base.get(k) or "").strip() for k in _PLEX_LEGACY_FIELDS)
    return False


def _to_int(val: Any, default: int = 0) -> int:
    try:
        return int(val)
    except Exception:
        return default

def _clean_media_base(url: Any) -> str:
    u = str(url or "").strip()
    if not u:
        return ""
    if not (u.startswith("http://") or u.startswith("https://")):
        u = "http://" + u
    return u.rstrip("/")

def _parse_users_payload(data: Any) -> tuple[list[dict[str, Any]], int | None]:
    # Returns (users, total_record_count) if available.
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)], None
    if isinstance(data, dict):
        for k in ("Items", "items", "Users", "users", "Results", "results"):
            v = data.get(k)
            if isinstance(v, list):
                total = None
                try:
                    total = int(data.get("TotalRecordCount") or data.get("total") or data.get("totalRecordCount") or 0) or None
                except Exception:
                    total = None
                return [x for x in v if isinstance(x, dict)], total
        # Sometimes the payload is a single user object.
        if ("Id" in data or "id" in data) and ("Name" in data or "name" in data):
            return [data], 1
    return [], None


def _map_user(u: dict[str, Any]) -> dict[str, Any]:
    pol = u.get("Policy") if isinstance(u.get("Policy"), dict) else {}
    return {
        "id": u.get("Id") or u.get("id"),
        "username": u.get("Name") or u.get("name") or "",
        "IsAdministrator": bool(pol.get("IsAdministrator")) if isinstance(pol, dict) else bool(u.get("IsAdministrator") or False),
        "IsHidden": bool(pol.get("IsHidden")) if isinstance(pol, dict) else bool(u.get("IsHidden") or False),
        "IsDisabled": bool(pol.get("IsDisabled")) if isinstance(pol, dict) else bool(u.get("IsDisabled") or False),
    }


def _req_error_user_msg(provider: str, e: Exception) -> str:
    msg = str(e) or e.__class__.__name__
    m = msg.lower()
    p = (provider or "server").strip()
    if "timed out" in m or "timeout" in m:
        return f"{p} server not reachable (timeout)."
    if "connection refused" in m:
        return f"{p} server refused the connection. Is it running?"
    if "name or service not known" in m or "getaddrinfo" in m or "nodename nor servname" in m:
        return f"{p} server hostname could not be resolved."
    if "ssl" in m:
        return f"{p} server SSL error. Check https/http and verify_ssl."
    if "max retries" in m or "connection" in m:
        return f"{p} server not reachable (connection error)."
    return f"{p} server error: {msg}"



def register_auth(app, *, log_fn: Optional[Callable[[str, str], None]] = None, probe_cache: Optional[dict[str, Any]] = None) -> None:
    def _probe_bust(name: str) -> None:
        if name == "simkl":
            from api.probesAPI import invalidate_provider_caches

            invalidate_provider_caches(name)
        try:
            if isinstance(probe_cache, dict): probe_cache[name] = (0.0, False)
        except Exception:
            pass

    # provider registry
    try:
        from providers.auth.registry import auth_providers_html, auth_providers_manifests
    except ImportError:
        auth_providers_html = lambda: "<div class='sub'>No providers found.</div>"
        auth_providers_manifests = lambda: []
    
    @app.get("/api/auth/providers", tags=["auth"])
    def api_auth_providers():
        return JSONResponse(auth_providers_manifests())

    @app.get("/api/auth/providers/html", tags=["auth"])
    def api_auth_providers_html():
        return HTMLResponse(auth_providers_html())

    @app.post("/api/crosswatch/connect", tags=["auth"])
    def api_crosswatch_connect(request: Request, instance: str | None = Query(None)) -> dict[str, Any]:
        try:
            cfg = load_config() or {}
            if not isinstance(cfg, dict):
                cfg = dict(cfg)
            inst = normalize_instance_id(instance)
            base = ensure_provider_block(cfg, "crosswatch")
            if inst == "default" or not managed_request(request):
                base["connected"] = True
            base.setdefault("retention_days", 30)
            base.setdefault("auto_snapshot", True)
            base.setdefault("max_snapshots", 14)
            if inst != "default":
                block = ensure_instance_block(cfg, "crosswatch", inst)
                block["connected"] = True
                apply_instance_defaults(cfg, "crosswatch", inst)
            save_config(cfg)
            _safe_log(log_fn, "CROSSWATCH", f"[CROSSWATCH:{inst}] connected")
            _probe_bust("crosswatch")
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "CROSSWATCH", f"[CROSSWATCH] ERROR connect: {e}")
            return {"ok": False, "error": "connect_failed", "instance": normalize_instance_id(instance)}

    @app.post("/api/crosswatch/disconnect", tags=["auth"])
    def api_crosswatch_disconnect() -> Any:
        try:
            cfg = load_config() or {}
            if not isinstance(cfg, dict):
                cfg = dict(cfg)
            cw = cfg.get("crosswatch") if isinstance(cfg.get("crosswatch"), dict) else cfg.get("CrossWatch")
            if not isinstance(cw, dict):
                return {"ok": False, "error": "not_found", "instance": "default"}
            insts = cw.get("instances")
            if isinstance(insts, dict) and insts:
                return {"ok": False, "error": "profiles_exist"}
            conflict = usage_conflict_response(cfg, "crosswatch", "default")
            if conflict is not None:
                return conflict
            cleanup = remove_crosswatch_storage(cfg, "default")
            if cleanup.get("ok") is False:
                return cleanup
            cfg.pop("crosswatch", None)
            cfg.pop("CrossWatch", None)
            save_config(cfg)
            _safe_log(log_fn, "CROSSWATCH", "[CROSSWATCH] disconnected")
            _probe_bust("crosswatch")
            return {"ok": True, "instance": "default", "storage": cleanup}
        except Exception as e:
            _safe_log(log_fn, "CROSSWATCH", f"[CROSSWATCH] ERROR disconnect: {e}")
            return {"ok": False, "error": "disconnect_failed", "instance": "default"}

    # PLEX
    def plex_request_pin(instance_id: Any) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance_id)

        base = ensure_provider_block(cfg, "plex")
        plex = ensure_instance_block(cfg, "plex", inst)

        cid = str((base.get("client_id") or plex.get("client_id") or "")).strip()
        if not cid:
            cid = plex_stable_client_id()
        base["client_id"] = cid
        plex["client_id"] = cid
        save_config(cfg)

        _PLEX_PROVIDER = _import_provider("providers.auth._auth_PLEX")
        code: Optional[str] = None
        pin_id: Optional[int] = None
        try:
            if _PLEX_PROVIDER:
                res = _PLEX_PROVIDER.start(cfg, redirect_uri="", instance_id=inst) or {}
                save_config(cfg)
                code = str((res or {}).get("pin") or "").strip() or None
                pend = (ensure_instance_block(cfg, "plex", inst).get("_pending_pin") or {}) if isinstance(cfg, dict) else {}
                pin_id = pend.get("id")
                if not code:
                    code = pend.get("code")
        except Exception as e:
            raise RuntimeError(f"Plex PIN error: {e}") from e
        if not code or not pin_id:
            raise RuntimeError("Plex PIN could not be issued")

        return {"id": pin_id, "code": code, "expires_epoch": int(time.time()) + 300}

    
    def plex_wait_for_token(pin_id: int, instance_id: Any, *, timeout_sec: int = 300, interval: float = 1.0) -> Optional[str]:
        inst = normalize_instance_id(instance_id)
        _PLEX_PROVIDER = _import_provider("providers.auth._auth_PLEX")
        deadline = time.time() + max(0, int(timeout_sec))
        sleep_s = max(0.2, float(interval))
        try:
            cfg0 = load_config()
            plex0 = ensure_instance_block(cfg0, "plex", inst)
            pend = plex0.get("_pending_pin") or {}
            if not pend.get("id") and pin_id:
                plex0["_pending_pin"] = {"id": pin_id}
                save_config(cfg0)
        except Exception:
            pass
        while time.time() < deadline:
            cfg = load_config()
            block = ensure_instance_block(cfg, "plex", inst)
            token = str(block.get("account_token") or "").strip()
            pending = block.get("_pending_pin") or {}
            if token and not pending:
                return token
            if pending.get("id") != pin_id:
                return None
            try:
                if _PLEX_PROVIDER:
                    _PLEX_PROVIDER.finish(cfg, instance_id=inst)
                    save_config(cfg)
            except Exception:
                pass
            time.sleep(sleep_s)
        return None

    
    @app.post("/api/plex/pin/new", tags=["auth"])
    def api_plex_pin_new(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            info = plex_request_pin(inst)
            pin_id, code, exp_epoch = info["id"], info["code"], int(info["expires_epoch"])
            cfg2 = load_config()
            plex2 = ensure_instance_block(cfg2, "plex", inst)
            plex2["_pending_pin"] = {"id": pin_id, "code": code}
            save_config(cfg2)

            def waiter(_pin_id: int, _inst: str):
                token = plex_wait_for_token(_pin_id, _inst, timeout_sec=360, interval=1.0)
                if token:
                    cfg = load_config()
                    plex_cfg = ensure_instance_block(cfg, "plex", _inst)

                    plex_cfg["account_token"] = token
                    plex_cfg.pop("_pending_pin", None)
                    existing_url = (plex_cfg.get("server_url") or "").strip()
                    existing_user = (plex_cfg.get("username") or "").strip()
                    existing_aid = str(plex_cfg.get("account_id") or "").strip()
                    existing_pms = (plex_cfg.get("pms_token") or "").strip()
                    existing_mid = (plex_cfg.get("machine_id") or "").strip()
                    legacy_aid = existing_aid == "1"
                    need_auto_inspect = (not existing_url) or (not existing_user) or (not existing_aid) or legacy_aid or (not existing_pms) or (not existing_mid)

                    save_config(cfg)

                    _safe_log(log_fn, "PLEX", f"\x1b[92m[PLEX:{_inst}]\x1b[0m Token acquired and saved.")
                    _probe_bust("plex")

                    if need_auto_inspect:
                        try:
                            ensure_whitelist_defaults(cfg, instance_id=_inst)
                        except Exception:
                            pass
                        try:
                            inspect_and_persist(cfg, instance_id=_inst)
                        except Exception as e:
                            _safe_log(log_fn, "PLEX", f"[PLEX:{_inst}] auto-inspect failed: {e}")
                else:
                    _safe_log(log_fn, "PLEX", f"\x1b[91m[PLEX:{_inst}]\x1b[0m PIN expired or not authorized.")

            threading.Thread(target=waiter, args=(pin_id, inst), daemon=True).start()
            remaining = max(0, exp_epoch - int(time.time()))
            return {
                "ok": True,
                "code": code,
                "pin_id": pin_id,
                "id": pin_id,
                "expiresIn": remaining,
                "expires_epoch": exp_epoch,
                "instance": inst,
            }
        except Exception as e:
            _safe_log(log_fn, "PLEX", f"[PLEX:{inst}] ERROR: {e}")
            return {"ok": False, "error": "internal"}

    
    @app.get("/api/plex/inspect", tags=["media providers"])
    def plex_inspect(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        ensure_whitelist_defaults(cfg, instance_id=inst)
        out = inspect_and_persist(cfg, instance_id=inst)
        if isinstance(out, dict):
            out["instance"] = inst
            return out
        return {"ok": True, "instance": inst}
    
    
    @app.post("/api/plex/token/delete", tags=["auth"])
    def api_plex_token_delete(instance: str | None = Query(None)) -> Any:
        cfg = load_config() or {}
        if not isinstance(cfg, dict):
            cfg = dict(cfg)
        inst = normalize_instance_id(instance)
        if _plex_delete_falls_back_to_default(cfg, inst):
            inst = "default"

        conflict = usage_conflict_response(cfg, "plex", inst)
        if conflict is not None:
            return conflict

        ok = _reset_provider_block(cfg, "plex", inst)
        if not ok:
            return {"ok": False, "error": "not_found", "instance": inst}
        save_config(cfg)
        _probe_bust("plex")
        return {"ok": True, "instance": inst}
    @app.get("/api/plex/libraries", tags=["media providers"])
    def plex_libraries(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        override = bool(str(server or "").strip())
        _apply_media_overrides(cfg, "plex", inst, server, verify_ssl)
        ensure_whitelist_defaults(cfg, instance_id=inst, persist=not override)
        libs = fetch_libraries_from_cfg(cfg, instance_id=inst, persist=not override)
        return {"libraries": libs, "instance": inst}

    
    @app.get("/api/plex/pms/probe", tags=["media providers"])
    def plex_pms_probe(timeout: float = 5.0, instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        plex = _apply_media_overrides(cfg, "plex", inst, server, verify_ssl)
        token = (plex.get("account_token") or "").strip()
        base = (plex.get("server_url") or "").strip().rstrip("/")

        out: dict[str, Any] = {
            "connected": bool(token),
            "server_url": base or "",
            "reachable": False,
            "status": None,
            "instance": inst,
        }

        if not token:
            out["error"] = "Not connected"
            return out

        if not base:
            try:
                ensure_whitelist_defaults(cfg, instance_id=inst)
                info = inspect_and_persist(cfg, instance_id=inst) or {}
                base = (info.get("server_url") or "").strip().rstrip("/")
                out["server_url"] = base or ""
            except Exception:
                pass

        if not base:
            out["error"] = "No server_url configured"
            return out

        try:
            verify = plex_utils._resolve_verify_from_cfg(cfg, base, instance_id=inst)
            pms_token, _mid, changed = plex_utils.ensure_pms_token_bound(plex, base)
            if changed and not str(server or "").strip():
                try:
                    save_config(cfg)
                except Exception:
                    pass
            candidates: list[tuple[str, str]] = []
            if pms_token:
                candidates.append(("pms_token", pms_token))
            if token and token != pms_token:
                candidates.append(("account_token", token))

            last: Any = None
            for label, candidate in candidates:
                session = plex_utils._build_session(candidate, verify)
                resp = plex_utils._try_get(session, base, "/identity", timeout=float(timeout))
                if resp is None:
                    continue
                last = resp
                if getattr(resp, "ok", False):
                    out["status"] = int(resp.status_code)
                    out["reachable"] = True
                    out["token_source"] = label
                    if not verify:
                        out["verify_ssl"] = False
                    return out

            if last is None:
                out["error"] = "No response"
                return out
            out["status"] = int(last.status_code)
        except Exception:
            _LOG.exception("plex PMS probe failed")
            out["error"] = "probe_failed"
        return out


    @app.get("/api/plex/pickusers", tags=["media providers"])
    def plex_pickusers(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        override = bool(str(server or "").strip())
        plex = _apply_media_overrides(cfg, "plex", inst, server, verify_ssl)
        token = (plex.get("account_token") or "").strip()
        base = (plex.get("server_url") or "").strip()
        if not token:
            return {
                "users": [],
                "count": 0,
                "instance": inst,
                "ok": False,
                "reason": "token_required",
                "message": "Connect this Plex instance first.",
            }

        norm = lambda s: (s or "").strip().lower()
        is_local_id = (
            lambda x: (isinstance(x, int) and 0 < x < 100000)
            or (str(x).isdigit() and 0 < int(x) < 100000)
        )
        rank = {"self": 0, "owner": 1, "managed": 2, "friend": 3}

        pms_by_cloud: dict[int, dict[str, Any]] = {}
        pms_rows = []
        if base:
            verify = plex_utils._resolve_verify_from_cfg(cfg, base, instance_id=inst)
            pms_token, _mid, changed = plex_utils.ensure_pms_token_bound(plex, base)
            if changed and not override:
                try:
                    save_config(cfg)
                except Exception:
                    pass
            sess_tok = pms_token or token
            s = plex_utils._build_session(sess_tok, verify)
            r = plex_utils._try_get(s, base, "/accounts", timeout=10.0)
            if r and r.ok and (r.text or "").lstrip().startswith("<"):
                try:
                    root = ET.fromstring(r.text)
                    for acc in root.findall(".//Account"):
                        pid = str(acc.attrib.get("id") or acc.attrib.get("ID") or "").strip()
                        pms_id = _to_int(pid) if is_local_id(pid) else None
                        try:
                            cloud_id = _to_int(
                                acc.attrib.get("accountID")
                                or acc.attrib.get("accountId")
                                or acc.attrib.get("account_id")
                                or acc.attrib.get("cloudID")
                                or acc.attrib.get("cloudId")
                                or acc.attrib.get("cloud_id")
                            )
                        except Exception:
                            cloud_id = None

                        if cloud_id is not None and int(cloud_id) <= 0:
                            cloud_id = None
                        # Friends/shared users frequently show up with a cloud-ish ids
                        if cloud_id is None and pid.isdigit() and not is_local_id(pid):
                            cloud_id = _to_int(pid, 0) or None

                        if not (pms_id or cloud_id):
                            continue

                        uname = (acc.attrib.get("name") or acc.attrib.get("username") or acc.attrib.get("title") or "").strip()
                        kind = (acc.attrib.get("type") or "").strip().lower()
                        if kind not in ("owner", "managed", "friend"):
                            kind = "friend"

                        row = {
                            "pms_account_id": pms_id,
                            "cloud_account_id": cloud_id,
                            "username": uname,
                            "type": kind,
                            "label": ("Owner" if kind == "owner" else ("Home" if kind == "managed" else "Friend")),
                        }
                        pms_rows.append(row)
                        if cloud_id is not None:
                            pms_by_cloud[int(cloud_id)] = row
                except Exception:
                    pass

        def _local_id_for_cloud_id(cloud_aid: Any, uname: str | None = None) -> int | None:
            try:
                cid = int(cloud_aid) if cloud_aid is not None else None
            except Exception:
                cid = None
            if cid is not None and cid in pms_by_cloud:
                v = pms_by_cloud[cid].get("pms_account_id")
                try:
                    return int(v) if v is not None else None
                except Exception:
                    return None
            u0 = (uname or "").strip().lower()
            if u0:
                for row in pms_rows:
                    if (row.get("username") or "").strip().lower() == u0:
                        v = row.get("pms_account_id")
                        try:
                            return int(v) if v is not None else None
                        except Exception:
                            return None
            return None


        try:
            cloud = plex_utils.fetch_cloud_user_info(token) or {}
            cloud_user = (cloud.get("username") or cloud.get("title") or "").strip()
            cloud_id = cloud.get("id")
        except Exception:
            cloud_user = ""
            cloud_id = None

        self_local_id: int | None = _local_id_for_cloud_id(cloud_id, cloud_user)

        owner_local_id: int | None = None
        owner_name: str | None = None
        if pms_rows:
            try:
                owner_row = next((r for r in pms_rows if r.get("type") == "owner"), None)
                if owner_row:
                    owner_local_id = _to_int(owner_row.get("pms_account_id")) or None
                    owner_name = (owner_row.get("username") or "").strip() or None
            except Exception:
                owner_local_id = None
                owner_name = None

        users: list[dict[str, Any]] = []
        seen: set[tuple[str, int]] = set()

        def add(u: dict[str, Any]) -> None:
            uname = str(u.get("username") or u.get("title") or "").strip()
            try:
                aid = int(u.get("account_id") or u.get("id") or 0)
            except Exception:
                aid = 0
            if aid <= 0 and (u.get("cloud_account_id") or u.get("pms_account_id")):
                try:
                    aid = int(u.get("cloud_account_id") or u.get("pms_account_id") or 0)
                except Exception:
                    aid = 0
            if aid <= 0:
                return
            key = (uname.lower(), aid)
            if key in seen:
                return
            seen.add(key)
            u["username"] = uname
            u["account_id"] = aid
            u.setdefault("id", aid)
            users.append(u)

        if cloud_user:
            add({
                "username": cloud_user,
                "account_id": self_local_id if self_local_id is not None else cloud_id,
                "pms_account_id": self_local_id,
                "cloud_account_id": cloud_id,
                "type": "self",
                "label": "You",
                "source": "cloud",
            })

        for u in (plex_utils.fetch_cloud_home_users(token) or []):
            uname = (u.get("username") or u.get("title") or "").strip()
            cid = u.get("id")
            local = _local_id_for_cloud_id(cid, uname)
            add({"username": uname, "account_id": local or cid, "cloud_account_id": cid, "type": u.get("type") or "managed", "label": "Home", "source": "cloud"})

        # Friends / shared users: plex.tv/api/users
        for u in (plex_utils.fetch_cloud_account_users(token) or []):
            uname = (u.get("username") or u.get("title") or "").strip()
            cid = u.get("id")
            local = _local_id_for_cloud_id(cid, uname)
            add({"username": uname, "account_id": local or cid, "cloud_account_id": cid, "type": "friend", "label": "Friend", "source": "cloud"})
        if cloud_id is not None and int(cloud_id) in pms_by_cloud:
            r0 = pms_by_cloud[int(cloud_id)]
            add({"username": r0.get("username") or cloud_user, "account_id": r0.get("pms_account_id") or r0.get("cloud_account_id"), "cloud_account_id": cloud_id, "type": r0.get("type") or "owner", "label": r0.get("label") or "Owner", "source": "pms"})

        for row in pms_rows:
            add({
                "username": row.get("username") or "",
                # Prefer PMS-local IDs (needed for Home user scope switching).
                "account_id": row.get("pms_account_id") or row.get("cloud_account_id"),
                "pms_account_id": row.get("pms_account_id"),
                "cloud_account_id": row.get("cloud_account_id"),
                "type": row.get("type") or "friend",
                "label": row.get("label") or "Friend",
                "source": "pms",
            })

        users.sort(key=lambda x: (rank.get(str(x.get("type") or "friend"), 9), str(x.get("username") or "").lower()))
        return {"users": users, "count": len(users), "instance": inst}


    @app.get("/api/plex/users", tags=["media providers"])
    def plex_users(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        return plex_pickusers(instance=instance, server=server, verify_ssl=verify_ssl)

    # JELLYFIN
    @app.post("/api/jellyfin/login", tags=["auth"])
    def api_jellyfin_login(request: Request, payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> JSONResponse:
        if not isinstance(payload, dict):
            return JSONResponse({"ok": False, "error": "Malformed request"}, 400)
        payload = reconnect_payload(request, "/api/jellyfin/login", payload)

        inst = normalize_instance_id(instance)
        cfg = load_config()
        ensure_provider_block(cfg, "jellyfin")
        jf = ensure_instance_block(cfg, "jellyfin", inst)

        for k in ("server", "username"):
            v = (payload.get(k) or "").strip()
            if v:
                jf[k] = v

        # FIX: Password may be empty for some Jellyfin installs
        if "password" in payload:
            jf["password"] = str(payload.get("password") or "")
        if "verify_ssl" in payload:
            jf["verify_ssl"] = coerce_bool(payload.get("verify_ssl"))

        server = str(jf.get("server") or "").strip()
        username = str(jf.get("username") or "").strip()
        if not server or not username:
            return JSONResponse({"ok": False, "error": "Missing: server/username"}, 400)

        try:
            prov = _import_provider("providers.auth._auth_JELLYFIN")
            if not prov:
                return JSONResponse({"ok": False, "error": "Provider missing"}, 500)
            res = prov.start(cfg, redirect_uri="", instance_id=inst)
            save_config(cfg)

            if res.get("ok"):
                jf2 = ensure_instance_block(cfg, "jellyfin", inst)
                return JSONResponse(
                    {
                        "ok": True,
                        "user_id": res.get("user_id") or jf2.get("user_id") or "",
                        "username": jf2.get("user") or jf2.get("username") or None,
                        "server": jf2.get("server") or None,
                        "server_version": res.get("server_version") or jf2.get("server_version") or None,
                        "instance": inst,
                    },
                    200,
                )

            msg = res.get("error") or "Login failed"
            return JSONResponse({"ok": False, "error": msg}, _status_from_msg(msg))
        except RuntimeError as exc:
            msg = _public_jellyfin_runtime_error(exc)
            _safe_log(log_fn, "JELLYFIN", f"[JELLYFIN:{inst}] Login failed error_type={type(exc).__name__}")
            return JSONResponse({"ok": False, "error": msg}, _status_from_msg(msg))
        except Exception as exc:
            _safe_log(log_fn, "JELLYFIN", f"[JELLYFIN:{inst}] Login failed error_type={type(exc).__name__}")
            return JSONResponse({"ok": False, "error": "Login failed"}, 500)

    @app.post("/api/jellyfin/token/delete", tags=["auth"])
    def api_jellyfin_token_delete(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        conflict = usage_conflict_response(cfg, "jellyfin", inst)
        if conflict is not None:
            return conflict
        jf = ensure_instance_block(cfg, "jellyfin", inst)
        jf["access_token"] = ""
        save_config(cfg)
        return {"ok": True}

    @app.get("/api/jellyfin/status", tags=["auth"])
    def api_jellyfin_status(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        jf = ensure_instance_block(cfg, "jellyfin", inst)
        return {
            "connected": bool(jf.get("access_token") and jf.get("server")),
            "user": jf.get("user") or jf.get("username") or None,
            "server_version": jf.get("server_version") or None,
            "instance": inst,
        }

    @app.get("/api/jellyfin/quickconnect/available", tags=["auth"])
    def api_jellyfin_qc_available(instance: str | None = Query(None)) -> JSONResponse:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        jf = ensure_instance_block(cfg, "jellyfin", inst)
        server = str(jf.get("server") or "").strip()
        if not server:
            return JSONResponse({"ok": False, "supported": False, "enabled": False, "reason": "missing_server"}, 200)
        prov = _import_provider("providers.auth._auth_JELLYFIN")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing"}, 500)
        result = prov.quick_connect_available(server, verify_ssl=coerce_bool(jf.get("verify_ssl", False)))
        return JSONResponse({**result, "instance": inst}, 200)

    @app.post("/api/jellyfin/quickconnect/start", tags=["auth"])
    def api_jellyfin_qc_start(request: Request, payload: dict[str, Any] = Body(default={}), instance: str | None = Query(None)) -> JSONResponse:
        payload = reconnect_payload(request, "/api/jellyfin/quickconnect/start", payload)
        inst = normalize_instance_id(instance)
        cfg = load_config()
        ensure_provider_block(cfg, "jellyfin")
        jf = ensure_instance_block(cfg, "jellyfin", inst)
        if isinstance(payload, dict):
            server = (payload.get("server") or "").strip()
            if server:
                jf["server"] = server
            if "verify_ssl" in payload:
                jf["verify_ssl"] = coerce_bool(payload.get("verify_ssl"))
        prov = _import_provider("providers.auth._auth_JELLYFIN")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing"}, 500)
        try:
            result = prov.quick_connect_start(cfg, instance_id=inst)
            save_config(cfg)
            return JSONResponse({**result, "instance": inst}, 200)
        except JellyfinAuthError as exc:
            _safe_log(log_fn, "JELLYFIN", f"[JELLYFIN:{inst}] Quick Connect start failed reason={getattr(exc, 'reason', 'error')}")
            return _jf_qc_error(exc)
        except Exception as exc:
            _safe_log(log_fn, "JELLYFIN", f"[JELLYFIN:{inst}] Quick Connect start error type={type(exc).__name__}")
            return JSONResponse({"ok": False, "error": "Quick Connect failed"}, 500)

    @app.get("/api/jellyfin/quickconnect/poll", tags=["auth"])
    def api_jellyfin_qc_poll(instance: str | None = Query(None)) -> JSONResponse:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        prov = _import_provider("providers.auth._auth_JELLYFIN")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing"}, 500)
        try:
            result = prov.quick_connect_poll(cfg, instance_id=inst)
            if result.get("state") == "authorized":
                save_config(cfg)
            return JSONResponse({**result, "instance": inst}, 200)
        except JellyfinAuthError as exc:
            _safe_log(log_fn, "JELLYFIN", f"[JELLYFIN:{inst}] Quick Connect poll failed reason={getattr(exc, 'reason', 'error')}")
            return _jf_qc_error(exc)
        except Exception as exc:
            _safe_log(log_fn, "JELLYFIN", f"[JELLYFIN:{inst}] Quick Connect poll error type={type(exc).__name__}")
            return JSONResponse({"ok": False, "error": "Quick Connect failed"}, 500)

    @app.post("/api/jellyfin/quickconnect/cancel", tags=["auth"])
    def api_jellyfin_qc_cancel(instance: str | None = Query(None)) -> JSONResponse:
        inst = normalize_instance_id(instance)
        prov = _import_provider("providers.auth._auth_JELLYFIN")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing"}, 500)
        return JSONResponse({**prov.quick_connect_cancel(instance_id=inst), "instance": inst}, 200)

    @app.get("/api/jellyfin/inspect", tags=["media providers"])
    def jf_inspect(instance: str | None = Query(None)):
        inst = normalize_instance_id(instance)
        cfg = load_config()
        jf_ensure_whitelist_defaults(cfg, instance_id=inst)
        return jf_inspect_and_persist(cfg, instance_id=inst)

    @app.get("/api/jellyfin/libraries", tags=["media providers"])
    def jf_libraries(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)):
        cfg = load_config()
        inst = normalize_instance_id(instance)
        jf_ensure_whitelist_defaults(cfg, instance_id=inst)
        _apply_media_overrides(cfg, "jellyfin", inst, server, verify_ssl)
        return {
            "libraries": jf_fetch_libraries_from_cfg(cfg, instance_id=inst),
            "instance": inst,
        }

    @app.get("/api/jellyfin/users", tags=["media providers"], response_model=None)
    def jf_users(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        jf = _apply_media_overrides(cfg, "jellyfin", inst, server, verify_ssl)

        server = _clean_media_base(jf.get("server"))
        access_token = str((jf.get("access_token") or "")).strip()
        api_key = str((jf.get("api_key") or jf.get("apikey") or "")).strip()
        token = access_token or api_key
        if not server or not token:
            raise HTTPException(status_code=401, detail="Not connected to Jellyfin (missing server/token).")

        timeout = float(jf.get("timeout", 15) or 15)
        verify = coerce_bool(jf.get("verify_ssl", False))
        devid = str(jf.get("device_id") or "crosswatch").strip() or "crosswatch"

        base = f'MediaBrowser Client="CrossWatch", Device="Web", DeviceId="{devid}", Version="{app_version()}"'
        auth = f'{base}, Token="{token}"'
        headers = {
            "Accept": "application/json",
            "User-Agent": http_user_agent(override_env="CW_JELLYFIN_UA"),
            "Authorization": auth,
            "X-Emby-Authorization": auth,
            "X-MediaBrowser-Token": token,
            "X-Emby-Token": token,
        }

        def _get(url: str, *, params: dict[str, Any] | None = None, use_headers: bool = True) -> requests.Response:
            return requests.get(
                url,
                headers=headers if use_headers else {"Accept": "application/json", "User-Agent": http_user_agent(override_env="CW_JELLYFIN_UA")},
                params=params,
                timeout=timeout,
                verify=verify,
            )

        try:
            r = _get(f"{server}/Users")
            raw: list[dict[str, Any]] = []
            total: int | None = None
            if r.ok:
                raw, total = _parse_users_payload(r.json() or {})

            # If the token is scoped (common), /Users may return only one user.
            if (not r.ok) or (len(raw) <= 1):
                key = api_key or token
                r2 = _get(f"{server}/Users", params={"api_key": key}, use_headers=False)
                if r2.ok:
                    raw2, total2 = _parse_users_payload(r2.json() or {})
                    if len(raw2) > len(raw):
                        raw, total = raw2, total2

            if total and len(raw) < total:
                r3 = _get(f"{server}/Users", params={"StartIndex": 0, "Limit": max(total, 500)})
                if r3.ok:
                    raw3, _ = _parse_users_payload(r3.json() or {})
                    if len(raw3) > len(raw):
                        raw = raw3

            if not raw:
                me_r = _get(f"{server}/Users/Me")
                if me_r.ok:
                    me = me_r.json() or {}
                    me_mapped = _map_user(me) if isinstance(me, dict) else {}
                    me_out = [me_mapped] if me_mapped.get("username") else []
                    return {"users": me_out, "count": len(me_out), "instance": inst, "note": "Token cannot list users; showing current user only."}

            if not raw:
                code = r.status_code if not r.ok else 502
                detail = f"Jellyfin users request failed (HTTP {r.status_code})."
                raise HTTPException(status_code=502 if code >= 500 else code, detail=detail)

            users = [_map_user(u) for u in raw if isinstance(u, dict)]
        except HTTPException:
            raise
        except Exception as e:
            msg = _req_error_user_msg("Jellyfin", e)
            raise HTTPException(status_code=_status_from_msg(str(e)), detail=msg)

        users = [u for u in users if (u or {}).get("username")]
        return {"users": users, "count": len(users), "instance": inst}

    # EMBY
    @app.post("/api/emby/login", tags=["auth"])
    def api_emby_login(request: Request, payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> JSONResponse:
        if not isinstance(payload, dict):
            return JSONResponse({"ok": False, "error": "Malformed request"}, 400)
        payload = reconnect_payload(request, "/api/emby/login", payload)

        inst = normalize_instance_id(instance)
        cfg = load_config()
        base = ensure_provider_block(cfg, "emby")
        em = ensure_instance_block(cfg, "emby", inst)

        for k in ("server", "username"):
            v = (payload.get(k) or "").strip()
            if v:
                em[k] = v

        # FIX:Password may be empty for some Emby installs
        if "password" in payload:
            em["password"] = str(payload.get("password") or "")

        if "verify_ssl" in payload:
            em["verify_ssl"] = coerce_bool(payload.get("verify_ssl"))
        if "timeout" in payload:
            em["timeout"] = _to_int(payload.get("timeout"), 15)

        server = str(em.get("server") or "").strip()
        username = str(em.get("username") or "").strip()
        if not server or not username:
            return JSONResponse({"ok": False, "error": "Missing: server/username"}, 400)

        try:
            prov = _import_provider("providers.auth._auth_EMBY")
            if not prov:
                return JSONResponse({"ok": False, "error": "Provider missing"}, 500)

            res = prov.start(cfg, redirect_uri="", instance_id=inst)  # type: ignore[attr-defined]
            save_config(cfg)

            em2 = ensure_instance_block(cfg, "emby", inst)
            if isinstance(res, dict) and res.get("ok"):
                return JSONResponse(
                    {
                        "ok": True,
                        "user_id": res.get("user_id") or em2.get("user_id") or "",
                        "username": em2.get("user") or em2.get("username") or "",
                        "server": em2.get("server") or "",
                        "instance": inst,
                    },
                    200,
                )

            msg = (res or {}).get("error") if isinstance(res, dict) else None
            msg = msg or "Login failed"
            return JSONResponse({"ok": False, "error": msg}, _status_from_msg(msg))
        except Exception:
            return JSONResponse({"ok": False, "error": "Login failed"}, 500)

    @app.get("/api/emby/status", tags=["auth"])
    def api_emby_status(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        em = ensure_instance_block(cfg, "emby", inst)
        return {
            "connected": bool(em.get("access_token") and em.get("server")),
            "user": em.get("user") or em.get("username") or None,
            "instance": inst,
        }

    @app.post("/api/emby/token/delete", tags=["auth"])
    def api_emby_token_delete(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        conflict = usage_conflict_response(cfg, "emby", inst)
        if conflict is not None:
            return conflict
        em = ensure_instance_block(cfg, "emby", inst)
        em["access_token"] = ""
        save_config(cfg)
        _probe_bust("emby")
        return {"ok": True, "instance": inst}

    # KODI
    @app.post("/api/kodi/connect", tags=["auth"])
    def api_kodi_connect(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> JSONResponse:
        if not isinstance(payload, dict):
            return JSONResponse({"ok": False, "error": "Malformed request"}, 400)

        inst = normalize_instance_id(instance)
        cfg = load_config()
        ensure_provider_block(cfg, "kodi")
        kodi = ensure_instance_block(cfg, "kodi", inst)

        server = str(payload.get("server") or "").strip()
        username = str(payload.get("username") or "").strip()
        if server:
            kodi["server"] = server
        kodi["username"] = username

        if "password" in payload:
            password = str(payload.get("password") or "")
            if not _looks_masked_secret(password):
                kodi["password"] = password

        if "verify_ssl" in payload:
            kodi["verify_ssl"] = coerce_bool(payload.get("verify_ssl"))
        if "timeout" in payload:
            kodi["timeout"] = _to_int(payload.get("timeout"), 12)

        try:
            prov = _import_provider("providers.auth._auth_KODI")
            if not prov:
                return JSONResponse({"ok": False, "error": "Provider missing"}, 500)

            res = prov.start(cfg, redirect_uri="", instance_id=inst)
            kodi_ensure_whitelist_defaults(cfg, instance_id=inst)
            save_config(cfg)
            _probe_bust("kodi")

            kodi2 = ensure_instance_block(cfg, "kodi", inst)
            return JSONResponse(
                {
                    "ok": True,
                    "server": kodi2.get("server") or "",
                    "username": kodi2.get("username") or "",
                    "kodi_version": res.get("kodi_version") or kodi2.get("kodi_version") or "",
                    "jsonrpc_version": res.get("jsonrpc_version") or kodi2.get("jsonrpc_version") or "",
                    "auth_method": res.get("auth_method") or kodi2.get("auth_method") or "",
                    "instance": inst,
                },
                200,
            )
        except KodiAuthError as exc:
            reason = str(getattr(exc, "reason", "connect_failed"))
            _safe_log(log_fn, "KODI", f"[KODI:{inst}] connect failed reason={reason}")
            status_by_reason = {
                "missing_server": 400,
                "invalid_credentials": 401,
                "unreachable": 502,
                "not_kodi": 400,
                "version_too_old": 400,
                "jsonrpc_too_old": 400,
                "invalid_response": 502,
                "jsonrpc_error": 502,
                "http_error": 502,
            }
            error_by_reason = {
                "missing_server": "Enter a Kodi server URL",
                "invalid_credentials": "Kodi rejected the credentials",
                "unreachable": "Kodi server is unreachable",
                "not_kodi": "That server is not Kodi",
                "version_too_old": "Kodi 21.0 Omega or newer is required",
                "jsonrpc_too_old": "Kodi JSON-RPC 13.5.0 or newer is required",
                "invalid_response": "Kodi returned an unexpected response",
                "jsonrpc_error": "Kodi JSON-RPC request failed",
                "http_error": "Kodi JSON-RPC request failed",
            }
            return JSONResponse(
                {"ok": False, "error": error_by_reason.get(reason, "Kodi connection failed"), "reason": reason, "instance": inst},
                status_by_reason.get(reason, 500),
            )
        except Exception as exc:
            _safe_log(log_fn, "KODI", f"[KODI:{inst}] connect failed error_type={type(exc).__name__}")
            return JSONResponse({"ok": False, "error": "Kodi connection failed", "instance": inst}, 500)

    @app.get("/api/kodi/status", tags=["auth"])
    def api_kodi_status(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        kodi = ensure_instance_block(cfg, "kodi", inst)
        return {
            "connected": bool(kodi.get("server") and kodi.get("connection_verified") is True),
            "server": kodi.get("server") or "",
            "username": kodi.get("username") or "",
            "has_password": bool(str(kodi.get("password") or "")),
            "verify_ssl": coerce_bool(kodi.get("verify_ssl", False)),
            "kodi_version": kodi.get("kodi_version") or "",
            "jsonrpc_version": kodi.get("jsonrpc_version") or "",
            "auth_method": kodi.get("auth_method") or "",
            "instance": inst,
        }

    def _kodi_addon_status(request: Request, cfg: dict[str, Any], inst: str) -> dict[str, Any]:
        from providers.scrobble.kodi import addon as kodi_addon

        base = str(request.base_url).rstrip("/")
        proto = str(request.headers.get("x-forwarded-proto") or "").split(",", 1)[0].strip().lower()
        if proto == "https" and base.startswith("http://"):
            base = "https://" + base[7:]
        return kodi_addon.status(cfg, inst, base)

    def _kodi_addon_apply(request: Request, cfg: dict[str, Any], inst: str, enabled: bool, regenerate: bool = False) -> None:
        from providers.scrobble.kodi import addon as kodi_addon

        was_enabled = kodi_addon.instance_enabled(cfg, inst)
        ensure_provider_block(cfg, "kodi")
        ensure_instance_block(cfg, "kodi", inst)
        kodi_addon.set_instance_enabled(cfg, inst, enabled, regenerate=regenerate)
        save_config(cfg)
        if not enabled or regenerate:
            kodi_addon.forget_instance(inst)
        _probe_bust("kodi")
        if enabled == was_enabled:
            return
        try:
            from providers.scrobble import watch_manager as wm
            from providers.scrobble.sources import source_enabled

            running = any(bool(g.get("running")) for g in (wm.status(request.app) or {}).get("groups") or [])
            autostart = bool(((cfg.get("scrobble") or {}).get("watch") or {}).get("autostart"))
            if source_enabled(cfg, "watcher") and (running or autostart):
                wm.start_from_config(request.app)
        except Exception as exc:
            _safe_log(log_fn, "KODI", f"[KODI:{inst}] watcher refresh failed error_type={type(exc).__name__}")

    @app.get("/api/kodi/addon", tags=["media providers"], response_model=None)
    def api_kodi_addon(request: Request, instance: str | None = Query(None)) -> Any:
        from providers.scrobble.kodi import addon as kodi_addon

        inst = normalize_instance_id(instance)
        cfg = load_config()
        return _kodi_addon_status(request, cfg, inst)

    @app.post("/api/kodi/addon", tags=["media providers"], response_model=None)
    def api_kodi_addon_update(request: Request, payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> Any:
        from providers.scrobble.kodi import addon as kodi_addon

        inst = normalize_instance_id(instance)
        cfg = load_config()
        if not isinstance(payload, dict):
            return JSONResponse({"ok": False, "error": "Malformed request"}, 400)
        was_enabled = kodi_addon.instance_enabled(cfg, inst)
        enabled = coerce_bool(payload.get("enabled")) if "enabled" in payload else was_enabled
        regenerate = coerce_bool(payload.get("regenerate")) if "regenerate" in payload else False
        if not enabled:
            conflict = usage_conflict_response(cfg, "kodi", inst) if was_enabled and not kodi_addon.jsonrpc_connected(cfg, inst) else None
            if conflict is not None:
                return conflict
        _kodi_addon_apply(request, cfg, inst, bool(enabled), bool(regenerate))
        return _kodi_addon_status(request, load_config(), inst)

    @app.post("/api/kodi/addon/pair", tags=["media providers"], response_model=None)
    def api_kodi_addon_pair(request: Request, instance: str | None = Query(None)) -> Any:
        from providers.scrobble.kodi import addon as kodi_addon

        inst = normalize_instance_id(instance)
        cfg = load_config()
        if not kodi_addon.instance_enabled(cfg, inst):
            _kodi_addon_apply(request, cfg, inst, True)
            cfg = load_config()
        if not kodi_addon.instance_enabled(cfg, inst):
            return JSONResponse({"ok": False, "error": "Could not turn on the Kodi add-on", "instance": inst}, 500)
        kodi_addon.create_pair_code(inst)
        return _kodi_addon_status(request, cfg, inst)

    @app.post("/api/kodi/addon/link", tags=["media providers"], response_model=None)
    def api_kodi_addon_link(request: Request, payload: dict[str, Any] = Body(default={}), instance: str | None = Query(None)) -> Any:
        from providers.scrobble.kodi import addon as kodi_addon

        inst = normalize_instance_id(instance)
        cfg = load_config()
        kcfg = kodi_make_config(cfg, inst)
        if not (kcfg.server and kcfg.connection_verified):
            return JSONResponse({"ok": False, "error": "Kodi is not connected over JSON-RPC", "instance": inst}, 400)
        given = str((payload.get("address") if isinstance(payload, dict) else "") or "").strip()
        base = kodi_addon.clean_base_url(given) if given else str(_kodi_addon_status(request, cfg, inst).get("address") or "")
        if not base:
            return JSONResponse({"ok": False, "error": "Enter the CrossWatch address as http(s)://host:port", "instance": inst}, 400)
        local = kodi_addon.local_only_address(base) and not kodi_addon.local_only_address(kcfg.server)

        def failed(exc: KodiAuthError, missing: str) -> JSONResponse:
            reason = str(getattr(exc, "reason", "") or "link_failed")
            _safe_log(log_fn, "KODI", f"[KODI:{inst}] add-on link failed reason={reason}")
            if reason == "jsonrpc_error":
                return JSONResponse({"ok": False, "error": missing, "reason": "addon_missing", "instance": inst}, 400)
            return JSONResponse({"ok": False, "error": "Kodi server is unreachable", "reason": reason, "instance": inst}, 502)

        client = KodiClient(kcfg)
        try:
            details = client.rpc("Addons.GetAddonDetails", {"addonid": kodi_addon.ADDON_ID, "properties": ["enabled"]})
        except KodiAuthError as exc:
            return failed(exc, "The CrossWatch add-on is not installed on this Kodi. Install it first, then link again.")
        found = details.get("addon") if isinstance(details, dict) else None
        if isinstance(found, dict) and found.get("enabled") is False:
            return JSONResponse(
                {"ok": False, "error": "The CrossWatch add-on is disabled on this Kodi. Enable it first, then link again.", "reason": "addon_disabled", "instance": inst},
                400,
            )

        if not kodi_addon.instance_enabled(cfg, inst):
            _kodi_addon_apply(request, cfg, inst, True)
            cfg = load_config()
        if not kodi_addon.instance_enabled(cfg, inst):
            return JSONResponse({"ok": False, "error": "Could not turn on the Kodi add-on", "instance": inst}, 500)
        try:
            client.rpc(
                "Addons.ExecuteAddon",
                {"addonid": kodi_addon.ADDON_ID, "params": kodi_addon.link_params(base, kodi_addon.create_pair_code(inst, link=True)[0]), "wait": False},
            )
        except KodiAuthError as exc:
            return failed(exc, "Kodi could not start the CrossWatch add-on.")
        if not local:
            return {"ok": True, "instance": inst, "address": base}
        _safe_log(log_fn, "KODI", f"[KODI:{inst}] add-on link sent a local-only address")
        return {
            "ok": True,
            "instance": inst,
            "address": base,
            "warning": "local_address",
            "message": "This address only works on the CrossWatch machine. If Kodi runs on another device, link again with an address Kodi can reach, such as http://192.168.1.10:8787",
        }

    @app.get("/api/kodi/libraries", tags=["media providers"])
    def api_kodi_libraries(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        kodi_ensure_whitelist_defaults(cfg, instance_id=inst)
        _apply_media_overrides(cfg, "kodi", inst, server, verify_ssl)
        return {"libraries": kodi_fetch_libraries_from_cfg(cfg, instance_id=inst), "instance": inst}

    _KODI_SETUP_FEATURES = {
        "history": {"enable": True, "add": True, "remove": True, "rewatches": False, "include_specials": True},
        "ratings": {"enable": True, "add": True, "remove": True, "types": ["movies", "shows", "seasons", "episodes"],
                    "mode": "all", "from_date": "", "include_specials": True},
        "progress": {"enable": True, "add": True, "remove": False, "min_seconds": 60, "delta_seconds": 30, "max_percent": 95,
                     "replay_enabled": False, "timestamp_tolerance_seconds": 30, "propagate_timestamp_updates": False,
                     "include_specials": True},
    }

    def _kodi_pair_other(pair: Any, kodi_inst: str) -> tuple[str, str] | None:
        if not hasattr(pair, "get"):
            return None
        for side, other in (("source", "target"), ("target", "source")):
            if str(pair.get(side) or "").strip().upper() == "KODI" and normalize_instance_id(pair.get(f"{side}_instance")) == kodi_inst:
                return str(pair.get(other) or "").strip().upper(), normalize_instance_id(pair.get(f"{other}_instance"))
        return None

    def _kodi_sync_targets(cfg: dict[str, Any]) -> list[dict[str, Any]]:
        from api.providerInstancesAPI import _instances_map_for
        from cw_platform.orchestrator._providers import load_sync_providers

        out: list[dict[str, Any]] = []
        for name, ops in sorted(load_sync_providers().items()):
            if name == "KODI":
                continue
            try:
                if not dict(ops.features() or {}).get("history"):
                    continue
                label = str(ops.label() or name.title())
                rows = _instances_map_for(cfg, name, configured_only=True)
            except Exception:
                continue
            for row in rows:
                inst = normalize_instance_id(row.get("id"))
                extra = str(row.get("display_label") or "").strip() if len(rows) > 1 or inst != "default" else ""
                out.append({"provider": name, "instance": inst, "label": f"{label} ({extra})" if extra else label})
        return out

    def _kodi_sync_view(cfg: dict[str, Any], inst: str) -> dict[str, Any]:
        from cw_platform.orchestrator._pairs import expand_sync_user_pairs
        from providers.sync.kodi import _addon_sync as addon_sync

        targets = _kodi_sync_targets(cfg)
        labels = {(t["provider"], t["instance"]): t["label"] for t in targets}
        pairs = expand_sync_user_pairs(cfg)
        viewers: list[dict[str, Any]] = []
        for row in addon_sync.device_info(inst).get("viewers") or []:
            vid = str((row or {}).get("viewer_id") or "").strip() if isinstance(row, dict) else ""
            if not vid:
                continue
            kodi_inst = addon_sync.viewer_instance(cfg, inst, vid) or ""
            linked: list[dict[str, Any]] = []
            seen: set[str] = set()
            for pair in pairs if kodi_inst else []:
                other = _kodi_pair_other(pair, kodi_inst)
                pid = str(pair.get("id") or "")
                if other is None or pid in seen:
                    continue
                seen.add(pid)
                linked.append({"id": pid, "provider": other[0], "instance": other[1], "enabled": pair.get("enabled") is not False,
                               "label": labels.get(other) or other[0].title()})
            viewers.append({"viewer_id": vid, "name": str(row.get("name") or vid), "instance": kodi_inst,
                            "ready": bool(kodi_inst) and addon_sync.addon_ready(cfg, kodi_inst), "pairs": linked})
        return {"ok": True, "instance": inst, "jsonrpc": addon_sync.uses_jsonrpc(cfg, inst),
                "sync_on": addon_sync.device_active(cfg, inst), "viewers": viewers, "targets": targets}

    @app.get("/api/kodi/addon/sync", tags=["media providers"], response_model=None)
    def api_kodi_addon_sync(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        return _kodi_sync_view(load_config(), inst)

    @app.post("/api/kodi/addon/sync-setup", tags=["media providers"], response_model=None)
    def api_kodi_addon_sync_setup(request: Request, payload: dict[str, Any] = Body(default={}), instance: str | None = Query(None)) -> Any:
        from api.providerInstancesAPI import api_provider_sync_users_update
        from api.syncAPI import PairIn, api_pairs_add
        from cw_platform.orchestrator._pairs import expand_sync_user_pairs
        from cw_platform.provider_instances import split_sync_user_id, sync_user_instance_id
        from providers.scrobble.kodi import addon as kodi_addon
        from providers.sync.kodi import _addon_sync as addon_sync

        inst = normalize_instance_id(instance)
        body = payload if isinstance(payload, dict) else {}

        def fail(message: str, status: int = 400) -> JSONResponse:
            return JSONResponse({"ok": False, "error": message, "instance": inst}, status)

        cfg = load_config()
        if split_sync_user_id(inst) is not None or not kodi_addon.instance_enabled(cfg, inst):
            return fail("Connect the Kodi add-on first")
        if addon_sync.uses_jsonrpc(cfg, inst):
            return fail("This Kodi syncs over JSON-RPC")
        names = {str(r.get("viewer_id")): str(r.get("name") or r.get("viewer_id"))
                 for r in addon_sync.device_info(inst).get("viewers") or [] if isinstance(r, dict) and r.get("viewer_id")}
        vid = str(body.get("viewer_id") or "").strip()
        if vid not in names:
            return fail("Unknown viewer", 404)
        target = str(body.get("target") or "").strip().upper()
        target_inst = normalize_instance_id(body.get("target_instance"))
        if not any(t["provider"] == target and t["instance"] == target_inst for t in _kodi_sync_targets(cfg)):
            return fail("Pick a connected service to sync with")
        kodi_inst = addon_sync.viewer_instance(cfg, inst, vid)
        if kodi_inst is None:
            parent = cfg.get("kodi") if inst == "default" else ((cfg.get("kodi") or {}).get("instances") or {}).get(inst)
            current = (parent or {}).get("sync_users") if isinstance(parent, dict) else None
            users = [{"key": str(k), "username": str((v or {}).get("username") or k)} for k, v in (current or {}).items() if isinstance(v, dict)]
            users.append({"key": vid, "username": names[vid]})
            saved = api_provider_sync_users_update("kodi", inst, {"users": users}, request)
            if isinstance(saved, JSONResponse):
                return saved
            if not (isinstance(saved, dict) and saved.get("ok")):
                code = str((saved or {}).get("error") or "")
                return fail("The sync user limit is reached" if code == "sync_user_limit_reached" else "Could not add the viewer as a sync user")
            cfg = load_config()
            kodi_inst = sync_user_instance_id(inst, vid)
            if addon_sync.viewer_instance(cfg, inst, vid) != kodi_inst:
                return fail("Could not add the viewer as a sync user")
        exists = any(_kodi_pair_other(p, kodi_inst) == (target, target_inst) for p in expand_sync_user_pairs(cfg))
        if not exists:
            made = api_pairs_add(PairIn(source="KODI", source_instance=kodi_inst, target=target, target_instance=target_inst,
                                        mode="two-way", enabled=True, features=copy.deepcopy(_KODI_SETUP_FEATURES)), request)
            if not (isinstance(made, dict) and made.get("ok")):
                return fail(str((made or {}).get("error") or "Could not create the sync pair"))
            cfg = load_config()
            if addon_sync.addon_ready(cfg, kodi_inst):
                addon_sync.trigger_pair_runs(cfg, kodi_inst)
        return _kodi_sync_view(cfg, inst)

    def _kodi_addon_viewers(inst: str) -> list[dict[str, Any]]:
        from providers.scrobble.kodi import addon as kodi_addon
        from providers.sync.kodi import _addon_sync as addon_sync

        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in addon_sync.device_info(inst).get("viewers") or []:
            vid = str((row or {}).get("viewer_id") or "").strip() if isinstance(row, dict) else ""
            name = str((row or {}).get("name") or "").strip() if isinstance(row, dict) else ""
            if vid and name and name not in seen:
                seen.add(name)
                out.append({"id": vid, "name": name, "username": name, "current": False, "source": "addon"})
        for name in kodi_addon.known_viewers(inst):
            if name not in seen:
                seen.add(name)
                out.append({"id": name, "name": name, "username": name, "current": False, "source": "addon"})
        return out

    @app.get("/api/kodi/users", tags=["media providers"], response_model=None)
    def api_kodi_users(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        _apply_media_overrides(cfg, "kodi", inst, server, verify_ssl)
        kcfg = kodi_make_config(cfg, inst)
        from providers.scrobble.kodi import addon as kodi_addon

        addon_on = kodi_addon.instance_enabled(cfg, inst)
        viewers = _kodi_addon_viewers(inst) if addon_on else []
        if not (kcfg.server and kcfg.connection_verified):
            if addon_on:
                return {"users": viewers, "instance": inst}
            raise HTTPException(status_code=401, detail="Not connected to Kodi.")
        client = KodiClient(kcfg)
        try:
            body = client.rpc("Profiles.GetProfiles")
            current = client.rpc("Profiles.GetCurrentProfile")
        except KodiAuthError as exc:
            _safe_log(log_fn, "KODI", f"[KODI:{inst}] profiles fetch failed reason={getattr(exc, 'reason', '')}")
            raise HTTPException(status_code=502, detail="Kodi server is unreachable") from exc
        current_label = str((current or {}).get("label") or "").strip() if isinstance(current, dict) else ""
        profiles = (body or {}).get("profiles") if isinstance(body, dict) else None
        users: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in profiles if isinstance(profiles, list) else []:
            name = str((row or {}).get("label") or "").strip() if isinstance(row, dict) else ""
            if not name or name in seen:
                continue
            seen.add(name)
            users.append({"id": name, "name": name, "current": name == current_label})
        for row in viewers:
            if row["name"] not in seen:
                seen.add(row["name"])
                users.append(row)
        return {"users": users, "instance": inst}

    @app.post("/api/kodi/disconnect", tags=["auth"])
    def api_kodi_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        conflict = usage_conflict_response(cfg, "kodi", inst)
        if conflict is not None:
            return conflict

        prov = _import_provider("providers.auth._auth_KODI")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing", "instance": inst}, 500)
        prov.disconnect(cfg, instance_id=inst)
        from providers.scrobble.kodi import addon as kodi_addon

        addon_was_on = kodi_addon.instance_enabled(cfg, inst)
        if addon_was_on:
            kodi_addon.set_instance_enabled(cfg, inst, False)
        save_config(cfg)
        if addon_was_on:
            kodi_addon.forget_instance(inst)
        _probe_bust("kodi")
        _safe_log(log_fn, "KODI", f"[KODI:{inst}] disconnected")
        return {"ok": True, "instance": inst}

    @app.post("/api/kodi/jsonrpc/off", tags=["auth"])
    def api_kodi_jsonrpc_off(instance: str | None = Query(None)) -> Any:
        from cw_platform.provider_usage import describe_usage, find_provider_usage
        from providers.scrobble.kodi import addon as kodi_addon

        inst = normalize_instance_id(instance)
        cfg = load_config()
        if not kodi_addon.status(cfg, inst).get("paired"):
            return JSONResponse({"ok": False, "error": "Connect the Kodi add-on first", "instance": inst}, 400)
        sinks = [u for u in find_provider_usage(cfg, "kodi", inst) if u.get("role") == "sink"]
        if sinks:
            details = ", ".join(describe_usage(u) for u in sinks)
            return JSONResponse({"ok": False, "error": f"Kodi needs JSON-RPC as a scrobble destination: {details}", "instance": inst}, 409)

        prov = _import_provider("providers.auth._auth_KODI")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing", "instance": inst}, 500)
        prov.disconnect(cfg, instance_id=inst)
        save_config(cfg)
        _probe_bust("kodi")
        _safe_log(log_fn, "KODI", f"[KODI:{inst}] JSON-RPC turned off, add-on kept")
        return {"ok": True, "instance": inst}

    @app.post("/api/stremio/connect", tags=["auth"])
    def api_stremio_connect(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> JSONResponse:
        if not isinstance(payload, dict):
            return JSONResponse({"ok": False, "error": "Malformed request"}, 400)

        inst = normalize_instance_id(instance)
        email = str(payload.get("email") or "").strip()
        password = str(payload.get("password") or "")
        try:
            prov = _import_provider("providers.auth._auth_STREMIO")
            if not prov:
                return JSONResponse({"ok": False, "error": "Provider missing", "instance": inst}, 500)

            cfg = load_config()
            ensure_provider_block(cfg, "stremio")
            prov.connect(cfg, email=email, password=password, instance_id=inst)
            StremioClient(cfg, instance_id=inst).validate()
            save_config(cfg)
            _probe_bust("stremio")
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] connected")
            return JSONResponse({"ok": True, "instance": inst}, 200)
        except StremioAuthError as exc:
            reason = str(getattr(exc, "reason", "connect_failed"))
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] connect failed reason={reason}")
            status_by_reason = {
                "missing_credentials": 400,
                "invalid_credentials": 401,
                "unreachable": 502,
                "service_unavailable": 502,
                "request_failed": 502,
                "invalid_response": 502,
            }
            error_by_reason = {
                "missing_credentials": "Enter your Stremio email and password",
                "invalid_credentials": "Stremio rejected the credentials",
                "unreachable": "Stremio API is unreachable",
                "service_unavailable": "Stremio API is unavailable",
                "request_failed": "Stremio request failed",
                "invalid_response": "Stremio returned an unexpected response",
            }
            http_status = 200 if reason in {"missing_credentials", "invalid_credentials"} else status_by_reason.get(reason, 500)
            return JSONResponse(
                {"ok": False, "error": error_by_reason.get(reason, "Stremio connection failed"), "reason": reason, "instance": inst},
                http_status,
            )
        except Exception as exc:
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] connect failed error_type={type(exc).__name__}")
            return JSONResponse({"ok": False, "error": "Stremio connection failed", "instance": inst}, 500)

    @app.post("/api/stremio/device/start", tags=["auth"])
    def api_stremio_device_start(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            res = _provider_auth().start_device_code("stremio", None, instance_id=inst)
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] device start ok={bool(res.get('ok'))}")
            return res
        except Exception as exc:
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] device start failed error_type={type(exc).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/stremio/device/poll", tags=["auth"])
    def api_stremio_device_poll(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            res = _provider_auth().poll_device_code("stremio", None, instance_id=inst)
            if res.get("ok"):
                _probe_bust("stremio")
                _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] connected with device code")
            return res
        except Exception as exc:
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] device poll failed error_type={type(exc).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.post("/api/stremio/device/cancel", tags=["auth"])
    def api_stremio_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_STREMIO as stremio_auth

            return stremio_auth.cancel_device_code(instance_id=inst)
        except Exception as exc:
            _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] device cancel failed error_type={type(exc).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.get("/api/stremio/status", tags=["auth"])
    def api_stremio_status(instance: str | None = Query(None), verify: int | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        block = ensure_instance_block(cfg, "stremio", inst)
        out = _provider_auth().status_for_block("stremio", block)
        if verify and out.get("connected"):
            try:
                out["connected"] = bool(StremioClient(cfg, instance_id=inst).validate())
            except StremioAuthError as exc:
                out["connected"] = False
                out["authenticated"] = False
                out["reason"] = str(getattr(exc, "reason", "auth_failed") or "auth_failed")
            except Exception:
                out["connected"] = False
                out["authenticated"] = False
                out["reason"] = "service_unavailable"
        out["instance"] = inst
        return out

    @app.post("/api/stremio/disconnect", tags=["auth"])
    def api_stremio_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        conflict = usage_conflict_response(cfg, "stremio", inst)
        if conflict is not None:
            return conflict

        prov = _import_provider("providers.auth._auth_STREMIO")
        if not prov:
            return JSONResponse({"ok": False, "error": "Provider missing", "instance": inst}, 500)
        from providers.scrobble.stremio import addon as stremio_addon

        prov.disconnect(cfg, instance_id=inst)
        stremio_addon.set_instance_enabled(cfg, inst, False)
        save_config(cfg)
        stremio_addon.forget_instance(inst)
        _probe_bust("stremio")
        _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] disconnected")
        return {"ok": True, "instance": inst}

    def _stremio_addon_status(request: Request, cfg: dict[str, Any], inst: str) -> dict[str, Any]:
        from providers.scrobble.stremio import addon as stremio_addon

        base = str(request.base_url).rstrip("/")
        proto = str(request.headers.get("x-forwarded-proto") or "").split(",", 1)[0].strip().lower()
        if proto == "https" and base.startswith("http://"):
            base = "https://" + base[7:]
        return stremio_addon.status(cfg, inst, base)

    @app.get("/api/stremio/addon", tags=["auth"], response_model=None)
    def api_stremio_addon(request: Request, instance: str | None = Query(None)) -> Any:
        return _stremio_addon_status(request, load_config(), normalize_instance_id(instance))

    @app.post("/api/stremio/addon", tags=["auth"], response_model=None)
    def api_stremio_addon_update(request: Request, payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> Any:
        from providers.scrobble.stremio import addon as stremio_addon

        if not isinstance(payload, dict):
            return JSONResponse({"ok": False, "error": "Malformed request"}, 400)
        inst = normalize_instance_id(instance)
        cfg = load_config()
        was_enabled = stremio_addon.instance_enabled(cfg, inst)
        enabled = coerce_bool(payload.get("enabled")) if "enabled" in payload else was_enabled
        regenerate = coerce_bool(payload.get("regenerate")) if "regenerate" in payload else False
        from cw_platform.provider_usage import find_provider_usage

        routed = any(u.get("feature") == "watcher" and u.get("role") == "provider" for u in find_provider_usage(cfg, "stremio", inst))
        if was_enabled and not enabled and routed:
            return JSONResponse(
                {"ok": False, "error": "provider_in_use", "message": "This add-on feeds a Watcher route. Remove that route first.", "instance": inst},
                409,
            )
        ensure_provider_block(cfg, "stremio")
        ensure_instance_block(cfg, "stremio", inst)
        stremio_addon.set_instance_enabled(cfg, inst, bool(enabled), regenerate=bool(regenerate))
        save_config(cfg)
        if not enabled or regenerate:
            stremio_addon.forget_instance(inst)
        _safe_log(log_fn, "STREMIO", f"[STREMIO:{inst}] scrobble add-on {'on' if enabled else 'off'}{' (new URL)' if enabled and regenerate else ''}")
        return _stremio_addon_status(request, load_config(), inst)

    @app.get("/api/emby/inspect", tags=["media providers"])
    def emby_inspect(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        try:
            emby_ensure_whitelist_defaults(cfg, instance_id=inst)
        except TypeError:
            emby_ensure_whitelist_defaults()
        out: dict[str, Any]
        try:
            out = emby_inspect_and_persist(cfg, instance_id=inst)  # type: ignore[arg-type]
        except TypeError:
            out = emby_inspect_and_persist()
        try:
            if not (out or {}).get("user_id"):
                em = ensure_instance_block(cfg, "emby", inst)
                server = _clean_media_base(em.get("server"))
                token = (em.get("access_token") or "").strip()
                if server and token:
                    r = requests.get(
                        f"{server}/Users/Me",
                        headers={"X-Emby-Token": token, "Accept": "application/json", "User-Agent": http_user_agent("EmbyAuth", override_env="CW_EMBY_UA")},
                        timeout=float(em.get("timeout", 15) or 15),
                        verify=coerce_bool(em.get("verify_ssl", False)),
                    )
                    if r.ok:
                        me = r.json() or {}
                        out = dict(out or {})
                        out.setdefault("user_id", me.get("Id") or me.get("id") or "")
                        out.setdefault("username", me.get("Name") or me.get("name") or "")
        except Exception:
            pass
        out = dict(out or {})
        out["instance"] = inst
        return out

    @app.get("/api/emby/libraries", tags=["media providers"])
    def emby_libraries(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        try:
            emby_ensure_whitelist_defaults(cfg, instance_id=inst)
        except TypeError:
            emby_ensure_whitelist_defaults()
        _apply_media_overrides(cfg, "emby", inst, server, verify_ssl)
        try:
            libs = emby_fetch_libraries_from_cfg(cfg, instance_id=inst)  # type: ignore[arg-type]
        except TypeError:
            libs = emby_fetch_libraries_from_cfg()
        return {"libraries": libs, "instance": inst}

    @app.get("/api/emby/users", tags=["media providers"], response_model=None)
    def emby_users(instance: str | None = Query(None), server: str | None = Query(None), verify_ssl: bool | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        em = _apply_media_overrides(cfg, "emby", inst, server, verify_ssl)

        server = _clean_media_base(em.get("server"))
        access_token = str((em.get("access_token") or "")).strip()
        api_key = str((em.get("api_key") or em.get("apikey") or "")).strip()
        token = access_token or api_key
        if not server or not token:
            raise HTTPException(status_code=401, detail="Not connected to Emby (missing server/token).")

        timeout = float(em.get("timeout", 15) or 15)
        verify = coerce_bool(em.get("verify_ssl", False))
        device_id = str(em.get("device_id") or "crosswatch").strip() or "crosswatch"
        stored_user_id = str(em.get("user_id") or "").strip()
        auth = f'MediaBrowser Client="CrossWatch", Device="Web", DeviceId="{device_id}", Version="{app_version()}", Token="{token}"'
        headers = {
            "Accept": "application/json",
            "User-Agent": http_user_agent(override_env="CW_EMBY_UA"),
            "Authorization": auth,
            "X-Emby-Authorization": auth,
            "X-Emby-Token": token,
            "X-MediaBrowser-Token": token,
        }

        def _get(url: str, *, params: dict[str, Any] | None = None, use_headers: bool = True) -> requests.Response:
            return requests.get(
                url,
                headers=headers if use_headers else {"Accept": "application/json", "User-Agent": http_user_agent(override_env="CW_EMBY_UA")},
                params=params,
                timeout=timeout,
                verify=verify,
            )

        try:
            r = _get(f"{server}/Users")
            raw: list[dict[str, Any]] = []
            total: int | None = None
            if r.ok:
                raw, total = _parse_users_payload(r.json() or {})

            if (not r.ok) or (len(raw) <= 1):
                key = api_key or token
                r2 = _get(f"{server}/Users", params={"api_key": key}, use_headers=False)
                if r2.ok:
                    raw2, total2 = _parse_users_payload(r2.json() or {})
                    if len(raw2) > len(raw):
                        raw, total = raw2, total2

            if total and len(raw) < total:
                r3 = _get(f"{server}/Users", params={"StartIndex": 0, "Limit": max(total, 500)})
                if r3.ok:
                    raw3, _ = _parse_users_payload(r3.json() or {})
                    if len(raw3) > len(raw):
                        raw = raw3

            if not raw:
                me_r = _get(f"{server}/Users/Me")
                if me_r.ok:
                    me = me_r.json() or {}
                    me_mapped = _map_user(me) if isinstance(me, dict) else {}
                    me_out = [me_mapped] if me_mapped.get("username") else []
                    return {"users": me_out, "count": len(me_out), "instance": inst, "note": "Token cannot list users; showing current user only."}
                if api_key:
                    me_r2 = _get(f"{server}/Users/Me", params={"api_key": api_key}, use_headers=False)
                    if me_r2.ok:
                        me = me_r2.json() or {}
                        me_mapped = _map_user(me) if isinstance(me, dict) else {}
                        me_out = [me_mapped] if me_mapped.get("username") else []
                        return {"users": me_out, "count": len(me_out), "instance": inst, "note": "Token cannot list users; showing current user only."}

            if not raw and stored_user_id:
                by_id = _get(f"{server}/Users/{stored_user_id}")
                if by_id.ok:
                    me = by_id.json() or {}
                    me_mapped = _map_user(me) if isinstance(me, dict) else {}
                    me_out = [me_mapped] if me_mapped.get("username") else []
                    return {"users": me_out, "count": len(me_out), "instance": inst, "note": "Token cannot list users; showing configured user only."}
                if api_key:
                    by_id2 = _get(f"{server}/Users/{stored_user_id}", params={"api_key": api_key}, use_headers=False)
                    if by_id2.ok:
                        me = by_id2.json() or {}
                        me_mapped = _map_user(me) if isinstance(me, dict) else {}
                        me_out = [me_mapped] if me_mapped.get("username") else []
                        return {"users": me_out, "count": len(me_out), "instance": inst, "note": "Token cannot list users; showing configured user only."}

            if not raw:
                code = r.status_code if not r.ok else 502
                detail = f"Emby users request failed (HTTP {r.status_code})."
                raise HTTPException(status_code=502 if code >= 500 else code, detail=detail)

            users = [_map_user(u) for u in raw if isinstance(u, dict)]
        except HTTPException:
            raise
        except Exception as e:
            msg = _req_error_user_msg("Emby", e)
            raise HTTPException(status_code=_status_from_msg(str(e)), detail=msg)

        users = [u for u in users if (u or {}).get("username")]
        return {"users": users, "count": len(users), "instance": inst}

    # TMDB
    TMDB_API_BASE = "https://api.themoviedb.org/3"
    TMDB_API_BASE_V4 = "https://api.themoviedb.org/4"

    def _tmdb_v3_api_key_error(api_key: str) -> str:
        key = str(api_key or "").strip()
        if not key:
            return "Missing api_key"
        if key.lower().startswith("bearer "):
            return "Paste the TMDb v3 API Key only, without a Bearer prefix."
        if key.startswith("eyJ") or key.count(".") >= 2:
            return "Use the TMDb API Key (v3 auth), not the API Read Access Token."
        if not re.fullmatch(r"[0-9a-fA-F]{32}", key):
            return "Invalid TMDb API key format. Use the 32-character API Key (v3 auth)."
        return ""

    def _tmdb_request_error(e: Exception) -> str:
        if isinstance(e, requests.exceptions.Timeout):
            return "TMDb request timed out"
        if isinstance(e, requests.exceptions.HTTPError):
            resp = getattr(e, "response", None)
            status = int(getattr(resp, "status_code", 0) or 0)
            msg = ""
            try:
                data = resp.json() if resp is not None else {}
                if isinstance(data, dict):
                    msg = str(data.get("status_message") or data.get("message") or "").strip()
            except Exception:
                msg = ""
            low = msg.lower()
            if status in (401, 403) or "invalid api key" in low:
                return "Invalid TMDb API key. Use the v3 API Key, not the v4 Read Access Token."
            if status == 429:
                return "TMDb rate limit reached. Try again later."
            if status >= 500:
                return "TMDb server error. Try again later."
            if msg:
                return f"TMDb rejected the request: {msg}"
            return f"TMDb rejected the request (HTTP {status})"
        if isinstance(e, requests.exceptions.RequestException):
            return "Could not reach TMDb. Check network/DNS from the CrossWatch container."
        return "TMDb check failed"

    def _tmdb_validate_metadata_key(api_key: str) -> tuple[bool, str]:
        key = str(api_key or "").strip()
        key_error = _tmdb_v3_api_key_error(key)
        if key_error:
            return False, key_error
        try:
            r = requests.get(f"{TMDB_API_BASE}/configuration", params={"api_key": key}, headers={"User-Agent": http_user_agent("TMDbAuth", override_env="CW_TMDB_UA")}, timeout=12)
            r.raise_for_status()
            data = r.json() or {}
            if not isinstance(data, dict) or not isinstance(data.get("images"), dict):
                return False, "TMDb returned an unexpected response"
            return True, ""
        except Exception as e:
            return False, _tmdb_request_error(e)

    @app.post("/api/tmdb/verify", tags=["auth"])
    def api_tmdb_verify(payload: dict[str, Any] | None = Body(None)) -> dict[str, Any]:
        try:
            cfg = load_config()
            current = str(((cfg.get("tmdb") or {}).get("api_key") or "")).strip()
            key = str((payload or {}).get("api_key") or "").strip()
            if _looks_masked_secret(key):
                key = current
            if not key:
                key = current
            ok, error = _tmdb_validate_metadata_key(key)
            return {"ok": ok, "valid": ok, "error": error}
        except Exception as e:
            _safe_log(log_fn, "TMDB", f"[TMDB] ERROR verify: {e}")
            return {"ok": False, "valid": False, "error": "TMDb check failed"}

    @app.post("/api/tmdb/save", tags=["auth"])
    def api_tmdb_save(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        try:
            key = str((payload or {}).get("api_key") or "").strip()
            if key:
                ok, error = _tmdb_validate_metadata_key(key)
                if not ok:
                    _safe_log(log_fn, "TMDB", f"[TMDB] api_key validation failed: {error}")
                    return {"ok": False, "error": error}
            cfg = load_config(); cfg.setdefault("tmdb", {})["api_key"] = key
            save_config(cfg)
            _safe_log(log_fn, "TMDB", "[TMDB] api_key saved")
            if isinstance(probe_cache, dict): probe_cache["tmdb"] = (0.0, False)
            return {"ok": True}
        except Exception as e:
            _safe_log(log_fn, "TMDB", f"[TMDB] ERROR save: {e}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/tmdb/disconnect", tags=["auth"])
    def api_tmdb_disconnect() -> dict[str, Any]:
        try:
            cfg = load_config(); cfg.setdefault("tmdb", {})["api_key"] = ""
            save_config(cfg)
            _safe_log(log_fn, "TMDB", "[TMDB] disconnected")
            if isinstance(probe_cache, dict): probe_cache["tmdb"] = (0.0, False)
            return {"ok": True}
        except Exception as e:
            _safe_log(log_fn, "TMDB", f"[TMDB] ERROR disconnect: {e}")
            return {"ok": False, "error": "internal"}

    def _tmdb_v3_request_token(api_key: str) -> dict[str, Any]:
        r = requests.get(f"{TMDB_API_BASE}/authentication/token/new", params={"api_key": api_key}, headers={"User-Agent": http_user_agent("TMDbAuth", override_env="CW_TMDB_UA")}, timeout=15)
        r.raise_for_status()
        return r.json() or {}

    def _tmdb_v3_create_session(api_key: str, request_token: str) -> dict[str, Any]:
        r = requests.post(
            f"{TMDB_API_BASE}/authentication/session/new",
            params={"api_key": api_key},
            json={"request_token": request_token},
            headers={"User-Agent": http_user_agent("TMDbAuth", override_env="CW_TMDB_UA")},
            timeout=15,
        )
        r.raise_for_status()
        return r.json() or {}

    def _tmdb_v3_account(api_key: str, session_id: str) -> dict[str, Any]:
        r = requests.get(f"{TMDB_API_BASE}/account", params={"api_key": api_key, "session_id": session_id}, headers={"User-Agent": http_user_agent("TMDbAuth", override_env="CW_TMDB_UA")}, timeout=15)
        r.raise_for_status()
        return r.json() or {}

    def _tmdb_v4_headers(token: str) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json;charset=utf-8",
            "User-Agent": http_user_agent("TMDbAuth", override_env="CW_TMDB_UA"),
        }

    def _tmdb_v4_request_token(read_token: str) -> dict[str, Any]:
        r = requests.post(f"{TMDB_API_BASE_V4}/auth/request_token", json={}, headers=_tmdb_v4_headers(read_token), timeout=15)
        r.raise_for_status()
        return r.json() or {}

    def _tmdb_v4_access_token(read_token: str, request_token: str) -> dict[str, Any]:
        r = requests.post(f"{TMDB_API_BASE_V4}/auth/access_token", json={"request_token": request_token}, headers=_tmdb_v4_headers(read_token), timeout=15)
        r.raise_for_status()
        return r.json() or {}

    def _tmdb_v3_session_from_v4(api_key: str, access_token: str) -> dict[str, Any]:
        r = requests.post(
            f"{TMDB_API_BASE}/authentication/session/convert/4",
            params={"api_key": api_key},
            json={"access_token": access_token},
            headers={"User-Agent": http_user_agent("TMDbAuth", override_env="CW_TMDB_UA")},
            timeout=15,
        )
        r.raise_for_status()
        return r.json() or {}

    def _tmdb_read_token_error(read_token: str, api_key: str = "") -> str:
        token = str(read_token or "").strip()
        if not token:
            return ""
        if token.lower().startswith("bearer "):
            return "Paste the TMDb API Read Access Token only, without a Bearer prefix."
        invalid = "Invalid TMDb API Read Access Token. Use the long token from TMDb API settings, not the API Key."
        if not token.startswith("eyJ") or token.count(".") != 2:
            return invalid
        try:
            part = token.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)).decode("utf-8"))
        except Exception:
            return invalid
        if not isinstance(claims, dict):
            return invalid
        aud = str(claims.get("aud") or "").strip().lower()
        key = str(api_key or "").strip().lower()
        if aud and key and aud != key:
            return "The API Read Access Token and the API Key belong to different TMDb apps. Copy both from the same TMDb API settings page."
        return ""

    def _tmdb_sync_lists_ready(tm: dict[str, Any]) -> bool:
        from providers.sync._mod_TMDB import lists_ready

        return lists_ready(tm)

    def _tmdb_sync_clear_pending(tm: dict[str, Any]) -> None:
        tm.pop("_pending_request_token", None)
        tm.pop("_pending_request_token_ts", None)
        tm.pop("_pending_created_at", None)
        tm.pop("_pending_v4", None)
        tm.pop("_pending_access_token", None)
        tm.pop("_pending_account_object_id", None)

    def _tmdb_sync_complete(cfg: dict[str, Any], tm: dict[str, Any], api_key: str, request_token: str) -> str:
        if tm.get("_pending_v4"):
            access = str(tm.get("_pending_access_token") or "").strip()
            object_id = str(tm.get("_pending_account_object_id") or "").strip()
            if not access or not object_id:
                read_token = str(tm.get("read_token") or "").strip()
                if not read_token:
                    return ""
                j = _tmdb_v4_access_token(read_token, request_token)
                access = str((j or {}).get("access_token") or "").strip()
                object_id = str((j or {}).get("account_id") or "").strip()
                if not access or not object_id:
                    return ""
                tm["_pending_access_token"] = access
                tm["_pending_account_object_id"] = object_id
                save_config(cfg)
            sess = str((_tmdb_v3_session_from_v4(api_key, access) or {}).get("session_id") or "").strip()
            if not sess:
                return ""
            from providers.sync._mod_TMDB import session_ref

            tm["access_token"] = access
            tm["account_object_id"] = object_id
            tm["v4_session_ref"] = session_ref(sess)
        else:
            sess = str((_tmdb_v3_create_session(api_key, request_token) or {}).get("session_id") or "").strip()
            if not sess:
                return ""
            tm["access_token"] = ""
            tm.pop("account_object_id", None)
            tm.pop("v4_session_ref", None)
        tm["api_key"] = api_key
        tm["session_id"] = sess
        _tmdb_sync_clear_pending(tm)
        try:
            me = _tmdb_v3_account(api_key, sess)
            tm["account_id"] = str((me or {}).get("id") or "").strip()
            tm["username"] = str((me or {}).get("username") or "").strip()
        except Exception:
            pass
        return sess

    def _tmdb_sync_error(e: Exception) -> str:
        return _tmdb_request_error(e).replace("TMDb check failed", "TMDb connect failed")

    def _tmdb_sync_key_error(api_key: str) -> str:
        return _tmdb_v3_api_key_error(api_key)

    @app.post("/api/tmdb_sync/connect/start", tags=["auth"])
    def api_tmdb_sync_connect_start(request: Request, payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        managed = managed_request(request)
        try:
            cfg = load_config()
            tm = ensure_instance_block(cfg, "tmdb_sync", inst)
            key = str((payload or {}).get("api_key") or "").strip()
            if managed or _looks_masked_secret(key):
                key = str((tm or {}).get("api_key") or "").strip()
            key_error = _tmdb_sync_key_error(key)
            if key_error:
                return {"ok": False, "error": key_error}
            read_token = str((payload or {}).get("read_token") or "").strip()
            if managed or _looks_masked_secret(read_token):
                read_token = str((tm or {}).get("read_token") or "").strip()
            read_error = _tmdb_read_token_error(read_token, key)
            if read_error:
                return {"ok": False, "error": read_error}
            tm["api_key"] = key
            tm["read_token"] = read_token

            if read_token:
                j = _tmdb_v4_request_token(read_token)
            else:
                j = _tmdb_v3_request_token(key)
            token = str((j or {}).get("request_token") or "").strip()
            if not token:
                return {"ok": False, "error": "TMDb did not return a request token"}
            _tmdb_sync_clear_pending(tm)
            tm["_pending_request_token"] = token
            tm["_pending_v4"] = bool(read_token)
            tm["_pending_created_at"] = int(time.time())
            save_config(cfg)

            _probe_bust("tmdb_sync")
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] request_token issued instance={inst} v4={bool(read_token)}")
            auth_url = (
                f"https://www.themoviedb.org/auth/access?request_token={token}"
                if read_token
                else f"https://www.themoviedb.org/authenticate/{token}"
            )
            return {
                "ok": True,
                "request_token": token,
                "auth_url": auth_url,
                "expires_at": (j or {}).get("expires_at"),
                "lists": bool(read_token),
                "instance": inst,
            }
        except Exception as e:
            err = _tmdb_sync_error(e)
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] ERROR connect/start: {err}")
            return {"ok": False, "error": err}

    @app.post("/api/tmdb_sync/connect/finish", tags=["auth"])
    def api_tmdb_sync_connect_finish(request: Request, payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        payload = reconnect_payload(request, "/api/tmdb_sync/connect/finish", payload)
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            tm = ensure_instance_block(cfg, "tmdb_sync", inst)
            key = str((payload or {}).get("api_key") or tm.get("api_key") or "").strip()
            if _looks_masked_secret(key):
                key = str((tm or {}).get("api_key") or "").strip()
            token = str((payload or {}).get("request_token") or tm.get("_pending_request_token") or "").strip()
            if not key:
                return {"ok": False, "error": "Missing api_key"}
            if not token:
                return {"ok": False, "error": "Missing request_token. Click Connect first."}

            sess = _tmdb_sync_complete(cfg, tm, key, token)
            if not sess:
                return {"ok": False, "error": "TMDb did not return a session id. Did you approve the request?"}

            save_config(cfg)
            _probe_bust("tmdb_sync")
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] session created instance={inst} lists={_tmdb_sync_lists_ready(tm)}")
            return {"ok": True, "session_id": sess, "account_id": tm.get("account_id") or "", "lists_ready": _tmdb_sync_lists_ready(tm), "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] ERROR connect/finish: {e}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/tmdb_sync/save", tags=["auth"])
    def api_tmdb_sync_save(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            tm = ensure_instance_block(cfg, "tmdb_sync", inst)
            key = str((payload or {}).get("api_key") or "").strip()
            sess = str((payload or {}).get("session_id") or "").strip()
            if _looks_masked_secret(key):
                key = str((tm or {}).get("api_key") or "").strip()
            if _looks_masked_secret(sess):
                sess = str((tm or {}).get("session_id") or "").strip()
            tm["api_key"] = key
            tm["session_id"] = sess
            if "read_token" in (payload or {}):
                read_token = str((payload or {}).get("read_token") or "").strip()
                if not _looks_masked_secret(read_token):
                    read_error = _tmdb_read_token_error(read_token, key)
                    if read_error:
                        return {"ok": False, "error": read_error, "instance": inst}
                    tm["read_token"] = read_token
            _tmdb_sync_clear_pending(tm)
            save_config(cfg)
            _probe_bust("tmdb_sync")
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] credentials saved instance={inst}")
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] ERROR save: {e}")
            return {"ok": False, "error": "internal"}

    @app.get("/api/tmdb_sync/verify", tags=["auth"])
    def api_tmdb_sync_verify(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            tm = ensure_instance_block(cfg, "tmdb_sync", inst)
            key = str((tm or {}).get("api_key") or "").strip()
            sess = str((tm or {}).get("session_id") or "").strip()
            token = str((tm or {}).get("_pending_request_token") or "").strip()

            if not key:
                return {"ok": True, "connected": False, "pending": bool(token), "error": "Missing api_key", "instance": inst}

            if token:
                try:
                    new_sess = _tmdb_sync_complete(cfg, tm, key, token)
                    if new_sess:
                        save_config(cfg)
                        _probe_bust("tmdb_sync")
                        _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] auto-finish: session created instance={inst}")
                        sess = new_sess
                    else:
                        return {"ok": True, "connected": False, "pending": True, "error": "", "instance": inst}
                except Exception:
                    return {"ok": True, "connected": False, "pending": True, "error": "", "instance": inst}

            if not sess:
                return {"ok": True, "connected": False, "pending": bool(token), "error": "Missing session_id", "instance": inst}

            me = _tmdb_v3_account(key, sess)
            acc_id = str((me or {}).get("id") or "").strip()
            if acc_id and str((tm or {}).get("account_id") or "").strip() != acc_id:
                tm["account_id"] = acc_id
                tm["username"] = str((me or {}).get("username") or "").strip()
                try:
                    save_config(cfg)
                except Exception:
                    pass
            return {"ok": True, "connected": True, "pending": False, "account": {"id": (me or {}).get("id"), "username": (me or {}).get("username")}, "lists_ready": _tmdb_sync_lists_ready(tm), "instance": inst}
        except Exception:
            return {"ok": False, "connected": False, "pending": False, "error": "verify_failed", "instance": inst}

    @app.post("/api/tmdb_sync/disconnect", tags=["auth"])
    def api_tmdb_sync_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "tmdb", inst)
            if conflict is not None:
                return conflict
            tm = ensure_instance_block(cfg, "tmdb_sync", inst)
            tm["api_key"] = ""
            tm["session_id"] = ""
            tm["read_token"] = ""
            tm["access_token"] = ""
            tm.pop("account_id", None)
            tm.pop("account_object_id", None)
            tm.pop("v4_session_ref", None)
            tm.pop("username", None)
            _tmdb_sync_clear_pending(tm)
            save_config(cfg)
            _probe_bust("tmdb_sync")
            _safe_log(log_fn, "TMDB_SYNC", f"[TMDB_SYNC] disconnected instance={inst}")
            return {"ok": True, "instance": inst}
        except Exception:
            return {"ok": False, "error": "disconnect_failed", "instance": inst}

    @app.post("/api/mdblist/save", tags=["auth"])
    def api_mdblist_save(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            provider_auth = _provider_auth()
            method = provider_auth.normalize_auth_method("mdblist", (payload or {}).get("auth_method") or "api_key")
            key = str((payload or {}).get("api_key") or "").strip()
            cfg = load_config()
            m = ensure_instance_block(cfg, "mdblist", inst)
            if method == "api_key":
                if not _looks_masked_secret(key):
                    ok, reason = _validate_mdblist_api_key(key)
                    if not ok:
                        _safe_log(log_fn, "MDBLIST", f"[MDBLIST] api_key validation failed reason={reason} instance={inst}")
                        return {"ok": False, "error": reason, "instance": inst}
                    m["api_key"] = key
                provider_auth.set_active_method("mdblist", m, "api_key")
            else:
                m.pop("client_id", None)
                provider_auth.set_active_method("mdblist", m, "device_code")
            save_config(cfg)
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] auth saved method={method} instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["mdblist"] = (0.0, False)
            return {"ok": True, "instance": inst, "auth_method": method}
        except Exception as e:
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] ERROR save: {e}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/mdblist/device/start", tags=["auth"])
    def api_mdblist_device_start(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().start_device_code("mdblist", cfg, instance_id=inst)
            if isinstance(probe_cache, dict):
                probe_cache["mdblist"] = (0.0, False)
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] device start instance={inst} ok={bool(res.get('ok'))}")
            return res
        except Exception as e:
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] ERROR device start: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/mdblist/device/poll", tags=["auth"])
    def api_mdblist_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code("mdblist", cfg, instance_id=inst, device_code=str((payload or {}).get("device_code") or "").strip() or None)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["mdblist"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] ERROR device poll: {e}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.post("/api/mdblist/refresh", tags=["auth"])
    def api_mdblist_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("mdblist", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["mdblist"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] ERROR refresh: {e}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.get("/api/mdblist/status", tags=["auth"])
    def api_mdblist_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        m = ensure_instance_block(cfg, "mdblist", inst)
        out = _provider_auth().status_for_block("mdblist", m)
        out["instance"] = inst
        return out

    @app.post("/api/mdblist/disconnect", tags=["auth"])
    def api_mdblist_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "mdblist", inst)
            if conflict is not None:
                return conflict
            m = ensure_instance_block(cfg, "mdblist", inst)
            m["api_key"] = ""
            _provider_auth().clear_oauth("mdblist", m)
            save_config(cfg)
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["mdblist"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "MDBLIST", f"[MDBLIST] ERROR disconnect: {e}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/myanimelist/oauth/start", tags=["auth"])
    def api_myanimelist_oauth_start(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_MYANIMELIST as myanimelist_auth

        return myanimelist_auth.start_oauth(instance_id=normalize_instance_id(instance))

    @app.post("/api/myanimelist/oauth/poll", tags=["auth"])
    def api_myanimelist_oauth_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_MYANIMELIST as myanimelist_auth

            res = myanimelist_auth.poll_oauth(flow_id=str(payload.get("flow_id") or ""), instance_id=inst)
            if res.get("status") == "authorized" and isinstance(probe_cache, dict):
                probe_cache["myanimelist"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "MYANIMELIST", f"[MYANIMELIST] ERROR OAuth poll: {type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/myanimelist/oauth/cancel", tags=["auth"])
    def api_myanimelist_oauth_cancel(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_MYANIMELIST as myanimelist_auth

        return myanimelist_auth.cancel_oauth(flow_id=str(payload.get("flow_id") or ""), instance_id=normalize_instance_id(instance))

    @app.post("/api/myanimelist/refresh", tags=["auth"])
    def api_myanimelist_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("myanimelist", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["myanimelist"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "MYANIMELIST", f"[MYANIMELIST] ERROR refresh: {type(e).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.get("/api/myanimelist/status", tags=["auth"])
    def api_myanimelist_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        from providers.auth import _auth_MYANIMELIST as myanimelist_auth

        return myanimelist_auth.account_status(cfg, instance_id=inst)

    @app.post("/api/myanimelist/disconnect", tags=["auth"])
    def api_myanimelist_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "myanimelist", inst)
            if conflict is not None:
                return conflict
            from providers.auth import _auth_MYANIMELIST as myanimelist_auth

            myanimelist_auth.PROVIDER.disconnect(cfg, instance_id=inst)
            _safe_log(log_fn, "MYANIMELIST", f"[MYANIMELIST] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["myanimelist"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "MYANIMELIST", f"[MYANIMELIST] ERROR disconnect: {type(e).__name__}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/wetrakr/oauth/start", tags=["auth"])
    def api_wetrakr_oauth_start(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_WETRAKR as wetrakr_auth

        return wetrakr_auth.start_oauth(instance_id=normalize_instance_id(instance))

    @app.post("/api/wetrakr/oauth/finish", tags=["auth"])
    def api_wetrakr_oauth_finish(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_WETRAKR as wetrakr_auth

            res = wetrakr_auth.finish_oauth(code=str(payload.get("code") or ""), flow_id=str(payload.get("flow_id") or ""), instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["wetrakr"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "WETRAKR", f"[WETRAKR] ERROR OAuth finish: {type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/wetrakr/oauth/cancel", tags=["auth"])
    def api_wetrakr_oauth_cancel(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_WETRAKR as wetrakr_auth

        return wetrakr_auth.cancel_oauth(flow_id=str(payload.get("flow_id") or ""), instance_id=normalize_instance_id(instance))

    @app.post("/api/wetrakr/refresh", tags=["auth"])
    def api_wetrakr_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("wetrakr", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["wetrakr"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "WETRAKR", f"[WETRAKR] ERROR refresh: {type(e).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.get("/api/wetrakr/status", tags=["auth"])
    def api_wetrakr_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        from providers.auth import _auth_WETRAKR as wetrakr_auth

        return wetrakr_auth.account_status(cfg, instance_id=inst)

    @app.post("/api/wetrakr/disconnect", tags=["auth"])
    def api_wetrakr_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "wetrakr", inst)
            if conflict is not None:
                return conflict
            from providers.auth import _auth_WETRAKR as wetrakr_auth

            wetrakr_auth.PROVIDER.disconnect(cfg, instance_id=inst)
            _safe_log(log_fn, "WETRAKR", f"[WETRAKR] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["wetrakr"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "WETRAKR", f"[WETRAKR] ERROR disconnect: {type(e).__name__}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/punchplay/device/start", tags=["auth"])
    def api_punchplay_device_start(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().start_device_code("punchplay", cfg, instance_id=inst)
            if isinstance(probe_cache, dict):
                probe_cache["punchplay"] = (0.0, False)
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] device start instance={inst} ok={bool(res.get('ok'))}")
            return res
        except Exception as e:
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] ERROR device start: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/punchplay/device/poll", tags=["auth"])
    def api_punchplay_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code(
                "punchplay",
                cfg,
                instance_id=inst,
                device_code=str((payload or {}).get("device_code") or "").strip() or None,
            )
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["punchplay"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] ERROR device poll: {e}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.post("/api/punchplay/device/cancel", tags=["auth"])
    def api_punchplay_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_PUNCHPLAY as punchplay_auth

            return punchplay_auth.cancel_device_code(load_config(), instance_id=inst)
        except Exception as e:
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] ERROR device cancel: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/punchplay/refresh", tags=["auth"])
    def api_punchplay_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("punchplay", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["punchplay"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] ERROR refresh: {e}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.get("/api/punchplay/status", tags=["auth"])
    def api_punchplay_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        p = ensure_instance_block(cfg, "punchplay", inst)
        out = _provider_auth().status_for_block("punchplay", p)
        out["instance"] = inst
        return out

    @app.post("/api/punchplay/disconnect", tags=["auth"])
    def api_punchplay_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "punchplay", inst)
            if conflict is not None:
                return conflict
            from providers.auth import _auth_PUNCHPLAY as punchplay_auth

            punchplay_auth.PROVIDER.disconnect(cfg, instance_id=inst)
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["punchplay"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "PUNCHPLAY", f"[PUNCHPLAY] ERROR disconnect: {e}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/movieparadise/device/start", tags=["auth"])
    def api_movieparadise_device_start(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().start_device_code("movieparadise", cfg, instance_id=inst)
            if isinstance(probe_cache, dict):
                probe_cache["movieparadise"] = (0.0, False)
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] device start instance={inst} ok={bool(res.get('ok'))}")
            return res
        except Exception as e:
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] ERROR device start: {type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/movieparadise/device/poll", tags=["auth"])
    def api_movieparadise_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code("movieparadise", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["movieparadise"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] ERROR device poll: {type(e).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.post("/api/movieparadise/device/cancel", tags=["auth"])
    def api_movieparadise_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_MOVIEPARADISE as movieparadise_auth

            return movieparadise_auth.cancel_device_code(load_config(), instance_id=inst)
        except Exception as e:
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] ERROR device cancel: {type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/movieparadise/refresh", tags=["auth"])
    def api_movieparadise_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("movieparadise", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["movieparadise"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] ERROR refresh: {type(e).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.get("/api/movieparadise/status", tags=["auth"])
    def api_movieparadise_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        p = ensure_instance_block(cfg, "movieparadise", inst)
        out = _provider_auth().status_for_block("movieparadise", p)
        out["instance"] = inst
        return out

    @app.post("/api/movieparadise/disconnect", tags=["auth"])
    def api_movieparadise_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "movieparadise", inst)
            if conflict is not None:
                return conflict
            from providers.auth import _auth_MOVIEPARADISE as movieparadise_auth

            movieparadise_auth.PROVIDER.disconnect(cfg, instance_id=inst)
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["movieparadise"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "MOVIEPARADISE", f"[MOVIEPARADISE] ERROR disconnect: {type(e).__name__}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/bingebase/device/start", tags=["auth"])
    def api_bingebase_device_start(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().start_device_code("bingebase", cfg, instance_id=inst)
            if isinstance(probe_cache, dict):
                probe_cache["bingebase"] = (0.0, False)
            _safe_log(log_fn, "BINGEBASE", f"[BINGEBASE] device start instance={inst} ok={bool(res.get('ok'))}")
            return res
        except Exception as e:
            _safe_log(log_fn, "BINGEBASE", f"[BINGEBASE] ERROR device start type={type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/bingebase/device/poll", tags=["auth"])
    def api_bingebase_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code(
                "bingebase",
                cfg,
                instance_id=inst,
                device_code=str((payload or {}).get("device_code") or "").strip() or None,
            )
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["bingebase"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "BINGEBASE", f"[BINGEBASE] ERROR device poll type={type(e).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.post("/api/bingebase/device/cancel", tags=["auth"])
    def api_bingebase_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_BINGEBASE as bingebase_auth

            return bingebase_auth.cancel_device_code(load_config(), instance_id=inst)
        except Exception as e:
            _safe_log(log_fn, "BINGEBASE", f"[BINGEBASE] ERROR device cancel type={type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.get("/api/bingebase/status", tags=["auth"])
    def api_bingebase_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        p = ensure_instance_block(cfg, "bingebase", inst)
        out = _provider_auth().status_for_block("bingebase", p)
        out["instance"] = inst
        return out

    @app.post("/api/bingebase/disconnect", tags=["auth"])
    def api_bingebase_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "bingebase", inst)
            if conflict is not None:
                return conflict
            from providers.auth import _auth_BINGEBASE as bingebase_auth

            bingebase_auth.PROVIDER.disconnect(cfg, instance_id=inst)
            _safe_log(log_fn, "BINGEBASE", f"[BINGEBASE] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["bingebase"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "BINGEBASE", f"[BINGEBASE] ERROR disconnect type={type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/flicklist/save", tags=["auth"])
    def api_flicklist_save(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_FLICKLIST as flicklist_auth

            raw = payload or {}
            cfg = load_config()
            block = ensure_instance_block(cfg, "flicklist", inst)
            client_id = str(raw.get("client_id") or "").strip()
            if client_id:
                block["client_id"] = client_id
            api_key = str(raw.get("api_key") or raw.get("key") or "").strip()
            if not api_key:
                save_config(cfg)
                return {"ok": True, "instance": inst, "client_id_configured": bool(client_id or block.get("client_id"))}
            res = flicklist_auth.save_api_key(cfg, instance_id=inst, api_key=api_key)
            if isinstance(probe_cache, dict):
                probe_cache["flicklist"] = (0.0, False)
            return dict(res)
        except Exception as e:
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] ERROR save: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/flicklist/device/start", tags=["auth"])
    def api_flicklist_device_start(request: Request, payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        payload = reconnect_payload(request, "/api/flicklist/device/start", payload)
        inst = normalize_instance_id(instance)
        try:
            raw = payload or {}
            cfg = load_config()
            block = ensure_instance_block(cfg, "flicklist", inst)
            client_id = str(raw.get("client_id") or "").strip()
            if client_id:
                block["client_id"] = client_id
                save_config(cfg)
            credential = str(raw.get("credential") or "session").strip().lower()
            if credential not in {"key", "session"}:
                credential = "session"
            res = _provider_auth().start_device_code("flicklist", cfg, instance_id=inst, credential=credential)
            if isinstance(probe_cache, dict):
                probe_cache["flicklist"] = (0.0, False)
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] device start instance={inst} ok={bool(res.get('ok'))}")
            return res
        except Exception as e:
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] ERROR device start: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/flicklist/device/poll", tags=["auth"])
    def api_flicklist_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code(
                "flicklist",
                cfg,
                instance_id=inst,
                device_code=str((payload or {}).get("device_code") or "").strip() or None,
            )
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["flicklist"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] ERROR device poll: {e}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.post("/api/flicklist/device/cancel", tags=["auth"])
    def api_flicklist_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            from providers.auth import _auth_FLICKLIST as flicklist_auth

            return flicklist_auth.cancel_device_code(load_config(), instance_id=inst)
        except Exception as e:
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] ERROR device cancel: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/flicklist/refresh", tags=["auth"])
    def api_flicklist_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("flicklist", cfg, instance_id=inst)
            if res.get("ok") and isinstance(probe_cache, dict):
                probe_cache["flicklist"] = (0.0, False)
            return res
        except Exception as e:
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] ERROR refresh: {e}")
            return {"ok": False, "status": "internal", "instance": inst}

    @app.get("/api/flicklist/status", tags=["auth"])
    def api_flicklist_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        p = ensure_instance_block(cfg, "flicklist", inst)
        out = _provider_auth().status_for_block("flicklist", p)
        out["instance"] = inst
        return out

    @app.post("/api/flicklist/disconnect", tags=["auth"])
    def api_flicklist_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "flicklist", inst)
            if conflict is not None:
                return conflict
            from providers.auth import _auth_FLICKLIST as flicklist_auth

            flicklist_auth.PROVIDER.disconnect(cfg, instance_id=inst)
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["flicklist"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "FLICKLIST", f"[FLICKLIST] ERROR disconnect: {e}")
            return {"ok": False, "error": "internal", "instance": inst}

    @app.post("/api/publicmetadb/save", tags=["auth"])
    def api_publicmetadb_save(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        try:
            key = str((payload or {}).get("api_key") or "").strip()
            cfg = load_config()
            p = ensure_instance_block(cfg, "publicmetadb", instance)
            if key:
                if _looks_masked_secret(key):
                    key = ""
                else:
                    base_url = str(p.get("base_url") or "https://publicmetadb.com").strip().rstrip("/")
                    ok, reason = _validate_publicmetadb_api_key(key, base_url=base_url)
                    if not ok:
                        _safe_log(log_fn, "PUBLICMETADB", f"[PUBLICMETADB] api_key validation failed reason={reason} instance={normalize_instance_id(instance)}")
                        return {"ok": False, "error": reason, "instance": normalize_instance_id(instance)}
                    p["api_key"] = key
            p.setdefault("base_url", "https://publicmetadb.com")
            save_config(cfg)
            _safe_log(log_fn, "PUBLICMETADB", f"[PUBLICMETADB] api_key saved instance={normalize_instance_id(instance)}")
            if isinstance(probe_cache, dict):
                probe_cache["publicmetadb"] = (0.0, False)
            return {"ok": True, "instance": normalize_instance_id(instance)}
        except Exception as e:
            _safe_log(log_fn, "PUBLICMETADB", f"[PUBLICMETADB] ERROR save: {e}")
            return {"ok": False, "error": "internal"}

    @app.get("/api/publicmetadb/status", tags=["auth"])
    def api_publicmetadb_status(instance: str | None = Query(None)) -> dict[str, Any]:
        cfg = load_config()
        p = ensure_instance_block(cfg, "publicmetadb", instance)
        key = str(p.get("api_key") or "").strip()
        if not key:
            return {"connected": False, "instance": normalize_instance_id(instance), "reason": "api_key_required"}
        ok, reason = _validate_publicmetadb_api_key(
            key,
            base_url=str(p.get("base_url") or "https://publicmetadb.com").strip().rstrip("/"),
        )
        return {"connected": bool(ok), "instance": normalize_instance_id(instance), **({} if ok else {"reason": reason})}

    @app.post("/api/publicmetadb/disconnect", tags=["auth"])
    def api_publicmetadb_disconnect(instance: str | None = Query(None)) -> Any:
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "publicmetadb", normalize_instance_id(instance))
            if conflict is not None:
                return conflict
            p = ensure_instance_block(cfg, "publicmetadb", instance)
            p["api_key"] = ""
            save_config(cfg)
            _safe_log(log_fn, "PUBLICMETADB", f"[PUBLICMETADB] disconnected instance={normalize_instance_id(instance)}")
            if isinstance(probe_cache, dict):
                probe_cache["publicmetadb"] = (0.0, False)
            return {"ok": True, "instance": normalize_instance_id(instance)}
        except Exception as e:
            _safe_log(log_fn, "PUBLICMETADB", f"[PUBLICMETADB] ERROR disconnect: {e}")
            return {"ok": False, "error": "internal"}

    # NUVIO
    def _nuvio_client(cfg: dict[str, Any], inst: str):
        from providers.auth._auth_NUVIO import NuvioClient

        return NuvioClient(cfg, instance_id=inst)

    def _nuvio_error(e: Exception) -> str:
        name = e.__class__.__name__
        if name == "NuvioTokenRefreshError":
            return "token_refresh_failed"
        if name == "NuvioAuthError":
            return "authentication_failed"
        if name == "NuvioProfileUnavailable":
            return "profile_unavailable"
        if name == "NuvioInvalidResponse":
            code = str(e or "").strip()
            allowed = {
                "anonymous_session_not_object",
                "exchange_not_object",
                "invalid_expiry",
                "invalid_json",
                "invalid_poll_interval",
                "invalid_profile_id",
                "invalid_response",
                "missing_access_token",
                "missing_code_or_qr_content",
                "missing_refresh_token",
                "poll_session_not_list_object",
                "profile_not_object",
                "profiles_not_list",
                "start_session_not_list_object",
            }
            return code if code in allowed else "invalid_response"
        if name == "NuvioServiceUnavailable":
            return "service_unavailable"
        if name == "NuvioDiscoveryError":
            return _nuvio_discovery_error(e)
        return "internal"

    _NUVIO_DISCOVERY_ERRORS: dict[str, str] = {
        "connection_failed": "connection_failed",
        "disconnect_first": "disconnect_first",
        "http_error": "http_error",
        "invalid_document": "invalid_document",
        "invalid_url": "invalid_url",
        "missing_configuration": "missing_configuration",
        "not_self_hosted": "not_self_hosted",
        "official_server": "official_server",
        "response_too_large": "response_too_large",
        "tv_login_unsupported": "tv_login_unsupported",
        "unsupported_version": "unsupported_version",
        "wrong_service": "wrong_service",
    }

    def _nuvio_discovery_error(e: Exception) -> str:
        return _NUVIO_DISCOVERY_ERRORS.get(str(e or "").strip(), "discovery_failed")

    def _nuvio_public_error() -> str:
        return "nuvio_request_failed"

    @app.post("/api/nuvio/server", tags=["auth"])
    def api_nuvio_server(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth._auth_NUVIO import NuvioDiscoveryError, configure_server

        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = configure_server(
                cfg,
                instance_id=inst,
                server_mode=(payload or {}).get("server_mode"),
                base_url=(payload or {}).get("base_url"),
            )
            _probe_bust("nuvio")
            _safe_log(log_fn, "NUVIO", f"[NUVIO] server set instance={inst} mode={res.get('server_mode')}")
            return res
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] server set failed reason={_nuvio_error(e)} instance={inst}")
            if isinstance(e, NuvioDiscoveryError):
                return {"ok": False, "error": _nuvio_discovery_error(e), "instance": inst}
            return {"ok": False, "error": _nuvio_public_error(), "instance": inst}

    @app.post("/api/nuvio/device/start", tags=["auth"])
    def api_nuvio_device_start(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            redirect = str((payload or {}).get("redirect_base_url") or "").strip() or None
            res = _provider_auth().start_device_code("nuvio", cfg, instance_id=inst, redirect_base_url=redirect)
            _safe_log(log_fn, "NUVIO", f"[NUVIO] device login started instance={inst}")
            return res
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] device start failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "error": _nuvio_public_error(), "instance": inst}

    @app.post("/api/nuvio/device/poll", tags=["auth"])
    def api_nuvio_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code("nuvio", cfg, instance_id=inst)
            return res
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] device poll failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "status": _nuvio_public_error(), "instance": inst}

    @app.post("/api/nuvio/device/finish", tags=["auth"])
    def api_nuvio_device_finish(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _nuvio_client(cfg, inst).exchange_tv_login_session(cfg)
            _probe_bust("nuvio")
            _safe_log(log_fn, "NUVIO", f"[NUVIO] device login completed instance={inst}")
            return {"ok": True, "status": "ok", "instance": inst, "expires_at": res.get("expires_at"), "profiles": res.get("profiles") or []}
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] device finish failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "status": _nuvio_public_error(), "instance": inst}

    @app.get("/api/nuvio/status", tags=["auth"])
    def api_nuvio_status(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth._auth_NUVIO import provider_block

        cfg = load_config()
        inst = normalize_instance_id(instance)
        out = _provider_auth().status_for_block("nuvio", provider_block(cfg, inst))
        out["instance"] = inst
        return out

    @app.get("/api/nuvio/profiles", tags=["auth"])
    def api_nuvio_profiles(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            profiles = _nuvio_client(cfg, inst).pull_profiles(cfg, refresh=True)
            return {"ok": True, "instance": inst, "profiles": profiles}
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] profiles failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "error": _nuvio_public_error(), "instance": inst, "profiles": []}

    @app.post("/api/nuvio/profile/select", tags=["auth"])
    def api_nuvio_profile_select(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            selected = _nuvio_client(cfg, inst).select_profile(cfg, (payload or {}).get("profile_id"))
            _probe_bust("nuvio")
            _safe_log(log_fn, "NUVIO", f"[NUVIO] profile selected instance={inst} profile_id={selected.get('profile_id')}")
            return {
                "ok": True,
                "instance": inst,
                "profile": selected,
                "profile_id": selected.get("profile_id"),
                "profile_name": selected.get("name") or "",
            }
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] profile select failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "error": _nuvio_public_error(), "instance": inst}

    @app.post("/api/nuvio/refresh", tags=["auth"])
    def api_nuvio_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("nuvio", cfg, instance_id=inst)
            if res.get("ok"):
                _probe_bust("nuvio")
            return {k: v for k, v in res.items() if k not in {"access_token", "refresh_token"}}
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] refresh failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "status": _nuvio_public_error(), "instance": inst}

    @app.post("/api/nuvio/disconnect", tags=["auth"])
    def api_nuvio_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "nuvio", inst)
            if conflict is not None:
                return conflict
            block = ensure_instance_block(cfg, "nuvio", inst)
            _provider_auth().clear_oauth("nuvio", block)
            save_config(cfg)
            _probe_bust("nuvio")
            _safe_log(log_fn, "NUVIO", f"[NUVIO] disconnected instance={inst}")
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "NUVIO", f"[NUVIO] disconnect failed reason={_nuvio_error(e)} instance={inst}")
            return {"ok": False, "error": _nuvio_public_error(), "instance": inst}

    # SILO
    def _silo_client(cfg: dict[str, Any], inst: str):
        from providers.auth._auth_SILO import SiloClient

        return SiloClient(cfg, instance_id=inst)

    _SILO_PUBLIC_ERRORS: tuple[str, ...] = (
        "authentication_failed",
        "connection_failed",
        "device_login_unavailable",
        "disconnect_first",
        "http_error",
        "invalid_pin",
        "invalid_profile",
        "invalid_response",
        "invalid_url",
        "missing_authentication",
        "not_silo",
        "pin_failed",
        "pin_locked",
        "pin_required",
        "profile_unavailable",
        "profile_verification_required",
        "rate_limited",
        "reconnect_required",
        "service_unavailable",
        "ssl_error",
    )

    def _silo_error(e: Exception) -> str:
        code = str(e or "").strip()
        if e.__class__.__name__ == "SiloServiceUnavailable":
            return "service_unavailable"
        return next((public for public in _SILO_PUBLIC_ERRORS if public == code), "silo_request_failed")

    @app.post("/api/silo/server", tags=["auth"])
    def api_silo_server(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _silo_client(cfg, inst).configure_server(cfg, (payload or {}).get("server_url"), (payload or {}).get("verify_ssl"))
            _probe_bust("silo")
            return res
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] server check failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst}

    @app.post("/api/silo/device/start", tags=["auth"])
    def api_silo_device_start(request: Request, payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        payload = reconnect_payload(request, "/api/silo/device/start", payload)
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().start_device_code(
                "silo",
                cfg,
                instance_id=inst,
                server_url=(payload or {}).get("server_url"),
                verify_ssl=(payload or {}).get("verify_ssl"),
            )
            _safe_log(log_fn, "SILO", f"[SILO] device login started instance={inst}")
            return res
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] device start failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst}

    @app.post("/api/silo/device/poll", tags=["auth"])
    def api_silo_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code("silo", cfg, instance_id=inst)
            if res.get("ok"):
                _probe_bust("silo")
                _safe_log(log_fn, "SILO", f"[SILO] device login completed instance={inst}")
            return res
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] device poll failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "status": _silo_error(e), "instance": inst}

    @app.post("/api/silo/device/cancel", tags=["auth"])
    def api_silo_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            return _silo_client(cfg, inst).cancel_device_login(cfg)
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] device cancel failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst}

    @app.get("/api/silo/status", tags=["auth"])
    def api_silo_status(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth._auth_SILO import provider_block

        cfg = load_config()
        inst = normalize_instance_id(instance)
        out = _provider_auth().status_for_block("silo", provider_block(cfg, inst))
        out["instance"] = inst
        return out

    @app.get("/api/silo/profiles", tags=["auth"])
    def api_silo_profiles(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            profiles = _silo_client(cfg, inst).list_profiles()
            return {"ok": True, "instance": inst, "profiles": profiles}
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] profiles failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst, "profiles": []}

    @app.get("/api/silo/users", tags=["auth"])
    def api_silo_users(instance: str | None = Query(None), accounts: bool = Query(False)) -> dict[str, Any]:
        from providers.auth._auth_SILO import provider_block

        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            own = str(provider_block(cfg, inst).get("profile_id") or "")
            client = _silo_client(cfg, inst)
            rows = client.list_profiles()
            users = [{"id": p["id"], "username": p["name"], "has_pin": p["has_pin"], "is_child": p["is_child"], "is_primary": p["is_primary"],
                      "connected": p["id"] == own} for p in rows]
            try:
                others = client.list_other_account_profiles() if accounts else []
            except Exception as e:
                others = []
                _safe_log(log_fn, "SILO", f"[SILO] other accounts unavailable reason={_silo_error(e)} instance={inst}")
            users += [{"id": p["id"], "username": p["name"], "has_pin": False, "is_child": p["is_child"], "is_primary": p["is_primary"],
                       "connected": False, "account": p["account_username"], "account_user_id": p["account_user_id"]} for p in others]
            return {"ok": True, "instance": inst, "users": users}
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] users failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst, "users": []}

    @app.get("/api/silo/libraries", tags=["media providers"])
    def api_silo_libraries(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.sync._mod_SILO import SILOModule
        from providers.sync.silo._common import list_libraries

        inst = normalize_instance_id(instance)
        try:
            rows = list_libraries(SILOModule({**load_config(), "_cw_provider_instance": inst}))
            return {"ok": True, "instance": inst, "libraries": rows}
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] libraries failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst, "libraries": []}

    @app.post("/api/silo/profile/select", tags=["auth"])
    def api_silo_profile_select(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            selected = _silo_client(cfg, inst).select_profile(cfg, (payload or {}).get("profile_id"), (payload or {}).get("pin"))
            _probe_bust("silo")
            _safe_log(log_fn, "SILO", f"[SILO] profile selected instance={inst}")
            return {"ok": True, "instance": inst, "profile": selected, "profile_id": selected.get("id"), "profile_name": selected.get("name") or ""}
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] profile select failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst}

    @app.post("/api/silo/refresh", tags=["auth"])
    def api_silo_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("silo", cfg, instance_id=inst, force=True)
            _probe_bust("silo")
            return {k: v for k, v in res.items() if k not in {"access_token", "refresh_token"}}
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] refresh failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "status": _silo_error(e), "instance": inst}

    @app.post("/api/silo/disconnect", tags=["auth"])
    def api_silo_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "silo", inst)
            if conflict is not None:
                return conflict
            _silo_client(cfg, inst).disconnect(cfg)
            _probe_bust("silo")
            _safe_log(log_fn, "SILO", f"[SILO] disconnected instance={inst}")
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "SILO", f"[SILO] disconnect failed reason={_silo_error(e)} instance={inst}")
            return {"ok": False, "error": _silo_error(e), "instance": inst}


    def _tofa_client(cfg: dict[str, Any], inst: str):
        from providers.auth._auth_TOFA import TofaClient

        return TofaClient(cfg, instance_id=inst)

    _TOFA_PUBLIC_ERRORS: tuple[str, ...] = (
        "authentication_failed",
        "connection_failed",
        "disconnect_first",
        "http_error",
        "invalid_connect_url",
        "invalid_pin",
        "invalid_profile",
        "invalid_response",
        "invalid_url",
        "missing_authentication",
        "not_tofa",
        "pin_failed",
        "pin_locked",
        "pin_required",
        "profile_locked",
        "profile_unavailable",
        "rate_limited",
        "reconnect_required",
        "server_unclaimed",
        "service_unavailable",
        "ssl_error",
    )

    def _tofa_error(e: Exception) -> str:
        code = str(e or "").strip()
        if e.__class__.__name__ == "TofaServiceUnavailable":
            return "service_unavailable"
        return next((public for public in _TOFA_PUBLIC_ERRORS if public == code), "tofa_request_failed")

    @app.post("/api/tofa/server", tags=["auth"])
    def api_tofa_server(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _tofa_client(cfg, inst).configure_server(cfg, (payload or {}).get("server_url"), (payload or {}).get("verify_ssl"))
            _probe_bust("tofa")
            return res
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] server check failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst}

    @app.post("/api/tofa/device/start", tags=["auth"])
    def api_tofa_device_start(request: Request, payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        payload = reconnect_payload(request, "/api/tofa/device/start", payload)
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().start_device_code(
                "tofa",
                cfg,
                instance_id=inst,
                server_url=(payload or {}).get("server_url"),
                verify_ssl=(payload or {}).get("verify_ssl"),
            )
            _safe_log(log_fn, "TOFA", f"[TOFA] device login started instance={inst}")
            return res
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] device start failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst}

    @app.post("/api/tofa/device/poll", tags=["auth"])
    def api_tofa_device_poll(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().poll_device_code("tofa", cfg, instance_id=inst)
            if res.get("ok"):
                _probe_bust("tofa")
                _safe_log(log_fn, "TOFA", f"[TOFA] device login completed instance={inst}")
            return res
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] device poll failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "status": _tofa_error(e), "instance": inst}

    @app.post("/api/tofa/device/cancel", tags=["auth"])
    def api_tofa_device_cancel(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            return _tofa_client(cfg, inst).cancel_device_login(cfg)
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] device cancel failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst}

    @app.get("/api/tofa/status", tags=["auth"])
    def api_tofa_status(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth._auth_TOFA import provider_block

        cfg = load_config()
        inst = normalize_instance_id(instance)
        out = _provider_auth().status_for_block("tofa", provider_block(cfg, inst))
        out["instance"] = inst
        return out

    @app.get("/api/tofa/profiles", tags=["auth"])
    def api_tofa_profiles(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            profiles = _tofa_client(cfg, inst).list_profiles()
            return {"ok": True, "instance": inst, "profiles": profiles}
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] profiles failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst, "profiles": []}

    @app.get("/api/tofa/users", tags=["auth"])
    def api_tofa_users(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth._auth_TOFA import provider_block

        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            own = str(provider_block(cfg, inst).get("profile_id") or "")
            client = _tofa_client(cfg, inst)
            rows = client.list_profiles()
            users = [{"id": p["id"], "username": p["name"], "has_pin": p["has_pin"], "is_child": p["is_child"], "is_primary": p["is_primary"],
                      "connected": p["id"] == own} for p in rows]
            shared_error = ""
            try:
                guests = client.shared_profiles()
            except Exception as e:
                guests, shared_error = [], _tofa_error(e)
                _safe_log(log_fn, "TOFA", f"[TOFA] shared users failed reason={shared_error} instance={inst}")
            users.extend({"id": p["id"], "username": p["username"], "has_pin": False, "is_child": p["is_child"], "is_primary": p["is_primary"],
                          "connected": False, "shared": True, "user_id": p["user_id"]} for p in guests)
            out = {"ok": True, "instance": inst, "users": users}
            if shared_error:
                out["shared_error"] = shared_error
            return out
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] users failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst, "users": []}

    @app.get("/api/tofa/libraries", tags=["media providers"])
    def api_tofa_libraries(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.sync._mod_TOFA import TOFAModule
        from providers.sync.tofa._common import list_libraries

        inst = normalize_instance_id(instance)
        try:
            rows = list_libraries(TOFAModule({**load_config(), "_cw_provider_instance": inst}))
            return {"ok": True, "instance": inst, "libraries": rows}
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] libraries failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst, "libraries": []}

    @app.get("/api/tofa/watched-rule", tags=["media providers"])
    def api_tofa_watched_rule(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.sync._mod_TOFA import TOFAModule
        from providers.sync.tofa._common import watched_rule

        inst = normalize_instance_id(instance)
        try:
            rule = watched_rule(TOFAModule({**load_config(), "_cw_provider_instance": inst}))
            return {"ok": True, "instance": inst, **rule}
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] watched rule read failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst}

    @app.post("/api/tofa/watched-rule", tags=["media providers"])
    def api_tofa_watched_rule_set(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.sync._mod_TOFA import TOFAModule
        from providers.sync.tofa._common import set_watched_rule

        inst = normalize_instance_id(instance)
        try:
            rule = set_watched_rule(TOFAModule({**load_config(), "_cw_provider_instance": inst}), (payload or {}).get("percent"))
            _safe_log(log_fn, "TOFA", f"[TOFA] watched rule set to {rule['percent']}% instance={inst}")
            return {"ok": True, "instance": inst, **rule}
        except Exception as e:
            reason = str(e)
            if reason == "tofa_watched_rule_invalid_percent":
                code = "tofa_watched_rule_invalid_percent"
            elif reason == "tofa_watched_rule_not_saved":
                code = "tofa_watched_rule_not_saved"
            else:
                code = _tofa_error(e)
            _safe_log(log_fn, "TOFA", f"[TOFA] watched rule set failed reason={code} instance={inst}")
            return {"ok": False, "error": code, "instance": inst}

    @app.post("/api/tofa/profile/select", tags=["auth"])
    def api_tofa_profile_select(payload: dict[str, Any] = Body(default_factory=dict), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            selected = _tofa_client(cfg, inst).select_profile(cfg, (payload or {}).get("profile_id"), (payload or {}).get("pin"))
            _probe_bust("tofa")
            _safe_log(log_fn, "TOFA", f"[TOFA] profile selected instance={inst}")
            return {"ok": True, "instance": inst, "profile": selected, "profile_id": selected.get("id"), "profile_name": selected.get("name") or ""}
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] profile select failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst}

    @app.post("/api/tofa/refresh", tags=["auth"])
    def api_tofa_refresh(instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            res = _provider_auth().refresh_token("tofa", cfg, instance_id=inst, force=True)
            _probe_bust("tofa")
            return {k: v for k, v in res.items() if k not in {"access_token", "refresh_token"}}
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] refresh failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "status": _tofa_error(e), "instance": inst}

    @app.post("/api/tofa/disconnect", tags=["auth"])
    def api_tofa_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "tofa", inst)
            if conflict is not None:
                return conflict
            _tofa_client(cfg, inst).disconnect(cfg)
            _probe_bust("tofa")
            _safe_log(log_fn, "TOFA", f"[TOFA] disconnected instance={inst}")
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "TOFA", f"[TOFA] disconnect failed reason={_tofa_error(e)} instance={inst}")
            return {"ok": False, "error": _tofa_error(e), "instance": inst}


    # TAUTULLI
    @app.post("/api/tautulli/save", tags=["auth"])
    def api_tautulli_save(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        server = str((payload or {}).get("server_url") or (payload or {}).get("server") or "").strip().rstrip("/")
        key_in = str((payload or {}).get("api_key") or (payload or {}).get("key") or "").strip()
        user_id = str((payload or {}).get("user_id") or ((payload or {}).get("history") or {}).get("user_id") or "").strip()

        if server and not server.startswith(("http://", "https://")):
            server = "http://" + server

        cfg = load_config()
        t = ensure_instance_block(cfg, "tautulli", inst)

        if server:
            t["server_url"] = server
        if key_in and key_in not in ("••••••••", "********", "**********"):
            t["api_key"] = key_in

        t.setdefault("history", {})
        if (
            "user_id" in (payload or {})
            or (
                "history" in (payload or {})
                and isinstance((payload or {}).get("history"), dict)
                and "user_id" in (((payload or {}).get("history") or {}))
            )
        ):
            t["history"]["user_id"] = user_id

        final_server = str(t.get("server_url") or "").strip()
        final_key = str(t.get("api_key") or "").strip()

        if not final_server:
            raise HTTPException(status_code=400, detail="server_url required")
        if not final_key:
            raise HTTPException(status_code=400, detail="api_key required")
        ok, reason = _validate_tautulli_credentials(final_server, final_key, verify_ssl=coerce_bool(t.get("verify_ssl", True), True))
        if not ok:
            _safe_log(log_fn, "TAUTULLI", f"[TAUTULLI] validation failed reason={reason} instance={inst}")
            return {"ok": False, "error": reason, "instance": inst}

        save_config(cfg)
        _safe_log(log_fn, "TAUTULLI", f"[TAUTULLI] saved instance={inst}")
        if isinstance(probe_cache, dict):
            probe_cache["tautulli"] = (0.0, False)
        return {"ok": True, "server_url": final_server, "has_key": bool(final_key), "instance": inst}

    @app.get("/api/tautulli/status", tags=["auth"])
    def api_tautulli_status(instance: str | None = Query(None), verify: int | None = Query(None)) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        t = ensure_instance_block(cfg, "tautulli", inst)

        server = str(t.get("server_url") or "").strip().rstrip("/")
        key = str(t.get("api_key") or "").strip()
        if not server or not key:
            return {"connected": False, "instance": inst}

        if not verify:
            return {"connected": True, "instance": inst}

        ok, reason = _validate_tautulli_credentials(
            server,
            key,
            timeout=float(t.get("timeout", 10) or 10),
            verify_ssl=coerce_bool(t.get("verify_ssl", True), True),
        )
        return {"connected": bool(ok), "instance": inst, **({} if ok else {"reason": reason})}

    @app.post("/api/tautulli/disconnect", tags=["auth"])
    def api_tautulli_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "tautulli", inst)
            if conflict is not None:
                return conflict
            t = ensure_instance_block(cfg, "tautulli", inst)
            t["server_url"] = ""
            t["api_key"] = ""
            save_config(cfg)
            _safe_log(log_fn, "TAUTULLI", f"[TAUTULLI] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["tautulli"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "TAUTULLI", f"[TAUTULLI] ERROR disconnect: {e}")
            return {"ok": False, "error": "disconnect_failed", "instance": inst}


    # TRACEARR
    @app.post("/api/tracearr/save", tags=["auth"])
    def api_tracearr_save(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_TRACEARR as tracearr_auth

        inst = normalize_instance_id(instance)
        raw = payload or {}
        server = tracearr_auth.normalize_server_url(raw.get("server_url") or raw.get("server") or "")
        key_in = str(raw.get("api_key") or raw.get("key") or "").strip()
        history_raw = raw.get("history")
        history_in: dict[str, Any] = history_raw if isinstance(history_raw, dict) else {}
        user_touched = "user_id" in raw or "user_id" in history_in
        user_id = str(raw.get("user_id") or history_in.get("user_id") or "").strip()

        cfg = load_config()
        t = ensure_instance_block(cfg, "tracearr", inst)

        if server:
            t["server_url"] = server
        if key_in and not set(key_in) <= {"*", "•"}:
            t["api_key"] = key_in
        if user_touched:
            t.setdefault("history", {})
            t["history"]["user_id"] = user_id

        final_server = str(t.get("server_url") or "").strip()
        final_key = str(t.get("api_key") or "").strip()

        if not final_server:
            return {"ok": False, "error": "server_url_required", "instance": inst}
        if not final_key:
            return {"ok": False, "error": "api_key_required", "instance": inst}
        ok, reason = tracearr_auth.validate_credentials(
            final_server,
            final_key,
            timeout=float(t.get("timeout", 12.0) or 12.0),
            verify_ssl=coerce_bool(t.get("verify_ssl", True), True),
        )
        if not ok:
            _safe_log(log_fn, "TRACEARR", f"[TRACEARR] validation failed reason={reason} instance={inst}")
            return {"ok": False, "error": reason, "instance": inst}

        save_config(cfg)
        _safe_log(log_fn, "TRACEARR", f"[TRACEARR] saved instance={inst}")
        if isinstance(probe_cache, dict):
            probe_cache["tracearr"] = (0.0, False)
        return {"ok": True, "server_url": final_server, "has_key": True, "instance": inst}

    @app.get("/api/tracearr/status", tags=["auth"])
    def api_tracearr_status(instance: str | None = Query(None), verify: int | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_TRACEARR as tracearr_auth

        inst = normalize_instance_id(instance)
        cfg = load_config()
        t = ensure_instance_block(cfg, "tracearr", inst)
        if not tracearr_auth.is_configured(t):
            return {"connected": False, "instance": inst}
        if not verify:
            return {"connected": True, "instance": inst}

        ok, reason = tracearr_auth.validate_credentials(
            str(t.get("server_url") or ""),
            str(t.get("api_key") or ""),
            timeout=float(t.get("timeout", 10) or 10),
            verify_ssl=coerce_bool(t.get("verify_ssl", True), True),
        )
        return {"connected": bool(ok), "instance": inst, **({} if ok else {"reason": reason})}

    @app.get("/api/tracearr/users", tags=["auth"])
    def api_tracearr_users(instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_TRACEARR as tracearr_auth

        inst = normalize_instance_id(instance)
        cfg = load_config()
        t = ensure_instance_block(cfg, "tracearr", inst)
        if not tracearr_auth.is_configured(t):
            return {"ok": False, "error": "not_configured", "users": [], "instance": inst}
        users, reason = tracearr_auth.list_users(
            str(t.get("server_url") or ""),
            str(t.get("api_key") or ""),
            timeout=float(t.get("timeout", 10) or 10),
            verify_ssl=coerce_bool(t.get("verify_ssl", True), True),
        )
        selected = str(((t.get("history") or {}) if isinstance(t.get("history"), dict) else {}).get("user_id") or "")
        return {"ok": not reason, **({"error": reason} if reason else {}), "users": users, "selected": selected, "instance": inst}

    @app.post("/api/tracearr/disconnect", tags=["auth"])
    def api_tracearr_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "tracearr", inst)
            if conflict is not None:
                return conflict
            t = ensure_instance_block(cfg, "tracearr", inst)
            t["server_url"] = ""
            t["api_key"] = ""
            save_config(cfg)
            _safe_log(log_fn, "TRACEARR", f"[TRACEARR] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["tracearr"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "TRACEARR", f"[TRACEARR] ERROR disconnect: {e}")
            return {"ok": False, "error": "disconnect_failed", "instance": inst}

    # CROSSWATCH FETCHER
    @app.get("/api/fetcher/status", tags=["auth"])
    def api_fetcher_status(instance: str | None = Query(None)) -> dict[str, Any]:
        from services.fetcher import block_of, is_configured

        inst = normalize_instance_id(instance)
        return {"connected": is_configured(block_of(load_config(), inst)), "instance": inst}

    @app.post("/api/fetcher/disconnect", tags=["auth"])
    def api_fetcher_disconnect(instance: str | None = Query(None)) -> Any:
        from services.fetcher import remove_browser

        inst = normalize_instance_id(instance)
        conflict = usage_conflict_response(load_config(), "fetcher", inst)
        if conflict is not None:
            return conflict
        remove_browser(inst)
        _safe_log(log_fn, "FETCHER", f"[FETCHER] disconnected instance={inst}")
        if isinstance(probe_cache, dict):
            probe_cache["fetcher"] = (0.0, False)
        return {"ok": True, "instance": inst}

    # FLOPPY
    @app.post("/api/floppy/save", tags=["auth"])
    def api_floppy_save(payload: dict[str, Any] = Body(...), instance: str | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_FLOPPY as floppy_auth

        inst = normalize_instance_id(instance)
        raw = payload or {}
        server_in = floppy_auth.normalize_server_url(raw.get("server_url") or raw.get("server") or "")
        token_in = str(raw.get("api_token") or raw.get("token") or "").strip()
        token_masked = token_in in ("••••••••", "********", "**********") or bool(token_in and set(token_in) <= {"*"})

        cfg = load_config()
        current = ensure_instance_block(cfg, "floppy", inst)
        final_server = server_in or floppy_auth.normalize_server_url(current.get("server_url"))
        final_token = str(current.get("api_token") or "").strip() if token_masked or not token_in else token_in
        verify_ssl = coerce_bool(raw.get("verify_ssl", current.get("verify_ssl", False)), False)

        if not final_server:
            return {"ok": False, "error": "server_url_required", "instance": inst}
        if not final_token:
            return {"ok": False, "error": "api_token_required", "instance": inst}

        ok, reason = floppy_auth.validate_credentials(
            final_server,
            final_token,
            timeout=float(current.get("timeout", 12.0) or 12.0),
            verify_ssl=verify_ssl,
        )
        if not ok:
            _safe_log(log_fn, "FLOPPY", f"[FLOPPY] validation failed reason={reason} instance={inst}")
            return {"ok": False, "error": reason, "instance": inst}

        current["server_url"] = final_server
        current["api_token"] = final_token
        current["verify_ssl"] = verify_ssl
        save_config(cfg)
        _safe_log(log_fn, "FLOPPY", f"[FLOPPY] saved instance={inst}")
        if isinstance(probe_cache, dict):
            probe_cache["floppy"] = (0.0, False)
        return {"ok": True, "server_url": final_server, "has_token": True, "verify_ssl": verify_ssl, "instance": inst}

    @app.get("/api/floppy/status", tags=["auth"])
    def api_floppy_status(instance: str | None = Query(None), verify: int | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_FLOPPY as floppy_auth

        inst = normalize_instance_id(instance)
        cfg = load_config()
        f = ensure_instance_block(cfg, "floppy", inst)
        server = floppy_auth.normalize_server_url(f.get("server_url"))
        token = str(f.get("api_token") or "").strip()
        if not server or not token:
            return {"connected": False, "instance": inst}
        if not verify:
            return {"connected": True, "server_url": server, "has_token": True, "verify_ssl": coerce_bool(f.get("verify_ssl", False), False), "instance": inst}
        ok, reason = floppy_auth.validate_credentials(
            server,
            token,
            timeout=float(f.get("timeout", 12.0) or 12.0),
            verify_ssl=coerce_bool(f.get("verify_ssl", False), False),
        )
        return {"connected": bool(ok), "server_url": server, "has_token": True, "verify_ssl": coerce_bool(f.get("verify_ssl", False), False), "instance": inst, **({} if ok else {"reason": reason})}

    @app.post("/api/floppy/disconnect", tags=["auth"])
    def api_floppy_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "floppy", inst)
            if conflict is not None:
                return conflict
            f = ensure_instance_block(cfg, "floppy", inst)
            f["server_url"] = ""
            f["api_token"] = ""
            save_config(cfg)
            _safe_log(log_fn, "FLOPPY", f"[FLOPPY] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["floppy"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "FLOPPY", f"[FLOPPY] ERROR disconnect: {e}")
            return {"ok": False, "error": "disconnect_failed", "instance": inst}



    # SCROB
    @app.post("/api/scrob/save", tags=["auth"])
    def api_scrob_save(
        payload: dict[str, Any] = Body(...),
        instance: str | None = Query(None),
        validate_only: bool = Query(False),
    ) -> dict[str, Any]:
        from providers.auth import _auth_SCROB as scrob_auth

        inst = normalize_instance_id(instance)
        raw = payload or {}
        validate_only = bool(validate_only or raw.get("validate_only") or raw.get("dry_run"))
        server_in = scrob_auth.normalize_server_url(raw.get("server_url") or raw.get("server") or "")
        key_in = str(raw.get("api_key") or raw.get("key") or "").strip()
        user_in = str(raw.get("username") or "").strip()
        pass_in = str(raw.get("password") or "")
        totp_in = str(raw.get("totp_code") or "").strip()

        def _masked(value: str) -> bool:
            return value in ("\u2022\u2022\u2022\u2022\u2022\u2022\u2022\u2022", "********", "**********") or bool(value and set(value) <= {"*"})

        cfg = load_config()
        current = ensure_instance_block(cfg, "scrob", inst)
        final_server = server_in or scrob_auth.normalize_server_url(current.get("server_url"))
        final_key = str(current.get("api_key") or "").strip() if _masked(key_in) or not key_in else key_in
        final_user = user_in or str(current.get("username") or "").strip()
        final_pass = str(current.get("password") or "") if _masked(pass_in) or not pass_in else pass_in
        verify_ssl = coerce_bool(raw.get("verify_ssl", current.get("verify_ssl", False)), False)

        if not final_server:
            return {"ok": False, "error": "server_url_required", "instance": inst}
        if not final_key:
            return {"ok": False, "error": "api_key_required", "instance": inst}
        if not final_user:
            return {"ok": False, "error": "username_required", "instance": inst}
        if not final_pass:
            return {"ok": False, "error": "password_required", "instance": inst}

        ok, reason, detail = scrob_auth.validate_credentials(
            final_server,
            final_key,
            final_user,
            final_pass,
            totp_code=totp_in,
            timeout=float(current.get("timeout", 12.0) or 12.0),
            verify_ssl=verify_ssl,
        )
        if not ok:
            _safe_log(log_fn, "SCROB", f"[SCROB] validation failed reason={reason} instance={inst}")
            return {"ok": False, "error": reason, "instance": inst, "requires_2fa": reason in ("totp_required", "invalid_totp_code")}

        result = {
            "ok": True,
            "server_url": final_server,
            "api_key": final_key,
            "has_key": True,
            "username": final_user,
            "password": final_pass,
            "has_password": True,
            "verify_ssl": verify_ssl,
            "instance": inst,
            "api_prefix": str(detail.get("api_prefix") or ""),
            "access_token": str(detail.get("access_token") or ""),
            "expires_at": int(detail.get("expires_at") or 0),
            "capabilities": dict(detail.get("capabilities") or {}),
            "totp_enabled": bool(detail.get("totp_enabled")),
            "reauth_required": False,
        }
        if validate_only:
            _safe_log(log_fn, "SCROB", f"[SCROB] validated instance={inst} prefix={result['api_prefix'] or '/'}")
            return result

        current["server_url"] = final_server
        current["api_key"] = final_key
        current["username"] = final_user
        current["password"] = final_pass
        current["verify_ssl"] = verify_ssl
        current["api_prefix"] = str(detail.get("api_prefix") or "")
        current["access_token"] = str(detail.get("access_token") or "")
        current["expires_at"] = int(detail.get("expires_at") or 0)
        current["capabilities"] = dict(detail.get("capabilities") or {})
        current["totp_enabled"] = bool(detail.get("totp_enabled"))
        current["reauth_required"] = False
        save_config(cfg)
        _safe_log(log_fn, "SCROB", f"[SCROB] saved instance={inst} prefix={current['api_prefix'] or '/'}")
        if isinstance(probe_cache, dict):
            probe_cache["scrob"] = (0.0, False)
        return {k: v for k, v in result.items() if k not in ("api_key", "password", "access_token")}

    @app.get("/api/scrob/status", tags=["auth"])
    def api_scrob_status(instance: str | None = Query(None), verify: int | None = Query(None)) -> dict[str, Any]:
        from providers.auth import _auth_SCROB as scrob_auth

        inst = normalize_instance_id(instance)
        cfg = load_config()
        s = ensure_instance_block(cfg, "scrob", inst)
        server = scrob_auth.normalize_server_url(s.get("server_url"))
        if not scrob_auth.is_configured(s):
            return {"connected": False, "instance": inst}
        base = {
            "connected": True,
            "server_url": server,
            "has_key": True,
            "username": str(s.get("username") or ""),
            "verify_ssl": coerce_bool(s.get("verify_ssl", False), False),
            "instance": inst,
            "capabilities": dict(s.get("capabilities") or {}),
            "totp_enabled": bool(s.get("totp_enabled")),
            "reauth_required": bool(s.get("reauth_required")),
        }
        if not verify:
            return base
        ok, reason, detail = scrob_auth.validate_credentials(
            server,
            str(s.get("api_key") or ""),
            str(s.get("username") or ""),
            str(s.get("password") or ""),
            timeout=float(s.get("timeout", 12.0) or 12.0),
            verify_ssl=coerce_bool(s.get("verify_ssl", False), False),
        )
        if ok:
            s["api_prefix"] = str(detail.get("api_prefix") or "")
            s["access_token"] = str(detail.get("access_token") or "")
            s["expires_at"] = int(detail.get("expires_at") or 0)
            s["capabilities"] = dict(detail.get("capabilities") or {})
            save_config(cfg)
            base["capabilities"] = s["capabilities"]
        return {**base, "connected": bool(ok), **({} if ok else {"reason": reason})}

    @app.post("/api/scrob/disconnect", tags=["auth"])
    def api_scrob_disconnect(instance: str | None = Query(None)) -> Any:
        inst = normalize_instance_id(instance)
        try:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "scrob", inst)
            if conflict is not None:
                return conflict
            s = ensure_instance_block(cfg, "scrob", inst)
            s["server_url"] = ""
            s["api_key"] = ""
            s["username"] = ""
            s["password"] = ""
            s["api_prefix"] = ""
            s["access_token"] = ""
            s["expires_at"] = 0
            s["capabilities"] = {}
            s["totp_enabled"] = False
            s["reauth_required"] = False
            save_config(cfg)
            _safe_log(log_fn, "SCROB", f"[SCROB] disconnected instance={inst}")
            if isinstance(probe_cache, dict):
                probe_cache["scrob"] = (0.0, False)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "SCROB", f"[SCROB] ERROR disconnect: {e}")
            return {"ok": False, "error": "disconnect_failed", "instance": inst}


    # TRAKT
    def trakt_request_pin(instance_id: Any, method: Optional[str] = None) -> dict[str, Any]:
        prov = _import_provider("providers.auth._auth_TRAKT")
        if not prov:
            raise RuntimeError("Trakt provider not available")

        cfg = load_config()
        inst = normalize_instance_id(instance_id)
        ensure_instance_block(cfg, "trakt", inst)
        res = prov.start(cfg, redirect_uri="", instance_id=inst, method=method)  # type: ignore[attr-defined]
        save_config(cfg)

        pend = (ensure_instance_block(cfg, "trakt", inst).get("_pending_device") or {}) if isinstance(cfg, dict) else {}
        user_code = pend.get("user_code") or (res or {}).get("user_code")
        device_code = pend.get("device_code") or (res or {}).get("device_code")
        verification_url = (
            pend.get("verification_url")
            or (res or {}).get("verification_url")
            or "https://auth.trakt.tv/activate"
        )
        exp_epoch = int((pend.get("expires_at") or 0) or (time.time() + 600))

        if not user_code or not device_code:
            raise RuntimeError("Trakt PIN could not be issued")

        return {
            "user_code": user_code,
            "device_code": device_code,
            "verification_url": verification_url,
            "expires_epoch": exp_epoch,
        }

    def trakt_wait_for_token(
        device_code: str,
        *,
        instance_id: Any,
        timeout_sec: int = 300,
        interval: Optional[float] = None,
    ) -> Optional[str]:
        prov = _import_provider("providers.auth._auth_TRAKT")
        if not prov:
            return None

        inst = normalize_instance_id(instance_id)

        base_interval = 5.0
        pend_expires = 0
        try:
            pend0 = ensure_instance_block(load_config(), "trakt", inst).get("_pending_device") or {}
            pv = float(pend0.get("interval") or 0)
            if pv > 0:
                base_interval = pv
            pend_expires = int(pend0.get("expires_at") or 0)
        except Exception:
            pass
        if interval:
            base_interval = float(interval)
        base_interval = max(5.0, base_interval)

        now = time.time()
        deadline = now + max(0, int(timeout_sec))
        if pend_expires:
            deadline = min(deadline, float(pend_expires))

        sleep_s = base_interval
        backoff = 0

        while time.time() < deadline:
            time.sleep(min(sleep_s, max(0.0, deadline - time.time())))
            if time.time() >= deadline:
                break

            cfg = load_config()
            try:
                res = prov.finish(cfg, device_code=device_code, instance_id=inst)  # type: ignore[attr-defined]
            except Exception:
                backoff += 1
                sleep_s = min(60.0, base_interval * (2 ** backoff))
                continue

            if not isinstance(res, dict):
                sleep_s = base_interval
                continue

            status = (res.get("status") or "").lower()
            if res.get("ok"):
                save_config(cfg)
                return "ok"
            if status in ("expired_token", "no_device_code", "missing_client", "not_found", "already_used", "access_denied"):
                return None
            if status == "slow_down":
                base_interval = base_interval + 5.0
                try:
                    retry_after = float(res.get("retry_after") or 0)
                except Exception:
                    retry_after = 0.0
                sleep_s = max(base_interval, retry_after)
                continue
            if status == "server_error":
                backoff += 1
                sleep_s = min(60.0, base_interval * (2 ** backoff))
                continue

            backoff = 0
            sleep_s = base_interval

        return None

    @app.post("/api/trakt/pin/new", tags=["auth"])
    def api_trakt_pin_new(request: Request, payload: Optional[dict[str, Any]] = Body(None), instance: str = Query("default")) -> dict[str, Any]:
        payload = reconnect_payload(request, "/api/trakt/pin/new", payload)
        try:
            inst = normalize_instance_id(instance)
            method = str((payload or {}).get("auth_method") or "").strip().lower()
            if method not in ("pin", "app"):
                method = ""
            if payload:
                cid = str(payload.get("client_id") or "").strip()
                secr = str(payload.get("client_secret") or "").strip()
                if _looks_masked_secret(cid):
                    cid = ""
                if _looks_masked_secret(secr):
                    secr = ""
                if not method and (cid or secr):
                    method = "app"
                if method != "pin" and (cid or secr):
                    cfg = load_config()
                    tr = ensure_instance_block(cfg, "trakt", inst)
                    if cid:
                        tr["client_id"] = cid
                    if secr:
                        tr["client_secret"] = secr
                    if inst == "default":
                        base = ensure_provider_block(cfg, "trakt")
                        if cid:
                            base["client_id"] = cid
                        if secr:
                            base["client_secret"] = secr
                    save_config(cfg)

            info = trakt_request_pin(inst, method or None)
            user_code = str(info["user_code"])
            verification_url = str(
                info.get("verification_url") or "https://auth.trakt.tv/activate"
            )
            exp_epoch = int(info.get("expires_epoch") or 0)
            device_code = str(info["device_code"])

            def waiter(_device_code: str, _inst: str) -> None:
                token = trakt_wait_for_token(_device_code, instance_id=_inst, timeout_sec=max(300, exp_epoch - int(time.time())))
                if token:
                    _safe_log(
                        log_fn,
                        "TRAKT",
                        "\x1b[92m[TRAKT]\x1b[0m Token acquired and saved.",
                    )
                    _probe_bust("trakt")
                else:
                    _safe_log(
                        log_fn,
                        "TRAKT",
                        "\x1b[91m[TRAKT]\x1b[0m Device code expired or not authorized.",
                    )

            threading.Thread(target=waiter, args=(device_code, inst), daemon=True).start()
            return {
                "ok": True,
                "user_code": user_code,
                "verificationUrl": verification_url,
                "verification_url": verification_url,
                "expiresIn": max(0, exp_epoch - int(time.time())),
            }
        except Exception as e:
            _safe_log(log_fn, "TRAKT", f"[TRAKT] ERROR: {e}")
            return {"ok": False, "error": "internal"}
        
    @app.post("/api/trakt/token/delete", tags=["auth"])
    def api_trakt_token_delete(instance: str = Query("default")) -> Any:
        try:
            inst = normalize_instance_id(instance)
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "trakt", inst)
            if conflict is not None:
                return conflict
            tr = ensure_instance_block(cfg, "trakt", inst)
            tr["access_token"] = ""
            tr["refresh_token"] = ""
            tr["scope"] = ""
            tr["token_type"] = ""
            tr["expires_at"] = 0
            try:
                tr.pop("_pending_device", None)
                tr.pop("auth_error", None)
            except Exception:
                pass
            save_config(cfg)
            _safe_log(log_fn, "TRAKT", "[TRAKT] token cleared")
            _probe_bust("trakt")
            return {"ok": True}
        except Exception as e:
            _safe_log(log_fn, "TRAKT", f"[TRAKT] ERROR token delete: {e}")
            return {"ok": False, "error": "internal"}

    @app.post("/api/kitsu/connect", tags=["auth"])
    def api_kitsu_connect(request: Request, payload: dict[str, Any] = Body(...), instance: str = Query("default")) -> Any:
        from providers.auth import _auth_KITSU as kitsu

        try:
            username = str(payload.pop("username", ""))
            password = str(payload.pop("password", ""))
            save = payload.pop("save", False) is True
            connection = kitsu.login(username, password)
            if managed_request(request) or save:
                cfg = load_config()
                block = ensure_instance_block(cfg, "kitsu", normalize_instance_id(instance))
                block.update(connection)
                block.pop("password", None)
                save_config(cfg)
                _probe_bust("kitsu")
                return JSONResponse({"ok": True, "saved": True}, headers={"Cache-Control": "no-store"})
            return JSONResponse({"ok": True, "connection": connection}, headers={"Cache-Control": "no-store"})
        except kitsu.KitsuAuthError as exc:
            message = "Kitsu rejected the login" if str(exc) == "invalid_grant" else "Kitsu connection failed"
            return JSONResponse({"ok": False, "error": message}, status_code=400, headers={"Cache-Control": "no-store"})
        except Exception:
            return JSONResponse({"ok": False, "error": "Kitsu connection failed"}, status_code=502)
        finally:
            password = ""
            payload.clear()

    @app.get("/api/kitsu/status", tags=["auth"])
    def api_kitsu_status(instance: str = Query("default")) -> dict[str, Any]:
        from providers.auth import _auth_KITSU as kitsu
        from cw_platform.provider_instances import resolve_provider_block

        return kitsu.status_for_block(resolve_provider_block(load_config(), "kitsu", instance))

    @app.post("/api/kitsu/disconnect", tags=["auth"])
    def api_kitsu_disconnect(instance: str = Query("default")) -> Any:
        from providers.auth import _auth_KITSU as kitsu

        inst = normalize_instance_id(instance)
        with kitsu._CONFIG_LOCK:
            cfg = load_config()
            conflict = usage_conflict_response(cfg, "kitsu", inst)
            if conflict is not None:
                return conflict
            block = ensure_instance_block(cfg, "kitsu", inst)
            kitsu.PROVIDER.disconnect(cfg, instance_id=inst)
            block["reauth_required"] = False
            save_config(cfg)
        _probe_bust("kitsu")
        return {"ok": True}

    # ANILIST
    @app.post("/api/anilist/save", tags=["auth"])
    def api_anilist_save(payload: dict[str, Any] = Body(...), instance: str = Query("default")) -> dict[str, Any]:
        try:
            inst = normalize_instance_id(instance)
            cfg = load_config()
            a = ensure_instance_block(cfg, "anilist", inst)

            cid = str((payload or {}).get("client_id") or "").strip()
            sec = str((payload or {}).get("client_secret") or "").strip()
            if _looks_masked_secret(cid):
                cid = ""
            if _looks_masked_secret(sec):
                sec = ""
            if cid:
                a["client_id"] = cid
            if sec:
                a["client_secret"] = sec

            save_config(cfg)
            return {"ok": True, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "ANILIST", f"[ANILIST] ERROR save: {e}")
            return {"ok": False, "error": "internal"}

    @app.get("/api/anilist/status", tags=["auth"])
    def api_anilist_status(instance: str = Query("default")) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        a = ensure_instance_block(cfg, "anilist", inst)
        user = a.get("user") or {}
        uname = None
        if isinstance(user, dict):
            uname = user.get("name")
        return {"connected": bool(str(a.get("access_token") or "").strip()), "user": uname, "instance": inst}

    @app.post("/api/anilist/authorize", tags=["auth"])
    def api_anilist_authorize(payload: dict[str, Any] = Body(...), instance: str = Query("default")) -> dict[str, Any]:
        try:
            origin = (payload or {}).get("origin") or ""
            if not origin:
                return {"ok": False, "error": "origin missing"}

            _anilist_prune_state()

            inst = normalize_instance_id(instance)
            cfg = load_config()
            a = ensure_instance_block(cfg, "anilist", inst)

            client_id = str(a.get("client_id") or "").strip()
            client_secret = str(a.get("client_secret") or "").strip()
            if not client_id or not client_secret:
                return {"ok": False, "error": "AniList client_id/client_secret missing"}

            redirect_uri = f"{origin}/callback/anilist"
            state = secrets.token_urlsafe(16)
            ANILIST_STATE[state] = {"instance": inst, "redirect_uri": redirect_uri, "created_at": int(time.time())}

            url = anilist_build_authorize_url(client_id, redirect_uri, state, instance_id=inst)
            return {"ok": True, "authorize_url": url}
        except Exception as e:
            _safe_log(log_fn, "ANILIST", f"[ANILIST] ERROR: {e}")
            return {"ok": False, "error": "internal"}

    @app.get("/callback/anilist", tags=["auth"])
    def oauth_anilist_callback(request: Request) -> Response:
        try:
            params = dict(request.query_params)
            code = params.get("code")
            state = params.get("state")
            if not code or not state:
                return PlainTextResponse("Missing code or state.", 400)

            _anilist_prune_state()
            st = ANILIST_STATE.get(state)
            if not isinstance(st, dict):
                return PlainTextResponse("State mismatch.", 400)

            inst = normalize_instance_id(st.get("instance"))
            redirect_uri = str(st.get("redirect_uri") or "").strip()
            if not redirect_uri:
                return PlainTextResponse("Missing redirect URI.", 400)

            cfg = load_config()
            a = ensure_instance_block(cfg, "anilist", inst)
            if not str(a.get("client_id") or "").strip() or not str(a.get("client_secret") or "").strip():
                return PlainTextResponse("AniList client_id/client_secret missing.", 400)

            tok = anilist_exchange_code_for_token(code=code, redirect_uri=redirect_uri, instance_id=inst)
            if not tok or "access_token" not in tok:
                return PlainTextResponse("AniList token exchange failed.", 400)

            a["access_token"] = tok["access_token"]
            a["auth_completed_at"] = str(time.time_ns())
            if tok.get("user"):
                a["user"] = tok["user"]
            save_config(cfg)

            try:
                ANILIST_STATE.pop(state, None)
            except Exception:
                pass

            _safe_log(log_fn, "ANILIST", "[92m[ANILIST][0m Access token saved.")
            _probe_bust("anilist")
            return PlainTextResponse("AniList authorized. You can close this tab and return to the app.", 200)
        except Exception as e:
            _safe_log(log_fn, "ANILIST", f"[ANILIST] ERROR: {e}")
            return PlainTextResponse("Error", 500)

    @app.post("/api/anilist/token/delete", tags=["auth"])
    def api_anilist_token_delete(instance: str = Query("default")) -> Any:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        conflict = usage_conflict_response(cfg, "anilist", inst)
        if conflict is not None:
            return conflict
        a = ensure_instance_block(cfg, "anilist", inst)
        a["access_token"] = ""
        a.pop("user", None)
        save_config(cfg)
        _probe_bust("anilist")
        return {"ok": True}


    # SIMKL
    @app.post("/api/simkl/authorize", tags=["auth"])
    def api_simkl_authorize(payload: dict[str, Any] = Body(...), instance: str = Query("default")) -> dict[str, Any]:
        try:
            origin = (payload or {}).get("origin") or ""
            if not origin:
                return {"ok": False, "error": "origin missing"}
            inst = normalize_instance_id(instance)
            cfg = load_config()
            base = ensure_provider_block(cfg, "simkl")
            simkl_cfg = ensure_instance_block(cfg, "simkl", inst)

            client_id = (simkl_cfg.get("client_id") or "").strip() or (base.get("client_id") or "").strip()
            client_secret = (simkl_cfg.get("client_secret") or "").strip() or (base.get("client_secret") or "").strip()
            bad_cid = (not client_id) or (client_id.upper() == "YOUR_SIMKL_CLIENT_ID")
            bad_sec = (not client_secret) or (client_secret.upper() == "YOUR_SIMKL_CLIENT_SECRET")
            if bad_cid or bad_sec:
                return {"ok": False, "error": "SIMKL client_id and client_secret must be set in settings first"}

            state = secrets.token_urlsafe(24)
            redirect_uri = f"{origin}/callback"
            _simkl_prune_state()
            url, verifier = simkl_build_authorize_url(cfg, inst, client_id, redirect_uri, state)
            SIMKL_STATE[state] = {"instance": inst, "redirect_uri": redirect_uri, "code_verifier": verifier, "created_at": int(time.time())}
            save_config(cfg)
            return {"ok": True, "authorize_url": url, "instance": inst}
        except Exception as e:
            _safe_log(log_fn, "SIMKL", f"[SIMKL] ERROR: {e}")
            return {"ok": False, "error": "internal"}

    @app.get("/callback", tags=["auth"])
    def oauth_simkl_callback(request: Request) -> Response:
        try:
            params = dict(request.query_params)
            code = params.get("code")
            state = params.get("state")
            if not code or not state:
                return PlainTextResponse("Missing code or state.", 400)

            st = SIMKL_STATE.get(state)
            if not isinstance(st, dict):
                return PlainTextResponse("State mismatch.", 400)

            inst = normalize_instance_id(st.get("instance"))
            redirect_uri = str(st.get("redirect_uri") or "")

            cfg = load_config()
            base = ensure_provider_block(cfg, "simkl")
            simkl_cfg = ensure_instance_block(cfg, "simkl", inst)

            client_id = (simkl_cfg.get("client_id") or "").strip() or (base.get("client_id") or "").strip()
            client_secret = (simkl_cfg.get("client_secret") or "").strip() or (base.get("client_secret") or "").strip()
            if not client_id or not client_secret:
                return PlainTextResponse("SIMKL client_id/client_secret missing.", 400)

            iss = str(request.query_params.get("iss") or "").strip()
            if iss and iss.rstrip("/") != "https://simkl.com":
                SIMKL_STATE.pop(state, None)
                return PlainTextResponse("SIMKL issuer mismatch.", 400)

            tokens = simkl_exchange_code(cfg, inst, client_id, client_secret, str(code), redirect_uri, str(st.get("code_verifier") or ""))
            if not isinstance(tokens, dict) or not str(tokens.get("access_token") or "").strip():
                SIMKL_STATE.pop(state, None)
                return PlainTextResponse("SIMKL token exchange failed.", 400)

            simkl_cfg["auth_completed_at"] = str(time.time_ns())
            save_config(cfg)

            SIMKL_STATE.pop(state, None)
            _safe_log(log_fn, "SIMKL", "[92m[SIMKL][0m Access token saved.")
            _probe_bust("simkl")
            return PlainTextResponse("SIMKL authorized. You can close this tab and return to the app.", 200)
        except Exception as e:
            _safe_log(log_fn, "SIMKL", f"[SIMKL] ERROR: {e}")
            return PlainTextResponse("Error", 500)

    @app.post("/api/simkl/token/delete", tags=["auth"])
    def api_simkl_token_delete(instance: str = Query("default")) -> Any:
        cfg = load_config()
        inst = normalize_instance_id(instance)
        conflict = usage_conflict_response(cfg, "simkl", inst)
        if conflict is not None:
            return conflict
        from providers.auth import _auth_SIMKL as _simkl_auth

        s = ensure_instance_block(cfg, "simkl", inst)
        remote = dict(s)
        token_keys: tuple[str, ...] = ("access_token", "refresh_token", "token_expires_at", "scopes", "account", "_pending_pin", "auth_method")
        try:
            if str(s.get("client_id") or "").strip() in _simkl_auth.baked_client_ids():
                s.pop("client_id", None)
                s.pop("api_key", None)
            token_keys = _simkl_auth.TOKEN_KEYS
        except Exception:
            pass
        for k in token_keys:
            s.pop(k, None)
        save_config(cfg)
        from providers.auth._cleanup import cleanup_remote

        cleanup_remote(_simkl_auth.revoke_block, remote)
        _probe_bust("simkl")
        return {"ok": True, "instance": inst}

    @app.post("/api/simkl/pin/start", tags=["auth"])
    def api_simkl_pin_start(instance: str = Query("default")) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        prov = _import_provider("providers.auth._auth_SIMKL")
        if not prov:
            return {"ok": False, "error": "provider_missing", "instance": inst}
        try:
            res = prov.pin_start(cfg, instance_id=inst)
        except Exception as e:
            _safe_log(log_fn, "SIMKL", f"[SIMKL:{inst}] PIN start error type={type(e).__name__}")
            return {"ok": False, "error": "internal", "instance": inst}
        if res.get("ok"):
            _probe_bust("simkl")
        return {**res, "instance": inst}

    @app.post("/api/simkl/pin/poll", tags=["auth"])
    def api_simkl_pin_poll(instance: str = Query("default")) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        prov = _import_provider("providers.auth._auth_SIMKL")
        if not prov:
            return {"ok": False, "status": "provider_missing", "instance": inst}
        try:
            res = prov.pin_poll(cfg, instance_id=inst)
        except Exception as e:
            _safe_log(log_fn, "SIMKL", f"[SIMKL:{inst}] PIN poll error type={type(e).__name__}")
            return {"ok": False, "status": "internal", "instance": inst}
        if res.get("status") == "authorized":
            _probe_bust("simkl")
        return {**res, "instance": inst}

    @app.post("/api/simkl/pin/cancel", tags=["auth"])
    def api_simkl_pin_cancel(instance: str = Query("default")) -> dict[str, Any]:
        inst = normalize_instance_id(instance)
        cfg = load_config()
        prov = _import_provider("providers.auth._auth_SIMKL")
        if not prov:
            return {"ok": False, "instance": inst}
        try:
            res = prov.pin_cancel(cfg, instance_id=inst)
        except Exception:
            res = {"ok": True, "cancelled": False}
        return {**res, "instance": inst}


# ANILIST
ANILIST_STATE: dict[str, dict[str, Any]] = {}

def _anilist_prune_state(max_age_s: int = 900) -> None:
    try:
        now = int(time.time())
        dead = [k for k, v in ANILIST_STATE.items() if not isinstance(v, dict) or (now - int(v.get("created_at") or 0)) > max_age_s]
        for k in dead:
            ANILIST_STATE.pop(k, None)
    except Exception:
        pass

def anilist_build_authorize_url(client_id: str, redirect_uri: str, state: str, *, instance_id: Any = None) -> str:
    prov = _import_provider("providers.auth._auth_ANILIST")
    inst = normalize_instance_id(instance_id)

    url = f"https://anilist.co/api/v2/oauth/authorize?response_type=code&client_id={client_id}&redirect_uri={redirect_uri}"
    try:
        cfg = load_config()
        a = ensure_instance_block(cfg, "anilist", inst)
        if client_id:
            a["client_id"] = (client_id or "").strip()
        if prov:
            res = prov.start(cfg, redirect_uri=redirect_uri, instance_id=inst) or {}
            url = res.get("url") or url
            save_config(cfg)
    except Exception:
        pass

    if "state=" not in url:
        sep = "&" if "?" in url else "?"
        url = f"{url}{sep}state={state}"
    return url

def anilist_exchange_code_for_token(*, code: str, redirect_uri: str, instance_id: Any = None) -> dict[str, Any] | None:
    inst = normalize_instance_id(instance_id)
    prov = _import_provider("providers.auth._auth_ANILIST")
    try:
        if prov:
            cfg = load_config()
            prov.finish(cfg, redirect_uri=redirect_uri, code=code, instance_id=inst)
            save_config(cfg)
    except Exception:
        return None

    cfg2 = load_config()
    a = ensure_instance_block(cfg2, "anilist", inst)
    access = str(a.get("access_token") or "").strip()
    user = a.get("user")
    if prov and access:
        out: dict[str, Any] = {"access_token": access}
        if isinstance(user, dict) and user:
            out["user"] = user
        return out

    # Fallback: direct exchange for this instance
    client_id = str(a.get("client_id") or "").strip()
    client_secret = str(a.get("client_secret") or "").strip()
    if not client_id or not client_secret:
        return None

    payload = {
        "grant_type": "authorization_code",
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uri": redirect_uri,
        "code": code,
    }
    headers = {"Accept": "application/json", "User-Agent": http_user_agent(override_env="CW_ANILIST_UA")}

    r = requests.post("https://anilist.co/api/v2/oauth/token", json=payload, headers=headers, timeout=15)
    if r.status_code >= 400:
        r = requests.post("https://anilist.co/api/v2/oauth/token", data=payload, headers=headers, timeout=15)
    if r.status_code >= 400:
        return None

    j = r.json() or {}
    tok = str(j.get("access_token") or "").strip()
    if not tok:
        return None

    viewer = None
    try:
        vr = requests.post(
            "https://graphql.anilist.co",
            json={"query": "query { Viewer { id name } }"},
            headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json", "Accept": "application/json", "User-Agent": http_user_agent("AniListAuth", override_env="CW_ANILIST_UA")},
            timeout=15,
        )
        if vr.ok:
            viewer = (vr.json() or {}).get("data", {}).get("Viewer")
    except Exception:
        viewer = None

    out = {"access_token": tok}
    if isinstance(viewer, dict) and viewer:
        out["user"] = viewer

    a["access_token"] = tok
    if isinstance(viewer, dict) and viewer:
        a["user"] = viewer
    save_config(cfg2)

    return out

# SIMKL
SIMKL_STATE: dict[str, dict[str, Any]] = {}

def _simkl_prune_state(max_age_s: int = 900) -> None:
    try:
        now = int(time.time())
        dead = [k for k, v in SIMKL_STATE.items() if not isinstance(v, dict) or (now - int(v.get("created_at") or 0)) > max_age_s]
        for k in dead:
            SIMKL_STATE.pop(k, None)
    except Exception:
        pass

def simkl_build_authorize_url(cfg: dict[str, Any], instance_id: Any, client_id: str, redirect_uri: str, state: str) -> tuple[str, str]:
    prov = _import_provider("providers.auth._auth_SIMKL")
    inst = normalize_instance_id(instance_id)
    s = ensure_instance_block(cfg, "simkl", inst)
    s["client_id"] = (client_id or s.get("client_id") or "").strip()
    if not prov:
        raise RuntimeError("SIMKL auth provider missing")
    res = prov.start(cfg, redirect_uri=redirect_uri, instance_id=inst, state=state) or {}
    url = str(res.get("url") or "")
    verifier = str(res.get("code_verifier") or "")
    if not url or not verifier:
        raise RuntimeError("SIMKL authorize URL could not be built")
    return url, verifier

def simkl_exchange_code(
    cfg: dict[str, Any],
    instance_id: Any,
    client_id: str,
    client_secret: str,
    code: str,
    redirect_uri: str,
    code_verifier: str,
) -> dict[str, Any] | None:
    prov = _import_provider("providers.auth._auth_SIMKL")
    inst = normalize_instance_id(instance_id)
    s = ensure_instance_block(cfg, "simkl", inst)
    s["client_id"] = (client_id or "").strip()
    s["client_secret"] = (client_secret or "").strip()
    if not prov:
        return None
    try:
        prov.finish(cfg, instance_id=inst, redirect_uri=redirect_uri, code=code, code_verifier=code_verifier)
    except Exception:
        return None
    access = str(s.get("access_token") or "").strip()
    if not access:
        return None
    return {"access_token": access}
