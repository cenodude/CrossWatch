# /crosswatch.py
# CrossWatch main application entry point
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations
from typing import Any, Dict, List, Optional
from collections import deque
from collections.abc import AsyncIterator

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, quote

import sys
sys.modules.setdefault("crosswatch", sys.modules[__name__])
import os
from _backup_bootstrap import apply_pending as _apply_pending_backup
_apply_pending_backup()
import re
import socket
import threading
import time
import uvicorn
import asyncio
import logging

# Mute Unverified HTTPS request warnings from requests/urllib3
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Internal imports
from api import (
    register as register_api,
    _is_sync_running,
    _load_state,
    api_run_sync,
)

from api.appAuthAPI import (
    COOKIE_NAME as APP_AUTH_COOKIE,
    auth_required as app_auth_required,
    current_user as app_current_user,
    is_authenticated as app_is_authenticated,
    non_admin_api_allowed as app_non_admin_api_allowed,
    _origin_allowed as app_origin_allowed,
    _origin_blocked_response as app_origin_blocked_response,
    setup_lock_required as app_auth_setup_lock_required,
    register_app_auth,
)
from api.apiTokensAPI import (
    extract_api_token as app_extract_api_token,
    resolve_api_token as app_resolve_api_token,
    touch_api_token as app_touch_api_token,
    register_api_tokens,
)
from cw_platform.access_policy import clean_managed_permissions, is_monitor_user, managed_reconnect_allowed, monitor_api_allowed, monitor_identity, reconnect_route_provider
from cw_platform.event_archive.audit import record_audit

from _logging import log as LOG, BLUE, GREEN, DIM, RED, YELLOW, RESET, redact_share_tokens  # type: ignore
BACKUP_LOG = LOG.child("BACKUP")

def _c(text: str, color: str) -> str:
    return f"{color}{text}{RESET}" if LOG.use_color else text

def _fmt_bytes(value: Any) -> str:
    try:
        size = float(value or 0)
    except Exception:
        size = 0.0
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{int(size)} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return "0 B"

from api.versionAPI import CURRENT_VERSION
from cw_platform import build_files, setup_code

if __name__ == "__main__":
    build_files.start()

from services import register as register_services
from fastapi import FastAPI, Query, Request
from fastapi.responses import (
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from starlette.middleware.gzip import GZipMiddleware

from api.wallAPI import _load_wall_snapshot
from providers.webhooks.plex import process_webhook as process_webhook
from providers.webhooks.jellyfin import process_webhook as process_webhook_jellyfin

__all__ = ["process_webhook", "process_webhook_jellyfin"]

from ui_frontend import (
    register_assets_and_favicons,
    register_ui_root,
)
from services.scheduling import SyncScheduler

from cw_platform.orchestrator import Orchestrator, minimal
from cw_platform.config_base import load_config, save_config, update_config, CONFIG as CONFIG_DIR
from cw_platform.tls import ensure_self_signed_cert, resolve_tls_paths
from cw_platform.orchestrator import canonical_key

from zoneinfo import ZoneInfo

# Paths and globals
ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

STATE_DIR = CONFIG_DIR
STATE_DIR.mkdir(parents=True, exist_ok=True)

REPORT_DIR = CONFIG_DIR / "sync_reports"
CACHE_DIR  = (CONFIG_DIR / "cache");        CACHE_DIR.mkdir(parents=True, exist_ok=True)
CW_STATE_DIR = (CONFIG_DIR / ".cw_state"); CW_STATE_DIR.mkdir(parents=True, exist_ok=True)
TOMBSTONES_PATH = (CW_STATE_DIR / "tombstones.json").resolve()

_METADATA: Any = None
scheduler: Optional[SyncScheduler] = None
_AUTH_RESET_ENV_APPLIED = False

_DEBUG_CACHE = {"ts": 0.0, "val": False}
_DEBUG_HTTP_CACHE = {"ts": 0.0, "val": False}
_DEBUG_MODS_CACHE = {"ts": 0.0, "val": False}

RUNNING_PROCS: Dict[str, threading.Thread] = {}
SYNC_PROC_LOCK = threading.Lock()

# Debug helpers
def _is_http_debug_enabled() -> bool:
    try:
        now = time.time()
        if now - _DEBUG_HTTP_CACHE["ts"] > 2.0:
            cfg = load_config()
            _DEBUG_HTTP_CACHE["val"] = bool(((cfg.get("runtime") or {}).get("debug_http") or False))
            _DEBUG_HTTP_CACHE["ts"] = now
        return _DEBUG_HTTP_CACHE["val"]
    except Exception:
        return False

def _is_debug_enabled() -> bool:
    try:
        now = time.time()
        if now - _DEBUG_CACHE["ts"] > 2.0:
            cfg = load_config()
            _DEBUG_CACHE["val"] = bool(((cfg.get("runtime") or {}).get("debug") or False))
            _DEBUG_CACHE["ts"] = now
        return _DEBUG_CACHE["val"]
    except Exception:
        return False

def _is_any_runtime_debug_enabled() -> bool:
    return _is_debug_enabled() or _is_mods_debug_enabled()


def _resolve_config_scoped_path(raw_path: str) -> Path:
    raw = str(raw_path or "").strip()
    if not raw:
        raise ValueError("Missing path")

    cfg_root = CONFIG_DIR.resolve()
    candidate = Path(raw)
    if not candidate.is_absolute():
        candidate = cfg_root / candidate
    candidate = candidate.resolve()
    try:
        candidate.relative_to(cfg_root)
    except ValueError as e:
        raise ValueError("Invalid path") from e
    return candidate


def _env_truthy(name: str) -> bool:
    return str(os.getenv(name) or "").strip().lower() in {"1", "true", "yes", "on"}


_WEBUI_PATHS = {
    "/",
    "/profile",
    "/hub",
    "/history",
    "/calendar",
    "/requests",
    "/fetcher/connect",
    "/login",
    "/logout",
    "/favicon.ico",
    "/favicon.svg",
    "/favicon.png",
    "/manifest.webmanifest",
    "/sw.js",
}


def _cli_only_mode() -> bool:
    return _env_truthy("CW_CLI_ONLY")


def _webui_disabled_path(path: str) -> bool:
    path = str(path or "/")
    if path.startswith(("/api/", "/webhook/", "/published/")):
        return False
    if path == "/callback" or path.startswith("/callback/"):
        return False
    return path in _WEBUI_PATHS or path.startswith("/assets/")


def _webui_disabled_response() -> PlainTextResponse:
    return PlainTextResponse(
        "CrossWatch web UI is disabled. Use the cw CLI or /api endpoints.",
        status_code=404,
        headers={"Cache-Control": "no-store"},
    )


def _apply_auth_reset_env_once() -> None:
    global _AUTH_RESET_ENV_APPLIED
    if _AUTH_RESET_ENV_APPLIED:
        return
    _AUTH_RESET_ENV_APPLIED = True

    if not _env_truthy("CW_RESET_AUTH_ONCE"):
        return

    cfg_path = CONFIG_DIR / "config.json"
    if not cfg_path.exists():
        print("[BOOT] CW_RESET_AUTH_ONCE ignored: no existing config.json found.")
        return

    def _reset_auth(cfg: dict[str, Any]) -> None:
        a = cfg.setdefault("app_auth", {})
        if not isinstance(a, dict):
            a = {}
            cfg["app_auth"] = a

        pwd = a.setdefault("password", {})
        if not isinstance(pwd, dict):
            pwd = {}
            a["password"] = pwd

        sess = a.setdefault("session", {})
        if not isinstance(sess, dict):
            sess = {}
            a["session"] = sess

        a["enabled"] = False
        a["username"] = ""
        a["reset_required"] = True
        pwd["salt"] = ""
        pwd["hash"] = ""
        sess["token_hash"] = ""
        sess["expires_at"] = 0
        a["sessions"] = []
        a["api_tokens"] = []
        a["last_login_at"] = 0

    try:
        update_config(_reset_auth)
        print("[BOOT] CW_RESET_AUTH_ONCE detected: app authentication was reset. Remove the env var and set a new username/password in the UI.")
    except Exception as exc:
        print(f"[BOOT] CW_RESET_AUTH_ONCE failed: {exc}")

def _is_static_noise(path: str, status: int) -> bool:
    if path.startswith("/assets/") or path.startswith("/favicon"):
        return True
    if path.endswith((".css", ".js", ".mjs", ".map", ".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".svg", ".woff", ".woff2", ".ttf")):
        return True

    # Redirects
    if status in (301, 302, 303, 304, 307, 308):
        return True

    if status == 404 and (
        path.startswith("/art/") or
        path.startswith("/assets/img/") or
        "/placeholder" in path
    ):
        return True
    return False

_SENSITIVE_QUERY_KEYS = {
    "token", "access_token", "refresh_token", "client_secret",
    "api_key", "apikey", "code", "state", "password", "secret",
    "session_id", "x-plex-token",
}

_APP_AUTH_SETUP_ALLOWED_PATHS = {
    "/",
    "/healthz",
    "/login",
    "/logout",
    "/api/health",
    "/api/status",
    "/api/version",
    "/api/config/meta",
    "/api/app-auth/status",
    "/api/app-auth/credentials",
    "/api/app-auth/tokens/whoami",
}

_PUBLIC_HEALTH_PATHS = {
    "/api/health",
    "/healthz",
}

def _redact_query_string(query: str) -> str:
    q = (query or "").strip()
    if not q:
        return ""
    try:
        pairs = parse_qsl(q, keep_blank_values=True)
    except Exception:
        return ""
    redacted: list[tuple[str, str]] = []
    for k, v in pairs:
        if str(k).strip().lower() in _SENSITIVE_QUERY_KEYS:
            redacted.append((k, "••••"))
        else:
            redacted.append((k, v))
    try:
        return urlencode(redacted, doseq=True)
    except Exception:
        return ""

_SECRET_KV_RE = re.compile(
    r"(?i)(\b(?:api_key|apikey|access_token|refresh_token|client_secret|session_id|token|token_digest|x-plex-token|password)\b\s*[=:]\s*)([^\s,;&]+)"
)
_URL_QS_RE = re.compile(
    r"(?i)([?&](?:api_key|apikey|access_token|refresh_token|client_secret|session_id|token|x-plex-token)=)([^&\s]+)"
)
_AUTH_BEARER_RE = re.compile(r"(?i)(authorization\s*[:=]\s*bearer\s+)([^\s,;]+)")
_BEARER_RE = re.compile(r"(?i)\bBearer\s+([^\s,;]+)")
_JSON_DQ_RE = re.compile(
    r'(?i)("(?:api_key|apikey|access_token|refresh_token|client_secret|session_id|token|token_digest|x-plex-token|password|hash|salt)"\s*:\s*")([^"]*)(")'
)
_JSON_SQ_RE = re.compile(
    r"(?i)('(?:api_key|apikey|access_token|refresh_token|client_secret|session_id|token|token_digest|x-plex-token|password|hash|salt)'\s*:\s*')([^']*)(')"
)

def _redact_secrets_in_text(s: str) -> str:
    if not s:
        return s
    out = s
    out = _AUTH_BEARER_RE.sub(r"\1••••", out)
    out = _BEARER_RE.sub("Bearer ••••", out)
    out = _URL_QS_RE.sub(r"\1••••", out)
    out = _SECRET_KV_RE.sub(r"\1••••", out)
    out = _JSON_DQ_RE.sub(r"\1••••\3", out)
    out = _JSON_SQ_RE.sub(r"\1••••\3", out)
    return redact_share_tokens(out)

def _is_mods_debug_enabled() -> bool:
    try:
        now = time.time()
        if now - _DEBUG_MODS_CACHE["ts"] > 2.0:
            cfg = load_config()
            _DEBUG_MODS_CACHE["val"] = bool(((cfg.get("runtime") or {}).get("debug_mods") or False))
            _DEBUG_MODS_CACHE["ts"] = now
        return _DEBUG_MODS_CACHE["val"]
    except Exception:
        return False

def _apply_debug_env_from_config() -> None:
    on = _is_mods_debug_enabled()
    if on and not os.environ.get("CW_DEBUG"):
        os.environ["CW_DEBUG"] = "1"
    elif not on and os.environ.get("CW_DEBUG"):
        os.environ.pop("CW_DEBUG", None)

# Scheduler: Next run computation
_SCHED_HINT: Dict[str, int] = {"next_run_at": 0, "last_saved_at": 0}

def _compute_next_run_from_cfg(scfg: dict[str, Any] | None, now_ts: int | None = None) -> int:
    now = int(time.time()) if now_ts is None else int(now_ts)
    scfg = scfg or {}
    if not scfg.get("enabled"):
        return 0

    mode = str(scfg.get("mode") or "every_n_hours").lower()

    if mode == "hourly":
        base = datetime.fromtimestamp(now)
        target = base.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        return int(target.timestamp())

    if mode == "every_n_hours":
        n = max(1, int(scfg.get("every_n_hours") or 1))
        if n <= 1:
            base = datetime.fromtimestamp(now)
            target = base.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
            return int(target.timestamp())
        return now + n * 3600

    if mode == "custom_interval":
        minutes = max(15, int(scfg.get("custom_interval_minutes", 60) or 60))
        return now + minutes * 60

    if mode == "daily_time":
        hh, mm = ("03", "30")
        try:
            hh, mm = (scfg.get("daily_time") or "03:30").split(":")
        except Exception:
            pass

        tz = None
        try:
            tzname = scfg.get("timezone")
            if tzname:
                tz = ZoneInfo(tzname)
        except Exception:
            tz = None

        base = datetime.fromtimestamp(now, tz) if tz else datetime.fromtimestamp(now)
        target = base.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)
        if target.timestamp() <= now:
            target = target + timedelta(days=1)
        return int(target.timestamp())
    return now + 3600


class _ArtSkippingGZipMiddleware(GZipMiddleware):
    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") == "http" and str(scope.get("path") or "").startswith("/art/"):
            await self.app(scope, receive, send)
            return
        await super().__call__(scope, receive, send)

# API
_apply_auth_reset_env_once()
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(_ArtSkippingGZipMiddleware, minimum_size=1000, compresslevel=5)

from api.scrobbleAPI import WebhookAuthError

def _managed_api_allowed(cfg: dict, user: dict, request: Request, path: str) -> bool:
    provider = reconnect_route_provider(path, request.method)
    if provider:
        return managed_reconnect_allowed(cfg, user, provider, request.query_params.get("instance"))
    return app_non_admin_api_allowed(path, request.method) and _non_admin_permission_allowed(user, path, request.method)


def _non_admin_permission_allowed(user: dict, path: str, method: str = "GET") -> bool:
    if not path.startswith("/api/"):
        return True
    perms = clean_managed_permissions(user.get("permissions") if isinstance(user, dict) else {})
    write = bool(perms.get("write"))
    m = str(method or "GET").upper()
    if path == "/api/profile" or path.startswith("/api/profile/"):
        return True
    if path == "/api/metadata/bulk":
        return bool(perms.get("dashboard") or perms.get("watchlist") or perms.get("playback"))
    if path in {"/api/metadata/search", "/api/metadata/resolve"}:
        return write
    if path in {"/api/auth/providers", "/api/auth/providers/html"}:
        return bool(perms.get("connections"))
    if path.startswith("/api/scrobbler/"):
        return bool(perms.get("scrobbler"))
    if path == "/api/scheduling/profiles" or path.startswith("/api/scheduling/profiles/"):
        return bool(perms.get("schedule"))
    if path == "/api/tracker" or path.startswith("/api/tracker/"):
        return write
    if m in {"POST", "PUT", "PATCH", "DELETE"}:
        if not write:
            return False
        if path == "/api/pairs" or path.startswith("/api/pairs/"):
            return bool(perms.get("pairs"))
        if path.startswith("/api/watchlist"):
            return bool(perms.get("watchlist"))
        if path.startswith("/api/playback_progress/"):
            return bool(perms.get("playback"))
        if path.startswith("/api/activity/"):
            return bool(perms.get("dashboard"))
        return True
    if path.startswith("/api/watchlist"):
        return bool(perms.get("watchlist"))
    if path in {"/api/playback_progress/providers", "/api/playback_progress/settings", "/api/playback_progress/items"}:
        return bool(perms.get("playback"))
    if path == "/api/insights":
        return bool(perms.get("dashboard"))
    if path.startswith("/api/dashboard/") or path.startswith("/api/state/wall") or path.startswith("/api/activity/") or path == "/api/watch/currently_watching":
        return bool(perms.get("dashboard"))
    if path in {"/api/events/feed", "/api/events/titles"}:
        return bool(perms.get("dashboard"))
    if path == "/api/status":
        return bool(perms.get("dashboard"))
    if path in {"/api/sync/providers", "/api/sync/providers/counts"}:
        return bool(perms.get("dashboard") or perms.get("pairs"))
    if path == "/api/logs/stream":
        return write
    if path == "/api/logs/archive" or path.startswith("/api/logs/archive/"):
        return write
    if path == "/api/logs/watcher":
        return False
    if path in {"/api/pairs", "/api/pairs/last-runs"}:
        return bool(perms.get("dashboard") or perms.get("pairs"))
    if path.startswith("/api/pairs/") or path.startswith("/api/run"):
        return write
    for prefix in (
        "/api/analyzer",
        "/api/events",
        "/api/export",
        "/api/import",
        "/api/editor",
        "/api/interactive-sync",
        "/api/playlists",
        "/api/snapshots",
        "/api/manual",
    ):
        if path == prefix or path.startswith(prefix + "/"):
            return write
    return True

def _apply_monitor_view(request: Request, user: dict, path: str) -> bool:
    if not monitor_api_allowed(user, path, request.method):
        return False
    try:
        request.state.cw_user = monitor_identity(user)
    except Exception:
        return False
    return True

def _unsafe_api_origin_blocked(cfg: dict, request: Request, token: str | None) -> bool:
    method = str(getattr(request, "method", "") or "").upper()
    path = request.url.path or "/"
    if method not in {"POST", "PUT", "PATCH", "DELETE"} and not (method == "GET" and "server" in request.query_params):
        return False
    if not path.startswith("/api/") or path.startswith("/api/app-auth/"):
        return False
    if not app_auth_required(cfg) or not token or not app_is_authenticated(cfg, token):
        return False
    return not app_origin_allowed(request)

def _audit_api_action(request: Request, response: Response, user: dict[str, Any]) -> None:
    method = str(getattr(request, "method", "") or "").upper()
    if method not in {"POST", "PUT", "PATCH", "DELETE"}:
        return
    path = request.url.path or "/"
    if not path.startswith("/api/") or path.startswith("/api/app-auth/"):
        return
    if getattr(request.state, "cw_background_job", None):
        return
    areas = (
        ("/api/run", "sync"),
        ("/api/analyzer", "analyzer"),
        ("/api/events", "events"),
        ("/api/import", "import_export"),
        ("/api/export", "import_export"),
        ("/api/watchlist", "watchlist"),
        ("/api/playback", "playback"),
        ("/api/playlists", "playlists"),
        ("/api/editor", "editor"),
        ("/api/snapshots", "captures"),
        ("/api/manual", "manual_entry"),
        ("/api/requests", "downloads"),
        ("/api/pairs", "sync_pairs"),
        ("/api/config", "settings"),
        ("/api/provider-instances", "providers"),
        ("/api/user-profiles", "profiles"),
    )
    area = ""
    for prefix, label in areas:
        if path == prefix or path.startswith(prefix + "/"):
            area = label
            break
    if not area:
        return
    status_code = int(getattr(response, "status_code", 0) or 0)
    ok = 200 <= status_code < 400
    try:
        record_audit(
            "api_action",
            actor=user,
            request=request,
            status="success" if ok else "failed",
            target_type=area,
            target_id=path,
            message=f"{user.get('username') or 'User'} used {area.replace('_', ' ')}",
            fields={"method": method, "status_code": status_code},
            source_kind="api",
        )
    except Exception:
        pass

@app.exception_handler(WebhookAuthError)
async def _handle_webhook_auth_error(request: Request, exc: WebhookAuthError) -> JSONResponse:
    client = request.client.host if request.client else "-"
    LOG(
        f"Rejected webhook request, provider={exc.provider or '-'}, reason={exc.reason}, client={client}, path={request.url.path}",
        level="WARN",
        module="WEBHOOK",
    )
    return JSONResponse({"detail": exc.reason}, status_code=401)

def _is_closed_log_stream(request: Request, err: Exception) -> bool:
    return (
        request.method == "GET"
        and request.url.path == "/api/logs/stream"
        and isinstance(err, RuntimeError)
        and str(err) == "No response returned."
    )


@app.middleware("http")
async def conditional_access_logger(request: Request, call_next):
    _apply_debug_env_from_config()
    t0 = time.time()
    client = request.client
    response = None
    err = None
    try:
        response = await call_next(request)
        status = getattr(response, "status_code", 0) or 0
    except Exception as e:
        if _is_closed_log_stream(request, e):
            response = Response(status_code=204)
            status = 204
        else:
            err = e
            status = 500
    finally:
        if not _is_http_debug_enabled():
            path = request.url.path
            if err is None and _is_static_noise(path, status):
                pass
            else:
                should_log = (err is not None) or (status >= 500)
                if not should_log and _is_debug_enabled() and status >= 400:
                    should_log = True
                if should_log:
                    dt_ms = int((time.time() - t0) * 1000)
                    host = f"{client.host}:{client.port}" if client else "-"
                    if path.startswith("/webhook/stremio/"):
                        path_qs = "/webhook/stremio/***" + "".join(f"/{part}" for part in path.split("/")[4:])
                    elif path.startswith(("/webhook/", "/published/")):
                        path_qs = path
                    else:
                        qs = _redact_query_string(request.url.query)
                        path_qs = path + (f"?{qs}" if qs else "")
                    proto = f"HTTP/{request.scope.get('http_version','1.1')}"
                    print(f'{host} - "{request.method} {path_qs} {proto}" {status} ({dt_ms} ms)')

    if err is not None:
        raise err
    return response


@app.middleware("http")
async def app_auth_gate(request: Request, call_next):
    try:
        cfg = load_config()
    except Exception:
        # Fail closed if config can't be loaded 
        if (request.url.path or "").startswith("/api/"):
            return JSONResponse({"ok": False, "error": "Service unavailable"}, status_code=503, headers={"Cache-Control": "no-store"})
        return PlainTextResponse("Service unavailable", status_code=503, headers={"Cache-Control": "no-store"})

    path = request.url.path or "/"
    if _cli_only_mode() and _webui_disabled_path(path):
        return _webui_disabled_response()

    if path.startswith("/assets/"):
        return await call_next(request)
    
    if path in {"/favicon.ico", "/favicon.svg", "/favicon.png"}:
        return await call_next(request)
    
    if path in {"/manifest.webmanifest", "/sw.js"}:
        return await call_next(request)
    
    if path in _PUBLIC_HEALTH_PATHS:
        return await call_next(request)
    
    # exclude webhooks from auth
    if path.startswith(("/webhook/", "/published/")):
        return await call_next(request)

    if app_auth_setup_lock_required(cfg):
        if path in _APP_AUTH_SETUP_ALLOWED_PATHS:
            return await call_next(request)
        if path.startswith("/api/"):
            return JSONResponse(
                {"ok": False, "error": "Authentication setup required"},
                status_code=403,
                headers={"Cache-Control": "no-store"},
            )
        return RedirectResponse(url="/", status_code=302)

    if path.startswith("/api/app-auth/") or path in {"/login", "/logout"}:
        return await call_next(request)

    # exclude callback paths
    if path == "/callback" or path.startswith("/callback/"):
        return await call_next(request)

    if not app_auth_required(cfg):
        return await call_next(request)

    api_token = app_extract_api_token(request)
    if api_token:
        api_user = app_resolve_api_token(cfg, api_token)
        if api_user is None:
            if path.startswith("/api/"):
                return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
            return PlainTextResponse("Unauthorized", status_code=401, headers={"Cache-Control": "no-store"})
        try:
            request.state.cw_user = api_user
        except Exception:
            pass
        if not api_user.get("is_admin"):
            if _apply_monitor_view(request, api_user, path):
                pass
            elif is_monitor_user(api_user) or not _managed_api_allowed(cfg, api_user, request, path):
                return JSONResponse({"ok": False, "error": "Administrator access required"}, status_code=403, headers={"Cache-Control": "no-store"})
        app_touch_api_token(str(api_user.get("api_token_id") or ""))
        response = await call_next(request)
        _audit_api_action(request, response, api_user)
        return response

    token = request.cookies.get(APP_AUTH_COOKIE)
    if app_is_authenticated(cfg, token):
        if _unsafe_api_origin_blocked(cfg, request, token):
            return app_origin_blocked_response()
        user = app_current_user(cfg, token)
        if user is None:
            if path.startswith("/api/"):
                return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
            return RedirectResponse(url="/login", status_code=302)
        try:
            request.state.cw_user = user
        except Exception:
            pass
        if not user.get("is_admin"):
            if not _managed_api_allowed(cfg, user, request, path):
                if path.startswith("/api/"):
                    return JSONResponse({"ok": False, "error": "Administrator access required"}, status_code=403, headers={"Cache-Control": "no-store"})
                if path not in {"/profile", "/hub"}:
                    return RedirectResponse(url="/hub", status_code=302)
                return PlainTextResponse("Forbidden", status_code=403, headers={"Cache-Control": "no-store"})
        response = await call_next(request)
        _audit_api_action(request, response, user)
        return response

    if path.startswith("/api/"):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    next_url = (request.url.path or "/") + (("?" + request.url.query) if request.url.query else "")
    return RedirectResponse(url="/login?next=" + quote(next_url), status_code=302)

# Static files
if not _cli_only_mode():
    register_assets_and_favicons(app, ROOT)
    register_ui_root(app)
register_app_auth(app)
register_api_tokens(app)

# Misc utilities
def get_primary_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80)); return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()

# Log buffers
MAX_LOG_LINES = 3000
DIAG_LOG_TAG = "DEBUG"
LOG_BUFFERS: Dict[str, List[str]] = {"SYNC": [], DIAG_LOG_TAG: []}
LOG_BASE_SEQ: Dict[str, int] = {"SYNC": 1, DIAG_LOG_TAG: 1}
LOG_NEXT_SEQ: Dict[str, int] = {"SYNC": 1, DIAG_LOG_TAG: 1}
WATCH_LOG_TAGS = {
    "WATCH",
    "WATCHM",
    "SCROBBLE",
    "WEBHOOK",
    "PLEX-WATCH",
    "JELLYFIN-WATCH",
    "EMBY-WATCH",
    "KODI-WATCH",
    "SCROB-WATCH",
    "STREMIO-WATCH",
    "FETCHER-WATCH",
    "SILO-WATCH",
    "TOFA-WATCH",
    "ANIME-WATCH",
    "TRAKT-SINK",
    "SIMKL-SINK",
    "MDBLIST-SINK",
    "WETRAKR-SINK",
    "MOVIEPARADISE-SINK",
    "ANILIST-SINK",
    "FLOPPY-SINK",
    "CROSSWATCH-SINK",
    "FLICKLIST-SINK",
    "BINGEBASE-SINK",
    "PUNCHPLAY-SINK",
    "SCROB-SINK",
}
WATCH_LOG_DEFAULT_TAGS = [
    "WATCH",
    "WATCHM",
    "SCROBBLE",
    "WEBHOOK",
    "PLEX-WATCH",
    "JELLYFIN-WATCH",
    "EMBY-WATCH",
    "KODI-WATCH",
    "SCROB-WATCH",
    "STREMIO-WATCH",
    "SILO-WATCH",
    "TOFA-WATCH",
    "ANIME-WATCH",
    "TRAKT-SINK",
    "SIMKL-SINK",
    "MDBLIST-SINK",
    "WETRAKR-SINK",
    "MOVIEPARADISE-SINK",
    "ANILIST-SINK",
    "FLOPPY-SINK",
    "CROSSWATCH-SINK",
    "FLICKLIST-SINK",
    "BINGEBASE-SINK",
    "PUNCHPLAY-SINK",
    "SCROB-SINK",
]
WATCH_LOG_BUFFER: deque[tuple[int, str, str]] = deque(maxlen=MAX_LOG_LINES * len(WATCH_LOG_TAGS))
WATCH_LOG_LOCK = threading.Lock()
WATCH_LOG_NEXT_SEQ = 1

ANSI_RE    = re.compile(r"\x1b\[([0-9;]*)m")
ANSI_STRIP = re.compile(r"\x1b\[[0-9;]*m")
_FG_CODES = {"30","31","32","33","34","35","36","37","90","91","92","93","94","95","96","97"}
_BG_CODES = {"40","41","42","43","44","45","46","47","100","101","102","103","104","105","106","107"}

def _escape_html(s: str) -> str:
    return s.replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

def strip_ansi(s: str) -> str:
    return ANSI_STRIP.sub("", s)

def _norm_log_tag(tag: str | None) -> str:
    t = (tag or "").strip().upper()
    if t in {"JFIN", "JELLY"}:
        return "JELLYFIN"
    if not t:
        return "SYNC"
    return t

def _get_log_buf(tag: str | None) -> List[str]:
    t = _norm_log_tag(tag)
    buf = LOG_BUFFERS.setdefault(t, [])
    if t not in LOG_NEXT_SEQ:
        LOG_NEXT_SEQ[t] = 1
        LOG_BASE_SEQ[t] = 1
    # If another module reset the list, realign base to the next sequence.
    if not buf:
        LOG_BASE_SEQ[t] = int(LOG_NEXT_SEQ.get(t, 1))
    return buf

def _log_lines(tag: str | None, tail: int | None = None) -> List[str]:
    buf = _get_log_buf(tag)
    if not tail:
        return list(buf)
    return buf[-int(tail):]

def _watch_log_selection(tags: str | None = "") -> List[str]:
    if tags and tags.strip():
        sel = [
            t
            for t in (_norm_log_tag(raw) for raw in tags.split(",") if raw and raw.strip())
            if t in WATCH_LOG_TAGS
        ]
    else:
        sel = list(WATCH_LOG_DEFAULT_TAGS)

    out: List[str] = []
    for t in sel:
        if t and t not in out:
            out.append(t)
    return out or list(WATCH_LOG_DEFAULT_TAGS)

class _LogTextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self.parts.append(data)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "br":
            self.parts.append("\n")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.handle_starttag(tag, attrs)

def _log_stream_text(line: str, plain: bool) -> str:
    text = str(line or "")
    if plain:
        parser = _LogTextExtractor()
        parser.feed(text)
        parser.close()
        text = "".join(parser.parts)
    return text.replace("\r", " ").replace("\n", " ")

def ansi_to_html(line: str) -> str:
    out, pos = [], 0
    state = {"b": False, "u": False, "fg": None, "bg": None}
    span_open = False

    def state_classes():
        cls = []
        if state["b"]: cls.append("b")
        if state["u"]: cls.append("u")
        if state["fg"]: cls.append(f"c{state['fg']}")
        if state["bg"]: cls.append(f"bg{state['bg']}")
        return cls

    for m in ANSI_RE.finditer(line):
        if m.start() > pos:
            out.append(_escape_html(line[pos:m.start()]))

        codes = [c for c in (m.group(1) or "").split(";") if c != ""]
        if codes:
            for c in codes:
                if c == "0": state.update({"b": False, "u": False, "fg": None, "bg": None})
                elif c == "1": state["b"] = True
                elif c == "22": state["b"] = False
                elif c == "4": state["u"] = True
                elif c == "24": state["u"] = False
                elif c in _FG_CODES: state["fg"] = c
                elif c == "39": state["fg"] = None
                elif c in _BG_CODES: state["bg"] = c
                elif c == "49": state["bg"] = None

            if span_open:
                out.append("</span>")
                span_open = False
            cls = state_classes()
            if cls:
                out.append(f'<span class="{" ".join(cls)}">')
                span_open = True

        pos = m.end()

    if pos < len(line):
        out.append(_escape_html(line[pos:]))

    if span_open:
        out.append("</span>")

    return "".join(out)

def _append_log_to_buffer(tag: str, raw_line: str, *, archive_line: bool = True) -> None:
    global WATCH_LOG_NEXT_SEQ
    t = _norm_log_tag(tag)
    safe_line = _redact_secrets_in_text(raw_line)
    if archive_line:
        from services.log_archive import capture
        capture(t, safe_line, watcher=t in WATCH_LOG_TAGS)
    html = ansi_to_html(safe_line.rstrip("\n"))
    if t in WATCH_LOG_TAGS:
        with WATCH_LOG_LOCK:
            stamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            WATCH_LOG_BUFFER.append((WATCH_LOG_NEXT_SEQ, t, f"[{stamp}] {html}"))
            WATCH_LOG_NEXT_SEQ += 1
    buf = _get_log_buf(t)
    buf.append(html)
    LOG_NEXT_SEQ[t] = int(LOG_NEXT_SEQ.get(t, 1)) + 1
    if len(buf) > MAX_LOG_LINES:
        drop = len(buf) - MAX_LOG_LINES
        del buf[:drop]
        LOG_BASE_SEQ[t] = int(LOG_BASE_SEQ.get(t, 1)) + drop

def _append_log(tag: str, raw_line: str) -> None:
    t = _norm_log_tag(tag)
    _append_log_to_buffer(t, raw_line)
    if t != DIAG_LOG_TAG:
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _append_log_to_buffer(DIAG_LOG_TAG, f"[{ts}] [{t}] {raw_line}", archive_line=False)

def _install_ui_log_forwarder() -> None:
    try:
        from _logging import log as BASE_LOG  # type: ignore
    except Exception:
        return

    def _hook(ctx: dict[str, Any], level: str, msg: str, line: str, extra: Any | None) -> None:
        try:
            tag = str((ctx or {}).get("module") or "")
            _append_log(tag, line)
        except Exception:
            pass

    try:
        if hasattr(BASE_LOG, "set_hook"):
            BASE_LOG.set_hook(_hook)
    except Exception:
        pass

register_api(app, load_config, log_fn=_append_log)
register_services(app, load_config)

# Expose log buffers to app state
try:
    app.state.LOG_BUFFERS = LOG_BUFFERS
    app.state.MAX_LOG_LINES = MAX_LOG_LINES
except Exception:
    pass

# Host logger
class _UIHostLogger:
    def __init__(self, tag: str = "SYNC", module_name: str | None = None, base_ctx: dict | None = None):
        self._tag = tag
        self._module = module_name
        self._ctx = dict(base_ctx or {})

    def __call__(self, message: str, *, level: str = "INFO", module: str | None = None, extra: dict | None = None) -> None:
        m = module or self._module or self._ctx.get("module")
        lvl = (level or "INFO").upper()
        if lvl == "DEBUG" and not _is_debug_enabled():
            return
        prefix_mod = f"[{m}]" if m else ""
        try:
            _append_log(self._tag, f"{lvl} {prefix_mod} {message}".strip())
        except Exception:
            print(f"{self._tag}: {lvl} {prefix_mod} {message}")

    def set_context(self, **ctx):
        self._ctx.update(ctx)

    def get_context(self) -> dict:
        return dict(self._ctx)

    def bind(self, **ctx):
        c = dict(self._ctx); c.update(ctx)
        module_name = ctx.get("module", self._module)
        return _UIHostLogger(self._tag, module_name, c)

    def child(self, name: str):
        return _UIHostLogger(self._tag, name, dict(self._ctx))

# Orchestrator getter
def _get_orchestrator() -> Orchestrator:
    cfg = load_config()
    return Orchestrator(cfg)

# Startup sequence
@asynccontextmanager
async def _lifespan(app: Any) -> AsyncIterator[None]:
    from services import sync_supervisor

    sync_supervisor.startup()
    from services.view_cache import CACHES
    for view_cache in CACHES:
        view_cache.start()
    app.state.watch_groups = {}
    app.state.watch_manager = None
    _apply_debug_env_from_config()
    _install_ui_log_forwarder()

    try:
        from providers.scrobble.currently_watching import clear_watcher_streams
        cleared = clear_watcher_streams()
        if cleared:
            LOG(f"Cleared {cleared} now-playing entries left by watchers before the restart", level="INFO", module="SCROBBLE")
    except Exception as e:
        LOG(f"Clearing watcher now-playing entries failed: {e}", level="WARN", module="SCROBBLE")

    try:
        from services.playlists import move_exclusions
        moved = move_exclusions()
        if moved:
            LOG(f"Moved {moved} excluded list titles to the ignored items", level="INFO", module="PLAYLISTS")
    except Exception as e:
        LOG(f"Moving excluded list titles failed: {e}", level="WARN", module="PLAYLISTS")

    started = False
    try:
        cfg = load_config() or {}
        sc = (cfg.get("scrobble") or {}) or {}
        watch = (sc.get("watch") or {}) if isinstance(sc.get("watch"), dict) else {}
        from providers.scrobble.sources import source_enabled
        from providers.webhooks.config import active_webhook_endpoints
        want_webhooks = source_enabled(cfg, "webhook") and bool(active_webhook_endpoints(cfg))
        want_autostart = source_enabled(cfg, "watcher") and bool(watch.get("autostart"))

        if want_webhooks:
            from providers.webhooks.config import describe_active_webhooks

            for message, level in describe_active_webhooks(cfg):
                LOG(message, level=level, module="WEBHOOK")
        if want_webhooks and source_enabled(cfg, "watcher"):
            LOG(
                "Webhook and Watcher are both enabled, do not use both for the same tracker.",
                level="WARN",
                module="SCROBBLE",
            )

        if want_autostart:
            try:
                from providers.scrobble.watch_manager import start_from_config as _wm_start
                res = _wm_start(app)
                if isinstance(res, dict):
                    started = any(bool(g.get("running")) for g in (res.get("groups") or []))
                _UIHostLogger("WATCH", "WATCH")(
                    "watch routes autostarted" if started else "watch routes autostart returned but not running",
                    level="INFO",
                )
            except Exception as e:
                try:
                    _UIHostLogger("WATCH", "WATCH")(f"watch routes autostart failed: {e}", level="ERROR")
                except Exception:
                    pass
        else:
            if watch.get("autostart") is False:
                _UIHostLogger("WATCH", "WATCH")("Autostart is disabled", level="INFO")
            else:
                _UIHostLogger("WATCH", "WATCH")("watch autostart not requested", level="INFO")
    except Exception as e:
        try:
            _UIHostLogger("WATCH", "WATCH")(f"watch autostart check failed: {e}", level="ERROR")
        except Exception:
            pass


    try:
        from cw_platform.config_base import CONFIG as _tracker_config_dir
        from services.tracker_migration import start as _start_tracker_migration
        from services.tracker_storage_maintenance import start as _start_tracker_storage
        from services.tracker_month import start as _start_tracker_month
        from services.tracker_automation import start as _start_tracker_automation
        from services.tracker_inventory import start as _start_tracker_inventory

        _start_tracker_migration(load_config() or {}, _tracker_config_dir)
        _start_tracker_storage(load_config, _tracker_config_dir)
        _start_tracker_month(load_config, _tracker_config_dir)
        _start_tracker_automation(load_config, _tracker_config_dir)
        _start_tracker_inventory(load_config)
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"tracker database move startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from api.profileAPI import start_index_warm

        start_index_warm()
    except Exception:
        pass
    try:
        from api.dashboardAPI import start_widgets_warm

        start_widgets_warm()
    except Exception:
        pass
    try:
        global scheduler
        if scheduler is not None:
            from services.scheduling import scheduler_should_run

            effective_enabled = scheduler_should_run(load_config() or {})
            if effective_enabled:
                scheduler.start()
                if hasattr(scheduler, "refresh"):
                    scheduler.refresh()
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"scheduler startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from cw_platform.event_archive.retention import start_worker as _start_event_retention

        _start_event_retention()
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"event retention startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from services.pair_state_maintenance import start as _start_pair_state_cleanup

        _start_pair_state_cleanup(load_config, CONFIG_DIR)
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"pair state cleanup startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from cw_platform.anime_mapping.auto_update import refresh_from_config as _anime_mapping_refresh_auto_update

        _anime_mapping_refresh_auto_update(load_config)
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"anime mapping auto-update startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from cw_platform.token_refresh import start_worker as _start_token_refresh

        _start_token_refresh()
    except Exception as e:
        try:
            _UIHostLogger("AUTH")(f"token refresh worker startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from services.plex_cloud_worker import start as _start_plex_cloud

        _start_plex_cloud(load_config)
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"Plex cloud worker startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        from services.health_alerts import start_worker as _start_health_alerts

        _start_health_alerts(app, load_config, log_fn=lambda msg: _UIHostLogger("SYNC", "SCHED")(msg, level="INFO"))
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"health alerts worker startup error: {e}", level="ERROR")
        except Exception:
            pass
    from services import backup_manager
    backup_manager.start()
    try:
        from services.notification_push import start as _start_notification_push

        _start_notification_push(load_config)
    except Exception as e:
        try:
            _UIHostLogger("SYNC")(f"notification push startup error: {e}", level="ERROR")
        except Exception:
            pass
    try:
        yield
    finally:
        await asyncio.to_thread(sync_supervisor.shutdown, RUNNING_PROCS.get("SYNC"))
        backup_manager.stop()
        from services.view_cache import CACHES
        for view_cache in CACHES:
            view_cache.stop()
        try:
            from services.notification_push import stop as _stop_notification_push

            _stop_notification_push()
        except Exception:
            pass
        try:
            from services.tracker_storage_maintenance import stop as _stop_tracker_storage
            from services.tracker_month import stop as _stop_tracker_month
            from services.tracker_automation import stop as _stop_tracker_automation
            from services.tracker_inventory import stop as _stop_tracker_inventory

            _stop_tracker_storage()
            _stop_tracker_month()
            _stop_tracker_automation()
            _stop_tracker_inventory()
        except Exception:
            pass
        try:
            from api.profileAPI import stop_index_warm

            stop_index_warm()
        except Exception:
            pass
        try:
            from api.dashboardAPI import stop_widgets_warm

            stop_widgets_warm()
        except Exception:
            pass
        try:
            from services.pair_state_maintenance import stop as _stop_pair_state_cleanup

            _stop_pair_state_cleanup()
        except Exception:
            pass
        try:
            from services.plex_cloud_worker import stop as _stop_plex_cloud

            _stop_plex_cloud()
        except Exception:
            pass
        try:
            from services.health_alerts import stop_worker as _stop_health_alerts

            _stop_health_alerts()
        except Exception:
            pass
        try:
            from cw_platform.anime_mapping.auto_update import stop as _anime_mapping_stop_auto_update

            _anime_mapping_stop_auto_update()
        except Exception:
            pass
        try:
            from providers.scrobble.watch_manager import stop_all as _wm_stop
            _wm_stop(app)
        except Exception:
            pass
        try:
            from services.log_archive import archive as _log_archive

            _log_archive().flush()
        except Exception:
            pass

app.router.lifespan_context = _lifespan

_VIEW_EDIT_PATHS = ("/api/tracker/", "/api/manual/", "/api/profile/shelf", "/api/maintenance/", "/api/backups/restore", "/api/editor", "/api/watchlist/")
_INDEX_EDIT_PATHS = (*_VIEW_EDIT_PATHS, "/api/profile/tracker-status", "/api/profile/fix-match", "/api/profile/history/", "/api/profile/hub-accounts",
                     "/api/config", "/api/user-profiles", "/api/provider-instances")

# Middleware: disable caching for API responses
@app.middleware("http")
async def cache_headers_for_api(request: Request, call_next):
    path = request.url.path
    writes = request.method in {"POST", "PUT", "PATCH", "DELETE"} and not path.endswith("/preview") and path not in {"/api/editor/origin", "/api/editor/episode-alignment"}
    edits = writes and path.startswith(_INDEX_EDIT_PATHS)
    if edits:
        from services import profile_history_store
        profile_history_store.edited()
    resp = await call_next(request)
    if edits and resp.status_code < 400:
        profile_history_store.edited()
    if writes and resp.status_code < 400 and path.startswith(_VIEW_EDIT_PATHS):
        from services.view_cache import CACHES
        for view_cache in CACHES:
            if path.startswith(("/api/maintenance/", "/api/backups/restore")):
                view_cache.invalidate(CONFIG_DIR)
            else:
                view_cache.mark_stale()
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "DENY")
    resp.headers.setdefault("Referrer-Policy", "same-origin")
    resp.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    resp.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob: https://image.tmdb.org https://www.themoviedb.org https://media.trakt.tv; connect-src 'self'; font-src 'self'; frame-src 'self' https://wiki.crosswatch.app https://www.youtube-nocookie.com https://www.youtube.com https://player.vimeo.com; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'",
    )

    avatar_path = path.startswith("/api/profile/avatar") or (path.startswith("/api/user-profiles/") and path.endswith("/avatar"))
    versioned_avatar = (request.method == "GET" and avatar_path and bool(request.query_params.get("ts"))
                        and resp.status_code == 200 and str(resp.headers.get("cache-control") or "").startswith("private, max-age="))
    if path.startswith("/api/") and not versioned_avatar:
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["Pragma"] = "no-cache"
        resp.headers["Expires"] = "0"
    elif path.startswith("/assets/") and request.query_params.get("v") and resp.status_code in (200, 304):
        # The global asset token changes whenever a bundled asset changes.
        resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    elif path.startswith("/assets/fonts/") and resp.status_code in (200, 304):
        resp.headers["Cache-Control"] = "public, max-age=86400, stale-while-revalidate=604800"
    return resp

# Files listing API - TODO: move to api/files.py
@app.get("/api/files", tags=["files"])
def api_list_files(
    path: str = Query(..., description="Directory path (absolute or config-relative)")
) -> List[Dict[str, Any]]:
    try:
        p = _resolve_config_scoped_path(path)
    except ValueError:
        return []

    try:
        if not p.exists() or not p.is_dir():
            return []
        out: List[Dict[str, Any]] = []
        for child in sorted(p.iterdir()):
            info: Dict[str, Any] = {
                "name": child.name,
                "is_dir": child.is_dir(),
            }
            try:
                info["size"] = child.stat().st_size
            except Exception:
                pass
            out.append(info)
        return out
    except Exception:
        return []

# Logging API - TODO: move to api/logging.py
@app.get("/api/logs/dump", tags=["logging"])
def logs_dump(channel: str = "TRAKT", n: int = 50):
    channel = _norm_log_tag(channel)
    return {"channel": channel, "lines": _log_lines(channel, tail=n)}

@app.get("/api/logs/stream", tags=["logging"])
async def api_logs_stream_initial(
    request: Request,
    tag: str = Query("SYNC"),
    tail: int | None = Query(None, ge=1, le=MAX_LOG_LINES),
    since: int | None = Query(None, ge=1),
    max_backlog: int | None = Query(None, ge=1, le=MAX_LOG_LINES),
    plain: bool = Query(False),
):
    tag = _norm_log_tag(tag)
    try:
        user = getattr(getattr(request, "state", None), "cw_user", None)
    except Exception:
        user = None
    managed = isinstance(user, dict) and not user.get("is_admin")
    if managed and tag != "SYNC":
        return JSONResponse({"ok": False, "error": "Administrator access required"}, status_code=403, headers={"Cache-Control": "no-store"})
    if tag == DIAG_LOG_TAG and not _is_any_runtime_debug_enabled():
        return JSONResponse({"ok": False, "error": "Debug logging is disabled"}, status_code=403, headers={"Cache-Control": "no-store"})

    def _run_visible(buffer: list[str]) -> bool:
        if not managed:
            return True
        try:
            from api.syncAPI import run_log_visible_to_user

            return run_log_visible_to_user(load_config() or {}, user, buffer)
        except Exception:
            return False

    async def agen():
        current = _get_log_buf(tag)
        visible = _run_visible(current)
        if not visible:
            yield "event: scope\ndata: 1\n\n"
        buf = list(current)
        base = int(LOG_BASE_SEQ.get(tag, int(LOG_NEXT_SEQ.get(tag, 1))))
        if since is not None:
            last_seq = max(int(since), base - 1)
        elif not visible:
            last_seq = base + len(buf) - 1
        else:
            buf_len = len(buf)
            start = max(0, buf_len - int(tail)) if tail else 0
            last_seq = base - 1
            for i in range(start, buf_len):
                line = buf[i]
                seq = base + i
                yield f"id: {seq}\ndata: {_log_stream_text(line, plain)}\n\n"
                last_seq = seq
            last_seq = max(last_seq, base + buf_len - 1)
        last = time.time()
        while True:
            if await request.is_disconnected():
                break
            new_buf = _get_log_buf(tag)
            base = int(LOG_BASE_SEQ.get(tag, int(LOG_NEXT_SEQ.get(tag, 1))))
            if last_seq < base - 1:
                last_seq = base - 1
            if not _run_visible(new_buf):
                last_seq = max(last_seq, base + len(new_buf) - 1)
                if time.time() - last > 15:
                    yield "event: ping\ndata: 1\n\n"
                    last = time.time()
                await asyncio.sleep(0.25)
                continue
            start_seq = max(last_seq + 1, base)
            start_idx = int(start_seq - base)
            if start_idx < 0:
                start_idx = 0
            if max_backlog:
                backlog = len(new_buf) - start_idx
                if backlog > max_backlog:
                    start_idx = max(0, len(new_buf) - int(max_backlog))
                    last_seq = base + start_idx - 1
            for i in range(start_idx, len(new_buf)):
                line = new_buf[i]
                seq = base + i
                yield f"id: {seq}\ndata: {_log_stream_text(line, plain)}\n\n"
                last = time.time()
                last_seq = seq
            if time.time() - last > 15:
                yield "event: ping\ndata: 1\n\n"
                last = time.time()
            await asyncio.sleep(0.25)

    return StreamingResponse(
        agen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, proxy-revalidate",
            "Pragma": "no-cache",
            "Expires": "0",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )

def _watch_log_snapshot(tags: List[str], after: int, limit: int | None) -> tuple[int, list[tuple[int, str, str]]]:
    with WATCH_LOG_LOCK:
        latest = WATCH_LOG_NEXT_SEQ - 1
        rows = list(WATCH_LOG_BUFFER)
    selected: list[tuple[int, str, str]] = []
    counts: dict[str, int] = {}
    for row in reversed(rows):
        seq, tag, _line = row
        if seq <= after:
            break
        if tag not in tags or (limit and counts.get(tag, 0) >= limit):
            continue
        counts[tag] = counts.get(tag, 0) + 1
        selected.append(row)
    selected.reverse()
    return latest, selected


@app.get("/api/logs/watcher", tags=["logging"])
async def api_logs_watcher(
    request: Request,
    tail: int = Query(200, ge=1, le=3000),
    tags: str = Query("", description="Optional CSV override"),
    max_backlog: int | None = Query(None, ge=1, le=3000),
    skip_backlog: bool = Query(False),
    plain: bool = Query(False),
):
    try:
        user = getattr(getattr(request, "state", None), "cw_user", None)
    except Exception:
        user = None
    if isinstance(user, dict) and not user.get("is_admin"):
        return JSONResponse({"ok": False, "error": "Administrator access required"}, status_code=403, headers={"Cache-Control": "no-store"})
    tags_sel = _watch_log_selection(tags)

    async def agen():
        last_seq, rows = _watch_log_snapshot(tags_sel, 0, int(tail))
        if not skip_backlog:
            for _seq, tag, line in rows:
                safe = _log_stream_text(line, plain)
                yield f"event: {tag}\ndata: {safe}\n\n"

        last = time.time()
        while True:
            if await request.is_disconnected():
                break

            last_seq, rows = _watch_log_snapshot(tags_sel, last_seq, max_backlog)
            for _seq, tag, line in rows:
                safe = _log_stream_text(line, plain)
                yield f"event: {tag}\ndata: {safe}\n\n"
                last = time.time()

            if time.time() - last > 15:
                yield "event: ping\ndata: 1\n\n"
                last = time.time()

            await asyncio.sleep(0.25)

    return StreamingResponse(
        agen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, proxy-revalidate",
            "Pragma": "no-cache",
            "Expires": "0",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )

# Scheduler sync starter
def _start_sync_from_scheduler(payload: dict[str, Any] | None = None) -> bool:
    p = dict(payload or {})
    raw_backup = p.get("backup")
    backup: dict[str, Any] = raw_backup if isinstance(raw_backup, dict) else {}
    backup_job_id = str(p.get("backup_job_id") or "").strip()
    scheduler_mode = str(p.get("scheduler_mode") or "").strip().lower()
    if backup_job_id or scheduler_mode == "advanced_backup" or backup:
        try:
            if backup.get("managed"):
                from services.backup_manager import enqueue

                enqueue("scheduler")
                return True
            from services.backups import create_backup, render_backup_label_template
            from services.backup_manager import prune_local

            scope = str(backup.get("scope") or "app_state").strip().lower()
            label_template = str(backup.get("label_template") or backup.get("labelTemplate") or "").strip()
            try:
                retention_days = max(0, int(backup.get("retention_days") or 0))
            except Exception:
                retention_days = 0
            try:
                max_backups = max(0, int(backup.get("max_backups") or 0))
            except Exception:
                max_backups = 0
            auto_delete_old = backup.get("auto_delete_old") is True
            label = render_backup_label_template(label_template, scope=scope)
            BACKUP_LOG.info(f"scheduled backup starting scope={scope} job={backup_job_id or 'default'}")
            BACKUP_LOG.debug(
                "scheduled backup options",
                extra={
                    "scope": scope,
                    "job_id": backup_job_id or "default",
                    "retention_days": retention_days,
                    "max_backups": max_backups,
                    "auto_delete_old": auto_delete_old,
                    "include_snapshots": bool(backup.get("include_snapshots")),
                    "include_reports": bool(backup.get("include_reports")),
                    "include_cache": bool(backup.get("include_cache")),
                },
            )
            res = create_backup(
                scope=scope,
                label=label,
                include_snapshots=bool(backup.get("include_snapshots")),
                include_reports=bool(backup.get("include_reports")),
                include_cache=bool(backup.get("include_cache")),
                trigger="scheduler",
                job_id=backup_job_id,
            ) or {}
            _append_log(
                "SYNC",
                f"[i] Scheduler backup: saved {scope} -> {res.get('path') or 'backup created'}",
            )
            BACKUP_LOG.success(f"scheduled backup completed scope={scope} path={res.get('path') or 'backup created'}")
            if auto_delete_old:
                cleanup = prune_local(
                    retention_days=retention_days,
                    max_backups=max_backups,
                    auto_delete_old=True,
                    job_id=backup_job_id,
                    trigger="scheduler",
                ) or {}
                deleted = cleanup.get("deleted") or []
                if deleted:
                    _append_log("SYNC", f"[i] Scheduler backup retention: deleted {len(deleted)} old backup(s)")
                BACKUP_LOG.debug(
                    "scheduled backup retention completed",
                    extra={"deleted": len(deleted), "errors": len(cleanup.get("errors") or [])},
                )
            return True
        except Exception as e:
            _append_log("SYNC", f"[!] Scheduler backup failed: {type(e).__name__}")
            BACKUP_LOG.error(f"scheduled backup failed: {type(e).__name__}")
            BACKUP_LOG.debug("scheduled backup failure detail", extra={"error_type": type(e).__name__})
            return False

    raw_capture = p.get("capture")
    capture: dict[str, Any] = raw_capture if isinstance(raw_capture, dict) else {}
    capture_job_id = str(p.get("capture_job_id") or "").strip()
    if capture_job_id or scheduler_mode == "advanced_capture" or capture:
        try:
            from services.snapshots import create_snapshot, enforce_capture_retention, render_capture_label_template

            provider = str(capture.get("provider") or "").strip().upper()
            instance = str(capture.get("instance") or capture.get("instance_id") or "default").strip() or "default"
            feature = str(capture.get("feature") or "").strip().lower()
            label_template = str(capture.get("label_template") or capture.get("labelTemplate") or "").strip()
            try:
                retention_days = max(0, int(capture.get("retention_days") or 0))
            except Exception:
                retention_days = 0
            try:
                max_captures = max(0, int(capture.get("max_captures") or 0))
            except Exception:
                max_captures = 0
            auto_delete_old = capture.get("auto_delete_old") is True
            if not provider or not feature:
                _append_log("SYNC", "[!] Scheduler capture: missing provider or feature")
                try:
                    from cw_platform.event_archive import record_capture

                    record_capture(provider, instance, feature, trigger="scheduler", ok=False, reason="Capture schedule has no provider or feature")
                except Exception:
                    pass
                return False

            label = render_capture_label_template(
                label_template,
                provider=provider,
                instance=instance,
                feature=feature,
            )
            res = create_snapshot(provider, feature, label=label, instance_id=instance, trigger="scheduler") or {}
            complete = res.get("ok") is not False
            _append_log(
                "SYNC",
                f"[i] Scheduler capture: saved {provider} {feature} ({instance}) -> {res.get('path') or 'capture created'}"
                if complete else
                f"[!] Scheduler capture: {provider} {feature} ({instance}) -> {res.get('path') or 'no file'}. {res.get('message') or 'Capture incomplete.'}",
            )
            if auto_delete_old:
                cleanup = enforce_capture_retention(
                    provider,
                    feature,
                    instance_id=instance,
                    retention_days=retention_days,
                    max_captures=max_captures,
                    auto_delete_old=True,
                    incomplete_only=not complete,
                    trigger="scheduler",
                ) or {}
                deleted = cleanup.get("deleted") or []
                if deleted:
                    _append_log("SYNC", f"[i] Scheduler capture cleanup: removed {len(deleted)} older capture(s)")
                if cleanup.get("errors"):
                    _append_log("SYNC", f"[!] Scheduler capture cleanup issues: {', '.join(map(str, cleanup.get('errors') or []))}")
            return complete
        except Exception as e:
            _append_log("SYNC", f"[!] Scheduler capture failed: {e}")
            return False

    try:
        p.setdefault("source", "scheduler")
        res = api_run_sync(p) or {}
    except Exception as e:
        _append_log("SYNC", f"[!] Scheduler: api_run_sync failed: {e}")
        return False

    if not res.get("ok"):
        return False
    if res.get("skipped"):
        _append_log("SYNC", f"[i] Scheduler: skipped run ({res.get('skipped')})")
        return False

    return True


def scheduler_handle_event(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    try:
        if scheduler is None or not hasattr(scheduler, "handle_event"):
            return {"ok": False, "reason": "scheduler_unavailable"}
        return scheduler.handle_event(payload or None)  # type: ignore[union-attr]
    except Exception as e:
        try:
            _append_log("SYNC", f"[!] Scheduler event bridge failed: {e}")
        except Exception:
            pass
        return {"ok": False, "reason": "bridge_error"}


def scheduler_event_from_scrobble(
    ev: Any,
    *,
    source: str = "watcher",
    route_id: str = "",
    provider: str = "",
    provider_instance: str = "",
) -> dict[str, Any]:
    ids = {}
    try:
        ids = dict(getattr(ev, "ids", {}) or {})
    except Exception:
        ids = {}
    progress = getattr(ev, "progress", None)
    event_name = str(getattr(ev, "action", "") or "").strip().lower()
    finished = bool(event_name == "stop" and isinstance(progress, int) and progress >= 95)
    return {
        "source": str(source or "").strip().lower(),
        "route_id": str(route_id or "").strip(),
        "provider": str(provider or "").strip().lower(),
        "provider_instance": str(provider_instance or "").strip(),
        "event": event_name,
        "account": str(getattr(ev, "account", "") or "").strip(),
        "media_type": str(getattr(ev, "media_type", "") or "").strip().lower(),
        "progress": progress if isinstance(progress, int) else None,
        "finished": finished,
        "session_key": str(getattr(ev, "session_key", "") or "").strip(),
        "title": str(getattr(ev, "title", "") or "").strip(),
        "ids": ids,
        "ts": int(time.time()),
    }

scheduler = SyncScheduler(
    load_config, save_config,
    run_sync_fn=_start_sync_from_scheduler,
    is_sync_running_fn=_is_sync_running,
    log_fn=_UIHostLogger("SYNC", "SCHED"),
)

from cw_platform.metadata import MetadataManager as _MetadataMgr

# Metadata manager
_METADATA = _MetadataMgr(load_config, save_config)

# Entry point
def main(host: str = "0.0.0.0", port: int = 8787) -> None:
    cfg = load_config()
    ui = cfg.get("ui")
    if not isinstance(ui, dict):
        ui = {}
    protocol = str(ui.get("protocol") or "http").strip().lower()
    if protocol not in ("http", "https"):
        protocol = "http"

    ip = get_primary_ip() or "127.0.0.1"
    boot = LOG.child("BOOT")
    boot.info(_c(f"CROSSWATCH Engine {CURRENT_VERSION}{build_files.version_mark()} running:", BLUE))
    boot.info(f"  {_c('Local:', DIM)}   {_c(f'{protocol}://127.0.0.1:{port}', GREEN)}")
    boot.info(f"  {_c('Docker:', DIM)}  {_c(f'{protocol}://{ip}:{port}', GREEN)}")
    boot.info(f"  {_c('Bind:', DIM)}    {_c(f'{host}:{port}', GREEN)}")
    boot.info(f"  {_c('Mode:', DIM)}    {'CLI/API only' if _cli_only_mode() else 'Web UI + CLI/API'}")
    boot.info("")
    boot.info(f"  {_c('Cache:', DIM)}      {CACHE_DIR}")
    boot.info(f"  {_c('CW_STATE:', DIM)}   {CW_STATE_DIR}")
    boot.info(f"  {_c('Tombstones:', DIM)} {TOMBSTONES_PATH} (JSON)")
    boot.info(f"  {_c('Config:', DIM)}     {CONFIG_DIR / 'config.json'} (JSON)")

    db_path: Any = None
    try:
        from cw_platform.local_db import crosswatch_db_path

        db_path = crosswatch_db_path(CONFIG_DIR)
    except Exception:
        db_path = CONFIG_DIR / ".cw_databases" / "crosswatch.sqlite3"
    boot.info(f"  {_c('Database:', DIM)}   {db_path} (SQLite)")

    try:
        from cw_platform.local_db.diagnostics import diagnostics as _runtime_db_diagnostics

        rt = _runtime_db_diagnostics(CONFIG_DIR, full=False)
        if rt.get("ok"):
            raw_counts = rt.get("table_counts")
            counts: dict[str, Any] = raw_counts if isinstance(raw_counts, dict) else {}
            version = rt.get("schema_version") or rt.get("expected_schema_version") or "?"
            size = _fmt_bytes(
                int(rt.get("size_bytes") or 0)
                + int(rt.get("wal_size_bytes") or 0)
                + int(rt.get("shm_size_bytes") or 0)
            )
            state_blocks = int(counts.get("provider_feature_state") or 0)
            baseline_items = int(counts.get("baseline_items") or 0)
            status = "Ready" if rt.get("healthy") else "Warning"
            color = GREEN if rt.get("healthy") else YELLOW
            runtime_msg = f"Runtime DB: {status} - schema v{version} - {state_blocks:,} feature blocks - {baseline_items:,} items - {size}"
            boot.info(f"              {_c(runtime_msg, color)}")
        else:
            runtime_msg = f"Runtime DB: error - {rt.get('error') or 'unavailable'}"
            boot.info(f"              {_c(runtime_msg, RED)}")
    except Exception as exc:
        boot.info(f"              {_c(f'Runtime DB: error - {exc}', RED)}")

    try:
        from cw_platform.event_archive import boot_check as _events_boot_check

        ev = _events_boot_check(state_dir=CW_STATE_DIR, reports_dir=REPORT_DIR)
        ev_color = GREEN if ev.get("status") in ("ready", "created") else (RED if not ev.get("ok") else YELLOW)
        ev_status = str(ev.get("status") or "unknown").capitalize()
        ev_version = ev.get("schema_version") or "?"
        ev_events = int(ev.get("events") or 0)
        boot.info(f"              {_c(f'Event archive: {ev_status} - schema v{ev_version} - {ev_events:,} events - shared runtime database', ev_color)}")
    except Exception as exc:
        boot.info(f"              {_c(f'Event archive: error - {exc}', RED)}")

    try:
        from cw_platform.anime_mapping import boot_check as _anime_boot_check

        am = _anime_boot_check(cfg=cfg)
        am_status = str(am.get("status") or "unknown")
        am_color = GREEN if am.get("ok") else RED
        if am_status in ("disabled", "missing"):
            am_color = DIM
        elif am_status == "reindexed":
            am_color = YELLOW
        if am_status in ("ready", "reindexed"):
            am_msg = (
                f"Anime mapping: {am_status.capitalize()} - schema v{am.get('expected_schema_version')} - "
                f"{int(am.get('source_count') or 0):,} sources - {int(am.get('edge_count') or 0):,} edges - "
                f"{_fmt_bytes(am.get('size_bytes') or 0)}"
            )
        else:
            am_msg = f"Anime mapping: {am.get('message') or am_status}"
        boot.info(f"              {_c(am_msg, am_color)}")
    except Exception as exc:
        boot.info(f"              {_c(f'Anime mapping: error - {exc}', RED)}")
    boot.info("")

    debug = bool((cfg.get("runtime") or {}).get("debug"))
    debug_http = bool((cfg.get("runtime") or {}).get("debug_http"))

    uv_args: dict[str, Any] = {
        "host": host,
        "port": port,
        "log_level": ("debug" if debug else "warning"),
        "access_log": debug_http,
        "timeout_graceful_shutdown": 5,
    }

    if protocol == "https":
        tls = ui.get("tls")
        if not isinstance(tls, dict):
            tls = {}
        self_signed = bool(tls.get("self_signed", True))
        hostname = str(tls.get("hostname") or "localhost").strip() or "localhost"
        try:
            valid_days = int(tls.get("valid_days") or 825)
        except Exception:
            valid_days = 825

        cert_path, key_path = resolve_tls_paths(cfg, CONFIG_DIR)
        if self_signed:
            alt_dns_raw = tls.get("alt_dns") if isinstance(tls, dict) else None
            alt_ips_raw = tls.get("alt_ips") if isinstance(tls, dict) else None
            alt_dns: list[str] = [str(x) for x in alt_dns_raw] if isinstance(alt_dns_raw, list) else []
            alt_ips: list[str] = [str(x) for x in alt_ips_raw] if isinstance(alt_ips_raw, list) else []
            ensure_self_signed_cert(
                cert_path,
                key_path,
                hostname=hostname,
                valid_days=valid_days,
                alt_dns=[hostname, "localhost", socket.gethostname(), *alt_dns],
                alt_ips=["127.0.0.1", ip, *alt_ips],
            )
        else:
            if not cert_path.exists() or not key_path.exists():
                boot.error(f"[!] HTTPS selected but cert/key not found: {cert_path} / {key_path}")
                raise SystemExit(2)

        uv_args["ssl_certfile"] = str(cert_path)
        uv_args["ssl_keyfile"] = str(key_path)

    if app_auth_setup_lock_required(cfg):
        setup_code.ready()

    logging.getLogger("uvicorn.error").addFilter(_ShutdownCancelFilter())
    uvicorn.run(app, **uv_args)


class _ShutdownCancelFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        exc = record.exc_info[1] if record.exc_info else None
        return not (isinstance(exc, asyncio.CancelledError) and str(record.msg).startswith("Exception in ASGI application"))


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run the CrossWatch server")
    parser.add_argument("--host", default=os.getenv("WEB_HOST") or "0.0.0.0")
    parser.add_argument("--port", type=int, default=os.getenv("WEB_PORT") or "8787")
    args = parser.parse_args()
    main(host=args.host, port=args.port)
