# providers/auth/_auth_BINGEBASE.py
# CrossWatch - BingeBase Authentication Provider
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import threading
import time
from collections.abc import Mapping, MutableMapping
from typing import Any

import requests

from ._cleanup import cleanup_remote
from ._auth_base import AuthManifest, AuthStatus
from cw_platform import bingebase_http as bb_http
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.config_base import load_config, provider_refresh, save_config
from cw_platform.provider_instances import ensure_instance_block, normalize_instance_id, resolve_provider_block

try:
    from _logging import log as _real_log
except ImportError:
    _real_log = None


def log(msg: str, level: str = "INFO", module: str = "AUTH", **_: Any) -> None:
    try:
        if _real_log is not None:
            _real_log(msg, level=level, module=module, **_)
        else:
            print(f"[{module}] {level}: {msg}")
    except Exception:
        pass


API_BASE = "https://api.bingebase.com/v1"
DEVICE_CODE_URL = f"{API_BASE}/oauth/device/code"
TOKEN_URL = f"{API_BASE}/oauth/token"
REVOKE_URL = f"{API_BASE}/oauth/revoke"
ME_URL = f"{API_BASE}/me"
CONNECTION_URL = f"{API_BASE}/me/connection"
CAPABILITIES_URL = f"{API_BASE}/capabilities"
VERIFY_URL = "https://bingebase.com/activate"
DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"

DEFAULT_CLIENT_ID = "bb_AxIb3A2Yfhg9W1GEKFo1lBQ5"
CLIENT_ID_ENV = "CROSSWATCH_BINGEBASE_CLIENT_ID"

DEFAULT_SCOPES: tuple[str, ...] = ("read", "write", "scrobble")
SCOPE = " ".join(DEFAULT_SCOPES)
DEVICE_NAME = "CrossWatch"

POLL_INTERVAL_SEC = 5
SLOW_DOWN_STEP_SEC = 5
REFRESH_SKEW_SEC = 300
HTTP_TIMEOUT = 20
MAX_LIMIT_RETRIES = 2
DEFAULT_WATCHED_PERCENT = 90
WATCHED_PERCENT_MIN = 50
WATCHED_PERCENT_MAX = 95
UA = http_user_agent("BingeBaseAuth", override_env="CW_BINGEBASE_UA")
__VERSION__ = "0.1"

_TOKEN_KEYS = (
    "access_token",
    "refresh_token",
    "token_type",
    "scope",
    "expires_at",
    "username",
    "user_id",
)

_REFRESH_LOCKS: dict[str, threading.Lock] = {}
_REFRESH_LOCKS_GUARD = threading.Lock()
_LAST_POLL: dict[str, float] = {}
_LAST_POLL_GUARD = threading.Lock()
_TERMINAL_GRANT_ERRORS = {"invalid_grant", "invalid_client", "unauthorized_client"}
_RETRY_ON = (500, 502, 504)


class BingeBaseAuthError(RuntimeError):
    pass


def now() -> int:
    return int(time.time())


def app_client_id() -> str:
    return str(os.environ.get(CLIENT_ID_ENV) or DEFAULT_CLIENT_ID).strip()


def _refresh_lock(instance_id: Any) -> threading.Lock:
    inst = normalize_instance_id(instance_id)
    with _REFRESH_LOCKS_GUARD:
        lock = _REFRESH_LOCKS.get(inst)
        if lock is None:
            lock = threading.Lock()
            _REFRESH_LOCKS[inst] = lock
        return lock


def _load_full_cfg() -> dict[str, Any]:
    try:
        cfg = load_config() or {}
        return cfg if isinstance(cfg, dict) else dict(cfg)
    except Exception:
        return {}


def _save_full_cfg(cfg: dict[str, Any]) -> None:
    save_config(cfg)


def _headers(token: str | None = None) -> dict[str, str]:
    h = {"Accept": "application/json", "User-Agent": UA}
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


def _body_of(r: requests.Response) -> Mapping[str, Any]:
    try:
        body = r.json() or {}
    except Exception:
        return {}
    return body if isinstance(body, Mapping) else {}


def _error_of(r: requests.Response) -> str:
    body = _body_of(r)
    return str(body.get("error") or body.get("code") or "").strip()


def _retry_after(r: requests.Response) -> int:
    return int(bb_http.retry_after_seconds(getattr(r, "headers", None)))


def _poll_too_soon(device_code: str, interval: int) -> bool:
    stamp = time.monotonic()
    with _LAST_POLL_GUARD:
        last = _LAST_POLL.get(device_code, 0.0)
        if last and stamp - last < max(1, interval):
            return True
        if len(_LAST_POLL) > 32:
            _LAST_POLL.clear()
        _LAST_POLL[device_code] = stamp
        return False


def provider_block(cfg: Mapping[str, Any] | None, instance_id: Any = None) -> dict[str, Any]:
    try:
        return dict(resolve_provider_block(cfg or {}, "bingebase", instance_id) or {})
    except Exception:
        base = (cfg or {}).get("bingebase") if isinstance(cfg, Mapping) else None
        return dict(base or {}) if isinstance(base, Mapping) else {}


def writable_block(cfg: dict[str, Any], instance_id: Any = None) -> dict[str, Any]:
    return ensure_instance_block(cfg, "bingebase", instance_id)


def normalize_auth_method(value: Any = None, block: Mapping[str, Any] | None = None) -> str:
    return "device_code"


def active_method(block: Mapping[str, Any] | None = None) -> str:
    return "device_code"


def set_active_method(block: MutableMapping[str, Any], method: str = "device_code") -> str:
    block["auth_method"] = "device_code"
    return "device_code"


def clear_oauth(block: MutableMapping[str, Any]) -> None:
    for key in _TOKEN_KEYS:
        if key in block:
            block[key] = 0 if key == "expires_at" else ""
    block["watched_percent"] = 0
    block.pop("_pending_device", None)
    block.pop("auth_error", None)


def needs_reconnect(block: Mapping[str, Any] | None) -> bool:
    b = block or {}
    if str(b.get("auth_error") or "") == "reconnect_required":
        return True
    return bool(str(b.get("access_token") or "").strip()) and not str(b.get("refresh_token") or "").strip()


def is_configured(block: Mapping[str, Any] | None) -> bool:
    return bool(str((block or {}).get("access_token") or "").strip())


def about_to_expire(block: Mapping[str, Any], skew_sec: int = REFRESH_SKEW_SEC) -> bool:
    try:
        exp = int(block.get("expires_at") or 0)
    except Exception:
        exp = 0
    return bool(exp and exp - now() <= max(0, int(skew_sec)))


def scopes_of(block: Mapping[str, Any] | None) -> list[str]:
    raw = str((block or {}).get("scope") or "").strip()
    return [s for s in raw.split(" ") if s]


def status_for_block(block: Mapping[str, Any] | None) -> dict[str, Any]:
    b = block or {}
    out: dict[str, Any] = {
        "auth_method": "device_code",
        "connected": is_configured(b) and not needs_reconnect(b),
        "reconnect_required": needs_reconnect(b),
        "client_id_configured": bool(app_client_id()),
        "expires_at": int(b.get("expires_at") or 0),
        "username": str(b.get("username") or ""),
        "user_id": str(b.get("user_id") or ""),
        "scopes": scopes_of(b),
    }
    pend = b.get("_pending_device")
    if isinstance(pend, Mapping) and str(pend.get("user_code") or "").strip():
        out["pending"] = {
            "user_code": str(pend.get("user_code") or ""),
            "verification_uri": str(pend.get("verification_uri") or VERIFY_URL),
            "verification_uri_complete": str(pend.get("verification_uri_complete") or ""),
            "expires_at": int(pend.get("expires_at") or 0),
            "interval": int(pend.get("interval") or POLL_INTERVAL_SEC),
        }
    return out


def _mark_reconnect(inst: str, reason: str) -> None:
    latest = _load_full_cfg()
    writable_block(latest, inst)["auth_error"] = "reconnect_required"
    _save_full_cfg(latest)
    log(f"BINGEBASE: reconnect required ({reason}) (instance={inst})", level="ERROR", module="AUTH")


def _apply_token_response(block: MutableMapping[str, Any], tok: Mapping[str, Any]) -> None:
    try:
        expires_in = int(tok.get("expires_in") or 0)
    except Exception:
        expires_in = 0
    block["access_token"] = str(tok.get("access_token") or "").strip()
    block["refresh_token"] = str(tok.get("refresh_token") or "").strip()
    block["token_type"] = str(tok.get("token_type") or "Bearer").strip() or "Bearer"
    block["scope"] = str(tok.get("scope") or block.get("scope") or "").strip()
    block["expires_at"] = now() + expires_in if expires_in > 0 else 0
    block["auth_method"] = "device_code"
    block.pop("auth_error", None)


def fetch_identity(access_token: str, *, timeout: float = HTTP_TIMEOUT) -> dict[str, Any]:
    if not str(access_token or "").strip():
        return {}
    try:
        r = requests.get(ME_URL, headers=_headers(access_token), timeout=timeout)
    except requests.RequestException:
        return {}
    if r.status_code >= 400:
        return {}
    try:
        data = r.json() or {}
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def identity_fields(me: Mapping[str, Any] | None) -> dict[str, Any]:
    data = me or {}
    user = data.get("user") if isinstance(data.get("user"), Mapping) else {}
    token = data.get("token") if isinstance(data.get("token"), Mapping) else {}
    plan = data.get("plan") if isinstance(data.get("plan"), Mapping) else {}
    connection = data.get("connection") if isinstance(data.get("connection"), Mapping) else {}
    out: dict[str, Any] = {}
    username = str((user or {}).get("username") or "").strip()
    if username:
        out["username"] = username
    user_id = str((user or {}).get("id") or "").strip()
    if user_id:
        out["user_id"] = user_id
    scopes = (token or {}).get("scopes")
    if isinstance(scopes, (list, tuple)):
        out["scopes"] = [str(s) for s in scopes if str(s or "").strip()]
    tier = str((plan or {}).get("tier") or "").strip().lower()
    if tier:
        out["plan"] = tier
    percent = (connection or {}).get("watched_percent")
    if isinstance(percent, int) and not isinstance(percent, bool):
        out["watched_percent"] = percent
    return out


def _store_identity(block: MutableMapping[str, Any], access_token: str) -> None:
    fields = identity_fields(fetch_identity(access_token))
    if fields.get("username"):
        block["username"] = fields["username"]
    if fields.get("user_id"):
        block["user_id"] = fields["user_id"]
    if fields.get("scopes"):
        block["scope"] = " ".join(fields["scopes"])
    block["watched_percent"] = int(fields.get("watched_percent") or 0)


def start_device_code(
    cfg: dict[str, Any] | None = None,
    *,
    instance_id: Any = None,
    timeout: float = HTTP_TIMEOUT,
    **_: Any,
) -> dict[str, Any]:
    cfgd = cfg if isinstance(cfg, dict) else _load_full_cfg()
    inst = normalize_instance_id(instance_id)
    block = writable_block(cfgd, inst)
    cid = app_client_id()
    if not cid:
        return {"ok": False, "error": "missing_client_id", "instance": inst}
    set_active_method(block)

    try:
        r = requests.post(
            DEVICE_CODE_URL,
            json={"client_id": cid, "scope": SCOPE, "device_name": DEVICE_NAME},
            headers=_headers(),
            timeout=timeout,
        )
    except requests.RequestException as e:
        return {"ok": False, "error": "network_error", "detail": str(e), "instance": inst}

    if r.status_code == 429:
        retry = _retry_after(r) or 60
        log(f"BINGEBASE: device code refused (instance={inst} status=429 retry_after={retry}s)", level="WARN", module="AUTH")
        return {"ok": False, "error": "rate_limited", "retry_after": retry, "rate_limit_source": "provider", "instance": inst}
    if r.status_code >= 400:
        return {"ok": False, "error": _error_of(r) or "http_error", "status": int(r.status_code), "instance": inst}

    try:
        data: dict[str, Any] = r.json() or {}
    except ValueError:
        return {"ok": False, "error": "invalid_json", "instance": inst}

    device_code = str(data.get("device_code") or "").strip()
    user_code = str(data.get("user_code") or "").strip()
    if not device_code or not user_code:
        return {"ok": False, "error": "invalid_response", "instance": inst}

    verification_uri = str(data.get("verification_uri") or VERIFY_URL).strip() or VERIFY_URL
    verification_uri_complete = str(data.get("verification_uri_complete") or "").strip()
    try:
        expires_in = int(data.get("expires_in") or 900)
    except Exception:
        expires_in = 900
    try:
        interval = max(1, int(data.get("interval") or POLL_INTERVAL_SEC))
    except Exception:
        interval = POLL_INTERVAL_SEC
    expires_at = now() + expires_in

    block["_pending_device"] = {
        "device_code": device_code,
        "user_code": user_code,
        "verification_uri": verification_uri,
        "verification_uri_complete": verification_uri_complete,
        "interval": interval,
        "expires_at": expires_at,
        "created_at": now(),
    }
    _save_full_cfg(cfgd)

    log(f"BINGEBASE: device code issued (instance={inst})", level="INFO", module="AUTH")
    return {
        "ok": True,
        "instance": inst,
        "user_code": user_code,
        "verification_uri": verification_uri,
        "verification_uri_complete": verification_uri_complete,
        "interval": interval,
        "expires_in": expires_in,
        "expires_at": expires_at,
    }


def poll_device_code(
    cfg: dict[str, Any] | None = None,
    *,
    instance_id: Any = None,
    device_code: str | None = None,
    timeout: float = HTTP_TIMEOUT,
) -> dict[str, Any]:
    cfgd = cfg if isinstance(cfg, dict) else _load_full_cfg()
    inst = normalize_instance_id(instance_id)
    block = writable_block(cfgd, inst)
    cid = app_client_id()
    pend = dict(block.get("_pending_device") or {}) if isinstance(block.get("_pending_device"), Mapping) else {}
    dc = str(device_code or pend.get("device_code") or "").strip()

    if not cid:
        return {"ok": False, "status": "missing_client_id", "instance": inst}
    if not dc:
        return {"ok": False, "status": "no_device_code", "instance": inst}
    pend_expires = int(pend.get("expires_at") or 0)
    if pend_expires and now() >= pend_expires:
        block.pop("_pending_device", None)
        _save_full_cfg(cfgd)
        return {"ok": False, "status": "expired_token", "instance": inst}
    if _poll_too_soon(dc, int(pend.get("interval") or POLL_INTERVAL_SEC)):
        return {"ok": False, "status": "authorization_pending", "instance": inst}

    try:
        r = requests.post(
            TOKEN_URL,
            json={"grant_type": DEVICE_GRANT, "device_code": dc, "client_id": cid},
            headers=_headers(),
            timeout=timeout,
        )
    except requests.RequestException as e:
        return {"ok": False, "status": "network_error", "error": str(e), "instance": inst}

    err = _error_of(r)
    if r.status_code == 429:
        return {"ok": False, "status": "slow_down", "retry_after": _retry_after(r), "instance": inst}
    if r.status_code >= 500:
        return {"ok": False, "status": "server_error", "instance": inst}
    if r.status_code >= 400:
        status = err or "authorization_pending"
        if status == "slow_down":
            pend["interval"] = int(pend.get("interval") or POLL_INTERVAL_SEC) + SLOW_DOWN_STEP_SEC
            block["_pending_device"] = pend
            _save_full_cfg(cfgd)
            return {"ok": False, "status": "slow_down", "interval": pend["interval"], "instance": inst}
        if status in {"expired_token", "access_denied", "invalid_grant"}:
            block.pop("_pending_device", None)
            _save_full_cfg(cfgd)
        return {"ok": False, "status": status, "instance": inst}

    try:
        tok: dict[str, Any] = r.json() or {}
    except ValueError:
        return {"ok": False, "status": "bad_json", "instance": inst}

    access_token = str(tok.get("access_token") or "").strip()
    if not access_token or not str(tok.get("refresh_token") or "").strip():
        return {"ok": False, "status": "no_access_token", "instance": inst}

    _apply_token_response(block, tok)
    block.pop("_pending_device", None)
    _store_identity(block, access_token)
    _save_full_cfg(cfgd)
    set_watched_percent(cfgd, instance_id=inst)

    log(f"BINGEBASE: tokens stored (instance={inst})", level="SUCCESS", module="AUTH")
    return {
        "ok": True,
        "status": "authorized",
        "instance": inst,
        "expires_at": int(block.get("expires_at") or 0),
        "username": str(block.get("username") or ""),
    }


def cancel_device_code(cfg: dict[str, Any] | None = None, *, instance_id: Any = None) -> dict[str, Any]:
    cfgd = cfg if isinstance(cfg, dict) else _load_full_cfg()
    inst = normalize_instance_id(instance_id)
    block = writable_block(cfgd, inst)
    existed = block.pop("_pending_device", None) is not None
    if existed:
        _save_full_cfg(cfgd)
    return {"ok": True, "cancelled": existed, "instance": inst}


def _copy_token_fields(dst: MutableMapping[str, Any], src: Mapping[str, Any]) -> None:
    for key in _TOKEN_KEYS:
        if key in src:
            dst[key] = src.get(key)


def refresh_token(
    cfg: dict[str, Any] | None = None,
    *,
    instance_id: Any = None,
    update_cfg: dict[str, Any] | None = None,
    force: bool = False,
    rejected_token: str | None = None,
    timeout: float = HTTP_TIMEOUT,
    **_: Any,
) -> dict[str, Any]:
    inst = normalize_instance_id(instance_id)
    with _refresh_lock(inst), provider_refresh("bingebase"):
        full = _load_full_cfg()
        block = writable_block(full, inst)
        current = str(block.get("access_token") or "").strip()

        if needs_reconnect(block):
            return {"ok": False, "status": "reconnect_required", "instance": inst, "reconnect_required": True}
        if not force and current and not about_to_expire(block):
            return {"ok": True, "status": "fresh", "instance": inst, "expires_at": int(block.get("expires_at") or 0)}
        rejected = str(rejected_token or "").strip()
        if rejected and current and current != rejected and not about_to_expire(block):
            return {"ok": True, "status": "fresh", "instance": inst, "expires_at": int(block.get("expires_at") or 0)}

        cid = app_client_id()
        rt = str(block.get("refresh_token") or "").strip()
        if not cid or not rt:
            return {"ok": False, "status": "missing_refresh", "instance": inst}

        try:
            r = requests.post(
                TOKEN_URL,
                json={"grant_type": "refresh_token", "refresh_token": rt, "client_id": cid},
                headers=_headers(),
                timeout=timeout,
            )
        except requests.RequestException as e:
            return {"ok": False, "status": "network_error", "error": str(e), "instance": inst}

        err = _error_of(r)
        if r.status_code == 429:
            retry = _retry_after(r)
            log(f"BINGEBASE: refresh rate limited (instance={inst} retry_after={retry or '-'}s)", level="WARN", module="AUTH")
            return {"ok": False, "status": "rate_limited", "retry_after": retry, "instance": inst}
        if r.status_code >= 500:
            log(f"BINGEBASE: refresh failed (instance={inst} status={r.status_code})", level="WARN", module="AUTH")
            return {"ok": False, "status": f"refresh_failed:{r.status_code}", "instance": inst}
        if r.status_code >= 400:
            if err in _TERMINAL_GRANT_ERRORS:
                latest = _load_full_cfg()
                latest_block = writable_block(latest, inst)
                latest_rt = str(latest_block.get("refresh_token") or "").strip()
                if latest_rt and latest_rt != rt and str(latest_block.get("access_token") or "").strip():
                    return {"ok": True, "status": "fresh", "instance": inst, "expires_at": int(latest_block.get("expires_at") or 0)}
                _mark_reconnect(inst, err)
                return {"ok": False, "status": err, "instance": inst, "reconnect_required": True}
            log(f"BINGEBASE: refresh failed (instance={inst} status={r.status_code} error={err or '-'})", level="WARN", module="AUTH")
            return {"ok": False, "status": f"refresh_failed:{r.status_code}", "error": err, "instance": inst}

        try:
            tok: dict[str, Any] = r.json() or {}
        except ValueError:
            return {"ok": False, "status": "refresh_failed:bad_json", "instance": inst}

        if not str(tok.get("access_token") or "").strip() or not str(tok.get("refresh_token") or "").strip():
            return {"ok": False, "status": "refresh_failed:incomplete", "instance": inst}

        _apply_token_response(block, tok)
        latest = _load_full_cfg()
        latest_block = writable_block(latest, inst)
        _copy_token_fields(latest_block, block)
        latest_block["auth_method"] = "device_code"
        latest_block.pop("auth_error", None)
        _save_full_cfg(latest)

        for target in (cfg, update_cfg):
            if isinstance(target, dict):
                try:
                    _copy_token_fields(writable_block(target, inst), block)
                except Exception:
                    pass

        log(f"BINGEBASE: token refreshed (instance={inst})", level="INFO", module="AUTH")
        return {"ok": True, "status": "ok", "instance": inst, "expires_at": int(block.get("expires_at") or 0)}


def revoke_token(
    cfg: Mapping[str, Any] | None = None,
    *,
    instance_id: Any = None,
    token: str | None = None,
    timeout: float = HTTP_TIMEOUT,
) -> dict[str, Any]:
    inst = normalize_instance_id(instance_id)
    block = provider_block(cfg if cfg is not None else _load_full_cfg(), inst)
    cid = app_client_id()
    tok = str(token or block.get("refresh_token") or block.get("access_token") or "").strip()
    if not cid or not tok:
        return {"ok": False, "status": "missing_token", "instance": inst}
    try:
        r = requests.post(REVOKE_URL, json={"token": tok, "client_id": cid}, headers=_headers(), timeout=timeout)
    except requests.RequestException as e:
        return {"ok": False, "status": "network_error", "error": str(e), "instance": inst}
    if r.status_code >= 400:
        return {"ok": False, "status": f"revoke_failed:{r.status_code}", "error": _error_of(r), "instance": inst}
    return {"ok": True, "status": "ok", "instance": inst}


def prepare_auth(
    cfg: Mapping[str, Any] | None,
    *,
    instance_id: Any = None,
    refresh: bool = True,
) -> dict[str, str]:
    inst = normalize_instance_id(instance_id)
    block = provider_block(cfg, inst)
    if needs_reconnect(block):
        raise BingeBaseAuthError("reconnect_required")

    if refresh and (not str(block.get("access_token") or "").strip() or about_to_expire(block)):
        res = refresh_token(dict(cfg or {}), instance_id=inst)
        if not res.get("ok"):
            raise BingeBaseAuthError(str(res.get("status") or "refresh_failed"))
        block = provider_block(_load_full_cfg(), inst)

    token = str(block.get("access_token") or "").strip()
    if not token:
        raise BingeBaseAuthError("missing_access_token")
    return {"Authorization": f"Bearer {token}"}


def merge_auth_kwargs(
    cfg: Mapping[str, Any] | None,
    *,
    instance_id: Any = None,
    kwargs: dict[str, Any] | None = None,
    refresh: bool = True,
) -> dict[str, Any]:
    out = dict(kwargs or {})
    headers = dict(out.get("headers") or {})
    headers.setdefault("Accept", "application/json")
    headers.setdefault("User-Agent", UA)
    headers.update(prepare_auth(cfg, instance_id=instance_id, refresh=refresh))
    out["headers"] = headers
    return out


def limit_of(response: Any) -> str:
    code = getattr(response, "status_code", 0)
    if code not in (429, 503):
        return ""
    try:
        body = response.json() or {}
    except Exception:
        body = {}
    if not isinstance(body, Mapping):
        body = {}
    if code == 503:
        return bb_http.UNAVAILABLE_POLICY if str(body.get("code") or "") == "limits_unavailable" else ""
    return str(body.get("limit") or "").strip().lower() or "minute"


def request_with_auth(
    session: requests.Session,
    method: str,
    url: str,
    *,
    cfg: Mapping[str, Any] | None,
    instance_id: Any = None,
    timeout: float = HTTP_TIMEOUT,
    max_retries: int = 3,
    request_func: Any = None,
    background: bool = False,
    **kwargs: Any,
) -> requests.Response:
    from providers.sync._mod_common import request_with_retries

    call = request_func or request_with_retries
    key = bb_http.account_key(provider_block(cfg, instance_id), instance_id)
    if request_func is None:
        kwargs.setdefault("retry_on", _RETRY_ON)

    def send_once(req_kwargs: dict[str, Any]) -> tuple[requests.Response, bool]:
        bb_http.before_request(key, background=background)
        started = time.time()
        response = call(session, method, url, timeout=timeout, max_retries=max_retries, **req_kwargs)
        code = int(getattr(response, "status_code", 0) or 0)
        limit = limit_of(response)
        bb_http.record_response(key, code, getattr(response, "headers", None), limit, started)
        return response, bool(limit) and limit != bb_http.DAY_POLICY

    def send(req_kwargs: dict[str, Any]) -> requests.Response:
        response, again = send_once(req_kwargs)
        for _attempt in range(MAX_LIMIT_RETRIES):
            if not again:
                break
            response, again = send_once(req_kwargs)
        return response

    req_kwargs = merge_auth_kwargs(cfg, instance_id=instance_id, kwargs=kwargs)
    resp = send(req_kwargs)
    if getattr(resp, "status_code", None) != 401:
        return resp

    used = str((req_kwargs.get("headers") or {}).get("Authorization") or "").removeprefix("Bearer ").strip()
    latest = _load_full_cfg()
    current = str(provider_block(latest, instance_id).get("access_token") or "").strip()
    if used and current and current != used:
        return send(merge_auth_kwargs(latest, instance_id=instance_id, kwargs=kwargs, refresh=False))

    res = refresh_token(dict(cfg or {}), instance_id=instance_id, force=True, rejected_token=used or None)
    if not res.get("ok"):
        return resp
    return send(merge_auth_kwargs(_load_full_cfg(), instance_id=instance_id, kwargs=kwargs, refresh=False))


def watched_percent_for(cfg: Mapping[str, Any] | None) -> int:
    scrobble = (cfg or {}).get("scrobble") if isinstance(cfg, Mapping) else None
    trakt = (scrobble or {}).get("trakt") if isinstance(scrobble, Mapping) else None
    try:
        value = float((trakt or {}).get("watched_at", DEFAULT_WATCHED_PERCENT))
    except (TypeError, ValueError):
        value = float(DEFAULT_WATCHED_PERCENT)
    return max(WATCHED_PERCENT_MIN, min(WATCHED_PERCENT_MAX, int(round(value))))


def set_watched_percent(cfg: dict[str, Any] | None = None, *, instance_id: Any = None, percent: int | None = None) -> bool:
    cfgd = cfg if isinstance(cfg, dict) else _load_full_cfg()
    inst = normalize_instance_id(instance_id)
    wanted = watched_percent_for(cfgd) if percent is None else max(WATCHED_PERCENT_MIN, min(WATCHED_PERCENT_MAX, int(percent)))
    block = provider_block(cfgd, inst)
    if not block.get("access_token") or int(block.get("watched_percent") or 0) == wanted:
        return bool(block.get("access_token"))
    try:
        with requests.Session() as session:
            r = request_with_auth(session, "POST", CONNECTION_URL, cfg=cfgd, instance_id=inst,
                                  json={"watched_percent": wanted}, max_retries=1)
    except (requests.RequestException, BingeBaseAuthError, bb_http.LimitReached) as exc:
        log(f"BINGEBASE: watched threshold not set ({type(exc).__name__})", level="WARNING", module="AUTH")
        return False
    if getattr(r, "status_code", 0) >= 400:
        log(f"BINGEBASE: watched threshold refused (status={r.status_code})", level="WARNING", module="AUTH")
        return False
    if isinstance(cfg, dict):
        writable_block(cfg, inst)["watched_percent"] = wanted
    try:
        latest = _load_full_cfg()
        writable_block(latest, inst)["watched_percent"] = wanted
        _save_full_cfg(latest)
    except OSError as exc:
        log(f"BINGEBASE: watched threshold set but not saved ({type(exc).__name__})", level="WARNING", module="AUTH")
    log(f"BINGEBASE: watched threshold set to {wanted}% (instance={inst})", level="INFO", module="AUTH")
    return True


class BingeBaseAuth:
    name = "BINGEBASE"
    label = "BingeBase"

    def manifest(self) -> AuthManifest:
        return AuthManifest(
            name=self.name,
            label=self.label,
            flow="device_code",
            fields=[],
            actions={"start": True, "finish": True, "refresh": True, "disconnect": True},
            verify_url=VERIFY_URL,
            notes="Device code only. CrossWatch ships a public BingeBase app id, so no keys are required.",
        )

    def capabilities(self) -> dict[str, Any]:
        return {"device_code": True, "refresh": True, "revoke": True}

    def get_status(self, cfg: Mapping[str, Any] | None = None, *, instance_id: Any = None) -> AuthStatus:
        cfgd = cfg if cfg is not None else _load_full_cfg()
        inst = normalize_instance_id(instance_id)
        block = provider_block(cfgd, inst)
        label = self.label if inst == "default" else f"{self.label} ({inst})"
        return AuthStatus(
            connected=is_configured(block) and not needs_reconnect(block),
            label=label,
            user=str(block.get("username") or "") or None,
            expires_at=int(block.get("expires_at") or 0) or None,
            scopes=scopes_of(block) or None,
        )

    def start(
        self,
        cfg: MutableMapping[str, Any] | None = None,
        redirect_uri: str | None = None,
        *,
        instance_id: Any = None,
    ) -> dict[str, Any]:
        return start_device_code(dict(cfg or _load_full_cfg()), instance_id=instance_id)

    def finish(
        self,
        cfg: MutableMapping[str, Any] | None = None,
        *,
        instance_id: Any = None,
        **payload: Any,
    ) -> AuthStatus:
        poll_device_code(dict(cfg or _load_full_cfg()), instance_id=instance_id, device_code=str(payload.get("device_code") or "").strip() or None)
        return self.get_status(_load_full_cfg(), instance_id=instance_id)

    def refresh(self, cfg: MutableMapping[str, Any] | None = None, *, instance_id: Any = None) -> AuthStatus:
        try:
            refresh_token(dict(cfg or _load_full_cfg()), instance_id=instance_id)
        except Exception:
            pass
        return self.get_status(_load_full_cfg(), instance_id=instance_id)

    def disconnect(self, cfg: MutableMapping[str, Any] | None = None, *, instance_id: Any = None) -> AuthStatus:
        cfgd = dict(cfg or _load_full_cfg())
        inst = normalize_instance_id(instance_id)
        block = writable_block(cfgd, inst)
        remote = {"bingebase": dict(block)}
        clear_oauth(block)
        _save_full_cfg(cfgd)
        if str(remote["bingebase"].get("refresh_token") or "").strip():
            cleanup_remote(revoke_token, remote)
        log(f"BINGEBASE: disconnected (instance={inst})", level="INFO", module="AUTH")
        return self.get_status(cfgd, instance_id=inst)

    def html(self, cfg: Mapping[str, Any] | None = None) -> str:
        return html()


PROVIDER = BingeBaseAuth()
__all__ = ["PROVIDER", "BingeBaseAuth", "BingeBaseAuthError", "html", "__VERSION__"]


def html() -> str:
    return r'''<div class="section" id="sec-bingebase">
  <style>
    #sec-bingebase .sub{opacity:.7;font-size:.92em}
    #sec-bingebase .hidden{display:none !important}
    #sec-bingebase .bb-actions{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-top:18px}
    #sec-bingebase #bingebase_device_start{
      background: linear-gradient(135deg,#ff8533,#f8f1e8);
      border-color: rgba(255,133,51,.45);
      box-shadow: 0 0 14px rgba(255,133,51,.28);
      color: #1e1510;
    }
    #sec-bingebase #bingebase_device_start:hover{filter:brightness(1.04);box-shadow:0 0 18px rgba(255,133,51,.42)}
    #sec-bingebase .bb-qc{margin-top:12px;padding:14px;border-radius:12px;border:1px solid rgba(255,133,51,.35);background:rgba(255,133,51,.06)}
    #sec-bingebase .bb-qc-codewrap{display:flex;align-items:center;justify-content:center;gap:12px}
    #sec-bingebase .bb-qc-code{font-size:2em;font-weight:700;letter-spacing:.18em;padding:6px 0 6px .18em;color:#ffb978;text-align:center;text-transform:uppercase;font-variant-numeric:tabular-nums}
    #sec-bingebase .bb-qc-copy{appearance:none;cursor:pointer;display:inline-flex;align-items:center;justify-content:center;width:34px;height:34px;border-radius:9px;flex:0 0 auto;border:1px solid rgba(255,133,51,.35);background:rgba(255,133,51,.08);color:#ffb978;transition:background .15s ease,border-color .15s ease,color .15s ease,transform .12s ease}
    #sec-bingebase .bb-qc-copy:hover{background:rgba(255,133,51,.16);border-color:rgba(255,133,51,.6)}
    #sec-bingebase .bb-qc-copy:active{transform:scale(.94)}
    #sec-bingebase .bb-qc-copy.copied{background:rgba(255,133,51,.24);border-color:rgba(255,133,51,.75)}
    #sec-bingebase .bb-qc-copy svg{width:16px;height:16px;display:block}
    #sec-bingebase .bb-qc-meta{display:flex;justify-content:space-between;gap:12px;margin-top:6px}
  </style>

  <div class="head" data-toggle-section="sec-bingebase">
    <span class="chev"></span><strong>BingeBase</strong>
  </div>

  <div class="body">
    <div class="cw-panel">
      <div class="cw-meta-provider-panel active" data-provider="bingebase">
        <div class="cw-panel-head">
          <div>
            <div class="cw-panel-title">BingeBase</div>
            <div class="muted">Connect your BingeBase account with a device code.</div>
          </div>
        </div>

        <div class="cw-subtiles" style="margin-top:2px">
          <button type="button" class="cw-subtile active" data-sub="auth">Authentication</button>
        </div>

        <div class="cw-subpanels">
          <div class="cw-subpanel active" data-sub="auth">
            <div class="cw-auth-journey" style="--cw-auth-c1:255,133,51;--cw-auth-c2:248,241,232;--cw-auth-logo:url('/assets/img/BINGEBASE.png')">
              <div class="cw-auth-journey-text">
                <div class="cw-auth-journey-title">Connect to BingeBase</div>
                <div class="cw-auth-journey-copy">Click Connect BingeBase and approve the code at bingebase.com/activate. No API keys are needed &mdash; CrossWatch ships its own BingeBase app id.</div>
              </div>
            </div>

            <div id="bingebase_device_panel">
              <input id="bingebase_device_code" type="hidden">
              <div id="bingebase_qc_state" class="bb-qc hidden">
                <div class="bb-qc-codewrap">
                  <div class="bb-qc-code" id="bingebase_qc_code">----&ndash;----</div>
                  <button type="button" id="bingebase_qc_copy" class="bb-qc-copy" title="Copy code" aria-label="Copy code">
                    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2" ry="2"></rect><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"></path></svg>
                  </button>
                </div>
                <div class="sub" id="bingebase_qc_help">Opening bingebase.com/activate &mdash; enter this code there and approve CrossWatch.</div>
                <div class="bb-qc-meta">
                  <span class="sub" id="bingebase_qc_status">Waiting for approval&hellip;</span>
                  <span class="sub" id="bingebase_qc_timer"></span>
                </div>
              </div>
            </div>

            <div class="bb-actions">
              <button id="bingebase_device_start" class="btn" type="button">Connect BingeBase</button>
              <button id="bingebase_device_cancel" class="btn danger hidden" type="button">Cancel</button>
              <button id="bingebase_device_restart" class="btn hidden" type="button">Restart</button>
              <button id="bingebase_disconnect" class="btn danger" type="button">Delete</button>
              <div id="bingebase_msg" class="msg ok hidden" role="status" aria-live="polite"></div>
            </div>
          </div>
        </div>
      </div>
    </div>
  </div>
</div>
'''
