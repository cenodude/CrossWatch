# /api/appAuthAPI.py
# CrossWatch - UI authentication API
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

from typing import Any

import base64
import hashlib
import ipaddress
import hmac
import logging
import os
import re
import secrets
import threading
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

from fastapi import APIRouter, Body, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response

from cw_platform.config_base import CONFIG as CONFIG_DIR, load_config, save_config, update_config as _atomic_update_config
from cw_platform.access_policy import clean_managed_permissions
from cw_platform import i18n, setup_code
from cw_platform.profile_preferences import clean_user_preferences
from cw_platform.event_archive.audit import record_audit
from cw_platform.notification_store import forget_user as forget_notification_state
from cw_platform.provider_instances import list_user_profiles, normalize_overview_scope, normalize_user_profile_id

__all__ = [
    "router",
    "COOKIE_NAME",
    "AUTH_TTL_SEC",
    "MIN_PASSWORD_LENGTH",
    "auth_required",
    "credentials_configured",
    "clean_user_preferences",
    "current_user",
    "effective_user_profile_id",
    "effective_request_profile_id",
    "is_authenticated",
    "is_admin_authenticated",
    "non_admin_api_allowed",
    "reset_pending",
    "setup_lock_required",
    "register_app_auth",
]

COOKIE_NAME = "cw_auth"
AUTH_TTL_SEC = 30 * 24 * 60 * 60
MAX_SESSIONS = 10
MAX_REMEMBER_SESSION_DAYS = 365
DEFAULT_REMEMBER_ME_DAYS = 60
MIN_PASSWORD_LENGTH = 8
PASSWORD_ITERATIONS = 600_000
RECOVERY_CODE_ITERATIONS = 260_000
FORGOT_HELP_URL = "https://wiki.crosswatch.app/"
ADMIN_USER_ID = "administrator"
TOTP_ISSUER = "CrossWatch"
TOTP_STEP_SECONDS = 30
TOTP_DIGITS = 6
TOTP_WINDOW = 1
LOGIN_FAIL_TTL_SEC = 60 * 60

_LOG = logging.getLogger("crosswatch.api.app_auth")

_ERR_CREATE_USER_FAILED = "Unable to create user"
_ERR_UPDATE_USER_FAILED = "Unable to update user"
_ERR_UPDATE_CREDENTIALS_FAILED = "Unable to update credentials"
_ERR_VERIFY_TOTP_FAILED = "Unable to verify two-factor setup"

_LOGIN_FAILS: dict[str, dict[str, Any]] = {}
_TRUSTED_PROXY_CACHE: dict[str, Any] = {"at": 0.0, "nets": []}


def _update_config(mutator: Any) -> tuple[dict[str, Any], Any]:
    if (
        getattr(load_config, "__module__", "") != "cw_platform.config_base"
        or getattr(save_config, "__module__", "") != "cw_platform.config_base"
    ):
        cfg = load_config()
        result = mutator(cfg)
        save_config(cfg)
        return cfg, result
    return _atomic_update_config(mutator)


def _audit(
    request: Request,
    action: str,
    *,
    actor: dict[str, Any] | None = None,
    status: str = "success",
    target_type: str = "",
    target_id: Any = "",
    message: str = "",
    fields: dict[str, Any] | None = None,
) -> None:
    try:
        record_audit(
            action,
            actor=actor,
            request=request,
            status=status,
            target_type=target_type,
            target_id=target_id,
            message=message,
            fields=fields,
            source_kind="app_auth",
        )
    except Exception:
        pass

def _trusted_proxy_nets() -> list[ipaddress._BaseNetwork]:
    now = time.time()
    try:
        if (now - float(_TRUSTED_PROXY_CACHE.get("at") or 0.0)) < 5.0:
            nets = _TRUSTED_PROXY_CACHE.get("nets") or []
            if isinstance(nets, list):
                return nets
    except Exception:
        pass

    raw: Any = []
    try:
        cfg = load_config()
        sec = cfg.get("security") if isinstance(cfg, dict) else {}
        if not isinstance(sec, dict):
            sec = {}
        raw = sec.get("trusted_proxies") or []
    except Exception:
        raw = []

    items = raw if isinstance(raw, (list, tuple, set)) else ([raw] if raw else [])
    nets: list[ipaddress._BaseNetwork] = []
    for it in items:
        s = str(it or "").strip()
        if not s:
            continue
        try:
            if "/" in s:
                nets.append(ipaddress.ip_network(s, strict=False))
            else:
                ip = ipaddress.ip_address(s)
                bits = 32 if ip.version == 4 else 128
                nets.append(ipaddress.ip_network(f"{ip}/{bits}", strict=False))
        except Exception:
            continue

    try:
        _TRUSTED_PROXY_CACHE["at"] = now
        _TRUSTED_PROXY_CACHE["nets"] = nets
    except Exception:
        pass

    return nets


def _ip_is_trusted_proxy(value: Any) -> bool:
    try:
        ip = ipaddress.ip_address(str(value or "").strip())
    except Exception:
        return False
    for net in _trusted_proxy_nets():
        try:
            if ip in net:
                return True
        except Exception:
            continue
    return False


def _is_trusted_proxy_request(request: Request) -> bool:
    host = getattr(getattr(request, "client", None), "host", "") or ""
    return bool(host) and _ip_is_trusted_proxy(host)


def _effective_client_ip(request: Request) -> str:
    peer = getattr(getattr(request, "client", None), "host", "") or "local"
    if not _is_trusted_proxy_request(request):
        return peer

    xff = str(request.headers.get("x-forwarded-for") or "").strip()
    if not xff:
        return peer

    for raw in reversed(xff.split(",")):
        cand = raw.strip()
        if not cand:
            continue
        try:
            ipaddress.ip_address(cand)
        except Exception:
            return peer
        if not _ip_is_trusted_proxy(cand):
            return cand
    return peer


def _effective_scheme_is_https(request: Request) -> bool:
    scheme = str(request.url.scheme).lower()
    if scheme == "https":
        return True

    if _is_trusted_proxy_request(request):
        xf = str(request.headers.get("x-forwarded-proto") or "").split(",", 1)[0].strip().lower()
        if xf == "https":
            return True

    return False

def _now() -> int:
    return int(time.time())


def _b64e(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).decode("ascii").rstrip("=")


def _b64d(s: str) -> bytes:
    pad = "=" * ((4 - (len(s) % 4)) % 4)
    return base64.urlsafe_b64decode((s or "") + pad)


def _sha256_hex(s: str) -> str:
    return hashlib.sha256((s or "").encode("utf-8")).hexdigest()

def _is_sha256_hex(s: str) -> bool:
    v = (s or "").strip().lower()
    if len(v) != 64:
        return False
    for ch in v:
        if ch not in "0123456789abcdef":
            return False
    return True

def _digest_eq(a: str, b: str) -> bool:
    return hmac.compare_digest((a or "").encode("utf-8"), (b or "").encode("utf-8"))


def _pbkdf2_hash(password: str, salt: bytes, *, iterations: int) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", (password or "").encode("utf-8"), salt, int(iterations))


def _cfg_auth(cfg: dict[str, Any]) -> dict[str, Any]:
    a = cfg.get("app_auth")
    return a if isinstance(a, dict) else {}


def _cfg_pwd(a: dict[str, Any]) -> dict[str, Any]:
    p = a.get("password")
    return p if isinstance(p, dict) else {}


def _cfg_session(a: dict[str, Any]) -> dict[str, Any]:
    # Legacy: single-session storage backwards compatibility
    s = a.get("session")
    return s if isinstance(s, dict) else {}


def _cfg_sessions(a: dict[str, Any]) -> list[dict[str, Any]]:
    s = a.get("sessions")
    if not isinstance(s, list):
        return []
    return [x for x in s if isinstance(x, dict)]


def _cfg_remember_session_enabled(a: dict[str, Any]) -> bool:
    return bool(a.get("remember_session_enabled"))


def _cfg_remember_session_days(a: dict[str, Any]) -> int:
    try:
        days = int(a.get("remember_session_days") or 30)
    except Exception:
        days = 30
    if days < 1:
        days = 1
    if days > MAX_REMEMBER_SESSION_DAYS:
        days = MAX_REMEMBER_SESSION_DAYS
    return days


def _normalize_app_user_id(v: Any) -> str:
    raw = str(v or "").strip().lower()
    if not raw:
        return ""
    compact = raw.replace("-", "")
    if re.fullmatch(r"[a-f0-9]{32}", compact):
        return compact
    if re.fullmatch(r"[a-z0-9][a-z0-9-]{1,63}", raw):
        return raw
    return ""


def _cfg_users(a: dict[str, Any], *, create: bool = False) -> dict[str, Any]:
    users = a.get("users")
    if isinstance(users, dict):
        return users
    if create:
        a["users"] = {}
        return a["users"]
    return {}


def _generate_app_user_id(a: dict[str, Any]) -> str:
    users = _cfg_users(a)
    for _ in range(32):
        uid = secrets.token_hex(16)
        if uid not in users:
            return uid
    raise RuntimeError("app_user_id_generation_failed")


def _clean_username(v: Any) -> str:
    return " ".join(str(v or "").strip().split())[:64]


def _clean_permissions(v: Any) -> dict[str, bool]:
    return clean_managed_permissions(v)


def _clean_create_permissions(v: Any) -> dict[str, bool]:
    defaults = {"dashboard": True, "watchlist": True, "playback": True, "write": True}
    if isinstance(v, dict):
        return clean_managed_permissions({**defaults, **v})
    return clean_managed_permissions(defaults)


def _password_hash(password: str, *, iterations: int = PASSWORD_ITERATIONS) -> dict[str, Any]:
    salt = secrets.token_bytes(16)
    iters = int(iterations)
    return {
        "scheme": "pbkdf2_sha256",
        "iterations": iters,
        "salt": _b64e(salt),
        "hash": _b64e(_pbkdf2_hash(password, salt, iterations=iters)),
    }


def _password_matches(pwd: dict[str, Any], password: str) -> bool:
    try:
        salt = _b64d(str(pwd.get("salt") or ""))
        iters = int(pwd.get("iterations") or 260_000)
        want = str(pwd.get("hash") or "")
        got = _b64e(_pbkdf2_hash(password, salt, iterations=iters))
        return bool(want) and hmac.compare_digest(got, want)
    except Exception:
        return False


def _totp_cfg(raw: Any) -> dict[str, Any]:
    return raw if isinstance(raw, dict) else {}


def _totp_enabled(raw: Any) -> bool:
    t = _totp_cfg(raw)
    return bool(t.get("enabled")) and bool(str(t.get("secret") or "").strip())


def _totp_public(raw: Any) -> dict[str, Any]:
    t = _totp_cfg(raw)
    return {"enabled": _totp_enabled(t), "pending": bool(str(t.get("pending_secret") or "").strip())}


def _totp_clean_code(value: Any) -> str:
    return re.sub(r"\D+", "", str(value or ""))[:TOTP_DIGITS]


def _totp_new_secret() -> str:
    return base64.b32encode(secrets.token_bytes(20)).decode("ascii").rstrip("=")


def _totp_key(secret: Any) -> bytes:
    raw = re.sub(r"\s+", "", str(secret or "")).upper()
    if not raw:
        return b""
    raw += "=" * ((8 - (len(raw) % 8)) % 8)
    try:
        return base64.b32decode(raw, casefold=True)
    except Exception:
        return b""


def _hotp(secret: Any, counter: int) -> str:
    key = _totp_key(secret)
    if not key:
        return ""
    msg = int(counter).to_bytes(8, "big")
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    binary = ((digest[offset] & 0x7F) << 24) | ((digest[offset + 1] & 0xFF) << 16) | ((digest[offset + 2] & 0xFF) << 8) | (digest[offset + 3] & 0xFF)
    return str(binary % (10 ** TOTP_DIGITS)).zfill(TOTP_DIGITS)


def _totp_verify(secret: Any, code: Any, *, at: int | None = None) -> bool:
    got = _totp_clean_code(code)
    if len(got) != TOTP_DIGITS:
        return False
    now = _now() if at is None else int(at)
    counter = now // TOTP_STEP_SECONDS
    for drift in range(-TOTP_WINDOW, TOTP_WINDOW + 1):
        want = _hotp(secret, counter + drift)
        if want and hmac.compare_digest(want.encode("ascii"), got.encode("ascii")):
            return True
    return False


def _totp_uri(username: Any, secret: str) -> str:
    account = str(username or "CrossWatch").strip() or "CrossWatch"
    label = quote(f"{TOTP_ISSUER}:{account}", safe="")
    issuer = quote(TOTP_ISSUER, safe="")
    return f"otpauth://totp/{label}?secret={quote(secret, safe='')}&issuer={issuer}&algorithm=SHA1&digits={TOTP_DIGITS}&period={TOTP_STEP_SECONDS}"


def _admin_identity(a: dict[str, Any]) -> dict[str, Any]:
    username = str(a.get("username") or "")
    display_name = _clean_username(a.get("display_name")) or username or "Administrator"
    return {
        "id": ADMIN_USER_ID,
        "username": username,
        "label": display_name,
        "display_name": display_name,
        "avatar_url": _managed_avatar_url(a, ADMIN_USER_ID),
        "role": "admin",
        "is_admin": True,
        "profile_id": "",
        "permissions": _clean_permissions({"dashboard": True, "watchlist": True, "playback": True, "write": True}),
        "totp_enabled": _totp_enabled(a.get("totp")),
        "created_at": int(a.get("created_at") or 0),
        "preferences": clean_user_preferences(a.get("preferences")),
    }


def _linked_avatar_source(raw: dict[str, Any]) -> tuple[str, int]:
    candidates: list[tuple[str, Any]] = []
    plex_sso = raw.get("plex_sso")
    if isinstance(plex_sso, dict):
        candidates.append((str(plex_sso.get("linked_thumb") or plex_sso.get("thumb") or "").strip(), plex_sso.get("linked_at")))
    oidc = raw.get("oidc_identity")
    if isinstance(oidc, dict):
        candidates.append((str(oidc.get("picture") or "").strip(), oidc.get("linked_at")))
    oidc_user = raw.get("oidc")
    if isinstance(oidc_user, dict):
        candidates.append((str(oidc_user.get("picture") or "").strip(), oidc_user.get("linked_at")))
    for url, updated_at in candidates:
        parsed = urlsplit(url)
        if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            continue
        try:
            version = int(updated_at or 0)
        except Exception:
            version = 0
        return url, version
    return "", 0


def _managed_avatar_url(raw: dict[str, Any], user_id: Any = "") -> str:
    avatar = raw.get("avatar")
    version = 0
    if isinstance(avatar, dict):
        name = os.path.basename(str(avatar.get("file") or ""))
        if re.fullmatch(r"[a-f0-9]{32}\.(png|jpg|webp)", name):
            path = Path(CONFIG_DIR) / "profile_avatars" / name
            if path.exists():
                try:
                    version = max(int(avatar.get("updated_at") or 0), int(path.stat().st_mtime_ns // 1_000_000))
                except Exception:
                    version = int(avatar.get("updated_at") or 0)
            else:
                path = None
        else:
            path = None
    else:
        path = None
    if path is None:
        linked_url, linked_version = _linked_avatar_source(raw)
        if not linked_url:
            return ""
        version = linked_version
    uid = _normalize_app_user_id(user_id)
    if uid:
        return f"/api/profile/avatar/{uid}?ts={version}"
    return f"/api/profile/avatar?ts={version}"


def _public_user(user_id: str, raw: dict[str, Any]) -> dict[str, Any]:
    username = _clean_username(raw.get("username"))
    role = "admin" if str(raw.get("role") or "").strip().lower() == "admin" else "user"
    avatar_url = _managed_avatar_url(raw, user_id)
    return {
        "id": user_id,
        "username": username,
        "label": username,
        "display_name": _clean_username(raw.get("display_name")) or username,
        "avatar_url": avatar_url,
        "enabled": bool(raw.get("enabled", True)),
        "role": role,
        "is_admin": role == "admin",
        "profile_id": normalize_user_profile_id(raw.get("profile_id")),
        "permissions": _clean_permissions(raw.get("permissions")),
        "totp_enabled": _totp_enabled(raw.get("totp")),
        "created_at": int(raw.get("created_at") or 0),
        "preferences": clean_user_preferences(raw.get("preferences")),
    }


def _list_managed_users(a: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for user_id, raw in _cfg_users(a).items():
        uid = _normalize_app_user_id(user_id)
        if not uid or not isinstance(raw, dict):
            continue
        public = _public_user(uid, raw)
        if public["username"]:
            rows.append(public)
    rows.sort(key=lambda row: (str(row.get("username") or "").lower(), str(row.get("id") or "")))
    return rows


def _username_in_use(a: dict[str, Any], username: Any, *, exclude_id: Any = None) -> bool:
    clean = _clean_username(username).casefold()
    if not clean:
        return False
    excluded = _normalize_app_user_id(exclude_id)
    if _clean_username(a.get("username")).casefold() == clean and excluded != ADMIN_USER_ID:
        return True
    for row in _list_managed_users(a):
        if excluded and row["id"] == excluded:
            continue
        if _clean_username(row.get("username")).casefold() == clean:
            return True
    return False


def _token_only_user(public: dict[str, Any]) -> bool:
    return clean_managed_permissions(public.get("permissions"))["monitor"]


def _session_usable(a: dict[str, Any], session: dict[str, Any]) -> bool:
    user_id = _session_user_id(session)
    if user_id == ADMIN_USER_ID:
        return True
    raw = _cfg_users(a).get(user_id) if user_id else None
    if not isinstance(raw, dict):
        return False
    return bool(raw.get("enabled", True)) and not _token_only_user(raw)


def _find_user_for_login(a: dict[str, Any], username: Any, password: Any) -> dict[str, Any] | None:
    clean = _clean_username(username)
    ptxt = str(password or "")
    if clean and clean == str(a.get("username") or "") and _password_matches(_cfg_pwd(a), ptxt):
        return _admin_identity(a)
    for user_id, raw in _cfg_users(a).items():
        uid = _normalize_app_user_id(user_id)
        if not uid or not isinstance(raw, dict):
            continue
        public = _public_user(uid, raw)
        if not public["enabled"] or _token_only_user(public) or public["username"] != clean:
            continue
        pwd = raw.get("password")
        if isinstance(pwd, dict) and _password_matches(pwd, ptxt):
            return public
    return None


def _password_record(a: dict[str, Any], user: dict[str, Any]) -> tuple[str, str]:
    pwd = _recovery_code_owner(a, user).get("password")
    return (str(pwd.get("salt") or ""), str(pwd.get("hash") or "")) if isinstance(pwd, dict) else ("", "")


def _checked_user(a: dict[str, Any], user: dict[str, Any], username: Any, record: tuple[str, str]) -> dict[str, Any] | None:
    clean = _clean_username(username)
    if not clean or not all(record) or _password_record(a, user) != record:
        return None
    if user.get("is_admin"):
        return _admin_identity(a) if clean == str(a.get("username") or "") else None
    uid = _normalize_app_user_id(user.get("id"))
    public = _public_user(uid, _cfg_users(a)[uid])
    return public if public["enabled"] and not _token_only_user(public) and public["username"] == clean else None


def _strengthen_password(a: dict[str, Any], user: dict[str, Any], password: str) -> None:
    pwd = _recovery_code_owner(a, user).get("password")
    if not isinstance(pwd, dict):
        return
    try:
        current = int(pwd.get("iterations") or 260_000)
    except (TypeError, ValueError):
        return
    if current < PASSWORD_ITERATIONS:
        pwd.update(_password_hash(password))


def _recovery_code_owner(a: dict[str, Any], user: dict[str, Any]) -> dict[str, Any]:
    uid = _normalize_app_user_id(user.get("id"))
    if not uid:
        return {}
    raw = a if uid == ADMIN_USER_ID else _cfg_users(a, create=True).get(uid)
    return raw if isinstance(raw, dict) else {}


def _match_recovery_code(a: dict[str, Any], user: dict[str, Any], code: Any) -> dict[str, Any] | None:
    clean = re.sub(r"[^A-Z0-9]+", "", str(code or "").upper())
    rows = _recovery_code_owner(a, user).get("recovery_codes")
    if len(clean) != 20 or not isinstance(rows, list):
        return None
    want = f"{clean[:10]}-{clean[10:]}"
    return next((row for row in rows if isinstance(row, dict) and _password_matches(row, want)), None)


def _consume_recovery_code(a: dict[str, Any], user: dict[str, Any], match: dict[str, Any]) -> bool:
    raw = _recovery_code_owner(a, user)
    rows = raw.get("recovery_codes")
    if not isinstance(rows, list):
        return False
    for index, row in enumerate(rows):
        if isinstance(row, dict) and row.get("hash") == match.get("hash") and row.get("salt") == match.get("salt"):
            raw["recovery_codes"] = rows[:index] + rows[index + 1:]
            return True
    return False


def _totp_record_for_user(a: dict[str, Any], user: dict[str, Any]) -> dict[str, Any]:
    if user.get("is_admin") or str(user.get("id") or "") == ADMIN_USER_ID:
        t = a.setdefault("totp", {})
        if not isinstance(t, dict):
            t = {}
            a["totp"] = t
        return t
    uid = _normalize_app_user_id(user.get("id"))
    raw = _cfg_users(a, create=True).get(uid)
    if not isinstance(raw, dict):
        return {}
    t = raw.setdefault("totp", {})
    if not isinstance(t, dict):
        t = {}
        raw["totp"] = t
    return t


def _target_user_for_totp(a: dict[str, Any], actor: dict[str, Any], requested_user_id: Any = None) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
    actor_id = _normalize_app_user_id(actor.get("id")) or ADMIN_USER_ID
    wanted = _normalize_app_user_id(requested_user_id) or actor_id
    if not actor.get("is_admin") and wanted != actor_id:
        return "", {}, None
    if wanted == ADMIN_USER_ID:
        admin = _admin_identity(a)
        return ADMIN_USER_ID, admin, a
    raw = _cfg_users(a, create=True).get(wanted)
    if not isinstance(raw, dict):
        return "", {}, None
    public = _public_user(wanted, raw)
    if not public.get("enabled"):
        return "", {}, None
    return wanted, public, raw


def _session_user_id(session: dict[str, Any] | None) -> str:
    if not isinstance(session, dict):
        return ""
    raw = session.get("user_id")
    if raw is None or str(raw).strip() == "":
        return ADMIN_USER_ID
    return _normalize_app_user_id(raw)


def _session_identity(a: dict[str, Any], session: dict[str, Any] | None) -> dict[str, Any] | None:
    if session is None:
        return None
    user_id = _session_user_id(session)
    if not user_id:
        return None
    if user_id == ADMIN_USER_ID:
        return _admin_identity(a)
    raw = _cfg_users(a).get(user_id)
    if not isinstance(raw, dict):
        return None
    public = _public_user(user_id, raw)
    return public if public["enabled"] and not _token_only_user(public) else None


def _with_profile_avatar(cfg: dict[str, Any], user: dict[str, Any] | None) -> dict[str, Any] | None:
    if not user or user.get("is_admin") or user.get("avatar_url"):
        return user
    from cw_platform.user_profile_avatars import profile_avatar_url

    fallback = profile_avatar_url(cfg, user.get("profile_id"))
    return {**user, "avatar_url": fallback} if fallback else user


def current_user(cfg: dict[str, Any], token: str | None) -> dict[str, Any] | None:
    if not auth_required(cfg):
        return None
    a = _cfg_auth(cfg)
    return _with_profile_avatar(cfg, _session_identity(a, _find_session(a, token)))


def is_admin_authenticated(cfg: dict[str, Any], token: str | None) -> bool:
    user = current_user(cfg, token)
    return bool(user and user.get("is_admin"))


def effective_user_profile_id(cfg: dict[str, Any], token: str | None, requested_profile: Any = "") -> str:
    req = normalize_overview_scope(requested_profile)
    if not auth_required(cfg):
        return req
    user = current_user(cfg, token)
    if not user:
        return req
    if user.get("is_admin"):
        return req
    return normalize_user_profile_id(user.get("profile_id")) or "__none__"


def effective_request_profile_id(cfg: dict[str, Any], request: Any, requested_profile: Any = "") -> str:
    try:
        user = getattr(getattr(request, "state", None), "cw_user", None)
    except Exception:
        user = None
    if isinstance(user, dict):
        if user.get("is_admin"):
            return normalize_overview_scope(requested_profile)
        return normalize_user_profile_id(user.get("profile_id")) or "__none__"
    token = request.cookies.get(COOKIE_NAME) if request is not None else None
    return effective_user_profile_id(cfg, token, requested_profile)


def non_admin_api_allowed(path: Any, method: Any) -> bool:
    p = str(path or "").split("?", 1)[0]
    m = str(method or "GET").upper()
    if not p.startswith("/api/"):
        return True
    if m in {"OPTIONS", "HEAD"}:
        return True
    if p in {"/api/app-auth/status", "/api/app-auth/logout", "/api/app-auth/logout-others"}:
        return True
    if p in {"/api/app-auth/plex/status", "/api/app-auth/plex/link/start", "/api/app-auth/plex/link/check", "/api/app-auth/plex/unlink"}:
        return m in {"GET", "POST"}
    if p in {"/api/app-auth/oidc/status", "/api/app-auth/oidc/link/start", "/api/app-auth/oidc/link/check", "/api/app-auth/oidc/unlink"}:
        return m in {"GET", "POST"}
    if p.startswith("/api/app-auth/"):
        return False
    if p == "/api/profile" or p.startswith("/api/profile/"):
        return m in {"GET", "POST", "PUT", "PATCH", "DELETE"}
    if p == "/api/config/meta":
        return m == "GET"
    if p == "/api/watch/currently_watching":
        return m == "GET"
    if p in {"/api/playback_progress/providers", "/api/playback_progress/settings", "/api/playback_progress/items"}:
        return m == "GET"
    if p == "/api/insights":
        return m == "GET"
    if p == "/api/metadata/bulk":
        return m == "POST"
    if p in {"/api/metadata/search", "/api/metadata/trending"}:
        return m == "GET"
    if p == "/api/metadata/resolve":
        return m == "POST"
    if p == "/api/provider-instances" or p.startswith("/api/provider-instances/"):
        return m == "GET"
    if p == "/api/status":
        return m == "GET"
    if p == "/api/logs/stream":
        return m == "GET"
    if p == "/api/logs/archive" or p.startswith("/api/logs/archive/"):
        return m in {"GET", "PATCH", "DELETE"}
    if p == "/api/logs/watcher":
        return False
    if p == "/api/playlists/rulesets/validate":
        return m == "POST"
    if p == "/api/playlists/rulesets" or p.startswith("/api/playlists/rulesets/"):
        return m == "GET"
    if p == "/api/playlists/exclusions" or p.startswith("/api/playlists/exclusions/"):
        return m == "GET"
    if p in {"/api/run", "/api/run/cancel", "/api/run/summary", "/api/run/summary/file", "/api/run/summary/stream", "/api/run/unresolved"}:
        return m in {"GET", "POST"}
    if p == "/api/pairs" or p.startswith("/api/pairs/"):
        return m in {"GET", "POST", "PUT", "DELETE"}
    if p == "/api/sync/providers" or p == "/api/sync/providers/counts":
        return m == "GET"
    if p in {"/api/auth/providers", "/api/auth/providers/html"}:
        return m == "GET"
    if p == "/api/scrobbler/overview":
        return m == "GET"
    if p in {"/api/scrobbler/webhooks/profile", "/api/scrobbler/webhooks/profile/disable", "/api/scrobbler/webhooks/profile/regenerate", "/api/scrobbler/routes"}:
        return m == "POST"
    if p.startswith("/api/scrobbler/routes/"):
        return m in {"PUT", "DELETE"}
    if p == "/api/scheduling/profiles":
        return m == "GET"
    if p.startswith("/api/scheduling/profiles/"):
        return m in {"GET", "POST"}
    if p.startswith("/api/playback_progress/actions/"):
        return m == "POST"
    if p == "/api/tracker" or p.startswith("/api/tracker/"):
        return m in {"GET", "POST"}
    if p == "/api/playlists/activity" and m == "DELETE":
        return False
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
        "/api/requests",
    ):
        base = prefix.rstrip("/")
        if p == base or p.startswith(base + "/"):
            return m in {"GET", "POST", "PUT", "PATCH", "DELETE"}
    for prefix in (
        "/api/dashboard/",
        "/api/state/wall",
        "/api/watchlist",
        "/api/activity/recent",
        "/api/activity/history",
        "/api/user-profiles",
        "/api/version",
    ):
        base = prefix.rstrip("/")
        if p == base or p.startswith(base + "/"):
            if prefix == "/api/watchlist":
                return m in {"GET", "POST", "DELETE"}
            return m == "GET"
    return False


def _admin_required(request: Request, cfg: dict[str, Any]) -> JSONResponse | None:
    token = request.cookies.get(COOKIE_NAME)
    if auth_required(cfg) and not is_admin_authenticated(cfg, token):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if auth_required(cfg) and token and not _origin_allowed(request):
        return _origin_blocked_response()
    return None


def _admin_api_token_user(request: Request, cfg: dict[str, Any]) -> dict[str, Any] | None:
    try:
        from api.apiTokensAPI import extract_api_token, resolve_api_token

        user = resolve_api_token(cfg, extract_api_token(request))
    except Exception:
        return None
    return user if isinstance(user, dict) and bool(user.get("is_admin")) else None


def _session_ttl_sec(a: dict[str, Any]) -> int:
    return _cfg_remember_session_days(a) * 24 * 60 * 60


def _legacy_session_as_entry(a: dict[str, Any]) -> dict[str, Any] | None:
    s = _cfg_session(a)
    token_hash = str(s.get("token_hash") or "").strip()
    exp = int(s.get("expires_at") or 0)
    if not token_hash or not _is_sha256_hex(token_hash) or exp <= 0:
        return None
    created_at = int(a.get("last_login_at") or 0) or max(1, exp - _session_ttl_sec(a))
    return {
        "id": "legacy",
        "token_hash": token_hash,
        "created_at": created_at,
        "expires_at": exp,
    }


def _iter_sessions(a: dict[str, Any]) -> list[dict[str, Any]]:
    sessions = _cfg_sessions(a)
    legacy = _legacy_session_as_entry(a)
    if legacy is None:
        return sessions
    if any(str(x.get("token_hash") or "") == str(legacy.get("token_hash") or "") for x in sessions):
        return sessions
    return sessions + [legacy]


def _prune_sessions(sessions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    now = _now()
    keep: list[dict[str, Any]] = []
    for s in sessions:
        exp = int(s.get("expires_at") or 0)
        th = str(s.get("token_hash") or "").strip()
        if th and _is_sha256_hex(th) and exp > now and _session_user_id(s):
            keep.append(s)
    keep.sort(key=lambda x: int(x.get("created_at") or 0) or int(x.get("expires_at") or 0))
    buckets: dict[str, list[dict[str, Any]]] = {}
    for session in keep:
        uid = _session_user_id(session)
        buckets.setdefault(uid, []).append(session)
    out: list[dict[str, Any]] = []
    for rows in buckets.values():
        out.extend(rows[-MAX_SESSIONS:])
    out.sort(key=lambda x: int(x.get("created_at") or 0) or int(x.get("expires_at") or 0))
    return out


def _sync_legacy_session(a: dict[str, Any], sessions: list[dict[str, Any]]) -> None:
    s = a.setdefault("session", {})
    if not isinstance(s, dict):
        s = {}
        a["session"] = s
    if not sessions:
        s["token_hash"] = ""
        s["expires_at"] = 0
        return
    last = sessions[-1]
    s["token_hash"] = str(last.get("token_hash") or "")
    s["expires_at"] = int(last.get("expires_at") or 0)


def credentials_configured(cfg: dict[str, Any]) -> bool:
    a = _cfg_auth(cfg)
    if not str(a.get("username") or "").strip():
        return False
    p = _cfg_pwd(a)
    if not str(p.get("hash") or "").strip():
        return False
    if not str(p.get("salt") or "").strip():
        return False
    return True


def auth_required(cfg: dict[str, Any]) -> bool:
    a = _cfg_auth(cfg)
    return bool(a.get("enabled")) and credentials_configured(cfg)


def _trusted_pre_auth_api_tokens(a: dict[str, Any]) -> list[dict[str, Any]]:
    raw = a.get("api_tokens")
    if not isinstance(raw, list):
        return []
    keep: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        try:
            version = int(entry.get("version") or 0)
        except Exception:
            continue
        if version == 2 and str(entry.get("created_via") or "") in {"local_cli", "local_bootstrap"}:
            keep.append(entry)
    return keep


def reset_pending(cfg: dict[str, Any]) -> bool:
    a = _cfg_auth(cfg)
    return bool(a.get("reset_required"))


def _norm_version_text(v: Any) -> str:
    raw = str(v or "").strip()
    if raw.lower().startswith("v"):
        raw = raw[1:]
    return raw


def _version_key(v: Any) -> tuple[int, ...]:
    raw = _norm_version_text(v)
    if not raw:
        return (0,)
    out: list[int] = []
    for part in raw.split("."):
        try:
            out.append(int(part))
        except Exception:
            out.append(0)
    return tuple(out or [0])


def _current_version_text() -> str:
    try:
        from api.versionAPI import CURRENT_VERSION as _CURRENT_VERSION

        return _norm_version_text(_CURRENT_VERSION)
    except Exception:
        return _norm_version_text(os.getenv("APP_VERSION") or "0.0.0")


def _config_needs_upgrade(cfg: dict[str, Any]) -> bool:
    return _version_key(_current_version_text()) > _version_key(cfg.get("version"))


def setup_lock_required(cfg: dict[str, Any]) -> bool:
    if reset_pending(cfg):
        return True
    return not auth_required(cfg)


def _find_session(a: dict[str, Any], token: str | None) -> dict[str, Any] | None:
    t = (token or "").strip()
    if not t:
        return None
    th = _sha256_hex(t)
    now = _now()
    for s in _iter_sessions(a):
        exp = int(s.get("expires_at") or 0)
        want = str(s.get("token_hash") or "").strip()
        if not want or exp <= now:
            continue
        if not _is_sha256_hex(want):
            continue
        if _digest_eq(th, want):
            return s if _session_usable(a, s) else None
    return None


def _public_session_entry(s: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(s.get("id") or "").strip(),
        "created_at": int(s.get("created_at") or 0),
        "expires_at": int(s.get("expires_at") or 0),
        "ip": str(s.get("ip") or "").strip(),
        "ua": str(s.get("ua") or "").strip()[:240],
        "user_id": str(s.get("user_id") or ADMIN_USER_ID).strip(),
        "username": str(s.get("username") or "").strip(),
        "role": str(s.get("role") or "admin").strip(),
        "profile_id": normalize_user_profile_id(s.get("profile_id")),
    }


def _public_session_state(a: dict[str, Any], token: str | None) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    sessions = _prune_sessions(_iter_sessions(a))
    current = _find_session(a, token)
    if current is None:
        return None, []
    current_token_hash = str((current or {}).get("token_hash") or "").strip()

    current_public = _public_session_entry(current)
    other_public: list[dict[str, Any]] = []
    for session in sessions:
        token_hash = str(session.get("token_hash") or "").strip()
        if current_token_hash and _digest_eq(token_hash, current_token_hash):
            continue
        other_public.append(_public_session_entry(session))
    return current_public, other_public


def is_authenticated(cfg: dict[str, Any], token: str | None) -> bool:
    if not auth_required(cfg):
        return False
    a = _cfg_auth(cfg)
    return _find_session(a, token) is not None


def _rate_limit_ok(request: Request) -> tuple[bool, int]:
    ip = _effective_client_ip(request)
    rec = _LOGIN_FAILS.get(ip) or {"n": 0, "until": 0}
    until = int(rec.get("until") or 0)
    if until > _now():
        return False, max(1, until - _now())
    return True, 0


def _login_lockout_seconds(n: int) -> int:
    if n >= 10:
        return 10 * 60
    if n >= 6:
        return 5 * 60
    if n >= 3:
        return 60
    return 0


def _prune_login_fails() -> None:
    cutoff = _now() - LOGIN_FAIL_TTL_SEC
    for key in [k for k, v in _LOGIN_FAILS.items() if int((v or {}).get("at") or 0) < cutoff]:
        _LOGIN_FAILS.pop(key, None)


def _rate_limit_fail(request: Request) -> dict[str, int]:
    _prune_login_fails()
    ip = _effective_client_ip(request)
    rec = _LOGIN_FAILS.get(ip) or {"n": 0, "until": 0}
    n = int(rec.get("n") or 0) + 1
    backoff = _login_lockout_seconds(n)
    until = (_now() + backoff) if backoff > 0 else 0
    _LOGIN_FAILS[ip] = {"n": n, "until": until, "at": _now()}
    return {"n": n, "retry_after": backoff}


def _rate_limit_state(request: Request) -> dict[str, int]:
    ip = _effective_client_ip(request)
    rec = _LOGIN_FAILS.get(ip) or {"n": 0, "until": 0}
    until = int(rec.get("until") or 0)
    retry_after = max(0, until - _now()) if until > 0 else 0
    return {"n": int(rec.get("n") or 0), "retry_after": retry_after}


def _rate_limit_reset(request: Request) -> None:
    ip = _effective_client_ip(request)
    _LOGIN_FAILS.pop(ip, None)


def _login_error_payload(*, error: str, attempts: int, retry_after: int = 0, code: str = "") -> dict[str, Any]:
    return {
        "ok": False,
        "error": error,
        **({"code": code} if code else {}),
        "attempts": attempts,
        "retry_after": max(0, int(retry_after or 0)),
        "show_help_banner": attempts >= 3,
        "forgot_help_url": FORGOT_HELP_URL if attempts >= 3 else "",
    }


def _issue_session(cfg: dict[str, Any], request: Request, user: dict[str, Any] | None = None) -> tuple[str, int]:
    token = secrets.token_urlsafe(32)
    a = cfg.setdefault("app_auth", {})
    if not isinstance(a, dict):
        a = {}
        cfg["app_auth"] = a
    exp = _now() + _session_ttl_sec(a)

    sessions = _prune_sessions(_iter_sessions(a))
    ip = _effective_client_ip(request)
    ua = str(request.headers.get("user-agent") or "")[:240]
    now = _now()
    ident = user or _admin_identity(a)
    sessions.append(
        {
            "id": secrets.token_hex(8),
            "token_hash": _sha256_hex(token),
            "created_at": now,
            "expires_at": exp,
            "ip": ip,
            "ua": ua,
            "user_id": str(ident.get("id") or ADMIN_USER_ID),
            "username": str(ident.get("username") or ""),
            "role": "admin" if ident.get("is_admin") or ident.get("role") == "admin" else "user",
            "profile_id": normalize_user_profile_id(ident.get("profile_id")),
        }
    )
    sessions = _prune_sessions(sessions)
    a["sessions"] = sessions
    _sync_legacy_session(a, sessions)
    a["last_login_at"] = now
    return token, exp


def _drop_session(cfg: dict[str, Any], token: str | None) -> None:
    a = cfg.get("app_auth")
    if not isinstance(a, dict):
        return
    t = (token or "").strip()
    if not t:
        return
    th = _sha256_hex(t)
    sessions = _prune_sessions(_iter_sessions(a))
    kept = [s for s in sessions if not _digest_eq(str(s.get("token_hash") or ""), th)]
    a["sessions"] = kept
    _sync_legacy_session(a, kept)


def _clear_sessions(cfg: dict[str, Any]) -> None:
    a = cfg.get("app_auth")
    if not isinstance(a, dict):
        return
    a["sessions"] = []
    _sync_legacy_session(a, [])


def _clear_other_sessions(cfg: dict[str, Any], token: str | None) -> None:
    a = cfg.get("app_auth")
    if not isinstance(a, dict):
        return
    keep = _find_session(a, token)
    kept = [keep] if keep is not None else []
    a["sessions"] = kept
    _sync_legacy_session(a, kept)


def _clear_user_sessions(cfg: dict[str, Any], user_id: Any) -> None:
    a = cfg.get("app_auth")
    if not isinstance(a, dict):
        return
    uid = _normalize_app_user_id(user_id)
    if not uid:
        return
    kept = [s for s in _prune_sessions(_iter_sessions(a)) if _normalize_app_user_id(s.get("user_id")) != uid]
    a["sessions"] = kept
    _sync_legacy_session(a, kept)


def _clear_user_sessions_except(cfg: dict[str, Any], user_id: Any, token: str | None) -> None:
    a = cfg.get("app_auth")
    if not isinstance(a, dict):
        return
    uid = _normalize_app_user_id(user_id)
    if not uid:
        return
    th = _sha256_hex(token or "") if token else ""
    kept: list[dict[str, Any]] = []
    for s in _prune_sessions(_iter_sessions(a)):
        sid = _normalize_app_user_id(s.get("user_id")) or ADMIN_USER_ID
        sth = str(s.get("token_hash") or "").strip()
        if sid != uid or (th and _digest_eq(sth, th)):
            kept.append(s)
    a["sessions"] = kept
    _sync_legacy_session(a, kept)


def _clear_setup_autogen_flag(cfg: dict[str, Any]) -> None:
    try:
        ui = cfg.get("ui")
        if isinstance(ui, dict):
            ui.pop("_autogen", None)
    except Exception:
        pass


def _mark_upgrade_pending_if_needed(cfg: dict[str, Any]) -> None:
    try:
        if not _config_needs_upgrade(cfg):
            return
        ui = cfg.get("ui")
        if not isinstance(ui, dict):
            ui = {}
            cfg["ui"] = ui
        ui["_pending_upgrade_from_version"] = str(cfg.get("version") or "").strip()
    except Exception:
        pass


def _effective_host(request: Request) -> str:
    if _is_trusted_proxy_request(request):
        xfh = str(request.headers.get("x-forwarded-host") or "").split(",", 1)[0].strip()
        if xfh:
            return xfh
    return str(request.headers.get("host") or request.url.netloc or "").strip()


def _forwarded_header_param(request: Request, name: str) -> str:
    raw = str(request.headers.get("forwarded") or "").strip()
    if not raw:
        return ""
    first = raw.split(",", 1)[0].strip()
    if not first:
        return ""
    want = str(name or "").strip().lower()
    if not want:
        return ""
    for part in first.split(";"):
        key, sep, value = part.partition("=")
        if not sep or key.strip().lower() != want:
            continue
        return value.strip().strip('"').strip()
    return ""


def _forwarded_proto_hint(request: Request) -> str:
    xf = str(request.headers.get("x-forwarded-proto") or "").split(",", 1)[0].strip().lower()
    if xf in {"http", "https"}:
        return xf
    forwarded = _forwarded_header_param(request, "proto").lower()
    return forwarded if forwarded in {"http", "https"} else ""


def _origin_host_candidates(request: Request) -> list[str]:
    raw_hosts = [
        request.headers.get("host"),
        request.url.netloc,
        str(request.headers.get("x-forwarded-host") or "").split(",", 1)[0].strip(),
        _forwarded_header_param(request, "host"),
    ]
    out: list[str] = []
    seen: set[str] = set()
    for raw in raw_hosts:
        host = str(raw or "").strip().lower()
        if not host or host in seen:
            continue
        seen.add(host)
        out.append(host)
    return out


def _normalize_origin(raw: Any) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    try:
        parsed = urlsplit(text)
    except Exception:
        return ""
    if not parsed.scheme or not parsed.netloc:
        return ""
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}"


def _expected_origin(request: Request) -> str:
    host = _effective_host(request)
    if not host:
        return ""
    scheme = "https" if _effective_scheme_is_https(request) else "http"
    return _normalize_origin(f"{scheme}://{host}")


def _origin_allowed(request: Request) -> bool:
    got = _normalize_origin(request.headers.get("origin"))
    if not got:
        referer = _normalize_origin(request.headers.get("referer"))
        if referer:
            got = referer
    if not got:
        fetch_site = str(request.headers.get("sec-fetch-site") or "").strip().lower()
        return fetch_site in {"none", "same-origin", "same-site"}
    want = _expected_origin(request)
    if not want:
        return False
    if hmac.compare_digest(got.encode("utf-8"), want.encode("utf-8")):
        return True

    try:
        parsed = urlsplit(got)
        origin_host = str(parsed.netloc or "").strip().lower()
        origin_scheme = str(parsed.scheme or "").strip().lower()
        if (
            origin_host
            and origin_host in _origin_host_candidates(request)
            and origin_scheme
            and origin_scheme == _forwarded_proto_hint(request)
        ):
            return True
    except Exception:
        pass

    return False


def _origin_blocked_response() -> JSONResponse:
    return JSONResponse(
        {"ok": False, "error": "Origin mismatch"},
        status_code=403,
        headers={"Cache-Control": "no-store"},
    )


def _set_cookie(resp: Response, token: str, exp: int, request: Request, *, persistent: bool) -> None:
    # Secure cookie only when CW itself is running on HTTPS.
    secure = _effective_scheme_is_https(request)
    kwargs: dict[str, Any] = {
        "path": "/",
        "httponly": True,
        "samesite": "lax",
        "secure": secure,
    }
    if persistent:
        kwargs["max_age"] = max(1, exp - _now())
        kwargs["expires"] = exp
    resp.set_cookie(COOKIE_NAME, token, **kwargs)

def _del_cookie(resp: Response, request: Request) -> None:
    secure = _effective_scheme_is_https(request)
    resp.delete_cookie(COOKIE_NAME, path="/", samesite="lax", secure=secure)


_LOGIN_PAGE_CSS = """
:root{
  --cw-text:#edf6ff;--cw-soft:rgba(214,231,249,.72);--cw-accent:#8c6dff;
  --cw-border:rgba(177,146,255,.16);--cw-border-strong:rgba(165,126,255,.30);
  --cw-warn-bg:rgba(255,178,102,.10);--cw-warn-border:rgba(255,192,120,.24);
  --cw-danger-bg:rgba(255,98,114,.12);--cw-danger-border:rgba(255,133,146,.22);
  --cw-shadow:0 32px 80px rgba(0,0,0,.42);
}
*{box-sizing:border-box}
html,body{min-height:100%}
body{margin:0;padding:16px;display:grid;place-items:center;min-height:100vh;min-height:100svh;overflow-x:hidden;overflow-y:auto;color:var(--cw-text);font-family:"Segoe UI Variable","Avenir Next","Trebuchet MS",sans-serif;background:radial-gradient(900px circle at 8% 10%, rgba(140,109,255,.18), transparent 42%),radial-gradient(780px circle at 92% 18%, rgba(192,140,255,.18), transparent 40%),radial-gradient(760px circle at 50% 110%, rgba(112,92,214,.16), transparent 42%),linear-gradient(180deg,#07111b 0%,#03070c 100%)}
body::before{content:"";position:fixed;inset:0;pointer-events:none;opacity:.28;background-size:44px 44px;background-image:linear-gradient(rgba(255,255,255,.03) 1px, transparent 1px),linear-gradient(90deg, rgba(255,255,255,.03) 1px, transparent 1px);mask-image:radial-gradient(circle at center, rgba(0,0,0,.85), transparent 82%)}
.cw-login-shell{width:min(1040px,calc(100vw - 32px));display:grid;grid-template-columns:minmax(0,1.05fr) minmax(360px,.95fr);border:1px solid var(--cw-border);border-radius:28px;overflow:hidden;background:linear-gradient(135deg, rgba(7,15,27,.95), rgba(4,10,20,.9));box-shadow:var(--cw-shadow);}
.cw-hero{position:relative;display:flex;flex-direction:column;padding:34px 34px 30px;border-right:1px solid rgba(255,255,255,.06);background:radial-gradient(420px circle at 14% 10%, rgba(140,109,255,.22), transparent 42%),radial-gradient(460px circle at 80% 28%, rgba(192,140,255,.16), transparent 38%),linear-gradient(180deg, rgba(255,255,255,.04), rgba(255,255,255,.01))}
.cw-mark{display:flex;align-items:center;margin-top:6px}
.cw-mark{gap:14px}
.cw-mark img{width:64px;height:64px;flex:0 0 auto;display:block;filter:drop-shadow(0 18px 30px rgba(0,0,0,.34))}
.cw-mark .cw-wordmark{font-size:clamp(34px,4.4vw,52px);line-height:1}
.cw-hero h1{margin:28px 0 12px;max-width:12ch;font-size:clamp(34px,4.6vw,56px);line-height:.98;letter-spacing:-.04em;font-weight:900}
.cw-hero p{margin:0;max-width:44ch;color:var(--cw-soft);font-size:15px;line-height:1.65}
.cw-metrics{display:grid;gap:12px;max-width:320px;margin-top:auto;padding-top:32px}
.cw-login{display:grid;align-content:center;gap:18px;padding:34px;background:linear-gradient(180deg, rgba(6,12,22,.94), rgba(5,10,18,.98))}
.cw-login-head,.cw-form,.cw-field,.cw-help-copy{display:grid}
.cw-login-head{gap:8px}.cw-form{gap:14px}.cw-field{gap:7px}.cw-help-copy{gap:3px;min-width:0}
.cw-login-kicker,.cw-field label,.cw-help-kicker{font-weight:800;text-transform:uppercase;letter-spacing:.08em}
.cw-login-kicker{font-size:12px;letter-spacing:.12em;color:rgba(210,231,251,.64)}
.cw-login h2{margin:0;font-size:30px;line-height:1.05;letter-spacing:-.03em;font-weight:900}
.cw-login .sub{margin:0;color:var(--cw-soft);font-size:14px;line-height:1.55}
.cw-banner,.cw-msg{display:none;padding:13px 14px;border:1px solid transparent;border-radius:18px;font-size:13px;line-height:1.55}
.cw-banner.show,.cw-msg.show{display:block}
.cw-banner{background:linear-gradient(180deg, var(--cw-warn-bg), rgba(255,255,255,.02));border-color:var(--cw-warn-border);color:#ffe9cf}
.cw-banner a{color:#fff3de;font-weight:800}
.cw-msg{background:linear-gradient(180deg, var(--cw-danger-bg), rgba(255,255,255,.02));border-color:var(--cw-danger-border);color:#ffd9dd}
.cw-field label{font-size:12px;color:rgba(231,242,255,.86)}
.cw-field input{width:100%;min-height:52px;padding:0 16px;border:1px solid rgba(255,255,255,.10);border-radius:18px;background:rgba(2,8,19,.76);color:var(--cw-text);font:inherit;box-shadow:inset 0 1px 0 rgba(255,255,255,.03);transition:border-color .18s ease, box-shadow .18s ease, background .18s ease, transform .18s ease}
.cw-field input:focus{outline:none;transform:translateY(-1px);border-color:var(--cw-border-strong);background:rgba(4,10,22,.94);box-shadow:0 0 0 4px rgba(140,109,255,.14), inset 0 1px 0 rgba(255,255,255,.04)}
.cw-totp-hidden{display:none!important}
.cw-code-switch{justify-self:start;padding:4px 0;border:0;background:none;color:#c9b8ff;font:inherit;font-size:13px;font-weight:700;cursor:pointer}
.cw-code-switch:hover{text-decoration:underline}
.cw-code-switch:focus-visible{outline:2px solid var(--cw-accent);outline-offset:3px;border-radius:6px}
.cw-login-language{display:flex;flex-wrap:wrap;align-items:center;justify-content:flex-end;gap:8px;color:var(--cw-soft);font-size:12px}
.cw-login-language label{font-weight:800;text-transform:uppercase;letter-spacing:.08em}
.cw-login-language select{min-height:34px;padding:0 10px;border:1px solid rgba(255,255,255,.10);border-radius:12px;background:rgba(2,8,19,.76);color:var(--cw-text);font:inherit;color-scheme:dark}
.cw-login-language option{background:#0b1220;color:var(--cw-text)}
.cw-login-language-status:empty{display:none}
.cw-login-language-status{flex-basis:100%;text-align:right}
.cw-remember{display:flex;align-items:flex-start;gap:10px;padding:10px 12px;border:1px solid rgba(255,255,255,.08);border-radius:16px;background:rgba(255,255,255,.03);color:var(--cw-soft)}
.cw-remember input{width:18px;height:18px;margin-top:2px;flex:0 0 auto;accent-color:var(--cw-accent)}
.cw-remember b{display:block;color:var(--cw-text);font-size:13px}
.cw-remember span{display:block;margin-top:3px;font-size:12px;line-height:1.45}
.cw-actions{display:grid;gap:16px}
.cw-sso{display:grid;gap:12px}
.cw-sso-sep{display:grid;grid-template-columns:1fr auto 1fr;align-items:center;gap:12px;color:rgba(210,231,251,.50);font-size:11px;font-weight:800;text-transform:uppercase;letter-spacing:.12em}
.cw-sso-sep::before,.cw-sso-sep::after{content:"";height:1px;background:linear-gradient(90deg,transparent,rgba(255,255,255,.22),transparent)}
.cw-sso-row{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:12px}
.cw-sso-btn{font-size:15px}
.cw-sso-copy{margin:0 2px;color:var(--cw-soft);font-size:12.5px;line-height:1.5;text-align:center}
.cw-login .btn{min-height:52px;border:1px solid rgba(166,126,255,.30);border-radius:18px;background:linear-gradient(135deg, rgba(123,95,255,.96), rgba(186,96,255,.88));color:#f5f9ff;font-weight:900;font-size:16px;letter-spacing:.01em;box-shadow:0 18px 36px rgba(106,66,255,.30), inset 0 1px 0 rgba(255,255,255,.14);transition:transform .14s ease, box-shadow .18s ease, filter .18s ease}
.cw-login .btn:hover{transform:translateY(-1px);filter:brightness(1.04)}
.cw-login .btn:disabled{opacity:.72;cursor:progress;transform:none;box-shadow:none}
.cw-plex-btn{position:relative;overflow:hidden;border:1px solid rgba(255,203,103,.32)!important;background:linear-gradient(135deg, rgba(255,187,24,.98), rgba(206,132,0,.94))!important;color:#fff7eb!important;box-shadow:0 16px 34px rgba(156,97,0,.28), inset 0 1px 0 rgba(255,255,255,.18)!important}
.cw-plex-btn::before{content:"";position:absolute;inset:-16% -2% -16% auto;width:120px;pointer-events:none;opacity:.22;transform:skewX(-10deg);background:linear-gradient(135deg, transparent 0 38%, rgba(111,68,0,.46) 38% 53%, transparent 53% 60%, rgba(111,68,0,.36) 60% 75%, transparent 75%)}
.cw-plex-btn::after{content:"";position:absolute;inset:0;border-radius:inherit;pointer-events:none;background:linear-gradient(180deg, rgba(255,255,255,.12), transparent 34%, transparent 72%, rgba(93,57,0,.10))}
.cw-plex-btn span{position:relative;z-index:1}
.cw-plex-btn:hover{filter:brightness(1.05)!important}
.cw-oidc-btn{border:1px solid rgba(147,197,253,.34)!important;background:linear-gradient(135deg,rgba(59,130,246,.92),rgba(99,102,241,.88))!important;color:#eef6ff!important;box-shadow:0 16px 34px rgba(59,130,246,.22), inset 0 1px 0 rgba(255,255,255,.16)!important}
.cw-oidc-btn.has-icon{display:inline-flex;align-items:center;justify-content:center;gap:10px}
.cw-sso-icon{width:20px;height:20px;flex:none;fill:currentColor}
.cw-help-link{display:flex;align-items:center;justify-content:space-between;gap:12px;width:100%;padding:14px 16px;border:1px solid rgba(255,255,255,.08);border-radius:18px;background:linear-gradient(180deg,rgba(255,255,255,.04),rgba(255,255,255,.02));color:rgba(236,244,255,.92);text-decoration:none;box-shadow:inset 0 1px 0 rgba(255,255,255,.03);transition:border-color .16s ease, transform .16s ease, filter .16s ease}
.cw-help-link:hover{transform:translateY(-1px);filter:brightness(1.04);border-color:rgba(146,118,255,.24)}
.cw-help-kicker{font-size:11px;letter-spacing:.14em;color:rgba(228,234,255,.54)}
.cw-help-sub{font-size:12.5px;line-height:1.5;font-weight:600;color:var(--cw-soft)}
.cw-help-icon{width:34px;height:34px;display:grid;place-items:center;flex:0 0 auto;border:1px solid rgba(166,126,255,.18);border-radius:12px;background:linear-gradient(135deg,rgba(123,95,255,.18),rgba(186,96,255,.12));color:#eef3ff}
.cw-help-icon svg{width:18px;height:18px;display:block}
.cw-discord-link .cw-help-icon{border-color:rgba(129,140,248,.34);background:linear-gradient(135deg,rgba(88,101,242,.92),rgba(71,82,196,.88));color:#fff}
.cw-discord-link:hover{border-color:rgba(129,140,248,.40)}
.cw-discord-link .cw-help-icon svg{fill:currentColor}
@media (max-width:860px){
  .cw-login-shell{grid-template-columns:1fr}
  .cw-hero{padding:28px 24px 22px;border-right:0;border-bottom:1px solid rgba(255,255,255,.06)}
  .cw-hero h1{max-width:none}
  .cw-metrics{margin-top:28px;padding-top:0}
  .cw-login{padding:24px}
}
@media (max-width:560px){
  body{display:block;padding:10px}
  .cw-login-shell{width:min(100vw - 20px,1040px);border-radius:22px;margin:0 auto}
  .cw-hero,.cw-login{padding:18px}
  .cw-mark img{width:44px;height:44px}
  .cw-mark .cw-wordmark{font-size:clamp(26px,8vw,34px)}
  .cw-hero h1{margin:16px 0 8px;font-size:clamp(26px,8vw,36px)}
  .cw-hero p{font-size:13px;line-height:1.5}
  .cw-metrics{gap:10px;margin-top:18px;max-width:none}
  .cw-login{gap:14px}
  .cw-login h2{font-size:24px}
  .cw-field input,.cw-login .btn{min-height:48px}
  .cw-remember{padding:9px 10px}
  .cw-remember span{font-size:11.5px;line-height:1.4}
}
@media (max-width:400px){
  body{padding:8px}
  .cw-login-shell{width:calc(100vw - 16px);border-radius:20px}
  .cw-hero,.cw-login{padding:16px}
  .cw-metrics{display:none}
}
"""


_OIDC_ICON_PATHS = {
    "pocketid": "M11.654,0C16.683,0 20.774,4.091 20.774,9.119C20.774,11.095 20.152,12.975 18.976,14.556C17.823,16.106 16.245,17.232 14.413,17.813L13.906,17.974L12.699,12.021L13.033,11.859C14.123,11.333 14.828,10.21 14.828,9.001C14.828,7.251 13.404,5.827 11.655,5.827C9.905,5.827 8.481,7.251 8.481,9.001C8.481,10.21 9.186,11.333 10.275,11.859L10.603,12.018L8.659,24L3.226,24L3.226,0L11.655,0L11.654,0Z",
    "authentik": "M13.96 9.01h-.84V7.492h-1.234v3.663H5.722c.34.517.538.982.538 1.152 0 .46-1.445 3.059-3.197 3.059C.8 15.427-.745 12.8.372 10.855a3.062 3.062 0 0 1 2.691-1.606c1.04 0 1.971.915 2.557 1.755V6.577a3.773 3.773 0 0 1 3.77-3.769h10.84C22.31 2.808 24 4.5 24 6.577v10.845a3.773 3.773 0 0 1-3.77 3.769h-1.6V17.5h-7.640v3.692h-1.6a3.773 3.773 0 0 1-3.77-3.769v-3.41h12.114v-6.52h-1.59v.893h-.84v-.893H13.96v1.516Zm-9.956 1.845c-.662-.703-1.578-.544-2.209 0-2.105 2.054 1.338 5.553 3.302 1.447a5.395 5.395 0 0 0-1.093-1.447Z",
    "authelia": "M10.624.191c-.324.023-.655.011-.97.073-2.883.568-5.244 2.01-7.074 4.3C1.42 6.014.624 7.652.243 9.48c-.25 1.2-.294 2.402-.191 3.627.237 2.832 1.377 5.233 3.345 7.26.332.341.775.348 1.1.055.39-.35.442-.735.124-1.149-.271-.353-.588-.671-.85-1.030-1.625-2.208-2.343-4.674-2.04-7.411.305-2.773 1.6-5.022 3.723-6.795 1.517-1.267 3.288-1.983 5.248-2.24.272-.037.552-.083.803-.186.32-.132.478-.564.4-.923-.085-.384-.355-.483-.702-.477-.194.004-.387 0-.58 0v-.02zm4.639 3.41c-.312-.008-.582.197-.722.512-.176.4-.027.854.367 1.096.123.075.256.134.385.199 1.485.737 2.619 1.834 3.319 3.342.257.554.423 1.15.636 1.726.162.441.509.656.92.579.425-.08.67-.392.668-.952-.016-.081-.035-.261-.082-.435-.535-1.970-1.579-3.616-3.210-4.847-.598-.453-1.28-.812-1.958-1.14a.782.782 0 0 0-.323-.08zm-6.939.23a.903.903 0 0 0-.492.144c-.648.388-1.325.764-1.880 1.266-2.323 2.098-3.262 4.755-2.905 7.840.55 4.74 4.6 8.021 8.9 7.904l.868-.001a.99.99 0 0 0 .109-.007c2.491-.312 4.58-1.387 6.146-3.360.488-.615.86-1.336 1.2-2.049.248-.523-.032-.982-.56-1.12-.38-.1-.72.112-.974.509-.473.737-.89 1.54-1.491 2.16-1.479 1.52-3.322 2.28-5.466 2.199-2.405-.091-4.337-1.127-5.758-3.056-1.088-1.475-1.49-3.168-1.32-4.984.184-1.987 1.038-3.644 2.57-4.927.423-.354.908-.633 1.365-.946.458-.314.568-.715.314-1.15-.153-.262-.371-.413-.626-.422zm3.417 2.167C8.724 6.056 6.02 8.625 6 12 5.98 15.29 8.712 18.017 12 18.02c3.339.005 6.078-2.618 6.062-6.025C18.048 8.45 15.192 5.911 12.034 6a5.726 5.726 0 0 0-.293-.002zm10.752 1.164a.91.91 0 0 0-.137.002c-.404.033-.642.295-.74.646-.053.187-.01.432.064.62a9.546 9.546 0 0 1 .648 3.753 9.994 9.994 0 0 1-1.32 4.76c-1.617 2.84-4.04 4.53-7.243 5.12-.343.063-.694.095-1.033.174-.434.103-.688.473-.641.882.044.38.34.646.769.684.132.012.265.002.398.002l-.001-.003c.145 0 .29.005.434-.002.084-.004.167-.028.25-.04 1.847-.282 3.518-.99 5.037-2.068 1.708-1.213 3.001-2.78 3.897-4.665 1.1-2.317 1.375-4.752.906-7.264-.13-.694-.354-1.376-.584-2.046-.125-.362-.389-.537-.704-.555zm-10.449.862c.13 0 .261.016.392.05.708.18 1.16.787 1.158 1.553.027.504-.211.888-.588 1.183-.207.163-.236.32-.176.558.264 1.052.52 2.107.763 3.164.13.568-.019.872-.522 1.174-.675.404-1.666.354-2.29-.13-.315-.244-.427-.573-.331-.966.252-1.031.494-2.064.762-3.090.086-.33.041-.554-.225-.794-.581-.523-.682-1.253-.317-1.903a1.57 1.57 0 0 1 1.374-.8z",
    "keycloak": "m18.742 1.182-12.493.002C4.155 4.784 2.079 8.393 0 12.002c2.071 3.612 4.162 7.214 6.252 10.816l12.49-.004 3.089-5.404h2.158v-.002H24L23.996 6.59h-2.168zM8.327 4.792h2.081l1.04 1.8-3.12 5.413 3.117 5.403-1.035 1.81H8.327a2047.566 2047.566 0 0 0-4.168-7.204C5.547 9.606 6.937 7.2 8.327 4.792Zm6.241 0 2.086.003c1.393 2.405 2.78 4.813 4.166 7.222l-4.167 7.2h-2.08c-.382-.562-1.038-1.808-1.038-1.808l3.123-5.405-3.124-5.413z",
    "google": "M12.48 10.92v3.28h7.84c-.24 1.84-.853 3.187-1.787 4.133-1.147 1.147-2.933 2.4-6.053 2.4-4.827 0-8.6-3.893-8.6-8.72s3.773-8.72 8.6-8.72c2.6 0 4.507 1.027 5.907 2.347l2.307-2.307C18.747 1.44 16.133 0 12.48 0 5.867 0 .307 5.387.307 12s5.56 12 12.173 12c3.573 0 6.267-1.173 8.373-3.36 2.16-2.16 2.84-5.213 2.84-7.667 0-.76-.053-1.467-.173-2.053H12.48z",
    "microsoft": "M1 1h10.5v10.5H1zM12.5 1H23v10.5H12.5zM1 12.5h10.5V23H1zM12.5 12.5H23V23H12.5z",
    "okta": "M12 0C5.389 0 0 5.35 0 12s5.35 12 12 12 12-5.35 12-12S18.611 0 12 0zm0 18c-3.325 0-6-2.675-6-6s2.675-6 6-6 6 2.675 6 6-2.675 6-6 6z",
    "auth0": "M21.98 7.448L19.62 0H4.347L2.02 7.448c-1.352 4.312.03 9.206 3.815 12.015L12.007 24l6.157-4.552c3.755-2.81 5.182-7.688 3.815-12.015l-6.16 4.58 2.343 7.45-6.157-4.597-6.158 4.58 2.358-7.433-6.188-4.550 7.630-.045L12.008 0l2.356 7.404 7.615.044z",
}


def _oidc_button_html(label: str, icon: str) -> str:
    import html as html_lib

    path = _OIDC_ICON_PATHS.get(icon, "")
    svg = f'<svg class="cw-sso-icon" viewBox="0 0 24 24" aria-hidden="true" focusable="false"><path d="{path}"/></svg>' if path else ""
    return f'<button class="btn cw-sso-btn cw-oidc-btn{" has-icon" if svg else ""}" id="go-oidc" type="button">{svg}<span>{html_lib.escape(label or "OIDC")}</span></button>'


def _login_html(*, plex_sso_available: bool = False, oidc_available: bool = False, oidc_label: str = "OIDC", oidc_icon: str = "", language: str = i18n.DEFAULT_LANGUAGE) -> str:
    from ui_frontend import _asset_version_token

    lang = i18n.clean_language(language)
    T = lambda key, **values: i18n.h(lang, key, values)
    i18n_head = i18n.head_tags(lang, _asset_version_token())
    language_options = i18n.language_options_html(lang)
    sso = ""
    if plex_sso_available:
        sso += '<button class="btn cw-sso-btn cw-plex-btn" id="go-plex" type="button"><span>Plex</span></button>'
    if oidc_available:
        sso += _oidc_button_html(oidc_label, oidc_icon)
    if sso:
        sso = (
            f'<div class="cw-sso"><div class="cw-sso-sep"><span>{T("auth.login.orContinue")}</span></div>'
            f'<div class="cw-sso-row">{sso}</div>'
            '</div>'
        )
    return f"""<!doctype html>
<html lang="{lang}"><head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{T("auth.login.pageTitle")} | CrossWatch</title>
  {i18n_head}
  <link rel="icon" type="image/svg+xml" href="/favicon.svg">
  <link rel="stylesheet" href="/assets/crosswatch.css">
  <link rel="stylesheet" href="/assets/themes/tokens.css">
  <link rel="stylesheet" href="/assets/css/brand.css">
  <style>{_LOGIN_PAGE_CSS}</style>
</head><body>
  <div class="cw-login-shell">
    <section class="cw-hero" aria-hidden="true">
      <div class="cw-mark"><img src="/assets/img/CROSSWATCH.svg" alt=""><span class="cw-wordmark">CrossWatch<span class="brand-dot" aria-hidden="true">.</span></span></div>
      <h1>{T("auth.login.heroTitle")}</h1>
      <div class="cw-metrics">
        <a class="cw-help-link" href="https://wiki.crosswatch.app/" target="_blank" rel="noopener noreferrer">
          <span class="cw-help-copy">
            <span class="cw-help-kicker">{T("auth.login.docs")}</span>
            <span class="cw-help-sub">{T("auth.login.docsHint")}</span>
          </span>
          <span class="cw-help-icon" aria-hidden="true">
            <svg viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg" stroke="currentColor" stroke-width="1.8">
              <path d="M6 5.75C6 4.78 6.78 4 7.75 4H18a1 1 0 0 1 1 1v12.25A2.75 2.75 0 0 1 16.25 20H8.75A2.75 2.75 0 0 1 6 17.25V5.75Z" stroke-linejoin="round"/>
              <path d="M9 8h6M9 11h6M9 14h4M6.25 17.5H16" stroke-linecap="round"/>
            </svg>
          </span>
        </a>
        <a class="cw-help-link cw-discord-link" href="https://discord.gg/ruEhDDMPr9" target="_blank" rel="noopener noreferrer">
          <span class="cw-help-copy">
            <span class="cw-help-kicker">{T("auth.login.community")}</span>
            <span class="cw-help-sub">{T("auth.login.communityHint")}</span>
          </span>
          <span class="cw-help-icon" aria-hidden="true">
            <svg viewBox="0 0 24 24" xmlns="http://www.w3.org/2000/svg"><path d="M20.317 4.37a19.79 19.79 0 0 0-4.885-1.515.074.074 0 0 0-.079.037c-.21.375-.444.865-.608 1.25a18.27 18.27 0 0 0-5.487 0 12.64 12.64 0 0 0-.617-1.25.077.077 0 0 0-.079-.037A19.74 19.74 0 0 0 3.677 4.37a.07.07 0 0 0-.032.028C.533 9.046-.32 13.58.099 18.058a.082.082 0 0 0 .031.056 19.9 19.9 0 0 0 5.993 3.03.078.078 0 0 0 .084-.028c.462-.63.874-1.295 1.226-1.994a.076.076 0 0 0-.041-.106 13.1 13.1 0 0 1-1.872-.892.077.077 0 0 1-.008-.128c.126-.094.252-.192.372-.292a.074.074 0 0 1 .078-.01c3.928 1.793 8.18 1.793 12.062 0a.074.074 0 0 1 .078.009c.12.1.246.199.373.293a.077.077 0 0 1-.006.128 12.3 12.3 0 0 1-1.873.891.077.077 0 0 0-.041.107c.36.698.772 1.363 1.225 1.993a.076.076 0 0 0 .084.029 19.84 19.84 0 0 0 6.002-3.03.077.077 0 0 0 .032-.055c.5-5.177-.838-9.674-3.549-13.66a.061.061 0 0 0-.031-.029zM8.02 15.331c-1.183 0-2.157-1.086-2.157-2.419 0-1.333.956-2.419 2.157-2.419 1.21 0 2.176 1.096 2.157 2.42 0 1.332-.956 2.418-2.157 2.418zm7.975 0c-1.183 0-2.157-1.086-2.157-2.419 0-1.333.955-2.419 2.157-2.419 1.21 0 2.176 1.096 2.157 2.42 0 1.332-.946 2.418-2.157 2.418z"/></svg>
          </span>
        </a>
      </div>
    </section>
    <section class="cw-login">
      <div class="cw-login-head">
        <div class="cw-login-kicker">{T("auth.login.kicker")}</div>
        <h2>{T("auth.login.welcome")}</h2>
        <p class="sub">{T("auth.login.intro")}</p>
      </div>
      <div class="cw-login-language"><label for="cw-login-language">{T("common.language.label")}</label><select id="cw-login-language" data-cw-language-select aria-describedby="cw-login-language-status">{language_options}</select><span id="cw-login-language-status" class="cw-login-language-status" data-cw-language-status></span></div>
      <div id="help" class="cw-banner" role="status" aria-live="polite"></div>
      <div id="msg" class="cw-msg" role="alert" aria-live="assertive"></div>
      <form class="cw-form" id="login-form" autocomplete="on">
        <div class="cw-field"><label for="u">{T("auth.login.username")}</label><input id="u" name="username" autocomplete="username"></div>
        <div class="cw-field"><label for="p">{T("auth.login.password")}</label><input id="p" name="password" type="password" autocomplete="current-password"></div>
        <div class="cw-field cw-totp-hidden" id="totp-wrap"><label for="totp" id="totp-label">{T("auth.login.verificationCode")}</label><input id="totp" name="totp" type="text" inputmode="numeric" autocomplete="one-time-code" autocapitalize="characters" spellcheck="false"><button class="cw-code-switch" id="code-switch" type="button">{T("auth.login.useBackupCode")}</button></div>
        <label class="cw-remember" for="remember">
          <input id="remember" name="remember" type="checkbox">
          <span><b>{T("auth.login.remember")}</b><span>{T("auth.login.rememberHint", count=DEFAULT_REMEMBER_ME_DAYS)}</span></span>
        </label>
        <div class="cw-actions"><button class="btn acc" id="go" type="submit">{T("auth.login.signIn")}</button>{sso}</div>
      </form>
    </section>
  </div>
  <script>
    const $=(id)=>document.getElementById(id);
    const T=(key,vars)=>window.CW.I18n.t(key,vars);
    const errorText=(data,fallback)=>{{
      const key=data&&data.code?'auth.errors.'+data.code:'';
      if(key&&window.CW.I18n.has(key)) return T(key,{{seconds:Number(data.retry_after)||0}});
      return (data&&data.error)||fallback;
    }};
    const msg=$('msg');
    const help=$('help');
    const btn=$('go');
    const plexBtn=$('go-plex');
    const oidcBtn=$('go-oidc');
    const setBtnLabel=(el,text)=>{{ if(!el) return; const s=el.querySelector('span'); if(s) s.textContent=text; else el.textContent=text; }};
    let needs2fa=false;
    let plexPolling=false;
    let plex2faState='';
    let backupCode=false;
    function setMsg(text){{
      msg.textContent=text||'';
      msg.classList.toggle('show',!!text);
    }}
    function nextUrl(data){{
      const next = (new URLSearchParams(location.search)).get('next') || '/';
      let safe = '/';
      try{{
        if(next.startsWith('/') && next[1] !== '/' && next[1] !== '\\\\' && !next.includes('\\\\')){{
          const u = new URL(next, location.origin);
          if(u.origin === location.origin) safe = u.pathname + u.search + u.hash;
        }}
      }}catch(e){{ safe = '/'; }}
      if(safe && safe !== '/' && safe !== '/login' && safe !== '/logout') return safe;
      return '/';
    }}
    function setHelp(data){{
      const url=(data&&data.forgot_help_url)||'https://wiki.crosswatch.app/';
      const on=!!(data&&data.show_help_banner);
      help.replaceChildren();
      if(on){{
        const link=document.createElement('a');
        link.href=url;
        link.target='_blank';
        link.rel='noopener noreferrer';
        link.textContent=url;
        help.append(T('auth.login.forgotHelp')+' ',link);
      }}
      help.classList.toggle('show',on);
    }}
    function set2fa(on){{
      needs2fa=!!on;
      const wrap=$('totp-wrap');
      if(wrap) wrap.classList.toggle('cw-totp-hidden',!needs2fa);
      btn.textContent=needs2fa?T('auth.login.verify'):T('auth.login.signIn');
      if(needs2fa) setTimeout(()=>{{ try{{$('totp')?.focus();}}catch(e){{}} }},0);
    }}
    function setBackupCode(on){{
      backupCode=!!on;
      const el=$('totp');
      el.value='';
      el.inputMode=backupCode?'text':'numeric';
      el.autocomplete=backupCode?'off':'one-time-code';
      $('totp-label').textContent=T(backupCode?'auth.login.backupCode':'auth.login.verificationCode');
      $('code-switch').textContent=T(backupCode?'auth.login.useVerificationCode':'auth.login.useBackupCode');
      setMsg('');
      el.focus();
    }}
    async function finishPlex2fa(){{
      if(!plex2faState) return false;
      setMsg('');
      const code=$('totp')?.value.trim()||'';
      btn.disabled=true;
      if(plexBtn) plexBtn.disabled=true;
      btn.textContent=T('auth.login.verifying');
      try{{
        const r=await fetch('/api/app-auth/plex/check',{{method:'POST',headers:{{'Content-Type':'application/json'}},credentials:'same-origin',body:JSON.stringify({{state:plex2faState,totp_code:code}})}});
        const data=await r.json().catch(()=>null);
        if(!r.ok || !data || !data.ok){{
          if(data&&data.requires_2fa){{
            set2fa(true);
            if(data.state) plex2faState=data.state;
          }}else if(data){{
            plex2faState='';
            set2fa(false);
            setBackupCode(false);
          }}
          setHelp(data);
          const base=errorText(data,T('auth.login.plexFailedStatus',{{status:String(r.status)}}));
          const retry=(data && !data.code && Number.isFinite(data.retry_after) && data.retry_after>0) ? ' '+T('auth.login.paused',{{seconds:data.retry_after}}) : '';
          setMsg(base + retry);
          return true;
        }}
        plex2faState='';
        setHelp(null);
        location.href = nextUrl(data);
        return true;
      }}catch(e){{
        setMsg(T('auth.login.plexFailed'));
        return true;
      }}finally{{
        btn.disabled=false;
        if(plexBtn) plexBtn.disabled=false;
        btn.textContent=needs2fa?T('auth.login.verify'):T('auth.login.signIn');
        setBtnLabel(plexBtn, plex2faState?T('auth.login.verify'):'Plex');
      }}
    }}
    async function login(){{
      if(plex2faState){{
        await finishPlex2fa();
        return;
      }}
      setMsg('');
      const u=$('u').value.trim();
      const p=$('p').value;
      const code=$('totp')?.value.trim()||'';
      const remember=$('remember')?.checked===true;
      btn.disabled=true;
      btn.textContent=needs2fa?T('auth.login.verifying'):T('auth.login.signingIn');
      try{{
        const r=await fetch('/api/app-auth/login',{{method:'POST',headers:{{'Content-Type':'application/json'}},credentials:'same-origin',body:JSON.stringify({{username:u,password:p,totp_code:code,remember_me:remember}})}});
        const data=await r.json().catch(()=>null);
        if(!r.ok || !data || !data.ok){{
          if(data&&data.requires_2fa){{
            set2fa(true);
          }}
          setHelp(data);
          const base=errorText(data,T('auth.login.failedStatus',{{status:String(r.status)}}));
          const retry=(data && !data.code && Number.isFinite(data.retry_after) && data.retry_after>0) ? ' '+T('auth.login.paused',{{seconds:data.retry_after}}) : '';
          setMsg(base + retry);
          return;
        }}
        setHelp(null);
        location.href = nextUrl(data);
      }}catch(e){{
        setMsg(T('auth.login.failed'));
      }}finally{{
        btn.disabled=false;
        btn.textContent=needs2fa?T('auth.login.verify'):T('auth.login.signIn');
      }}
    }}
    async function startPlex(){{
      if(plexPolling) return;
      setMsg('');
      setHelp(null);
      plexPolling=true;
      const remember=$('remember')?.checked===true;
      const popup=window.open('about:blank','cw_plex_auth','width=620,height=760,popup=yes');
      if(plexBtn){{
        plexBtn.disabled=true;
        setBtnLabel(plexBtn,T('auth.login.waiting'));
      }}
      try{{
        const r=await fetch('/api/app-auth/plex/start',{{method:'POST',headers:{{'Content-Type':'application/json'}},credentials:'same-origin',body:JSON.stringify({{remember_me:remember}})}});
        const data=await r.json().catch(()=>null);
        if(!r.ok || !data || !data.ok || !data.state || !data.auth_url){{
          if(popup && !popup.closed) popup.close();
          setMsg(errorText(data,T('auth.login.plexFailedStatus',{{status:String(r.status)}})));
          return;
        }}
        if(popup && !popup.closed) popup.location.href=data.auth_url;
        else window.open(data.auth_url,'_blank','noopener,noreferrer');
        for(;;){{
          await new Promise(resolve=>setTimeout(resolve, 2000));
          const pr=await fetch('/api/app-auth/plex/check',{{method:'POST',headers:{{'Content-Type':'application/json'}},credentials:'same-origin',body:JSON.stringify({{state:data.state}})}});
          const pd=await pr.json().catch(()=>null);
          if(pr.ok && pd && pd.ok && pd.pending===true) continue;
          if(!pr.ok || !pd || !pd.ok){{
            if(popup && !popup.closed) popup.close();
            if(pd&&pd.requires_2fa){{
              plex2faState=pd.state||data.state;
              set2fa(true);
              setHelp(pd);
              setMsg(errorText(pd,T('auth.errors.verification_required')));
              return;
            }}
            setMsg(errorText(pd,T('auth.login.plexFailedStatus',{{status:String(pr.status)}})));
            return;
          }}
          if(popup && !popup.closed) popup.close();
          location.href = nextUrl(pd);
          return;
        }}
      }}catch(e){{
        if(popup && !popup.closed) popup.close();
        setMsg(T('auth.login.plexFailed'));
      }}finally{{
        plexPolling=false;
        if(plexBtn){{
          plexBtn.disabled=false;
          setBtnLabel(plexBtn, plex2faState?T('auth.login.verify'):'Plex');
        }}
      }}
    }}
    $('login-form')?.addEventListener('submit', (e)=>{{ e.preventDefault(); login(); }});
    plexBtn?.addEventListener('click', async()=>{{ if(plex2faState) await finishPlex2fa(); else await startPlex(); }});
    oidcBtn?.addEventListener('click', ()=>{{
      const remember=$('remember')?.checked===true ? '1' : '0';
      const next=(new URLSearchParams(location.search)).get('next')||'/';
      location.href='/api/app-auth/oidc/start?remember_me='+encodeURIComponent(remember)+'&next='+encodeURIComponent(next);
    }});
    $('code-switch').addEventListener('click',()=>setBackupCode(!backupCode));
    $('totp').addEventListener('input',()=>{{
      const el=$('totp');
      const clean=backupCode?el.value.replace(/[^A-Za-z0-9-]+/g,'').slice(0,21):el.value.replace(/\\D+/g,'').slice(0,6);
      if(el.value!==clean) el.value=clean;
    }});
  </script>
</body></html>"""


router = APIRouter(prefix="/api/app-auth", tags=["app-auth"])


@router.get("/status")
def api_status(request: Request) -> JSONResponse:
    cfg = load_config()
    a = _cfg_auth(cfg)
    p = _cfg_pwd(a)
    try:
        from services import authPlex

        plex_st = authPlex.get_status(cfg)
    except Exception:
        plex_st = {"enabled": False, "linked": False}
    try:
        from services import authOidc

        oidc_st = authOidc.get_status(cfg)
    except Exception:
        oidc_st = {"enabled": False, "linked": False, "configured": False}
    configured = credentials_configured(cfg)
    enabled = bool(a.get("enabled"))
    pending_setup = setup_lock_required(cfg)
    if pending_setup:
        setup_code.ready()
    active = auth_required(cfg)
    token = request.cookies.get(COOKIE_NAME)
    s = _find_session(a, token)
    user = _with_profile_avatar(cfg, _session_identity(a, s))
    current_session, other_sessions = _public_session_state(a, token)
    if user is None or not user.get("is_admin"):
        own_id = str((user or {}).get("id") or "")
        other_sessions = [row for row in other_sessions if own_id and _normalize_app_user_id(row.get("user_id")) == own_id]
    return JSONResponse(
        {
            "enabled": enabled,
            "configured": configured,
            "setup_required": pending_setup,
            "username": str(user.get("username") or "") if (enabled and user is not None) else "",
            "authenticated": (user is not None) if active else False,
            "user": user if (enabled and user is not None) else None,
            "user_id": str(user.get("id") or "") if user else "",
            "profile_id": str(user.get("profile_id") or "") if user else "",
            "role": str(user.get("role") or "") if user else "",
            "is_admin": bool(user.get("is_admin")) if user else False,
            "totp_enabled": bool(user.get("totp_enabled")) if user else False,
            "session_expires_at": int((s or {}).get("expires_at") or 0),
            "current_session": current_session,
            "other_sessions": other_sessions,
            "other_session_count": len(other_sessions),
            "reset_required": reset_pending(cfg),
            "remember_session_enabled": _cfg_remember_session_enabled(a),
            "remember_session_days": _cfg_remember_session_days(a),
            "plex_sso_enabled": bool(plex_st.get("enabled")),
            "plex_sso_linked": bool(plex_st.get("linked")),
            "oidc_enabled": bool(oidc_st.get("enabled")),
            "oidc_configured": bool(oidc_st.get("configured")),
            "oidc_linked": bool(oidc_st.get("linked")),
        },
        headers={"Cache-Control": "no-store"},
    )


@router.post("/login")
def api_login(request: Request, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    req = request
    if not _origin_allowed(req):
        return _origin_blocked_response()
    cfg = load_config()
    a = _cfg_auth(cfg)
    remember_me = bool(payload.get("remember_me"))
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured", "code": "auth_not_configured"}, status_code=400)

    ok_rl, retry = _rate_limit_ok(req)
    if not ok_rl:
        st = _rate_limit_state(req)
        u = str(payload.get("username") or "").strip()
        _audit(req, "login_blocked", status="blocked", message=f"Login blocked for {u or 'unknown'} by rate limit", fields={"username": u, "retry_after": retry, "attempts": st["n"]})
        return JSONResponse(
            _login_error_payload(error=f"Try again in {retry}s", attempts=st["n"], retry_after=retry, code="rate_limited"),
            status_code=429,
            headers={"Cache-Control": "no-store"},
        )

    u = str(payload.get("username") or "").strip()
    ptxt = str(payload.get("password") or "")
    user = _find_user_for_login(a, u, ptxt)
    if user is None:
        st = _rate_limit_fail(req)
        status = 429 if st["retry_after"] > 0 else 401
        msg = f"Too many failed attempts. Try again in {st['retry_after']}s" if st["retry_after"] > 0 else "Invalid credentials"
        _audit(req, "login_failed", status="failed", message=f"Login failed for {u or 'unknown'}", fields={"username": u, "attempts": st["n"], "retry_after": st["retry_after"]})
        return JSONResponse(
            _login_error_payload(error=msg, attempts=st["n"], retry_after=st["retry_after"], code="too_many_attempts" if st["retry_after"] > 0 else "invalid_credentials"),
            status_code=status,
            headers={"Cache-Control": "no-store"},
        )

    code = ""
    recovery_match: dict[str, Any] | None = None
    totp = _totp_record_for_user(a, user)
    if _totp_enabled(totp):
        raw_code = payload.get("totp_code") or payload.get("code") or payload.get("recovery_code")
        code = _totp_clean_code(raw_code)
        if not str(raw_code or "").strip():
            _audit(req, "2fa_required", actor=user, status="blocked", message=f"Two-factor verification required for {user.get('username') or 'user'}", target_type="user", target_id=user.get("id"))
            return JSONResponse(
                {"ok": False, "error": "Verification code required", "code": "verification_required", "requires_2fa": True},
                status_code=401,
                headers={"Cache-Control": "no-store"},
            )
        totp_ok = _totp_verify(totp.get("secret"), code)
        if not totp_ok:
            recovery_match = _match_recovery_code(a, user, raw_code)
        if not (totp_ok or recovery_match):
            st = _rate_limit_fail(req)
            status = 429 if st["retry_after"] > 0 else 401
            msg = f"Too many failed attempts. Try again in {st['retry_after']}s" if st["retry_after"] > 0 else "Invalid verification code"
            body = _login_error_payload(error=msg, attempts=st["n"], retry_after=st["retry_after"], code="too_many_attempts" if st["retry_after"] > 0 else "invalid_verification_code")
            body["requires_2fa"] = True
            _audit(req, "2fa_failed", actor=user, status="failed", message=f"Two-factor verification failed for {user.get('username') or 'user'}", target_type="user", target_id=user.get("id"), fields={"attempts": st["n"], "retry_after": st["retry_after"]})
            return JSONResponse(body, status_code=status, headers={"Cache-Control": "no-store"})
        if recovery_match:
            _audit(req, "2fa_recovery_code_used", actor=user, message=f"{user.get('username') or 'User'} used a recovery code", target_type="user", target_id=user.get("id"))

    _rate_limit_reset(req)
    signed_in: dict[str, Any] = user
    checked = _password_record(a, signed_in)

    def _mutate_login(latest: dict[str, Any]) -> tuple[dict[str, Any], str, int]:
        latest_a = _cfg_auth(latest)
        latest_user = _checked_user(latest_a, signed_in, u, checked) or _find_user_for_login(latest_a, u, ptxt)
        if latest_user is None:
            raise ValueError("invalid_credentials")
        latest_totp = _totp_record_for_user(latest_a, latest_user)
        if _totp_enabled(latest_totp):
            if recovery_match and not _consume_recovery_code(latest_a, latest_user, recovery_match):
                raise ValueError("invalid_recovery_code")
            if not recovery_match and not _totp_verify(latest_totp.get("secret"), code):
                raise ValueError("invalid_verification_code")
        _strengthen_password(latest_a, latest_user, ptxt)
        if remember_me:
            latest_a["remember_session_enabled"] = True
            if _cfg_remember_session_days(latest_a) == 30:
                latest_a["remember_session_days"] = DEFAULT_REMEMBER_ME_DAYS
        token2, exp2 = _issue_session(latest, req, latest_user)
        return latest_user, token2, exp2

    try:
        cfg, login_result = _update_config(_mutate_login)
        user, token, exp = login_result
    except ValueError:
        st = _rate_limit_fail(req)
        return JSONResponse(
            _login_error_payload(error="Invalid credentials", attempts=st["n"], retry_after=st["retry_after"], code="invalid_credentials"),
            status_code=401,
            headers={"Cache-Control": "no-store"},
        )
    _audit(req, "login", actor=user, message=f"{user.get('username') or 'User'} logged in", target_type="user", target_id=user.get("id"), fields={"remember_me": remember_me})
    resp = JSONResponse({"ok": True, "expires_at": exp, "user": user}, headers={"Cache-Control": "no-store"})
    _set_cookie(resp, token, exp, req, persistent=remember_me)
    return resp


@router.post("/logout")
def api_logout(request: Request) -> JSONResponse:
    cfg = load_config()
    token = request.cookies.get(COOKIE_NAME)
    if auth_required(cfg) and token and not _origin_allowed(request):
        return _origin_blocked_response()
    actor = _session_identity(_cfg_auth(cfg), _find_session(_cfg_auth(cfg), token))
    _update_config(lambda latest: _drop_session(latest, token))
    _audit(request, "logout", actor=actor, message=f"{(actor or {}).get('username') or 'User'} logged out", target_type="user", target_id=(actor or {}).get("id"))
    resp = JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})
    _del_cookie(resp, request)
    return resp


@router.post("/logout-all")
def api_logout_all(request: Request) -> JSONResponse:
    cfg = load_config()
    token = request.cookies.get(COOKIE_NAME)
    actor: dict[str, Any] | None = None
    if auth_required(cfg):
        if not is_authenticated(cfg, token):
            return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
        if not _origin_allowed(request):
            return _origin_blocked_response()
        actor = _session_identity(_cfg_auth(cfg), _find_session(_cfg_auth(cfg), token))
        if actor is None or not actor.get("is_admin"):
            return JSONResponse({"ok": False, "error": "Admin access required"}, status_code=403, headers={"Cache-Control": "no-store"})
    _update_config(lambda latest: _clear_sessions(latest))
    _audit(request, "logout_all", actor=actor, message=f"{(actor or {}).get('username') or 'User'} cleared all sessions", target_type="user", target_id=(actor or {}).get("id"))
    resp = JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})
    _del_cookie(resp, request)
    return resp


@router.post("/logout-others")
def api_logout_others(request: Request) -> JSONResponse:
    cfg = load_config()
    token = request.cookies.get(COOKIE_NAME)
    actor: dict[str, Any] | None = None
    if auth_required(cfg):
        if not is_authenticated(cfg, token):
            return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
        if not _origin_allowed(request):
            return _origin_blocked_response()
        actor = _session_identity(_cfg_auth(cfg), _find_session(_cfg_auth(cfg), token))
    if auth_required(cfg) and (actor is None or not actor.get("is_admin")):
        user_id = (actor or {}).get("id")
        _update_config(lambda latest: _clear_user_sessions_except(latest, user_id, token))
    else:
        _update_config(lambda latest: _clear_other_sessions(latest, token))
    _audit(request, "logout_others", actor=actor, message=f"{(actor or {}).get('username') or 'User'} cleared other sessions", target_type="user", target_id=(actor or {}).get("id"))
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})


@router.post("/apply-now")
def api_apply_now(request: Request, payload: dict[str, Any] | None = Body(None)) -> JSONResponse:
    cfg = load_config()
    token = request.cookies.get(COOKIE_NAME)

    if auth_required(cfg) and not is_admin_authenticated(cfg, token):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if auth_required(cfg) and token and not _origin_allowed(request):
        return _origin_blocked_response()

    _update_config(lambda latest: _clear_sessions(latest))

    def _kill() -> None:
        os._exit(0)

    threading.Timer(0.75, _kill).start()

    resp = JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})
    _del_cookie(resp, request)
    return resp


def _profile_id_valid(cfg: dict[str, Any], profile_id: Any) -> bool:
    pid = normalize_user_profile_id(profile_id)
    if not pid:
        return False
    return any(str(row.get("id") or "") == pid for row in list_user_profiles(cfg))


def _managed_user_response(user_id: str, raw: dict[str, Any]) -> dict[str, Any]:
    public = _public_user(user_id, raw)
    public["protected"] = False
    return public


def _new_managed_user(a: dict[str, Any], username: str, password: str, profile_id: str, payload: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
    users = _cfg_users(a, create=True)
    user_id = _generate_app_user_id(a)
    users[user_id] = {
        "username": username,
        "enabled": bool((payload or {}).get("enabled", True)),
        "role": "user",
        "profile_id": profile_id,
        "permissions": _clean_create_permissions((payload or {}).get("permissions")),
        "password": _password_hash(password),
        "created_at": _now(),
    }
    return user_id, users[user_id]


def _apply_managed_user_changes(latest: dict[str, Any], uid: str, raw: dict[str, Any], payload: dict[str, Any], password: str) -> dict[str, Any]:
    latest_a = _cfg_auth(latest)
    if "username" in payload or "label" in payload:
        username = _clean_username(payload.get("username") if "username" in payload else payload.get("label"))
        if not username:
            raise ValueError("Username is required")
        if _username_in_use(latest_a, username, exclude_id=uid):
            raise RuntimeError("Username already exists")
        raw["username"] = username
    if "enabled" in payload:
        raw["enabled"] = bool(payload.get("enabled"))
        if not raw["enabled"]:
            _clear_user_sessions(latest, uid)
    if "profile_id" in payload:
        profile_id = normalize_user_profile_id(payload.get("profile_id"))
        if not _profile_id_valid(latest, profile_id):
            raise ValueError("Profile is required")
        raw["profile_id"] = profile_id
    if "permissions" in payload:
        raw["permissions"] = _clean_permissions(payload.get("permissions"))
        if raw["permissions"].get("monitor"):
            _clear_user_sessions(latest, uid)
    if password:
        raw["password"] = _password_hash(password)
        _clear_user_sessions(latest, uid)
    raw["role"] = "user"
    return raw


class ProfileLoginError(Exception):
    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


def apply_profile_login(latest: dict[str, Any], profile_id: Any, login: dict[str, Any]) -> tuple[str, dict[str, Any], bool, bool]:
    if not auth_required(latest):
        raise ProfileLoginError("Authentication is not configured", 403)
    pid = normalize_user_profile_id(profile_id)
    if not _profile_id_valid(latest, pid):
        raise ProfileLoginError("Profile is required", 400)
    password = str(login.get("password") or "")
    if password and len(password) < MIN_PASSWORD_LENGTH:
        raise ProfileLoginError(f"Password must be at least {MIN_PASSWORD_LENGTH} characters", 400)
    a = _cfg_auth(latest)
    users = _cfg_users(a)
    linked = [uid for uid, raw in users.items() if isinstance(raw, dict) and normalize_user_profile_id(raw.get("profile_id")) == pid]
    requested = _normalize_app_user_id(login.get("user_id"))
    if requested and requested not in linked:
        raise ProfileLoginError("Login not found", 404)
    if not requested and len(linked) > 1:
        raise ProfileLoginError("This profile has more than one login, pick the one to change", 409)
    uid = requested or (linked[0] if linked else "")
    if not uid:
        username = _clean_username(login.get("username"))
        if not username:
            raise ProfileLoginError("Username is required", 400)
        if not password:
            raise ProfileLoginError("Password is required", 400)
        if _username_in_use(a, username):
            raise ProfileLoginError("Username already exists", 409)
        uid, raw = _new_managed_user(a, username, password, pid, login)
        _apply_profile_login_oidc(latest, raw, login)
        return uid, raw, True, True
    changes = {key: login[key] for key in ("username", "enabled", "permissions") if key in login}
    try:
        raw = _apply_managed_user_changes(latest, uid, users[uid], changes, password)
    except RuntimeError:
        raise ProfileLoginError("Username already exists", 409) from None
    except ValueError:
        raise ProfileLoginError("Username is required", 400) from None
    _apply_profile_login_oidc(latest, raw, login)
    return uid, raw, False, bool(password)


def _apply_profile_login_oidc(latest: dict[str, Any], raw: dict[str, Any], login: dict[str, Any]) -> None:
    if "oidc" not in login:
        return
    from services import authOidc

    try:
        authOidc.set_expectation(latest, raw, login.get("oidc"))
    except ValueError as exc:
        raise ProfileLoginError(str(exc), 409) from None


def _oidc_user_summary(cfg: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    from services import authOidc

    raw = _cfg_users(_cfg_auth(cfg)).get(_normalize_app_user_id(row.get("id")))
    return {**row, "oidc": authOidc.link_summary(raw if isinstance(raw, dict) else None)}


def remove_profile_logins(latest: dict[str, Any], profile_id: Any) -> list[tuple[str, str]]:
    pid = normalize_user_profile_id(profile_id)
    if not pid:
        return []
    users = _cfg_users(_cfg_auth(latest))
    removed: list[tuple[str, str]] = []
    for uid, raw in list(users.items()):
        if uid == ADMIN_USER_ID or not isinstance(raw, dict) or normalize_user_profile_id(raw.get("profile_id")) != pid:
            continue
        users.pop(uid, None)
        _clear_user_sessions(latest, uid)
        removed.append((uid, str(raw.get("username") or uid)))
    return removed


def audit_removed_logins(request: Request, cfg: dict[str, Any], removed: list[tuple[str, str]]) -> None:
    if not removed:
        return
    actor = _admin_api_token_user(request, cfg) or current_user(cfg, request.cookies.get(COOKIE_NAME))
    for uid, username in removed:
        _audit(request, "user_deleted", actor=actor, target_type="managed_user", target_id=uid, message=f"Managed user {username} was deleted", fields={"username": username})


def finish_profile_login(request: Request, cfg: dict[str, Any], result: tuple[str, dict[str, Any], bool, bool]) -> dict[str, Any]:
    user_id, raw, created, password_changed = result
    actor = _admin_api_token_user(request, cfg) or current_user(cfg, request.cookies.get(COOKIE_NAME))
    username = raw.get("username") or user_id
    if created:
        _audit(
            request,
            "user_created",
            actor=actor,
            target_type="managed_user",
            target_id=user_id,
            message=f"Managed user {username} was created",
            fields={"username": username, "profile_id": raw.get("profile_id"), "enabled": raw.get("enabled"), "write": bool(raw["permissions"].get("write")), "monitor": bool(raw["permissions"].get("monitor"))},
        )
    else:
        _audit(
            request,
            "user_updated",
            actor=actor,
            target_type="managed_user",
            target_id=user_id,
            message=f"Managed user {username} was updated",
            fields={"username": username, "profile_id": raw.get("profile_id"), "enabled": raw.get("enabled"), "password_changed": password_changed},
        )
    return _managed_user_response(user_id, raw)


@router.get("/users")
def api_users_all(request: Request) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token_actor = _admin_api_token_user(request, cfg)
    blocked = None if token_actor is not None else _admin_required(request, cfg)
    if blocked is not None:
        return blocked
    from services import authOidc

    a = _cfg_auth(cfg)
    admin = _admin_identity(a)
    admin.update({"enabled": credentials_configured(cfg), "protected": True})
    items = [admin, *[_oidc_user_summary(cfg, row) for row in _list_managed_users(a)]]
    return JSONResponse({"ok": True, "items": items, "oidc_configured": authOidc.configured(cfg)}, headers={"Cache-Control": "no-store"})


@router.post("/users")
def api_users_create(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token_actor = _admin_api_token_user(request, cfg)
    blocked = None if token_actor is not None else _admin_required(request, cfg)
    if blocked is not None:
        return blocked
    a = _cfg_auth(cfg)
    username = _clean_username((payload or {}).get("username") or (payload or {}).get("label"))
    password = str((payload or {}).get("password") or "")
    profile_id = normalize_user_profile_id((payload or {}).get("profile_id"))
    if not username:
        return JSONResponse({"ok": False, "error": "Username is required"}, status_code=400, headers={"Cache-Control": "no-store"})
    if _username_in_use(a, username):
        return JSONResponse({"ok": False, "error": "Username already exists"}, status_code=409, headers={"Cache-Control": "no-store"})
    if len(password) < MIN_PASSWORD_LENGTH:
        return JSONResponse({"ok": False, "error": f"Password must be at least {MIN_PASSWORD_LENGTH} characters"}, status_code=400, headers={"Cache-Control": "no-store"})
    if not _profile_id_valid(cfg, profile_id):
        return JSONResponse({"ok": False, "error": "Profile is required"}, status_code=400, headers={"Cache-Control": "no-store"})

    def _mutate(latest: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        latest_a = _cfg_auth(latest)
        if _username_in_use(latest_a, username):
            raise ValueError("Username already exists")
        if not _profile_id_valid(latest, profile_id):
            raise KeyError("Profile is required")
        return _new_managed_user(latest_a, username, password, profile_id, payload)

    try:
        cfg, created = _update_config(_mutate)
        user_id, raw = created
    except ValueError:
        return JSONResponse({"ok": False, "error": _ERR_CREATE_USER_FAILED}, status_code=409, headers={"Cache-Control": "no-store"})
    except KeyError:
        return JSONResponse({"ok": False, "error": _ERR_CREATE_USER_FAILED}, status_code=400, headers={"Cache-Control": "no-store"})
    _audit(
        request,
        "user_created",
        actor=token_actor or current_user(cfg, request.cookies.get(COOKIE_NAME)),
        target_type="managed_user",
        target_id=user_id,
        message=f"Managed user {username} was created",
        fields={"username": username, "profile_id": profile_id, "enabled": raw["enabled"], "write": bool(raw["permissions"].get("write")), "monitor": bool(raw["permissions"].get("monitor"))},
    )
    return JSONResponse({"ok": True, "user": _managed_user_response(user_id, raw)}, headers={"Cache-Control": "no-store"})


@router.put("/users/{user_id}")
def api_users_update(request: Request, user_id: str, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token_actor = _admin_api_token_user(request, cfg)
    blocked = None if token_actor is not None else _admin_required(request, cfg)
    if blocked is not None:
        return blocked
    a = _cfg_auth(cfg)
    uid = _normalize_app_user_id(user_id)
    users = _cfg_users(a)
    raw = users.get(uid)
    if not uid or not isinstance(raw, dict):
        return JSONResponse({"ok": False, "error": "Not found"}, status_code=404, headers={"Cache-Control": "no-store"})
    password = str(payload.get("password") or "")
    if password:
        if len(password) < MIN_PASSWORD_LENGTH:
            return JSONResponse({"ok": False, "error": f"Password must be at least {MIN_PASSWORD_LENGTH} characters"}, status_code=400, headers={"Cache-Control": "no-store"})

    def _mutate(latest: dict[str, Any]) -> dict[str, Any]:
        latest_a = _cfg_auth(latest)
        users = _cfg_users(latest_a)
        raw = users.get(uid)
        if not uid or not isinstance(raw, dict):
            raise KeyError("Not found")
        return _apply_managed_user_changes(latest, uid, raw, payload, password)

    try:
        cfg, raw = _update_config(_mutate)
    except KeyError:
        return JSONResponse({"ok": False, "error": "Not found"}, status_code=404, headers={"Cache-Control": "no-store"})
    except RuntimeError:
        return JSONResponse({"ok": False, "error": _ERR_UPDATE_USER_FAILED}, status_code=409, headers={"Cache-Control": "no-store"})
    except ValueError:
        return JSONResponse({"ok": False, "error": _ERR_UPDATE_USER_FAILED}, status_code=400, headers={"Cache-Control": "no-store"})
    _audit(
        request,
        "user_updated",
        actor=token_actor or current_user(cfg, request.cookies.get(COOKIE_NAME)),
        target_type="managed_user",
        target_id=uid,
        message=f"Managed user {raw.get('username') or uid} was updated",
        fields={"username": raw.get("username"), "profile_id": raw.get("profile_id"), "enabled": raw.get("enabled"), "permissions_changed": "permissions" in payload, "password_changed": bool(password)},
    )
    return JSONResponse({"ok": True, "user": _managed_user_response(uid, raw)}, headers={"Cache-Control": "no-store"})


@router.delete("/users/{user_id}")
def api_users_delete(request: Request, user_id: str) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token_actor = _admin_api_token_user(request, cfg)
    blocked = None if token_actor is not None else _admin_required(request, cfg)
    if blocked is not None:
        return blocked
    uid = _normalize_app_user_id(user_id)
    if uid == ADMIN_USER_ID:
        return JSONResponse({"ok": False, "error": "Administrator cannot be deleted"}, status_code=400, headers={"Cache-Control": "no-store"})

    def _mutate(latest: dict[str, Any]) -> tuple[bool, str]:
        a = _cfg_auth(latest)
        users = _cfg_users(a)
        if not uid or uid not in users:
            return False, uid
        raw = users.get(uid)
        username = str(raw.get("username") or uid) if isinstance(raw, dict) else uid
        users.pop(uid, None)
        _clear_user_sessions(latest, uid)
        return True, username

    cfg, result = _update_config(_mutate)
    deleted, username = result
    if deleted:
        try:
            forget_notification_state(uid)
        except Exception:
            pass
    _audit(request, "user_deleted", actor=token_actor or current_user(cfg, request.cookies.get(COOKIE_NAME)), target_type="managed_user", target_id=uid, message=f"Managed user {username} was deleted", fields={"username": username})
    return JSONResponse({"ok": True, "deleted": deleted}, headers={"Cache-Control": "no-store"})


def _setup_code_refused(request: Request, value: Any) -> JSONResponse | None:
    headers = {"Cache-Control": "no-store"}
    ok_rl, retry = _rate_limit_ok(request)
    if not ok_rl:
        body = _login_error_payload(error=f"Try again in {retry}s", attempts=_rate_limit_state(request)["n"], retry_after=retry, code="rate_limited")
        return JSONResponse(body, status_code=429, headers=headers)
    if not str(value or "").strip():
        setup_code.ready()
        return JSONResponse({"ok": False, "error": "Setup code required", "code": "setup_code_required"}, status_code=403, headers=headers)
    if setup_code.matches(value):
        return None
    st = _rate_limit_fail(request)
    _audit(request, "setup_code_failed", status="failed", message="A wrong setup code was entered", fields={"attempts": st["n"], "retry_after": st["retry_after"]})
    body = _login_error_payload(error="Invalid setup code", attempts=st["n"], retry_after=st["retry_after"], code="setup_code_invalid")
    return JSONResponse(body, status_code=403, headers=headers)


@router.post("/credentials")
def api_set_credentials(request: Request, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    req = request
    cfg = load_config()
    configured0 = auth_required(cfg)
    recovery_mode = reset_pending(cfg)
    token = req.cookies.get(COOKIE_NAME)

    if configured0 and not recovery_mode and not is_admin_authenticated(cfg, token):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
    if configured0 and token and not _origin_allowed(req):
        return _origin_blocked_response()

    enabled = bool(payload.get("enabled"))
    username = str(payload.get("username") or "").strip()
    password = str(payload.get("password") or "")
    initial_admin = configured0 and is_admin_authenticated(cfg, token)

    if not enabled and not initial_admin:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
    needs_code = setup_lock_required(cfg)
    if needs_code:
        refused = _setup_code_refused(req, payload.get("setup_code"))
        if refused is not None:
            return refused

    a = cfg.setdefault("app_auth", {})
    if not isinstance(a, dict):
        a = {}
        cfg["app_auth"] = a

    a["remember_session_enabled"] = bool(payload.get("remember_session_enabled", a.get("remember_session_enabled", False)))
    try:
        remember_days_raw = payload.get("remember_session_days", a.get("remember_session_days", 30))
        remember_days = int(remember_days_raw or 30)
    except Exception:
        remember_days = 30
    if remember_days < 1:
        remember_days = 1
    if remember_days > MAX_REMEMBER_SESSION_DAYS:
        remember_days = MAX_REMEMBER_SESSION_DAYS
    a["remember_session_days"] = remember_days

    if not enabled:
        actor = current_user(cfg, token)

        def _mutate_disable(latest: dict[str, Any]) -> dict[str, Any]:
            if not (auth_required(latest) and is_admin_authenticated(latest, token)):
                raise PermissionError("Unauthorized")
            latest_a = latest.setdefault("app_auth", {})
            if not isinstance(latest_a, dict):
                latest_a = {}
                latest["app_auth"] = latest_a
            latest_a["remember_session_enabled"] = bool(payload.get("remember_session_enabled", latest_a.get("remember_session_enabled", False)))
            latest_a["remember_session_days"] = remember_days
            latest_a["enabled"] = False
            latest_a["reset_required"] = False
            latest_a["username"] = username or str(latest_a.get("username") or "")
            latest_a["api_tokens"] = []
            _clear_sessions(latest)
            return latest_a

        try:
            cfg, a = _update_config(_mutate_disable)
        except PermissionError:
            return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
        _audit(req, "credentials_updated", actor=actor, message="Application authentication was disabled", fields={"enabled": False, "username": a["username"]})
        resp = JSONResponse({"ok": True, "enabled": False}, headers={"Cache-Control": "no-store"})
        _del_cookie(resp, req)
        return resp

    if not username:
        return JSONResponse({"ok": False, "error": "Username is required"}, status_code=400)
    if _username_in_use(a, username, exclude_id=ADMIN_USER_ID):
        return JSONResponse({"ok": False, "error": "Username already exists"}, status_code=409)

    if not int(a.get("created_at") or 0):
        a["created_at"] = _now()

    pwd = a.setdefault("password", {})
    if not isinstance(pwd, dict):
        pwd = {}
        a["password"] = pwd

    has_existing = bool(str(pwd.get("hash") or "").strip() and str(pwd.get("salt") or "").strip())
    if not password and not has_existing:
        return JSONResponse({"ok": False, "error": "Password is required"}, status_code=400)
    if password and len(password) < MIN_PASSWORD_LENGTH:
        return JSONResponse(
            {"ok": False, "error": f"Password must be at least {MIN_PASSWORD_LENGTH} characters"},
            status_code=400,
        )

    def _mutate_enable(latest: dict[str, Any]) -> tuple[dict[str, Any], str, int]:
        latest_configured = auth_required(latest)
        latest_recovery_mode = reset_pending(latest)
        latest_admin = latest_configured and is_admin_authenticated(latest, token)
        if latest_configured and not latest_recovery_mode and not latest_admin:
            raise PermissionError("Unauthorized")

        latest_a = latest.setdefault("app_auth", {})
        if not isinstance(latest_a, dict):
            latest_a = {}
            latest["app_auth"] = latest_a
        latest_a["remember_session_enabled"] = bool(payload.get("remember_session_enabled", latest_a.get("remember_session_enabled", False)))
        latest_a["remember_session_days"] = remember_days
        if _username_in_use(latest_a, username, exclude_id=ADMIN_USER_ID):
            raise RuntimeError("Username already exists")
        latest_pwd = latest_a.setdefault("password", {})
        if not isinstance(latest_pwd, dict):
            latest_pwd = {}
            latest_a["password"] = latest_pwd
        latest_has_existing = bool(str(latest_pwd.get("hash") or "").strip() and str(latest_pwd.get("salt") or "").strip())
        if not password and not latest_has_existing:
            raise ValueError("Password is required")
        if password:
            latest_pwd.update(_password_hash(password))
        latest_a["enabled"] = True
        latest_a["username"] = username
        latest_a["reset_required"] = False
        if (not latest_configured) or latest_recovery_mode:
            latest_a["api_tokens"] = _trusted_pre_auth_api_tokens(latest_a)
        _clear_sessions(latest)
        _clear_setup_autogen_flag(latest)
        _mark_upgrade_pending_if_needed(latest)
        token2, exp2 = _issue_session(latest, req)
        return latest_a, token2, exp2

    try:
        cfg, enabled_result = _update_config(_mutate_enable)
    except PermissionError:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
    except RuntimeError:
        return JSONResponse({"ok": False, "error": _ERR_UPDATE_CREDENTIALS_FAILED}, status_code=409)
    except ValueError:
        return JSONResponse({"ok": False, "error": _ERR_UPDATE_CREDENTIALS_FAILED}, status_code=400)
    a, token2, exp2 = enabled_result
    if needs_code:
        setup_code.clear()
        _rate_limit_reset(req)
    _audit(req, "credentials_updated", actor=current_user(cfg, token2), message="Application authentication credentials were updated", fields={"enabled": True, "username": username, "password_changed": bool(password), "remember_session_enabled": a.get("remember_session_enabled"), "remember_session_days": a.get("remember_session_days")})

    resp = JSONResponse({"ok": True, "enabled": True, "expires_at": exp2}, headers={"Cache-Control": "no-store"})
    _set_cookie(resp, token2, exp2, req, persistent=_cfg_remember_session_enabled(a))
    return resp


@router.post("/totp/setup")
def api_totp_setup(request: Request, payload: dict[str, Any] | None = Body(default_factory=dict)) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token = request.cookies.get(COOKIE_NAME)
    actor = current_user(cfg, token)
    if not actor:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if not actor.get("is_admin"):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if token and not _origin_allowed(request):
        return _origin_blocked_response()
    secret = _totp_new_secret()

    def _mutate(latest: dict[str, Any]) -> tuple[str, dict[str, Any], dict[str, Any]]:
        a = _cfg_auth(latest)
        target_id, target_user, _raw = _target_user_for_totp(a, actor, (payload or {}).get("user_id"))
        if not target_id:
            raise KeyError("not_found")
        t = _totp_record_for_user(a, target_user)
        t["pending_secret"] = secret
        t["pending_created_at"] = _now()
        return target_id, target_user, t

    try:
        cfg, result = _update_config(_mutate)
        target_id, target_user, t = result
    except KeyError:
        return JSONResponse({"ok": False, "error": "Not found"}, status_code=404, headers={"Cache-Control": "no-store"})
    _audit(request, "totp_setup", actor=actor, target_type="user", target_id=target_id, message=f"Two-factor setup was started for {target_user.get('username') or target_id}")
    return JSONResponse(
        {
            "ok": True,
            "user_id": target_id,
            "username": str(target_user.get("username") or ""),
            "secret": secret,
            "otpauth_url": _totp_uri(target_user.get("username"), secret),
            "enabled": _totp_enabled(t),
        },
        headers={"Cache-Control": "no-store"},
    )


@router.post("/totp/verify")
def api_totp_verify(request: Request, payload: dict[str, Any] | None = Body(default_factory=dict)) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token = request.cookies.get(COOKIE_NAME)
    actor = current_user(cfg, token)
    if not actor:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if not actor.get("is_admin"):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if token and not _origin_allowed(request):
        return _origin_blocked_response()

    def _mutate(latest: dict[str, Any]) -> tuple[str, dict[str, Any], dict[str, Any]]:
        a = _cfg_auth(latest)
        target_id, target_user, _raw = _target_user_for_totp(a, actor, (payload or {}).get("user_id"))
        if not target_id:
            raise KeyError("not_found")
        t = _totp_record_for_user(a, target_user)
        pending = str(t.get("pending_secret") or "").strip()
        if not pending:
            raise ValueError("No setup pending")
        if not _totp_verify(pending, (payload or {}).get("code") or (payload or {}).get("totp_code")):
            raise RuntimeError("Invalid verification code")
        t["secret"] = pending
        t["enabled"] = True
        t.pop("pending_secret", None)
        t.pop("pending_created_at", None)
        _clear_user_sessions_except(latest, target_id, token)
        return target_id, target_user, t

    try:
        cfg, result = _update_config(_mutate)
        target_id, target_user, t = result
    except KeyError:
        return JSONResponse({"ok": False, "error": "Not found"}, status_code=404, headers={"Cache-Control": "no-store"})
    except ValueError:
        return JSONResponse({"ok": False, "error": _ERR_VERIFY_TOTP_FAILED}, status_code=400, headers={"Cache-Control": "no-store"})
    except RuntimeError:
        return JSONResponse({"ok": False, "error": _ERR_VERIFY_TOTP_FAILED}, status_code=400, headers={"Cache-Control": "no-store"})
    _audit(request, "totp_enabled", actor=actor, target_type="user", target_id=target_id, message=f"Two-factor authentication was enabled for {target_user.get('username') or target_id}")
    return JSONResponse({"ok": True, "user_id": target_id, "totp": _totp_public(t)}, headers={"Cache-Control": "no-store"})


@router.post("/totp/disable")
def api_totp_disable(request: Request, payload: dict[str, Any] | None = Body(default_factory=dict)) -> JSONResponse:
    cfg = load_config()
    if not auth_required(cfg):
        return JSONResponse({"ok": False, "error": "Authentication is not configured"}, status_code=403, headers={"Cache-Control": "no-store"})
    token = request.cookies.get(COOKIE_NAME)
    actor = current_user(cfg, token)
    if not actor:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if not actor.get("is_admin"):
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if token and not _origin_allowed(request):
        return _origin_blocked_response()

    def _mutate(latest: dict[str, Any]) -> tuple[str, dict[str, Any], dict[str, Any]]:
        a = _cfg_auth(latest)
        target_id, target_user, _raw = _target_user_for_totp(a, actor, (payload or {}).get("user_id"))
        if not target_id:
            raise KeyError("not_found")
        t = _totp_record_for_user(a, target_user)
        t["enabled"] = False
        t["secret"] = ""
        t.pop("pending_secret", None)
        t.pop("pending_created_at", None)
        _clear_user_sessions_except(latest, target_id, token)
        return target_id, target_user, t

    try:
        cfg, result = _update_config(_mutate)
        target_id, target_user, t = result
    except KeyError:
        return JSONResponse({"ok": False, "error": "Not found"}, status_code=404, headers={"Cache-Control": "no-store"})
    _audit(request, "totp_disabled", actor=actor, target_type="user", target_id=target_id, message=f"Two-factor authentication was disabled for {target_user.get('username') or target_id}")
    return JSONResponse({"ok": True, "user_id": target_id, "totp": _totp_public(t)}, headers={"Cache-Control": "no-store"})


def register_app_auth(app) -> None:
    app.include_router(router)
    try:
        from .authPlexAPI import register_auth_plex

        register_auth_plex(app)
    except Exception:
        _LOG.exception("Plex SSO routes failed to register - Plex sign-in will be unavailable")
    try:
        from .authOidcAPI import register_auth_oidc

        register_auth_oidc(app)
    except Exception:
        _LOG.exception("OIDC routes failed to register - OIDC sign-in will be unavailable")

    @app.get("/login", include_in_schema=False, tags=["ui"])
    def ui_login(request: Request) -> Response:
        cfg = load_config()
        if not auth_required(cfg):
            return RedirectResponse(url="/", status_code=302)
        try:
            from services import authPlex

            plex_sso_available = authPlex.login_available(cfg)
        except Exception:
            plex_sso_available = False
        try:
            from services import authOidc

            oidc_available = authOidc.login_available(cfg)
            oidc_label = authOidc.button_label(cfg)
            oidc_icon = authOidc.button_icon(cfg)
        except Exception:
            oidc_available = False
            oidc_label = "OIDC"
            oidc_icon = ""
        return HTMLResponse(_login_html(plex_sso_available=plex_sso_available, oidc_available=oidc_available, oidc_label=oidc_label, oidc_icon=oidc_icon, language=i18n.cookie_language(request)), headers={"Cache-Control": "no-store"})

    @app.get("/logout", include_in_schema=False, tags=["ui"])
    def ui_logout(request: Request) -> Response:
        cfg = load_config()
        token = request.cookies.get(COOKIE_NAME)
        actor = _session_identity(_cfg_auth(cfg), _find_session(_cfg_auth(cfg), token))
        _update_config(lambda latest: _drop_session(latest, token))
        _audit(request, "logout", actor=actor, message=f"{(actor or {}).get('username') or 'User'} logged out", target_type="user", target_id=(actor or {}).get("id"))
        resp = RedirectResponse(url="/login" if auth_required(cfg) else "/")
        _del_cookie(resp, request)
        return resp
