# /api/providerInstancesAPI.py
# CrossWatch - Provider instance management API
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import re
import secrets
import time
from collections.abc import Iterable, Mapping
from functools import lru_cache
from typing import Any, cast

from fastapi import APIRouter, Body, Request
from fastapi.responses import FileResponse, JSONResponse

from api.provider_guard import usage_conflict_response
from cw_platform.access_policy import view_as_scope_profile
from cw_platform.config_base import load_config, save_config, update_config
from cw_platform.identity_links import IDENTITY_PROVIDERS, identities_by_key, identity_links
from cw_platform.modules_registry import REQUEST_SERVERS
from cw_platform.provider_instances import (
    assign_instance_to_user_profile,
    assign_instance_to_user_profile_id,
    apply_instance_defaults,
    delete_user_profile,
    generate_user_profile_id,
    get_instance_block,
    is_sync_user_instance,
    list_instance_ids,
    list_sync_user_ids,
    split_sync_user_id,
    sync_user_instance_id,
    list_user_profiles,
    normalize_instance_id,
    normalize_user_profile_id,
    provider_key,
    provider_instance_uid_for,
    remove_provider_instance_uid,
    remove_instance_from_user_profiles,
    set_instance_label,
    sanitize_instance_label,
    sanitize_user_profile_label,
    upsert_user_profile,
    user_profiles_for_instance,
    user_profiles_root,
)
from cw_platform.tracker_storage import remove_crosswatch_storage
from cw_platform.user_profile_avatars import avatar_dir, profile_avatar, profile_avatar_url, remove_avatar_file
from cw_platform.user_profile_resources import (
    apply_profile_resource_assignments,
    clear_profile_resource_assignments,
    profile_resource_ids_for_profile,
    profile_resource_summary,
    resource_counts_for_profile,
)

router = APIRouter(prefix="/api", tags=["provider-instances"])

_CFG_KEY_ALIAS = {
    "tmdb": "tmdb_sync",
    "tmdb_sync": "tmdb_sync",
    "cw": "crosswatch",
    "crosswatch": "crosswatch",
}
_DEFAULT_MAX_PROFILES = 10


def _max_profiles_per_provider(cfg: Mapping[str, Any] | None = None) -> int:
    try:
        src = cfg if isinstance(cfg, Mapping) else (load_config() or {})
        rt = src.get("runtime")
        raw = rt.get("max_profiles_per_provider") if isinstance(rt, Mapping) else None
        total = _DEFAULT_MAX_PROFILES if raw is None else int(raw)
    except Exception:
        total = _DEFAULT_MAX_PROFILES
    return max(1, min(100, total))


def _max_generated_profiles(cfg: Mapping[str, Any] | None = None) -> int:
    return _max_profiles_per_provider(cfg) - 1


_DEFAULT_MAX_SYNC_USERS = 25
_SYNC_USER_PROVIDERS = frozenset({"plex", "emby", "jellyfin", "silo", "tofa", "kodi"})


def _max_sync_users_per_connection(cfg: Mapping[str, Any] | None = None) -> int:
    try:
        src = cfg if isinstance(cfg, Mapping) else (load_config() or {})
        rt = src.get("runtime")
        raw = rt.get("max_sync_users_per_connection") if isinstance(rt, Mapping) else None
        total = _DEFAULT_MAX_SYNC_USERS if raw is None else int(raw)
    except Exception:
        total = _DEFAULT_MAX_SYNC_USERS
    return max(1, min(100, total))


def _cfg_key(provider: str) -> str:
    k = provider_key(provider)
    return _CFG_KEY_ALIAS.get(k, k)



@lru_cache(maxsize=1)
def _known_providers_from_registry() -> tuple[str, ...]:
    try:
        from cw_platform.modules_registry import MODULES
    except Exception:
        return ()
    out: set[str] = set()
    for group in ("AUTH", "SYNC"):
        grp = MODULES.get(group) or {}
        if not isinstance(grp, dict):
            continue
        for key in grp.keys():
            k = str(key)
            if k.startswith("_auth_"):
                out.add(k[6:].lower())
            elif k.startswith("_mod_"):
                out.add(k[5:].lower())
    return tuple(sorted(out))



def _prov_prefix(provider: str) -> str:
    key = provider_key(provider)
    if key == "crosswatch":
        return "CW"
    return str(provider or "").strip().upper()


def _canonical_profile_id(provider: str, instance_id: Any, cfg: Mapping[str, Any] | None = None) -> str | None:
    inst = normalize_instance_id(instance_id)
    if inst == "default":
        return None
    prov = _prov_prefix(provider)
    m = re.fullmatch(rf"{re.escape(prov)}-P(\d{{2,}})", str(inst).strip().upper())
    if not m:
        return ""
    try:
        num = int(m.group(1))
    except Exception:
        return ""
    if num < 1 or num > _max_generated_profiles(cfg):
        return ""
    return f"{prov}-P{num:02d}"


def _next_profile_id(provider: str, insts: dict[str, Any], cfg: Mapping[str, Any] | None = None) -> str:
    prov = _prov_prefix(provider)
    existing = {str(k).strip().upper() for k in (insts or {}).keys()}
    for n in range(1, _max_generated_profiles(cfg) + 1):
        cand = f"{prov}-P{n:02d}"
        if cand not in existing:
            return cand
    return ""


def _profile_label(block: Any, fallback: str) -> str:
    if isinstance(block, dict):
        label = sanitize_instance_label(block.get("label"))
        if label:
            return f"{fallback} - {label}"
    return fallback


def _friendly_label(block: Any) -> str:
    if isinstance(block, dict):
        return sanitize_instance_label(block.get("label"))
    return ""


def _create_instance(cfg: dict[str, Any], provider: str, insts: dict[str, Any], inst: str, payload: dict[str, Any]) -> None:
    raw_copy_from = str((payload or {}).get("copy_from") or "").strip()
    copy_from = normalize_instance_id(raw_copy_from) if raw_copy_from else ""
    template = (payload or {}).get("template")

    if isinstance(template, dict):
        insts[inst] = copy.deepcopy(template)
    elif copy_from and copy_from != "default":
        src = insts.get(copy_from)
        insts[inst] = copy.deepcopy(src) if isinstance(src, dict) else {}
    else:
        insts[inst] = {}
    label = sanitize_instance_label((payload or {}).get("label"))
    if label:
        insts[inst]["label"] = label
    apply_instance_defaults(cfg, _cfg_key(provider), inst)
    provider_instance_uid_for(cfg, provider, inst, create=True)


def _provider_block(cfg: dict[str, Any], provider: str) -> dict[str, Any]:
    k = _cfg_key(provider)
    raw = cfg.get(k)
    if isinstance(raw, dict):
        return raw
    blk: dict[str, Any] = {}
    cfg[k] = blk
    return blk


def _invalidate_provider_cache(provider: str) -> None:
    try:
        from api.probesAPI import invalidate_provider_caches

        invalidate_provider_caches(_cfg_key(provider))
    except Exception:
        pass


def _strip_instances(d: dict[str, Any]) -> dict[str, Any]:
    out = dict(d or {})
    out.pop("instances", None)
    return out


def _provider_instance_configured(cfg: dict[str, Any], provider: str, instance_id: Any) -> bool:
    try:
        from api.probesAPI import _prov_configured

        return bool(_prov_configured(cfg, provider, instance_id))
    except Exception:
        return False


def _instances_map_for(cfg: dict[str, Any], provider: str, *, configured_only: bool = False) -> list[dict[str, Any]]:
    ids = list_instance_ids(cfg, _cfg_key(provider))
    out: list[dict[str, str]] = []
    blk = _provider_block(cfg, provider)
    insts = blk.get("instances")
    inst_map = insts if isinstance(insts, dict) else {}
    for i in ids:
        configured = _provider_instance_configured(cfg, provider, i)
        if configured_only and not configured:
            continue
        block = blk if i == "default" else inst_map.get(i)
        friendly = _friendly_label(block)
        lab = friendly or ("Default" if i == "default" else _profile_label(block, i))
        owners = user_profiles_for_instance(cfg, provider, i)
        user_profile = owners[0] if owners else None
        row: dict[str, Any] = {
            "id": i,
            "uid": provider_instance_uid_for(cfg, provider, i),
            "label": lab,
            "friendly_label": friendly,
            "display_label": friendly or lab,
            "configured": configured,
        }
        if user_profile:
            row["user_profile_id"] = str(user_profile.get("id") or "")
            row["user_profile_label"] = str(user_profile.get("label") or "")
        if owners:
            row["user_profiles"] = [{"id": str(o.get("id") or ""), "label": str(o.get("label") or "")} for o in owners]
        out.append(row)
    return out


def _profile_scope_provider_key(provider: Any) -> str:
    key = provider_key(str(provider or ""))
    return "TMDB" if key == "tmdb" else key.upper()


def _authenticated_request_user(cfg: dict[str, Any], request: Request | None) -> Mapping[str, Any] | None:
    if request is None:
        return None
    try:
        state = getattr(request, "state", None)
        user = getattr(state, "cw_user", None) or getattr(state, "user", None)
        if isinstance(user, Mapping):
            return user
    except Exception:
        pass
    try:
        from api.apiTokensAPI import extract_api_token, resolve_api_token

        user = resolve_api_token(cfg, extract_api_token(request))
        if isinstance(user, Mapping):
            return user
    except Exception:
        pass
    try:
        from api.appAuthAPI import COOKIE_NAME, current_user

        user = current_user(cfg, request.cookies.get(COOKIE_NAME))
        if isinstance(user, Mapping):
            return user
    except Exception:
        pass
    return None


def _managed_user_instance_scope(cfg: dict[str, Any], request: Request | None) -> dict[str, set[str]] | None:
    user = _authenticated_request_user(cfg, request)
    if not isinstance(user, Mapping):
        return None
    if user.get("is_admin"):
        pid = view_as_scope_profile(cfg, request)
        if not pid:
            return None
    else:
        pid = normalize_user_profile_id(user.get("profile_id"))
    if not pid:
        return {}
    for row in list_user_profiles(cfg):
        if normalize_user_profile_id(row.get("id")) != pid:
            continue
        raw = row.get("instances")
        if not isinstance(raw, dict):
            return {}
        out: dict[str, set[str]] = {}
        for provider, values in raw.items():
            key = _profile_scope_provider_key(provider)
            if isinstance(values, list):
                ids = [normalize_instance_id(v) for v in values]
            else:
                ids = [normalize_instance_id(values)]
            out[key] = {v for v in ids if v}
        return out
    return {}


def _filter_instance_rows_for_scope(provider: Any, rows: list[dict[str, Any]], scope: dict[str, set[str]] | None) -> list[dict[str, Any]]:
    if scope is None:
        return rows
    allowed = scope.get(_profile_scope_provider_key(provider), set())
    return [row for row in rows if normalize_instance_id(row.get("id")) in allowed]


def _decorate_user_profile_rows(cfg: dict[str, Any], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        pid = normalize_user_profile_id(item.get("id"))
        item["resources"] = profile_resource_ids_for_profile(cfg, pid)
        item["resource_counts"] = resource_counts_for_profile(cfg, pid)
        item["avatar_url"] = profile_avatar_url(cfg, pid)
        out.append(item)
    return out


def _admin_required_response(request: Request | None, cfg: dict[str, Any]) -> JSONResponse | None:
    try:
        from api.appAuthAPI import _admin_required
    except Exception:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if request is None:
        return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401, headers={"Cache-Control": "no-store"})
    if _admin_api_token_request(request, cfg):
        return None
    return _admin_required(request, cfg)


def _admin_api_token_request(request: Request, cfg: dict[str, Any]) -> bool:
    try:
        from api.apiTokensAPI import extract_api_token, resolve_api_token

        user = resolve_api_token(cfg, extract_api_token(request))
    except Exception:
        return False
    return isinstance(user, Mapping) and bool(user.get("is_admin"))


def _profile_value_error(exc: ValueError) -> str:
    code = str(exc.args[0] if exc.args else "").strip()
    if code in {"invalid_user_profile", "duplicate_user_profile_label"}:
        return code
    return "invalid_user_profile"


def _profile_login_payload(payload: Any) -> dict[str, Any] | None:
    raw = payload.get("login") if isinstance(payload, Mapping) else None
    return dict(raw) if isinstance(raw, Mapping) else None


def _apply_profile_login(latest: dict[str, Any], profile: Mapping[str, Any], login: dict[str, Any] | None) -> Any:
    if login is None:
        return None
    from api.appAuthAPI import apply_profile_login

    return apply_profile_login(latest, profile.get("id"), login)


def _profile_login_error(exc: Any) -> JSONResponse:
    return JSONResponse({"ok": False, "error": exc.message}, status_code=exc.status_code, headers={"Cache-Control": "no-store"})


def _profile_saved_response(request: Request, cfg: dict[str, Any], profile: dict[str, Any], login_result: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"ok": True, "profile": profile}
    if login_result is not None:
        from api.appAuthAPI import finish_profile_login

        out["login"] = finish_profile_login(request, cfg, login_result)
    return out


@router.get("/provider-instances")
def api_provider_instances_all(request: Request = cast(Request, None), configured_only: bool = False, request_servers: bool = False) -> JSONResponse:
    cfg = dict(load_config() or {})
    scope = _managed_user_instance_scope(cfg, request)
    out: dict[str, Any] = {}
    for k, v in list(cfg.items()):
        if not isinstance(v, dict) or str(k) in REQUEST_SERVERS:
            continue
        insts = v.get("instances")
        if isinstance(insts, dict) and insts:
            out_key = "TMDB" if str(k) == "tmdb_sync" else str(k).upper()
            if out_key not in out:
                rows = _instances_map_for(cfg, out_key, configured_only=configured_only)
                rows = _filter_instance_rows_for_scope(out_key, rows, scope)
                if rows or (scope is None and not configured_only):
                    out[out_key] = rows
    for prov in (*_known_providers_from_registry(), *(REQUEST_SERVERS if request_servers else ())):
        ck = _cfg_key(prov)
        out_key = "TMDB" if provider_key(prov) == "tmdb" else provider_key(prov).upper()
        if ck in cfg and out_key not in out:
            rows = _instances_map_for(cfg, out_key, configured_only=configured_only)
            rows = _filter_instance_rows_for_scope(out_key, rows, scope)
            if rows or (scope is None and not configured_only):
                out[out_key] = rows
    return JSONResponse(out)


@router.get("/provider-instances/{provider}")
def api_provider_instances_provider(provider: str, request: Request = cast(Request, None)) -> JSONResponse:
    cfg = dict(load_config() or {})
    scope = _managed_user_instance_scope(cfg, request)
    rows = _instances_map_for(cfg, provider)
    rows = _filter_instance_rows_for_scope(provider, rows, scope)
    return JSONResponse(rows)


@router.post("/provider-instances/{provider}/next")
def api_provider_instances_create_next(provider: str, payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    blk = _provider_block(cfg, provider)
    insts = blk.get("instances")
    if not isinstance(insts, dict):
        insts = {}
        blk["instances"] = insts

    inst = _next_profile_id(provider, insts, cfg)
    if not inst:
        return {"ok": False, "error": "profile_limit_reached", "limit": _max_profiles_per_provider(cfg)}

    if inst in insts and isinstance(insts.get(inst), dict):
        uid = provider_instance_uid_for(cfg, provider, inst, create=True)
        save_config(cfg)
        return {"ok": True, "id": inst, "uid": uid}

    _create_instance(cfg, provider, insts, inst, payload or {})
    save_config(cfg)
    _invalidate_provider_cache(provider)
    return {"ok": True, "id": inst, "uid": provider_instance_uid_for(cfg, provider, inst)}


@router.post("/provider-instances/{provider}/{instance_id}")
def api_provider_instances_create(provider: str, instance_id: str, payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    cfg = dict(load_config() or {})
    canon = _canonical_profile_id(provider, instance_id, cfg)
    if canon is None:
        return {"ok": False, "error": "reserved_instance_id"}
    if not canon:
        return {"ok": False, "error": "invalid_instance_id"}
    inst = canon

    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    blk = _provider_block(cfg, provider)
    insts = blk.get("instances")
    if not isinstance(insts, dict):
        insts = {}
        blk["instances"] = insts

    if inst in insts and isinstance(insts.get(inst), dict):
        uid = provider_instance_uid_for(cfg, provider, inst, create=True)
        save_config(cfg)
        return {"ok": True, "id": inst, "uid": uid}

    _create_instance(cfg, provider, insts, inst, payload or {})

    save_config(cfg)
    _invalidate_provider_cache(provider)
    return {"ok": True, "id": inst, "uid": provider_instance_uid_for(cfg, provider, inst)}


@router.patch("/provider-instances/{provider}/{instance_id}")
def api_provider_instances_update(provider: str, instance_id: str, payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    inst = normalize_instance_id(instance_id)
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    if inst != "default" and inst not in list_instance_ids(cfg, _cfg_key(provider)):
        return {"ok": False, "error": "not_found"}

    updated = False
    if isinstance(payload, dict) and "label" in payload:
        set_instance_label(cfg, _cfg_key(provider), inst, payload.get("label"))
        updated = True

    if isinstance(payload, dict) and ("user_profile" in payload or "user_profile_label" in payload or "user_profile_id" in payload):
        if "user_profile_label" in payload or "user_profile" in payload:
            raw_user = payload.get("user_profile_label") if "user_profile_label" in payload else payload.get("user_profile")
            assign_instance_to_user_profile(cfg, raw_user, provider, inst)
        else:
            assign_instance_to_user_profile_id(cfg, payload.get("user_profile_id"), provider, inst)
        updated = True

    if not updated:
        return {"ok": False, "error": "nothing_to_update"}

    uid = provider_instance_uid_for(cfg, provider, inst, create=True)
    save_config(cfg)
    _invalidate_provider_cache(provider)
    owners = user_profiles_for_instance(cfg, provider, inst)
    return {"ok": True, "id": inst, "uid": uid, "user_profile": owners[0] if owners else None, "user_profiles": owners}


def _identity_usage(cfg: Mapping[str, Any]) -> dict[tuple[str, str, str], list[str]]:
    usage: dict[tuple[str, str, str], list[str]] = {}
    for link in identity_links(cfg):
        for end in (link["source"], link["target"]):
            labels = usage.setdefault((end["provider"], end["instance"], end["key"]), [])
            if link["label"] not in labels:
                labels.append(link["label"])
    return usage


def _sync_user_rows(cfg: Mapping[str, Any], provider: str, inst: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    usage = _identity_usage(cfg)
    for user_inst in list_sync_user_ids(cfg, provider, inst):
        ref = split_sync_user_id(user_inst)
        entry = get_instance_block(cfg, provider, user_inst)
        if ref is None:
            continue
        row: dict[str, Any] = {"key": ref[1], "id": user_inst, "username": str(entry.get("username") or ""), "added_at": entry.get("added_at"), "used_in": usage.get((provider, inst, ref[1]), [])}
        if provider == "plex":
            row["has_pin"] = bool(str(entry.get("home_pin") or "").strip())
        if provider == "silo":
            row["has_pin"] = bool(str(entry.get("profile_token") or "").strip())
            row["needs_pin"] = bool(entry.get("profile_has_pin")) and not row["has_pin"]
            if str(entry.get("account_user_id") or "").strip():
                row["account"] = str(entry.get("account_username") or "")
                row["key_invalid"] = str(entry.get("auth_error") or "") == "reconnect_required" or not str(entry.get("refresh_token") or "").strip()
        if provider == "tofa":
            row["has_pin"] = bool(str(entry.get("profile_token") or "").strip())
            row["needs_pin"] = bool(entry.get("profile_locked")) and not row["has_pin"]
            if entry.get("shared") is True:
                row["shared"] = True
                row["key_invalid"] = str(entry.get("auth_error") or "") == "sync_key_invalid" or not str(entry.get("sync_key_token") or "").strip()
        rows.append(row)
    rows.sort(key=lambda row: row["username"].casefold())
    return rows


def _build_sync_user_entry(provider: str, key: str, raw: Mapping[str, Any], existing: Mapping[str, Any], now: int) -> dict[str, Any]:
    name = " ".join(str(raw.get("username") or existing.get("username") or "").split())[:80]
    if provider == "plex":
        entry: dict[str, Any] = {"username": name, "account_id": int(key) if key.isdigit() else key, "home_pin": str(existing.get("home_pin") or "")}
        if "home_pin" in raw:
            entry["home_pin"] = str(raw.get("home_pin") or "").strip()
        cloud_id = str(raw.get("cloud_account_id") or existing.get("cloud_account_id") or "").strip()
        if cloud_id and cloud_id != key:
            entry["cloud_account_id"] = cloud_id
    elif provider == "silo" and str(raw.get("account_user_id") or "").strip():
        uid = str(raw.get("account_user_id"))
        session = existing if raw.get("_reuse_session") and str(existing.get("account_user_id") or "") == uid and existing.get("refresh_token") else raw
        entry = {"profile_id": key, "profile_name": name, "username": name, "user": name, "profile_has_pin": False,
                 "profile_token": "", "profile_token_expires_at": 0, "account_user_id": uid, "user_id": uid,
                 "account_username": str(raw.get("account_username") or existing.get("account_username") or ""),
                 "account_primary_profile_id": str(raw.get("account_primary_profile_id") or existing.get("account_primary_profile_id") or ""),
                 "access_token": str(session.get("access_token") or ""), "refresh_token": str(session.get("refresh_token") or ""),
                 "expires_at": int(session.get("expires_at") or 0), "session_refreshed_at": int(session.get("session_refreshed_at") or 0),
                 "auth_error": ""}
    elif provider == "silo":
        entry = {"profile_id": key, "profile_name": name, "username": name, "user": name,
                 "profile_has_pin": bool(raw.get("profile_has_pin", existing.get("profile_has_pin")))}
        token = str(raw.get("profile_token") or existing.get("profile_token") or "") if entry["profile_has_pin"] else ""
        entry["profile_token"] = token
        entry["profile_token_expires_at"] = int(raw.get("profile_token_expires_at") or existing.get("profile_token_expires_at") or 0) if token else 0
    elif provider == "tofa":
        shared = raw.get("shared") is True
        locked = False if shared else bool(raw.get("profile_locked", existing.get("profile_locked")))
        entry = {"profile_id": key, "profile_name": name, "username": name, "user": name, "profile_locked": locked,
                 "profile_primary": bool(raw.get("profile_primary", existing.get("profile_primary"))), "auth_error": ""}
        token = str(raw.get("profile_token") or existing.get("profile_token") or "") if locked else ""
        entry["profile_token"] = token
        entry["profile_token_expires_at"] = int(raw.get("profile_token_expires_at") or existing.get("profile_token_expires_at") or 0) if token else 0
        if shared:
            entry.update({"shared": True, "user_id": str(raw.get("user_id") or ""), "sync_key_id": str(raw.get("sync_key_id") or ""),
                          "sync_key_token": str(raw.get("sync_key_token") or "")})
    else:
        entry = {"user_id": key, "username": name, "user": name}
    entry["added_at"] = existing.get("added_at") or now
    return entry


_SILO_SESSION_FIELDS = ("access_token", "refresh_token", "expires_at", "session_refreshed_at")


def _silo_saved_users(cfg: Mapping[str, Any], inst: str) -> dict[str, Mapping[str, Any]]:
    base = cfg.get("silo") if isinstance(cfg.get("silo"), Mapping) else {}
    parent = base if inst == "default" else ((base or {}).get("instances") or {}).get(inst)
    users = parent.get("sync_users") if isinstance(parent, Mapping) else None
    return {str(k): v for k, v in users.items() if isinstance(v, Mapping)} if isinstance(users, Mapping) else {}


def _silo_session_tokens(users: Mapping[str, Mapping[str, Any]]) -> dict[str, str]:
    return {key: str(e.get("access_token") or "") for key, e in users.items()
            if str(e.get("account_user_id") or "").strip() and str(e.get("access_token") or "").strip()}


def _silo_end_sessions(cfg: Mapping[str, Any], inst: str, tokens: Iterable[str]) -> None:
    from providers.auth._auth_SILO import SiloClient

    tokens = sorted({t for t in tokens if t})
    if not tokens:
        return
    client = SiloClient(cfg, instance_id=inst)
    for token in tokens:
        client.end_session(token)


def _silo_account_row(cfg: Mapping[str, Any], inst: str, key: str, raw: Mapping[str, Any], other: Mapping[str, Any],
                      client: Any, opened: list[str] | None) -> dict[str, Any] | str:
    from providers.auth._auth_SILO import SiloError, SiloRateLimited, needs_reconnect

    prev = _silo_saved_users(cfg, inst).get(key) or {}
    row: dict[str, Any] = {"key": key, "username": str(raw.get("username") or other["name"]), "account_user_id": other["account_user_id"],
                           "account_username": other["account_username"], "account_primary_profile_id": str(other.get("account_primary_profile_id") or ""),
                           "profile_has_pin": False}
    same = str(prev.get("account_user_id") or "") == other["account_user_id"]
    if same and str(prev.get("refresh_token") or "").strip() and not needs_reconnect(prev):
        row["_reuse_session"] = True
        row.update({k: prev.get(k) for k in _SILO_SESSION_FIELDS})
        return row
    try:
        row.update(client.open_account_session(other["account_user_id"]))
    except SiloRateLimited:
        return "rate_limited"
    except SiloError:
        return "silo_account_session_failed"
    if opened is not None:
        opened.append(str(row["access_token"]))
    return row


def _silo_prepare_sync_users(cfg: Mapping[str, Any], inst: str, wanted: dict[str, Mapping[str, Any]], opened: list[str] | None = None) -> str:
    from providers.auth._auth_SILO import SiloClient, SiloError, SiloRateLimited

    client = SiloClient(cfg, instance_id=inst)
    try:
        profiles = {p["id"]: p for p in client.list_profiles()}
    except SiloError:
        return "silo_unavailable"
    others: dict[str, dict[str, Any]] | None = None
    for key, raw in list(wanted.items()):
        profile = profiles.get(key)
        if profile is None:
            if others is None:
                try:
                    others = {p["id"]: p for p in client.list_other_account_profiles()}
                except SiloError:
                    return "silo_unavailable"
            other = others.get(key)
            if other is None:
                return "not_found"
            account = _silo_account_row(cfg, inst, key, raw, other, client, opened)
            if isinstance(account, str):
                return account
            wanted[key] = account
            continue
        row = {k: v for k, v in raw.items() if k != "home_pin"}
        row["profile_has_pin"] = bool(profile["has_pin"])
        pin = str(raw.get("home_pin") or "").strip()
        if profile["has_pin"] and pin:
            try:
                row["profile_token"], row["profile_token_expires_at"] = client.verify_pin(key, pin)
            except SiloRateLimited:
                return "pin_locked"
            except SiloError:
                return "invalid_pin"
        wanted[key] = row
    return ""


_TOFA_SHARED_FIELDS = ("home_pin", "shared", "user_id", "sync_key_id", "sync_key_token")


def _tofa_saved_users(cfg: Mapping[str, Any], inst: str) -> dict[str, Mapping[str, Any]]:
    base = cfg.get("tofa") if isinstance(cfg.get("tofa"), Mapping) else {}
    parent = base if inst == "default" else ((base or {}).get("instances") or {}).get(inst)
    users = parent.get("sync_users") if isinstance(parent, Mapping) else None
    return {str(k): v for k, v in users.items() if isinstance(v, Mapping)} if isinstance(users, Mapping) else {}


def _tofa_live_keys(users: Mapping[str, Mapping[str, Any]]) -> dict[str, tuple[str, str]]:
    dead = {str(e.get("sync_key_id") or "").strip() for e in users.values() if str(e.get("auth_error") or "") == "sync_key_invalid"}
    out: dict[str, tuple[str, str]] = {}
    for entry in users.values():
        uid, key_id, secret = (str(entry.get(k) or "").strip() for k in ("user_id", "sync_key_id", "sync_key_token"))
        if entry.get("shared") is True and uid and key_id and secret and key_id not in dead:
            out.setdefault(uid, (secret, key_id))
    return out


def _tofa_key_refs(users: Mapping[str, Mapping[str, Any]]) -> set[tuple[str, str]]:
    return {(str(e.get("user_id") or ""), str(e.get("sync_key_id") or "")) for e in users.values()
            if e.get("shared") is True and str(e.get("user_id") or "") and str(e.get("sync_key_id") or "")}


def _tofa_revoke_keys(cfg: Mapping[str, Any], inst: str, refs: Iterable[tuple[str, str]]) -> None:
    from providers.auth._auth_TOFA import TofaClient

    refs = sorted(set(refs))
    if not refs:
        return
    client = TofaClient(cfg, instance_id=inst)
    for uid, key_id in refs:
        client.revoke_sync_key(uid, key_id)


def _tofa_prepare_sync_users(cfg: Mapping[str, Any], inst: str, wanted: dict[str, Mapping[str, Any]], created: list[tuple[str, str]] | None = None) -> str:
    from providers.auth._auth_TOFA import TofaClient, TofaError, TofaRateLimited

    client = TofaClient(cfg, instance_id=inst)
    try:
        profiles = {p["id"]: p for p in client.list_profiles()}
    except TofaError:
        return "tofa_unavailable"
    shared: dict[str, dict[str, Any]] | None = None
    keys = _tofa_live_keys(_tofa_saved_users(cfg, inst))
    for key, raw in list(wanted.items()):
        profile = profiles.get(key)
        if profile is None:
            if shared is None:
                try:
                    shared = {p["id"]: p for p in client.shared_profiles()}
                except TofaError:
                    return "tofa_unavailable"
            guest = shared.get(key)
            if guest is None:
                return "not_found"
            uid = guest["user_id"]
            if uid not in keys:
                try:
                    keys[uid] = client.create_sync_key(uid)
                except TofaError:
                    return "tofa_sync_key_failed"
                if created is not None:
                    created.append((uid, keys[uid][1]))
            wanted[key] = {"key": key, "username": guest["username"], "shared": True, "user_id": uid, "profile_primary": bool(guest["is_primary"]),
                           "sync_key_token": keys[uid][0], "sync_key_id": keys[uid][1]}
            continue
        row = {k: v for k, v in raw.items() if k not in _TOFA_SHARED_FIELDS}
        row["profile_locked"] = bool(profile["has_pin"])
        row["profile_primary"] = bool(profile["is_primary"])
        pin = str(raw.get("home_pin") or "").strip()
        if profile["has_pin"] and pin:
            try:
                row["profile_token"], row["profile_token_expires_at"] = client.verify_pin(key, pin)
            except TofaRateLimited:
                return "pin_locked"
            except TofaError:
                return "invalid_pin"
        wanted[key] = row
    return ""


def _profile_identity(cfg: Mapping[str, Any], provider: str, user_inst: str) -> tuple[str, str]:
    entry = get_instance_block(cfg, provider, user_inst)
    full = " ".join(str(entry.get("username") or entry.get("user") or "").split())
    label = sanitize_user_profile_label(full)
    if not label or label != full:
        return "", ""
    return label, label.casefold()


_SYNC_USER_ERRORS: dict[str, str] = {
    "not_found": "not_found",
    "unsupported_provider": "unsupported_provider",
    "invalid_instance_id": "invalid_instance_id",
    "sync_user_limit_reached": "sync_user_limit_reached",
    "invalid_user_profile": "invalid_user_profile",
    "duplicate_user_profile_label": "duplicate_user_profile_label",
}


def _sync_user_error(exc: Exception) -> str:
    raw = str(exc.args[0] if exc.args else "").split(":", 1)[0].strip()
    return _SYNC_USER_ERRORS.get(raw, "sync_users_failed")


def _sync_users_target(cfg: Mapping[str, Any], provider: str, inst: str) -> tuple[str, str | None]:
    prov = _cfg_key(provider)
    if prov not in _SYNC_USER_PROVIDERS:
        return prov, "unsupported_provider"
    if is_sync_user_instance(inst):
        return prov, "invalid_instance_id"
    if inst != "default" and inst not in list_instance_ids(cfg, prov):
        return prov, "not_found"
    return prov, None


@router.get("/sync-user-labels")
def api_sync_user_labels(request: Request = cast(Request, None)) -> JSONResponse:
    cfg = dict(load_config() or {})
    scope = _managed_user_instance_scope(cfg, request)
    out: dict[str, dict[str, str]] = {}
    for prov in sorted(_SYNC_USER_PROVIDERS):
        allowed = scope.get(_profile_scope_provider_key(prov), set()) if scope is not None else None
        labels = {
            user_inst: str(get_instance_block(cfg, prov, user_inst).get("username") or "")
            for user_inst in list_sync_user_ids(cfg, prov)
            if allowed is None or user_inst in allowed
        }
        if labels:
            out[prov.upper()] = labels
    return JSONResponse(out, headers={"Cache-Control": "no-store"})


@router.get("/provider-instances/{provider}/{instance_id}/sync-users")
def api_provider_sync_users(provider: str, instance_id: str, request: Request = cast(Request, None)) -> Any:
    inst = normalize_instance_id(instance_id)
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    prov, error = _sync_users_target(cfg, provider, inst)
    if error:
        return {"ok": False, "error": error}
    rows = _sync_user_rows(cfg, prov, inst)
    return {"ok": True, "users": rows, "count": len(rows), "limit": _max_sync_users_per_connection(cfg)}


def _identity_side(cfg: Mapping[str, Any], provider: Any, instance: Any) -> tuple[str, str, list[dict[str, str]]]:
    prov = str(provider or "").strip().lower()
    inst = normalize_instance_id(instance)
    if prov not in IDENTITY_PROVIDERS or is_sync_user_instance(inst):
        return prov, inst, []
    rows = [{"key": key, "username": row["username"]} for key, row in identities_by_key(cfg, prov, inst).items()]
    rows.sort(key=lambda row: row["username"].casefold())
    return prov, inst, rows


@router.get("/identities/suggestions")
def api_identity_suggestions(
    source: str = "",
    source_instance: str = "default",
    target: str = "",
    target_instance: str = "default",
    exclude: str = "",
    request: Request = cast(Request, None),
) -> Any:
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    src, src_inst, src_rows = _identity_side(cfg, source, source_instance)
    dst, dst_inst, dst_rows = _identity_side(cfg, target, target_instance)
    dst_keys = {row["key"] for row in dst_rows}
    linked: dict[str, dict[str, str]] = {}
    for link in identity_links(cfg):
        if f"{link['kind']}:{link['id']}" == exclude:
            continue
        for a, b in ((link["source"], link["target"]), (link["target"], link["source"])):
            if (a["provider"], a["instance"]) == (src, src_inst) and (b["provider"], b["instance"]) == (dst, dst_inst) and b["key"] in dst_keys:
                linked.setdefault(a["key"], {"key": b["key"], "reason": "linked", "where": link["label"]})
    def _folded(rows: list[dict[str, str]]) -> dict[str, list[str]]:
        names: dict[str, list[str]] = {}
        for row in rows:
            names.setdefault(row["username"].casefold(), []).append(row["key"])
        return names
    src_names = _folded(src_rows)
    dst_names = _folded(dst_rows)
    suggestions: dict[str, dict[str, str]] = {}
    for row in src_rows:
        if row["key"] in linked:
            suggestions[row["key"]] = linked[row["key"]]
            continue
        folded = row["username"].casefold()
        if len(src_names.get(folded, [])) == 1 and len(dst_names.get(folded, [])) == 1:
            suggestions[row["key"]] = {"key": dst_names[folded][0], "reason": "same_name", "where": ""}
    return {
        "ok": True,
        "source": {"provider": src, "instance": src_inst, "identities": src_rows},
        "target": {"provider": dst, "instance": dst_inst, "identities": dst_rows},
        "suggestions": suggestions,
    }


@router.put("/provider-instances/{provider}/{instance_id}/sync-users")
def api_provider_sync_users_update(provider: str, instance_id: str, payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    inst = normalize_instance_id(instance_id)
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    raw_users = (payload or {}).get("users")
    if not isinstance(raw_users, list):
        return {"ok": False, "error": "invalid_users"}
    wanted: dict[str, Mapping[str, Any]] = {}
    for raw in raw_users:
        if not isinstance(raw, Mapping):
            continue
        key = str(raw.get("key") or "").strip()
        if key and "~" not in key and str(raw.get("username") or "").strip():
            wanted.setdefault(key, raw)
    opened_sessions: list[str] = []
    stale_sessions: list[str] = []
    if _cfg_key(provider) == "silo" and wanted:
        silo_error = _silo_prepare_sync_users(cfg, inst, wanted, opened_sessions)
        if silo_error:
            _silo_end_sessions(cfg, inst, opened_sessions)
            return {"ok": False, "error": silo_error}
    created_keys: list[tuple[str, str]] = []
    stale_keys: set[tuple[str, str]] = set()
    if _cfg_key(provider) == "tofa" and wanted:
        tofa_error = _tofa_prepare_sync_users(cfg, inst, wanted, created_keys)
        if tofa_error:
            _tofa_revoke_keys(cfg, inst, created_keys)
            return {"ok": False, "error": tofa_error}

    def _mutate(latest: dict[str, Any]) -> dict[str, Any]:
        prov, error = _sync_users_target(latest, provider, inst)
        if error:
            raise KeyError(error)
        limit = _max_sync_users_per_connection(latest)
        if len(wanted) > limit:
            raise ValueError(f"sync_user_limit_reached:{limit}")
        parent = latest.get(prov) if inst == "default" else ((latest.get(prov) or {}).get("instances") or {}).get(inst)
        if not isinstance(parent, dict):
            raise KeyError("not_found")
        raw_current = parent.get("sync_users")
        current: dict[str, Any] = raw_current if isinstance(raw_current, dict) else {}
        now = int(time.time())
        updated = {key: _build_sync_user_entry(prov, key, raw, current.get(key) or {}, now) for key, raw in wanted.items()}
        if prov == "tofa":
            stale_keys.clear()
            stale_keys.update(_tofa_key_refs(_tofa_saved_users(latest, inst)) - _tofa_key_refs(updated))
        if prov == "silo":
            kept = set(_silo_session_tokens(updated).values())
            stale_sessions[:] = [t for t in _silo_session_tokens(current).values() if t not in kept]
        for key in set(current) - set(updated):
            user_inst = sync_user_instance_id(inst, key)
            remove_instance_from_user_profiles(latest, prov, user_inst)
            remove_provider_instance_uid(latest, prov, user_inst)
        if updated:
            parent["sync_users"] = updated
        else:
            parent.pop("sync_users", None)
        profiles_by_label = {str(row.get("label") or "").casefold(): str(row.get("id") or "") for row in list_user_profiles(latest)}
        identities = {key: _profile_identity(latest, prov, sync_user_instance_id(inst, key))[1] for key in updated}
        counts: dict[str, int] = {}
        for folded in identities.values():
            if folded:
                counts[folded] = counts.get(folded, 0) + 1
        for key in updated:
            user_inst = sync_user_instance_id(inst, key)
            provider_instance_uid_for(latest, prov, user_inst, create=True)
            folded = identities[key]
            pid = profiles_by_label.get(folded) if folded and counts.get(folded) == 1 else None
            if pid and not user_profiles_for_instance(latest, prov, user_inst):
                assign_instance_to_user_profile_id(latest, pid, prov, user_inst)
        return {"users": _sync_user_rows(latest, prov, inst), "limit": limit}

    try:
        _, result = update_config(_mutate)
    except (KeyError, ValueError) as exc:
        _tofa_revoke_keys(cfg, inst, created_keys)
        _silo_end_sessions(cfg, inst, opened_sessions)
        code = _sync_user_error(exc)
        if code == "sync_user_limit_reached":
            return {"ok": False, "error": code, "limit": _max_sync_users_per_connection(load_config() or {})}
        return {"ok": False, "error": code}
    except Exception:
        _tofa_revoke_keys(cfg, inst, created_keys)
        _silo_end_sessions(cfg, inst, opened_sessions)
        raise
    _tofa_revoke_keys(cfg, inst, stale_keys)
    _silo_end_sessions(load_config() or {}, inst, stale_sessions)
    _invalidate_provider_cache(provider)
    return {"ok": True, **result, "count": len(result["users"])}


@router.post("/provider-instances/{provider}/{instance_id}/sync-users/profiles")
def api_provider_sync_users_create_profiles(provider: str, instance_id: str, request: Request = cast(Request, None)) -> Any:
    inst = normalize_instance_id(instance_id)
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked

    def _mutate(latest: dict[str, Any]) -> dict[str, Any]:
        prov, error = _sync_users_target(latest, provider, inst)
        if error:
            raise KeyError(error)
        everyone: list[tuple[str, str, str, str, str]] = []
        for other in sorted(_SYNC_USER_PROVIDERS):
            for user_inst in list_sync_user_ids(latest, other):
                ref = split_sync_user_id(user_inst)
                label, folded = _profile_identity(latest, other, user_inst)
                everyone.append((other, ref[0] if ref else "", user_inst, label, folded))
        per_connection: dict[tuple[str, str, str], int] = {}
        for other, parent, _user_inst, _label, folded in everyone:
            if folded:
                per_connection[(other, parent, folded)] = per_connection.get((other, parent, folded), 0) + 1
        ambiguous = {folded for (_other, _parent, folded), count in per_connection.items() if count > 1}
        own = [(label, folded) for other, parent, _user_inst, label, folded in everyone if other == prov and parent == inst]
        skipped = sum(1 for _label, folded in own if not folded or folded in ambiguous)
        names = {folded: label for label, folded in own if folded and folded not in ambiguous}
        profiles_by_label = {str(row.get("label") or "").casefold(): str(row.get("id") or "") for row in list_user_profiles(latest)}
        created = linked = 0
        for folded, label in names.items():
            eligible = [(other, user_inst) for other, _parent, user_inst, _label, name in everyone if name == folded and not user_profiles_for_instance(latest, other, user_inst)]
            if not eligible:
                continue
            pid = profiles_by_label.get(folded)
            if not pid:
                pid = generate_user_profile_id(latest)
                upsert_user_profile(latest, pid, label=label)
                profiles_by_label[folded] = pid
                created += 1
            for other, user_inst in eligible:
                assign_instance_to_user_profile_id(latest, pid, other, user_inst)
                linked += 1
        return {"created": created, "linked": linked, "skipped": skipped}

    try:
        _, result = update_config(_mutate)
    except (KeyError, ValueError) as exc:
        return {"ok": False, "error": _sync_user_error(exc)}
    return {"ok": True, **result}


@router.delete("/provider-instances/{provider}/{instance_id}")
def api_provider_instances_delete(provider: str, instance_id: str, request: Request = cast(Request, None)) -> Any:
    inst = normalize_instance_id(instance_id)
    if inst == "default":
        return {"ok": False, "error": "cannot_delete_default"}

    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    blk = _provider_block(cfg, provider)
    insts = blk.get("instances")
    if not isinstance(insts, dict) or inst not in insts:
        return {"ok": False, "error": "not_found"}

    conflict = usage_conflict_response(cfg, provider_key(provider), inst)
    if conflict is not None:
        return conflict

    cleanup: dict[str, Any] | None = None
    if _cfg_key(provider) == "crosswatch":
        cleanup = remove_crosswatch_storage(cfg, inst)
        if cleanup.get("ok") is False:
            return cleanup

    if _cfg_key(provider) == "stremio":
        from providers.scrobble.stremio import addon as stremio_addon

        stremio_addon.set_instance_enabled(cfg, inst, False)
        stremio_addon.forget_instance(inst)

    if _cfg_key(provider) == "fetcher":
        from services.fetcher_store import delete_instance as delete_fetcher_entries

        delete_fetcher_entries(inst)

    if _cfg_key(provider) == "tofa":
        _tofa_revoke_keys(cfg, inst, _tofa_key_refs(_tofa_saved_users(cfg, inst)))

    insts.pop(inst, None)
    remove_instance_from_user_profiles(cfg, provider, inst)
    remove_provider_instance_uid(cfg, provider, inst)
    save_config(cfg)
    _invalidate_provider_cache(provider)
    return {"ok": True, **({"storage": cleanup} if cleanup else {})}


@router.get("/user-profiles")
def api_user_profiles_all(request: Request = cast(Request, None)) -> JSONResponse:
    cfg = dict(load_config() or {})
    rows = list_user_profiles(cfg)
    include_resources = True
    user = _authenticated_request_user(cfg, request)
    if user and not user.get("is_admin"):
        pid = normalize_user_profile_id(user.get("profile_id"))
        rows = [row for row in rows if row.get("id") == pid]
        include_resources = False
    payload: dict[str, Any] = {"ok": True, "items": _decorate_user_profile_rows(cfg, rows)}
    if include_resources:
        payload["resources"] = profile_resource_summary(cfg)
    return JSONResponse(payload)


@router.get("/user-profiles/{profile_id}")
def api_user_profiles_get(profile_id: str, request: Request = cast(Request, None)) -> JSONResponse:
    cfg = dict(load_config() or {})
    pid = normalize_user_profile_id(profile_id)
    include_resources = True
    try:
        from api.appAuthAPI import auth_required

        if request is not None and auth_required(cfg):
            user = _authenticated_request_user(cfg, request)
            if user is None:
                return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
            if not user.get("is_admin"):
                if normalize_user_profile_id(user.get("profile_id")) != pid:
                    return JSONResponse({"ok": False, "error": "not_found"}, status_code=404)
                include_resources = False
    except Exception:
        if request is not None:
            return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
    for row in list_user_profiles(cfg):
        if row.get("id") == pid:
            payload: dict[str, Any] = {"ok": True, "profile": _decorate_user_profile_rows(cfg, [row])[0]}
            if include_resources:
                payload["resources"] = profile_resource_summary(cfg)
            return JSONResponse(payload)
    return JSONResponse({"ok": False, "error": "not_found"}, status_code=404)


@router.post("/user-profiles")
def api_user_profiles_create(payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    label = sanitize_user_profile_label((payload or {}).get("label") or (payload or {}).get("name"))
    if not label:
        return {"ok": False, "error": "invalid_user_profile"}
    from api.appAuthAPI import ProfileLoginError

    login = _profile_login_payload(payload)

    def _mutate(latest: dict[str, Any]) -> tuple[dict[str, Any], Any]:
        profile = _save(latest)
        return profile, _apply_profile_login(latest, profile, login)

    def _save(latest: dict[str, Any]) -> dict[str, Any]:
        profile_id = generate_user_profile_id(latest)
        resource_payload = payload or {}
        raw_instances = resource_payload.get("instances")
        manual_instances: dict[str, Any] = raw_instances if isinstance(raw_instances, dict) else {}
        if any(key in resource_payload for key in ("sync_pairs", "watcher_routes", "webhook_routes", "resources")):
            raw_resources = resource_payload.get("resources")
            resources: dict[str, Any] = raw_resources if isinstance(raw_resources, dict) else {}
            return apply_profile_resource_assignments(
                latest,
                profile_id,
                label=label,
                manual_instances=manual_instances,
                selected_sync_pairs=resource_payload.get("sync_pairs", resources.get("sync_pairs") if isinstance(resources, dict) else []),
                selected_watcher_routes=resource_payload.get("watcher_routes", resources.get("watcher_routes") if isinstance(resources, dict) else []),
                selected_webhook_routes=resource_payload.get("webhook_routes", resources.get("webhook_routes") if isinstance(resources, dict) else []),
            )
        return upsert_user_profile(
            latest,
            profile_id,
            label=label,
            instances=manual_instances,
        )

    try:
        saved_cfg, (profile, login_result) = update_config(_mutate)
    except ProfileLoginError as exc:
        return _profile_login_error(exc)
    except ValueError as exc:
        return {"ok": False, "error": _profile_value_error(exc)}
    return _profile_saved_response(request, saved_cfg, profile, login_result)


@router.put("/user-profiles/{profile_id}")
def api_user_profiles_update(profile_id: str, payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    pid = normalize_user_profile_id(profile_id)
    from api.appAuthAPI import ProfileLoginError

    login = _profile_login_payload(payload)

    def _mutate(latest: dict[str, Any]) -> tuple[dict[str, Any], Any]:
        profile = _save(latest)
        return profile, _apply_profile_login(latest, profile, login)

    def _save(latest: dict[str, Any]) -> dict[str, Any]:
        if not pid or not any(row.get("id") == pid for row in list_user_profiles(latest)):
            raise KeyError("not_found")
        resource_payload = payload or {}
        raw_instances = resource_payload.get("instances")
        manual_instances: dict[str, Any] = raw_instances if isinstance(raw_instances, dict) else {}
        if any(key in resource_payload for key in ("sync_pairs", "watcher_routes", "webhook_routes", "resources")):
            raw_resources = resource_payload.get("resources")
            resources: dict[str, Any] = raw_resources if isinstance(raw_resources, dict) else {}
            return apply_profile_resource_assignments(
                latest,
                pid,
                label=resource_payload.get("label") or resource_payload.get("name"),
                manual_instances=manual_instances,
                selected_sync_pairs=resource_payload.get("sync_pairs", resources.get("sync_pairs") if isinstance(resources, dict) else []),
                selected_watcher_routes=resource_payload.get("watcher_routes", resources.get("watcher_routes") if isinstance(resources, dict) else []),
                selected_webhook_routes=resource_payload.get("webhook_routes", resources.get("webhook_routes") if isinstance(resources, dict) else []),
            )
        return upsert_user_profile(
            latest,
            pid,
            label=resource_payload.get("label") or resource_payload.get("name"),
            instances=resource_payload.get("instances") if isinstance(resource_payload.get("instances"), dict) else None,
        )

    try:
        saved_cfg, (profile, login_result) = update_config(_mutate)
    except ProfileLoginError as exc:
        return _profile_login_error(exc)
    except KeyError:
        return {"ok": False, "error": "not_found"}
    except ValueError as exc:
        return {"ok": False, "error": _profile_value_error(exc)}
    return _profile_saved_response(request, saved_cfg, profile, login_result)


@router.get("/user-profiles/{profile_id}/avatar")
def api_user_profile_avatar(profile_id: str, request: Request = cast(Request, None)) -> Any:
    from api.appAuthAPI import auth_required

    cfg = dict(load_config() or {})
    pid = normalize_user_profile_id(profile_id)
    if request is not None and auth_required(cfg):
        user = _authenticated_request_user(cfg, request)
        if user is None:
            return JSONResponse({"ok": False, "error": "Unauthorized"}, status_code=401)
        if not user.get("is_admin") and normalize_user_profile_id(user.get("profile_id")) != pid:
            return JSONResponse({"ok": False, "error": "not_found"}, status_code=404)
    avatar = profile_avatar(cfg, pid)
    if avatar is None:
        return JSONResponse({"ok": False, "error": "not_found"}, status_code=404)
    return FileResponse(avatar["path"], media_type=str(avatar.get("content_type") or "image/png"), headers={"Cache-Control": "private, max-age=31536000, immutable"})


@router.post("/user-profiles/{profile_id}/avatar")
def api_user_profile_avatar_save(profile_id: str, payload: dict[str, Any] = Body(default_factory=dict), request: Request = cast(Request, None)) -> Any:
    from api.profileAPI import AVATAR_TYPES, _decode_avatar

    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    pid = normalize_user_profile_id(profile_id)
    decoded = _decode_avatar(payload or {})
    if isinstance(decoded, JSONResponse):
        return decoded
    data, content_type = decoded
    filename = f"{secrets.token_hex(16)}{AVATAR_TYPES[content_type][0]}"
    path = avatar_dir() / filename
    path.write_bytes(data)

    def _mutate(latest: dict[str, Any]) -> dict[str, Any]:
        block = user_profiles_root(latest).get(pid) if pid else None
        if not isinstance(block, dict):
            return {"missing": True}
        old = block.get("avatar")
        block["avatar"] = {"file": filename, "content_type": content_type, "updated_at": int(time.time() * 1000)}
        return {"old": old}

    saved, result = update_config(_mutate)
    if result.get("missing"):
        path.unlink(missing_ok=True)
        return JSONResponse({"ok": False, "error": "not_found"}, status_code=404)
    remove_avatar_file(result.get("old"))
    return {"ok": True, "avatar_url": profile_avatar_url(saved, pid)}


@router.delete("/user-profiles/{profile_id}/avatar")
def api_user_profile_avatar_delete(profile_id: str, request: Request = cast(Request, None)) -> Any:
    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked
    pid = normalize_user_profile_id(profile_id)

    def _mutate(latest: dict[str, Any]) -> dict[str, Any]:
        block = user_profiles_root(latest).get(pid) if pid else None
        if not isinstance(block, dict):
            return {"missing": True}
        return {"old": block.pop("avatar", None)}

    _, result = update_config(_mutate)
    if result.get("missing"):
        return JSONResponse({"ok": False, "error": "not_found"}, status_code=404)
    remove_avatar_file(result.get("old"))
    return {"ok": True, "avatar_url": ""}


@router.delete("/user-profiles/{profile_id}")
def api_user_profiles_delete(profile_id: str, request: Request = cast(Request, None)) -> Any:
    from api.appAuthAPI import audit_removed_logins, remove_profile_logins

    cfg = dict(load_config() or {})
    blocked = _admin_required_response(request, cfg)
    if blocked is not None:
        return blocked

    def _mutate(latest: dict[str, Any]) -> dict[str, Any]:
        block = user_profiles_root(latest).get(normalize_user_profile_id(profile_id))
        avatar = block.get("avatar") if isinstance(block, dict) else None
        removed = remove_profile_logins(latest, profile_id)
        clear_profile_resource_assignments(latest, profile_id)
        return {"deleted": delete_user_profile(latest, profile_id), "removed_logins": removed, "avatar": avatar}

    saved, result = update_config(_mutate)
    if isinstance(result, dict) and result.get("deleted"):
        remove_avatar_file(result.get("avatar"))
        try:
            from api.profileAPI import forget_profile_indexes

            forget_profile_indexes(normalize_user_profile_id(profile_id))
        except Exception:
            pass
        try:
            from services.request_servers.asks import forget as forget_requests

            forget_requests(normalize_user_profile_id(profile_id))
        except Exception:
            pass
    removed = result.get("removed_logins") if isinstance(result, dict) else []
    audit_removed_logins(request, saved if isinstance(saved, dict) else cfg, removed or [])
    deleted = bool(result.get("deleted")) if isinstance(result, dict) else False
    return {"ok": True, "deleted": deleted, "removed_logins": [username for _, username in removed or []]}
