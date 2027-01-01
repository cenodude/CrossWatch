# /api/probesAPI.py
# CrossWatch - Probes API for multiple services
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import wraps
from typing import Any, Callable, Mapping

import requests
from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform import connection_status
from cw_platform.simkl_http import last_outcome, paced_request
from cw_platform.trakt_http import record_response as trakt_record_response, request_gate as trakt_request_gate
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from cw_platform.access_policy import filter_pairs_for_profile, filter_pairs_for_user, managed_profile_instances, profile_instances_map, request_user
from cw_platform.config_base import load_config as _load_config, tracker_root

from cw_platform.modules_registry import REQUEST_SERVERS
from cw_platform.provider_instances import get_instance_block, get_provider_block, list_instance_ids, normalize_instance_id, provider_key
from providers.auth._auth_KODI import KodiAuthError, verify_connection as verify_kodi_connection
from providers.sync.simkl._common import (
    account_cache_key,
    SIMKLQuotaError,
    account_settings_cached,
    account_settings_lock,
    account_settings_store,
    latest_quota,
    quota_account_key,
    record_quota,
    simkl_api_params,
    simkl_user_agent,
)
from providers.sync.plex._common import stable_client_id as plex_stable_client_id


def _provider_auth():
    from providers.auth import runtime as provider_auth

    return provider_auth

try:
    from providers.auth._auth_TRAKT import PROVIDER as TRAKT_AUTH_PROVIDER
except Exception:
    TRAKT_AUTH_PROVIDER = None

try:
    from providers.auth import _auth_SIMKL as SIMKL_AUTH
except Exception:
    SIMKL_AUTH = None

try:
    from plexapi.myplex import MyPlexAccount
    HAVE_PLEXAPI = True
except Exception:
    HAVE_PLEXAPI = False

# env
HTTP_TIMEOUT = int(os.environ.get("CW_PROBE_HTTP_TIMEOUT", "6"))
HTTP_RETRIES = int(os.environ.get("CW_PROBE_HTTP_RETRIES", "1"))
STATUS_TTL = int(os.environ.get("CW_STATUS_TTL", "60"))
PROBE_TTL = int(os.environ.get("CW_PROBE_TTL", "15"))
USERINFO_TTL = int(os.environ.get("CW_USERINFO_TTL", "600"))
SIMKL_SETTINGS_TTL = int(os.environ.get("CW_SIMKL_SETTINGS_TTL", "3600"))
PROVIDERS: tuple[str, ...] = (
    "crosswatch",
    "plex",
    "simkl",
    "trakt",
    "anilist",
    "kitsu",
    "jellyfin",
    "emby",
    "tmdb",
    "tmdb_sync",
    "mdblist",
    "publicmetadb",
    "tautulli",
    "tracearr",
    "fetcher",
    "nuvio",
    "silo",
    "tofa",
    "kodi",
    "stremio",
    "floppy",
    "myanimelist",
    "wetrakr",
    "punchplay",
    "movieparadise",
    "bingebase",
    "flicklist",
    "scrob",
)

# Caches
STATUS_CACHE: dict[str, Any] = {"ts": 0.0, "data": None}
STATUS_SCOPE_CACHE: dict[str, tuple[float, Any]] = {}
STATUS_LOCK = threading.Lock()
PROBE_CACHE: dict[str, tuple[float, bool]] = {k: (0.0, False) for k in PROVIDERS}

# Keyed by per-credential probe key 
PROBE_DETAIL_CACHE: dict[str, tuple[float, bool, str]] = {}
_USERINFO_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_SIMKL_VERIFY_AFTER = 0.0
_SIMKL_SETTINGS_CACHE: dict[str, tuple[float, int, dict[str, Any]]] = {}
_SECRET_CACHE_TAGS: dict[str, str] = {}

_CACHE_LOCK = threading.Lock()


def _plex_client_identifier(cfg: Mapping[str, Any] | dict[str, Any]) -> str:
    plex = cfg.get("plex") if isinstance(cfg, Mapping) else None
    app_auth = cfg.get("app_auth") if isinstance(cfg, Mapping) else None
    plex_sso = app_auth.get("plex_sso") if isinstance(app_auth, Mapping) else None
    for block in (plex, plex_sso):
        if isinstance(block, Mapping):
            client_id = str(block.get("client_id") or "").strip()
            if client_id:
                return client_id
    return plex_stable_client_id()


_BUST_SEEN: set[str] = set()

_HTTP_TL = threading.local()


def invalidate_provider_caches(provider_id: str) -> None:
    global _SIMKL_VERIFY_AFTER
    p = str(provider_id or "").strip().lower()
    if not p:
        return
    connection_status.invalidate(p)
    if p == "simkl":
        _SIMKL_VERIFY_AFTER = time.time()
    with _CACHE_LOCK:
        if p in PROBE_CACHE:
            PROBE_CACHE[p] = (0.0, False)
        pref = f"{p}|"
        for key in [key for key in PROBE_DETAIL_CACHE.keys() if str(key).startswith(pref)]:
            PROBE_DETAIL_CACHE.pop(key, None)
        for key in [key for key in _USERINFO_CACHE.keys() if str(key).startswith(pref)]:
            _USERINFO_CACHE.pop(key, None)
        for key in [key for key in _SIMKL_SETTINGS_CACHE.keys() if str(key).startswith(pref)]:
            _SIMKL_SETTINGS_CACHE.pop(key, None)
        _BUST_SEEN.discard(p)
    STATUS_CACHE["ts"] = 0.0
    STATUS_CACHE["data"] = None
    STATUS_SCOPE_CACHE.clear()


def _token_expired(block: Mapping[str, Any]) -> bool:
    expires = block.get("expires_at") or block.get("token_expires_at")
    if block.get("api_key") and str(block.get("auth_method") or "api_key") == "api_key":
        return False
    now = time.time()
    try:
        if not (expires and float(expires) <= now):
            return False
    except (TypeError, ValueError):
        return False
    if not str(block.get("refresh_token") or "").strip():
        return True
    try:
        refresh_expires = float(block.get("refresh_expires_at") or 0)
    except (TypeError, ValueError):
        refresh_expires = 0.0
    return bool(refresh_expires and refresh_expires <= now)


def _persistent_probe(provider: str):
    def decorate(fn):
        @wraps(fn)
        def wrapped(cfg, max_age_sec=PROBE_TTL):
            with connection_status.lock_for(provider, cfg):
                if provider in _BUST_SEEN and PROBE_CACHE.get(provider, (0, False))[0] == 0:
                    connection_status.invalidate(provider)
                cached = connection_status.read(provider, cfg)
                PROBE_CACHE[provider] = (time.time(), bool(cached.get("connected")))
                _BUST_SEEN.add(provider)
                if max_age_sec > 0 and "connected" in cached and connection_status.checked_this_boot(cached):
                    block = cfg.get(_cfg_key(provider)) or {}
                    if block.get("auth_error") == "reconnect_required" or block.get("reauth_required") is True:
                        return False, f"{provider}: reconnect required"
                    if _token_expired(block):
                        return False, f"{provider}: access token expired"
                    return bool(cached["connected"]), str(cached.get("reason") or "")
                previous = getattr(_HTTP_TL, "account_responses", None)
                _HTTP_TL.account_responses = {}
                try:
                    ok, reason = fn(cfg, max_age_sec=0)
                    connection_status.update(provider, cfg, connected=ok, reason=reason, checked_at=time.time())
                    info_fn = USERINFO_FNS.get(provider.upper())
                    if ok and info_fn is not None:
                        _safe_userinfo(info_fn, cfg, max_age_sec=0)
                    return ok, reason
                finally:
                    _HTTP_TL.account_responses = previous
        return wrapped
    return decorate


def _persistent_userinfo(provider: str):
    def decorate(fn):
        @wraps(fn)
        def wrapped(cfg, max_age_sec=USERINFO_TTL):
            with connection_status.lock_for(provider, cfg):
                cached = connection_status.read(provider, cfg)
                if max_age_sec > 0:
                    return dict(cached.get("userinfo") or {})
                info = fn(cfg, max_age_sec=0) or {}
                connection_status.update(provider, cfg, userinfo=info)
                return info
        return wrapped
    return decorate


def _account_fetch(provider: str, cfg: Mapping[str, Any], fetch: Callable, *, refresh: bool = False):
    cache = getattr(_HTTP_TL, "account_responses", None)
    key = _probe_key(provider, cfg)
    if cache is None:
        return fetch()
    if refresh or key not in cache:
        cache[key] = fetch()
    return cache[key]


def _authenticated_account(provider: str, cfg: dict[str, Any], url: str, *, shared: bool = True) -> tuple[int, str]:
    def fetch():
        try:
            hint = cfg.get("_cw_probe") or {}
            with requests.Session() as sess:
                r = _provider_auth().request_with_auth(
                    provider, sess, "GET", url, cfg=cfg,
                    instance_id=normalize_instance_id(hint.get("instance")), headers=_provider_headers(provider),
                    timeout=max(int(HTTP_TIMEOUT), 6), max_retries=1,
                )
                return int(r.status_code), r.text or ""
        except Exception as exc:
            _set_http_error(str(exc))
            return 0, ""
    return _account_fetch(provider, cfg, fetch) if shared else fetch()


def _set_http_error(msg: str) -> None:
    try:
        _HTTP_TL.last_error = str(msg or "")
    except Exception:
        pass


def _last_http_error() -> str:
    try:
        return str(getattr(_HTTP_TL, "last_error", "") or "")
    except Exception:
        return ""

UA: dict[str, str] = {
    "Accept": "application/json",
    "User-Agent": http_user_agent(),
}


def _provider_headers(provider: str) -> dict[str, str]:
    return {**UA, "User-Agent": http_user_agent(override_env=f"CW_{provider.upper()}_UA")}


PROBE_CFG_KEY: dict[str, str] = {
    "PLEX": "plex",
    "SIMKL": "simkl",
    "TRAKT": "trakt",
    "ANILIST": "anilist",
    "KITSU": "kitsu",
    "JELLYFIN": "jellyfin",
    "EMBY": "emby",
    "TMDB": "tmdb_sync",
    "TMDB_SYNC": "tmdb_sync",
    "MDBLIST": "mdblist",
    "PUBLICMETADB": "publicmetadb",
    "TAUTULLI": "tautulli",
    "TRACEARR": "tracearr",
    "FETCHER": "fetcher",
    "NUVIO": "nuvio",
    "SILO": "silo",
    "TOFA": "tofa",
    "KODI": "kodi",
    "STREMIO": "stremio",
    "FLOPPY": "floppy",
    "MYANIMELIST": "myanimelist",
    "WETRAKR": "wetrakr",
    "PUNCHPLAY": "punchplay",
    "MOVIEPARADISE": "movieparadise",
    "BINGEBASE": "bingebase",
    "FLICKLIST": "flicklist",
    "SCROB": "scrob",
    "CROSSWATCH": "crosswatch",
    "CW": "crosswatch",
}

_FALLBACK_KEYS: dict[str, tuple[str, ...]] = {
    "simkl": ("client_id", "client_secret"),
    "trakt": ("client_id", "client_secret"),
}


def _secret_cache_tag(v: str) -> str:
    s = str(v or "").strip()
    if not s:
        return ""
    # Keep per-credential cache keys opaque without deriving them from a fast hash
    # of secret-looking inputs, which static analyzers can mistake for password hashing.
    with _CACHE_LOCK:
        tag = _SECRET_CACHE_TAGS.get(s)
        if not tag:
            tag = secrets.token_hex(5)
            _SECRET_CACHE_TAGS[s] = tag
        return tag


def _norm_url(v: Any) -> str:
    s = str(v or "").strip()
    if not s:
        return ""
    while s.endswith("/"):
        s = s[:-1]
    return s


def _cfg_key(provider: Any) -> str:
    code = str(provider or "").upper().strip()
    if not code:
        return ""
    return PROBE_CFG_KEY.get(code) or provider_key(code)


def _instance_block(cfg: Mapping[str, Any], cfg_key: str, instance_id: Any) -> dict[str, Any]:
    inst = normalize_instance_id(instance_id)
    base_raw = cfg.get(cfg_key) if isinstance(cfg, Mapping) else None
    base = dict(base_raw or {}) if isinstance(base_raw, Mapping) else {}

    if inst == "default":
        return base

    sub = get_instance_block(cfg, cfg_key, inst)
    out = dict(sub or {}) if isinstance(sub, Mapping) else {}
    for k in _FALLBACK_KEYS.get(cfg_key, ()):
        if not str(out.get(k) or "").strip() and str(base.get(k) or "").strip():
            out[k] = base.get(k)
    return out


def _cfg_view_for(cfg: Mapping[str, Any], provider_code: str, instance_id: Any) -> dict[str, Any]:
    ck = _cfg_key(provider_code)
    if not ck:
        return dict(cfg or {})
    out = dict(cfg or {})
    out[ck] = _instance_block(cfg, ck, instance_id)
    try:
        out["_cw_probe"] = {"provider": str(provider_code or "").upper().strip(), "instance": normalize_instance_id(instance_id)}
    except Exception:
        out["_cw_probe"] = {"provider": str(provider_code or "").upper().strip(), "instance": "default"}
    return out


def _probe_key(provider_id: str, cfg: Mapping[str, Any]) -> str:
    p = str(provider_id or "").strip().lower()
    if not p:
        return "unknown|unconfigured"

    if p == "plex":
        token = str(((cfg.get("plex") or {}).get("account_token") or "")).strip()
        return f"plex|tok:{_secret_cache_tag(token)}" if token else "plex|unconfigured"

    if p == "simkl":
        s = cfg.get("simkl") or {}
        cid = str((s.get("client_id") or "")).strip()
        tok = str((s.get("access_token") or "")).strip()
        return f"simkl|cid:{_secret_cache_tag(cid)}|tok:{_secret_cache_tag(tok)}" if (cid and tok) else "simkl|unconfigured"

    if p == "trakt":
        t = cfg.get("trakt") or {}
        cid = str((t.get("client_id") or "")).strip()
        tok = str((t.get("access_token") or t.get("token") or "")).strip()
        return f"trakt|cid:{_secret_cache_tag(cid)}|tok:{_secret_cache_tag(tok)}" if (cid and tok) else "trakt|unconfigured"

    if p == "kitsu":
        block = cfg.get("kitsu") or {}
        token = str(block.get("access_token") or "")
        return f"kitsu|tok:{_secret_cache_tag(token)}|exp:{block.get('expires_at', 0)}" if token else "kitsu|unconfigured"
    if p == "anilist":
        a = cfg.get("anilist") or {}
        tok = str((a.get("access_token") or a.get("token") or "")).strip()
        return f"anilist|tok:{_secret_cache_tag(tok)}" if tok else "anilist|unconfigured"

    if p == "tmdb_sync":
        t = cfg.get("tmdb_sync") or {}
        api_key = str((t.get("api_key") or "")).strip()
        sess = str((t.get("session_id") or "")).strip()
        return f"tmdb_sync|key:{_secret_cache_tag(api_key)}|sess:{_secret_cache_tag(sess)}" if (api_key and sess) else "tmdb_sync|unconfigured"

    if p == "mdblist":
        m = cfg.get("mdblist") or {}
        method = _provider_auth().active_method("mdblist", m)
        if method == "api_key":
            key = str((m.get("api_key") or m.get("key") or "")).strip()
            return f"mdblist|api:{_secret_cache_tag(key)}" if key else "mdblist|unconfigured"
        tok = str(m.get("access_token") or "").strip()
        exp = str(m.get("expires_at") or "0")
        return f"mdblist|device:{_secret_cache_tag(tok)}|exp:{exp}" if tok else "mdblist|unconfigured"

    if p == "publicmetadb":
        m = cfg.get("publicmetadb") or {}
        key = str((m.get("api_key") or m.get("key") or "")).strip()
        return f"publicmetadb|api:{_secret_cache_tag(key)}" if key else "publicmetadb|unconfigured"

    if p == "nuvio":
        n = cfg.get("nuvio") or {}
        if not _provider_auth().is_configured("nuvio", n):
            return "nuvio|unconfigured"
        base = _norm_url(n.get("base_url") or "https://api.nuvio.tv")
        tok = str((n.get("access_token") or "")).strip()
        profile = str((n.get("profile_id") or "")).strip()
        return f"nuvio|base:{_secret_cache_tag(base)}|tok:{_secret_cache_tag(tok)}|profile:{profile}"

    if p == "silo":
        s = cfg.get("silo") or {}
        if not _provider_auth().is_configured("silo", s):
            return "silo|unconfigured"
        base = _norm_url(s.get("server_url") or "")
        tok = str((s.get("access_token") or s.get("refresh_token") or "")).strip()
        ptok = str((s.get("profile_token") or "")).strip()
        profile = str((s.get("profile_id") or "")).strip()
        return f"silo|base:{_secret_cache_tag(base)}|tok:{_secret_cache_tag(tok)}|exp:{s.get('expires_at') or 0}|profile:{_secret_cache_tag(profile)}|ptok:{_secret_cache_tag(ptok)}"

    if p == "tofa":
        s = cfg.get("tofa") or {}
        if not _provider_auth().is_configured("tofa", s):
            return "tofa|unconfigured"
        base = _norm_url(s.get("server_url") or "")
        tok = str((s.get("access_token") or s.get("refresh_token") or "")).strip()
        ptok = str((s.get("profile_token") or "")).strip()
        profile = str((s.get("profile_id") or "")).strip()
        return f"tofa|base:{_secret_cache_tag(base)}|tok:{_secret_cache_tag(tok)}|exp:{s.get('expires_at') or 0}|profile:{_secret_cache_tag(profile)}|ptok:{_secret_cache_tag(ptok)}"

    if p == "stremio":
        s = cfg.get("stremio") or {}
        key = str((s.get("auth_key") or s.get("authKey") or "")).strip()
        profile = str(s.get("stremio_profile_id") or "default").strip() or "default"
        return f"stremio|auth:{_secret_cache_tag(key)}|profile:{profile}" if key else "stremio|unconfigured"

    if p == "floppy":
        f = cfg.get("floppy") or {}
        base = _norm_url(f.get("server_url") or f.get("server"))
        key = str((f.get("api_token") or f.get("token") or "")).strip()
        return f"floppy|srv:{_secret_cache_tag(base)}|key:{_secret_cache_tag(key)}" if (base and key) else "floppy|unconfigured"

    if p == "myanimelist":
        block = cfg.get("myanimelist") or {}
        token = str(block.get("access_token") or "")
        return f"myanimelist|tok:{_secret_cache_tag(token)}|exp:{block.get('expires_at', 0)}|reauth:{bool(block.get('reauth_required'))}" if token else "myanimelist|unconfigured"
    if p == "wetrakr":
        pp = cfg.get("wetrakr") or {}
        tok = str((pp.get("access_token") or "")).strip()
        exp = str(pp.get("expires_at") or "0")
        from providers.auth._auth_WETRAKR import app_client_id

        app = _secret_cache_tag(app_client_id())
        reauth = bool(pp.get("reauth_required"))
        return f"wetrakr|tok:{_secret_cache_tag(tok)}|exp:{exp}|app:{app}|reauth:{reauth}" if tok else "wetrakr|unconfigured"

    if p == "punchplay":
        pp = cfg.get("punchplay") or {}
        tok = str((pp.get("access_token") or "")).strip()
        exp = str(pp.get("expires_at") or "0")
        return f"punchplay|tok:{_secret_cache_tag(tok)}|exp:{exp}" if tok else "punchplay|unconfigured"

    if p == "movieparadise":
        mp = cfg.get("movieparadise") or {}
        tok = str((mp.get("access_token") or "")).strip()
        exp = str(mp.get("expires_at") or "0")
        reauth = str(mp.get("auth_error") or "")
        return f"movieparadise|tok:{_secret_cache_tag(tok)}|exp:{exp}|err:{reauth}" if tok else "movieparadise|unconfigured"

    if p == "bingebase":
        bb = cfg.get("bingebase") or {}
        tok = str((bb.get("access_token") or "")).strip()
        exp = str(bb.get("expires_at") or "0")
        reauth = str(bb.get("auth_error") or "")
        return f"bingebase|tok:{_secret_cache_tag(tok)}|exp:{exp}|err:{reauth}" if tok else "bingebase|unconfigured"

    if p == "flicklist":
        fl = cfg.get("flicklist") or {}
        tok = str((fl.get("api_key") or fl.get("access_token") or fl.get("token") or "")).strip()
        exp = str(fl.get("expires_at") or "0")
        method = str(fl.get("auth_method") or "").strip()
        return f"flicklist|tok:{_secret_cache_tag(tok)}|exp:{exp}|method:{method}" if tok else "flicklist|unconfigured"

    if p == "scrob":
        sc = cfg.get("scrob") or {}
        base = _norm_url(sc.get("server_url"))
        key = str((sc.get("api_key") or "")).strip()
        user = str((sc.get("username") or "")).strip()
        method = "|method:api_key" if str(sc.get("auth_method") or "") == "api_key" else ""
        return f"scrob|srv:{_secret_cache_tag(base)}|key:{_secret_cache_tag(key)}|user:{_secret_cache_tag(user)}{method}" if (base and key) else "scrob|unconfigured"

    if p == "crosswatch":
        c = cfg.get("crosswatch") or {}
        hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
        inst = normalize_instance_id((hint or {}).get("instance"))
        connected = "1" if isinstance(c, Mapping) and c.get("connected") is True else "0"
        enabled = "0" if isinstance(c, Mapping) and c.get("enabled") is False else "1"
        root = str(tracker_root(c.get("root_dir") if isinstance(c, Mapping) else None))
        return f"crosswatch|inst:{inst}|connected:{connected}|enabled:{enabled}|root:{_secret_cache_tag(root)}"

    if p == "tautulli":
        t = cfg.get("tautulli") or {}
        base = _norm_url(t.get("server_url"))
        key = str((t.get("api_key") or "")).strip()
        return f"tautulli|srv:{_secret_cache_tag(base)}|key:{_secret_cache_tag(key)}" if (base and key) else "tautulli|unconfigured"

    if p == "fetcher":
        browsers = [str(row.get("id") or "") for row in (cfg.get("fetcher") or {}).get("browsers") or [] if isinstance(row, Mapping)]
        return f"fetcher|{_secret_cache_tag(chr(124).join(browsers))}" if browsers else "fetcher|unconfigured"

    if p == "tracearr":
        t = cfg.get("tracearr") or {}
        base = _norm_url(t.get("server_url"))
        key = str((t.get("api_key") or "")).strip()
        return f"tracearr|srv:{_secret_cache_tag(base)}|key:{_secret_cache_tag(key)}" if (base and key) else "tracearr|unconfigured"

    if p == "jellyfin":
        jf = cfg.get("jellyfin") or {}
        server = _norm_url(jf.get("server"))
        tok = str((jf.get("access_token") or jf.get("token") or "")).strip()
        return f"jellyfin|srv:{_secret_cache_tag(server)}|tok:{_secret_cache_tag(tok)}" if (server and tok) else "jellyfin|unconfigured"

    if p == "kodi":
        kodi = cfg.get("kodi") or {}
        server = _norm_url(kodi.get("server"))
        user = str((kodi.get("username") or "")).strip()
        pw = str((kodi.get("password") or "")).strip()
        verified = "1" if kodi.get("connection_verified") is True else "0"
        if not (server and verified == "1"):
            hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
            inst = normalize_instance_id((hint or {}).get("instance"))
            return f"kodi|addon:{inst}|srv:{_secret_cache_tag(server)}"
        return f"kodi|srv:{_secret_cache_tag(server)}|user:{_secret_cache_tag(user)}|pw:{_secret_cache_tag(pw)}|verified:{verified}"

    if p == "emby":
        em = cfg.get("emby") or {}
        server = _norm_url(em.get("server"))
        tok = str((em.get("access_token") or em.get("token") or em.get("api_key") or "")).strip()
        return f"emby|srv:{_secret_cache_tag(server)}|tok:{_secret_cache_tag(tok)}" if (server and tok) else "emby|unconfigured"

    return f"{p}|unconfigured"


def _consume_bust(provider_id: str) -> float:
    p = str(provider_id or "").strip().lower()
    now = time.time()
    try:
        ts, _ = PROBE_CACHE.get(p, (0.0, False))
    except Exception:
        ts = 0.0

    if ts != 0.0 and p in _BUST_SEEN:
        return 0.0

    if ts == 0.0 and p in _BUST_SEEN:
        pass

    if ts == 0.0:
        with _CACHE_LOCK:
            pref = f"{p}|"
            for k in [k for k in PROBE_DETAIL_CACHE.keys() if str(k).startswith(pref)]:
                PROBE_DETAIL_CACHE.pop(k, None)
            for k in [k for k in _USERINFO_CACHE.keys() if str(k).startswith(pref)]:
                _USERINFO_CACHE.pop(k, None)
            PROBE_CACHE[p] = (now, False)
            _BUST_SEEN.add(p)
        return now

    _BUST_SEEN.add(p)
    return 0.0


# Helpers
def _http_get_with_headers(
    url: str,
    headers: dict[str, str],
    timeout: int = HTTP_TIMEOUT,
) -> tuple[int, bytes, dict[str, str]]:
    retries = max(0, int(HTTP_RETRIES))
    last_err = ""
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310
                body = r.read()
                hdrs = {str(k).lower(): str(v) for k, v in (r.headers.items() if r.headers else [])}
                _set_http_error("")
                return r.getcode(), body, hdrs
        except urllib.error.HTTPError as e:
            body = e.read() if getattr(e, "fp", None) else b""
            hdrs = {str(k).lower(): str(v) for k, v in (e.headers.items() if e.headers else [])}
            _set_http_error("")
            return e.code, body, hdrs
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            _set_http_error(last_err)
            if attempt < retries:
                time.sleep(min(0.5, 0.15 * (attempt + 1)))
                continue
            return 0, b"", {"x-cw-error": last_err}

    return 0, b"", {"x-cw-error": last_err}

def _http_get(url: str, headers: dict[str, str], timeout: int = HTTP_TIMEOUT) -> tuple[int, bytes]:
    code, body, _ = _http_get_with_headers(url, headers=headers, timeout=timeout)
    return code, body



def _http_post_with_headers(
    url: str,
    headers: dict[str, str],
    data: bytes,
    timeout: int = HTTP_TIMEOUT,
) -> tuple[int, bytes, dict[str, str]]:
    retries = max(0, int(HTTP_RETRIES))
    last_err = ""
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310
                body = r.read()
                hdrs = {str(k).lower(): str(v) for k, v in (r.headers.items() if r.headers else [])}
                _set_http_error("")
                return r.getcode(), body, hdrs
        except urllib.error.HTTPError as e:
            body = e.read() if getattr(e, "fp", None) else b""
            hdrs = {str(k).lower(): str(v) for k, v in (e.headers.items() if e.headers else [])}
            _set_http_error("")
            return e.code, body, hdrs
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            _set_http_error(last_err)
            if attempt < retries:
                time.sleep(min(0.5, 0.15 * (attempt + 1)))
                continue
            return 0, b"", {"x-cw-error": last_err}

    return 0, b"", {"x-cw-error": last_err}


def _http_post(url: str, headers: dict[str, str], data: bytes, timeout: int = HTTP_TIMEOUT) -> tuple[int, bytes]:
    code, body, _ = _http_post_with_headers(url, headers=headers, data=data, timeout=timeout)
    return code, body

def _http_post_json(
    url: str,
    headers: dict[str, str],
    payload: Mapping[str, Any],
    timeout: int = HTTP_TIMEOUT,
) -> tuple[int, bytes, dict[str, str]]:
    h = dict(headers or {})
    h.setdefault("Content-Type", "application/json")
    data = json.dumps(dict(payload)).encode("utf-8")
    return _http_post_with_headers(url, headers=h, data=data, timeout=timeout)

def _json_loads(b: bytes | str) -> Any:
    try:
        text = b.decode("utf-8", errors="ignore") if isinstance(b, bytes) else b
        return json.loads(text)
    except Exception:
        return {}

def _hdr_int(headers: Mapping[str, str], key: str) -> int | None:
    try:
        v = headers.get(key.lower()) or headers.get(key)
        if v is None:
            return None
        return int(str(v).strip())
    except Exception:
        return None


def _simkl_settings_get(
    client_id: str,
    token: str,
    timeout: int = HTTP_TIMEOUT,
    quota_key: str = "",
) -> tuple[int, bytes]:
    cid = str(client_id or "").strip()
    tok = str(token or "").strip()
    url = "https://api.simkl.com/users/settings"
    if cid:
        url = f"{url}?{urllib.parse.urlencode(simkl_api_params(cid))}"
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": simkl_user_agent(),
        "Authorization": f"Bearer {tok}",
        "simkl-api-key": cid,
    }
    try:
        response = paced_request(requests.get, "GET", url, headers=headers, timeout=timeout)
    except SIMKLQuotaError:
        return 429, b'{"error":"user_limit_exceeded"}'
    except requests.RequestException as exc:
        _set_http_error(f"{type(exc).__name__}: {exc}")
        return 0, b""
    record_quota(quota_key, response.headers)
    return response.status_code, response.content



def _load_trakt_last_limit_error(path: str | None = None) -> dict[str, Any]:
    from cw_platform.config_base import state_dir

    path = path or str(state_dir() / "trakt_last_limit_error.json")
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

def _trakt_paced(headers: Mapping[str, str], fetch: Callable[[], Any]) -> Any:
    token = str(headers.get("Authorization") or "")
    client_id = str(headers.get("trakt-api-key") or "")
    with trakt_request_gate("GET", token, client_id=client_id):
        result = fetch()
    trakt_record_response("GET", token, result[0], result[2] if len(result) > 2 else None, client_id=client_id)
    return result


def _trakt_limits_used(
    client_id: str,
    token: str,
    timeout: int = HTTP_TIMEOUT,
) -> dict[str, int]:
    out: dict[str, int] = {}
    if not client_id or not token:
        return out

    headers = {
        **_provider_headers('trakt'),
        "Authorization": f"Bearer {token}",
        "trakt-api-key": client_id,
        "trakt-api-version": "2",
    }
    base = "https://api.trakt.tv"

    def _count_items(url: str) -> int:
        code, body, hdrs = _trakt_paced(headers, lambda: _http_get_with_headers(f"{url}?page=1&limit=1", headers=headers, timeout=timeout))
        if code != 200:
            return 0
        try:
            total = int(hdrs.get("x-pagination-item-count") or -1)
        except Exception:
            total = -1
        if total >= 0:
            return total
        code, body = _trakt_paced(headers, lambda: _http_get(url, headers=headers, timeout=timeout))
        if code != 200:
            return 0
        data = _json_loads(body) or []
        if isinstance(data, list):
            return len(data)
        return 0

    # Watchlist total
    wl_count = _count_items(f"{base}/sync/watchlist")
    if wl_count:
        out["watchlist"] = wl_count

    # Collection = movies and shows
    movies_count = _count_items(f"{base}/sync/collection/movies")
    shows_count = _count_items(f"{base}/sync/collection/shows")
    if movies_count or shows_count:
        out["collection"] = movies_count + shows_count

    return out

def _reason_http(code: int, provider: str) -> str:
    if code == 0:
        err = _last_http_error()
        if err:
            return f"{provider}: network error/timeout ({err})"
        return f"{provider}: network error/timeout"
    if code == 401:
        return f"{provider}: unauthorized (token expired/revoked)"
    if code == 403:
        return f"{provider}: forbidden/invalid client id or scope"
    if code == 404:
        return f"{provider}: endpoint not found"
    if code == 412:
        return "Daily API limit reached."
    if 500 <= code < 600:
        return f"{provider}: service error ({code})"
    return f"{provider}: http {code}"

# Probes
def probe_plex(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_plex_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_simkl(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_simkl_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_trakt(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_trakt_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_anilist(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_anilist_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_mdblist(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_mdblist_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_jellyfin(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_jellyfin_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_emby(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_emby_detail(cfg, max_age_sec=max_age_sec)[0]


def probe_kodi(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> bool:
    return _probe_kodi_detail(cfg, max_age_sec=max_age_sec)[0]


@_persistent_probe("plex")
def _probe_plex_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("plex", cfg)
    bust_ts = _consume_bust("plex")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    token = str(((cfg.get("plex") or {}).get("account_token") or "")).strip()
    if not token:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "not configured")
        return False, "not configured"

    url = "https://plex.tv/api/v2/user"
    headers = {
        **_provider_headers('plex'),
        "X-Plex-Token": token,
        "X-Plex-Client-Identifier": _plex_client_identifier(cfg),
        "X-Plex-Product": "CrossWatch",
        "X-Plex-Version": app_version(),
    }
    code, _ = _account_fetch("plex", cfg, lambda: _http_get(url, headers=headers))
    ok = code == 200
    rsn = "" if ok else _reason_http(code, "Plex")
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


def _simkl_settings(
    cfg: Mapping[str, Any],
    *,
    max_age_sec: float,
    bust_ts: float = 0.0,
) -> tuple[int, dict[str, Any]]:
    block = cfg.get("simkl") or {}
    with account_settings_lock(account_cache_key(block.get("access_token") or block.get("token"))):
        key = _probe_key("simkl", cfg)
        now = time.time()
        effective_age = max(float(max_age_sec), float(SIMKL_SETTINGS_TTL)) if max_age_sec > 0 else 0.0
        if effective_age > 0:
            with _CACHE_LOCK:
                hit = _SIMKL_SETTINGS_CACHE.get(key)
            if hit and (now - hit[0]) < effective_age and (not bust_ts or hit[0] >= bust_ts):
                return hit[1], hit[2]

        s: Mapping[str, Any] = (cfg.get("simkl") or {}) if isinstance(cfg.get("simkl"), Mapping) else {}
        cid = str((s.get("client_id") or s.get("api_key") or "")).strip()
        tok = str((s.get("access_token") or s.get("token") or "")).strip()
        if not cid or not tok:
            return 0, {}

        shared_key = account_cache_key(tok)
        if effective_age > 0 and not bust_ts:
            shared = account_settings_cached(shared_key, effective_age)
            if shared is not None:
                with _CACHE_LOCK:
                    _SIMKL_SETTINGS_CACHE[key] = (now, 200, shared)
                return 200, shared

        inst = "default"
        try:
            hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), dict) else None
            inst = normalize_instance_id((hint or {}).get("instance"))
        except Exception:
            inst = "default"

        if SIMKL_AUTH is not None and SIMKL_AUTH.needs_refresh(s, SIMKL_AUTH.USE_REFRESH_MARGIN_S):
            fresh_tok = SIMKL_AUTH.ensure_fresh(inst, margin_s=SIMKL_AUTH.USE_REFRESH_MARGIN_S)
            if fresh_tok:
                tok = fresh_tok

        qkey = quota_account_key(s)
        code, body = _simkl_settings_get(cid, tok, timeout=HTTP_TIMEOUT, quota_key=qkey)

        if code == 401 and SIMKL_AUTH is not None and SIMKL_AUTH.auth_version(s) == 2:
            res = SIMKL_AUTH.PROVIDER.refresh(None, instance_id=inst)
            if isinstance(res, dict) and res.get("ok"):
                fresh_tok = SIMKL_AUTH.ensure_fresh(inst)
                if fresh_tok and fresh_tok != tok:
                    tok = fresh_tok
                    code, body = _simkl_settings_get(cid, tok, timeout=HTTP_TIMEOUT, quota_key=qkey)

        data = (_json_loads(body) or {}) if code == 200 else {}
        if not isinstance(data, dict):
            data = {}
        with _CACHE_LOCK:
            _SIMKL_SETTINGS_CACHE[key] = (now, int(code), data)
        if code == 200:
            account_settings_store(account_cache_key(tok), data)
        return int(code), data


def _simkl_local_verdict(s: Mapping[str, Any]) -> tuple[bool, str]:
    tok = str(s.get("access_token") or s.get("token") or "").strip()
    if not str(s.get("client_id") or s.get("api_key") or "").strip():
        return False, "SIMKL: missing client_id"
    if not tok:
        return False, "SIMKL: missing access token"
    if SIMKL_AUTH is not None and SIMKL_AUTH.retired_login(s):
        return False, "SIMKL: old login stopped working, reconnect SIMKL"
    if str(s.get("auth_error") or "") == "reconnect_required" or last_outcome(tok) is False:
        return False, "SIMKL: login expired, reconnect SIMKL"
    if SIMKL_AUTH is not None and SIMKL_AUTH.auth_version(s) == 2:
        expires_at = SIMKL_AUTH.token_expires_at(s)
        if expires_at and expires_at <= time.time():
            return False, "SIMKL: access token expired"
    if last_outcome(tok) is True or account_settings_cached(account_cache_key(tok), float("inf")) is not None:
        return True, ""
    return False, "SIMKL: connection not verified; refresh to check"


def _probe_simkl_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    with connection_status.lock_for("simkl", cfg):
        key = _probe_key("simkl", cfg)
        s = cfg.get("simkl") or {}
        cached = _SIMKL_SETTINGS_CACHE.get(key)
        startup = not connection_status.checked_this_boot(connection_status.read("simkl", cfg))
        verify = startup or max_age_sec <= 0 or (_SIMKL_VERIFY_AFTER > 0 and (not cached or cached[0] < _SIMKL_VERIFY_AFTER))
        retired = SIMKL_AUTH is not None and SIMKL_AUTH.retired_login(s)
        if retired or not verify or not (s.get("access_token") and (s.get("client_id") or s.get("api_key"))):
            return _simkl_local_verdict(s)
        code, _ = _simkl_settings(cfg, max_age_sec=0)
        ok = code == 200
        reason = "" if ok else _reason_http(code, "SIMKL")
        connection_status.update("simkl", cfg, connected=ok, reason=reason, checked_at=time.time())
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (time.time(), ok, reason)
        return ok, reason


@_persistent_probe("trakt")
def _probe_trakt_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    inst = "default"
    try:
        hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), dict) else None
        inst = normalize_instance_id((hint or {}).get("instance"))
    except Exception:
        inst = "default"

    key = _probe_key("trakt", cfg)
    bust_ts = _consume_bust("trakt")
    now = time.time()
    # If the token is about to expire, bypass cache
    expiring = False
    try:
        t0 = cfg.get("trakt") or {}
        rt0 = str((t0.get("refresh_token") or "")).strip()
        exp0 = int(t0.get("expires_at") or 0)
        expiring = bool(rt0 and exp0 and (exp0 - int(now)) <= 120)
    except Exception:
        expiring = False

    cached = PROBE_DETAIL_CACHE.get(key)
    if (not expiring) and cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    auth_tr: dict[str, Any] = {}
    try:
        if isinstance(cfg.get("auth"), dict):
            auth_tr = (cfg.get("auth") or {}).get("trakt") or {}
    except Exception:
        auth_tr = {}

    def _extract_tokens(vcfg: dict[str, Any]) -> tuple[str, str, str, int]:
        t = vcfg.get("trakt") or {}
        cid = str((t.get("client_id") or auth_tr.get("client_id") or "")).strip()
        tok = str((t.get("access_token") or t.get("token") or auth_tr.get("access_token") or "")).strip()
        rt = str((t.get("refresh_token") or auth_tr.get("refresh_token") or "")).strip()
        try:
            exp = int(t.get("expires_at") or 0)
        except Exception:
            exp = 0
        return cid, tok, rt, exp

    cid, tok, rt, exp = _extract_tokens(cfg)
    if not cid:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "TRAKT: missing client_id")
        return False, "TRAKT: missing client_id"
    if not tok:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "TRAKT: missing access token")
        return False, "TRAKT: missing access token"
    if str((cfg.get("trakt") or {}).get("auth_error") or "") == "reconnect_required":
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "TRAKT: login expired, reconnect Trakt")
        return False, "TRAKT: login expired, reconnect Trakt"

    #  Refresh expiring tokens across instances.
    try:
        if TRAKT_AUTH_PROVIDER is not None and rt and exp and (exp - int(time.time())) <= 120:
            res = TRAKT_AUTH_PROVIDER.refresh(None, instance_id=inst)
            if isinstance(res, dict) and res.get("ok"):
                fresh_cfg = dict(_load_config() or {})
                cfg["trakt"] = _cfg_view_for(fresh_cfg, "TRAKT", inst).get("trakt") or {}
                key = _probe_key("trakt", cfg)
                cid, tok, rt, exp = _extract_tokens(cfg)
    except Exception:
        pass

    url = "https://api.trakt.tv/users/settings"
    headers = {**_provider_headers('trakt'), "Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": cid, "Authorization": f"Bearer {tok}"}
    code, _ = _account_fetch("trakt", cfg, lambda: _trakt_paced(headers, lambda: _http_get(url, headers=headers, timeout=HTTP_TIMEOUT)))

    # One retry after refresh if token expired/revoked.
    if code in (401, 403):
        try:
            if TRAKT_AUTH_PROVIDER is not None and rt:
                res = TRAKT_AUTH_PROVIDER.refresh(None, instance_id=inst)
                if isinstance(res, dict) and res.get("ok"):
                    fresh_cfg = dict(_load_config() or {})
                    cfg2 = _cfg_view_for(fresh_cfg, "TRAKT", inst)
                    cid2, tok2, _, _ = _extract_tokens(cfg2)
                    if cid2 and tok2:
                        headers = {**_provider_headers('trakt'), "Content-Type": "application/json", "trakt-api-version": "2", "trakt-api-key": cid2, "Authorization": f"Bearer {tok2}"}
                        cfg["trakt"] = cfg2["trakt"]
                        key = _probe_key("trakt", cfg)
                        code, _ = _account_fetch("trakt", cfg, lambda: _trakt_paced(headers, lambda: _http_get(url, headers=headers, timeout=HTTP_TIMEOUT)), refresh=True)
        except Exception:
            pass

    ok = code == 200
    rsn = "" if ok else _reason_http(code, "Trakt")
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("kitsu")
def _probe_kitsu_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("kitsu", cfg)
    bust_ts = _consume_bust("kitsu")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and now - cached[0] < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]
    if not _provider_auth().is_configured("kitsu", cfg.get("kitsu") or {}):
        ok, reason = False, "Kitsu: reconnect required" if (cfg.get("kitsu") or {}).get("reauth_required") else "Kitsu: missing authentication"
    else:
        code, body = _authenticated_account("kitsu", cfg, "https://kitsu.io/api/edge/users?filter[self]=true")
        data = (_json_loads(body) or {}).get("data")
        ok = bool(code == 200 and isinstance(data, list) and len(data) == 1 and data[0].get("id") and data[0].get("type") == "users")
        reason = "" if ok else "Kitsu: reconnect required" if code == 401 else "Kitsu: identity verification failed"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, reason)
    return ok, reason


@_persistent_userinfo("kitsu")
def kitsu_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("kitsu", cfg)
    bust_ts = _consume_bust("kitsu")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and now - cached[0] < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1]
    code, body = _authenticated_account("kitsu", cfg, "https://kitsu.io/api/edge/users?filter[self]=true")
    data = (_json_loads(body) or {}).get("data")
    out = {}
    if code == 200 and isinstance(data, list) and len(data) == 1 and data[0].get("id") and data[0].get("type") == "users":
        row = data[0]
        out = {"user": {"id": str(row["id"]), "name": str((row.get("attributes") or {}).get("name") or "")}}
    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out


@_persistent_probe("anilist")
def _probe_anilist_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("anilist", cfg)
    bust_ts = _consume_bust("anilist")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    a = cfg.get("anilist") or {}
    tok = str((a.get("access_token") or a.get("token") or "")).strip()
    if not tok:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "AniList: missing access token")
        return False, "AniList: missing access token"

    url = "https://graphql.anilist.co"
    q = {"query": "query { Viewer { id name } }"}
    payload = json.dumps(q).encode("utf-8")
    headers = {**_provider_headers('anilist'), "Content-Type": "application/json", "Authorization": f"Bearer {tok}"}
    code, body = _account_fetch("anilist", cfg, lambda: _http_post(url, headers=headers, data=payload, timeout=HTTP_TIMEOUT))

    ok = code == 200
    rsn = "" if ok else _reason_http(code, "AniList")

    if ok:
        j = _json_loads(body) or {}
        if isinstance(j, dict) and j.get("errors"):
            ok = False
            rsn = "AniList: auth error"

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("tmdb")
def _probe_tmdb_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("tmdb_sync", cfg)
    bust_ts = _consume_bust("tmdb_sync")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    t: Mapping[str, Any] = (cfg.get("tmdb_sync") or {}) if isinstance(cfg.get("tmdb_sync"), Mapping) else {}
    api_key = str((t.get("api_key") or "")).strip()
    sess = str((t.get("session_id") or "")).strip()
    if not api_key:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "TMDb: missing api_key")
        return False, "TMDb: missing api_key"
    if not sess:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "TMDb: missing session_id")
        return False, "TMDb: missing session_id"

    url = f"https://api.themoviedb.org/3/account?api_key={api_key}&session_id={sess}"
    code, _ = _http_get(url, headers=_provider_headers('tmdb'), timeout=HTTP_TIMEOUT)
    ok = code == 200
    rsn = "" if ok else _reason_http(code, "TMDb")
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("mdblist")
def _probe_mdblist_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("mdblist", cfg)
    bust_ts = _consume_bust("mdblist")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    m: Mapping[str, Any] = (cfg.get("mdblist") or {}) if isinstance(cfg.get("mdblist"), Mapping) else {}
    if not _provider_auth().is_configured("mdblist", m):
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "MDBList: missing authentication")
        return False, "MDBList: missing authentication"

    code, body = _authenticated_account("mdblist", cfg, "https://api.mdblist.com/user")

    if code != 200:
        rsn = _reason_http(code, "MDBList")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = bool(isinstance(j, dict) and (j.get("user_id") or j.get("username")))
    rsn = "" if ok else "MDBList: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("publicmetadb")
def _probe_publicmetadb_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("publicmetadb", cfg)
    bust_ts = _consume_bust("publicmetadb")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    p: Mapping[str, Any] = (cfg.get("publicmetadb") or {}) if isinstance(cfg.get("publicmetadb"), Mapping) else {}
    api_key = str((p.get("api_key") or "")).strip()
    if not api_key:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "PublicMetaDB: missing api_key")
        return False, "PublicMetaDB: missing api_key"

    base = str(p.get("base_url") or "https://publicmetadb.com").strip().rstrip("/")
    url = f"{base}/api/external/lists?page=1&perPage=1"
    headers = {**_provider_headers('publicmetadb'), "Authorization": f"Bearer {api_key}"}
    code, body, _ = _http_get_with_headers(url, headers=headers, timeout=max(int(HTTP_TIMEOUT), 6))

    if code != 200:
        rsn = _reason_http(code, "PublicMetaDB")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = isinstance(j, dict) and isinstance(j.get("items"), list)
    rsn = "" if ok else "PublicMetaDB: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("nuvio")
def _probe_nuvio_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("nuvio", cfg)
    bust_ts = _consume_bust("nuvio")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth._auth_NUVIO import (
        NuvioAuthError,
        NuvioClient,
        NuvioInvalidResponse,
        NuvioServiceUnavailable,
        NuvioTokenRefreshError,
    )

    n: Mapping[str, Any] = (cfg.get("nuvio") or {}) if isinstance(cfg.get("nuvio"), Mapping) else {}
    status = _provider_auth().status_for_block("nuvio", n)
    if not status.get("authenticated"):
        rsn = "Nuvio: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    pid = status.get("profile_id")
    if pid is None:
        rsn = "Nuvio: missing profile"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    try:
        hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
        inst = normalize_instance_id((hint or {}).get("instance"))
        profiles = NuvioClient(cfg, instance_id=inst).pull_profiles(cfg, refresh=True)
        ok = any(int(p.get("profile_id") or 0) == pid for p in profiles if isinstance(p, Mapping))
        rsn = "" if ok else "Nuvio: profile unavailable"
    except NuvioTokenRefreshError:
        ok = False
        rsn = "Nuvio: token refresh failed"
    except NuvioAuthError:
        ok = False
        rsn = "Nuvio: authentication failed"
    except NuvioInvalidResponse:
        ok = bool(status.get("connected"))
        rsn = "Nuvio: invalid response"
    except NuvioServiceUnavailable:
        ok = bool(status.get("connected"))
        rsn = "Nuvio: service unavailable"
    except Exception:
        ok = bool(status.get("connected"))
        rsn = "Nuvio: service unavailable"

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("silo")
def _probe_silo_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("silo", cfg)
    bust_ts = _consume_bust("silo")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth._auth_SILO import (
        SiloAuthError,
        SiloClient,
        SiloError,
        SiloInvalidResponse,
        SiloProfileVerificationRequired,
        SiloReconnectRequired,
    )

    s: Mapping[str, Any] = (cfg.get("silo") or {}) if isinstance(cfg.get("silo"), Mapping) else {}
    status = _provider_auth().status_for_block("silo", s)
    rsn = ""
    if status.get("reconnect_required"):
        rsn = "Silo: reconnect required"
    elif not status.get("authenticated"):
        rsn = "Silo: missing authentication"
    elif not status.get("profile_id"):
        rsn = "Silo: missing profile"
    elif status.get("profile_pin_required"):
        rsn = "Silo: profile PIN required"
    if rsn:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    try:
        hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
        inst = normalize_instance_id((hint or {}).get("instance"))
        client = SiloClient(cfg, instance_id=inst)
        pid = str(status.get("profile_id") or "")
        profiles = client.list_profiles()
        ok = any(p.get("id") == pid for p in profiles)
        rsn = "" if ok else "Silo: profile unavailable"
        if ok and status.get("profile_has_pin"):
            resp = client.request("GET", "/progress/capabilities", profile=True)
            if resp.status_code >= 400:
                ok, rsn = False, _reason_http(resp.status_code, "Silo")
    except SiloReconnectRequired:
        ok, rsn = False, "Silo: reconnect required"
    except SiloProfileVerificationRequired:
        ok, rsn = False, "Silo: profile PIN required"
    except SiloAuthError:
        ok, rsn = False, "Silo: authentication failed"
    except SiloInvalidResponse:
        ok, rsn = False, "Silo: invalid response"
    except SiloError:
        ok, rsn = False, "Silo: service unavailable"
    except Exception:
        ok, rsn = False, "Silo: service unavailable"

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("tofa")
def _probe_tofa_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("tofa", cfg)
    bust_ts = _consume_bust("tofa")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth._auth_TOFA import (
        TofaAuthError,
        TofaClient,
        TofaError,
        TofaInvalidResponse,
        TofaProfileLocked,
        TofaReconnectRequired,
    )

    s: Mapping[str, Any] = (cfg.get("tofa") or {}) if isinstance(cfg.get("tofa"), Mapping) else {}
    status = _provider_auth().status_for_block("tofa", s)
    rsn = ""
    if status.get("reconnect_required"):
        rsn = "Tofa: reconnect required"
    elif not status.get("authenticated"):
        rsn = "Tofa: missing authentication"
    elif not status.get("profile_id"):
        rsn = "Tofa: missing profile"
    elif status.get("profile_pin_required"):
        rsn = "Tofa: profile PIN required"
    if rsn:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    try:
        hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
        inst = normalize_instance_id((hint or {}).get("instance"))
        client = TofaClient(cfg, instance_id=inst)
        pid = str(status.get("profile_id") or "")
        profiles = client.list_profiles()
        ok = any(p.get("id") == pid for p in profiles)
        rsn = "" if ok else "Tofa: profile unavailable"
        if ok:
            client.account()
    except TofaReconnectRequired:
        ok, rsn = False, "Tofa: reconnect required"
    except TofaProfileLocked:
        ok, rsn = False, "Tofa: profile PIN required"
    except TofaAuthError:
        ok, rsn = False, "Tofa: authentication failed"
    except TofaInvalidResponse:
        ok, rsn = False, "Tofa: invalid response"
    except TofaError:
        ok, rsn = False, "Tofa: service unavailable"
    except Exception:
        ok, rsn = False, "Tofa: service unavailable"

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("tautulli")
def _probe_tautulli_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("tautulli", cfg)
    bust_ts = _consume_bust("tautulli")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    t = cfg.get("tautulli") or {}
    base = str(t.get("server_url") or "").strip().rstrip("/")
    apikey = str(t.get("api_key") or "").strip()
    if not base or not apikey:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "not configured")
        return False, "not configured"

    url = f"{base}/api/v2?apikey={apikey}&cmd=get_server_info"
    code, body = _http_get(url, headers=_provider_headers('tautulli'), timeout=HTTP_TIMEOUT)
    if code != 200:
        rsn = f"HTTP {code}" if code else "HTTP 0"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    resp = j.get("response") if isinstance(j, dict) else None
    if isinstance(resp, dict) and str(resp.get("result") or "").lower() == "success":
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, True, "")
        return True, ""

    rsn = str(resp.get("message") or "invalid response") if isinstance(resp, dict) else "invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, False, rsn)
    return False, rsn

@_persistent_probe("tracearr")
def _probe_tracearr_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("tracearr", cfg)
    bust_ts = _consume_bust("tracearr")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    t = cfg.get("tracearr") or {}
    base = _norm_url(t.get("server_url"))
    apikey = str(t.get("api_key") or "").strip()
    if not base or not apikey:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "not configured")
        return False, "not configured"
    if not base.startswith(("http://", "https://")):
        base = "http://" + base

    headers = {**_provider_headers('tracearr'), "Authorization": f"Bearer {apikey}"}
    code, body = _http_get(f"{base}/api/v2/public/users?pageSize=1", headers=headers, timeout=HTTP_TIMEOUT)
    if code in (401, 403):
        rsn = "invalid API key - reconnect required"
    elif code == 404:
        rsn = "API v2 not found - requires Tracearr 2.0 or later"
    elif code != 200:
        rsn = f"HTTP {code}" if code else "HTTP 0"
    else:
        j = _json_loads(body) or {}
        rsn = "" if isinstance(j, dict) and isinstance(j.get("data"), list) else "invalid response"

    ok = not rsn
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

def _probe_fetcher_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    from services.fetcher import is_configured

    return (True, "") if is_configured(cfg.get("fetcher") or {}) else (False, "not configured")

@_persistent_probe("jellyfin")
def _probe_jellyfin_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("jellyfin", cfg)
    bust_ts = _consume_bust("jellyfin")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    jf = (cfg.get("jellyfin") or cfg.get("JELLYFIN") or {}) or {}
    server = (jf.get("server") or "").strip()
    token = (jf.get("access_token") or jf.get("token") or "").strip()
    device_id = (jf.get("device_id") or "crosswatch").strip() or "crosswatch"

    if not server:
        rsn = "Jellyfin: missing server URL"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    if not token:
        rsn = "Jellyfin: missing access token"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    from providers.sync.jellyfin._auth_http import auth_headers

    url = f"{server.rstrip('/')}/Users/Me"
    code, _ = _http_get(url, headers={**_provider_headers('jellyfin'), **auth_headers(token, device_id)}, timeout=HTTP_TIMEOUT)

    ok = code == 200
    rsn = "" if ok else _reason_http(code, "Jellyfin")
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_probe("emby")
def _probe_emby_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("emby", cfg)
    bust_ts = _consume_bust("emby")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    em = (cfg.get("emby") or cfg.get("EMBY") or {}) or {}
    server = (em.get("server") or "").strip()
    token = (em.get("access_token") or em.get("token") or em.get("api_key") or "").strip()
    if not server:
        rsn = "Emby: missing server URL"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    if not token:
        rsn = "Emby: missing access token"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    url = f"{server.rstrip('/')}/System/Info"
    headers = {**_provider_headers('emby'), "X-Emby-Token": token}
    code, _ = _account_fetch("emby", cfg, lambda: _http_get(url, headers=headers, timeout=HTTP_TIMEOUT))
    ok = code == 200
    rsn = "" if ok else _reason_http(code, "Emby")
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("stremio")
def _probe_stremio_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("stremio", cfg)
    bust_ts = _consume_bust("stremio")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth._auth_STREMIO import StremioAuthError, StremioClient

    s: Mapping[str, Any] = (cfg.get("stremio") or {}) if isinstance(cfg.get("stremio"), Mapping) else {}
    if not _provider_auth().is_configured("stremio", s):
        rsn = "Stremio: missing auth key"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    try:
        hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
        inst = normalize_instance_id((hint or {}).get("instance"))
        ok = bool(StremioClient(cfg, instance_id=inst).validate())
        rsn = "" if ok else "Stremio: invalid response"
    except StremioAuthError as exc:
        reason = str(getattr(exc, "reason", "error"))
        if reason in {"missing_auth_key", "invalid_credentials"}:
            rsn = "Stremio: authentication failed"
        elif reason == "unreachable":
            rsn = "Stremio: API unreachable"
        elif reason == "service_unavailable":
            rsn = "Stremio: API unavailable"
        else:
            rsn = "Stremio: probe failed"
        ok = False
    except Exception:
        ok = False
        rsn = "Stremio: probe failed"

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("floppy")
def _probe_floppy_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("floppy", cfg)
    bust_ts = _consume_bust("floppy")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_FLOPPY as floppy

    f: Mapping[str, Any] = (cfg.get("floppy") or {}) if isinstance(cfg.get("floppy"), Mapping) else {}
    server = floppy.normalize_server_url(f.get("server_url") or f.get("server"))
    token = str(f.get("api_token") or f.get("token") or "").strip()
    if not server or not token:
        rsn = "Floppy: missing server URL or API token"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    ok, reason = floppy.validate_credentials(
        server,
        token,
        timeout=float(f.get("timeout", HTTP_TIMEOUT) or HTTP_TIMEOUT),
        verify_ssl=bool(f.get("verify_ssl", False)),
    )
    rsn = "" if ok else {
        "server_url_required": "Floppy: missing server URL",
        "api_token_required": "Floppy: missing API token",
        "invalid_api_token": "Floppy: invalid API token",
        "validation_timeout": "Floppy: validation timed out",
        "unreachable": "Floppy: server unreachable",
        "invalid_ssl": "Floppy: SSL validation failed",
        "validation_bad_response": "Floppy: invalid response",
        "server_error": "Floppy: server error",
    }.get(str(reason or ""), "Floppy: probe failed")

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("scrob")
def _probe_scrob_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("scrob", cfg)
    bust_ts = _consume_bust("scrob")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_SCROB as scrob

    s: Mapping[str, Any] = (cfg.get("scrob") or {}) if isinstance(cfg.get("scrob"), Mapping) else {}
    if not scrob.is_configured(s):
        rsn = "Scrob: missing server URL, API key or account"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
    inst = normalize_instance_id((hint or {}).get("instance"))

    ok = False
    reason = "request_failed"
    try:
        client = scrob.client_from_block(s)
        if scrob.uses_api_key(s) or scrob.needs_reauth(s):
            payload = _account_fetch("scrob", cfg, lambda: client.request_json("GET", scrob.PROFILE_PATH))
            ok = isinstance(payload, Mapping)
            reason = "" if ok else "validation_bad_response"
        else:
            client.access_token = scrob.access_token_for(cfg, instance_id=inst, session=client.session)
            payload = _account_fetch("scrob", cfg, lambda: client.request_json("GET", scrob.ME_PATH))
            ok = isinstance(payload, Mapping) and bool(payload.get("id"))
            reason = "" if ok else "validation_bad_response"
    except scrob.ScrobAuthError as exc:
        reason = str(exc.reason or "request_failed")
        if reason == "unauthorized" and scrob.uses_api_key(s):
            reason = "invalid_api_key"
    except Exception:
        reason = "request_failed"

    rsn = "" if ok else {
        "server_url_required": "Scrob: missing server URL",
        "api_key_required": "Scrob: missing API key",
        "not_configured": "Scrob: missing server URL, API key or account",
        "invalid_api_key": "Scrob: invalid API key",
        "invalid_credentials": "Scrob: reconnect required",
        "credentials_mismatch": "Scrob: API key and login are different accounts",
        "invalid_totp_code": "Scrob: invalid two factor code",
        "password_login_disabled": "Scrob: password login is disabled on this server",
        "email_not_confirmed": "Scrob: account email is not confirmed",
        "unauthorized": "Scrob: reconnect required",
        "api_prefix_mismatch": "Scrob: API not reachable at this URL",
        "api_not_found": "Scrob: API not found on this server",
        "validation_timeout": "Scrob: validation timed out",
        "unreachable": "Scrob: server unreachable",
        "invalid_ssl": "Scrob: SSL validation failed",
        "validation_bad_response": "Scrob: invalid response",
        "server_error": "Scrob: server error",
        "totp_required": "Scrob: two factor re-authentication required",
    }.get(str(reason or ""), "Scrob: probe failed")

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("myanimelist")
def _probe_myanimelist_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("myanimelist", cfg)
    bust_ts = _consume_bust("myanimelist")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_MYANIMELIST as myanimelist

    p: Mapping[str, Any] = (cfg.get("myanimelist") or {}) if isinstance(cfg.get("myanimelist"), Mapping) else {}
    if not myanimelist.is_configured(p):
        rsn = "MyAnimeList: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    code, body = _authenticated_account("myanimelist", cfg, myanimelist.ME_URL)

    if code != 200:
        rsn = "MyAnimeList: reconnect required" if code == 401 else _reason_http(code, "MyAnimeList")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = bool(isinstance(j, dict) and myanimelist.valid_account(j))
    rsn = "" if ok else "MyAnimeList: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("wetrakr")
def _probe_wetrakr_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("wetrakr", cfg)
    bust_ts = _consume_bust("wetrakr")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_WETRAKR as wetrakr

    p: Mapping[str, Any] = (cfg.get("wetrakr") or {}) if isinstance(cfg.get("wetrakr"), Mapping) else {}
    if not wetrakr.is_configured(p):
        rsn = "WeTrakr: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    code, body = _authenticated_account("wetrakr", cfg, wetrakr.ME_URL)

    if code != 200:
        rsn = "WeTrakr: reconnect required" if code == 401 else _reason_http(code, "WeTrakr")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = bool(isinstance(j, dict) and j.get("id"))
    rsn = "" if ok else "WeTrakr: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("punchplay")
def _probe_punchplay_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("punchplay", cfg)
    bust_ts = _consume_bust("punchplay")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_PUNCHPLAY as punchplay

    p: Mapping[str, Any] = (cfg.get("punchplay") or {}) if isinstance(cfg.get("punchplay"), Mapping) else {}
    if not punchplay.is_configured(p):
        rsn = "PunchPlay: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    code, body = _authenticated_account("punchplay", cfg, punchplay.ME_URL)

    if code != 200:
        rsn = "PunchPlay: reconnect required" if code == 401 else _reason_http(code, "PunchPlay")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = bool(isinstance(j, dict) and j.get("id"))
    rsn = "" if ok else "PunchPlay: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("movieparadise")
def _probe_movieparadise_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("movieparadise", cfg)
    bust_ts = _consume_bust("movieparadise")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_MOVIEPARADISE as movieparadise

    p: Mapping[str, Any] = (cfg.get("movieparadise") or {}) if isinstance(cfg.get("movieparadise"), Mapping) else {}
    if not movieparadise.is_configured(p):
        rsn = "Movie Paradise: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    if movieparadise.needs_reconnect(p):
        rsn = "Movie Paradise: reconnect required"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    code, body = _authenticated_account("movieparadise", cfg, movieparadise.ME_URL)

    if code != 200:
        rsn = "Movie Paradise: reconnect required" if code == 401 else _reason_http(code, "Movie Paradise")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = bool(isinstance(j, dict) and j.get("id") and j.get("username"))
    rsn = "" if ok else "Movie Paradise: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("bingebase")
def _probe_bingebase_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("bingebase", cfg)
    bust_ts = _consume_bust("bingebase")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_BINGEBASE as bingebase

    p: Mapping[str, Any] = (cfg.get("bingebase") or {}) if isinstance(cfg.get("bingebase"), Mapping) else {}
    if not bingebase.is_configured(p):
        rsn = "BingeBase: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    if bingebase.needs_reconnect(p):
        rsn = "BingeBase: reconnect required"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    code, body = _authenticated_account("bingebase", cfg, bingebase.ME_URL)

    if code != 200 and not _bingebase_limited(code):
        rsn = "BingeBase: reconnect required" if code == 401 else _reason_http(code, "BingeBase")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    fields = bingebase.identity_fields(_json_loads(body) or {}) if code == 200 else {"user_id": str(p.get("user_id") or "")}
    ok = bool(fields.get("user_id"))
    rsn = "" if ok else "BingeBase: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


@_persistent_probe("flicklist")
def _probe_flicklist_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("flicklist", cfg)
    bust_ts = _consume_bust("flicklist")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    from providers.auth import _auth_FLICKLIST as flicklist

    p: Mapping[str, Any] = (cfg.get("flicklist") or {}) if isinstance(cfg.get("flicklist"), Mapping) else {}
    if not flicklist.is_configured(p):
        rsn = "FlickList: missing authentication"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    code, body = _authenticated_account("flicklist", cfg, flicklist.ME_URL)

    if code != 200:
        rsn = "FlickList: reconnect required" if code in (401, 403) else _reason_http(code, "FlickList")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    j = _json_loads(body) or {}
    ok = bool(isinstance(j, dict) and (j.get("id") or (isinstance(j.get("user"), Mapping) and j.get("user", {}).get("id"))))
    rsn = "" if ok else "FlickList: invalid response"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn


def _kodi_addon_detail(cfg: Mapping[str, Any]) -> tuple[bool, str] | None:
    kodi = cfg.get("kodi") or {}
    if str(kodi.get("server") or "").strip() and kodi.get("connection_verified") is True:
        return None
    from providers.scrobble.kodi import addon as kodi_addon
    from providers.sync.kodi._addon_sync import addon_ready, device_of

    hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
    inst = normalize_instance_id((hint or {}).get("instance"))
    full = dict(_load_config() or {})
    if not kodi_addon.instance_enabled(full, device_of(inst)):
        return None
    if addon_ready(full, inst):
        return True, ""
    return False, "Kodi add-on: waiting for library upload"


def _probe_kodi_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    kodi = cfg.get("kodi") or {}
    server = str(kodi.get("server") or "").strip()
    try:
        addon = _kodi_addon_detail(cfg)
    except Exception:
        if not (server and kodi.get("connection_verified") is True):
            return False, "Kodi add-on: status unavailable"
        addon = None
    if addon is not None:
        stored = connection_status.peek("kodi", cfg) if addon[0] else {}
        if stored.get("connected") is False and "missing server url" not in str(stored.get("reason") or "").lower():
            connection_status.update("kodi", cfg, connected=True, reason="", boot_id="")
        return addon
    return _probe_kodi_jsonrpc_detail(cfg, max_age_sec=max_age_sec)


@_persistent_probe("kodi")
def _probe_kodi_jsonrpc_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("kodi", cfg)
    bust_ts = _consume_bust("kodi")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    kodi = (cfg.get("kodi") or cfg.get("KODI") or {}) or {}
    server = str(kodi.get("server") or "").strip()
    verified = kodi.get("connection_verified") is True
    if not server:
        rsn = "Kodi: missing server URL"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    if not verified:
        rsn = "Kodi: connection not verified"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    try:
        timeout = max(1.0, min(float(kodi.get("timeout", HTTP_TIMEOUT) or HTTP_TIMEOUT), float(HTTP_TIMEOUT)))
    except Exception:
        timeout = float(HTTP_TIMEOUT)

    try:
        verify_kodi_connection(
            server,
            username=str(kodi.get("username") or ""),
            password=str(kodi.get("password") or ""),
            verify_ssl=bool(kodi.get("verify_ssl", False)),
            timeout=timeout,
        )
    except KodiAuthError as exc:
        reason = str(exc.reason or "probe_failed")
        rsn = {
            "unreachable": "Kodi: server unreachable",
            "invalid_credentials": "Kodi: invalid credentials",
            "not_kodi": "Kodi: not a Kodi server",
            "version_too_old": "Kodi: version too old",
            "jsonrpc_too_old": "Kodi: JSON-RPC version too old",
            "invalid_response": "Kodi: invalid JSON-RPC response",
        }.get(reason, "Kodi: probe failed")
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn
    except Exception:
        rsn = "Kodi: probe failed"
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, rsn)
        return False, rsn

    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, True, "")
    return True, ""


def _probe_crosswatch_detail(cfg: dict[str, Any], max_age_sec: int = PROBE_TTL) -> tuple[bool, str]:
    key = _probe_key("crosswatch", cfg)
    bust_ts = _consume_bust("crosswatch")
    now = time.time()
    cached = PROBE_DETAIL_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return cached[1], cached[2]

    raw = cfg.get("crosswatch") if isinstance(cfg.get("crosswatch"), Mapping) else cfg.get("CrossWatch")
    if not isinstance(raw, Mapping):
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "CrossWatch Local Tracker: not configured")
        return False, "CrossWatch Local Tracker: not configured"
    cw = raw
    if cw.get("connected") is not True:
        with _CACHE_LOCK:
            PROBE_DETAIL_CACHE[key] = (now, False, "CrossWatch Local Tracker: not connected")
        return False, "CrossWatch Local Tracker: not connected"
    ok = not (isinstance(cw, Mapping) and cw.get("enabled") is False)
    rsn = "" if ok else "CrossWatch Local Tracker: disabled"
    with _CACHE_LOCK:
        PROBE_DETAIL_CACHE[key] = (now, ok, rsn)
    return ok, rsn

@_persistent_userinfo("plex")
def plex_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("plex", cfg)
    bust_ts = _consume_bust("plex")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    token = str(((cfg.get("plex") or {}).get("account_token") or "")).strip()
    if not token:
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    plexpass: bool | None = None
    plan: str | None = None
    status: str | None = None

    if plexpass is None:
        headers = {
            **_provider_headers('plex'),
            "X-Plex-Token": token,
            "X-Plex-Client-Identifier": _plex_client_identifier(cfg),
            "X-Plex-Product": "CrossWatch",
            "X-Plex-Version": app_version(),
        }
        code, body = _account_fetch("plex", cfg, lambda: _http_get("https://plex.tv/api/v2/user", headers=headers))
        if code == 200:
            j = _json_loads(body)
            sub = j.get("subscription") or {}
            plexpass = bool(sub.get("active") or j.get("hasPlexPass"))
            plan = sub.get("plan") or plan
            status = sub.get("status") or status

    out: dict[str, Any] = {}
    if plexpass is not None:
        out["plexpass"] = bool(plexpass)
        out["subscription"] = {"plan": plan, "status": status}

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out

@_persistent_userinfo("mdblist")
def mdblist_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("mdblist", cfg)
    bust_ts = _consume_bust("mdblist")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    md = (cfg.get("mdblist") or cfg.get("MDBLIST") or {}) or {}
    if not _provider_auth().is_configured("mdblist", md):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    code, body = _authenticated_account("mdblist", cfg, "https://api.mdblist.com/user")

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}

        def _to_int(v: Any, default: int | None = 0) -> int | None:
            try:
                value = int(v)
                return value if value >= 0 and not isinstance(v, bool) else default
            except Exception:
                return default

        limits = {"api_requests": _to_int(j.get("api_requests")), "api_requests_count": _to_int(j.get("api_requests_count"))}
        patron_status = j.get("patron_status") or None
        is_supporter = bool(j.get("is_supporter"))
        vip = is_supporter or (str(patron_status).lower() in ("active_patron", "patron", "supporter"))

        out = {
            "vip": vip,
            "vip_type": "patron" if vip else None,
            "patron_status": patron_status,
            "username": j.get("username"),
            "user_id": j.get("user_id"),
            "plan": str(j.get("plan") or ("supporter" if vip else "free")).strip(),
            "daily_limit": _to_int(j.get("rate_limit"), None),
            "daily_remaining": _to_int(j.get("rate_limit_remaining"), None),
            "daily_resets_at": _to_int(j.get("rate_limit_reset"), None),
            "daily_seen_at": now,
            "limits": limits,
        }

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out

@_persistent_userinfo("scrob")
def scrob_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("scrob", cfg)
    bust_ts = _consume_bust("scrob")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts):
        return dict(cached[1])

    from providers.auth import _auth_SCROB as scrob

    s = (cfg.get("scrob") or cfg.get("SCROB") or {}) or {}
    if not scrob.is_configured(s):
        return {}

    hint = cfg.get("_cw_probe") if isinstance(cfg.get("_cw_probe"), Mapping) else {}
    inst = normalize_instance_id((hint or {}).get("instance"))

    out: dict[str, Any] = {}
    try:
        client = scrob.client_from_block(s)
        client.access_token = scrob.access_token_for(cfg, instance_id=inst, session=client.session)
        path = scrob.PROFILE_PATH if scrob.uses_api_key(s) else scrob.ME_PATH
        payload = _account_fetch("scrob", cfg, lambda: client.request_json("GET", path))
        if isinstance(payload, Mapping):
            username = str(payload.get("display_name") or payload.get("username") or "").strip()
            if username:
                out["username"] = username
            email = str(payload.get("email") or "").strip()
            if email:
                out["email"] = email
    except Exception:
        return {}

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, dict(out))
    return dict(out)


@_persistent_userinfo("myanimelist")
def myanimelist_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("myanimelist", cfg)
    bust_ts = _consume_bust("myanimelist")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    from providers.auth import _auth_MYANIMELIST as myanimelist

    pp = (cfg.get("myanimelist") or cfg.get("MYANIMELIST") or {}) or {}
    if not myanimelist.is_configured(pp):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    code, body = _authenticated_account("myanimelist", cfg, myanimelist.ME_URL)

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        if isinstance(j, dict):
            if myanimelist.valid_account(j):
                out = myanimelist.account_info(j)

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out


@_persistent_userinfo("wetrakr")
def wetrakr_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("wetrakr", cfg)
    bust_ts = _consume_bust("wetrakr")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    from providers.auth import _auth_WETRAKR as wetrakr

    pp = (cfg.get("wetrakr") or cfg.get("WETRAKR") or {}) or {}
    if not wetrakr.is_configured(pp):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    code, body = _authenticated_account("wetrakr", cfg, wetrakr.ME_URL)

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        if isinstance(j, dict):
            if j.get("id"):
                out = wetrakr.account_info(j)
                out.update(wetrakr.latest_quota(pp))

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out


@_persistent_userinfo("punchplay")
def punchplay_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("punchplay", cfg)
    bust_ts = _consume_bust("punchplay")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    from providers.auth import _auth_PUNCHPLAY as punchplay

    pp = (cfg.get("punchplay") or cfg.get("PUNCHPLAY") or {}) or {}
    if not punchplay.is_configured(pp):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    code, body = _authenticated_account("punchplay", cfg, punchplay.ME_URL)

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        if isinstance(j, dict):
            prof = j.get("profile") if isinstance(j.get("profile"), Mapping) else {}
            scopes = j.get("scopes")
            out = {
                "username": j.get("username") or (prof or {}).get("displayName") or j.get("name"),
                "user_id": j.get("id"),
                "avatar": (prof or {}).get("avatarUrl"),
                "scopes": list(scopes) if isinstance(scopes, (list, tuple)) else [],
            }

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out


def _movieparadise_quota(cfg: Mapping[str, Any] | None) -> dict[str, Any]:
    from cw_platform import movieparadise_http as mp_http

    view: Mapping[str, Any] = cfg if isinstance(cfg, Mapping) else {}
    block = view.get("movieparadise")
    if not isinstance(block, Mapping) or not str(block.get("access_token") or "").strip():
        return {}
    hint = view.get("_cw_probe")
    instance = hint.get("instance") if isinstance(hint, Mapping) else None
    return mp_http.status_fields(mp_http.account_key(block, normalize_instance_id(instance)))


@_persistent_userinfo("movieparadise")
def movieparadise_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("movieparadise", cfg)
    bust_ts = _consume_bust("movieparadise")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    from providers.auth import _auth_MOVIEPARADISE as movieparadise

    mp = (cfg.get("movieparadise") or cfg.get("MOVIEPARADISE") or {}) or {}
    if not movieparadise.is_configured(mp) or movieparadise.needs_reconnect(mp):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    code, body = _authenticated_account("movieparadise", cfg, movieparadise.ME_URL)

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        if isinstance(j, dict):
            cred = j.get("credential") if isinstance(j.get("credential"), Mapping) else {}
            scopes = (cred or {}).get("scopes")
            out = {
                "username": j.get("username"),
                "user_id": j.get("id"),
                "scopes": list(scopes) if isinstance(scopes, (list, tuple)) else [],
            }
            caps_code, caps_body = _authenticated_account("movieparadise", cfg, movieparadise.CAPABILITIES_URL, shared=False)
            caps = _json_loads(caps_body) if caps_code == 200 else None
            limits = caps.get("limits") if isinstance(caps, dict) and isinstance(caps.get("limits"), Mapping) else {}
            if limits:
                from cw_platform import movieparadise_http as mp_http

                hint = cfg.get("_cw_probe")
                instance = hint.get("instance") if isinstance(hint, Mapping) else None
                mp_http.record_capabilities(mp_http.account_key(mp, normalize_instance_id(instance)), caps)
            tier = str((limits or {}).get("tier") or "").strip().lower()
            if tier:
                out["plan"] = tier
                out["vip"] = tier == "premium"

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out


@_persistent_userinfo("bingebase")
def bingebase_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("bingebase", cfg)
    bust_ts = _consume_bust("bingebase")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    from providers.auth import _auth_BINGEBASE as bingebase

    bb = (cfg.get("bingebase") or cfg.get("BINGEBASE") or {}) or {}
    if not bingebase.is_configured(bb) or bingebase.needs_reconnect(bb):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    code, body = _authenticated_account("bingebase", cfg, bingebase.ME_URL)

    out: dict[str, Any] = {}
    if code == 200:
        fields = bingebase.identity_fields(_json_loads(body) or {})
        out = {key_: fields[key_] for key_ in ("username", "user_id", "scopes", "plan") if key_ in fields}
        if out.get("plan"):
            out["vip"] = out["plan"] == "pro"
    elif _bingebase_limited(code):
        out = {key_: str(bb.get(key_) or "") for key_ in ("username", "user_id") if str(bb.get(key_) or "").strip()}

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out


def _bingebase_limited(code: int) -> bool:
    if code == 429:
        return True
    err = _last_http_error()
    return code == 0 and err.startswith("bingebase_") and err.endswith("_limit")


def _bingebase_quota(cfg: Mapping[str, Any] | None) -> dict[str, Any]:
    from cw_platform import bingebase_http as bb_http

    view: Mapping[str, Any] = cfg if isinstance(cfg, Mapping) else {}
    block = view.get("bingebase")
    if not isinstance(block, Mapping) or not str(block.get("access_token") or "").strip():
        return {}
    hint = view.get("_cw_probe")
    instance = hint.get("instance") if isinstance(hint, Mapping) else None
    return bb_http.status_fields(bb_http.account_key(block, normalize_instance_id(instance)))


@_persistent_userinfo("flicklist")
def flicklist_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("flicklist", cfg)
    bust_ts = _consume_bust("flicklist")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    from providers.auth import _auth_FLICKLIST as flicklist

    fl = (cfg.get("flicklist") or cfg.get("FLICKLIST") or {}) or {}
    if not isinstance(fl, Mapping) or not flicklist.is_configured(fl):
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    out: dict[str, Any] = {}
    for source_key, out_key in (("username", "username"), ("user_id", "user_id"), ("display_name", "display_name"), ("avatar_url", "avatar")):
        value = str(fl.get(source_key) or "").strip()
        if value:
            out[out_key] = value
    out["api_key_configured"] = bool(str(fl.get("api_key") or "").strip())
    out["session_configured"] = bool(str(fl.get("access_token") or fl.get("token") or "").strip())

    if not out.get("user_id"):
        try:
            code, body = _authenticated_account("flicklist", cfg, flicklist.ME_URL)
            if code == 200:
                j = _json_loads(body) or {}
                user = j.get("user") if isinstance(j.get("user"), Mapping) else j
                if isinstance(user, Mapping):
                    out["username"] = user.get("username") or out.get("username")
                    out["user_id"] = user.get("id") or out.get("user_id")
                    out["display_name"] = user.get("display_name") or out.get("display_name")
                    out["avatar"] = user.get("avatar_url") or out.get("avatar")
        except Exception:
            pass

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, dict(out))
    return out


def simkl_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("simkl", cfg)
    now = time.time()
    sk = cfg.get("simkl") or cfg.get("SIMKL") or {}
    tok = str(sk.get("access_token") or sk.get("token") or "").strip()
    j = account_settings_cached(account_cache_key(tok), float("inf"))
    if j is None:
        cached = _SIMKL_SETTINGS_CACHE.get(key)
        j = cached[2] if cached and cached[1] == 200 else {}
    code = 200 if j else 0

    out: dict[str, Any] = {}
    if code == 200:
        account = j.get("account") if isinstance(j, dict) else {}
        user = j.get("user") if isinstance(j, dict) else {}
        if isinstance(account, Mapping):
            account_type = str(account.get("type") or "").strip().lower()
            if account_type:
                out["account_type"] = account_type
                out["plan_type"] = account_type
                out["vip"] = account_type in ("pro", "vip")
                out["vip_type"] = account_type if account_type in ("pro", "vip") else None
            if account.get("id") is not None:
                out["account_id"] = account.get("id")
        if isinstance(user, Mapping):
            username = str(user.get("name") or "").strip()
            if username:
                out["username"] = username

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out

@_persistent_userinfo("trakt")
def trakt_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("trakt", cfg)
    bust_ts = _consume_bust("trakt")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    tr = (cfg.get("trakt") or cfg.get("TRAKT") or {}) or {}
    auth_tr = (cfg.get("auth") or {}).get("trakt") or (cfg.get("auth") or {}).get("TRAKT") or {}
    cid = str((tr.get("client_id") or auth_tr.get("client_id") or "")).strip()
    tok = str((auth_tr.get("access_token") or tr.get("access_token") or tr.get("token") or "")).strip()
    if not cid or not tok:
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    headers = {**_provider_headers('trakt'), "Authorization": f"Bearer {tok}", "trakt-api-key": cid, "trakt-api-version": "2"}
    code, body = _account_fetch("trakt", cfg, lambda: _trakt_paced(headers, lambda: _http_get("https://api.trakt.tv/users/settings", headers=headers)))

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        u = j.get("user") or {}

        vip = bool(u.get("vip") or u.get("vip_og") or u.get("vip_ep"))
        vip_type = "vip_og" if u.get("vip_og") else ("vip_ep" if u.get("vip_ep") else ("vip" if vip else ""))

        limits_raw = j.get("limits") or {}

        def _int_or_none(v: Any) -> int | None:
            try:
                return int(v)
            except Exception:
                return None

        limits_out: dict[str, Any] = {}
        for feature in ("watchlist", "collection"):
            limit = _int_or_none((limits_raw.get(feature) or {}).get("item_count"))
            if limit is not None:
                limits_out[feature] = {"item_count": limit}

        out = {"vip": vip, "vip_type": vip_type}
        username = str(u.get("username") or u.get("name") or "").strip()
        if username:
            out["username"] = username
        if limits_out:
            out["limits"] = limits_out

        last_err = _load_trakt_last_limit_error()
        if isinstance(last_err, dict) and last_err.get("feature") and last_err.get("ts"):
            out["last_limit_error"] = {"feature": str(last_err.get("feature")), "ts": str(last_err.get("ts"))}

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out

@_persistent_userinfo("emby")
def emby_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("emby", cfg)
    bust_ts = _consume_bust("emby")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    em = (cfg.get("emby") or cfg.get("EMBY") or {}) or {}
    server = str(em.get("server") or "").strip()
    token = str(em.get("access_token") or em.get("token") or em.get("api_key") or "").strip()
    if not server or not token:
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    url = f"{server.rstrip('/')}/System/Info"
    headers = {**_provider_headers('emby'), "X-Emby-Token": token}
    code, body = _account_fetch("emby", cfg, lambda: _http_get(url, headers=headers))

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        cand = [
            "HasEmbyPremiere",
            "HasPremium",
            "HasSupporterMembership",
            "HasSupporterKey",
            "HasValidSupporterKey",
            "IsMBSupporter",
            "IsPremiere",
            "Premiere",
            "SupportsPremium",
        ]

        def _truthy(v: Any) -> bool:
            if isinstance(v, bool):
                return v
            if isinstance(v, (int, float)):
                return v != 0
            if isinstance(v, str):
                return v.strip().lower() not in ("", "0", "false", "no", "none", "null")
            return False

        prem = any(_truthy(j.get(k)) for k in cand)
        if not prem:
            for k, v in j.items():
                if isinstance(k, str) and "supporter" in k.lower() and _truthy(v):
                    prem = True
                    break

        out = {"premiere": bool(prem)}

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out

@_persistent_userinfo("anilist")
def anilist_user_info(cfg: dict[str, Any], max_age_sec: int = USERINFO_TTL) -> dict[str, Any]:
    key = _probe_key("anilist", cfg)
    bust_ts = _consume_bust("anilist")
    now = time.time()
    cached = _USERINFO_CACHE.get(key)
    if cached and (now - cached[0]) < max_age_sec and (not bust_ts or cached[0] >= bust_ts) and isinstance(cached[1], dict):
        return cached[1]

    an = (cfg.get("anilist") or cfg.get("ANILIST") or {}) or {}
    auth_an = (cfg.get("auth") or {}).get("anilist") or (cfg.get("auth") or {}).get("ANILIST") or {}
    tok = str(
        an.get("access_token")
        or an.get("token")
        or (an.get("oauth") or {}).get("access_token")
        or (auth_an.get("access_token") if isinstance(auth_an, dict) else "")
        or (auth_an.get("token") if isinstance(auth_an, dict) else "")
        or ((auth_an.get("oauth") or {}).get("access_token") if isinstance(auth_an, dict) else "")
        or ""
    ).strip()

    if not tok:
        with _CACHE_LOCK:
            _USERINFO_CACHE[key] = (now, {})
        return {}

    headers = {**_provider_headers('anilist'), "Authorization": f"Bearer {tok}"}
    code, body = _account_fetch("anilist", cfg, lambda: _http_post(
        "https://graphql.anilist.co",
        headers={**headers, "Content-Type": "application/json"},
        data=json.dumps({"query": "query { Viewer { id name } }"}).encode("utf-8"),
        timeout=HTTP_TIMEOUT,
    ))

    out: dict[str, Any] = {}
    if code == 200:
        j = _json_loads(body) or {}
        data = j.get("data") if isinstance(j, dict) else None
        viewer = (data or {}).get("Viewer") if isinstance(data, dict) else None
        if isinstance(viewer, dict) and viewer.get("id"):
            out = {"user": {"id": viewer.get("id"), "name": viewer.get("name")}}

    with _CACHE_LOCK:
        _USERINFO_CACHE[key] = (now, out)
    return out

def _prov_configured(cfg: dict[str, Any], name: str, instance_id: Any = "default") -> bool:
    n = str(name or "").strip().upper()

    # CrossWatch local/virtual provider
    if n in ("CROSSWATCH", "CW"):
        inst = normalize_instance_id(instance_id)
        raw = cfg.get("crosswatch") if isinstance(cfg.get("crosswatch"), Mapping) else cfg.get("CrossWatch")
        if not isinstance(raw, Mapping):
            return False
        cw = get_provider_block(cfg, "crosswatch", inst) or cfg.get("crosswatch") or cfg.get("CrossWatch") or {}
        if cw.get("connected") is not True:
            return False
        enabled = cw.get("enabled")
        return bool(enabled) if isinstance(enabled, bool) else True

    ck = _cfg_key(n)
    inst = normalize_instance_id(instance_id)

    # TMDb legacy key
    if n == "TMDB" and ck == "tmdb_sync" and not isinstance(cfg.get("tmdb_sync"), Mapping):
        legacy_raw = cfg.get("tmdb")
        legacy = dict(legacy_raw) if isinstance(legacy_raw, Mapping) else {}
        if legacy:
            return bool(str(legacy.get("api_key") or "").strip() and str(legacy.get("session_id") or "").strip())

    if not ck:
        return False

    blk = _instance_block(cfg, ck, inst)

    if ck == "plex":
        return bool(str(blk.get("account_token") or "").strip())

    if ck == "trakt":
        return bool(str(blk.get("access_token") or blk.get("token") or "").strip() and str(blk.get("client_id") or "").strip())

    if ck == "simkl":
        return bool(str(blk.get("access_token") or "").strip() and str(blk.get("client_id") or "").strip())

    if ck == "kitsu":
        return _provider_auth().is_configured("kitsu", blk)
    if ck == "anilist":
        return bool(str(blk.get("access_token") or blk.get("token") or "").strip())

    if ck == "jellyfin":
        return bool(str(blk.get("server") or "").strip() and str(blk.get("access_token") or blk.get("token") or "").strip())

    if ck == "emby":
        return bool(str(blk.get("server") or "").strip() and str(blk.get("access_token") or blk.get("token") or blk.get("api_key") or "").strip())

    if ck == "kodi":
        if str(blk.get("server") or "").strip() and blk.get("connection_verified") is True:
            return True
        from providers.sync.kodi._addon_sync import addon_ready

        return addon_ready(cfg, inst)

    if ck == "mdblist":
        return _provider_auth().is_configured("mdblist", blk)

    if ck == "publicmetadb":
        return bool(str(blk.get("api_key") or blk.get("key") or "").strip())

    if ck == "nuvio":
        return _provider_auth().is_configured("nuvio", blk)

    if ck == "silo":
        return _provider_auth().is_configured("silo", blk)

    if ck == "tofa":
        return _provider_auth().is_configured("tofa", blk)

    if ck == "stremio":
        return _provider_auth().is_configured("stremio", blk)

    if ck == "floppy":
        return bool(str(blk.get("server_url") or blk.get("server") or "").strip() and str(blk.get("api_token") or blk.get("token") or "").strip())

    if ck == "myanimelist":
        return _provider_auth().is_configured("myanimelist", blk)
    if ck == "wetrakr":
        return _provider_auth().is_configured("wetrakr", blk)

    if ck == "punchplay":
        return bool(str(blk.get("access_token") or "").strip())

    if ck == "movieparadise":
        return _provider_auth().is_configured("movieparadise", blk)

    if ck == "bingebase":
        return _provider_auth().is_configured("bingebase", blk)

    if ck == "flicklist":
        return _provider_auth().is_configured("flicklist", blk)

    if ck == "scrob":
        return _provider_auth().is_configured("scrob", blk)

    if ck == "tmdb_sync":
        return bool(str(blk.get("api_key") or "").strip() and str(blk.get("session_id") or "").strip())

    if ck == "tautulli":
        return bool(str(blk.get("server_url") or "").strip() and str(blk.get("api_key") or "").strip())

    if ck == "fetcher":
        return bool(blk.get("browsers"))

    if ck == "tracearr":
        return bool(str(blk.get("server_url") or "").strip() and str(blk.get("api_key") or "").strip())

    if ck in REQUEST_SERVERS:
        return bool(str(blk.get("server_url") or "").strip() and str(blk.get("api_key") or "").strip())

    return False

def _pair_ready(cfg: dict[str, Any], pair: dict[str, Any]) -> bool:
    if not isinstance(pair, dict):
        return False
    if pair.get("enabled", True) is False:
        return False

    def _name(x: Any) -> str:
        if isinstance(x, str):
            return x
        if isinstance(x, dict):
            return x.get("provider") or x.get("name") or x.get("id") or x.get("type") or ""
        return ""

    a = _name(pair.get("source") or pair.get("a") or pair.get("src") or pair.get("from"))
    b = _name(pair.get("target") or pair.get("b") or pair.get("dst") or pair.get("to"))

    a_inst = normalize_instance_id(pair.get("source_instance") or pair.get("a_instance") or "default")
    b_inst = normalize_instance_id(pair.get("target_instance") or pair.get("b_instance") or "default")
    return bool(_prov_configured(cfg, a, a_inst) and _prov_configured(cfg, b, b_inst))

def _safe_probe_detail(
    fn: Callable[..., tuple[bool, str]],
    cfg: dict[str, Any],
    max_age_sec: int = 0,
) -> tuple[bool, str]:
    try:
        return fn(cfg, max_age_sec=max_age_sec)
    except Exception as e:
        return False, f"probe failed: {e}"

def _safe_userinfo(
    fn: Callable[..., dict[str, Any]],
    cfg: dict[str, Any],
    max_age_sec: int = 0,
) -> dict[str, Any]:
    try:
        return fn(cfg, max_age_sec=max_age_sec) or {}
    except Exception:
        return {}

# Connection status
def connected_status(cfg: dict[str, Any]) -> tuple[bool, bool, bool, bool, bool, bool, bool]:
    plex_ok, _ = _safe_probe_detail(_probe_plex_detail, cfg, max_age_sec=PROBE_TTL)
    simkl_ok, _ = _safe_probe_detail(_probe_simkl_detail, cfg, max_age_sec=PROBE_TTL)
    trakt_ok, _ = _safe_probe_detail(_probe_trakt_detail, cfg, max_age_sec=PROBE_TTL)
    jelly_ok, _ = _safe_probe_detail(_probe_jellyfin_detail, cfg, max_age_sec=PROBE_TTL)
    emby_ok, _ = _safe_probe_detail(_probe_emby_detail, cfg, max_age_sec=PROBE_TTL)
    mdbl_ok, _ = _safe_probe_detail(_probe_mdblist_detail, cfg, max_age_sec=PROBE_TTL)
    debug = bool((cfg.get("runtime") or {}).get("debug"))
    return plex_ok, simkl_ok, trakt_ok, jelly_ok, emby_ok, mdbl_ok, debug


# Mappings
DETAIL_PROBES: dict[str, Callable[..., tuple[bool, str]]] = {
    "CROSSWATCH": _probe_crosswatch_detail,
    "PLEX": _probe_plex_detail,
    "SIMKL": _probe_simkl_detail,
    "TRAKT": _probe_trakt_detail,
    "ANILIST": _probe_anilist_detail,
    "KITSU": _probe_kitsu_detail,
    "JELLYFIN": _probe_jellyfin_detail,
    "EMBY": _probe_emby_detail,
    "KODI": _probe_kodi_detail,
    "TMDB": _probe_tmdb_detail,
    "MDBLIST": _probe_mdblist_detail,
    "PUBLICMETADB": _probe_publicmetadb_detail,
    "TAUTULLI": _probe_tautulli_detail,
    "TRACEARR": _probe_tracearr_detail,
    "FETCHER": _probe_fetcher_detail,
    "NUVIO": _probe_nuvio_detail,
    "SILO": _probe_silo_detail,
    "TOFA": _probe_tofa_detail,
    "STREMIO": _probe_stremio_detail,
    "FLOPPY": _probe_floppy_detail,
    "MYANIMELIST": _probe_myanimelist_detail,
    "WETRAKR": _probe_wetrakr_detail,
    "PUNCHPLAY": _probe_punchplay_detail,
    "MOVIEPARADISE": _probe_movieparadise_detail,
    "BINGEBASE": _probe_bingebase_detail,
    "FLICKLIST": _probe_flicklist_detail,
    "SCROB": _probe_scrob_detail,
}
USERINFO_FNS: dict[str, Callable[..., dict[str, Any]]] = {
    "PLEX": plex_user_info,
    "SIMKL": simkl_user_info,
    "TRAKT": trakt_user_info,
    "ANILIST": anilist_user_info,
    "KITSU": kitsu_user_info,
    "EMBY": emby_user_info,
    "MDBLIST": mdblist_user_info,
    "MYANIMELIST": myanimelist_user_info,
    "WETRAKR": wetrakr_user_info,
    "PUNCHPLAY": punchplay_user_info,
    "MOVIEPARADISE": movieparadise_user_info,
    "BINGEBASE": bingebase_user_info,
    "FLICKLIST": flicklist_user_info,
    "SCROB": scrob_user_info,
}

# Registry API
def register_probes(app: FastAPI, load_config_fn: Callable[[], dict[str, Any]]) -> None:
    def _status_scope_profile(cfg: Mapping[str, Any], request: Request, requested: Any) -> str:
        try:
            from api.appAuthAPI import effective_request_profile_id

            return str(effective_request_profile_id(dict(cfg or {}), request, requested) or "").strip()
        except Exception:
            return ""

    @app.get("/api/status", tags=["Probes"])
    def api_status(request: Request, fresh: int = Query(0), user_profile: str = Query("")) -> JSONResponse:
        cfg0 = load_config_fn() or {}
        scoped_user = request_user(request)
        scope_profile = _status_scope_profile(cfg0, request, user_profile)
        managed_scope = bool(scope_profile) or bool(scoped_user and not scoped_user.get("is_admin"))
        now = time.time()
        scope_key = ""
        if managed_scope:
            scope_key = f"{scope_profile or ''}|{(scoped_user or {}).get('id') or (scoped_user or {}).get('username') or ''}"

        def _scoped_hit(at: float) -> Any:
            if not scope_key:
                return None
            entry = STATUS_SCOPE_CACHE.get(scope_key)
            if entry and (at - entry[0]) < STATUS_TTL:
                return entry[1]
            return None

        cached = STATUS_CACHE["data"]
        age = (now - STATUS_CACHE["ts"]) if cached else 1e9
        if not fresh:
            if not managed_scope and cached and age < STATUS_TTL:
                return JSONResponse(cached, headers={"Cache-Control": "no-store"})
            hit = _scoped_hit(now)
            if hit is not None:
                return JSONResponse(hit, headers={"Cache-Control": "no-store"})

        with STATUS_LOCK:
            now = time.time()
            cached = STATUS_CACHE["data"]
            age = (now - STATUS_CACHE["ts"]) if cached else 1e9
            if not fresh:
                if not managed_scope and cached and age < STATUS_TTL:
                    return JSONResponse(cached, headers={"Cache-Control": "no-store"})
                hit = _scoped_hit(now)
                if hit is not None:
                    return JSONResponse(hit, headers={"Cache-Control": "no-store"})

            cfg = cfg0 if managed_scope else (load_config_fn() or {})
            pairs = cfg.get("pairs") or []
            if scope_profile:
                pairs = filter_pairs_for_profile(cfg, scope_profile, [p for p in pairs if isinstance(p, dict)])
            elif managed_scope:
                pairs = filter_pairs_for_user(cfg, scoped_user, [p for p in pairs if isinstance(p, dict)])
            enabled_pairs = [p for p in pairs if isinstance(p, dict) and p.get("enabled", True) is not False]
            any_pair_ready = any(_pair_ready(cfg, p) for p in enabled_pairs)

            probe_age = 0 if fresh else PROBE_TTL
            user_age = USERINFO_TTL

            def _pair_targets() -> set[tuple[str, str]]:
                used: set[tuple[str, str]] = set()

                def _name(x: Any) -> str:
                    if isinstance(x, str):
                        return x
                    if isinstance(x, dict):
                        return x.get("provider") or x.get("name") or x.get("id") or x.get("type") or ""
                    return ""

                for p in enabled_pairs:
                    a = _name(p.get("source") or p.get("a") or p.get("src") or p.get("from")).upper().strip()
                    b = _name(p.get("target") or p.get("b") or p.get("dst") or p.get("to")).upper().strip()
                    if a in DETAIL_PROBES:
                        used.add((a, normalize_instance_id(p.get("source_instance") or "default")))
                    if b in DETAIL_PROBES:
                        used.add((b, normalize_instance_id(p.get("target_instance") or "default")))
                return used



            def _canon_probe_code(v: Any) -> str:
                s = str(v or "").upper().strip()
                if not s:
                    return ""
                if s in ("MDB", "MDB_LIST", "MDBLIST"):
                    return "MDBLIST"
                if s == "TMDB_SYNC":
                    return "TMDB"
                return s

            def _watcher_targets(cfg0: dict[str, Any]) -> set[tuple[str, str]]:
                out: set[tuple[str, str]] = set()
                sc = cfg0.get("scrobble") or {}
                w = (sc.get("watch") or {}) if isinstance(sc, dict) else {}
                routes = w.get("routes") if isinstance(w, dict) else None
                routes = routes if isinstance(routes, list) else []

                def _add(code: Any, inst: Any) -> None:
                    c = _canon_probe_code(code)
                    if c and c in DETAIL_PROBES:
                        out.add((c, normalize_instance_id(inst or "default")))

                any_enabled_route = any(isinstance(r, dict) and r.get("enabled", True) is not False and (r.get("provider") or r.get("sink")) for r in routes)
                if any_enabled_route:
                    for r in routes:
                        if not isinstance(r, dict) or r.get("enabled", True) is False:
                            continue
                        _add(r.get("provider"), r.get("provider_instance") or r.get("providerInstance") or r.get("source_instance") or "default")
                        _add(r.get("sink"), r.get("sink_instance") or r.get("sinkInstance") or r.get("target_instance") or "default")
                    return out

                # Legacy watcher: only count it as configured when sinks are set.
                provider = _canon_probe_code(w.get("provider")) if isinstance(w, dict) else ""
                sinks_raw = (w.get("sink") or "") if isinstance(w, dict) else ""
                sinks = [s.strip() for s in str(sinks_raw).split(",") if s.strip()]
                if not sinks:
                    return out

                _add(provider, "default")
                for s in sinks:
                    _add(s, "default")
                return out

            allowed_instances = (
                profile_instances_map(cfg, scope_profile)
                if scope_profile
                else (managed_profile_instances(cfg, scoped_user) if managed_scope else {})
            )

            def _scope_allows(prov: str, inst: Any) -> bool:
                if not managed_scope:
                    return True
                return normalize_instance_id(inst) in set(allowed_instances.get(prov) or [])

            pair_targets = _pair_targets()
            watcher_targets = _watcher_targets(cfg)

            # Only probe things that are actually visible/used: enabled sync pairs and configured watcher routes.
            targets: set[tuple[str, str]] = set()
            prov_sources: dict[str, set[str]] = {}
            used_instances: dict[str, set[str]] = {}

            for prov, inst in pair_targets:
                c = _canon_probe_code(prov)
                if not c or not _scope_allows(c, inst):
                    continue
                targets.add((c, inst))
                prov_sources.setdefault(c, set()).add("pair")
                used_instances.setdefault(c, set()).add(normalize_instance_id(inst))

            for prov, inst in watcher_targets:
                c = _canon_probe_code(prov)
                if not c or not _scope_allows(c, inst):
                    continue
                targets.add((c, inst))
                prov_sources.setdefault(c, set()).add("watcher")
                used_instances.setdefault(c, set()).add(normalize_instance_id(inst))

            configured_instances: dict[str, set[str]] = {}
            for prov in DETAIL_PROBES.keys():
                ck = _cfg_key(prov)
                insts = {
                    normalize_instance_id(inst)
                    for inst in list_instance_ids(cfg, ck)
                }
                if managed_scope:
                    insts &= set(allowed_instances.get(prov) or [])
                if managed_scope or prov in {"NUVIO", "SILO", "TOFA"}:
                    insts = {
                        inst
                        for inst in insts
                        if _prov_configured(cfg, prov, inst)
                    }
                else:
                    insts = {
                        inst
                        for inst in insts
                        if inst != "default" or _prov_configured(cfg, prov, inst)
                    }
                if insts:
                    configured_instances[prov] = insts

            def _probe_targets_for(prov: str) -> set[str]:
                insts = configured_instances.get(prov) or set()
                if not insts:
                    return set()
                if prov == "CROSSWATCH":
                    return set(insts)
                used = {
                    inst
                    for inst in (used_instances.get(prov) or set())
                    if inst in insts
                }
                if used:
                    return used
                ready = {inst for inst in insts if _prov_configured(cfg, prov, inst)}
                pool = ready or insts
                if "default" in pool:
                    return {"default"}
                return {sorted(pool, key=lambda x: (x != "default", x))[0]}

            for prov in DETAIL_PROBES.keys():
                for inst in _probe_targets_for(prov):
                    targets.add((prov, inst))

            active_providers = {p for p, _ in targets}

            debug = bool((cfg.get("runtime") or {}).get("debug"))

            jobs_by_key: dict[str, tuple[str, dict[str, Any], Callable[..., tuple[bool, str]]]] = {}
            refs: dict[tuple[str, str], str] = {}
            for prov, inst in sorted(targets):
                view = _cfg_view_for(cfg, prov, inst)
                pid = _cfg_key(prov)
                pkey = _probe_key(pid, view)
                refs[(prov, inst)] = pkey
                if pkey not in jobs_by_key:
                    jobs_by_key[pkey] = (prov, view, DETAIL_PROBES[prov])

            results_by_key: dict[str, tuple[bool, str]] = {}
            with ThreadPoolExecutor(max_workers=max(1, min(12, len(jobs_by_key)))) as ex:
                futs = {ex.submit(_safe_probe_detail, fn, view, probe_age): pkey for pkey, (prov, view, fn) in jobs_by_key.items()}
                for f in as_completed(futs):
                    pkey = futs[f]
                    try:
                        results_by_key[pkey] = f.result()
                    except Exception as e:
                        results_by_key[pkey] = (False, f"probe failed: {e}")

            # Per-provider aggregation
            per: dict[str, dict[str, tuple[bool, str, dict[str, Any]]]] = {}
            for (prov, inst), pkey in refs.items():
                ok, rsn = results_by_key.get(pkey, (False, ""))
                per.setdefault(prov, {})[inst] = (ok, rsn, jobs_by_key[pkey][1])

            def _rep_instance(prov: str) -> str:
                items = per.get(prov) or {}
                used = {
                    inst
                    for inst in (used_instances.get(prov) or set())
                    if _prov_configured(cfg, prov, inst)
                }
                used_non_default = sorted([i for i in used if i != "default"])

                for inst in used_non_default:
                    if inst in items and items[inst][0]:
                        return inst

                if "default" in used and "default" in items and items["default"][0]:
                    return "default"

                if used_non_default:
                    return used_non_default[0]

                if "default" in used:
                    return "default"

                if "default" in items and items["default"][0]:
                    return "default"

                for inst, tup in items.items():
                    if tup[0]:
                        return inst

                probed = sorted(
                    [i for i in items if _prov_configured(cfg, prov, i)],
                    key=lambda x: (x != "default", x),
                )
                if probed:
                    return probed[0]

                if "default" in items:
                    return "default"

                for inst in items.keys():
                    return inst

                return "default"

            def _provider_tuple(prov: str) -> tuple[bool, str, dict[str, Any]]:
                items = per.get(prov) or {}
                if not items:
                    return False, "not configured", _cfg_view_for(cfg, prov, "default")
                rep_inst = _rep_instance(prov)
                if rep_inst in items:
                    return items[rep_inst]
                if "default" in items:
                    return items["default"]
                inst = next(iter(items.keys()), "default")
                return items.get(inst) or (False, "not configured", _cfg_view_for(cfg, prov, inst))

            plex_ok, plex_reason, cfg_plex = _provider_tuple("PLEX")
            simkl_ok, simkl_reason, cfg_simkl = _provider_tuple("SIMKL")
            trakt_ok, trakt_reason, cfg_trakt = _provider_tuple("TRAKT")
            jelly_ok, jelly_reason, cfg_jelly = _provider_tuple("JELLYFIN")
            emby_ok, emby_reason, cfg_emby = _provider_tuple("EMBY")
            kodi_ok, kodi_reason, cfg_kodi = _provider_tuple("KODI")
            tmdb_ok, tmdb_reason, cfg_tmdb = _provider_tuple("TMDB")
            crosswatch_ok, crosswatch_reason, _ = _provider_tuple("CROSSWATCH")
            mdbl_ok, mdbl_reason, cfg_mdbl = _provider_tuple("MDBLIST")
            publicmetadb_ok, publicmetadb_reason, cfg_publicmetadb = _provider_tuple("PUBLICMETADB")
            nuvio_ok, nuvio_reason, cfg_nuvio = _provider_tuple("NUVIO")
            silo_ok, silo_reason, cfg_silo = _provider_tuple("SILO")
            tofa_ok, tofa_reason, cfg_tofa = _provider_tuple("TOFA")
            stremio_ok, stremio_reason, cfg_stremio = _provider_tuple("STREMIO")
            floppy_ok, floppy_reason, cfg_floppy = _provider_tuple("FLOPPY")
            myanimelist_ok, myanimelist_reason, cfg_myanimelist = _provider_tuple("MYANIMELIST")
            wetrakr_ok, wetrakr_reason, cfg_wetrakr = _provider_tuple("WETRAKR")
            punchplay_ok, punchplay_reason, cfg_punchplay = _provider_tuple("PUNCHPLAY")
            movieparadise_ok, movieparadise_reason, cfg_movieparadise = _provider_tuple("MOVIEPARADISE")
            bingebase_ok, bingebase_reason, cfg_bingebase = _provider_tuple("BINGEBASE")
            flicklist_ok, flicklist_reason, cfg_flicklist = _provider_tuple("FLICKLIST")
            scrob_ok, scrob_reason, cfg_scrob = _provider_tuple("SCROB")
            taut_ok, taut_reason, cfg_taut = _provider_tuple("TAUTULLI")
            tracearr_ok, tracearr_reason, cfg_tracearr = _provider_tuple("TRACEARR")
            fetcher_ok, fetcher_reason, _ = _provider_tuple("FETCHER")
            anilist_ok, anilist_reason, cfg_anilist = _provider_tuple("ANILIST")
            kitsu_ok, kitsu_reason, cfg_kitsu = _provider_tuple("KITSU")

            userinfo_jobs: dict[str, tuple[Callable[..., dict[str, Any]], dict[str, Any]]] = {}
            if plex_ok:
                userinfo_jobs["PLEX"] = (plex_user_info, cfg_plex)
            if simkl_ok:
                userinfo_jobs["SIMKL"] = (simkl_user_info, cfg_simkl)
            if trakt_ok:
                userinfo_jobs["TRAKT"] = (trakt_user_info, cfg_trakt)
            if kitsu_ok:
                userinfo_jobs["KITSU"] = (kitsu_user_info, cfg_kitsu)
            if anilist_ok:
                userinfo_jobs["ANILIST"] = (anilist_user_info, cfg_anilist)
            if emby_ok:
                userinfo_jobs["EMBY"] = (emby_user_info, cfg_emby)
            if mdbl_ok:
                userinfo_jobs["MDBLIST"] = (mdblist_user_info, cfg_mdbl)
            if myanimelist_ok:
                userinfo_jobs["MYANIMELIST"] = (myanimelist_user_info, cfg_myanimelist)
            if wetrakr_ok:
                userinfo_jobs["WETRAKR"] = (wetrakr_user_info, cfg_wetrakr)
            if punchplay_ok:
                userinfo_jobs["PUNCHPLAY"] = (punchplay_user_info, cfg_punchplay)
            if movieparadise_ok:
                userinfo_jobs["MOVIEPARADISE"] = (movieparadise_user_info, cfg_movieparadise)
            if bingebase_ok:
                userinfo_jobs["BINGEBASE"] = (bingebase_user_info, cfg_bingebase)
            if flicklist_ok:
                userinfo_jobs["FLICKLIST"] = (flicklist_user_info, cfg_flicklist)
            if scrob_ok:
                userinfo_jobs["SCROB"] = (scrob_user_info, cfg_scrob)

            userinfo: dict[str, dict[str, Any]] = {}
            if userinfo_jobs:
                with ThreadPoolExecutor(max_workers=max(1, min(5, len(userinfo_jobs)))) as ex:
                    futs = {
                        ex.submit(_safe_userinfo, fn, view, user_age): prov
                        for prov, (fn, view) in userinfo_jobs.items()
                    }
                    for f in as_completed(futs):
                        prov = futs[f]
                        try:
                            userinfo[prov] = f.result() or {}
                        except Exception:
                            userinfo[prov] = {}

            info_plex = userinfo.get("PLEX", {})
            info_simkl = userinfo.get("SIMKL", {})
            info_trakt = userinfo.get("TRAKT", {})
            info_anilist = userinfo.get("ANILIST", {})
            info_kitsu = userinfo.get("KITSU", {})
            info_emby = userinfo.get("EMBY", {})
            info_mdbl = userinfo.get("MDBLIST", {})
            info_bingebase = userinfo.get("BINGEBASE", {})
            info_flicklist = userinfo.get("FLICKLIST", {})
            info_movieparadise = userinfo.get("MOVIEPARADISE", {})

            trakt_block: dict[str, Any] = {"connected": trakt_ok}
            if not trakt_ok:
                trakt_block["reason"] = trakt_reason
            if info_trakt:
                trakt_block["vip"] = bool(info_trakt.get("vip"))
                trakt_block["vip_type"] = info_trakt.get("vip_type")
                if info_trakt.get("username"):
                    trakt_block["username"] = info_trakt.get("username")

                limits_info = info_trakt.get("limits") or {}
                if isinstance(limits_info, dict) and limits_info:
                    watchlist = limits_info.get("watchlist") or {}
                    collection = limits_info.get("collection") or {}
                    if watchlist or collection:
                        trakt_block["limits"] = {}
                        if watchlist:
                            trakt_block["limits"]["watchlist"] = {"item_count": int((watchlist.get("item_count") or 0)), "used": int((watchlist.get("used") or 0))}
                        if collection:
                            trakt_block["limits"]["collection"] = {"item_count": int((collection.get("item_count") or 0)), "used": int((collection.get("used") or 0))}

                last_err = info_trakt.get("last_limit_error")
                if isinstance(last_err, dict) and last_err.get("feature") and last_err.get("ts"):
                    trakt_block["last_limit_error"] = {"feature": str(last_err.get("feature")), "ts": str(last_err.get("ts"))}

            providers_out: dict[str, Any] = {}

            def _instances_payload(prov: str) -> tuple[dict[str, Any], dict[str, Any]]:
                items = per.get(prov) or {}
                inst_ids = sorted(
                    set(configured_instances.get(prov) or set()) | set(items.keys()),
                    key=lambda x: (x != "default", x),
                )
                used = used_instances.get(prov) or set()
                inst_map: dict[str, Any] = {}
                ok_count = 0
                probed_count = 0
                for inst in inst_ids:
                    payload: dict[str, Any] = {"configured": bool(_prov_configured(cfg, prov, inst)), "probed": False}
                    if inst in items:
                        ok, rsn, _ = items.get(inst) or (False, "", {})
                        payload["connected"] = bool(ok)
                        payload["probed"] = True
                        probed_count += 1
                        if ok:
                            ok_count += 1
                        elif rsn:
                            payload["reason"] = rsn
                    if inst in used:
                        payload["used"] = True
                    inst_map[inst] = payload
                rep_inst = _rep_instance(prov)
                if rep_inst not in inst_map and inst_ids:
                    rep_inst = inst_ids[0]
                summary: dict[str, Any] = {
                    "ok": int(ok_count),
                    "probed": int(probed_count),
                    "total": int(len(inst_ids)),
                    "rep": rep_inst,
                    "used": sorted(used, key=lambda x: (x != "default", x)),
                }
                return inst_map, summary
            if "PLEX" in active_providers:
                inst_map, inst_sum = _instances_payload("PLEX")
                providers_out["PLEX"] = {
                    "connected": plex_ok,
                    **({} if plex_ok else {"reason": plex_reason}),
                    **({} if not info_plex else {"plexpass": bool(info_plex.get("plexpass")), "subscription": info_plex.get("subscription") or {}}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "CROSSWATCH" in active_providers:
                inst_map, inst_sum = _instances_payload("CROSSWATCH")
                providers_out["CROSSWATCH"] = {
                    "connected": crosswatch_ok,
                    **({} if crosswatch_ok else {"reason": crosswatch_reason}),
                    "vip": True,
                    "vip_type": "crown",
                    "vip_text": "You've earned it",
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "SIMKL" in active_providers:
                inst_map, inst_sum = _instances_payload("SIMKL")
                providers_out["SIMKL"] = {
                    "connected": simkl_ok,
                    **({} if simkl_ok else {"reason": simkl_reason}),
                    **(
                        {}
                        if not info_simkl
                        else {
                            "vip": bool(info_simkl.get("vip")),
                            "vip_type": info_simkl.get("vip_type"),
                            "account_type": info_simkl.get("account_type"),
                            "plan_type": info_simkl.get("plan_type"),
                            **({"account_id": info_simkl.get("account_id")} if info_simkl.get("account_id") is not None else {}),
                            **({"username": info_simkl.get("username")} if info_simkl.get("username") else {}),
                        }
                    ),
                    **latest_quota(quota_account_key((cfg_simkl or {}).get("simkl") or {})),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "ANILIST" in active_providers:
                inst_map, inst_sum = _instances_payload("ANILIST")
                providers_out["ANILIST"] = {
                    "connected": anilist_ok,
                    **({} if anilist_ok else {"reason": anilist_reason}),
                    **({} if not info_anilist else {"user": (info_anilist.get("user") or {})}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "KITSU" in active_providers:
                inst_map, inst_sum = _instances_payload("KITSU")
                providers_out["KITSU"] = {
                    "connected": kitsu_ok,
                    **({} if kitsu_ok else {"reason": kitsu_reason}),
                    **({} if not info_kitsu else {"user": (info_kitsu.get("user") or {})}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "TRAKT" in active_providers:
                inst_map, inst_sum = _instances_payload("TRAKT")
                providers_out["TRAKT"] = {
                    **trakt_block,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "JELLYFIN" in active_providers:
                inst_map, inst_sum = _instances_payload("JELLYFIN")
                providers_out["JELLYFIN"] = {
                    "connected": jelly_ok,
                    **({} if jelly_ok else {"reason": jelly_reason}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "EMBY" in active_providers:
                inst_map, inst_sum = _instances_payload("EMBY")
                providers_out["EMBY"] = {
                    "connected": emby_ok,
                    **({} if emby_ok else {"reason": emby_reason}),
                    **({} if not info_emby else {"premiere": bool(info_emby.get("premiere"))}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "KODI" in active_providers:
                inst_map, inst_sum = _instances_payload("KODI")
                k_block = (cfg_kodi.get("kodi") or {}) if isinstance(cfg_kodi.get("kodi"), Mapping) else {}
                providers_out["KODI"] = {
                    "connected": kodi_ok,
                    **({} if kodi_ok else {"reason": kodi_reason}),
                    **({"kodi_version": k_block.get("kodi_version")} if k_block.get("kodi_version") else {}),
                    **({"jsonrpc_version": k_block.get("jsonrpc_version")} if k_block.get("jsonrpc_version") else {}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "TMDB" in active_providers:
                inst_map, inst_sum = _instances_payload("TMDB")
                providers_out["TMDB"] = {
                    "connected": tmdb_ok,
                    **({} if tmdb_ok else {"reason": tmdb_reason}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "TAUTULLI" in active_providers:
                inst_map, inst_sum = _instances_payload("TAUTULLI")
                providers_out["TAUTULLI"] = {
                    "connected": taut_ok,
                    **({} if taut_ok else {"reason": taut_reason}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "TRACEARR" in active_providers:
                inst_map, inst_sum = _instances_payload("TRACEARR")
                providers_out["TRACEARR"] = {
                    "connected": tracearr_ok,
                    **({} if tracearr_ok else {"reason": tracearr_reason}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "FETCHER" in active_providers:
                inst_map, inst_sum = _instances_payload("FETCHER")
                providers_out["FETCHER"] = {
                    "connected": fetcher_ok,
                    **({} if fetcher_ok else {"reason": fetcher_reason}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "MDBLIST" in active_providers:
                from providers.sync.mdblist import _auth as mdblist_auth

                inst_map, inst_sum = _instances_payload("MDBLIST")
                quota_mdbl = mdblist_auth.latest_quota((cfg_mdbl or {}).get("mdblist") or {})
                if info_mdbl.get("daily_remaining") is not None and quota_mdbl.get("daily_seen_at", 0) < (info_mdbl.get("daily_seen_at") or 0):
                    quota_mdbl = {}
                providers_out["MDBLIST"] = {
                    "connected": mdbl_ok,
                    **({} if mdbl_ok else {"reason": mdbl_reason}),
                    **info_mdbl,
                    **quota_mdbl,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "PUBLICMETADB" in active_providers:
                inst_map, inst_sum = _instances_payload("PUBLICMETADB")
                providers_out["PUBLICMETADB"] = {
                    "connected": publicmetadb_ok,
                    **({} if publicmetadb_ok else {"reason": publicmetadb_reason}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }
            if "NUVIO" in active_providers:
                inst_map, inst_sum = _instances_payload("NUVIO")
                n_block = (cfg_nuvio.get("nuvio") or {}) if isinstance(cfg_nuvio.get("nuvio"), Mapping) else {}
                n_profile_name = str(n_block.get("profile_name") or "").strip()
                n_profile_id = str(n_block.get("profile_id") or "").strip()
                providers_out["NUVIO"] = {
                    "connected": nuvio_ok,
                    **({} if nuvio_ok else {"reason": nuvio_reason}),
                    **({"profile_name": n_profile_name} if n_profile_name else {}),
                    **({"profile_id": n_profile_id} if n_profile_id else {}),
                    **({"nuvio_profile_name": n_profile_name} if n_profile_name else {}),
                    **({"nuvio_profile_id": n_profile_id} if n_profile_id else {}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "SILO" in active_providers:
                inst_map, inst_sum = _instances_payload("SILO")
                s_block = (cfg_silo.get("silo") or {}) if isinstance(cfg_silo.get("silo"), Mapping) else {}
                s_profile_name = str(s_block.get("profile_name") or "").strip()
                s_username = str(s_block.get("username") or "").strip()
                providers_out["SILO"] = {
                    "connected": silo_ok,
                    **({} if silo_ok else {"reason": silo_reason}),
                    "experimental": True,
                    **({"profile_name": s_profile_name} if s_profile_name else {}),
                    **({"username": s_username} if s_username else {}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "TOFA" in active_providers:
                inst_map, inst_sum = _instances_payload("TOFA")
                t_block = (cfg_tofa.get("tofa") or {}) if isinstance(cfg_tofa.get("tofa"), Mapping) else {}
                t_profile_name = str(t_block.get("profile_name") or "").strip()
                t_username = str(t_block.get("username") or "").strip()
                providers_out["TOFA"] = {
                    "connected": tofa_ok,
                    **({} if tofa_ok else {"reason": tofa_reason}),
                    "experimental": True,
                    **({"profile_name": t_profile_name} if t_profile_name else {}),
                    **({"username": t_username} if t_username else {}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "STREMIO" in active_providers:
                inst_map, inst_sum = _instances_payload("STREMIO")
                providers_out["STREMIO"] = {
                    "connected": stremio_ok,
                    **({} if stremio_ok else {"reason": stremio_reason}),
                    "experimental": True,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "FLOPPY" in active_providers:
                inst_map, inst_sum = _instances_payload("FLOPPY")
                f_block = (cfg_floppy.get("floppy") or {}) if isinstance(cfg_floppy.get("floppy"), Mapping) else {}
                providers_out["FLOPPY"] = {
                    "connected": floppy_ok,
                    **({} if floppy_ok else {"reason": floppy_reason}),
                    "experimental": True,
                    **({"server_url": f_block.get("server_url")} if f_block.get("server_url") else {}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "SCROB" in active_providers:
                inst_map, inst_sum = _instances_payload("SCROB")
                s_block = (cfg_scrob.get("scrob") or {}) if isinstance(cfg_scrob.get("scrob"), Mapping) else {}
                providers_out["SCROB"] = {
                    "connected": scrob_ok,
                    **({} if scrob_ok else {"reason": scrob_reason}),
                    **(
                        {"reauth_required": True, "notice": "Scrob 2FA session expired. Reads and scrobbling continue; enter a new code to resume writes."}
                        if s_block.get("reauth_required")
                        else {}
                    ),
                    "experimental": True,
                    **({"server_url": s_block.get("server_url")} if s_block.get("server_url") else {}),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "MYANIMELIST" in active_providers:
                inst_map, inst_sum = _instances_payload("MYANIMELIST")
                providers_out["MYANIMELIST"] = {
                    "connected": myanimelist_ok,
                    **({} if myanimelist_ok else {"reason": myanimelist_reason}),
                    **userinfo.get("MYANIMELIST", {}),
                    "experimental": True,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "WETRAKR" in active_providers:
                from providers.auth import _auth_WETRAKR as wetrakr_auth

                inst_map, inst_sum = _instances_payload("WETRAKR")
                providers_out["WETRAKR"] = {
                    "connected": wetrakr_ok,
                    **({} if wetrakr_ok else {"reason": wetrakr_reason}),
                    **userinfo.get("WETRAKR", {}),
                    "daily_quota_expired": False,
                    "daily_remaining": None,
                    "daily_limit": None,
                    "daily_resets_at": None,
                    "daily_resets_label": None,
                    **wetrakr_auth.latest_quota((cfg_wetrakr or {}).get("wetrakr") or {}),
                    "experimental": True,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "PUNCHPLAY" in active_providers:
                inst_map, inst_sum = _instances_payload("PUNCHPLAY")
                providers_out["PUNCHPLAY"] = {
                    "connected": punchplay_ok,
                    **({} if punchplay_ok else {"reason": punchplay_reason}),
                    "experimental": True,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "MOVIEPARADISE" in active_providers:
                inst_map, inst_sum = _instances_payload("MOVIEPARADISE")
                providers_out["MOVIEPARADISE"] = {
                    "connected": movieparadise_ok,
                    **({} if movieparadise_ok else {"reason": movieparadise_reason}),
                    **({"username": info_movieparadise.get("username")} if info_movieparadise.get("username") else {}),
                    **({"user_id": info_movieparadise.get("user_id")} if info_movieparadise.get("user_id") else {}),
                    **({"plan": info_movieparadise.get("plan"), "vip": bool(info_movieparadise.get("vip"))} if info_movieparadise.get("plan") else {}),
                    **_movieparadise_quota(cfg_movieparadise),
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "BINGEBASE" in active_providers:
                inst_map, inst_sum = _instances_payload("BINGEBASE")
                providers_out["BINGEBASE"] = {
                    "connected": bingebase_ok,
                    **({} if bingebase_ok else {"reason": bingebase_reason}),
                    **({"username": info_bingebase.get("username")} if info_bingebase.get("username") else {}),
                    **({"user_id": info_bingebase.get("user_id")} if info_bingebase.get("user_id") else {}),
                    **({"plan": info_bingebase.get("plan"), "vip": bool(info_bingebase.get("vip"))} if info_bingebase.get("plan") else {}),
                    **_bingebase_quota(cfg_bingebase),
                    "experimental": True,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            if "FLICKLIST" in active_providers:
                inst_map, inst_sum = _instances_payload("FLICKLIST")
                providers_out["FLICKLIST"] = {
                    "connected": flicklist_ok,
                    **({} if flicklist_ok else {"reason": flicklist_reason}),
                    **(
                        {}
                        if not info_flicklist
                        else {
                            **({"username": info_flicklist.get("username")} if info_flicklist.get("username") else {}),
                            **({"user_id": info_flicklist.get("user_id")} if info_flicklist.get("user_id") else {}),
                            **({"display_name": info_flicklist.get("display_name")} if info_flicklist.get("display_name") else {}),
                            "api_key_configured": bool(info_flicklist.get("api_key_configured")),
                            "session_configured": bool(info_flicklist.get("session_configured")),
                        }
                    ),
                    "experimental": True,
                    "instances": inst_map,
                    "instances_summary": inst_sum,
                    "rep_instance": inst_sum.get("rep"),
                }

            def _scope_for(prov: str) -> str:
                ss = prov_sources.get(prov) or set()
                if "pair" in ss:
                    return "pair"
                if "watcher" in ss:
                    return "watcher"
                return "pair"

            def _used_by_for(prov: str) -> list[str]:
                ss = prov_sources.get(prov) or set()
                out: list[str] = []
                if "pair" in ss:
                    out.append("pair")
                if "watcher" in ss:
                    out.append("watcher")
                return out

            def _usage_hint(prov: str) -> str:
                ss = prov_sources.get(prov) or set()
                if "pair" in ss and "watcher" in ss:
                    return "Used by: Sync + Watcher"
                if "watcher" in ss:
                    return "Used by: Watcher"
                if "pair" in ss:
                    return "Used by: Sync"
                return ""

            for k in list(providers_out.keys()):
                used_by = _used_by_for(k)
                providers_out[k]["scope"] = _scope_for(k)
                providers_out[k]["used_by"] = used_by
                providers_out[k]["used_in_pairs"] = "pair" in used_by
                providers_out[k]["used_in_watcher"] = "watcher" in used_by
                hint = _usage_hint(k)
                if hint:
                    providers_out[k]["usage_hint"] = hint

            data: dict[str, Any] = {
                "plex_connected": plex_ok,
                "simkl_connected": simkl_ok,
                "trakt_connected": trakt_ok,
                "anilist_connected": anilist_ok,
                "kitsu_connected": kitsu_ok,
                "jellyfin_connected": jelly_ok,
                "emby_connected": emby_ok,
                "kodi_connected": kodi_ok,
                "tmdb_connected": tmdb_ok,
                "crosswatch_connected": crosswatch_ok,
                "mdblist_connected": mdbl_ok,
                "publicmetadb_connected": publicmetadb_ok,
                "nuvio_connected": nuvio_ok,
                "silo_connected": silo_ok,
                "tofa_connected": tofa_ok,
                "stremio_connected": stremio_ok,
                "floppy_connected": floppy_ok,
                "myanimelist_connected": myanimelist_ok,
                "wetrakr_connected": wetrakr_ok,
                "punchplay_connected": punchplay_ok,
                "movieparadise_connected": movieparadise_ok,
                "bingebase_connected": bingebase_ok,
                "flicklist_connected": flicklist_ok,
                "scrob_connected": scrob_ok,
                "tautulli_connected": taut_ok,
                "tracearr_connected": tracearr_ok,
                "fetcher_connected": fetcher_ok,
                "debug": debug,
                "can_run": bool(any_pair_ready),
                "ts": int(now),
                "providers": providers_out,
            }

            if not managed_scope:
                STATUS_CACHE["ts"] = now
                STATUS_CACHE["data"] = data
            elif scope_key:
                STATUS_SCOPE_CACHE[scope_key] = (now, data)
            return JSONResponse(data, headers={"Cache-Control": "no-store"})

    @app.post("/api/debug/clear_probe_cache", tags=["Probes"])
    def clear_probe_cache() -> dict[str, Any]:
        with STATUS_LOCK:
            for k in list(PROBE_CACHE.keys()):
                PROBE_CACHE[k] = (0.0, False)
            with _CACHE_LOCK:
                PROBE_DETAIL_CACHE.clear()
                _USERINFO_CACHE.clear()
                _SIMKL_SETTINGS_CACHE.clear()
                _SECRET_CACHE_TAGS.clear()
                _BUST_SEEN.clear()
            STATUS_CACHE["ts"] = 0.0
            STATUS_CACHE["data"] = None
            STATUS_SCOPE_CACHE.clear()
        return {"ok": True}

    app.state.PROBE_CACHE = PROBE_CACHE
    app.state.PROBE_DETAIL_CACHE = PROBE_DETAIL_CACHE
    app.state.USERINFO_CACHE = _USERINFO_CACHE
