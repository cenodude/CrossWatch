# /providers/sync/_mod_PLEX.py
# CrossWatch - Plex Sync Module
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from ._path_matching import enrich_snapshot, path_presence

import hashlib
import json
import os
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, Iterable, Mapping
from urllib.parse import urlparse

from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.value_coercion import coerce_bool

from ._log import log as cw_log

def _health(status: str, ok: bool, latency_ms: int) -> None:
    cw_log("PLEX", "health", "info", "health", latency_ms=latency_ms, ok=ok, status=status)


def _dbg(event: str, **fields: Any) -> None:
    cw_log("PLEX", "module", "debug", event, **fields)


def _info(event: str, **fields: Any) -> None:
    cw_log("PLEX", "module", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("PLEX", "module", "warn", event, **fields)


def _error(event: str, **fields: Any) -> None:
    cw_log("PLEX", "module", "error", event, **fields)


def _log(msg: str) -> None:
    _dbg(msg)

__VERSION__ = "3.2"
_MANUAL_RATING_SCALE = {"step": 1}
os.environ.setdefault("CW_PLEX_UA", http_user_agent("Plex", override_env="CW_PLEX_UA"))
__all__ = ["get_manifest", "PLEXModule", "PLEXClient", "PLEXError", "PLEXAuthError", "PLEXNotFound", "OPS"]

try:
    from plexapi.myplex import MyPlexAccount
    from plexapi.server import PlexServer
except Exception as e:
    raise RuntimeError("plexapi is required for _mod_PLEX") from e

try:
    import requests
except Exception as e:
    raise RuntimeError("requests is required for _mod_PLEX") from e

from .plex._common import configure_plex_context
from .plex._common import (
    normalize as plex_normalize,
    key_of as plex_key_of,
    plex_headers,
    DISCOVER,
    stable_client_id,
    set_client_id,
)
from .plex._utils import _resolve_verify_from_cfg, fetch_shared_server_token, resolve_user_scope
from cw_platform.id_map import canonical_key as _canonical_key
from ._mod_common import (
    build_session,
    request_with_retries,
    parse_rate_limit,
    label_plex,
    make_snapshot_progress,
)

ctx = globals().get("ctx")

try:
    from .plex import _watchlist as feat_watchlist
except Exception as e:
    feat_watchlist = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_PLEX_DEBUG"):
        _warn("feature_import_failed", sync_feature="watchlist", error=str(e))

try:
    from .plex import _history as feat_history
except Exception as e:
    feat_history = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_PLEX_DEBUG"):
        _warn("feature_import_failed", sync_feature="history", error=str(e))

try:
    from .plex import _ratings as feat_ratings
except Exception as e:
    feat_ratings = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_PLEX_DEBUG"):
        _warn("feature_import_failed", sync_feature="ratings", error=str(e))

try:
    from .plex import _progress as feat_progress
except Exception as e:
    feat_progress = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_PLEX_DEBUG"):
        _warn("feature_import_failed", sync_feature="progress", error=str(e))

try:
    from .plex import _collection as feat_collection
except Exception as e:
    feat_collection = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_PLEX_DEBUG"):
        _warn("feature_import_failed", sync_feature="collection", error=str(e))

try:
    from .plex import _playlists as feat_playlists
except Exception as e:
    feat_playlists = None
    if os.environ.get("CW_DEBUG") or os.environ.get("CW_PLEX_DEBUG"):
        _warn("feature_import_failed", sync_feature="playlists", error=str(e))

_PLAYLIST_CAPABILITIES: dict[str, Any] = {
    "read": True,
    "create": True,
    "create_empty": True,
    "create_endpoint_types": ["playlist", "cloud_list", "label"],
    "create_privacy": {"values": ["private", "friends", "friends_of_friends", "plex", "public"],
                       "default": "private", "editable": True, "endpoint_types": ["cloud_list"]},
    "rename": True,
    "delete": True,
    "add": True,
    "remove": True,
    "reorder": True,
    "smart": True,
    "smart_writable": False,
    "media_types": ["movie", "show", "season", "episode"],
    "endpoint_types": ["playlist", "collection", "cloud_list", "label"],
    "ordered_endpoint_types": ["playlist", "cloud_list"],
    "unordered_endpoint_types": ["watchlist", "collection", "label"],
}

_PROGRESS_CAPABILITIES: dict[str, Any] = {
    "index_semantics": "present",
    "observed_deletes": True,
    "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
    "upsert": True,
    "remove": True,
    "requires_duration": True,
    "completion_policy": {
        "progress_write": {
            "mode": "server_configurable",
            "default_percent": 90,
            "setting": "Video played threshold",
        },
    },
}


class PLEXError(RuntimeError):
    pass


class PLEXAuthError(PLEXError):
    pass


class PLEXNotFound(PLEXError):
    pass


def _as_int(v: Any) -> int | None:
    try:
        if v is None or v is False or v is True:
            return None
        s = str(v).strip()
        if not s:
            return None
        return int(s)
    except Exception:
        return None


def _history_index_semantics(cfg: Mapping[str, Any]) -> str:
    try:
        plex = (cfg or {}).get("plex") or {}
        hist = plex.get("history") or {}
        return "present" if bool(hist.get("include_marked_watched", True)) else "delta"
    except Exception:
        return "present"


def _src_key(it: Any) -> str:
    try:
        k = str(_canonical_key(it) or "").strip()
    except Exception:
        k = ""
    if k and not k.startswith("unknown:"):
        return k
    try:
        return str(plex_key_of(it) or "").strip()
    except Exception:
        return k


def _key_of_attempt(it: Any) -> str:
    if isinstance(it, dict) and it.get("key"):
        return str(it.get("key"))
    return _src_key(it)


def _unresolved_key(u: Any) -> str:
    if isinstance(u, str):
        return u
    if isinstance(u, dict):
        if u.get("key"):
            return str(u.get("key"))
        inner = u.get("item")
        if isinstance(inner, dict):
            return _src_key(inner)
        return _src_key(u)
    return ""


def _split_keys(lst: Iterable[Mapping[str, Any]], unresolved: Any) -> tuple[list[str], list[str], list[str]]:
    attempted: list[str] = []
    seen: set[str] = set()
    for it in lst or []:
        k = _key_of_attempt(it)
        if k and k not in seen:
            attempted.append(k)
            seen.add(k)
    ukeys: set[str] = set()
    if isinstance(unresolved, list):
        for u in unresolved:
            k = _unresolved_key(u)
            if k:
                ukeys.add(k)
    confirmed = [k for k in attempted if k not in ukeys and not str(k).startswith("unknown:")]
    return attempted, sorted(ukeys), confirmed


def _queued_signatures(queue: Any) -> set[str]:
    if queue is None:
        return set()
    try:
        return queue.signatures()
    except (OSError, sqlite3.Error) as exc:
        _warn("cloud_queue_unreadable", error=type(exc).__name__)
        return set()


def _progress_skipped_keys(results: Any) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for row in results or []:
        if not isinstance(row, Mapping) or str(row.get("status") or "") != "skipped":
            continue
        key = str(row.get("key") or "").strip()
        if key and key not in seen:
            seen.add(key)
            out.append(key)
    return out


_PLEX_HISTORY_META_FIELDS = (
    "cloud_outcomes",
    "cloud_confirmed_keys",
    "deferred_keys",
    "skipped_keys",
    "accepted_keys",
    "presence_confirmed_keys",
    "live_confirmed_keys",
    "accepted_not_seen_live_keys",
    "date_confirmed_keys",
    "date_mismatch_keys",
    "reason_counts",
)


_ADAPTER_CACHE: dict[str, tuple[Any, float]] = {}
_ADAPTER_LOCK = threading.Lock()
_ADAPTER_MAX = 8
_ADAPTER_TTL = 300.0
_ADAPTER_CACHE_ENABLED = True  # in-code kill switch for the connected-adapter reuse


def _adapter_identity(cfg: Mapping[str, Any]) -> str:
    pl_raw = (cfg or {}).get("plex") if isinstance(cfg, Mapping) else None
    pl: Mapping[str, Any] = pl_raw if isinstance(pl_raw, Mapping) else {}
    pms_raw = pl.get("pms")
    pms: Mapping[str, Any] = pms_raw if isinstance(pms_raw, Mapping) else {}

    def _h(v: Any) -> str:
        s = str(v or "")
        return hashlib.sha256(s.encode("utf-8")).hexdigest()[:16] if s else ""

    def _stable(v: Any) -> str:
        try:
            return json.dumps(v, sort_keys=True, separators=(",", ":"), default=str)
        except Exception:
            return str(v or "")

    behavior = {
        "pair_scope": cfg.get("_cw_pair_scope"),
        "cloud_queue": cfg.get("_cw_cloud_queue"),
        "path_matching": cfg.get("_cw_path_matching"),
        "history_state_only": bool(cfg.get("_cw_history_state_only")),
        "provider_instance": cfg.get("_cw_provider_instance"),
        "readonly": cfg.get("_cw_readonly"),
        "planned_at": cfg.get("_cw_interactive_planned_at"),
        "fallback_GUID": pl.get("fallback_GUID") if "fallback_GUID" in pl else pl.get("fallback_guid"),
        "history": pl.get("history") if isinstance(pl.get("history"), Mapping) else {},
        "progress": pl.get("progress") if isinstance(pl.get("progress"), Mapping) else {},
        "ratings": pl.get("ratings") if isinstance(pl.get("ratings"), Mapping) else {},
        "scrobble": pl.get("scrobble") if isinstance(pl.get("scrobble"), Mapping) else {},
        "strict_id_matching": pl.get("strict_id_matching"),
        "timeout": pl.get("timeout"),
        "verify_ssl": _resolve_verify_from_cfg(cfg, "https://"),
        "max_retries": pl.get("max_retries"),
        "history_workers": pl.get("history_workers"),
        "rating_workers": pl.get("rating_workers"),
        "watchlist_allow_pms_fallback": pl.get("watchlist_allow_pms_fallback"),
        "watchlist_page_size": pl.get("watchlist_page_size"),
        "watchlist_query_limit": pl.get("watchlist_query_limit"),
        "watchlist_title_query": pl.get("watchlist_title_query"),
        "watchlist_use_metadata_match": pl.get("watchlist_use_metadata_match"),
        "watchlist_guid_priority": pl.get("watchlist_guid_priority"),
        "progress_clock_drift_seconds": pl.get("progress_clock_drift_seconds"),
        "progress_replay_enabled": pl.get("progress_replay_enabled"),
    }

    parts = [
        str(pl.get("baseurl") or pl.get("server_url") or pms.get("url") or pms.get("baseurl") or pms.get("server_url") or ""),
        str(pl.get("machine_id") or ""),
        str(pl.get("server_name") or pl.get("server") or ""),
        str(pl.get("username") or ""),
        str(pl.get("account_id") or ""),
        str(pl.get("client_id") or ""),
        _h(pl.get("account_token") or pl.get("token")),
        _h(pl.get("pms_token") or pms.get("token") or pms.get("x_plex_token")),
        _h(pl.get("home_pin")),
        _h(_stable(behavior)),
    ]
    return "|".join(parts)


def _plex_tv_client_id(cfg: Any) -> str:
    v = getattr(cfg, "client_id", None)
    if v:
        s = str(v).strip()
        if s:
            return s
    return stable_client_id()


def _plex_tv_session(token: str, client_id: str) -> requests.Session:
    s = requests.Session()
    s.trust_env = False
    s.headers.update(
        {
            "X-Plex-Token": token,
            "X-Plex-Client-Identifier": client_id,
            "X-Plex-Product": "CrossWatch",
            "X-Plex-Platform": "CrossWatch",
            "X-Plex-Version": app_version(),
            "User-Agent": http_user_agent("Plex", override_env="CW_PLEX_UA"),
            "Accept": "application/xml, application/json;q=0.9,*/*;q=0.8",
        }
    )
    return s


def _plex_tv_home_users(token: str, client_id: str, timeout: float = 10.0) -> list[dict[str, Any]]:
    s = _plex_tv_session(token, client_id)
    urls = ("https://plex.tv/api/v2/home/users", "https://plex.tv/api/home/users")
    last_err: Exception | None = None

    for url in urls:
        try:
            r = s.get(url, timeout=timeout)
            r.raise_for_status()
            ct = (r.headers.get("Content-Type") or "").lower()

            if "json" in ct:
                try:
                    data = r.json()
                    if isinstance(data, list):
                        return [u for u in data if isinstance(u, dict)]
                except Exception:
                    pass

            users: list[dict[str, Any]] = []
            root = ET.fromstring(r.text or "")
            for el in root.iter():
                if (el.tag or "").lower() == "user":
                    users.append(dict(el.attrib))
            if users:
                return users
        except Exception as e:
            last_err = e
            continue

    if last_err is not None:
        raise last_err
    return []


def _plex_tv_switch_user(
    token: str,
    client_id: str,
    user_id: int,
    pin: str | None,
    timeout: float = 10.0,
) -> str | None:
    s = _plex_tv_session(token, client_id)
    url = f"https://plex.tv/api/home/users/{int(user_id)}/switch"
    params: dict[str, Any] = {}
    if pin:
        params["pin"] = str(pin)
    r = s.post(url, params=params, timeout=timeout)
    r.raise_for_status()
    root = ET.fromstring(r.text or "")
    return root.attrib.get("authenticationToken") or None


def _plex_tv_resource_access_token(
    token: str,
    client_id: str,
    machine_id: str,
    timeout: float = 10.0,
) -> str | None:
    if not token or not machine_id:
        return None
    s = _plex_tv_session(token, client_id)
    r = s.get(
        "https://plex.tv/api/resources",
        params={"includeHttps": 1, "includeRelay": 1, "includeIPv6": 1},
        timeout=timeout,
    )
    r.raise_for_status()
    root = ET.fromstring(r.text or "")
    mid = str(machine_id).strip().lower()
    for el in list(root):
        if (el.tag or "").lower() != "device":
            continue
        attrs = el.attrib or {}
        cid = (attrs.get("clientIdentifier") or attrs.get("machineIdentifier") or "").strip().lower()
        if cid and cid == mid:
            return attrs.get("accessToken") or None
    return None


def _plex_tv_resource_for_connection(
    token: str,
    client_id: str,
    baseurl: str,
    timeout: float = 10.0,
) -> tuple[str | None, str | None]:
    if not token or not baseurl:
        return None, None

    try:
        u = urlparse(str(baseurl).strip(), scheme="")
        want_host = (u.hostname or "").strip().lower()
        want_port = int(u.port or 32400)
        want_scheme = (u.scheme or "").strip().lower()
    except Exception:
        return None, None

    s = _plex_tv_session(token, client_id)
    r = s.get(
        "https://plex.tv/api/resources",
        params={"includeHttps": 1, "includeRelay": 1, "includeIPv6": 1},
        timeout=timeout,
    )
    r.raise_for_status()
    root = ET.fromstring(r.text or "")

    best: tuple[int, str | None, str | None] = (-1, None, None)
    for dev in list(root):
        if (dev.tag or "").lower() != "device":
            continue
        attrs = dev.attrib or {}
        provides = (attrs.get("provides") or "").lower()
        if "server" not in provides:
            continue
        mid = (attrs.get("clientIdentifier") or attrs.get("machineIdentifier") or "").strip() or None
        atok = (attrs.get("accessToken") or "").strip() or None
        if not atok:
            continue

        score = -1
        for conn in dev.findall(".//Connection"):
            uri = (conn.attrib.get("uri") or "").strip()
            if not uri:
                continue
            try:
                cu = urlparse(uri, scheme="")
                host = (cu.hostname or "").strip().lower()
                port = int(cu.port or 32400)
                scheme = (cu.scheme or "").strip().lower()
            except Exception:
                continue
            if host != want_host or port != want_port:
                continue
            score = max(score, 100 if scheme == want_scheme else 80)

        if score > best[0]:
            best = (score, mid, atok)

    return best[1], best[2]


def _pick_home_user(
    home_users: list[dict[str, Any]],
    target: str | None,
    target_id: int | None,
) -> dict[str, Any] | None:
    if target_id is not None:
        tid = int(target_id)

        # Prefer Home user ids first (owner is usually id=1)
        for u in home_users:
            for k in ("id", "userId", "user_id"):
                uid = _as_int(u.get(k))
                if uid is not None and uid == tid:
                    return u

        # Fall back to Plex account ids
        for u in home_users:
            for k in ("accountId", "account_id"):
                uid = _as_int(u.get(k))
                if uid is not None and uid == tid:
                    return u

    if target:
        t = str(target).strip().lower()
        for u in home_users:
            for k in ("title", "username", "name", "email", "friendlyName"):
                v = u.get(k)
                if v and str(v).strip().lower() == t:
                    return u
    return None


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "PLEX",
        "label": "Plex",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": {"watchlist": True, "history": True, "ratings": True, "playlists": True, "progress": True, "collection": True},
        "requires": ["plexapi"],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "history": {
                "index_semantics": "present",
                "observed_deletes": True,
                "event_history": True,
                "rewatches": {"read": True, "write": False, "account_gate": False},
                "watch_dates": {"movies": False, "episodes": False},
                "state_read": True,
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
            },
            "watchlist": {"writes": "discover_first", "pms_fallback": True, "upsert": True, "remove": True},
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": False,
            },
            "progress": _PROGRESS_CAPABILITIES,
            "collection": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "read": True,
                "write": False,
                "upsert": False,
                "remove": False,
            },
            "playlists": _PLAYLIST_CAPABILITIES,
            "library_presence": {"features": ["history", "ratings", "progress"]},
        },
    }


def _same_pms_base(a: Any, b: Any) -> bool:
    return str(a or "").strip().rstrip("/") == str(b or "").strip().rstrip("/")


def _resolve_pms_binding(
    plex_cfg: Mapping[str, Any],
    pms: Mapping[str, Any],
    baseurl: Any,
) -> tuple[Any, Any]:
    pms_token = plex_cfg.get("pms_token") or pms.get("token") or pms.get("x_plex_token")
    machine_id = plex_cfg.get("machine_id")
    bound = plex_cfg.get("pms_token_server")
    if not (pms_token and bound and baseurl) or _same_pms_base(bound, baseurl):
        return pms_token, machine_id
    if not (plex_cfg.get("account_token") or plex_cfg.get("token")):
        _warn("pms_token_stale_kept", server_url=str(baseurl), bound_to=str(bound), reason="no_account_token")
        return pms_token, machine_id
    _warn("pms_token_stale", server_url=str(baseurl), bound_to=str(bound))
    return None, None


@dataclass
class PLEXConfig:
    token: str | None = None
    pms_token: str | None = None
    baseurl: str | None = None
    client_id: str | None = None
    server_name: str | None = None
    machine_id: str | None = None
    username: str | None = None
    account_id: int | None = None
    home_pin: str | None = None
    password: str | None = None
    timeout: float = 10.0
    max_retries: int = 3
    watchlist_allow_pms_fallback: bool = True
    watchlist_page_size: int = 100
    strict_id_matching: bool = False
    verify_ssl: bool = True


class PLEXClient:
    def __init__(self, cfg: PLEXConfig):
        self.cfg = cfg
        self.server: PlexServer | None = None
        self._account: MyPlexAccount | None = None
        self.session = build_session("PLEX", ctx, feature_label=label_plex)
        self.session.verify = cfg.verify_ssl

        # Token used for plex.tv and Discover/Metadata domains.
        # This is NOT always the same as the PMS resource token when switching Home users.
        self.cloud_token: str | None = None

        self.user_username: str | None = None
        self.user_account_id: int | None = None
        self.user_home_id: int | None = None
        self.token_username: str | None = None
        self.token_account_id: int | None = None

        self.selected_username: str | None = None
        self.selected_account_id: int | None = None

        self._pms_token: str | None = None
        self._pms_baseurl: str | None = None

        self._home_users_cache: list[dict[str, Any]] | None = None
        self._home_users_cache_ts: float = 0.0
        self._cloud_token_suppressed = False
        self._user_scope_kind: str | None = None
        self._token_stack: list[tuple[str | None, str | None, str | None, int | None, int | None, bool, str | None]] = []

    def _ensure_account(self) -> MyPlexAccount:
        if self._account is not None:
            return self._account
        if self.cfg.token:
            self._account = MyPlexAccount(token=self.cfg.token)
        elif self.cfg.username and self.cfg.password:
            self._account = MyPlexAccount(self.cfg.username, self.cfg.password)
        else:
            raise PLEXAuthError("Missing Plex account auth (account token or username/password)")
        _ = self._account.username
        return self._account

    def connect(self) -> PLEXClient:
        started = time.perf_counter()
        try:
            pms_token = (self.cfg.pms_token or "").strip() or None
            direct_pms = bool(self.cfg.baseurl and pms_token)
            account: MyPlexAccount | None = None
            cloud_token: str | None = None
            if direct_pms:
                cloud_token = (self.cfg.token or "").strip() or None
                if not cloud_token and self.cfg.username and self.cfg.password:
                    account = self._ensure_account()
                    cloud_token = str(account.authenticationToken or "").strip() or None
            else:
                account = self._ensure_account()
                cloud_token = (self.cfg.token or "").strip() or str(account.authenticationToken or "").strip() or None
            connection_token = pms_token or cloud_token
            if not connection_token:
                raise PLEXAuthError("Missing Plex auth (PMS token or account login)")
            self._pms_token = pms_token
            self.cloud_token = cloud_token

            cid = _plex_tv_client_id(self.cfg)
            self.session.headers.setdefault("X-Plex-Client-Identifier", cid)
            self.session.headers.setdefault("X-Plex-Product", "CrossWatch")
            self.session.headers.setdefault("X-Plex-Platform", "CrossWatch")
            self.session.headers.setdefault("X-Plex-Version", app_version())
            self.session.headers["User-Agent"] = http_user_agent("Plex", override_env="CW_PLEX_UA")
            self.session.headers.setdefault("Accept", "application/xml")
            self.session.headers["X-Plex-Token"] = connection_token

            if self.cfg.baseurl:
                # Shared users need a server-scoped resource token for PMS endpoints.
                mid = (self.cfg.machine_id or "").strip() or None
                if not pms_token and cloud_token:
                    try:
                        m2, t2 = _plex_tv_resource_for_connection(
                            cloud_token, cid, baseurl=str(self.cfg.baseurl).strip(), timeout=float(self.cfg.timeout)
                        )
                        if m2 and not mid:
                            mid = m2
                        if t2:
                            pms_token = t2
                            self._pms_token = t2
                            connection_token = t2
                            self.session.headers["X-Plex-Token"] = t2
                        if pms_token and mid:
                            self.cfg.machine_id = mid
                    except Exception:
                        pass

                try:
                    self.server = PlexServer(self.cfg.baseurl, connection_token, session=self.session, timeout=self.cfg.timeout)
                    self._pms_baseurl = str(getattr(self.server, "baseurl", None) or self.cfg.baseurl or "")
                    if self._pms_baseurl and (pms_token or cloud_token):
                        configure_plex_context(baseurl=str(self._pms_baseurl), token=str(pms_token or cloud_token), account_token=cloud_token, session=self.session)
                except Exception as e:
                    _warn("pms_connect_failed", baseurl=str(self.cfg.baseurl or ""), error=str(e), mode="account_only")
                    self._post_connect_user_scope(str(pms_token or cloud_token))
                    return self

                if not pms_token and cloud_token:
                    try:
                        if not mid:
                            mid = self._infer_machine_id(self.server)
                        if mid:
                            pms_token = _plex_tv_resource_access_token(cloud_token, cid, machine_id=mid, timeout=float(self.cfg.timeout))
                        if pms_token and mid:
                            self.cfg.machine_id = mid
                    except Exception:
                        pass

                if pms_token:
                    self._apply_pms_token(pms_token)
                    if self._pms_baseurl:
                        configure_plex_context(baseurl=str(self._pms_baseurl), token=str(pms_token), account_token=cloud_token, session=self.session)

                self._post_connect_user_scope(str(pms_token or cloud_token))
                _dbg(
                    "connect_done",
                    mode="direct_pms",
                    cloud_auth_deferred=bool(direct_pms and account is None),
                    elapsed_ms=int((time.perf_counter() - started) * 1000),
                )
                return self

            try:
                account = self._ensure_account()
                res, srv = self._pick_resource(account)
                res_tok = str(getattr(res, "accessToken", None) or "").strip() or None
                res_mid = str(getattr(res, "clientIdentifier", None) or "").strip() or None
                self.server = srv or res.connect(timeout=self.cfg.timeout)  # type: ignore[assignment]
                self.server._session = self.session  # type: ignore[attr-defined]
                self._pms_baseurl = str(getattr(self.server, "baseurl", None) or "")
                if res_mid and not (self.cfg.machine_id or "").strip():
                    self.cfg.machine_id = res_mid
                if res_tok:
                    pms_token = res_tok
                    self._apply_pms_token(pms_token)
                if self._pms_baseurl and (pms_token or cloud_token):
                    configure_plex_context(baseurl=str(self._pms_baseurl), token=str(pms_token or cloud_token), account_token=cloud_token, session=self.session)
            except Exception as e:
                _warn("pms_resource_connect_failed", error=str(e), mode="account_only")
                self._post_connect_user_scope(str(pms_token or cloud_token))
                return self

            self._post_connect_user_scope(str(pms_token or cloud_token))
            _dbg(
                "connect_done",
                mode="cloud_resource",
                cloud_auth_deferred=False,
                elapsed_ms=int((time.perf_counter() - started) * 1000),
            )
            return self

        except Exception as e:
            msg = str(e).lower()
            if "unauthorized" in msg or "401" in msg:
                raise PLEXAuthError("Plex authorization failed") from e
            raise PLEXError(f"Plex connect failed: {e}") from e

    def _pick_resource(self, acc: MyPlexAccount) -> tuple[Any, Any]:
        servers = [r for r in acc.resources() if "server" in (r.provides or "")]
        if self.cfg.machine_id:
            mid = self.cfg.machine_id.lower()
            for r in servers:
                if (r.clientIdentifier or "").lower() == mid:
                    return r, None
        if self.cfg.server_name:
            name = self.cfg.server_name.lower()
            for r in servers:
                if (r.name or "").lower() == name:
                    return r, None
        if not servers:
            raise PLEXNotFound("No Plex Media Server resource found")

        ordered = sorted(
            servers,
            key=lambda r: (not bool(getattr(r, "owned", False)), str(getattr(r, "name", "") or "")),
        )
        if len(ordered) == 1:
            return ordered[0], None

        for r in ordered:
            try:
                srv = r.connect(timeout=min(float(self.cfg.timeout), 5.0))
            except Exception:  # noqa: BLE001
                continue
            _info(
                "resource_probe_selected",
                server_name=str(getattr(r, "name", "") or ""),
                owned=bool(getattr(r, "owned", False)),
            )
            return r, srv

        _warn(
            "resource_probe_none_reachable",
            count=len(ordered),
            fallback=str(getattr(ordered[0], "name", "") or ""),
        )
        return ordered[0], None

    def _apply_pms_token(self, token: str) -> None:
        tok = str(token or "").strip()
        if not tok:
            return
        self._pms_token = tok
        try:
            self.session.headers["X-Plex-Token"] = tok
        except Exception:
            pass
        srv = self.server
        if srv:
            try:
                srv._token = tok  # type: ignore[attr-defined]
            except Exception:
                pass
            try:
                sess = getattr(srv, "_session", None) or self.session
                sess.headers["X-Plex-Token"] = tok
            except Exception:
                pass

    def _infer_machine_id(self, srv: PlexServer | None) -> str | None:
        if not srv:
            return None
        try:
            mid = str(getattr(srv, "machineIdentifier", None) or "").strip()
            if mid:
                return mid
        except Exception:
            pass
        try:
            rr = request_with_retries(self.session, "GET", srv.url("/identity"), timeout=float(self.cfg.timeout), max_retries=1)
            if rr.ok:
                root = ET.fromstring(rr.text or "")
                mid = str(root.attrib.get("machineIdentifier") or "").strip()
                return mid or None
        except Exception:
            return None
        return None

    def _post_connect_user_scope(self, token: str) -> None:
        srv = self.server
        try:
            token_uname, token_aid = resolve_user_scope(self._account, srv, token, None, None)
        except Exception:
            token_uname, token_aid = (None, None)

        cfg_uname = (self.cfg.username or "").strip() or None
        cfg_aid = self.cfg.account_id
        try:
            if cfg_aid is not None and not cfg_uname:
                sel_uname, sel_aid = (None, int(cfg_aid))
            else:
                sel_uname, sel_aid = resolve_user_scope(self._account, srv, token, cfg_uname, cfg_aid)
        except Exception:
            sel_uname, sel_aid = (cfg_uname, cfg_aid)

        self.token_username = token_uname
        self.token_account_id = token_aid
        self.selected_username = sel_uname
        self.selected_account_id = sel_aid

        self.user_username = token_uname
        self.user_account_id = token_aid

        def _same_user(aid1: int | None, uname1: str | None, aid2: int | None, uname2: str | None) -> bool:
            try:
                if aid1 is not None and aid2 is not None and int(aid1) == int(aid2):
                    return True
            except Exception:
                pass
            if uname1 and uname2 and str(uname1).strip().lower() == str(uname2).strip().lower():
                return True
            return False

        if srv and _same_user(token_aid, token_uname, sel_aid, sel_uname):
            self.user_username = sel_uname or token_uname
            self.user_account_id = sel_aid or token_aid
        elif srv and (sel_aid is not None or sel_uname):
            _info("user_scope_selected", token_user=f"{token_uname}@{token_aid}", selected=f"{sel_uname}@{sel_aid}")

    def can_home_switch(self) -> bool:
        return bool(self.home_users())

    def home_users(self, *, force: bool = False) -> list[dict[str, Any]]:
        token = self.cloud_token or self.cfg.token
        if not token:
            return []
        now = time.time()
        if not force and self._home_users_cache is not None and (now - self._home_users_cache_ts) < 30.0:
            return self._home_users_cache
        client_id = _plex_tv_client_id(self.cfg)
        try:
            users = _plex_tv_home_users(token, client_id, timeout=float(self.cfg.timeout))
        except Exception as e:
            _warn("home_users_fetch_failed", error=str(e))
            users = []
        self._home_users_cache = users
        self._home_users_cache_ts = now
        return users

    def is_home_user(self, *, target_username: str | None = None, target_account_id: int | None = None) -> bool:
        return _pick_home_user(self.home_users(), target=target_username, target_id=target_account_id) is not None

    def enter_home_user_scope(
        self,
        *,
        target_username: str | None = None,
        target_account_id: int | None = None,
        pin: str | None = None,
    ) -> bool:
        srv = self.server
        token = self.cloud_token or self.cfg.token
        if not srv or not token:
            return False

        picked = _pick_home_user(self.home_users(), target=target_username, target_id=target_account_id)
        if not picked:
            return False

        user_id = _as_int(picked.get("id")) or 0
        if not user_id:
            return False

        protected = str(picked.get("protected") or "").strip().lower() in {"1", "true"}
        use_pin = (pin or "").strip() or None

        client_id = _plex_tv_client_id(self.cfg)
        try:
            user_token = _plex_tv_switch_user(token, client_id, user_id=user_id, pin=use_pin, timeout=float(self.cfg.timeout))
        except Exception as e:
            if protected and not use_pin:
                _info("home_switch_requires_pin", target=(picked.get("title") or target_username or user_id))
            else:
                _warn("home_switch_failed", target=(picked.get("title") or target_username or user_id), hint=("PIN?" if use_pin else None), error=str(e))
            return False

        if not user_token:
            return False

        machine_id = (self.cfg.machine_id or "").strip() or None
        if not machine_id:
            try:
                machine_id = str(getattr(srv, "machineIdentifier", None) or "").strip() or None
            except Exception:
                machine_id = None
        if not machine_id:
            try:
                rr = request_with_retries(self.session, "GET", srv.url("/identity"), timeout=float(self.cfg.timeout), max_retries=1)
                if rr.ok:
                    root = ET.fromstring(rr.text or "")
                    machine_id = (root.attrib.get("machineIdentifier") or "").strip() or None
            except Exception:
                machine_id = None

        if not machine_id:
            _warn("home_scope_failed", reason="missing_machine_identifier")
            return False

        pms_user_token = user_token
        try:
            access_token = _plex_tv_resource_access_token(user_token, client_id, machine_id=machine_id, timeout=float(self.cfg.timeout))
            if access_token:
                pms_user_token = access_token
        except Exception:
            pass

        prev_token_raw = self.session.headers.get("X-Plex-Token")
        if isinstance(prev_token_raw, bytes):
            prev_token = prev_token_raw.decode("utf-8", "ignore")
        elif isinstance(prev_token_raw, str):
            prev_token = prev_token_raw
        else:
            prev_token = None

        prev_cloud = self.cloud_token
        prev_cloud_suppressed = self._cloud_token_suppressed
        prev_scope_kind = self._user_scope_kind
        self.cloud_token = user_token
        self._cloud_token_suppressed = False
        self._user_scope_kind = "home"
        self._token_stack.append((prev_token, prev_cloud, self.user_username, self.user_account_id, self.user_home_id, prev_cloud_suppressed, prev_scope_kind))
        self.session.headers["X-Plex-Token"] = pms_user_token

        try:
            srv._token = pms_user_token  # type: ignore[attr-defined]
        except Exception:
            pass
        try:
            sess = getattr(srv, "_session", None) or self.session
            sess.headers["X-Plex-Token"] = pms_user_token
        except Exception:
            pass

        try:
            baseurl = str(getattr(srv, "baseurl", None) or self._pms_baseurl or self.cfg.baseurl or "")
            if baseurl:
                configure_plex_context(baseurl=baseurl, token=pms_user_token, session=self.session)
        except Exception:
            pass

        try:
            rr = request_with_retries(self.session, "GET", srv.url("/library/sections"), timeout=float(self.cfg.timeout), max_retries=1)
            if rr.status_code in (401, 403):
                _warn("home_scope_failed", reason="token_rejected")
                self.exit_home_user_scope()
                return False
        except Exception as e:
            _warn("home_scope_verify_failed", error=str(e))
            self.exit_home_user_scope()
            return False

        self.user_username = (str(picked.get("title") or "").strip() or target_username)
        self.user_home_id = user_id
        account_id = _as_int(
            picked.get("accountId") or picked.get("account_id") or picked.get("userId") or picked.get("user_id")
        ) or target_account_id
        self.user_account_id = account_id
        _info(
            "home_scope_entered",
            user=str(self.user_username),
            home_user_id=user_id,
            account_id=self.user_account_id,
        )
        return True

    def enter_shared_user_scope(
        self,
        *,
        target_username: str | None = None,
        target_account_id: int | None = None,
    ) -> bool:
        srv = self.server
        token = self.cloud_token or self.cfg.token
        if not srv or not token:
            return False

        machine_id = (self.cfg.machine_id or "").strip() or None
        if not machine_id:
            try:
                machine_id = str(getattr(srv, "machineIdentifier", None) or "").strip() or None
            except Exception:
                machine_id = None
        if not machine_id:
            machine_id = self._infer_machine_id(srv)
        if not machine_id:
            _warn("shared_scope_failed", reason="missing_machine_identifier")
            return False

        client_id = _plex_tv_client_id(self.cfg)
        try:
            pms_user_token = fetch_shared_server_token(
                token,
                machine_id=machine_id,
                client_id=client_id,
                user_id=target_account_id,
                username=target_username,
                timeout=float(self.cfg.timeout),
            )
        except Exception as e:
            _warn("shared_scope_token_failed", error=str(e))
            return False

        if not pms_user_token:
            return False

        prev_token_raw = self.session.headers.get("X-Plex-Token")
        if isinstance(prev_token_raw, bytes):
            prev_token = prev_token_raw.decode("utf-8", "ignore")
        elif isinstance(prev_token_raw, str):
            prev_token = prev_token_raw
        else:
            prev_token = None

        prev_cloud = self.cloud_token
        prev_cloud_suppressed = self._cloud_token_suppressed
        prev_scope_kind = self._user_scope_kind
        self._token_stack.append((prev_token, prev_cloud, self.user_username, self.user_account_id, self.user_home_id, prev_cloud_suppressed, prev_scope_kind))
        self.cloud_token = None
        self._cloud_token_suppressed = True
        self._user_scope_kind = "shared"
        self.session.headers["X-Plex-Token"] = pms_user_token

        try:
            srv._token = pms_user_token  # type: ignore[attr-defined]
        except Exception:
            pass
        try:
            sess = getattr(srv, "_session", None) or self.session
            sess.headers["X-Plex-Token"] = pms_user_token
        except Exception:
            pass

        try:
            baseurl = str(getattr(srv, "baseurl", None) or self._pms_baseurl or self.cfg.baseurl or "")
            if baseurl:
                configure_plex_context(baseurl=baseurl, token=pms_user_token, session=self.session)
        except Exception:
            pass

        try:
            rr = request_with_retries(self.session, "GET", srv.url("/library/sections"), timeout=float(self.cfg.timeout), max_retries=1)
            if rr.status_code in (401, 403):
                _warn("shared_scope_failed", reason="token_rejected")
                self.exit_home_user_scope()
                return False
        except Exception as e:
            _warn("shared_scope_verify_failed", error=str(e))
            self.exit_home_user_scope()
            return False

        self.user_username = (target_username or "").strip() or None
        self.user_home_id = None
        self.user_account_id = target_account_id
        _info("shared_scope_entered", user=str(self.user_username or ""), account_id=self.user_account_id)
        return True

    def exit_home_user_scope(self) -> None:
        if not self._token_stack:
            return
        prev_token, prev_cloud, prev_uname, prev_aid, prev_hid, prev_cloud_suppressed, prev_scope_kind = self._token_stack.pop()
        srv = self.server
        if prev_token:
            try:
                self.session.headers["X-Plex-Token"] = prev_token
            except Exception:
                pass
            if srv:
                try:
                    srv._token = prev_token  # type: ignore[attr-defined]
                except Exception:
                    pass
                try:
                    sess = getattr(srv, "_session", None) or self.session
                    sess.headers["X-Plex-Token"] = prev_token
                except Exception:
                    pass
            try:
                baseurl = str(getattr(srv, "baseurl", None) or self._pms_baseurl or self.cfg.baseurl or "")
                if baseurl:
                    configure_plex_context(baseurl=baseurl, token=prev_token, session=self.session)
            except Exception:
                pass
        self.user_username = prev_uname
        self.user_account_id = prev_aid
        self.user_home_id = prev_hid
        self.cloud_token = prev_cloud
        self._cloud_token_suppressed = prev_cloud_suppressed
        self._user_scope_kind = prev_scope_kind

    def account(self) -> MyPlexAccount:
        return self._ensure_account()

    def ping(self) -> bool:
        try:
            _ = self.account().username
            return True
        except Exception as e:
            raise PLEXError(f"Plex ping failed: {e}") from e

    def libraries(self, types: Iterable[str] = ("movie", "show")):
        s = self.server
        if not s:
            return
        wanted = {t.lower() for t in types}
        for sec in s.library.sections():
            if (sec.type or "").lower() in wanted:
                yield sec

    def fetch_by_rating_key(self, rating_key: Any):
        s = self.server
        if not s:
            return None
        try:
            return s.fetchItem(int(rating_key))
        except Exception:
            return None

    @staticmethod
    def normalize(obj) -> dict[str, Any]:
        return plex_normalize(obj)

    @staticmethod
    def key_of(obj) -> str:
        return plex_key_of(obj)


_FEATURES: dict[str, Any] = {
    "watchlist": feat_watchlist,
    "history": feat_history,
    "ratings": feat_ratings,
    "progress": feat_progress,
    "collection": feat_collection,
}


def _features_flags() -> dict[str, bool]:
    return {
        "watchlist": "watchlist" in _FEATURES and _FEATURES["watchlist"] is not None,
        "history": "history" in _FEATURES and _FEATURES["history"] is not None,
        "ratings": "ratings" in _FEATURES and _FEATURES["ratings"] is not None,
        "progress": "progress" in _FEATURES and _FEATURES["progress"] is not None,
        "collection": "collection" in _FEATURES and _FEATURES["collection"] is not None,
        "playlists": feat_playlists is not None,
    }


class PLEXModule:
    def __init__(self, cfg: Mapping[str, Any]):
        self.config = cfg
        self.path_matching = coerce_bool(cfg.get("_cw_path_matching", False))
        plex_cfg = dict(cfg.get("plex") or {})
        pms = plex_cfg.get("pms") or {}
        baseurl = plex_cfg.get("baseurl") or plex_cfg.get("server_url") or pms.get("url") or pms.get("baseurl") or pms.get("server_url")

        pms_token, machine_id = _resolve_pms_binding(plex_cfg, pms, baseurl)

        self.cfg = PLEXConfig(
            token=plex_cfg.get("account_token") or plex_cfg.get("token"),
            pms_token=pms_token,
            baseurl=baseurl,
            client_id=plex_cfg.get("client_id"),
            server_name=plex_cfg.get("server_name") or plex_cfg.get("server"),
            machine_id=machine_id,
            username=plex_cfg.get("username"),
            account_id=int(plex_cfg["account_id"]) if str(plex_cfg.get("account_id", "")).strip().isdigit() else None,
            home_pin=plex_cfg.get("home_pin"),
            password=plex_cfg.get("password"),
            timeout=float(plex_cfg.get("timeout", cfg.get("timeout", 10.0))),
            max_retries=int(plex_cfg.get("max_retries", cfg.get("max_retries", 3))),
            watchlist_allow_pms_fallback=coerce_bool(plex_cfg.get("watchlist_allow_pms_fallback", True), True),
            watchlist_page_size=int(plex_cfg.get("watchlist_page_size", 100)),
            strict_id_matching=coerce_bool(plex_cfg.get("strict_id_matching", False)),
            verify_ssl=_resolve_verify_from_cfg(cfg, "https://"),
        )

        configure_plex_context(baseurl=self.cfg.baseurl or "", token=(self.cfg.pms_token or self.cfg.token or ""), account_token=self.cfg.token or "")

        if self.cfg.client_id:
            cid = str(self.cfg.client_id)
            os.environ.setdefault("PLEX_CLIENT_IDENTIFIER", cid)
            os.environ.setdefault("CW_PLEX_CID", cid)
            try:
                set_client_id(cid)
            except Exception:
                pass

        self.client = PLEXClient(self.cfg).connect()
        self.instance_id = "default"
        self.progress_factory = (
            lambda feature, total=None, throttle_ms=300: make_snapshot_progress(
                ctx,
                dst="PLEX",
                feature=str(feature),
                total=total,
                throttle_ms=int(throttle_ms),
            )
        )

    @staticmethod
    def supported_features() -> dict[str, bool]:
        toggles = {"watchlist": True, "ratings": True, "history": True, "playlists": True, "progress": True, "collection": True}
        present = _features_flags()
        return {k: bool(toggles.get(k, False) and present.get(k, False)) for k in toggles.keys()}

    def _is_enabled(self, feature: str) -> bool:
        return bool(self.supported_features().get(feature, False))

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def ping(self) -> bool:
        return self.client.ping()

    def libraries(self, types: Iterable[str] = ("movie", "show")):
        return self.client.libraries(types)

    def normalize(self, obj) -> dict[str, Any]:
        return self.client.normalize(obj)

    def key_of(self, obj) -> str:
        return self.client.key_of(obj)

    def account(self) -> MyPlexAccount:
        return self.client.account()

    def health(self) -> Mapping[str, Any]:
        enabled = self.supported_features()
        token = self.cfg.token
        tmo = max(3.0, min(self.cfg.timeout, 10.0))

        import time as _t

        started = _t.perf_counter()

        wl_needed = bool(enabled.get("watchlist"))
        lib_needed = any(enabled.get(k) for k in ("history", "ratings", "playlists", "collection"))

        discover_ok = False
        discover_reason: str | None = None
        retry_after: int | None = None
        disc_code: int | None = None
        disc_rate: dict[str, int | None] = {"limit": None, "remaining": None, "reset": None}

        if wl_needed:
            if token:
                try:
                    url = f"{DISCOVER}/library/sections/watchlist/all"
                    r = request_with_retries(
                        self.client.session,
                        "GET",
                        url,
                        headers=plex_headers(token),
                        params={"limit": 1},
                        timeout=tmo,
                        max_retries=self.cfg.max_retries,
                    )
                    disc_code = r.status_code
                    disc_rate = parse_rate_limit(r.headers)
                    if r.status_code in (401, 403):
                        discover_reason = "unauthorized"
                    elif 200 <= r.status_code < 300:
                        discover_ok = True
                    else:
                        discover_reason = f"http:{r.status_code}"
                    ra = r.headers.get("Retry-After")
                    if ra:
                        try:
                            retry_after = int(ra)
                        except Exception:
                            pass
                except Exception as e:
                    discover_reason = f"exception:{e.__class__.__name__}"
            else:
                discover_reason = "no_token"

        pms_ok = False
        pms_reason: str | None = None
        pms_code: int | None = None
        if lib_needed:
            srv = getattr(self.client, "server", None)
            if srv:
                try:
                    session = getattr(srv, "_session", None) or self.client.session
                    rr = request_with_retries(
                        session,
                        "GET",
                        srv.url("/identity"),
                        timeout=tmo,
                        max_retries=self.cfg.max_retries,
                    )
                    pms_code = rr.status_code
                    if rr.status_code in (401, 403):
                        pms_reason = "unauthorized"
                    elif rr.ok:
                        pms_ok = True
                    else:
                        pms_reason = f"http:{rr.status_code}"
                except Exception as e:
                    pms_reason = f"exception:{e.__class__.__name__}"
            else:
                pms_reason = "no_pms"

        latency_ms = int((_t.perf_counter() - started) * 1000)

        features = {
            "watchlist": discover_ok if wl_needed else False,
            "history": pms_ok if enabled.get("history") else False,
            "ratings": pms_ok if enabled.get("ratings") else False,
            "playlists": (pms_ok or discover_ok) if enabled.get("playlists") else False,
            "progress": pms_ok if enabled.get("progress") else False,
            "collection": pms_ok if enabled.get("collection") else False,
        }

        checks: list[bool] = []
        if wl_needed:
            checks.append(discover_ok)
        if lib_needed:
            checks.append(pms_ok)

        disc_auth_failed = wl_needed and (disc_code in (401, 403) or discover_reason == "unauthorized")
        pms_auth_failed = lib_needed and (pms_code in (401, 403) or pms_reason == "unauthorized")

        if not checks:
            status = "ok"
        elif all(checks):
            status = "ok"
        elif any(checks):
            status = "degraded"
        else:
            status = "auth_failed" if (disc_auth_failed or pms_auth_failed) else "down"

        ok = status in ("ok", "degraded")

        details: dict[str, Any] = {}
        if wl_needed:
            details["account"] = bool(token) and discover_ok
        if lib_needed:
            details["pms"] = pms_ok

        disabled_list = [k for k, v in enabled.items() if not v]
        if disabled_list:
            details["disabled"] = disabled_list

        reasons: list[str] = []
        if wl_needed and not discover_ok:
            reasons.append(f"watchlist:{discover_reason or 'down'}")
        if lib_needed and not pms_ok:
            missing = [f for f in ("history", "ratings", "playlists", "collection") if enabled.get(f)]
            if missing:
                reasons.append(f"{'+'.join(missing)}:{pms_reason or 'down'}")
        if reasons:
            details["reason"] = "; ".join(reasons)
        if retry_after is not None:
            details["retry_after_s"] = retry_after

        api = {
            "discover": {
                "status": disc_code if wl_needed else None,
                "retry_after": retry_after if wl_needed else None,
                "rate": disc_rate if wl_needed else {"limit": None, "remaining": None, "reset": None},
            },
            "pms": {"status": pms_code if lib_needed else None},
        }

        _health(status, ok, latency_ms)
        return {
            "ok": ok,
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details,
            "api": api,
        }

    def feature_names(self) -> tuple[str, ...]:
        return tuple(k for k, v in self.supported_features().items() if v and k in _FEATURES)

    def build_index(self, feature: str, **kwargs) -> dict[str, dict[str, Any]]:
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info("index_skipped", sync_feature=feature, reason="disabled_or_missing")
            return {}
        mod = _FEATURES.get(feature)
        return enrich_snapshot(self, mod.build_index(self, **kwargs) if mod else {}, "PLEX", feature)

    def read_titles(self, feature: str, items: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]] | None:
        if feature != "history" or not self._is_enabled(feature) or feature not in _FEATURES:
            return None
        return enrich_snapshot(self, _FEATURES[feature].build_index(self, titles=list(items)), "PLEX", feature)

    def add(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info("write_skipped", op="add", sync_feature=feature, reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _warn("write_skipped", op="add", sync_feature=feature, reason="missing_feature")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            cnt, unresolved = mod.add(self, lst)
            _attempted, unresolved_keys, confirmed_keys = _split_keys(lst, unresolved)
            results = list(getattr(self, "_progress_write_results", [])) if feature == "progress" else []
            skipped_keys = _progress_skipped_keys(results)
            if skipped_keys:
                skipped_set = set(skipped_keys)
                confirmed_keys = [k for k in confirmed_keys if k not in skipped_set]
            res: dict[str, Any] = {
                "ok": True,
                "count": int(cnt),
                "unresolved": unresolved,
                "confirmed_keys": confirmed_keys,
                "unresolved_keys": unresolved_keys,
                "skipped_keys": skipped_keys,
                "results": results,
            }
            if feature == "history":
                hm = getattr(self, "_plex_history_write_meta", None)
                if isinstance(hm, dict):
                    for f in _PLEX_HISTORY_META_FIELDS:
                        if f in hm:
                            res[f] = hm[f]
                    skipped_set = set(res.get("skipped_keys") or [])
                    res["confirmed_keys"] = [k for k in confirmed_keys if k not in skipped_set]
            return res
        except Exception as e:
            import traceback

            frames = traceback.extract_tb(e.__traceback__)
            repo_frames = [frame for frame in frames if any(marker in frame.filename.replace("\\", "/") for marker in ("/providers/", "/cw_platform/"))]
            chosen = ([repo_frames[-1]] if repo_frames else []) + (frames[-1:] if frames else [])
            location = " > ".join(dict.fromkeys(f"{os.path.basename(frame.filename)}:{frame.lineno}:{frame.name}" for frame in chosen))
            reason = f"Plex {feature} write failed ({type(e).__name__}) at {location}. Check the Plex connection before retrying."
            _error("write_failed", op="add", sync_feature=feature, exception=type(e).__name__, location=location)
            if feature == "history":
                return {"ok": False, "error": reason, "count": 0, "errors": 0, "confirmed_keys": [],
                        "unresolved": [{"item": dict(item), "reason": "plex_write_exception"} for item in lst]}
            return {"ok": False, "error": reason, "count": 0, "errors": len(lst), "confirmed_keys": []}


    def remove(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info("write_skipped", op="remove", sync_feature=feature, reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _warn("write_skipped", op="remove", sync_feature=feature, reason="missing_feature")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            cnt, unresolved = mod.remove(self, lst)
            _attempted, unresolved_keys, confirmed_keys = _split_keys(lst, unresolved)
            return {
                "ok": True,
                "count": int(cnt),
                "unresolved": unresolved,
                "confirmed_keys": confirmed_keys,
                "unresolved_keys": unresolved_keys,
                "results": list(getattr(self, "_progress_write_results", [])) if feature == "progress" else [],
            }
        except Exception as e:
            return {"ok": False, "error": str(e), "count": 0, "errors": len(lst), "confirmed_keys": []}

    def library_presence(self, feature: str, items: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        from .plex import _presence

        rows = list(items)
        feature = (feature or "history").lower()
        results = _presence.presence(self, rows, feature=feature)
        return path_presence(self, rows, results, "PLEX", feature)


class _PlexOPS:
    def name(self) -> str:
        return "PLEX"

    def label(self) -> str:
        return "Plex"

    def features(self) -> Mapping[str, bool]:
        return PLEXModule.supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "history": {
                "index_semantics": "present",
                "observed_deletes": True,
                "event_history": True,
                "rewatches": {"read": True, "write": False, "account_gate": False},
                "watch_dates": {"movies": False, "episodes": False},
                "state_read": True,
                "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
            },
            "watchlist": {"writes": "discover_first", "pms_fallback": True, "upsert": True, "remove": True},
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": False,
            },
            "progress": _PROGRESS_CAPABILITIES,
            "collection": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "read": True,
                "write": False,
                "upsert": False,
                "remove": False,
            },
            "playlists": _PLAYLIST_CAPABILITIES,
            "library_presence": {"features": ["history", "ratings", "progress"]},
        }

    def index_semantics(self, cfg: Mapping[str, Any], *, feature: str) -> str | None:
        if str(feature).lower() == "history":
            return _history_index_semantics(cfg)
        return None

    def snapshot_refresh(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]] | None:
        if str(feature or "").lower() != "history":
            return None
        try:
            return self._adapter(cfg).build_index(feature, force=True)
        except Exception:
            return None

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        c = cfg or {}
        pl = c.get("plex") or {}
        au = (c.get("auth") or {}).get("plex") or {}
        account_token = (pl.get("account_token") or au.get("account_token") or "").strip()
        flat_pms_token = (pl.get("pms_token") or "").strip()
        pms = pl.get("pms") or {}
        pms_url = (pms.get("url") or "").strip()
        pms_token = (pms.get("token") or "").strip()
        if not pms_token:
            pms_token = (pms.get("x_plex_token") or "").strip()

        return bool(account_token or flat_pms_token or (pms_url and pms_token))

    def _adapter(self, cfg: Mapping[str, Any]) -> PLEXModule:
        if not _ADAPTER_CACHE_ENABLED:
            return PLEXModule(cfg)
        key = _adapter_identity(cfg)
        now = time.time()
        with _ADAPTER_LOCK:
            ent = _ADAPTER_CACHE.get(key)
            if ent is not None and (now - ent[1]) < _ADAPTER_TTL:
                mod = ent[0]
                server = getattr(getattr(mod, "client", None), "server", None)
                configure_plex_context(baseurl=mod.cfg.baseurl or "", token=getattr(server, "_token", None) or mod.cfg.pms_token or mod.cfg.token or "", account_token=mod.cfg.token or "", session=getattr(server, "_session", None) or getattr(getattr(mod, "client", None), "session", None))
                return mod
        mod = PLEXModule(cfg)
        try:
            setattr(mod, "_cw_home_scope_sticky", True)
        except Exception:
            pass
        with _ADAPTER_LOCK:
            if len(_ADAPTER_CACHE) >= _ADAPTER_MAX:
                try:
                    oldest = min(_ADAPTER_CACHE.items(), key=lambda kv: kv[1][1])[0]
                    _ADAPTER_CACHE.pop(oldest, None)
                except Exception:
                    _ADAPTER_CACHE.clear()
            _ADAPTER_CACHE[key] = (mod, now)
        return mod

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

    def read_titles(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> Mapping[str, dict[str, Any]] | None:
        if feature != "history" or cfg.get("_cw_history_rewatches"):
            return None
        return self._adapter({**cfg, "_cw_history_state_only": True}).read_titles(feature, items)

    def add(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).add(feature, items, dry_run=dry_run)

    def remove(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).remove(feature, items, dry_run=dry_run)

    def library_presence(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
    ) -> list[dict[str, Any]]:
        return self._adapter(cfg).library_presence(feature, items)

    def settle_queued_adds(self, cfg, items, *, feature):
        from .plex import _cloud_queue as cloud_queue, _discover_history as cloud

        if feature != "history":
            return 0
        queue = cloud_queue.for_adapter(SimpleNamespace(config=cfg))
        if queue is None:
            return 0
        planned: dict[str, list[tuple[Mapping[str, Any], int | None]]] = {}
        for item in items:
            planned.setdefault(cloud._signature(item), []).append((item, cloud.common.as_epoch(item.get("watched_at"))))
        return queue.settle(planned)

    def filter_cached_adds(self, cfg, items, *, feature):
        from .plex import _cloud_queue as cloud_queue, _discover_history as cloud

        if feature != "history":
            return items
        adapter = self._adapter(cfg)
        cached = cloud.completed_items(adapter, items) | _queued_signatures(cloud_queue.for_adapter(adapter))
        candidates = [item for item in items if cloud._signature(item) in cached]
        if not candidates:
            return items
        presence = adapter.library_presence(feature, candidates)
        absent = {cloud._signature(item) for item, result in zip(candidates, presence)
                  if result.get("status") == "absent"}
        return [item for item in items if cloud._signature(item) not in absent]

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._adapter(cfg).health()

    def _pl(self) -> Any:
        if feat_playlists is None:
            raise PLEXError("Plex playlists feature is unavailable")
        return feat_playlists

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None):
        from cw_platform.provider_instances import normalize_instance_id

        ad = self._adapter(cfg)
        try:
            ad.instance_id = normalize_instance_id(instance)
        except Exception:
            ad.instance_id = "default"
        return ad

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None):
        if feat_playlists is None:
            return []
        return list(self._pl().list_resources(self._playlist_adapter(cfg, instance)))

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None):
        return self._pl().get_snapshot(self._playlist_adapter(cfg, instance), playlist_id)

    def create_playlist(
        self,
        cfg: Mapping[str, Any],
        name: str,
        *,
        media_type: str | None = None,
        items: Iterable[Mapping[str, Any]] | None = None,
        privacy: str | None = None,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        return self._pl().create(
            self._playlist_adapter(cfg, instance),
            name,
            media_type=media_type,
            items=list(items or []),
            privacy=privacy,
            dry_run=dry_run,
        )

    def rename_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        name: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        return self._pl().rename(self._playlist_adapter(cfg, instance), playlist_id, name, dry_run=dry_run)

    def update_playlist_privacy(self, cfg: Mapping[str, Any], playlist_id: str, privacy: str, *, instance: str | None = None, dry_run: bool = False):
        from .plex import _cloud_lists

        if not str(playlist_id).startswith(_cloud_lists.PREFIX):
            raise ValueError("Privacy settings are available only for Plex cloud Lists")
        return _cloud_lists.update(self._playlist_adapter(cfg, instance), playlist_id, privacy=privacy, dry_run=dry_run)

    def delete_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._pl().delete(self._playlist_adapter(cfg, instance), playlist_id, dry_run=dry_run)

    def add_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return self._pl().add(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def remove_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return self._pl().remove(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def reorder_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        ordered_keys: Iterable[str],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        keys = list(ordered_keys or [])
        if dry_run:
            return {"ok": True, "count": 0, "dry_run": True}
        return self._pl().reorder(self._playlist_adapter(cfg, instance), playlist_id, keys)


OPS = _PlexOPS()
