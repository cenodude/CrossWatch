# providers/scrobble/plex/watch.py
# CrossWatch - Plex Watch Service
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time, threading, re
import ssl
from socket import socket
import xml.etree.ElementTree as ET
from urllib.parse import urlencode, urlparse
from typing import Any, Iterable, Mapping, Callable, cast

from plexapi.server import PlexServer
from plexapi.alert import AlertListener

import requests

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.config_base import load_config, save_config
from cw_platform.account_match import exact_media_account_name, media_account_allowed
from cw_platform.provider_instances import ensure_instance_block, get_provider_block, normalize_instance_id
from providers.scrobble.scrobble import (
    Dispatcher,
    ScrobbleSink,
    ScrobbleEvent,
    from_plex_pssn,
    from_plex_flat_playing,
    mask_account as _mask_account,
)
from providers.scrobble.currently_watching import update_from_event as _cw_update, update_from_payload as _cw_update_payload
from providers.scrobble.manual_marks import (
    CLOCK_SLACK_SECONDS,
    MAX_MARKS_PER_POLL,
    MarkTracker,
    interval_seconds,
    log_read_failure,
    log_read_health,
    mark_label,
    parse_epoch,
    wants_marks,
)
from cw_platform.played_writes import written_by_crosswatch
from providers.scrobble.media_filters import event_ignore_reason, log_media_filter_drop
from providers.scrobble.sources import source_enabled
from providers.scrobble._show_tmdb import show_tmdb_id
from providers.sync.plex._common import stable_client_id
from providers.sync.plex._utils import _build_session, _resolve_verify_from_cfg, fetch_cloud_home_users, fetch_cloud_account_users
from cw_platform.provider_instances import get_instance_block, sanitize_instance_label


_CFG_CACHE: dict[str, Any] = {"ts": 0.0, "cfg": {}}
_CFG_TTL_SEC = 2.0
OFFLINE_INITIAL_RETRY_SECONDS = 30.0
OFFLINE_MAX_RETRY_SECONDS = 300.0
SESSION_CONTINUITY_SECONDS = 6 * 3600
ACTIVE_PLAYBACK_SECONDS = 120.0
VANISHED_SCAN_SECONDS = 30.0
VANISHED_GRACE_SECONDS = 60.0
CLOSED_SESSIONS_MAX = 256


class _PlexAlertListener(AlertListener):
    def run(self) -> None:
        import websocket

        url = self._server.url(self.key, includeToken=True).replace("http", "ws", 1)
        self._ws = websocket.WebSocketApp(url, on_message=self._onMessage, on_error=self._onError, socket=cast(socket | None, self._socket))
        verify = self._server._session.verify is not False
        self._ws.run_forever(sslopt={"cert_reqs": ssl.CERT_REQUIRED if verify else ssl.CERT_NONE, "check_hostname": verify})


def _cfg(ttl: float = _CFG_TTL_SEC) -> dict[str, Any]:
    now = time.time()
    try:
        ts = float(_CFG_CACHE.get("ts") or 0.0)
        cfg = _CFG_CACHE.get("cfg") or {}
        if isinstance(cfg, dict) and cfg and (now - ts) < float(ttl):
            return cfg
    except Exception:
        pass
    try:
        cfg2 = load_config() or {}
        if not isinstance(cfg2, dict):
            cfg2 = {}
    except Exception:
        cfg2 = {}
    _CFG_CACHE.update({"ts": now, "cfg": cfg2})
    return cfg2


def _provider_auth():
    from providers.auth import runtime as provider_auth

    return provider_auth


def _is_debug_cfg(cfg: dict[str, Any]) -> bool:
    try:
        v = ((cfg.get("runtime") or {}).get("debug"))
        if isinstance(v, bool):
            return v
        if isinstance(v, (int, float)):
            return v != 0
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "on", "y", "t")
        return False
    except Exception:
        return False


def _plex_btok(cfg: dict[str, Any], instance_id: Any = None) -> tuple[str, str]:
    px = cfg.get("plex") or {}
    base = (px.get("server_url") or px.get("base_url") or "http://127.0.0.1:32400").strip().rstrip("/")
    if "://" not in base:
        base = f"http://{base}"
    cloud = (px.get("account_token") or px.get("token") or "").strip()
    pms = (px.get("pms_token") or "").strip()
    if not pms:
        pms_blk = px.get("pms") or {}
        if isinstance(pms_blk, dict):
            pms = str(pms_blk.get("token") or pms_blk.get("x_plex_token") or "").strip()

    bound = str(px.get("pms_token_server") or "").strip().rstrip("/")
    stale = bool(pms and cloud and bound and bound != base)

    if pms and not stale:
        return base, pms
    pms2, _ = _try_discover_pms_token(cfg, base, cloud, instance_id=instance_id)
    return base, (pms2 or cloud)


def _try_discover_pms_token(cfg: dict[str, Any], baseurl: str, cloud_token: str, instance_id: Any = None) -> tuple[str | None, str | None]:
    tok = (cloud_token or "").strip()
    base = (baseurl or "").strip()
    if not tok or not base:
        return None, None

    px = cfg.get("plex") or {}
    client_id = str(px.get("client_id") or "").strip()
    if not client_id:
        client_id = stable_client_id()
    want_mid = str(px.get("machine_id") or "").strip().lower() or None

    try:
        u = urlparse(base)
        want_host = (u.hostname or "").strip().lower()
        want_port = int(u.port or 32400)
        want_scheme = (u.scheme or "").strip().lower()
    except Exception:
        return None, None

    headers = {
        "X-Plex-Token": tok,
        "X-Plex-Client-Identifier": client_id,
        "X-Plex-Product": "CrossWatch",
        "X-Plex-Platform": "CrossWatch",
        "X-Plex-Version": app_version(),
        "User-Agent": http_user_agent("Plex", override_env="CW_PLEX_UA"),
        "Accept": "application/xml",
    }

    try:
        r = requests.get(
            "https://plex.tv/api/resources",
            params={"includeHttps": 1, "includeRelay": 1, "includeIPv6": 1},
            headers=headers,
            timeout=8,
        )
        r.raise_for_status()
        root = ET.fromstring(r.text or "")
    except Exception:
        return None, None

    best_score = -1
    best_mid: str | None = None
    best_tok: str | None = None

    for dev in list(root):
        if (dev.tag or "").lower() != "device":
            continue
        attrs = dev.attrib or {}
        provides = (attrs.get("provides") or "").lower()
        if "server" not in provides:
            continue
        mid = (attrs.get("clientIdentifier") or attrs.get("machineIdentifier") or "").strip()
        atok = (attrs.get("accessToken") or "").strip()
        if not atok:
            continue

        if want_mid and mid.strip().lower() == want_mid:
            best_mid, best_tok, best_score = (mid or None), atok, 1000
            break

        score = -1
        for conn in dev.findall(".//Connection"):
            uri = (conn.attrib.get("uri") or "").strip()
            if not uri:
                continue
            try:
                cu = urlparse(uri)
                host = (cu.hostname or "").strip().lower()
                port = int(cu.port or 32400)
                scheme = (cu.scheme or "").strip().lower()
            except Exception:
                continue
            if host != want_host or port != want_port:
                continue
            score = max(score, 100 if scheme == want_scheme else 80)

        if score > best_score:
            best_score = score
            best_mid = mid or None
            best_tok = atok

    if not best_tok and not want_mid:
        try:
            px = cfg.get("plex") or {}
            verify_ssl = True
            if isinstance(px, dict) and "verify_ssl" in px:
                verify_ssl = bool(px.get("verify_ssl") is not False)
            r2 = requests.get(
                base.rstrip("/") + "/identity",
                headers={"X-Plex-Token": tok, "Accept": "application/xml"},
                timeout=6,
                verify=verify_ssl,
            )
            if r2.ok and (r2.text or "").lstrip().startswith("<"):
                mid2 = str(ET.fromstring(r2.text).attrib.get("machineIdentifier") or "").strip().lower() or None
                if mid2:
                    for dev in list(root):
                        if (dev.tag or "").lower() != "device":
                            continue
                        attrs = dev.attrib or {}
                        cid = (attrs.get("clientIdentifier") or attrs.get("machineIdentifier") or "").strip().lower()
                        if cid and cid == mid2:
                            atok = (attrs.get("accessToken") or "").strip()
                            if atok:
                                best_mid = attrs.get("clientIdentifier") or attrs.get("machineIdentifier") or None
                                best_tok = atok
                                break
        except Exception:
            pass

    if best_tok:
        try:
            cfgd = load_config() or {}
            inst = normalize_instance_id(instance_id)
            px2 = ensure_instance_block(cfgd, "plex", inst)
            if not str(px2.get("pms_token") or "").strip():
                px2["pms_token"] = best_tok
            if best_mid and not str(px2.get("machine_id") or "").strip():
                px2["machine_id"] = best_mid
            save_config(cfgd)
            _CFG_CACHE.update({"ts": 0.0})
        except Exception:
            pass
    return best_tok, best_mid


def _safe_int(x: Any) -> int | None:
    try:
        return int(x)
    except Exception:
        return None

def _ids_from_guids_any(guids: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    try:
        for g in (guids or []):
            if isinstance(g, str):
                gid = g.lower()
            elif isinstance(g, dict):
                gid = str(g.get("id") or g.get("guid") or "").lower()
            else:
                gid = str(getattr(g, "id", "") or "").lower()
            if not gid:
                continue
            if "imdb://" in gid:
                out.setdefault("imdb", gid.split("imdb://", 1)[1])
            elif "tmdb://" in gid:
                v = gid.split("tmdb://", 1)[1]
                if v.isdigit():
                    out.setdefault("tmdb", int(v))
            elif "thetvdb://" in gid or "tvdb://" in gid:
                v = gid.split("://", 1)[1]
                if v.isdigit():
                    out.setdefault("tvdb", int(v))
    except Exception:
        pass
    return out


_ITEM_CACHE_TTL = 600.0
_ITEM_UNMATCHED_TTL = 60.0
_ITEM_CACHE_MAX = 512


def _no_reload(obj: Any) -> None:
    try:
        obj._autoReload = False
    except Exception:
        pass


def _item_paths(it: Any) -> list[str]:
    paths: list[str] = []
    try:
        parts = it.iterParts() if callable(getattr(it, "iterParts", None)) else []
        for part in parts:
            file_val = getattr(part, "file", None)
            if file_val:
                paths.append(str(file_val))
    except Exception:
        pass
    if paths:
        return paths
    try:
        for media in getattr(it, "media", []) or []:
            for part in getattr(media, "parts", []) or []:
                file_val = getattr(part, "file", None)
                if file_val:
                    paths.append(str(file_val))
    except Exception:
        pass
    return paths


def _item_edition(it: Any) -> str | None:
    for attr in ("editionTitle", "edition", "versionTitle"):
        try:
            val = getattr(it, attr, None)
            if val:
                return str(val)
        except Exception:
            pass
    return None


def _item_section(it: Any) -> str | None:
    for attr in ("librarySectionID", "sectionID", "librarySectionId", "sectionId"):
        try:
            v = getattr(it, attr, None)
            if v is not None and str(v).strip():
                return str(v).strip()
        except Exception:
            pass
    try:
        sec = getattr(it, "section", None)
        if callable(sec):
            key = getattr(sec(), "key", None)
            if key is not None and str(key).strip():
                return str(key).strip()
    except Exception:
        pass
    return None



def _as_set_str(v: Any) -> set[str]:
    if v is None:
        return set()
    it = v if isinstance(v, (list, tuple, set)) else [v]
    out: set[str] = set()
    for x in it:
        s = str(x).strip()
        if s:
            out.add(s)
    return out


def _ids_desc(ids: dict[str, Any] | None) -> str:
    d = ids or {}
    return ", ".join(
        f"{k}:{d[k]}"
        for k in ("plex", "trakt", "tmdb", "imdb", "tvdb", "trakt_show", "imdb_show", "tmdb_show", "tvdb_show")
        if d.get(k)
    ) or "none"


def _iter_guid_strings(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        s = value.strip()
        if s:
            yield s
        return
    if isinstance(value, dict):
        for v in value.values():
            yield from _iter_guid_strings(v)
        return
    if isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_guid_strings(item)


def _is_live_tv_dvr_event(ev: ScrobbleEvent) -> bool:
    try:
        return any("tv.plex.xmltv" in guid.lower() for guid in _iter_guid_strings(ev.raw))
    except Exception:
        return False


_ALLOWED_WATCH_TYPES = frozenset({"movie", "episode"})


def _media_name(ev: ScrobbleEvent) -> str:
    if (ev.media_type or "").lower() == "episode":
        s = ev.season if isinstance(ev.season, int) else None
        n = ev.number if isinstance(ev.number, int) else None
        base = ev.title or "?"
        if s is not None and n is not None:
            return f"{base} S{s:02}E{n:02}"
        return base
    return ev.title or "?"


def _watch_pause_debounce_seconds(cfg: dict[str, Any]) -> int:
    try:
        return int((((cfg.get("scrobble") or {}).get("watch") or {}).get("pause_debounce_seconds", 5)))
    except Exception:
        return 5


def _watch_suppress_start_at(cfg: dict[str, Any]) -> int:
    try:
        return int((((cfg.get("scrobble") or {}).get("watch") or {}).get("suppress_start_at", 99)))
    except Exception:
        return 99


def _stop_pause_threshold(cfg: dict[str, Any]) -> int:
    try:
        return int((((cfg.get("scrobble") or {}).get("trakt") or {}).get("stop_pause_threshold", 80)))
    except Exception:
        return 80


def _force_stop_at(cfg: dict[str, Any]) -> int:
    try:
        return int((((cfg.get("scrobble") or {}).get("trakt") or {}).get("force_stop_at", 95)))
    except Exception:
        return 95


def _normalize_ids(ids: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (ids or {}).items():
        if v is None:
            continue
        s = str(v).strip()
        if not s:
            continue
        out[str(k)] = s
    return out


class WatchService:
    def __init__(
        self,
        sinks: Iterable[ScrobbleSink] | None = None,
        dispatcher: Dispatcher | None = None,
        cfg_provider: Callable[[], dict[str, Any]] | None = None,
        instance_id: Any = None,
        quiet_startup: bool = False,
    ) -> None:
        self._cfg_provider = cfg_provider or _cfg
        self._instance_id = normalize_instance_id(instance_id)
        self._quiet_startup = bool(quiet_startup)
        self._dispatch = dispatcher or Dispatcher(list(sinks or []), self._cfg_provider)
        self._plex: PlexServer | None = None
        self._listener: AlertListener | None = None
        self._stop = threading.Event()
        self._bg: threading.Thread | None = None
        self._psn_sessions: set[str] = set()
        self._allowed_sessions: set[tuple[str, str, str]] = set()
        self._last_seen: dict[str, float] = {}
        self._last_emit: dict[str, tuple[str, float]] = {}
        self._attempt = 0
        self._no_sessions_access = False  # True when token cannot access /status/sessions (shared server)
        self._max_seen: dict[str, float] = {}
        self._play_state: dict[str, tuple[Any, float, bool, bool]] = {}
        self._first_seen: dict[str, float] = {}
        self._last_pause_ts: dict[str, float] = {}
        self._filtered_ts: dict[str, float] = {}
        self._route_filtered_ts: dict[str, float] = {}
        self._identity_log_ts: dict[str, float] = {}
        self._identity_miss: dict[str, int] = {}
        self._identity_logged: dict[str, str] = {}
        self._account_ctx: dict[str, Any] | None = None
        self._instance_label: str | None = None
        self._last_probe: dict[str, float] = {}
        self._best_offset: dict[str, tuple[int, int, float]] = {}
        self._dur_cache: dict[int, tuple[int, float]] = {}
        self._item_cache: dict[int, tuple[dict[str, Any], float]] = {}
        self._item_lock = threading.Lock()
        self._item_epoch = 0
        self._last_event: dict[str, ScrobbleEvent] = {}
        self._stop_sent: set[str] = set()
        self._vanished_closed: dict[str, ScrobbleEvent] = {}
        self._stop_lock = threading.Lock()
        self._vanished_scan_ts = 0.0
        self._session_playback: dict[str, tuple[dict[str, str], float]] = {}
        self._stop_fallback: dict[str, tuple[ScrobbleEvent, dict[str, str], float]] = {}
        self._identity_recovery: dict[str, tuple[ScrobbleEvent, dict[str, str], float]] = {}
        self._pkc_pending: dict[str, dict[str, Any]] = {}
        self._tl_last: dict[str, tuple[int, int, int, float]] = {}
        self._last_seek_emit: dict[str, float] = {}
        self._sess_identity_cache: dict[str, dict[str, Any]] = {}
        self._user_alias_scope: tuple[str, str] | None = None
        self._user_alias_cache: dict[str, list[str]] = {}
        self._user_alias_expires = 0.0
        self._offline = False
        self._offline_failures = 0
        self._offline_retry = OFFLINE_INITIAL_RETRY_SECONDS
        self._marks = MarkTracker()
        self._mark_conn: tuple[tuple[str, ...], dict[str, Any]] | None = None

    def _log(self, msg: str, level: str = "INFO") -> None:
        lvl = (str(level) or "INFO").upper()
        if lvl == "DEBUG" and not _is_debug_cfg(self._cfg_provider() or {}):
            return
        shown = self._instance_display()
        if shown.lower() != "default" and "inst=" not in msg:
            msg = f"[{shown}] {msg}"
        if BASE_LOG is not None:
            try:
                BASE_LOG(msg, level=lvl, module="PLEX-WATCH")
                return
            except Exception:
                pass
        ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
        print(f"[{ts}] [PLEX-WATCH] {lvl} {msg}")

    def _dbg(self, msg: str) -> None:
        self._log(msg, "DEBUG")

    def _mark_offline(self, exc: Exception) -> None:
        self._offline_failures += 1
        if not self._offline:
            self._offline = True
            self._offline_retry = OFFLINE_INITIAL_RETRY_SECONDS
            self._log(f"Plex watcher offline: {exc}; retrying with backoff", "WARNING")
            return
        self._offline_retry = min(OFFLINE_MAX_RETRY_SECONDS, max(OFFLINE_INITIAL_RETRY_SECONDS, self._offline_retry * 2.0))

    def _listener_error(self, err: Any) -> None:
        if self._stop.is_set():
            return
        self._mark_offline(err if isinstance(err, Exception) else RuntimeError(str(err)))

    def _mark_online(self) -> None:
        if self._offline:
            self._log("Plex watcher reconnected", "INFO")
        self._offline = False
        self._offline_failures = 0
        self._offline_retry = OFFLINE_INITIAL_RETRY_SECONDS

    def _active_cfg(self) -> dict[str, Any]:
        try:
            cfg = self._cfg_provider() or {}
            if isinstance(cfg, dict) and cfg:
                return cfg
        except Exception:
            pass
        try:
            return _cfg() or {}
        except Exception:
            return {}

    def _active_watch_filters(self, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
        base = cfg if isinstance(cfg, dict) else self._active_cfg()
        filt = (((base.get("scrobble") or {}).get("watch") or {}).get("filters") or {})
        return filt if isinstance(filt, dict) else {}

    def sinks_count(self) -> int:
        try:
            d = getattr(self, "_dispatch", None) or getattr(self, "_dispatcher", None)
            if d is None:
                return len(getattr(self, "_sinks", []) or [])
            sc = getattr(d, "sinks_count", None)
            if callable(sc):
                return int(cast(Any, sc()))
            ds = getattr(d, "_dispatchers", None)
            if isinstance(ds, (list, tuple)):
                return len(ds)
            return len(getattr(d, "_sinks", []) or [])
        except Exception:
            return 0

    def _find_psn(self, o: Any):
        if isinstance(o, dict):
            for k, v in o.items():
                if isinstance(k, str) and k.lower() == "playsessionstatenotification":
                    return v if isinstance(v, list) else [v]
            for v in o.values():
                r = self._find_psn(v)
                if r:
                    return r
        elif isinstance(o, list):
            for v in o:
                r = self._find_psn(v)
                if r:
                    return r
        return None

    def _best_psn_entry(self, psn: Any) -> dict[str, Any] | None:
        if isinstance(psn, dict):
            cand = [psn]
        elif isinstance(psn, list):
            cand = [x for x in psn if isinstance(x, dict)]
        else:
            return None
        if not cand:
            return None

        def _i(v: Any) -> int:
            try:
                return int(v)
            except Exception:
                return 0

        def score(d: dict[str, Any]) -> tuple[int, int]:
            s = 0
            st = str(d.get("state") or "").lower()
            if st == "playing":
                s += 5
            vo = _i(d.get("viewOffset") or d.get("time") or 0)
            if vo > 0:
                s += 4
            dur = _i(d.get("duration") or 0)
            if dur > 0:
                s += 2
            if d.get("ratingKey") or d.get("ratingkey"):
                s += 2
            if d.get("sessionKey"):
                s += 1
            if d.get("guid"):
                s += 1
            return s, vo

        return max(cand, key=score)

    def _normalize_ms(self, off: int | None, dur: int | None, *, milliseconds: bool = False) -> tuple[int | None, int | None]:
        o = _safe_int(off) if off is not None else None
        d = _safe_int(dur) if dur is not None else None
        if o is None and d is None:
            return None, None
        if o is not None and o < 0:
            o = 0
        if milliseconds:
            return o, d
        if d is not None and d > 0:
            # Plex mixes seconds and milliseconds.
            if d < 36000 and o is not None and o < 36000:
                o = o * 1000
                d = d * 1000
            elif d > 36000 and o is not None and 0 < o < 36000:
                o = o * 1000
        return o, d

    def _duration_ms_for(self, rating_key: int | None) -> int | None:
        if not rating_key or not self._plex:
            return None
        now = time.time()
        cached = self._dur_cache.get(int(rating_key))
        if cached and (now - float(cached[1])) < 300.0:
            return int(cached[0])
        try:
            info = self._item_info(int(rating_key))
        except Exception:
            info = None
        d = _safe_int((info or {}).get("duration"))
        if d and d > 0:
            self._dur_cache[int(rating_key)] = (int(d), now)
            return int(d)
        return None

    def _item_info(self, rating_key: int, *, fresh: bool = False) -> dict[str, Any] | None:
        now = time.time()
        with self._item_lock:
            hit = None if fresh else self._item_cache.get(rating_key)
        if hit:
            matched = hit[0].get("ids") or hit[0].get("show_ids")
            if now - hit[1] < (_ITEM_CACHE_TTL if matched else _ITEM_UNMATCHED_TTL):
                return hit[0]
        plex = self._plex
        if not plex:
            return None
        with self._item_lock:
            epoch = self._item_epoch
        it = plex.fetchItem(rating_key)
        if not it:
            return None
        _no_reload(it)
        info: dict[str, Any] = {
            "type": str(getattr(it, "type", "") or "").strip().lower(),
            "title": getattr(it, "title", None),
            "year": getattr(it, "year", None),
            "ids": _ids_from_guids_any(getattr(it, "guids", [])),
            "paths": _item_paths(it),
            "edition": _item_edition(it),
            "section": _item_section(it),
            "duration": _safe_int(getattr(it, "duration", None)),
            "parents": [key for key in (_safe_int(getattr(it, "parentRatingKey", None)), _safe_int(getattr(it, "grandparentRatingKey", None))) if key],
        }
        if info["type"] == "episode":
            try:
                show = it.show()
            except Exception:
                show = None
            if show is not None:
                _no_reload(show)
            info["show_title"] = getattr(show, "title", None) if show else getattr(it, "grandparentTitle", None)
            info["show_ids"] = _ids_from_guids_any(getattr(show, "guids", [])) if show else {}
            try:
                info["season"] = it.seasonNumber
            except Exception:
                pass
            try:
                info["number"] = it.index
            except Exception:
                pass
        with self._item_lock:
            if plex is not self._plex or self._item_epoch != epoch:
                return info
            if len(self._item_cache) >= _ITEM_CACHE_MAX:
                for key, _ in sorted(self._item_cache.items(), key=lambda kv: kv[1][1])[: _ITEM_CACHE_MAX // 4]:
                    self._item_cache.pop(key, None)
            self._item_cache[rating_key] = (info, now)
        return info

    def _forget_changed_items(self, alert: dict[str, Any]) -> None:
        keys = {
            key for key in (_safe_int(entry.get("itemID")) for entry in (alert.get("TimelineEntry") or []) if isinstance(entry, dict))
            if key
        }
        if not keys:
            return
        with self._item_lock:
            self._item_epoch += 1
            for key, (info, _ts) in list(self._item_cache.items()):
                if key in keys or keys.intersection(info.get("parents") or ()):
                    self._item_cache.pop(key, None)

    def _update_best_offset(self, session_key: str, off_ms: int, dur_ms: int) -> None:
        if not session_key or dur_ms <= 0:
            return
        o = max(0, int(off_ms))
        d = int(dur_ms)
        if o > d:
            o = d
        self._best_offset[str(session_key)] = (o, d, time.time())

    def _best_progress_for_session(self, session_key: str | None) -> int | None:
        if not session_key:
            return None
        v = self._best_offset.get(str(session_key))
        if not v:
            return None
        off_ms, dur_ms, ts = v
        if dur_ms <= 0:
            return None
        if (time.time() - float(ts)) > 90.0:
            return None
        try:
            return max(0, min(100, int(round(100 * max(0, min(off_ms, dur_ms)) / float(dur_ms)))))
        except Exception:
            return None

    def _is_seek_jump(self, prev: tuple[int, int, float] | None, off_ms: int, dur_ms: int, now: float) -> tuple[bool, int, float]:
        if not prev:
            return False, 0, 0.0
        try:
            po, pd, pts = int(prev[0]), int(prev[1]), float(prev[2])
            o, d = int(off_ms), int(dur_ms)
            dt = float(now) - pts
        except Exception:
            return False, 0, 0.0
        if d <= 0 or pd <= 0:
            return False, 0, dt
        if dt <= 0.2 or dt > 120.0:
            return False, 0, dt
        if abs(d - pd) > max(2000, int(pd * 0.05)):
            return False, 0, dt
        jump = abs(o - po)
        dt_ms = dt * 1000.0

        if jump >= 20_000 and jump > (dt_ms * 1.6 + 8_000):
            return True, int(jump), dt
        return False, int(jump), dt

    @staticmethod
    def _playback_fingerprint(raw: dict[str, Any], session_key: str | None = None) -> dict[str, str]:
        candidates: list[dict[str, Any]] = []

        def visit(value: Any) -> None:
            if isinstance(value, dict):
                sk = str(value.get("sessionKey") or value.get("session") or "").strip()
                if sk:
                    if session_key is None or sk == str(session_key):
                        candidates.append(value)
                    return
                for key, child in value.items():
                    if not str(key).startswith("_cw_"):
                        visit(child)
            elif isinstance(value, list):
                for child in value:
                    visit(child)

        visit(raw)
        if len(candidates) > 1:
            return {}
        entry = candidates[0] if candidates else raw
        if not candidates and session_key is not None:
            sk = str(entry.get("sessionKey") or entry.get("session") or "").strip()
            if sk and sk != str(session_key):
                return {}
        result = {
            field: str(entry[field]).strip()
            for field in ("ratingKey", "clientIdentifier", "guid", "account")
            if entry.get(field) and str(entry[field]).strip()
        }
        if "ratingKey" not in result:
            key = str(entry.get("ratingkey") or entry.get("itemID") or "").strip()
            match = re.match(r"^/library/metadata/(\d+)", str(entry.get("key") or ""))
            if key:
                result["ratingKey"] = key
            elif match is not None:
                result["ratingKey"] = match.group(1)
        return result

    @staticmethod
    def _playback_conflicts(previous: dict[str, str], current: dict[str, str]) -> bool:
        fields = ("ratingKey", "clientIdentifier", "account")
        if not (previous.get("ratingKey") and current.get("ratingKey")):
            fields += ("guid",)
        return any(previous.get(key) and current.get(key) and previous[key] != current[key] for key in fields)

    def _same_playback(self, previous: dict[str, str], current: dict[str, str]) -> bool:
        return not self._playback_conflicts(previous, current) and any(
            previous.get(key) and previous.get(key) == current.get(key)
            for key in ("ratingKey", "clientIdentifier", "guid")
        )

    def _forget_session(self, sk: str, *, keep_stop: bool = False) -> None:
        self._identity_recovery.pop(sk, None)
        previous = self._last_event.get(sk)
        playback = self._session_playback.get(sk)
        if keep_stop and previous is not None and playback is not None:
            self._stop_fallback[sk] = (previous, dict(playback[0]), playback[1])
        elif not keep_stop:
            self._stop_fallback.pop(sk, None)
        for state in (
            self._session_playback, self._last_event, self._sess_identity_cache,
            self._last_seen, self._last_emit, self._max_seen, self._first_seen,
            self._last_pause_ts, self._last_probe, self._best_offset,
            self._tl_last, self._last_seek_emit, self._identity_miss,
        ):
            state.pop(sk, None)
        if not keep_stop:
            self._identity_logged.pop(sk, None)
        self._stop_sent.discard(sk)
        self._allowed_sessions = {key for key in self._allowed_sessions if key[0] != sk}
        self._pkc_pending = {
            client: pending for client, pending in self._pkc_pending.items()
            if pending.get("session_key") != sk
        }

    def _suspend_session_identity(self, sk: str) -> None:
        previous = self._last_event.get(sk)
        playback = self._session_playback.get(sk)
        self._forget_session(sk)
        if previous is not None and playback is not None:
            self._identity_recovery[sk] = (previous, dict(playback[0]), playback[1])

    def _expire_session_identity(self, sk: str) -> None:
        now = time.time()
        previous = self._session_playback.get(sk)
        if previous and not 0 <= now - previous[1] < SESSION_CONTINUITY_SECONDS:
            self._forget_session(sk)
        fallback = self._stop_fallback.get(sk)
        if fallback and not 0 <= now - fallback[2] < SESSION_CONTINUITY_SECONDS:
            self._stop_fallback.pop(sk, None)
        recovery = self._identity_recovery.get(sk)
        if recovery and not 0 <= now - recovery[2] < SESSION_CONTINUITY_SECONDS:
            self._identity_recovery.pop(sk, None)

    def _playback_rewound(self, sk: str, entry: dict[str, Any]) -> bool:
        offset = _safe_int(entry.get("viewOffset"))
        best = self._best_offset.get(sk)
        return offset is not None and best is not None and offset < best[0]

    def _close_replaced_playback(self, sk: str, ts: float) -> None:
        if not 0 <= time.time() - ts < ACTIVE_PLAYBACK_SECONDS:
            return
        self._emit_closing_stop(sk, "_cw_replaced_stop", "replaced", self._best_progress_for_session(sk))

    @staticmethod
    def _same_item(a: ScrobbleEvent, b: ScrobbleEvent) -> bool:
        if (a.media_type, a.season, a.number) != (b.media_type, b.season, b.number):
            return False
        ia, ib = a.ids or {}, b.ids or {}
        return any(ia.get(k) and str(ia.get(k)) == str(ib.get(k) or "") for k in ("plex", "imdb", "tmdb", "tvdb"))

    def _continued_elsewhere(self, sk: str, base: ScrobbleEvent) -> bool:
        seen = self._last_seen.get(sk, 0.0)
        account = str(base.account or "").strip()
        progress = float(self._last_emit.get(sk, ("start", base.progress))[1])
        return any(
            other != sk
            and self._last_seen.get(other, 0.0) > seen
            and str(ev.account or "").strip() == account
            and self._same_item(ev, base)
            and float(self._last_emit.get(other, ("start", ev.progress))[1]) >= progress
            for other, ev in list(self._last_event.items())
        )

    def _note_play_state(self, sk: str, item: Any, progress: float, playing: bool, stopped: bool) -> tuple[float, bool]:
        state = self._play_state.pop(sk, None)
        if state is None or state[0] != item or (state[3] and not stopped):
            state = (item, progress, False, False)
        state = (item, min(progress, state[1]), state[2] or playing, state[3] or stopped)
        self._play_state[sk] = state
        while len(self._play_state) > CLOSED_SESSIONS_MAX:
            self._play_state.pop(next(iter(self._play_state)))
        return state[1], state[2]

    def _crosswatch_progress_write(self, ev: ScrobbleEvent, rating_key: Any, server_uuid: Any) -> bool:
        state = self._play_state.get(str(ev.session_key or ""))
        if state is not None and state[2]:
            return False
        now = time.time()
        return written_by_crosswatch("plex", server_uuid or ev.server_uuid, rating_key, now, now)

    def _remember_closed(self, sk: str, ev: ScrobbleEvent) -> None:
        self._vanished_closed.pop(sk, None)
        self._vanished_closed[sk] = ev
        while len(self._vanished_closed) > CLOSED_SESSIONS_MAX:
            self._vanished_closed.pop(next(iter(self._vanished_closed)))

    def _emit_closing_stop(
        self, sk: str, marker: str, reason: str, progress: int | None, expected: ScrobbleEvent | None = None,
        *, continued: bool = False,
    ) -> bool:
        with self._stop_lock:
            base = self._last_event.get(sk)
            if not isinstance(base, ScrobbleEvent) or sk in self._stop_sent or self._stop.is_set():
                return False
            if expected is not None and (
                base is not expected or time.time() - self._last_seen.get(sk, 0.0) < VANISHED_GRACE_SECONDS
            ):
                return False
            self._stop_sent.add(sk)
            state = self._play_state.get(sk)
            if state is not None:
                self._play_state[sk] = (state[0], state[1], state[2], True)
            if expected is not None:
                self._remember_closed(sk, base)
            seen = self._last_seen.get(sk, 0.0)
            changes: dict[str, Any] = {"action": "stop", "raw": {**(base.raw or {}), marker: True}}
            best = self._best_offset.get(sk)
            if progress is not None and best:
                changes.update(progress=progress, position_ms=best[0], duration_ms=best[1])
            else:
                changes["progress"] = self._last_emit.get(sk, ("start", base.progress))[1]
            ev = ScrobbleEvent(**{**base.__dict__, **changes})
            if continued:
                self._clear_currently_watching(ev)
                self._dbg(f"session continued elsewhere sess={sk}; closed without stop")
                return True
        accepted = bool(self._dispatch.dispatch(ev))
        with self._stop_lock:
            if self._last_event.get(sk) is not base or self._last_seen.get(sk, 0.0) != seen:
                return accepted
            if not accepted:
                if expected is not None:
                    self._clear_currently_watching(ev)
                return False
            try:
                _cw_update("plex", ev, duration_ms=ev.duration_ms, provider_instance=str(self._instance_id or "default"))
            except Exception:
                pass
            self._last_emit[sk] = ("stop", ev.progress)
        self._log(f"event stop {ev.media_type} user={_mask_account(ev.account)} p={ev.progress} sess={sk} reason={reason}")
        return True

    def _close_vanished_sessions(self) -> None:
        now = time.time()
        if not self._plex or self._stop.is_set() or now - self._vanished_scan_ts < VANISHED_SCAN_SECONDS:
            return
        self._vanished_scan_ts = now
        candidates = [
            (sk, base) for sk, base in list(self._last_event.items())
            if sk not in self._stop_sent and now - self._last_seen.get(sk, 0.0) >= VANISHED_GRACE_SECONDS
        ]
        if not candidates:
            return
        try:
            el: Any = self._plex.query("/status/sessions")
        except Exception:
            return
        if el is None or getattr(el, "tag", None) != "MediaContainer":
            return
        rows = list(el)
        try:
            if int(el.get("size")) != len(rows):
                return
        except (TypeError, ValueError):
            return
        listed: dict[str, str] = {}
        for v in rows:
            if v.tag != "Video":
                continue
            vk = str(v.get("sessionKey") or "").strip()
            if not vk:
                return
            listed[vk] = str(v.get("ratingKey") or "").strip()
        for sk, base in candidates:
            rk = str((base.ids or {}).get("plex") or "").strip()
            if sk in listed and (not rk or not listed[sk] or listed[sk] == rk):
                continue
            try:
                self._emit_closing_stop(
                    sk, "_cw_vanished_stop", "session_ended", None, expected=base,
                    continued=self._continued_elsewhere(sk, base),
                )
            except Exception as e:
                self._log(f"closing ended session failed sess={sk}: {e}", "ERROR")

    def _prepare_session(self, sk: str, fingerprint: dict[str, str], action: str, entry: dict[str, Any] | None = None) -> None:
        self._expire_session_identity(sk)
        replaced = self._session_playback.get(sk)
        if replaced and not self._same_playback(replaced[0], fingerprint) and not any(
            replaced[0].get(key) and fingerprint.get(key) and replaced[0][key] != fingerprint[key]
            for key in ("clientIdentifier", "account")
        ):
            self._close_replaced_playback(sk, replaced[1])
        if entry is not None and self._playback_rewound(sk, entry):
            self._suspend_session_identity(sk)
        now = time.time()
        previous = self._session_playback.get(sk)
        if previous:
            old, ts = previous
            matching = self._same_playback(old, fingerprint)
            recent = 0 <= now - ts < ACTIVE_PLAYBACK_SECONDS
            last_action = self._last_emit.get(sk, (None, None))[0]
            if not matching:
                self._forget_session(sk)
            elif action == "start" and not recent and (sk in self._last_event or sk in self._sess_identity_cache):
                self._forget_session(sk, keep_stop=True)
            else:
                fingerprint = {**old, **fingerprint}
                if action == "start" and last_action in ("pause", "stop"):
                    self._sess_identity_cache.pop(sk, None)
                now = ts
        self._session_playback[sk] = (fingerprint, now)

    def _can_inherit_identity(self, sk: str, entry: dict[str, Any], *, action: str = "start") -> bool:
        previous = self._session_playback.get(sk)
        base = self._last_event.get(sk)
        if previous is None or base is None or not base.account:
            return False
        fingerprint, ts = previous
        if (
            self._last_emit.get(sk, (None, None))[0] != action
            or not 0 <= time.time() - ts < ACTIVE_PLAYBACK_SECONDS
            or not self._same_playback(fingerprint, self._playback_fingerprint(entry, sk))
            or self._playback_rewound(sk, entry)
        ):
            return False
        cached = self._sess_identity_cache.get(sk)
        if cached and str(cached.get("name") or "").strip() != str(base.account).strip():
            return False
        offset = _safe_int(entry.get("viewOffset"))
        duration = _safe_int(entry.get("duration"))
        best = self._best_offset.get(sk)
        if duration is None and best:
            duration = best[1]
        if offset is not None and duration is not None:
            is_seek, _, _ = self._is_seek_jump(best, offset, duration, time.time())
            if is_seek:
                return False
        return True

    def _progress_matches_session(self, sk: str, entry: dict[str, Any], *, verify_user: bool = False) -> bool:
        self._expire_session_identity(sk)
        recovery = self._identity_recovery.get(sk)
        if recovery is not None:
            base, fingerprint, _ = recovery
            current = self._playback_fingerprint(entry, sk)
            if not self._same_playback(fingerprint, current):
                self._forget_session(sk)
                return False
            ident = self._resolve_session_identity(sk, current, allow_stale=False)
            if not ident:
                return False
            candidate = self._event_with_session_identity(base, ident)
            if candidate.account != base.account or not self._accepts_user(candidate):
                self._forget_session(sk)
                self._sess_identity_cache[sk] = ident
                return False
            self._identity_recovery.pop(sk, None)
            self._last_event[sk] = candidate
            self._last_emit[sk] = (candidate.action, candidate.progress)
            self._session_playback[sk] = ({**fingerprint, **current}, time.time())
        previous = self._session_playback.get(sk)
        if not previous:
            return False
        fingerprint, ts = previous
        current = self._playback_fingerprint(entry, sk)
        if not 0 <= time.time() - ts < ACTIVE_PLAYBACK_SECONDS or not self._same_playback(fingerprint, current):
            return False
        if not verify_user or not self._needs_user_resolution() or self._shared_instance_identity():
            return True
        base = self._last_event.get(sk)
        if base is None or self._last_emit.get(sk, (None, None))[0] == "stop":
            return False
        if self._can_inherit_identity(sk, entry):
            return self._accepts_user(base)
        rewound = self._playback_rewound(sk, entry)
        if rewound:
            self._sess_identity_cache.pop(sk, None)
        ident = self._resolve_session_identity(sk, current, allow_stale=False)
        if not ident:
            if rewound:
                self._suspend_session_identity(sk)
            return False
        candidate = self._event_with_session_identity(base, ident)
        if candidate.account != base.account:
            self._forget_session(sk)
            self._sess_identity_cache[sk] = ident
            return False
        return self._accepts_user(candidate)

    def _emit_seek_update(self, session_key: str, pct: int, cfg: dict[str, Any], src: str) -> None:
        sk = str(session_key or "").strip()
        if not sk:
            return
        base = self._last_event.get(sk)
        if not isinstance(base, ScrobbleEvent) or base.action != "start":
            return
        try:
            pct_i = int(pct)
        except Exception:
            return
        if pct_i < 0 or pct_i > 100:
            return
        if abs(pct_i - int(base.progress)) < 1:
            return
        now = time.time()
        last_ts = float(self._last_seek_emit.get(sk, 0.0) or 0.0)
        if (now - last_ts) < 1.0:
            return
        sup_at = _watch_suppress_start_at(cfg)
        if pct_i >= int(sup_at):
            return
        last = self._last_emit.get(sk)
        if last and last[0] == "start" and abs(pct_i - int(last[1])) < 1:
            return
        raw = dict(base.raw or {})
        raw["_cw_seek"] = True
        raw["_cw_seek_src"] = str(src or "timeline")
        raw["_cw_seek_ts"] = now
        ev2 = ScrobbleEvent(**{**base.__dict__, "progress": pct_i, "raw": raw})
        with self._stop_lock:
            if sk in self._stop_sent or self._last_event.get(sk) is not base:
                return
            self._last_seek_emit[sk] = now
            self._last_seen[sk] = now
            self._last_emit[sk] = ("start", pct_i)
            self._max_seen[sk] = max(pct_i, self._max_seen.get(sk, 0))
            state = self._play_state.get(sk)
            if state is not None:
                self._play_state[sk] = (state[0], min(pct_i, state[1]), state[2], state[3])
        accepted = bool(self._dispatch.dispatch(ev2))
        if not accepted:
            self._throttled_route_filtered_log(ev2, "seek update", dispatched=True)
            self._clear_currently_watching(ev2)
            return
        with self._stop_lock:
            if sk in self._stop_sent or self._last_event.get(sk) is not base:
                return
            try:
                _cw_update("plex", ev2, provider_instance=str(self._instance_id or "default"))
            except Exception:
                pass
        self._log(f"seek update p={pct_i}% sess={ev2.session_key}", "DEBUG")

    # Ingest progress from PSN, TimelineEntry, and ProgressNotification alerts.
    def _ingest_progress_from_alert(self, alert: dict[str, Any], cfg: dict[str, Any] | None = None, *, verified_session: str | None = None) -> None:
        cfg = cfg or _cfg()
        psn = alert.get("PlaySessionStateNotification")
        best_psn = self._best_psn_entry(psn)
        psn_sk = str(best_psn.get("sessionKey") or "").strip() if isinstance(best_psn, dict) else ""
        if isinstance(best_psn, dict) and self._progress_matches_session(psn_sk, best_psn, verify_user=psn_sk != verified_session):
            sk = psn_sk
            rk = _safe_int(best_psn.get("ratingKey") or best_psn.get("ratingkey"))
            off = best_psn.get("viewOffset")
            if off is None:
                off = best_psn.get("time")
            dur = best_psn.get("duration")
            o, d = self._normalize_ms(_safe_int(off), _safe_int(dur), milliseconds=best_psn.get("viewOffset") is not None)
            if d is None or d <= 0:
                d = self._duration_ms_for(rk)
            if sk and o is not None and d is not None and d > 0:
                now = time.time()
                try:
                    o_i, d_i = int(o), int(d)
                except Exception:
                    o_i, d_i = None, None
                if o_i is not None and d_i is not None:
                    prev = self._best_offset.get(sk)
                    is_seek, _jump, _dt = self._is_seek_jump(prev, o_i, d_i, now)
                    if is_seek:
                        try:
                            pct = int(round(100 * max(0, min(o_i, d_i)) / float(d_i)))
                            pct = max(0, min(100, pct))
                            self._emit_seek_update(sk, pct, cfg, 'psn')
                        except Exception:
                            pass
                    self._update_best_offset(sk, o_i, d_i)

        for key in ("TimelineEntry", "ProgressNotification"):
            data = alert.get(key)
            items: list[dict[str, Any]] = []
            if isinstance(data, dict):
                items = [data]
            elif isinstance(data, list):
                items = [x for x in data if isinstance(x, dict)]
            for entry in items:
                sk = str(entry.get("sessionKey") or entry.get("session") or "").strip()
                if not sk or not self._progress_matches_session(sk, entry, verify_user=sk != verified_session):
                    continue
                off = entry.get("viewOffset")
                if off is None:
                    off = entry.get("time")
                dur = entry.get("duration")
                o, d = self._normalize_ms(_safe_int(off), _safe_int(dur))
                if o is None or d is None or d <= 0:
                    continue
                self._update_best_offset(sk, o, d)
                try:
                    o_i, d_i = int(o), int(d)
                    pct = int(round(100 * max(0, min(o_i, d_i)) / float(d_i)))
                    pct = max(0, min(100, pct))
                except Exception:
                    continue
                now = time.time()
                prev = self._tl_last.get(sk)
                self._tl_last[sk] = (pct, o_i, d_i, now)
                if prev:
                    pp, po, pd, pts = prev
                    is_seek, _jump, _dt = self._is_seek_jump((int(po), int(pd), float(pts)), o_i, d_i, now)
                    if is_seek:
                        self._emit_seek_update(sk, pct, cfg, key.lower())


    def _plex_section_id(self, ev: ScrobbleEvent) -> str | None:
        raw = ev.raw or {}
        psn = self._find_psn(raw)
        if isinstance(psn, list) and psn:
            n = psn[0] or {}
            if isinstance(n, dict):
                for k in ("librarySectionID", "librarySectionId", "sectionID", "sectionId"):
                    v = n.get(k)
                    if v is not None:
                        s = str(v).strip()
                        if s:
                            return s
        if isinstance(raw, dict):
            for k in ("librarySectionID", "librarySectionId", "sectionID", "sectionId"):
                v = raw.get(k)
                if v is not None:
                    s = str(v).strip()
                    if s:
                        return s

        rk = self._find_rating_key(raw if isinstance(raw, dict) else {})
        if rk is None or not self._plex:
            return None
        try:
            info = self._item_info(int(rk))
        except Exception:
            info = None
        return (info or {}).get("section")

    def _passes_filters(self, ev: ScrobbleEvent) -> bool:
        sk = str(ev.session_key) if ev.session_key is not None else None
        cache_key: tuple[str, str, str] | None = None
        if sk:
            cache_key = (sk, _norm_user(ev.account or ""), str(ev.server_uuid or "").strip())

        cfg = self._active_cfg()

        ignore_reason = event_ignore_reason(ev, cfg)
        if ignore_reason:
            log_media_filter_drop(ev, ignore_reason)
            if cache_key:
                self._allowed_sessions.discard(cache_key)
            return False

        # # A whitelist must be validated per event
        libs = _as_set_str((((cfg.get("plex") or {}).get("scrobble") or {}).get("libraries")))
        if libs:
            sid = self._plex_section_id(ev)
            if not sid or sid not in libs:
                if cache_key:
                    self._allowed_sessions.discard(cache_key)
                return False

        if cache_key and cache_key in self._allowed_sessions:
            return True

        def _allow() -> bool:
            if cache_key:
                self._allowed_sessions.add(cache_key)
            return True

        filt = self._active_watch_filters(cfg)
        if bool(filt.get("ignore_live_tv_dvr")) and _is_live_tv_dvr_event(ev):
            return False

        return _allow()

    def _find_rating_key(self, raw: dict[str, Any]) -> int | None:
        if not isinstance(raw, dict):
            return None
        psn = raw.get("PlaySessionStateNotification")
        best = self._best_psn_entry(psn)
        if isinstance(best, dict):
            rk = best.get("ratingKey") or best.get("ratingkey")
            return _safe_int(rk) if rk is not None else None
        for v in raw.values():
            if isinstance(v, dict) and ("ratingKey" in v or "ratingkey" in v):
                return _safe_int(v.get("ratingKey") or v.get("ratingkey"))
        return None

    def _accepts_user(self, ev: ScrobbleEvent) -> bool:
        try:
            fn = getattr(self._dispatch, "accepts_user", None)
            return bool(fn(ev)) if callable(fn) else True
        except Exception:
            return True

    def _instance_display(self) -> str:
        inst = str(self._instance_id or "").strip() or "default"
        if self._instance_label is None:
            label = ""
            try:
                cfg = self._cfg_provider() or {}
                label = sanitize_instance_label(get_instance_block(cfg, "plex", inst).get("label"))
            except Exception:
                label = ""
            self._instance_label = label or inst
        return self._instance_label

    def _plex_tv_headers(self, cfg: dict[str, Any], token: str) -> dict[str, str]:
        px = cfg.get("plex") or {}
        client_id = str(px.get("client_id") or "").strip() or stable_client_id()
        return {
            "X-Plex-Token": token,
            "X-Plex-Client-Identifier": client_id,
            "X-Plex-Product": "CrossWatch",
            "X-Plex-Platform": "CrossWatch",
            "X-Plex-Version": app_version(),
            "User-Agent": http_user_agent("Plex", override_env="CW_PLEX_UA"),
        }

    def _server_is_owned(self, cfg: dict[str, Any], token: str, machine_id: str) -> bool | None:
        try:
            r = requests.get(
                "https://plex.tv/api/resources",
                params={"includeHttps": 1, "includeRelay": 1},
                headers={**self._plex_tv_headers(cfg, token), "Accept": "application/xml"},
                timeout=6,
            )
            r.raise_for_status()
            for dev in list(ET.fromstring(r.text or "")):
                attrs = dev.attrib or {}
                cid = str(attrs.get("clientIdentifier") or attrs.get("machineIdentifier") or "").strip().lower()
                if cid == machine_id:
                    return str(attrs.get("owned") or "").strip().lower() in ("1", "true")
        except Exception as e:
            self._dbg(f"account context: resources lookup failed: {e}")
            return None
        self._dbg(f"account context: server {machine_id} not listed for this token")
        return None

    def _plex_tv_identity(self, cfg: dict[str, Any], token: str) -> dict[str, str] | None:
        try:
            r = requests.get(
                "https://plex.tv/api/v2/user",
                headers={**self._plex_tv_headers(cfg, token), "Accept": "application/json"},
                timeout=6,
            )
            r.raise_for_status()
            data = r.json() or {}
        except Exception as e:
            self._dbg(f"account context: identity lookup failed: {e}")
            return None
        name = str(data.get("username") or data.get("title") or "").strip()
        if not name:
            return None
        return {"name": name, "user_id": str(data.get("id") or "").strip()}

    def _refresh_account_context(self) -> None:
        self._account_ctx = None
        self._instance_label = None
        cfg = self._active_cfg()
        px = cfg.get("plex") or {}
        token = str(px.get("account_token") or px.get("token") or "").strip()
        try:
            mid = str(getattr(self._plex, "machineIdentifier", "") or "").strip().lower()
        except Exception:
            mid = ""
        if not token or not mid:
            return

        owned = self._server_is_owned(cfg, token, mid)
        if owned:
            self._log("Owner Plex token; session lookup active", "INFO")
            return
        if owned is None:
            self._log(
                "Could not determine Plex server ownership; falling back to session lookup",
                "WARNING",
            )
            return

        ident = self._plex_tv_identity(cfg, token)
        if not ident:
            self._log(
                "Shared Plex token detected but plex.tv identity lookup failed; "
                "falling back to session lookup",
                "WARNING",
            )
            return

        self._account_ctx = {"owned": False, "name": ident["name"], "user_id": ident["user_id"]}
        self._log(
            f"Shared Plex token; scrobbling as {_mask_account(ident['name'])} "
            f"(user_id={ident['user_id'] or '-'}), skipping session lookup",
            "INFO",
        )

    def _shared_instance_identity(self) -> dict[str, Any] | None:
        ctx = self._account_ctx
        if not isinstance(ctx, dict) or ctx.get("owned") is not False:
            return None
        name = str(ctx.get("name") or "").strip()
        if not name:
            return None
        return {
            "name": name,
            "user_name": name,
            "user_username": name,
            "user_id": str(ctx.get("user_id") or ""),
            "account_name": "",
            "account_id": "",
            "account_uuid": "",
        }

    def _needs_user_resolution(self) -> bool:
        try:
            fn = getattr(self._dispatch, "needs_user_resolution", None)
            return bool(fn()) if callable(fn) else True
        except Exception:
            return True

    def _log_identity(self, msg: str, throttle_key: str | None = None) -> None:
        if throttle_key is not None:
            now = time.time()
            if now - self._identity_log_ts.get(throttle_key, 0.0) < 30.0:
                return
            self._identity_log_ts[throttle_key] = now
        self._dbg(msg)

    def _resolve_session_identity(self, session_key: str | None, fingerprint: dict[str, str] | None = None, *, allow_stale: bool = True) -> dict[str, Any] | None:
        self._no_sessions_access = False
        if not (self._plex and session_key):
            return None
        sk = str(session_key).strip()
        if not sk:
            return None
        fingerprint = fingerprint or {}
        now = time.time()
        cache = getattr(self, "_sess_identity_cache", None)
        stale_hit = None
        stale_age = None
        if isinstance(cache, dict):
            hit = cache.get(sk)
            if isinstance(hit, dict) and self._same_playback(hit.get("fingerprint") or {}, fingerprint):
                try:
                    stale_age = now - float(hit.get("ts") or 0.0)
                except Exception:
                    stale_age = None
                stale_hit = hit
                if stale_age is not None and 0 <= stale_age < 15.0:
                    return hit
        t0 = time.time()

        def _ms() -> int:
            return int((time.time() - t0) * 1000)

        now = time.time()
        try:
            el: Any = self._plex.query("/status/sessions")
            if el is None or not hasattr(el, "iter"):
                self._log_identity(
                    f"identity unresolved sess={sk} reason=bad_response "
                    f"in={_ms()}ms",
                    f"bad|{sk}",
                )
                return None

            def _has_identity(d: dict[str, Any] | None) -> bool:
                return bool(
                    d
                    and any(
                        str(d.get(k) or "").strip()
                        for k in ("name", "user_name", "user_id", "account_name", "account_id", "account_uuid")
                    )
                )

            ident: dict[str, Any] | None = None
            for v in el.iter("Video"):
                vk = str(v.get("sessionKey") or "").strip()
                if not vk:
                    continue
                user_name = ""
                user_username = ""
                user_id = ""
                acc_name = ""
                acc_id = ""
                acc_uuid = ""

                u = v.find("User")
                if u is not None:
                    user_id = str(u.get("id") or "").strip()
                    user_username = str(u.get("username") or "").strip()
                    for attr in ("title", "name", "username"):
                        val = u.get(attr)
                        if val:
                            user_name = str(val).strip()
                            break

                acc = v.find("Account")
                if acc is not None:
                    acc_id = str(acc.get("id") or "").strip()
                    acc_uuid = str(acc.get("uuid") or "").strip().lower()
                    for attr in ("title", "name", "username"):
                        val = acc.get(attr)
                        if val:
                            acc_name = str(val).strip()
                            break

                player = v.find("Player")
                row_fingerprint = self._playback_fingerprint(dict(v.attrib))
                if player is not None:
                    client = str(player.get("machineIdentifier") or player.get("clientIdentifier") or "").strip()
                    if client:
                        row_fingerprint["clientIdentifier"] = client
                if vk == sk:
                    if self._playback_conflicts(row_fingerprint, fingerprint):
                        stale_hit = None
                        if isinstance(cache, dict):
                            cache.pop(vk, None)
                        continue
                    row_fingerprint = {**fingerprint, **row_fingerprint}
                row: dict[str, Any] = {
                    "fingerprint": row_fingerprint,
                    "name": user_name or acc_name,
                    "user_name": user_name,
                    "user_username": user_username,
                    "user_id": user_id,
                    "account_name": acc_name,
                    "account_id": acc_id,
                    "account_uuid": acc_uuid,
                    "ts": now,
                }
                if vk == sk:
                    ident = row
                if _has_identity(row) and isinstance(cache, dict):
                    cache[vk] = row

            has_identity = _has_identity(ident)
            if ident and has_identity:
                self._identity_miss.pop(sk, None)
                sig = "|".join(
                    str(ident.get(k) or "")
                    for k in ("name", "user_name", "user_id", "account_id", "account_uuid")
                )
                if self._identity_logged.get(sk) != sig:
                    self._identity_logged[sk] = sig
                    self._log_identity(
                        f"identity resolved sess={sk} user={_mask_account(ident.get('name'))} "
                        f"user_id={ident.get('user_id') or '-'} account_id={ident.get('account_id') or '-'} "
                        f"in={_ms()}ms"
                    )
                return ident
            if allow_stale and isinstance(stale_hit, dict) and stale_age is not None and 0 <= stale_age < SESSION_CONTINUITY_SECONDS:
                self._identity_miss.pop(sk, None)
                self._log_identity(
                    f"identity stale sess={sk} user={_mask_account(stale_hit.get('name'))} "
                    f"age={int(stale_age)}s reason=session_not_listed in={_ms()}ms",
                    f"stale|{sk}",
                )
                return stale_hit
            misses = self._identity_miss.get(sk, 0) + 1
            self._identity_miss[sk] = misses
            if misses == 2:
                self._log_identity(
                    f"identity unresolved sess={sk} reason=session_not_listed "
                    f"misses={misses} in={_ms()}ms"
                )
            return None
        except Exception as e:
            reason = "sessions_error"
            try:
                msg = str(e).lower()
                if any(k in msg for k in ("401", "403", "unauthorized", "forbidden")):
                    self._no_sessions_access = True
                    reason = "sessions_forbidden"
            except Exception:
                pass
            if allow_stale and isinstance(stale_hit, dict) and stale_age is not None and 0 <= stale_age < SESSION_CONTINUITY_SECONDS:
                self._log_identity(
                    f"identity stale sess={sk} user={_mask_account(stale_hit.get('name'))} "
                    f"age={int(stale_age)}s reason={reason} in={_ms()}ms",
                    f"stale|{sk}",
                )
                return stale_hit
            self._log_identity(
                f"identity unresolved sess={sk} reason={reason} err={e} in={_ms()}ms",
                f"err|{sk}",
            )
            return None

    def _user_aliases(self, user_id: str) -> list[str]:
        if not user_id.isdigit() or int(user_id) <= 0:
            return []
        plex_cfg = self._active_cfg().get("plex") or {}
        token = str(plex_cfg.get("account_token") or plex_cfg.get("token") or "").strip()
        scope = (str(plex_cfg.get("server_url") or ""), token)
        if self._user_alias_scope != scope:
            self._user_alias_scope = scope
            self._user_alias_cache = {}
            self._user_alias_expires = 0.0
        if not token:
            return []
        now = time.monotonic()
        if now >= self._user_alias_expires:
            aliases: dict[str, list[str]] = {}
            for fetch in (fetch_cloud_home_users, fetch_cloud_account_users):
                try:
                    rows = fetch(token, timeout=3.0)
                except Exception:
                    continue
                for row in rows:
                    uid = str(row.get("id") or "").strip()
                    username = str(row.get("username") or "").strip()
                    if uid.isdigit() and username:
                        names = aliases.setdefault(str(int(uid)), [])
                        if username not in names:
                            names.append(username)
            self._user_alias_cache = aliases
            self._user_alias_expires = now + (300.0 if aliases else 60.0)
        return list(self._user_alias_cache.get(str(int(user_id)), []))

    def _event_with_session_identity(self, ev: ScrobbleEvent, ident: dict[str, Any] | None) -> ScrobbleEvent:
        if not isinstance(ident, dict):
            return ev
        clean_ident: dict[str, Any] = {
            "name": str(ident.get("name") or "").strip(),
            "user_name": str(ident.get("user_name") or "").strip(),
            "user_id": str(ident.get("user_id") or "").strip(),
            "account_name": str(ident.get("account_name") or "").strip(),
            "account_id": str(ident.get("account_id") or "").strip(),
            "account_uuid": str(ident.get("account_uuid") or "").strip().lower(),
        }
        if not any(clean_ident.values()):
            return ev
        username = str(ident.get("user_username") or "").strip()
        clean_ident["user_aliases"] = [username] if username else self._user_aliases(clean_ident["user_id"])
        raw = dict(ev.raw or {})
        raw["_cw_session_identity"] = clean_ident
        account = clean_ident["name"] or ev.account
        if account == ev.account and raw == (ev.raw or {}):
            return ev
        return ScrobbleEvent(**{**ev.__dict__, "account": account, "raw": raw})

    def _event_with_unresolved_user_fallback(self, ev: ScrobbleEvent) -> ScrobbleEvent:
        if str(ev.account or "").strip():
            return ev
        raw = dict(ev.raw or {})
        raw["_cw_sessions_access_unavailable"] = True
        return ScrobbleEvent(**{**ev.__dict__, "raw": raw})

    def _needs_pkc_support(self) -> bool:
        try:
            fn = getattr(self._dispatch, "needs_pkc_support", None)
            return bool(fn()) if callable(fn) else False
        except Exception:
            return False

    @staticmethod
    def _psn_has_item(entry: dict[str, Any]) -> bool:
        return any(str(entry.get(k) or "").strip() for k in ("ratingKey", "ratingkey", "key", "guid"))

    def _drop_itemless_event(self, ev: ScrobbleEvent, entry: dict[str, Any]) -> None:
        sk = str(ev.session_key or "").strip()
        self._expire_session_identity(sk)
        prev = self._last_event.get(sk) if sk else None
        fallback = self._stop_fallback.get(sk) if sk else None
        if prev is None and fallback:
            prev = fallback[0]
        if ev.action == "stop" and isinstance(prev, ScrobbleEvent):
            if sk in self._last_event:
                with self._stop_lock:
                    self._stop_sent.add(sk)
            client = str(entry.get("clientIdentifier") or "").strip()
            if client and self._needs_pkc_support():
                self._pkc_pending[client] = {
                    "session_key": sk,
                    "view_offset": _safe_int(entry.get("viewOffset")),
                    "event": prev,
                    "ts": time.time(),
                }
            self._clear_currently_watching(prev)
        self._dbg(f"drop '{ev.action}' without item sess={sk or '?'}")

    def _pkc_merged_stop(self, ev: ScrobbleEvent, entry: dict[str, Any]) -> ScrobbleEvent:
        client = str(entry.get("clientIdentifier") or "").strip()
        pending = self._pkc_pending.pop(client, None) if client else None
        if not isinstance(pending, dict):
            return ev
        sk = str(ev.session_key or "").strip()
        origin = str(pending.get("session_key") or "")
        prev = pending.get("event")
        offset = pending.get("view_offset")
        if (
            not isinstance(prev, ScrobbleEvent)
            or not sk
            or sk == origin
            or sk in self._last_emit
            or offset is None
            or _safe_int(entry.get("viewOffset")) != offset
            or time.time() - float(pending.get("ts") or 0.0) > 2.0
            or not self._same_playback(self._playback_fingerprint(prev.raw or {}, prev.session_key), self._playback_fingerprint(entry))
        ):
            return ev
        raw = dict(ev.raw or {})
        ident = (prev.raw or {}).get("_cw_session_identity")
        if isinstance(ident, dict):
            raw["_cw_session_identity"] = dict(ident)
        raw["_cw_pkc_merge"] = {"session_key": origin, "stop_session_key": sk}
        self._dbg(f"PlexKodiConnect stop merged sess={origin} from sess={sk} user={_mask_account(prev.account)}")
        return ScrobbleEvent(**{**ev.__dict__, "account": prev.account, "session_key": origin, "raw": raw})

    def _enrich_event_with_plex(self, ev: ScrobbleEvent) -> ScrobbleEvent | None:
        try:
            if not self._plex:
                return ev
            rk = self._find_rating_key(ev.raw or {})
            if not rk:
                return ev

            info = self._item_info(int(rk), fresh=ev.action == "stop")
            if not info:
                return ev

            media_type = str(info.get("type") or ev.media_type).strip().lower()
            if media_type not in _ALLOWED_WATCH_TYPES:
                self._dbg(f"drop unsupported plex media type '{media_type}' rk={rk} sess={ev.session_key}")
                return None
            title = info.get("title")
            year = info.get("year")
            ids_raw: dict[str, Any] = dict(ev.ids or {}, plex=int(rk))
            ids_raw.update(info.get("ids") or {})
            ids = _normalize_ids(ids_raw)
            raw = dict(ev.raw or {})
            if info.get("paths"):
                raw["_cw_file_paths"] = list(info["paths"])
            if info.get("edition"):
                raw["_cw_edition_title"] = info["edition"]
            season, number = ev.season, ev.number
            if media_type == "episode":
                title = info.get("show_title") or title
                season = info["season"] if "season" in info else season
                number = info["number"] if "number" in info else number
                for k, v in (info.get("show_ids") or {}).items():
                    ids.setdefault(f"{k}_show", str(v))
                if not ids.get("tmdb_show"):
                    known = {key: ids.get(f"{key}_show") for key in ("imdb", "tvdb")}
                    tmdb_show = show_tmdb_id(self._active_cfg(), known, ids)
                    if tmdb_show:
                        ids["tmdb_show"] = str(tmdb_show)

            return ScrobbleEvent(
                action=ev.action,
                media_type=("episode" if media_type == "episode" else "movie"),
                ids=ids,
                title=title,
                year=year,
                season=season,
                number=number,
                progress=ev.progress,
                account=ev.account,
                server_uuid=ev.server_uuid,
                session_key=ev.session_key,
                raw=raw,
            )
        except Exception:
            return ev

    def _probe_session_progress(self, ev: ScrobbleEvent) -> int | None:
        sid = str(ev.session_key or "").strip()
        if not sid:
            return None
        try:
            if not self._plex:
                return None
            sessions = self._plex.sessions()
        except Exception:
            return None

        rk = str((ev.ids or {}).get("plex") or "")
        tgt = None

        for v in sessions:
            try:
                if str(getattr(v, "sessionKey", "")) == sid and (not rk or str(getattr(v, "ratingKey", "")) == rk):
                    tgt = v
                    break
            except Exception:
                pass

        if not tgt:
            return None

        d = getattr(tgt, "duration", None)
        vo = getattr(tgt, "viewOffset", None)
        try:
            d = int(d) if d is not None else None
            vo = int(vo) if vo is not None else None
        except Exception:
            return None
        if not d or vo is None:
            return None
        return int(round(100 * max(0, min(vo, d)) / float(d)))

    def _throttled_filtered_log(self, ev: ScrobbleEvent) -> None:
        key = f"{ev.account}|{ev.server_uuid}|{ev.session_key or self._find_rating_key(ev.raw or {}) or '?'}"
        now = time.time()
        last = self._filtered_ts.get(key, 0.0)
        if now - last >= 30.0:
            self._dbg(f"event filtered: user={_mask_account(ev.account)} server={ev.server_uuid} sess={ev.session_key}")
            self._filtered_ts[key] = now

    def _throttled_route_filtered_log(self, ev: ScrobbleEvent, kind: str = "event", *, dispatched: bool = False) -> None:
        if not dispatched and not str(ev.account or "").strip():
            return
        outcome = "not delivered" if dispatched else "filtered"
        key = f"{outcome}|{kind}|{ev.account}|{ev.server_uuid}|{ev.session_key or self._find_rating_key(ev.raw or {}) or '?'}"
        if key in self._route_filtered_ts:
            return
        self._route_filtered_ts[key] = time.time()
        self._dbg(f"{kind} {outcome} by route dispatcher: user={_mask_account(ev.account)} server={ev.server_uuid} sess={ev.session_key}")

    def _clear_currently_watching(self, ev: ScrobbleEvent) -> None:
        try:
            _cw_update_payload(
                "plex",
                str(ev.media_type),
                ev.title or "",
                ev.year,
                ev.season,
                ev.number,
                ev.progress,
                True,
                state="stopped",
                clear_on_stop=True,
                ids=ev.ids,
                session_key=ev.session_key,
                provider_instance=str(self._instance_id or "default"),
            )
        except Exception:
            pass

    def _manual_mark_identity(self, cfg: dict[str, Any]) -> dict[str, Any]:
        shared = self._shared_instance_identity()
        if shared:
            return shared
        try:
            block = get_instance_block(cfg, "plex", str(self._instance_id or "default"))
        except Exception:
            block = cfg.get("plex") or {}
        name = str((block or {}).get("username") or "").strip()
        if not name:
            return {}
        return {
            "name": name,
            "user_name": name,
            "user_username": name,
            "account_id": str((block or {}).get("account_id") or "").strip(),
        }

    def _mark_fingerprint(self, cfg: dict[str, Any]) -> tuple[str, ...]:
        try:
            block = get_instance_block(cfg, "plex", str(self._instance_id or "default"))
        except Exception:
            block = cfg.get("plex") or {}
        keys = ("server_url", "account_token", "token", "pms_token", "username", "account_id")
        return tuple(str((block or {}).get(key) or "").strip() for key in keys)

    def _mark_settings_changed(self) -> bool:
        conn = self._mark_conn
        if conn is None:
            return False
        current = self._mark_fingerprint(self._active_cfg())
        return any(current) and current != conn[0]

    def _recent_views(self, since: float) -> list[tuple[str, Any, float | None]]:
        rows: list[tuple[str, Any, float | None]] = []
        plex = self._plex
        if plex is None:
            return rows
        for kind in (1, 4):
            params: dict[str, Any] = {
                "type": kind,
                "sort": "lastViewedAt:desc",
                "includeGuids": 1,
                "X-Plex-Container-Start": 0,
                "X-Plex-Container-Size": 100,
                "lastViewedAt>>": int(since) - 1,
            }
            container = plex.query(f"/library/all?{urlencode(params)}")
            for el in list(container if container is not None else []):
                rows.append((str(el.attrib.get("ratingKey") or "").strip(), el, parse_epoch(el.attrib.get("lastViewedAt"))))
        return rows

    def _manual_mark_event(self, el: Any, ident: dict[str, Any], server_uuid: str | None) -> ScrobbleEvent | None:
        attrs = el.attrib or {}
        kind = str(attrs.get("type") or "").strip().lower()
        if kind not in ("movie", "episode"):
            return None
        rk = _safe_int(attrs.get("ratingKey"))
        if not rk:
            return None
        episode = kind == "episode"
        section = attrs.get("librarySectionID")
        ids_raw: dict[str, Any] = {"plex": rk}
        ids_raw.update(_ids_from_guids_any([g.attrib.get("id") for g in el.findall("Guid")]))
        ev = ScrobbleEvent(
            action="stop",
            media_type="episode" if episode else "movie",
            ids=_normalize_ids(ids_raw),
            title=attrs.get("grandparentTitle") if episode else attrs.get("title"),
            year=_safe_int(attrs.get("year")),
            season=_safe_int(attrs.get("parentIndex")) if episode else None,
            number=_safe_int(attrs.get("index")) if episode else None,
            progress=100,
            account=None,
            server_uuid=server_uuid,
            session_key=f"mark:{rk}:{attrs.get('lastViewedAt') or ''}",
            raw={
                "Metadata": {"ratingKey": str(rk), "librarySectionID": section, "guid": attrs.get("guid") or ""},
                "librarySectionID": section,
                "_cw_manual_mark": True,
                "_cw_preserve_stop": True,
            },
        )
        ev = self._event_with_session_identity(ev, ident)
        return self._enrich_event_with_plex(ev)

    def _poll_manual_marks(self) -> None:
        try:
            cfg = self._active_cfg()
            now = time.time()
            if not self._plex or not source_enabled(cfg, "watcher") or not self._marks.due(cfg, now):
                return
            if not wants_marks(self._dispatch):
                return
            conn = self._mark_conn
            if conn is None or conn[0] != self._mark_fingerprint(cfg):
                return
            ident = conn[1]
            try:
                server_uuid = str(self._plex.machineIdentifier or "").strip() or None
            except Exception:
                server_uuid = None
            account = str(ident.get("user_id") or ident.get("account_id") or _norm_user(str(ident.get("name") or "")))
            ledger = f"{server_uuid or ''}:{account}"
            who = f"user={_mask_account(str(ident.get('name') or '')) or '-'}"
            slack = interval_seconds(cfg) + CLOCK_SLACK_SECONDS
            try:
                rows = self._recent_views(self._marks.query_floor(ledger, now, slack))
            except Exception as exc:
                log_read_failure(self._marks, ledger, who, exc, self._log)
                return
            fresh = self._marks.fresh(ledger, rows, now, slack)
            log_read_health(self._marks, ledger, who, now, self._log)
            admitted = 0
            for el in fresh:
                rk = str(el.attrib.get("ratingKey") or "").strip()
                if not rk or self._marks.seen_in_session(rk, now):
                    continue
                if written_by_crosswatch("plex", server_uuid, rk, parse_epoch(el.attrib.get("lastViewedAt")), now):
                    continue
                if (_safe_int(el.attrib.get("viewOffset")) or 0) > 0:
                    continue
                if admitted >= MAX_MARKS_PER_POLL:
                    self._log(f"manual marks: more than {MAX_MARKS_PER_POLL} marks; the rest is left to sync", "WARNING")
                    break
                ev = self._manual_mark_event(el, ident, server_uuid)
                if ev is None:
                    continue
                cache_key = (str(ev.session_key), _norm_user(ev.account or ""), str(ev.server_uuid or "").strip())
                try:
                    if not self._passes_filters(ev) or not self._accepts_user(ev):
                        continue
                    admitted += 1
                    if not self._dispatch.dispatch(ev):
                        continue
                finally:
                    self._allowed_sessions.discard(cache_key)
                self._log(f"manual mark {ev.media_type} user={_mask_account(ev.account)} media='{mark_label(ev)}'")
        except Exception as exc:
            self._dbg(f"manual marks poll failed: {exc}")

    def _handle_alert(self, alert: dict[str, Any]) -> None:
        if self._stop.is_set():
            return
        try:
            t = (alert.get("type") or "").lower()
        except Exception:
            return
        if t in ("timeline", "progress"):
            if t == "timeline":
                self._forget_changed_items(alert)
            try:
                cfg = self._active_cfg()
                if not source_enabled(cfg, "watcher"):
                    return
                self._ingest_progress_from_alert(alert, cfg)
            except Exception:
                pass
            return
        if t != "playing":
            return
        try:
            try:
                server_uuid = self._plex.machineIdentifier if self._plex else None
            except Exception:
                server_uuid = None
            cfg = self._active_cfg()
            if not source_enabled(cfg, "watcher"):
                return

            px = (cfg.get("plex") or {})
            inst = {}
            if self._instance_id and str(self._instance_id) != "default":
                try:
                    inst = ((px.get("instances") or {}).get(str(self._instance_id)) or {})
                except Exception:
                    inst = {}
            defaults = {
                "server_uuid": str((
                    server_uuid or
                    inst.get("server_uuid") or inst.get("machine_id") or
                    px.get("server_uuid") or px.get("machine_id") or ""
                )).strip(),
            }

            ev: ScrobbleEvent | None = None
            psn = alert.get("PlaySessionStateNotification")
            best_psn = self._best_psn_entry(psn)
            if isinstance(best_psn, dict):
                ev = from_plex_pssn({"PlaySessionStateNotification": [best_psn]}, defaults=defaults)
                if ev and ev.session_key:
                    self._psn_sessions.add(str(ev.session_key))
            if not ev:
                flat = dict(alert)
                flat["_type"] = "playing"
                ev = from_plex_flat_playing(flat, defaults=defaults)
                if ev and ev.session_key:
                    self._psn_sessions.add(str(ev.session_key))
            if not isinstance(ev, ScrobbleEvent):
                self._dbg("alert parsed but no event produced (unknown shape)")
                return
            seen_rk = self._find_rating_key(ev.raw or {})
            if seen_rk:
                self._marks.note_session(str(seen_rk), time.time())
            if ev.action == "stop" and seen_rk and self._crosswatch_progress_write(ev, seen_rk, server_uuid):
                self._dbg(f"drop stop for CrossWatch progress write rk={seen_rk} sess={ev.session_key}")
                return
            fingerprint = self._playback_fingerprint(ev.raw or {}, ev.session_key)
            if ev.account:
                fingerprint["account"] = str(ev.account).strip()
            if isinstance(best_psn, dict) and not self._psn_has_item(best_psn):
                previous = self._session_playback.get(str(ev.session_key or ""))
                if previous and self._playback_conflicts(previous[0], fingerprint):
                    self._forget_session(str(ev.session_key))
                self._drop_itemless_event(ev, best_psn)
                return
            if ev.session_key:
                self._prepare_session(
                    str(ev.session_key), fingerprint, ev.action,
                    best_psn if isinstance(best_psn, dict) else ev.raw or {},
                )
            if isinstance(best_psn, dict) and ev.action == "stop":
                ev = self._pkc_merged_stop(ev, best_psn)

            # Ignore idle/incomplete Plex alerts with no user and no session.
            if not str(ev.account or "").strip() and not str(ev.session_key or "").strip():
                return
            inherit_identity = bool(
                ev.session_key and ev.action in ("start", "pause")
                and self._can_inherit_identity(
                    str(ev.session_key), best_psn if isinstance(best_psn, dict) else ev.raw or {}, action=ev.action,
                )
            )
            if not ev.account and ev.session_key and (ev.action == "stop" or inherit_identity):
                prev_ev = self._last_event.get(str(ev.session_key))
                if prev_ev is None and ev.action == "stop":
                    fallback = self._stop_fallback.get(str(ev.session_key))
                    if fallback and self._same_playback(fallback[1], fingerprint):
                        prev_ev = fallback[0]
                prev_acc = str(getattr(prev_ev, "account", "") or "").strip() if prev_ev else ""
                if prev_ev is not None and prev_acc:
                    raw = dict(ev.raw or {})
                    ident = (prev_ev.raw or {}).get("_cw_session_identity")
                    if isinstance(ident, dict):
                        raw["_cw_session_identity"] = dict(ident)
                    ev = ScrobbleEvent(**{**ev.__dict__, "account": prev_acc, "raw": raw})

            if not str(ev.account or "").strip():
                shared = self._shared_instance_identity()
                if shared:
                    ev = self._event_with_session_identity(ev, shared)
                elif self._needs_user_resolution():
                    ident = self._resolve_session_identity(ev.session_key, fingerprint, allow_stale=ev.action == "stop")
                    ev = self._event_with_session_identity(ev, ident)
                    if not str(ev.account or "").strip() and getattr(self, "_no_sessions_access", False):
                        ev = self._event_with_unresolved_user_fallback(ev)

            if ev.session_key and ev.account:
                sk = str(ev.session_key)
                self._identity_recovery.pop(sk, None)
                previous = self._session_playback.get(sk)
                account = str(ev.account).strip()
                fallback = self._stop_fallback.get(sk)
                previous_account = str((previous[0].get("account") if previous else "") or (fallback[0].account if fallback else "") or "")
                if previous_account and previous_account != account:
                    identity = self._sess_identity_cache.get(sk)
                    self._forget_session(sk)
                    if identity:
                        self._sess_identity_cache[sk] = identity
                    self._session_playback[sk] = ({**fingerprint, "account": account}, time.time())

            if not self._passes_filters(ev):
                self._throttled_filtered_log(ev)
                return

            if not self._accepts_user(ev):
                self._throttled_route_filtered_log(ev)
                return

            if ev.session_key:
                sk = str(ev.session_key)
                current, ts = self._session_playback.get(sk, (fingerprint, time.time()))
                if ev.account:
                    current = {**current, "account": str(ev.account).strip()}
                self._session_playback[sk] = (current, time.time())
            try:
                self._ingest_progress_from_alert(alert, cfg, verified_session=str(ev.session_key or ""))
            except Exception:
                pass

            enriched = self._enrich_event_with_plex(ev)
            if enriched is None:
                return
            ev = enriched
            sk = str(ev.session_key) if ev.session_key else None
            ignore_reason = event_ignore_reason(ev, cfg)
            if ignore_reason:
                log_media_filter_drop(ev, ignore_reason)
                if sk:
                    self._allowed_sessions.discard((sk, _norm_user(ev.account or ""), str(ev.server_uuid or "").strip()))
                self._throttled_filtered_log(ev)
                self._clear_currently_watching(ev)
                return
            vo = None
            dur = None
            if isinstance(best_psn, dict):
                vo = best_psn.get("viewOffset")
                if vo is None:
                    vo = best_psn.get("time")
                dur = best_psn.get("duration")

            rk = _safe_int((ev.ids or {}).get("plex")) or self._find_rating_key(ev.raw or {})
            o, d = self._normalize_ms(
                _safe_int(vo), _safe_int(dur),
                milliseconds=isinstance(best_psn, dict) and best_psn.get("viewOffset") is not None,
            )
            if d is None or d <= 0:
                d = self._duration_ms_for(rk)
            if (o is None or o <= 0) and sk:
                b = self._best_offset.get(sk)
                if b:
                    o, d, _ts = b

            if o is not None and d is not None and d > 0:
                pct = int(round(100 * max(0, min(int(o), int(d))) / float(int(d))))
                pct = max(0, min(100, pct))
                if sk:
                    self._update_best_offset(sk, int(o), int(d))
                if pct != ev.progress:
                    ev = ScrobbleEvent(**{**ev.__dict__, "progress": pct})
            if o is not None or d is not None:
                ev = ScrobbleEvent(**{**ev.__dict__, "position_ms": int(o) if o is not None else None, "duration_ms": int(d) if d is not None and d > 0 else None})

            if sk and sk not in self._first_seen:
                self._first_seen[sk] = time.time()

            want = ev.progress
            best = want

            tl = self._best_progress_for_session(sk)
            if tl is not None and abs(tl - best) >= 2:
                best = tl

            probe_key = sk
            if not probe_key:
                px_id = (ev.ids or {}).get("plex")
                if px_id:
                    probe_key = f"rk:{px_id}"

            need_probe = (ev.action == "stop") or (best < 5) or (best > 95)
            if need_probe and probe_key:
                now = time.time()
                lastp = self._last_probe.get(probe_key, 0.0)
                if now - lastp >= 2.0:
                    self._last_probe[probe_key] = now
                    real = self._probe_session_progress(ev)
                    if real is not None and abs(real - best) >= 5:
                        best = real

            if ev.action == "stop" and best == want:
                prev = self._last_emit.get(sk or "", (None, None))[1] if sk else None
                if isinstance(prev, (int, float)):
                    best = prev

            if best != want:
                normalized_progress_debug = best
                ev = _with_progress(ev, best)
            if ev.action == "start" and ev.progress < 1:
                ev = ScrobbleEvent(**{**ev.__dict__, "progress": 1})
            minp, played = ev.progress, True
            if sk:
                self._max_seen[sk] = max(ev.progress, self._max_seen.get(sk, 0))
                playing = str((best_psn if isinstance(best_psn, dict) else alert).get("state") or "").lower() == "playing"
                minp, played = self._note_play_state(sk, rk, ev.progress, playing, ev.action == "stop")
            sup_at = _watch_suppress_start_at(cfg)
            if ev.action == "start" and ev.progress >= sup_at:
                self._dbg(f"suppress start at {ev.progress}% (>= {float(sup_at):.1f}%)")
                return
            if ev.action == "pause" and sk:
                now = time.time()
                lastp = self._last_pause_ts.get(sk, 0.0)
                if now - lastp < max(0, _watch_pause_debounce_seconds(cfg)):
                    self._dbg(f"drop pause due to debounce sess={sk} dt={now - lastp:.2f}s")
                    return
                self._last_pause_ts[sk] = now
            if ev.session_key and ev.action == "stop":
                skd, now = str(ev.session_key), time.time()
                thr = _stop_pause_threshold(cfg)
                maxp = self._max_seen.get(skd, ev.progress)
                if ev.progress >= 98 and maxp < thr:
                    ev = _with_progress(ev, maxp, action="pause", raw={**(ev.raw or {}), "_cw_playback_action": "stop"})
                    self._dbg(f"demote stop/pause sess={skd} p={ev.progress} max_seen={maxp} thr={thr}")
                elif sup_at and not played and minp >= max(sup_at, 98):
                    ev = _with_progress(ev, ev.progress, action="pause", raw={**(ev.raw or {}), "_cw_playback_action": "stop"})
                    self._dbg(f"demote stop/pause sess={skd} p={ev.progress} min_seen={minp} sup_at={sup_at} never played")
                else:
                    first = self._first_seen.get(skd)
                    age = (now - first) if first else 999.0
                    fstop = _force_stop_at(cfg)
                    if ev.progress < fstop and age < 2.0:
                        self._dbg(f"drop stop due to debounce sess={skd} p={ev.progress} thr={fstop} age={age:.2f}s")
                        # Keep STOP to close the session; do not drop it.
            if ev.session_key:
                self._last_seen[str(ev.session_key)] = time.time()
            if sk:
                last = self._last_emit.get(sk)
                if last:
                    last_action, last_prog = last
                    if ev.action == "stop" and last_action == "stop" and abs(ev.progress - last_prog) <= 1:
                        self._dbg(f"suppress duplicate stop sess={sk} p={ev.progress}")
                        return
                    if ev.action == last_action and ev.progress == last_prog and not (ev.raw or {}).get("_cw_playback_action"):
                        if ev.action == "stop":
                            self._dbg(f"suppress duplicate stop sess={sk} p={ev.progress}")
                        return

            self._log(
                f"incoming '{ev.action}' user='{_mask_account(ev.account)}' server='{ev.server_uuid}' media='{_media_name(ev)}' sess={ev.session_key}",
                "DEBUG",
            )
            self._log(f"ids resolved: {_media_name(ev)} -> {_ids_desc(ev.ids)} sess={ev.session_key}", "DEBUG")
            if self._stop.is_set():
                return
            if sk and ev.action in ("pause", "stop"):
                with self._stop_lock:
                    closed = self._vanished_closed.get(sk)
                    if closed is not None and self._same_item(ev, closed) and _same_account(ev, closed):
                        self._clear_currently_watching(ev)
                        self._dbg(f"suppress {ev.action} after ended session sess={sk} p={ev.progress}")
                        return
                    if ev.action == "stop" or (ev.raw or {}).get("_cw_playback_action") == "stop":
                        self._remember_closed(sk, ev)
                        self._stop_sent.add(sk)
            accepted = bool(self._dispatch.dispatch(ev))
            if not accepted:
                if sk:
                    with self._stop_lock:
                        if self._vanished_closed.get(sk) is ev:
                            self._vanished_closed.pop(sk, None)
                self._throttled_route_filtered_log(ev, dispatched=True)
                self._clear_currently_watching(ev)
                return

            with self._stop_lock:
                try:
                    _cw_update("plex", ev, duration_ms=d, provider_instance=str(self._instance_id or "default"))
                except Exception:
                    pass
                if sk and ev.action == "start":
                    self._last_event[sk] = ev
                    self._stop_fallback.pop(sk, None)
                    self._stop_sent.discard(sk)
                    self._vanished_closed.pop(sk, None)
            self._log(f"event {ev.action} {ev.media_type} user={_mask_account(ev.account)} p={ev.progress} sess={ev.session_key}")
            if sk:
                self._last_emit[sk] = (ev.action, ev.progress)
        except Exception as e:
            self._log(f"_handle_alert failure: {e}", "ERROR")
            
    def start(self) -> None:
        self._stop.clear()
        self._run()

    def _run(self) -> None:
        cfg = self._cfg_provider() or {}
        if not source_enabled(cfg, "watcher"):
            self._log("Watcher disabled by config; not starting", "INFO")
            return
        lvl = "DEBUG" if self._quiet_startup else "INFO"
        self._log(f"Ensuring Watcher is running; inst={self._instance_display()} | wired sinks: {self.sinks_count()}", lvl)
        while not self._stop.is_set():
            session = None
            settings_changed = False
            try:
                cfg = self._cfg_provider() or {}
                base, token = _plex_btok(cfg, instance_id=self._instance_id)
                if not token:
                    self._log("Missing plex.account_token or plex.token in config.json", "ERROR")
                    return
                session = _build_session(token, _resolve_verify_from_cfg(cfg, base))
                plex = PlexServer(base, token, session=session)
                with self._item_lock:
                    self._item_cache.clear()
                    self._plex = plex
                self._refresh_account_context()
                self._mark_conn = (self._mark_fingerprint(cfg), self._manual_mark_identity(cfg))
                if self._stop.is_set():
                    break
                self._listener = _PlexAlertListener(
                    self._plex,
                    callback=self._handle_alert,
                    callbackError=self._listener_error,
                )
                self._listener.start()
                if self._stop.is_set():
                    break
                self._attempt = 0
                self._mark_online()
                self._log(f"Watcher connected; inst={self._instance_display()}", lvl)
                while not self._stop.is_set() and self._listener and self._listener.is_alive():
                    if self._mark_settings_changed():
                        settings_changed = True
                        self._log("Plex account settings changed; reconnecting", "INFO")
                        break
                    self._poll_manual_marks()
                    self._close_vanished_sessions()
                    time.sleep(0.5)
            except Exception as e:
                self._mark_offline(e)
            finally:
                self._mark_conn = None
                listener = self._listener
                self._listener = None
                if listener is not None:
                    try:
                        listener.stop()
                    except Exception:
                        pass
                if session is not None:
                    session.close()
            if self._stop.is_set():
                break
            if settings_changed:
                continue
            self._attempt += 1
            if not self._offline:
                self._mark_offline(RuntimeError("watcher disconnected"))
            delay = self._offline_retry
            self._dbg(f"reconnecting after {delay:.1f}s")
            self._stop.wait(delay)

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._listener:
                self._listener.stop()
        except Exception:
            pass
        lvl = "DEBUG" if self._quiet_startup else "INFO"
        self._log(f"Watch service stopping; inst={self._instance_display()}", lvl)

    def start_async(self) -> None:
        if self._bg and self._bg.is_alive():
            return
        self._stop.clear()
        self._bg = threading.Thread(target=self._run, name="PlexWatch", daemon=True)
        self._bg.start()

    def is_alive(self) -> bool:
        return bool(self._bg and self._bg.is_alive())

    def is_stopping(self) -> bool:
        return bool(self._stop and self._stop.is_set())


def make_default_watch(
    sinks: Iterable[ScrobbleSink] | None = None,
    dispatcher: Dispatcher | None = None,
    cfg_provider: Callable[[], dict[str, Any]] | None = None,
    instance_id: Any = None,
    quiet_startup: bool = False,
) -> WatchService:
    return WatchService(
        sinks=sinks,
        dispatcher=dispatcher,
        cfg_provider=cfg_provider,
        instance_id=instance_id,
        quiet_startup=quiet_startup,
    )


_AUTO_WATCH: WatchService | None = None


def autostart_from_config() -> WatchService | None:
    global _AUTO_WATCH
    cfg = _cfg() or {}
    sc = (cfg.get("scrobble") or {})
    if not source_enabled(cfg, "watcher"):
        return None
    if not ((sc.get("watch") or {}).get("autostart")):
        return None
    if _AUTO_WATCH and _AUTO_WATCH.is_alive():
        return _AUTO_WATCH
    try:
        from providers.scrobble.trakt.sink import TraktSink
        sinks: list[ScrobbleSink] = [TraktSink()]
    except Exception:
        return None
    _AUTO_WATCH = WatchService(sinks=sinks)
    _AUTO_WATCH.start_async()
    return _AUTO_WATCH



_PAT_IMDB = re.compile(r"(?:com\.plexapp\.agents\.imdb|imdb)://(tt\d+)", re.I)
_PAT_TMDB = re.compile(r"(?:com\.plexapp\.agents\.tmdb|tmdb)://(\d+)", re.I)
_PAT_TVDB = re.compile(r"(?:com\.plexapp\.agents\.thetvdb|thetvdb|tvdb)://(\d+)", re.I)

_LAST_RATING_BY_ACC: dict[tuple[str, str, str, str], dict[str, Any]] = {}


def _emit(logger: Callable[..., None] | None, msg: str, level: str = "INFO") -> None:
    if logger is None:
        return
    try:
        logger(msg, level)  # type: ignore[misc]
    except Exception:
        try:
            logger(msg, level=level)  # type: ignore[misc]
        except Exception:
            pass




def _with_progress(ev: ScrobbleEvent, progress: float, **changes: Any) -> ScrobbleEvent:
    duration = ev.duration_ms
    position = round(duration * progress / 100) if duration and duration > 0 else None
    return ScrobbleEvent(**{**ev.__dict__, **changes, "progress": progress, "position_ms": position})


def _same_account(a: ScrobbleEvent, b: ScrobbleEvent) -> bool:
    left, right = _norm_user(a.account or ""), _norm_user(b.account or "")
    return not left or not right or left == right


def _norm_user(s: str) -> str:
    return exact_media_account_name(s)


def _account_key(payload: dict[str, Any]) -> str:
    acc = payload.get("Account") or {}
    if isinstance(acc, dict):
        u = str(acc.get("uuid") or "").strip().lower()
        if u:
            return f"uuid:{u}"
        i = str(acc.get("id") or "").strip()
        if i:
            return f"id:{i}"
        t = str(acc.get("title") or "").strip()
        if t:
            return f"title:{_norm_user(t)}"
    return "unknown"


def _account_allowed(allow: Any, payload: dict[str, Any], *, default_allow: bool = True) -> bool:
    return media_account_allowed(allow, payload, default_allow=default_allow)


def _server_allowed(want_uuid: str, payload: dict[str, Any]) -> bool:
    if not want_uuid:
        return True
    srv = payload.get("Server") or {}
    got = str((srv.get("uuid") if isinstance(srv, dict) else "") or "").strip()
    return (not got) or got == want_uuid


def _as_filter_set(value: Any) -> set[str]:
    if value is None:
        return set()
    items = list(value) if isinstance(value, (list, tuple, set)) else [value]
    out: set[str] = set()
    for item in items:
        if item is None:
            continue
        for part in re.split(r"[\s,]+", str(item)):
            clean = part.strip()
            if clean:
                out.add(clean)
    return out


def _server_uuid_from_payload(payload: dict[str, Any]) -> str:
    srv = payload.get("Server") or {}
    return str((srv.get("uuid") if isinstance(srv, dict) else "") or "").strip()


def _server_filters_allowed(filt: dict[str, Any], payload: dict[str, Any]) -> bool:
    got = _server_uuid_from_payload(payload)
    allow = _as_filter_set(filt.get("server_uuid_whitelist"))
    legacy = str(filt.get("server_uuid") or "").strip()
    if legacy:
        allow.add(legacy)
    block = _as_filter_set(filt.get("server_uuid_blacklist"))
    if got and got in block:
        return False
    if allow and (not got or got not in allow):
        return False
    return True


def _gather_guid_candidates(md: dict[str, Any]) -> list[str]:
    cand: list[str] = []
    for k in ("guid", "grandparentGuid", "parentGuid"):
        v = md.get(k)
        if v:
            cand.append(str(v))
    gi = md.get("Guid") or []
    for g in gi:
        if isinstance(g, dict):
            v = g.get("id")
            if v:
                cand.append(str(v))
        elif isinstance(g, str):
            cand.append(g)
    out: list[str] = []
    seen: set[str] = set()
    for v in cand:
        if v not in seen:
            seen.add(v)
            out.append(v)
    return out


def _all_ids_from_metadata(md: dict[str, Any]) -> dict[str, Any]:
    ids: dict[str, Any] = {}
    for s in _gather_guid_candidates(md):
        if not s:
            continue
        m = _PAT_IMDB.search(s)
        if m:
            ids.setdefault("imdb", m.group(1))
        m = _PAT_TMDB.search(s)
        if m:
            ids.setdefault("tmdb", int(m.group(1)))
        m = _PAT_TVDB.search(s)
        if m:
            ids.setdefault("tvdb", int(m.group(1)))
    return ids


def _sanitize_ids(ids: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    imdb = ids.get("imdb")
    if imdb:
        s = str(imdb).strip()
        if s:
            out["imdb"] = s
    for k in ("tmdb", "tvdb"):
        v = ids.get(k)
        if v is None:
            continue
        s = str(v).strip()
        if s.isdigit():
            out[k] = int(s)
    return out


def _plex_rating_to_10(v: Any) -> int | None:
    try:
        if v is None or isinstance(v, bool):
            return None
        f = float(str(v).strip())
    except Exception:
        return None
    if f <= 0:
        return 0

    n = int(round(f))
    if n <= 0:
        n = 1
    return max(0, min(10, n))



def _library_allowed(cfg: dict[str, Any], payload: dict[str, Any]) -> bool:
    libs = _as_set_str((((cfg.get("plex") or {}).get("scrobble") or {}).get("libraries")))
    if not libs:
        return True
    md = payload.get("Metadata") or {}
    lib_id = None
    if isinstance(md, dict):
        lib_id = md.get("librarySectionID") or md.get("librarySectionId") or md.get("librarySectionKey")
    if lib_id is None:
        lib_id = payload.get("librarySectionID") or payload.get("LibrarySectionID")
    if lib_id is None:
        return False
    return str(lib_id).strip() in libs


def _trakt_post_with_refresh(path: str, body: dict[str, Any], cfg: dict[str, Any], instance_id: Any = None) -> Any:
    from providers.scrobble.trakt import sink as trakt_sink
    inst = normalize_instance_id(instance_id)
    r = trakt_sink._post(path, body, cfg, inst)
    if r.status_code == 401 and trakt_sink._tok_refresh(inst, r):
        r = trakt_sink._post(path, body, cfg, inst)
    return r


def _trakt_send_rating(media_type: str, ids: dict[str, Any], rating: int, cfg: dict[str, Any], logger: Callable[..., None] | None, instance_id: Any = None) -> dict[str, Any]:
    bucket = "movies" if media_type == "movie" else ("shows" if media_type == "show" else "episodes")
    ids2 = _sanitize_ids(ids)
    if not ids2:
        return {"ok": False, "error": "no_ids"}
    if rating == 0:
        body = {bucket: [{"ids": ids2}]}
        r = _trakt_post_with_refresh("/sync/ratings/remove", body, cfg, instance_id)
    else:
        body = {bucket: [{"ids": ids2, "rating": int(rating)}]}
        r = _trakt_post_with_refresh("/sync/ratings", body, cfg, instance_id)
    try:
        j = r.json()
    except Exception:
        j = {"raw": (getattr(r, "text", "") or "")[:200]}
    if r.status_code >= 400:
        _emit(logger, f"trakt rating failed {r.status_code} {str(j)[:180]}", "ERROR")
        return {"ok": False, "status": r.status_code, "trakt": j}
    return {"ok": True, "status": r.status_code, "trakt": j}


def _simkl_send_rating(media_type: str, ids: dict[str, Any], rating: int, cfg: dict[str, Any], logger: Callable[..., None] | None, instance_id: Any = None) -> dict[str, Any]:
    from providers.scrobble.simkl import sink as simkl_sink
    cfg = {**cfg, "simkl": simkl_sink._merged_provider_block(cfg, "simkl", instance_id)}
    bucket = "movies" if media_type == "movie" else "shows"
    ids2 = _sanitize_ids(ids)
    if not ids2:
        return {"ok": False, "error": "no_ids"}
    if rating == 0:
        body = {bucket: [{"ids": ids2}]}
        r = simkl_sink._post("/sync/ratings/remove", body, cfg)
    else:
        body = {bucket: [{"ids": ids2, "rating": int(rating)}]}
        r = simkl_sink._post("/sync/ratings", body, cfg)
    try:
        j = r.json()
    except Exception:
        j = {"raw": (getattr(r, "text", "") or "")[:200]}
    if r.status_code >= 400:
        _emit(logger, f"simkl rating failed {r.status_code} {str(j)[:180]}", "ERROR")
        return {"ok": False, "status": r.status_code, "simkl": j}
    return {"ok": True, "status": r.status_code, "simkl": j}



def _mdblist_send_rating(media_type: str, ids: dict[str, Any], rating: float, cfg: dict[str, Any], logger: Callable[..., None] | None, instance_id: Any = None) -> dict[str, Any]:
    inst = normalize_instance_id(instance_id)
    md_cfg = get_provider_block(cfg, "mdblist", inst) if isinstance(cfg, dict) else {}
    apikey = str(md_cfg.get("api_key") or "").strip()
    provider_auth = _provider_auth()
    if not provider_auth.is_configured("mdblist", md_cfg):
        return {"ok": False, "error": "missing_auth"}
    if media_type not in ("movie", "show"):
        return {"ok": True, "ignored": True}
    bucket = "movies" if media_type == "movie" else "shows"
    ids2 = _sanitize_ids(ids) or {}
    ids3: dict[str, Any] = {}
    for k in ("tmdb", "imdb", "trakt", "tvdb", "kitsu"):
        if ids2.get(k):
            ids3[k] = ids2[k]
    if not ids3:
        return {"ok": False, "error": "no_ids"}

    base = "https://api.mdblist.com"
    is_remove = float(rating or 0) <= 0
    url = f"{base}/sync/ratings/remove" if is_remove else f"{base}/sync/ratings"

    item: dict[str, Any] = {"ids": ids3}
    if not is_remove:
        from providers.sync.mdblist._ratings import _valid_rating

        item["rating"] = _valid_rating(rating)
        if item["rating"] is None:
            return {"ok": False, "error": "invalid_rating"}
    body: dict[str, Any] = {bucket: [item]}

    tmo = float(md_cfg.get("timeout") or 10)
    max_retries = int(md_cfg.get("max_retries") or 3)
    max_backoff = int(md_cfg.get("ratings_max_backoff_ms") or 8000) / 1000.0
    backoff = 0.5

    r: requests.Response | None = None
    for attempt in range(max_retries):
        try:
            sess = requests.Session()
            r = provider_auth.request_with_auth(
                "mdblist",
                sess,
                "POST",
                url,
                cfg=cfg,
                instance_id=inst,
                params={"apikey": apikey},
                json=body,
                timeout=tmo,
                max_retries=1,
            )
        except Exception as e:
            if attempt >= max_retries - 1:
                _emit(logger, f"mdblist rating request failed: {type(e).__name__}: {e}", "ERROR")
                return {"ok": False, "error": "request_failed"}
            time.sleep(backoff)
            backoff = min(backoff * 2.0, max_backoff)
            continue

        if r.status_code in (429, 500, 502, 503, 504) and attempt < max_retries - 1:
            ra = r.headers.get("Retry-After")
            if ra:
                try:
                    time.sleep(float(ra))
                except Exception:
                    time.sleep(backoff)
            else:
                time.sleep(backoff)
            backoff = min(backoff * 2.0, max_backoff)
            continue
        break

    if r is None:
        return {"ok": False, "error": "request_failed"}

    try:
        j = r.json() if getattr(r, "content", b"") else {}
    except Exception:
        j = {"raw": (getattr(r, "text", "") or "")[:200]}

    if r.status_code >= 400:
        _emit(logger, f"mdblist rating failed {r.status_code} {str(j)[:180]}", "ERROR")
        return {"ok": False, "status": r.status_code, "resp": j}
    return {"ok": True, "status": r.status_code, "resp": j}


def process_rating_webhook(
    payload: dict[str, Any],
    headers: Mapping[str, str],
    raw: bytes | None = None,
    logger: Callable[..., None] | None = None,
    cfg_override: dict[str, Any] | None = None,
    route_hook: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    cfg = cfg_override or _cfg() or {}
    sc = (cfg.get("scrobble") or {})
    if not source_enabled(cfg, "watcher"):
        return {"ok": True, "ignored": True}

    watch_cfg = (sc.get("watch") or {})
    if route_hook is not None:
        provider_name = str(watch_cfg.get("route_provider") or "").lower().strip()
        if provider_name != "plex":
            return {"ok": True, "ignored": True}

        route_opts_raw = watch_cfg.get("route_options")
        route_opts: dict[str, Any] = route_opts_raw if isinstance(route_opts_raw, dict) else {}
        ratings_opts_raw = route_opts.get("ratings")
        ratings_opts: dict[str, Any] = ratings_opts_raw if isinstance(ratings_opts_raw, dict) else {}
        ratings_mode = str(ratings_opts.get("mode") or "off").strip().lower() or "off"
        if ratings_mode != "custom":
            return {"ok": True, "ignored": True}
        custom_targets = {
            str(item or "").strip().lower()
            for item in (ratings_opts.get("targets") or [])
            if str(item or "").strip()
        }
        enable_trakt = "trakt" in custom_targets
        enable_simkl = "simkl" in custom_targets
        enable_mdblist = "mdblist" in custom_targets
        enable_crosswatch = "crosswatch" in custom_targets
        enable_floppy = "floppy" in custom_targets
        enable_punchplay = "punchplay" in custom_targets
        enable_flicklist = "flicklist" in custom_targets
        enable_scrob = "scrob" in custom_targets
        enable_wetrakr = "wetrakr" in custom_targets
        enable_movieparadise = "movieparadise" in custom_targets
        enable_bingebase = "bingebase" in custom_targets
        enable_anilist = "anilist" in custom_targets
        enable_kitsu = "kitsu" in custom_targets
        enable_myanimelist = "myanimelist" in custom_targets
        enable_silo = "silo" in custom_targets
    else:
        enable_trakt = bool(watch_cfg.get("plex_trakt_ratings"))
        enable_simkl = bool(watch_cfg.get("plex_simkl_ratings"))
        enable_mdblist = bool(watch_cfg.get("plex_mdblist_ratings"))
        enable_crosswatch = bool(watch_cfg.get("plex_crosswatch_ratings"))
        enable_floppy = bool(watch_cfg.get("plex_floppy_ratings"))
        enable_punchplay = bool(watch_cfg.get("plex_punchplay_ratings"))
        enable_flicklist = bool(watch_cfg.get("plex_flicklist_ratings"))
        enable_scrob = bool(watch_cfg.get("plex_scrob_ratings"))
        enable_wetrakr = bool(watch_cfg.get("plex_wetrakr_ratings"))
        enable_movieparadise = bool(watch_cfg.get("plex_movieparadise_ratings"))
        enable_bingebase = bool(watch_cfg.get("plex_bingebase_ratings"))
        enable_anilist = bool(watch_cfg.get("plex_anilist_ratings"))
        enable_kitsu = bool(watch_cfg.get("plex_kitsu_ratings"))
        enable_myanimelist = bool(watch_cfg.get("plex_myanimelist_ratings"))
        enable_silo = bool(watch_cfg.get("plex_silo_ratings"))

    rating_targets = {
        name for name, enabled in (
            ("trakt", enable_trakt), ("simkl", enable_simkl), ("mdblist", enable_mdblist),
            ("crosswatch", enable_crosswatch), ("floppy", enable_floppy), ("punchplay", enable_punchplay),
            ("flicklist", enable_flicklist), ("scrob", enable_scrob), ("wetrakr", enable_wetrakr), ("movieparadise", enable_movieparadise),
            ("bingebase", enable_bingebase), ("anilist", enable_anilist), ("kitsu", enable_kitsu), ("myanimelist", enable_myanimelist), ("silo", enable_silo),
        ) if enabled
    }
    if not rating_targets:
        return {"ok": True, "ignored": True}

    if not payload:
        return {"ok": True, "ignored": True}

    if str(payload.get("event") or "") != "media.rate":
        return {"ok": True, "ignored": True}

    filt_raw = watch_cfg.get("filters")
    filt: dict[str, Any] = filt_raw if isinstance(filt_raw, dict) else {}
    wl = filt.get("username_whitelist")
    if "server_uuid" not in filt and not filt.get("server_uuid_whitelist") and (cfg.get("plex") or {}).get("server_uuid"):
        filt = {**filt, "server_uuid": (cfg.get("plex") or {}).get("server_uuid")}
    if not _server_filters_allowed(filt, payload):
        return {"ok": True, "ignored": True}

    scoped = bool(str(watch_cfg.get("route_profile_id") or "").strip())
    if not _account_allowed(wl, payload, default_allow=not scoped):
        if not wl and scoped:
            _emit(logger, f"route {watch_cfg.get('route_id') or '?'}: rating blocked - profile-scoped route has no username whitelist", "WARNING")
        return {"ok": True, "ignored": True}

    if not _library_allowed(cfg, payload):
        return {"ok": True, "ignored": True}

    md = payload.get("Metadata") or {}
    if not isinstance(md, dict):
        return {"ok": True, "ignored": True}

    media_type = str(md.get("type") or "").lower().strip()
    if media_type not in ("movie", "show", "episode") and not (media_type == "season" and enable_anilist):
        return {"ok": True, "ignored": True}

    rating_raw = md.get("userRating") if "userRating" in md else None
    if rating_raw is None:
        rating_raw = md.get("user_rating") or payload.get("userRating") or payload.get("user_rating")
    rating_val = _plex_rating_to_10(rating_raw) if rating_raw is not None else 0
    if rating_val is None:
        rating_val = 0
    from providers.scrobble.plex.ratings_sync import episode_rating_skips, plex_rating_value

    rating_precise = plex_rating_value(rating_raw)


    acc_key = _account_key(payload)
    rk = str(md.get("ratingKey") or md.get("ratingkey") or "").strip()
    route_scope = str((route_hook or {}).get("route_id") or watch_cfg.get("route_id") or "global").strip() or "global"
    dedup_key = (route_scope, acc_key, rk or "?", media_type)
    prev = _LAST_RATING_BY_ACC.get(dedup_key) or {}
    if prev and prev.get("rating") == rating_precise and (time.time() - float(prev.get("ts", 0))) < 10:
        return {"ok": True, "dedup": True}
    _LAST_RATING_BY_ACC[dedup_key] = {"rating": rating_precise, "ts": time.time()}

    sink_inst = str(watch_cfg.get("route_sink_instance") or "default").strip() or "default"
    if media_type == "season":
        from providers.scrobble.anilist.ratings import send_plex_rating
        from providers.webhooks.plex import _plex_show_ids_from_metadata, _show_ids_from_md

        season_show_ids = _show_ids_from_md(md) or _plex_show_ids_from_metadata(cfg, md, logger)
        season_results = {
            "ok": True,
            "action": "rating",
            "media_type": media_type,
            "rating": rating_precise,
            "route_id": route_scope,
            "anilist": send_plex_rating(cfg, sink_inst, media_type, md, {}, season_show_ids, rating_precise),
        }
        _archive_route_ratings(season_results, watch_cfg, payload, md, season_show_ids or {}, rating_precise, sink_inst)
        return season_results

    ids = _all_ids_from_metadata(md)
    results: dict[str, Any] = {"ok": True, "action": "rating", "media_type": media_type, "rating": rating_precise, "route_id": route_scope}
    skipped = episode_rating_skips(media_type, rating_targets)
    results.update(skipped)
    if not rating_targets.difference(skipped):
        _archive_route_ratings(results, watch_cfg, payload, md, ids, rating_precise, sink_inst)
        return results

    if (not ids) and rk:
        try:
            base, token = _plex_btok(cfg)
            if token:
                px = PlexServer(base, token, session=_build_session(token, _resolve_verify_from_cfg(cfg, base)))
                it = px.fetchItem(int(rk))
                if it is not None:
                    ids.update(_ids_from_guids_any(getattr(it, "guids", [])))
                    if media_type == "episode":
                        try:
                            show = it.show()
                            ids.update(_ids_from_guids_any(getattr(show, "guids", [])))
                        except Exception:
                            pass
        except Exception:
            pass

    if not _sanitize_ids(ids):
        if skipped:
            _archive_route_ratings(results, watch_cfg, payload, md, ids, rating_precise, sink_inst)
            return results
        _emit(logger, "rating event without usable external IDs; ignored", "DEBUG")
        return {"ok": True, "ignored": True}

    if enable_trakt:
        results["trakt"] = _trakt_send_rating(media_type, ids, rating_val, cfg, logger, sink_inst)
    if enable_simkl and media_type in ("movie", "show"):
        results["simkl"] = _simkl_send_rating(media_type, ids, rating_val, cfg, logger, sink_inst)
    if enable_mdblist and media_type in ("movie", "show"):
        results["mdblist"] = _mdblist_send_rating(media_type, ids, rating_precise, cfg, logger, sink_inst)
    ops_enabled = [
        name
        for name, on in (("crosswatch", enable_crosswatch), ("floppy", enable_floppy), ("punchplay", enable_punchplay), ("flicklist", enable_flicklist), ("scrob", enable_scrob), ("wetrakr", enable_wetrakr), ("movieparadise", enable_movieparadise), ("bingebase", enable_bingebase), ("kitsu", enable_kitsu), ("myanimelist", enable_myanimelist), ("silo", enable_silo))
        if on and name not in skipped
    ]
    if ops_enabled:
        from providers.scrobble.plex.ratings_sync import dispatch_ops_ratings

        show_ids = episode_ids = None
        if media_type == "episode":
            from providers.webhooks.plex import _cw_ids_for_payload, _episode_ids_from_md, _show_ids_from_md

            episode_ids = _episode_ids_from_md(md)
            ids = _cw_ids_for_payload(media_type, md, ids, cfg, logger=logger)
            show_ids = {
                **_show_ids_from_md(md),
                **{key: ids[f"{key}_show"] for key in ("tmdb", "imdb", "tvdb") if ids.get(f"{key}_show")},
            }
        results.update(
            dispatch_ops_ratings(
                media_type,
                md,
                ids,
                rating_precise,
                cfg,
                enabled=ops_enabled,
                instance_for=lambda _sink: sink_inst,
                show_ids=show_ids,
                episode_ids=episode_ids,
            )
        )
    if enable_anilist and media_type in ("movie", "show"):
        from providers.scrobble.anilist.ratings import send_plex_rating

        results["anilist"] = send_plex_rating(cfg, sink_inst, media_type, md, ids, ids if media_type == "show" else None, rating_precise)
    _archive_route_ratings(results, watch_cfg, payload, md, ids, rating_precise, sink_inst)
    return results


def _archive_route_ratings(
    results: Mapping[str, Any],
    watch_cfg: Mapping[str, Any],
    payload: Mapping[str, Any],
    md: Mapping[str, Any],
    ids: Mapping[str, Any],
    rating: Any,
    sink_inst: str,
) -> None:
    from providers.scrobble.plex.ratings_sync import archive_rating_results

    account = (payload.get("Account") or {}).get("title") if isinstance(payload.get("Account"), Mapping) else None
    archive_rating_results(
        results, media_type=str(md.get("type") or "").lower().strip(), md=md, ids=ids, account=account, rating=rating,
        source_instance=watch_cfg.get("route_provider_instance"), instance_for=lambda _sink: sink_inst,
    )
