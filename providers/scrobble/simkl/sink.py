# providers/scrobble/simkl/sink.py
# CrossWatch - Scrobble Simkl Sink
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Mapping
import hashlib
import json, os, threading, time
from pathlib import Path
from typing import Any

import requests
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.simkl_http import paced_request
from providers.sync.simkl._common import SIMKLQuotaError, simkl_app_version, write_lock_held

from cw_platform.config_base import load_config
from cw_platform.local_db.ttl_dedupe import once_per_ttl
from cw_platform.provider_instances import get_provider_block, normalize_instance_id
from services.activity import record_scrobble_event
from cw_platform.event_archive import record_watch
from cw_platform.event_archive.playback_recorder import record_playback

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

from providers.scrobble._auto_remove_watchlist import remove_across_providers_by_ids as _rm_across
from providers.scrobble._watched_gate import resolve_stop_action, scrobble_watch_policy
from providers.scrobble.simkl import rewatches
from providers.scrobble.routes import progress_step
try:
    from api.watchlistAPI import remove_across_providers_by_ids as _rm_across_api
except ImportError:
    _rm_across_api = None  # type: ignore

try:
    from providers.scrobble.scrobble import ScrobbleSink, mask_account as _mask_account  # type: ignore
except ImportError:
    class ScrobbleSink:
        def send(self, event: Any) -> None: ...

    def _mask_account(value: Any) -> str:
        s = str(value or "").strip()
        if not s:
            return "unknown"
        if len(s) <= 2:
            return s[0] + "*"
        return s[:2] + "***"


SIMKL_API = "https://api.simkl.com"
_MAX_REPRESENTATIONS = 2
_UNKNOWN_TTL = 6 * 3600.0
APP_AGENT = http_user_agent("Watcher", override_env="CW_SIMKL_UA")
_AR_TTL = 60

_SIMKL_ID_KEYS = (
    "tmdb",
    "imdb",
    "tvdb",
    "simkl",
    "trakt",
    "mal",
    "anilist",
    "kitsu",
    "anidb",
)
_SIMKL_ANIME_ID_KEYS = ("simkl", "tmdb", "tvdb", "mal", "anilist", "kitsu", "anidb", "imdb")


def _cfg() -> dict[str, Any]:
    try:
        return load_config()
    except Exception:
        return {}


def _is_debug() -> bool:
    try:
        return bool((_cfg().get("runtime") or {}).get("debug"))
    except Exception:
        return False


def _log(msg: str, lvl: str = "INFO") -> None:
    level = (str(lvl) or "INFO").upper()
    if level == "DEBUG" and not _is_debug():
        return
    if BASE_LOG is not None:
        try:
            BASE_LOG(str(msg), level=level, module="SIMKL-SINK")
            return
        except Exception:
            pass
    print(f"[SIMKL-SINK:{level}] {msg}")


def _fresh_token(block: Mapping[str, Any], instance_id: Any = None) -> str:
    current = str(block.get("access_token") or "").strip()
    try:
        from providers.auth import _auth_SIMKL as simkl_auth
        if simkl_auth.needs_refresh(block, simkl_auth.USE_REFRESH_MARGIN_S):
            return simkl_auth.ensure_fresh(instance_id, margin_s=simkl_auth.USE_REFRESH_MARGIN_S) or current
    except Exception as e:
        _log(f"SIMKL token refresh failed: {type(e).__name__}", "WARN")
    return current


def _merged_provider_block(cfg: Mapping[str, Any], key: str, instance_id: Any = None) -> dict[str, Any]:
    blk = get_provider_block(cfg if isinstance(cfg, Mapping) else {}, key, instance_id)
    blk.pop("instances", None)
    return blk


def _app_meta(cfg: dict[str, Any]) -> dict[str, str]:
    rt = cfg.get("runtime") or {}
    av = simkl_app_version()
    ad = (rt.get("build_date") or "").strip()
    return {"app_version": av, **({"app_date": ad} if ad else {})}


def _hdr(cfg: dict[str, Any]) -> dict[str, str]:
    s = cfg.get("simkl") or {}
    api_key = str(s.get("api_key") or s.get("client_id") or "")
    token = str(s.get("access_token") or "")
    h: dict[str, str] = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": APP_AGENT,
        "simkl-api-key": api_key,
    }
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


def _api_params(cfg: dict[str, Any]) -> dict[str, str]:
    return {"client_id": _hdr(cfg)["simkl-api-key"], "app-name": "crosswatch", "app-version": _app_meta(cfg)["app_version"]}


def _get(path: str, cfg: dict[str, Any]) -> requests.Response:
    return paced_request(requests.get, "GET", f"{SIMKL_API}{path}", headers=_hdr(cfg), params=_api_params(cfg), timeout=10)


def _post(path: str, body: dict[str, Any], cfg: dict[str, Any], *, allow_rewatch: bool = False) -> requests.Response:
    params = _api_params(cfg)
    if path in ("/scrobble/start", "/scrobble/pause", "/scrobble/stop"):
        min_progress = int(_simkl_watched_at(cfg))
        params["min_progress"] = str(min_progress)
        if allow_rewatch and path == "/scrobble/stop" and float(body.get("progress") or 0) >= min_progress:
            params["allow_rewatch"] = "yes"
    response = paced_request(requests.post, "POST", f"{SIMKL_API}{path}", headers=_hdr(cfg), params=params, json=body, timeout=10)
    for _ in range(2):
        if not write_lock_held(response):
            break
        time.sleep(2.0)
        response = paced_request(requests.post, "POST", f"{SIMKL_API}{path}", headers=_hdr(cfg), params=params, json=body, timeout=10)
    return response


def _stop_pause_threshold(cfg: dict[str, Any]) -> int:
    try:
        s = cfg.get("scrobble") or {}
        src = (s.get("simkl") or {}).get("stop_pause_threshold")
        if src is None:
            src = (s.get("trakt") or {}).get("stop_pause_threshold", 85)
        return int(src)
    except Exception:
        return 85


def _force_stop_at(cfg: dict[str, Any]) -> int:
    try:
        s = cfg.get("scrobble") or {}
        src = (s.get("simkl") or {}).get("force_stop_at")
        if src is None:
            src = (s.get("trakt") or {}).get("force_stop_at", 95)
        return int(src)
    except Exception:
        return 95


def _complete_at(cfg: dict[str, Any]) -> int:
    try:
        s = cfg.get("scrobble") or {}
        src = (s.get("simkl") or {}).get("complete_at")
        if src is None:
            src = (s.get("trakt") or {}).get("complete_at", 0)
        return int(src)
    except Exception:
        return 0


def _watched_at(cfg: dict[str, Any]) -> float:
    try:
        s = cfg.get("scrobble") or {}
        src = (s.get("simkl") or {}).get("watched_at")
        if src is None:
            src = (s.get("trakt") or {}).get("watched_at", 90.0)
        return float(src)
    except Exception:
        return 90.0


def _simkl_watched_at(cfg: dict[str, Any]) -> float:
    return max(scrobble_watch_policy("simkl")["minimum"], min(100.0, _watched_at(cfg)))


def _regress_tolerance_percent(cfg: dict[str, Any]) -> int:
    try:
        s = cfg.get("scrobble") or {}
        src = (s.get("simkl") or {}).get("regress_tolerance_percent")
        if src is None:
            src = (s.get("trakt") or {}).get("regress_tolerance_percent", 5)
        return int(src)
    except Exception:
        return 5


def _watch_pause_debounce(cfg: dict[str, Any]) -> int:
    try:
        return int(((cfg.get("scrobble") or {}).get("watch") or {}).get("pause_debounce_seconds", 5))
    except Exception:
        return 5


def _watch_suppress_start_at(cfg: dict[str, Any]) -> float:
    try:
        return float(((cfg.get("scrobble") or {}).get("watch") or {}).get("suppress_start_at", 99))
    except Exception:
        return 99.0

def _progress_step(cfg: dict[str, Any]) -> int:
    try:
        s = cfg.get("scrobble") or {}
        step = (s.get("simkl") or {}).get("progress_step")
        if step is None:
            step = (s.get("trakt") or {}).get("progress_step", 25)
        step_i = int(step)
    except Exception:
        step_i = 25
    return int(progress_step(step_i))


def _quantize_progress(p: int, step: int, action: str) -> int:
    v = int(_clamp(p))
    if step <= 1 or action == "stop":
        return v
    if v < step:
        return max(1, v)
    q = (v // step) * step
    return max(1, min(100, q))

def _clamp(p: Any) -> float:
    try:
        v = float(p)
    except Exception:
        v = 0.0
    return max(0, min(100, v))


def _ar_base_path() -> Path:
    from cw_platform.config_base import CONFIG_BASE

    return CONFIG_BASE()


def _ar_seen(key: str) -> bool:
    return not once_per_ttl(
        _ar_base_path(),
        "auto_remove_seen",
        key,
        ttl_seconds=_AR_TTL,
    )


def _ar_key(ids: dict[str, Any], media_type: str, scope: str = "") -> str:
    for k in ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb"):
        v = ids.get(k)
        if v:
            return f"{scope}|{media_type}:{k}:{v}" if scope else f"{media_type}:{k}:{v}"
    try:
        base = f"{media_type}:{json.dumps(ids, sort_keys=True)}"
        return f"{scope}|{base}" if scope else base
    except Exception:
        base = f"{media_type}:title/year"
        return f"{scope}|{base}" if scope else base


def _norm_type(t: str) -> str:
    s = (t or "").strip().lower()
    if s.endswith("s"):
        s = s[:-1]
    if s == "series":
        s = "show"
    return s


def _cfg_delete_enabled(cfg: dict[str, Any], media_type: str) -> bool:
    s = cfg.get("scrobble") or {}
    watch = s.get("watch") or {}
    route_opts_raw = watch.get("route_options")
    route_opts: dict[str, Any] = route_opts_raw if isinstance(route_opts_raw, dict) else {}
    route_mode = str(route_opts.get("auto_remove_watchlist") or "inherit").strip().lower()
    if route_mode == "off":
        return False
    if not s.get("delete_plex"):
        if route_mode != "on":
            return False
    types = s.get("delete_plex_types") or []
    mt = _norm_type(media_type)
    if isinstance(types, str):
        return _norm_type(types) == mt
    try:
        allowed = {_norm_type(x) for x in types if str(x).strip()}
    except Exception:
        return False
    return mt in allowed


def _ids(ev: Any) -> dict[str, Any]:
    ids = getattr(ev, "ids", {}) or {}
    return {k: ids[k] for k in _SIMKL_ID_KEYS if ids.get(k)}


def _show_ids(ev: Any) -> dict[str, Any]:
    ids = getattr(ev, "ids", {}) or {}
    m: dict[str, Any] = {}
    for key in _SIMKL_ID_KEYS:
        show_key = f"{key}_show"
        if ids.get(show_key):
            m[key] = ids[show_key]
    return m


def _auto_remove_across(ev: Any, cfg: dict[str, Any], scope: str = "") -> None:
    try:
        mt = _norm_type(str(getattr(ev, "media_type", "") or ""))
        if not _cfg_delete_enabled(cfg, mt):
            return
        ids = _show_ids(ev) if mt == "episode" else _ids(ev)
        if not ids:
            ids = _ids(ev)
        if not ids:
            return
        key = _ar_key(ids, mt, scope=scope)
        if _ar_seen(key):
            return
        try:
            _rm_across(ids, mt, scope=scope)
            return
        except Exception:
            pass
        try:
            if _rm_across_api:
                _rm_across_api(ids, mt)  # type: ignore[misc]
            return
        except Exception:
            pass
    except Exception:
        pass


def _media_name(ev: Any) -> str:
    if getattr(ev, "media_type", "") == "episode":
        s = getattr(ev, "season", None)
        n = getattr(ev, "number", None)
        t = getattr(ev, "title", None) or "?"
        try:
            return f"{t} S{int(s or 0):02d}E{int(n or 0):02d}"
        except Exception:
            return t
    return getattr(ev, "title", None) or "?"


def _ids_desc_map(ids: dict[str, Any]) -> str:
    for k in ("simkl", "tmdb", "imdb", "tvdb", "trakt", "mal", "anilist", "kitsu", "anidb"):
        v = ids.get(k)
        if v is not None:
            return f"{k}:{v}"
    return "title/year"


def _extract_skeleton_from_body(b: dict[str, Any]) -> dict[str, Any]:
    out = dict(b)
    out.pop("progress", None)
    out.pop("app_version", None)
    out.pop("app_date", None)
    return out


def _body_ids_desc(b: dict[str, Any]) -> str:
    ids = (
        (b.get("movie") or {}).get("ids")
        or (b.get("show") or {}).get("ids")
        or (b.get("anime") or {}).get("ids")
        or (b.get("episode") or {}).get("ids")
        or {}
    )
    return _ids_desc_map(ids if isinstance(ids, dict) else {})


def _anime_absolute(ev: Any) -> int | None:
    raw = getattr(ev, "raw", {}) or {}
    values: list[Any] = []
    if isinstance(raw, Mapping):
        values.extend([raw.get("_simkl_episode_number"), raw.get("_anime_absolute")])
        amap = raw.get("_cw_anime_map")
        if isinstance(amap, Mapping):
            values.append(amap.get("absolute"))
    for value in values:
        try:
            num = int(str(value).strip())
        except Exception:
            continue
        if num > 0:
            return num
    return None


def _mapped_anime_ids(ev: Any, show: Mapping[str, Any]) -> dict[str, Any]:
    raw = getattr(ev, "raw", {}) or {}
    out: dict[str, Any] = {}
    if isinstance(raw, Mapping):
        amap = raw.get("_cw_anime_map")
        if isinstance(amap, Mapping):
            namespace = str(amap.get("namespace") or "").strip().lower()
            target = str(amap.get("target_id") or "").strip()
            if namespace in _SIMKL_ANIME_ID_KEYS and target:
                out[namespace] = target
    if show.get("simkl"):
        out["simkl"] = show["simkl"]
    return out


def _bodies(ev: Any, p: float) -> list[dict[str, Any]]:
    ids = _ids(ev)
    show = _show_ids(ev)
    media_type = str(getattr(ev, "media_type", "") or "").lower()
    is_anime_type = media_type == "anime"
    has_anime_ids = any((getattr(ev, "ids", {}) or {}).get(k) for k in (
        "mal",
        "anidb",
        "anilist",
        "kitsu",
        "mal_show",
        "anidb_show",
        "anilist_show",
        "kitsu_show",
    ))
    parent = "anime" if (is_anime_type or has_anime_ids) else "show"

    if media_type == "movie":
        if is_anime_type or has_anime_ids:
            anime_ids = {k: ids[k] for k in _SIMKL_ANIME_ID_KEYS if ids.get(k)}
            if anime_ids:
                return [{"progress": p, "anime": {"ids": anime_ids}}]
            payload: dict[str, Any] = {"title": getattr(ev, "title", None)}
            year = getattr(ev, "year", None)
            if year is not None:
                payload["year"] = year
            return [{"progress": p, "anime": payload}]
        if ids:
            return [{"progress": p, "movie": {"ids": ids}}]
        payload = {"title": getattr(ev, "title", None)}
        year = getattr(ev, "year", None)
        if year is not None:
            payload["year"] = year
        return [{"progress": p, "movie": payload}]

    bodies: list[dict[str, Any]] = []
    season = getattr(ev, "season", None)
    number = getattr(ev, "number", None)
    has_sn = season is not None and number is not None
    absolute = _anime_absolute(ev) if parent == "anime" else None

    anime_ids = _mapped_anime_ids(ev, show) if absolute is not None and parent == "anime" else {}
    if absolute is not None and anime_ids:
        bodies.append(
            {
                "progress": p,
                "anime": {"ids": anime_ids},
                "episode": {"number": absolute},
            }
        )
    if has_sn and show:
        bodies.append(
            {
                "progress": p,
                parent: {"ids": show},
                "episode": {"season": season, "number": number},
            }
        )
    if has_sn and not show:
        series_payload: dict[str, Any] = {"title": getattr(ev, "title", None)}
        year = getattr(ev, "year", None)
        if year is not None:
            series_payload["year"] = year
        bodies.append(
            {
                "progress": p,
                parent: series_payload,
                "episode": {"season": season, "number": number},
            }
        )
    if ids:
        bodies.append({"progress": p, "episode": {"ids": ids}})

    if bodies:
        return bodies

    return [
        {
            "progress": p,
            parent: {"ids": show or {}},
            "episode": {"season": season or 0, "number": number or 0},
        }
    ]


class SimklSink(ScrobbleSink):
    def __init__(self, logger: Any | None = None, cfg_provider: Callable[[], dict[str, Any]] | None = None, instance_id: str | None = None) -> None:
        self._cfg_provider = cfg_provider
        self._instance_id = normalize_instance_id(instance_id)
        self._last_sent: dict[str, float] = {}
        self._p_sess: dict[tuple[str, str], float] = {}
        self._p_step: dict[tuple[str, str], int] = {}
        self._a_sess: dict[tuple[str, str], str] = {}
        self._p_glob: dict[str, float] = {}
        self._best: dict[str, dict[str, Any]] = {}
        self._completed: dict[str, float] = {}
        self._unknown: dict[str, float] = {}
        self._ids_logged: set[str] = set()
        self._last_intent_path: dict[str, str] = {}
        self._last_intent_prog: dict[str, int] = {}
        self._warn_no_token = False
        self._warn_no_key = False
        self._rewatch_scope = ""

    def _route_source(self, cfg: dict[str, Any]) -> tuple[str, str]:
        watch = ((cfg.get("scrobble") or {}).get("watch") or {}) if isinstance(cfg, dict) else {}
        source = str(watch.get("route_provider") or "watcher").strip().lower() or "watcher"
        source_instance = str(watch.get("route_provider_instance") or "default").strip() or "default"
        return source, source_instance

    def _rewatch_log(self, ev: Any, cfg: dict[str, Any], event: str, **fields: Any) -> None:
        watch = (cfg.get("scrobble") or {}).get("watch") or {}
        source, instance = self._route_source(cfg)
        session = getattr(ev, "session_key", None) or getattr(ev, "session", None)
        context = {
            "route": watch.get("route_id") or "-",
            "method": watch.get("event_method") or (getattr(ev, "raw", None) or {}).get("_cw_activity_method") or "watcher",
            "source": source, "source_instance": instance, "destination_instance": self._instance_id,
            "profile": watch.get("route_effective_profile_id") or "-",
            "session_ref": hashlib.sha256(str(session).encode()).hexdigest()[:12] if session else "-",
            "user": _mask_account(getattr(ev, "account", None)),
            "media_type": getattr(ev, "media_type", None), "media": self._ckey(ev),
            **fields,
        }
        secrets = [str((cfg.get("simkl") or {}).get(name) or "") for name in ("access_token", "api_key", "client_id")]
        for field, value in context.items():
            if isinstance(value, str):
                for secret in secrets:
                    if secret:
                        value = value.replace(secret, "[redacted]")
                context[field] = value
        _log(f"rewatch.{event} " + json.dumps(context, ensure_ascii=True, separators=(",", ":")), "DEBUG")

    def _mkey(self, ev: Any) -> str:
        ids = getattr(ev, "ids", {}) or {}
        parts: list[str] = []
        for k in _SIMKL_ID_KEYS:
            if ids.get(k):
                parts.append(f"{k}:{ids[k]}")
        if getattr(ev, "media_type", "") == "episode":
            for k in _SIMKL_ID_KEYS:
                show_key = f"{k}_show"
                if ids.get(show_key):
                    parts.append(f"{show_key}:{ids[show_key]}")
            parts.append(f"S{int(getattr(ev, 'season', 0) or 0):02d}E{int(getattr(ev, 'number', 0) or 0):02d}")
        if not parts:
            t = getattr(ev, "title", None) or ""
            y = getattr(ev, "year", None) or 0
            base = f"{t}|{y}"
            if getattr(ev, "media_type", "") == "episode":
                base += f"|S{int(getattr(ev, 'season', 0) or 0):02d}E{int(getattr(ev, 'number', 0) or 0):02d}"
            parts.append(base)
        return "|".join(parts)

    def _ckey(self, ev: Any) -> str:
        ids = getattr(ev, "ids", {}) or {}
        if ids.get("plex"):
            return f"plex:{ids.get('plex')}"
        return self._mkey(ev)

    def _debounced(self, session_key: str | None, action: str, debounce_s: int) -> bool:
        if action == "start":
            return False
        k = f"{session_key or '?'}:{action}"
        now = time.time()
        if (now - self._last_sent.get(k, 0.0)) < max(1, int(debounce_s)):
            return True
        self._last_sent[k] = now
        return False

    def _should_log_intent(self, key: str, path: str, prog: int) -> bool:
        lp = self._last_intent_path.get(key)
        pp = self._last_intent_prog.get(key, -1)
        changed = (lp != path) or (abs(int(prog) - int(pp)) >= 5)
        if changed:
            self._last_intent_path[key] = path
            self._last_intent_prog[key] = int(prog)
        return changed

    def _note_watch(self, ev: Any, action: str, cfg: dict[str, Any], prog: Any, status: str = "ok", reason: str | None = None) -> None:
        try:
            src, src_inst = self._route_source(cfg)
            record_watch(
                ev, action=action, source_provider=src, source_instance=src_inst,
                destination_provider="simkl", destination_instance=self._instance_id,
                status=status, progress=prog, reason=reason,
            )
        except Exception:
            pass

    def send(self, ev: Any, cfg: dict[str, Any] | None = None) -> Any:
        cfg = cfg or (self._cfg_provider() if self._cfg_provider else None) or _cfg()
        if not isinstance(cfg, dict):
            cfg = {}
        cfg = dict(cfg)
        block = _merged_provider_block(cfg, "simkl", self._instance_id)
        cfg["simkl"] = block if self._instance_id == "default" else {**block, "instances": {self._instance_id: dict(block)}}
        s = cfg.get("simkl") or {}
        api_key = s.get("api_key") or s.get("client_id")
        token = _fresh_token(s, self._instance_id)
        if token:
            s["access_token"] = token

        if not api_key:
            if not self._warn_no_key:
                _log("Missing simkl.api_key/client_id in config.json — skipping scrobble", "ERROR")
                self._warn_no_key = True
            return {"ok": True, "log_status": "skipped", "reason": "not_configured"}

        if not token:
            if not self._warn_no_token:
                _log("Missing SIMKL access_token — connect SIMKL to enable scrobble", "ERROR")
                self._warn_no_token = True
            return {"ok": True, "log_status": "skipped", "reason": "not_configured"}

        action_in = (getattr(ev, "action", "") or "").lower().strip()
        action = action_in if action_in in ("start", "pause", "stop") else "stop"
        sess = getattr(ev, "session_key", None) or getattr(ev, "session", None)
        sk = str(sess or "?")
        mk = self._mkey(ev)
        rewatch_mode = rewatches.enabled(cfg)
        if rewatch_mode or action == "stop":
            self._rewatch_log(ev, cfg, "event", enabled=rewatch_mode, action=action, progress=_clamp(getattr(ev, "progress", 0) or 0))
        if rewatch_mode:
            sk = json.dumps([sk, getattr(ev, "server_uuid", None), str(getattr(ev, "account", None) or "").casefold()])
            mk = json.dumps([getattr(ev, "server_uuid", None), str(getattr(ev, "account", None) or "").casefold(), mk])
            scope = rewatches.account_key(cfg) + json.dumps((cfg.get("scrobble") or {}).get("watch") or {}, sort_keys=True)
            if scope != self._rewatch_scope:
                for cache in (self._last_sent, self._p_sess, self._p_step, self._a_sess, self._p_glob, self._best, self._completed, self._unknown):
                    cache.clear()
                self._rewatch_scope = scope

        p_now = _clamp(getattr(ev, "progress", 0) or 0)
        force_seek = bool((getattr(ev, 'raw', None) or {}).get('_cw_seek'))
        preserve_stop = bool((getattr(ev, 'raw', None) or {}).get('_cw_preserve_stop'))
        tol = _regress_tolerance_percent(cfg)
        p_sess = self._p_sess.get((sk, mk), -1)
        p_glob = self._p_glob.get(mk, -1)

        last_act = self._a_sess.get((sk, mk))
        last_bucket = self._p_step.get((sk, mk), -1)

        if rewatch_mode and action == "start" and last_act == "start":
            self._p_sess[(sk, mk)] = p_now
            self._rewatch_log(ev, cfg, "skip", reason="unchanged_playback_state")
            return {"ok": True, "skipped": True, "reason": "unchanged_playback_state"}

        if action == "start":
            self._note_watch(ev, "start", cfg, p_now)

        name = _media_name(ev)
        key = self._ckey(ev)

        unknown_until = self._unknown.get(mk, 0.0)
        if unknown_until > time.time():
            _log(f"skip action={action} media='{name}' reason=unknown_on_simkl", "DEBUG")
            return {"ok": True, "skipped": True, "reason": "unknown_on_simkl", "retryable": False}
        if unknown_until:
            self._unknown.pop(mk, None)


        if force_seek:
            if action == "start":
                p_send = max(2, p_now)
            else:
                p_send = p_now
        elif action == "start":
            if p_now <= 2 and (p_sess >= 10 or p_glob >= 10):
                p_send = 2
                self._p_glob[mk] = max(2, p_glob if p_glob >= 0 else 2)
                self._p_sess[(sk, mk)] = 2
            else:
                if p_now == 0 and p_glob > 0:
                    p_send = max(2, p_glob)
                elif p_glob >= 0 and (p_glob - p_now) > 0 and (p_glob - p_now) <= tol and p_now > 2:
                    p_send = p_glob
                else:
                    p_send = max(2, p_now)
        else:
            p_base = p_now
            if action == "pause" and p_base >= 98 and p_sess >= 0 and p_sess < 95:
                _log(f"Clamp suspicious pause 100% → {p_sess}%", "DEBUG")
                p_base = p_sess
            if p_sess < 0 or p_base >= p_sess or (p_sess - p_base) >= tol:
                p_send = p_base
            else:
                p_send = p_sess

        thr = _stop_pause_threshold(cfg)
        last_sess = p_sess
        watched_at = _simkl_watched_at(cfg)
        if rewatch_mode and action_in == "stop":
            p_send = p_now
        suppress_at = _watch_suppress_start_at(cfg)

        if action == "start" and p_send >= suppress_at:
            if rewatch_mode:
                self._rewatch_log(ev, cfg, "skip", reason="suppress_start", progress=p_send, threshold=suppress_at)
            _log(f"suppress start at {p_send}% (>= {suppress_at}%)", "DEBUG")
            if p_send > (p_glob if p_glob >= 0 else -1):
                self._p_glob[mk] = p_send
            self._p_sess[(sk, mk)] = p_send
            return {"ok": True, "log_status": "skipped", "reason": "start_suppressed"}

        if action_in == "stop":
            if (not preserve_stop) and p_send >= 98 and last_sess >= 0 and last_sess < thr and (p_send - last_sess) >= 30:
                _log(f"Demote STOP→PAUSE (jump {last_sess}%→{p_send}%, thr={thr})", "DEBUG")
                action = "pause"
                p_send = last_sess
            else:
                action = resolve_stop_action(p_send, watched_at)
                if action == "pause":
                    _log(f"Hold STOP→PAUSE below watched_at ({p_send:.0f}% < {watched_at:.0f}%)", "DEBUG")
            if rewatch_mode:
                self._rewatch_log(ev, cfg, "threshold", progress=p_now, sent_progress=p_send, watched_at=watched_at, action=action)

        step = _progress_step(cfg)
        p_payload = int(float(p_send))
        bucket: int | None = None
        if action == "start" and step > 1 and not force_seek:
            bucket = (int(float(p_send)) // step) * step
            if bucket < 1:
                bucket = 1
            if last_act == "start" and last_bucket >= 0 and bucket <= int(last_bucket):
                self._p_sess[(sk, mk)] = int(p_send)
                if int(p_send) > (p_glob if p_glob >= 0 else -1):
                    self._p_glob[mk] = int(p_send)
                return {"ok": True, "log_status": "skipped", "reason": "progress_step",
                        "progress_step": step, "previous_bucket": last_bucket, "progress_bucket": bucket}
            if last_act == "start":
                p_payload = bucket

        self._p_sess[(sk, mk)] = p_send
        if p_send > (p_glob if p_glob >= 0 else -1):
            self._p_glob[mk] = p_send

        done_key = f"{sk}:{mk}"
        record_complete = action == "stop" and p_send >= watched_at
        if not rewatch_mode and record_complete and self._completed.get(done_key, -1.0) >= watched_at:
            return {"ok": True, "log_status": "skipped", "reason": "session_completed"}
        if action_in != "stop":
            if self._debounced(sk, action, _watch_pause_debounce(cfg)):
                if rewatch_mode:
                    self._rewatch_log(ev, cfg, "skip", reason="debounce", action=action)
                return {"ok": True, "log_status": "skipped", "reason": "debounced"}
        path = {"start": "/scrobble/start", "pause": "/scrobble/pause", "stop": "/scrobble/stop"}[action]
        completion_key = None
        allow_rewatch = False
        if rewatch_mode and record_complete:
            plan, identity = rewatches.account(cfg, _get, lambda event, **fields: self._rewatch_log(ev, cfg, event, **fields))
            if plan == "unknown":
                self._rewatch_log(ev, cfg, "skip", reason="simkl_plan_unavailable", retryable=True)
                return {"ok": False, "error": "simkl_plan_unavailable", "retryable": True}
            completion_key = rewatches.completion_key(cfg, ev, identity, f"{getattr(ev, 'media_type', '')}:{self._ckey(ev)}")
            if completion_key:
                try:
                    claimed = rewatches.claim(completion_key)
                except Exception:
                    self._rewatch_log(ev, cfg, "dedupe", decision="storage_error", retryable=False)
                    return {"ok": False, "error": "rewatch_dedupe_unavailable", "retryable": False}
                self._rewatch_log(ev, cfg, "dedupe", decision=claimed, retention_hours=48)
                if claimed == "done":
                    return {"ok": True, "skipped": True, "reason": "completion_already_processed"}
                if claimed == "uncertain":
                    return {"ok": False, "error": "rewatch_delivery_unconfirmed", "retryable": False}
                allow_rewatch = plan in {"pro", "vip"}
            reason = "eligible" if allow_rewatch else "missing_session" if not completion_key else "pro_required"
            self._rewatch_log(ev, cfg, "eligibility", plan=plan, session_known=bool(completion_key), allow_rewatch=allow_rewatch, reason=reason)

        best = self._best.get(key)
        best_skel: dict[str, Any] | None = None
        best_desc = "title/year"
        if isinstance(best, dict):
            skel = best.get("skeleton")
            if isinstance(skel, dict):
                best_skel = skel
                bd = best.get("ids_desc")
                if isinstance(bd, str):
                    best_desc = bd

        bodies = [{**b, **_app_meta(cfg)} for b in _bodies(ev, float(p_payload))]
        if best_skel is not None:
            b0 = {"progress": float(p_payload), **best_skel, **_app_meta(cfg)}
            if self._should_log_intent(key, path, int(float(b0.get("progress") or p_send))):
                _log(f"intent path={path} ids={best_desc} p={b0.get('progress')}", "DEBUG")
            bodies = [b0] + [b for b in bodies if _body_ids_desc(b) != best_desc]

        last_err: dict[str, Any] | None = None
        for i, body in enumerate(bodies):
            if not (best_skel is not None and i == 0):
                intent_prog = int(float(body.get("progress") or p_send))
                if self._should_log_intent(key, path, intent_prog):
                    _log(f"intent path={path} ids={_body_ids_desc(body)} p={body.get('progress')}", "DEBUG")
            if rewatch_mode:
                self._rewatch_log(ev, cfg, "request", path=path, progress=body.get("progress"), allow_rewatch=allow_rewatch, representation=i + 1, ids=_body_ids_desc(body))
            res = self._send_rewatch_http(path, body, cfg, allow_rewatch) if rewatch_mode else self._send_http(path, body, cfg)
            if rewatch_mode:
                self._rewatch_log(ev, cfg, "response", path=path, http_status=res.get("status"), outcome=res.get("diagnostic"), api_error=res.get("api_error"), elapsed_ms=res.get("elapsed_ms"))
            if res.get("ok"):
                record_playback(ev, cfg, delivery="succeeded")
                if rewatch_mode and record_complete:
                    response = res.get("resp")
                    response = response if isinstance(response, dict) else {}
                    rewatch_status = response.get("rewatch_status")
                    saved = response.get("action") == "scrobble" and (
                        rewatch_status in {"active", "completed", "closed", "first_watch"}
                        or (not allow_rewatch and rewatch_status is None)
                    )
                    if completion_key:
                        self._finish_rewatch(ev, cfg, completion_key)
                    self._rewatch_log(ev, cfg, "result", action=response.get("action"), rewatch_status=rewatch_status, saved=saved)
                    if rewatch_status == "pro_required":
                        rewatches.downgrade(cfg)
                        self._rewatch_log(ev, cfg, "plan", cache="updated", plan="free", reason="pro_required")
                    if not saved:
                        reason = str(rewatch_status or ("pause" if response.get("action") == "pause" else "rewatch_unconfirmed"))
                        self._note_watch(ev, action, cfg, p_send, status="skipped", reason=reason)
                        return {"ok": True, "skipped": True, "reason": reason}
                try:
                    act = (res.get("resp") or {}).get("action") or path.rsplit("/", 1)[-1]
                except Exception:
                    act = path.rsplit("/", 1)[-1]
                _log(f"send path={path} status={res['status']} action={act}", "DEBUG")
                self._best[key] = {
                    "skeleton": _extract_skeleton_from_body(body),
                    "ids_desc": _body_ids_desc(body),
                    "ts": time.time(),
                }
                try:
                    acc = getattr(ev, "account", None)
                    prog_val = float(body.get("progress") or p_send)
                    _log(f"scrobble {act} user='{_mask_account(acc)}' p={prog_val:.1f}% media='{name}'", "INFO")
                except Exception:
                    pass
                if record_complete:
                    src, src_inst = self._route_source(cfg)
                    try:
                        record_scrobble_event(
                            ev,
                            source=src,
                            source_instance=src_inst,
                            target="simkl",
                            target_instance=self._instance_id,
                            progress=p_send,
                        )
                    except Exception:
                        pass
                    _auto_remove_across(ev, cfg, scope=f"simkl:{self._instance_id}")
                    self._completed[done_key] = p_send
                self._a_sess[(sk, mk)] = action
                if action == "start" and step > 1 and bucket is not None:
                    self._p_step[(sk, mk)] = int(bucket)
                return
            last_err = res
            if res.get("status") == 404 and i + 1 < _MAX_REPRESENTATIONS:
                _log("404 with current representation → trying alternate", "WARN")
                continue
            break

        if last_err and int(last_err.get("status") or 0) == 404:
            self._unknown[mk] = time.time() + _UNKNOWN_TTL
            _log(f"SIMKL does not know media='{name}', skipping it for {int(_UNKNOWN_TTL / 3600)}h", "WARN")

        if rewatch_mode and last_err:
            status = int(last_err.get("status") or 0)
            reason = "duplicate_stop" if status == 409 else f"simkl_http_{status}" if status else "rewatch_delivery_unconfirmed"
            if completion_key and 400 <= status < 500:
                self._finish_rewatch(ev, cfg, completion_key, release=status in {400, 401, 403, 404, 423, 429})
            self._rewatch_log(ev, cfg, "failure", path=path, reason=reason, cause=last_err.get("diagnostic"), http_status=status, retryable=False)
            self._note_watch(ev, action, cfg, p_send, status="skipped" if status == 409 else "fail", reason=reason)
            return {"ok": status == 409, "skipped": status == 409, "reason": reason, "error": reason, "retryable": False}

        if last_err and last_err.get("status") == 409 and action == "stop":
            _log("Treating 409 (duplicate stop) as watched; proceeding to auto-remove", "WARN")
            if record_complete:
                src, src_inst = self._route_source(cfg)
                try:
                    record_scrobble_event(
                        ev,
                        source=src,
                        source_instance=src_inst,
                        target="simkl",
                        target_instance=self._instance_id,
                        progress=p_send,
                    )
                except Exception:
                    pass
                _auto_remove_across(ev, cfg, scope=f"simkl:{self._instance_id}")
                self._completed[done_key] = p_send
            return

        if last_err:
            record_playback(ev, cfg, delivery="failed", reason=str(last_err.get("status") or ""))
            _log(f"{path} {last_err.get('status')} err={last_err.get('resp')}", "ERROR")
            if action in ("start", "stop"):
                self._note_watch(ev, action, cfg, p_send, status="fail", reason=str(last_err.get("status") or ""))

    def _finish_rewatch(self, ev: Any, cfg: dict[str, Any], key: str, *, release: bool = False) -> None:
        try:
            rewatches.finish(key, release=release)
        except Exception:
            self._rewatch_log(ev, cfg, "dedupe", decision="storage_error", operation="release" if release else "finish")
            raise
        self._rewatch_log(ev, cfg, "dedupe", decision="released" if release else "finished")

    def _send_rewatch_http(self, path: str, body: dict[str, Any], cfg: dict[str, Any], allow_rewatch: bool) -> dict[str, Any]:
        started = time.monotonic()
        try:
            response = _post(path, body, cfg, allow_rewatch=allow_rewatch)
            try:
                payload = response.json()
            except Exception:
                payload = None
            valid = isinstance(payload, dict) and payload.get("action") in ("start", "pause", "stop", "scrobble")
            diagnostic = "http_error" if response.status_code >= 400 else "ok" if valid else "invalid_response"
            error = payload.get("error") if isinstance(payload, dict) else None
            code = error.get("code") if isinstance(error, dict) else error
            api_error = code if code in ("RATE_LIMIT", "invalid_token", "user_token_failed", "user_token_required", "client_id_failed", "id_err") else None
            return {"ok": 200 <= response.status_code < 300, "status": response.status_code, "resp": payload,
                    "diagnostic": diagnostic, "api_error": api_error, "elapsed_ms": round((time.monotonic() - started) * 1000)}
        except SIMKLQuotaError as exc:
            return {"ok": False, "status": 429, "resp": "user_limit_exceeded", "retryable": False, "retry_at": exc.until}
        except requests.Timeout:
            diagnostic = "timeout"
        except requests.ConnectionError:
            diagnostic = "connection_error"
        except Exception:
            diagnostic = "request_error"
        return {"ok": False, "status": 0, "resp": None, "diagnostic": diagnostic,
                "elapsed_ms": round((time.monotonic() - started) * 1000)}

    def _send_http(self, path: str, body: dict[str, Any], cfg: dict[str, Any]) -> dict[str, Any]:
        backoff = 1.0
        for _ in range(6):
            try:
                r = _post(path, body, cfg)
            except SIMKLQuotaError as exc:
                return {"ok": False, "status": 429, "resp": "user_limit_exceeded", "retryable": False, "retry_at": exc.until}
            except Exception:
                time.sleep(backoff)
                backoff = min(8.0, backoff * 2)
                continue

            s = r.status_code
            if s in (423, 429):
                ra = r.headers.get("Retry-After")
                try:
                    wait = float(ra) if ra else backoff
                except Exception:
                    wait = backoff
                time.sleep(max(1.0, min(20.0, wait)))
                backoff = min(8.0, backoff * 2)
                continue

            if 500 <= s < 600:
                time.sleep(backoff)
                backoff = min(8.0, backoff * 2)
                continue

            if s >= 400:
                short = (r.text or "")[:400]
                try:
                    j = r.json()
                    return {"ok": False, "status": s, "resp": j}
                except Exception:
                    return {"ok": False, "status": s, "resp": short}

            try:
                return {"ok": True, "status": s, "resp": r.json()}
            except Exception:
                return {"ok": True, "status": s, "resp": (r.text or "")[:400]}
        return {"ok": False, "status": 429, "resp": "rate_limited"}
