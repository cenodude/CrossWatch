# providers/webhooks/plex.py
# CrossWatch - Plex Scrobble Webhook Module
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import base64
import hashlib
import hmac
import re
import time
import defusedxml.ElementTree as ET
from typing import Any, Callable, Iterable, Mapping

import requests

from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.config_base import load_config, save_config
from cw_platform.provider_instances import normalize_instance_id
from cw_platform.trakt_http import paced_request as trakt_paced_request

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

from providers.scrobble.currently_watching import update_from_payload as _cw_update
from providers.scrobble._auto_remove_watchlist import remove_across_providers_by_ids as _rm_across
from providers.scrobble.scrobble import mask_account as _mask_account
from providers.scrobble._show_tmdb import show_tmdb_id
from providers.scrobble.plex.ratings_sync import RATING_SINKS, archive_rating_results
from providers.scrobble.sources import source_enabled
from providers.sync.plex._utils import _resolve_verify_from_cfg
from providers.webhooks.config import configured_webhook_sinks, profile_scoped_webhook, webhook_sink_instance
from providers.webhooks.dispatch import dispatch_scrobble as _dispatch_scrobble

try:
    from api.watchlistAPI import remove_across_providers_by_ids as _rm_across_api
except Exception:
    _rm_across_api = None

TRAKT_API = "https://api.trakt.tv"

_SCROBBLE_STATE: dict[str, dict[str, Any]] = {}
_TRAKT_ID_CACHE: dict[tuple[Any, ...], Any] = {}
_LAST_FINISH_BY_ACC: dict[str, dict[str, Any]] = {}
_LAST_RATING_BY_ACC: dict[tuple[str, str, str, str], dict[str, Any]] = {}


_PAT_IMDB = re.compile(r"(?:com\.plexapp\.agents\.imdb|imdb)://(tt\d+)", re.I)
_PAT_TMDB = re.compile(r"(?:com\.plexapp\.agents\.tmdb|tmdb)://(\d+)", re.I)
_PAT_TVDB = re.compile(r"(?:com\.plexapp\.agents\.thetvdb|thetvdb|tvdb)://(\d+)", re.I)

_DEF_WEBHOOK: dict[str, Any] = {
    "pause_debounce_seconds": 5,
    "suppress_start_at": 99,
    "filters_plex": {
        "username_whitelist": [],
        "server_uuid": "",
        "server_uuid_whitelist": [],
        "server_uuid_blacklist": [],
    },
    "probe_session_progress": True,
    "plex_trakt_ratings": False,
    "plex_simkl_ratings": False,
    "plex_mdblist_ratings": False,
    "plex_crosswatch_ratings": False,
    "plex_floppy_ratings": False,
    "plex_punchplay_ratings": False,
    "plex_flicklist_ratings": False,
    "plex_scrob_ratings": False,
    "plex_silo_ratings": False,
    "plex_wetrakr_ratings": False,
    "plex_movieparadise_ratings": False,
    "plex_bingebase_ratings": False,
    "plex_anilist_ratings": False,
    "plex_kitsu_ratings": False,
    "plex_myanimelist_ratings": False,
}

_DEF_TRAKT: dict[str, Any] = {
    "stop_pause_threshold": 80,
    "force_stop_at": 95,
    "regress_tolerance_percent": 5,
}


def _sinks_from_webhook_cfg(cfg: dict[str, Any], provider_instance: Any = None) -> set[str]:
    return set(configured_webhook_sinks(cfg, "plex", provider_instance))


def _call_remove_across(ids: dict[str, Any], media_type: str, origin: str = "") -> None:
    if not isinstance(ids, dict) or not ids:
        return
    try:
        cfg = _load_config()
        s = (cfg.get("scrobble") or {})
        if not s.get("delete_plex"):
            return
        tps = s.get("delete_plex_types") or []
        mt = (media_type or "").strip().lower()
        allow = False
        if isinstance(tps, list):
            allow = (mt in tps) or ((mt.rstrip("s") + "s") in tps)
        elif isinstance(tps, str):
            allow = mt in tps
        if not allow:
            return
    except Exception:
        pass
    try:
        if callable(_rm_across):
            _rm_across(ids, media_type, scope=origin or None)
            return
    except Exception:
        pass
    try:
        if callable(_rm_across_api):
            _rm_across_api(ids, media_type, origin=origin or None)  # type: ignore[arg-type]
            return
    except Exception:
        pass


def _load_config() -> dict[str, Any]:
    try:
        return load_config()
    except Exception:
        return {}


def _save_config(cfg: dict[str, Any]) -> None:
    try:
        save_config(cfg)
    except Exception:
        pass


def _is_debug() -> bool:
    try:
        rt = (_load_config().get("runtime") or {})
        return bool(rt.get("debug") or rt.get("debug_mods"))
    except Exception:
        return False


def _emit(logger: Callable[..., None] | Any | None, msg: str, level: str = "INFO") -> None:
    lvl_raw = str(level or "INFO")
    lvl_up = lvl_raw.upper()
    try:
        if lvl_up == "DEBUG" and not _is_debug():
            return
    except Exception:
        pass

    try:
        if logger is not None:
            if callable(logger):
                logger(msg, level=lvl_raw, module="SCROBBLE")
                return

            logmeth = getattr(logger, "log", None)
            if callable(logmeth):
                lvlno = {"DEBUG": 10, "INFO": 20, "WARN": 30, "ERROR": 40}.get(lvl_up, 20)
                logmeth(lvlno, msg)
                return

            levmeth = getattr(logger, lvl_raw.lower(), None)
            if callable(levmeth):
                levmeth(msg)
                return
    except Exception:
        pass

    try:
        if BASE_LOG is not None:
            logr = BASE_LOG.child("SCROBBLE")
            if lvl_up == "DEBUG":
                logr.debug(msg)
            elif lvl_up == "INFO":
                logr.info(msg)
            elif lvl_up == "WARN":
                logr.warn(msg)
            elif lvl_up == "ERROR":
                logr.error(msg)
            else:
                logr(msg, level=lvl_up)
            return
    except Exception:
        pass

    try:
        print(f"[SCROBBLE] {lvl_up} {msg}")
    except Exception:
        pass


def _ensure_scrobble(cfg: dict[str, Any], *, persist: bool = True) -> dict[str, Any]:
    changed = False
    sc = cfg.setdefault("scrobble", {})
    wh = sc.setdefault("webhook", {})
    trk = sc.setdefault("trakt", {})

    if "pause_debounce_seconds" not in wh:
        wh["pause_debounce_seconds"] = _DEF_WEBHOOK["pause_debounce_seconds"]
        changed = True
    if "suppress_start_at" not in wh:
        wh["suppress_start_at"] = _DEF_WEBHOOK["suppress_start_at"]
        changed = True
    if "probe_session_progress" not in wh:
        wh["probe_session_progress"] = _DEF_WEBHOOK["probe_session_progress"]
        changed = True
    for key in (
        "plex_trakt_ratings",
        "plex_simkl_ratings",
        "plex_mdblist_ratings",
        "plex_crosswatch_ratings",
        "plex_floppy_ratings",
        "plex_punchplay_ratings",
        "plex_flicklist_ratings",
        "plex_scrob_ratings",
        "plex_silo_ratings",
        "plex_wetrakr_ratings",
        "plex_movieparadise_ratings",
        "plex_bingebase_ratings",
        "plex_anilist_ratings",
        "plex_kitsu_ratings",
        "plex_myanimelist_ratings",
    ):
        if key not in wh:
            wh[key] = _DEF_WEBHOOK.get(key, False)
            changed = True


    flt = wh.setdefault("filters_plex", {})
    if "username_whitelist" not in flt:
        flt["username_whitelist"] = []
        changed = True
    if "server_uuid" not in flt:
        flt["server_uuid"] = ""
        changed = True
    if "server_uuid_whitelist" not in flt:
        flt["server_uuid_whitelist"] = []
        changed = True
    if "server_uuid_blacklist" not in flt:
        flt["server_uuid_blacklist"] = []
        changed = True

    for k, dv in _DEF_TRAKT.items():
        if k not in trk:
            trk[k] = dv
            changed = True

    if changed and persist:
        _save_config(cfg)
    return cfg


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


def _tokens(cfg: dict[str, Any]) -> dict[str, str]:
    tr = cfg.get("trakt") or {}
    au = ((cfg.get("auth") or {}).get("trakt") or {})
    return {
        "client_id": (tr.get("client_id") or "").strip(),
        "client_secret": (tr.get("client_secret") or "").strip(),
        "access_token": (au.get("access_token") or tr.get("access_token") or "").strip(),
        "refresh_token": (au.get("refresh_token") or tr.get("refresh_token") or "").strip(),
    }


def _app_meta(cfg: dict[str, Any]) -> dict[str, str]:
    rt = (cfg.get("runtime") or {})
    av = app_version()
    ad = (rt.get("build_date") or "").strip()
    meta: dict[str, str] = {"app_version": av}
    if ad:
        meta["app_date"] = ad
    return meta


def _headers(cfg: dict[str, Any]) -> dict[str, str]:
    t = _tokens(cfg)
    h = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "trakt-api-version": "2",
        "trakt-api-key": t["client_id"],
        "User-Agent": http_user_agent("Scrobble", override_env="CW_TRAKT_UA"),
    }
    if t["access_token"]:
        h["Authorization"] = f"Bearer {t['access_token']}"
    return h


def _del_trakt(path: str, cfg: dict[str, Any]) -> requests.Response:
    url = f"{TRAKT_API}{path}"
    r = trakt_paced_request(requests.delete, "DELETE", url, headers=_headers(cfg), timeout=12)
    if r.status_code == 401:
        try:
            from providers.auth._auth_TRAKT import webhook_retry_config

            retry_cfg = webhook_retry_config(_tokens(cfg)["access_token"])
            if retry_cfg is None:
                return r
            cfg = retry_cfg
        except Exception:
            return r
        try:
            r = trakt_paced_request(requests.delete, "DELETE", url, headers=_headers(cfg), timeout=12)
        except Exception:
            pass
    return r


def _get_trakt_watching(cfg: dict[str, Any]) -> None:
    try:
        r = trakt_paced_request(requests.get, "GET", f"{TRAKT_API}/users/me/watching", headers=_headers(cfg), timeout=8)
        try:
            body: Any = r.json()
        except Exception:
            body = (r.text or "")[:200]
        _emit(None, f"trakt watching {r.status_code}: {str(body)[:200]}", "DEBUG")
    except Exception as e:
        _emit(None, f"trakt watching check error: {e}", "DEBUG")


def _post_trakt(path: str, body: dict[str, Any], cfg: dict[str, Any], instance_id: Any = None) -> requests.Response:
    from providers.scrobble.trakt import sink as trakt_sink

    inst = normalize_instance_id(instance_id)
    body = {**body, **_app_meta(cfg)}
    r = trakt_sink._post(path, body, cfg, inst)

    if r.status_code == 401 and trakt_sink._tok_refresh(inst, r):
        r = trakt_sink._post(path, body, cfg, inst)

    if r.status_code in (429, 500, 502, 503, 504):
        try:
            ra = float(r.headers.get("Retry-After") or "1")
        except Exception:
            ra = 1.0
        time.sleep(min(max(ra, 0.5), 3.0))
        r = trakt_sink._post(path, body, cfg, inst)
    return r


def _ids_from_candidates_show_first(candidates: Iterable[Any]) -> dict[str, Any]:
    for c in candidates:
        if not c:
            continue
        s = str(c)
        m = _PAT_TVDB.search(s)
        if m:
            return {"tvdb": int(m.group(1))}
        m = _PAT_TMDB.search(s)
        if m:
            return {"tmdb": int(m.group(1))}
        m = _PAT_IMDB.search(s)
        if m:
            return {"imdb": m.group(1)}
    return {}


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
    seen: set[str] = set()
    out: list[str] = []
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


def _episode_ids_from_md(md: dict[str, Any]) -> dict[str, Any]:
    ids: dict[str, Any] = {}
    s = str(md.get("guid") or "")
    if s:
        m = _PAT_TVDB.search(s)
        if m:
            ids["tvdb"] = int(m.group(1))
        m = _PAT_TMDB.search(s)
        if m:
            ids["tmdb"] = int(m.group(1))
        m = _PAT_IMDB.search(s)
        if m:
            ids["imdb"] = m.group(1)
    gi = md.get("Guid") or []
    for g in gi:
        v = g.get("id") if isinstance(g, dict) else (g if isinstance(g, str) else "")
        if not v:
            continue
        m = _PAT_TMDB.search(v)
        if m and "tmdb" not in ids:
            ids["tmdb"] = int(m.group(1))
        m = _PAT_IMDB.search(v)
        if m and "imdb" not in ids:
            ids["imdb"] = m.group(1)
        m = _PAT_TVDB.search(v)
        if m and "tvdb" not in ids:
            ids["tvdb"] = int(m.group(1))
    return ids


def _show_ids_from_md(md: dict[str, Any]) -> dict[str, Any]:
    ids: dict[str, Any] = {}
    for k in ("grandparentGuid", "parentGuid"):
        s = md.get(k)
        if not s:
            continue
        s_str = str(s)
        m = _PAT_TMDB.search(s_str)
        if m and "tmdb" not in ids:
            ids["tmdb"] = int(m.group(1))
        m = _PAT_IMDB.search(s_str)
        if m and "imdb" not in ids:
            ids["imdb"] = m.group(1)
        m = _PAT_TVDB.search(s_str)
        if m and "tvdb" not in ids:
            ids["tvdb"] = int(m.group(1))
    return ids


def _plex_base_token(cfg: dict[str, Any]) -> tuple[str, str]:
    px = cfg.get("plex") or {}
    base = (px.get("server_url") or px.get("base_url") or "http://127.0.0.1:32400").strip().rstrip("/")
    if "://" not in base:
        base = f"http://{base}"
    return base, (px.get("account_token") or px.get("token") or "")


def _plex_show_ids_from_metadata(
    cfg: dict[str, Any],
    md: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any]:
    try:
        rk_candidates: list[str] = []
        for key in ("grandparentRatingKey", "parentRatingKey"):
            val = md.get(key)
            if val is None:
                continue
            s = str(val).strip()
            if not s:
                continue
            if s not in rk_candidates:
                rk_candidates.append(s)

        if not rk_candidates:
            return {}

        base, token = _plex_base_token(cfg)
        if not token:
            return {}

        for rk in rk_candidates:
            try:
                r = requests.get(
                    f"{base}/library/metadata/{rk}",
                    headers={"X-Plex-Token": token},
                    timeout=5,
                    verify=_resolve_verify_from_cfg(cfg, base),
                )
            except Exception as e:
                _emit(logger, f"plex show-ids lookup error rk={rk}: {e}", "DEBUG")
                continue
            if r.status_code != 200:
                continue
            try:
                root = ET.fromstring(r.text or "")
            except Exception:
                continue

            guids: list[str] = []
            for g in root.iter("Guid"):
                gid = g.get("id") or ""
                if gid:
                    guids.append(gid)

            if not guids:
                continue

            ids = _ids_from_candidates_show_first(guids)
            if ids:
                _emit(
                    logger,
                    f"plex metadata resolved SHOW ids from rk={rk}: {_describe_ids(ids)}",
                    "DEBUG",
                )
                return ids
        return {}
    except Exception:
        return {}


def _cw_ids_for_payload(
    media_type: str,
    md: dict[str, Any],
    ids_all: dict[str, Any],
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any]:
    cw_ids: dict[str, Any] = dict(ids_all or {})

    mt = (media_type or "").lower()
    if mt != "episode":
        return cw_ids
    try:
        show_ids = _show_ids_from_md(md)
    except Exception:
        show_ids = {}

    for key in ("tmdb", "imdb", "tvdb"):
        val = show_ids.get(key)
        if val is not None:
            cw_ids.setdefault(f"{key}_show", val)

    if "tmdb_show" not in cw_ids:
        extra = _plex_show_ids_from_metadata(cfg, md, logger=logger)
        for key in ("tmdb", "imdb", "tvdb"):
            val = extra.get(key)
            if val is not None:
                cw_ids.setdefault(f"{key}_show", val)

    if "tmdb_show" not in cw_ids:
        known = {key: cw_ids.get(f"{key}_show") for key in ("imdb", "tvdb")}
        tmdb_show = show_tmdb_id(cfg, known, ids_all)
        if tmdb_show:
            cw_ids["tmdb_show"] = tmdb_show

    return cw_ids


def _describe_ids(ids: dict[str, Any] | str) -> str:
    if isinstance(ids, dict):
        if "trakt" in ids:
            return f"trakt:{ids['trakt']}"
        if "imdb" in ids:
            return f"imdb:{ids['imdb']}"
        if "tmdb" in ids:
            return f"tmdb:{ids['tmdb']}"
        if "tvdb" in ids:
            return f"tvdb:{ids['tvdb']}"
        return "none"
    return str(ids)


def _progress(md: Mapping[str, Any]) -> float | None:
    view_offset = md.get("viewOffset")
    duration = md.get("duration")
    if view_offset is None or duration is None:
        return None
    try:
        duration_value = float(duration)
        if duration_value <= 0:
            return None
        progress = (float(view_offset) * 100.0) / duration_value
    except (TypeError, ValueError, OverflowError):
        return None
    return round(max(0.0, min(100.0, progress)), 2)


def _probe_active_progress(cfg: dict[str, Any], rating_key: Any) -> tuple[int, int] | None:
    try:
        base, token = _plex_base_token(cfg)
        rk = str(rating_key or "")
        if not token or not rk:
            return None
        r = requests.get(
            f"{base}/status/sessions",
            headers={"X-Plex-Token": token},
            timeout=5,
            verify=_resolve_verify_from_cfg(cfg, base),
        )
        if r.status_code != 200:
            return None
        root = ET.fromstring(r.text or "")

        def _playback(v: Any) -> tuple[int, int] | None:
            d = int(v.get("duration") or "0") or 0
            vo = int(v.get("viewOffset") or "0") or 0
            if d <= 0:
                return None
            progress = int(round(100.0 * max(0, min(vo, d)) / float(d)))
            return progress, d

        hit = None
        for v in root.iter("Video"):
            if (v.get("ratingKey") or "") == rk:
                if hit is not None:
                    return None
                hit = v
        if hit is None:
            return None
        return _playback(hit)
    except Exception:
        return None
    return None



def _probe_played_status(cfg: dict[str, Any], rating_key: Any) -> bool:
    if rating_key in (None, "", 0):
        return False
    try:
        base, token = _plex_base_token(cfg)
        if not token:
            return False
        r = requests.get(
            f"{base}/library/metadata/{rating_key}",
            headers={"X-Plex-Token": token},
            timeout=5,
            verify=_resolve_verify_from_cfg(cfg, base),
        )
        if r.status_code != 200:
            return False
        root = ET.fromstring(r.text or "")
        v = root.find(".//Video")
        if v is None:
            return False
        vc = int(v.get("viewCount") or "0")
        return vc >= 1
    except Exception:
        return False


def _cache_get(key: tuple[Any, ...]) -> Any | None:
    try:
        return _TRAKT_ID_CACHE.get(key)
    except Exception:
        return None


def _cache_put(key: tuple[Any, ...], value: Any) -> None:
    try:
        if len(_TRAKT_ID_CACHE) > 2048:
            _TRAKT_ID_CACHE.clear()
        _TRAKT_ID_CACHE[key] = value
    except Exception:
        pass


def _resolve_trakt_movie_id(
    ids_all: dict[str, Any],
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> int | None:
    key = ("movie", ids_all.get("imdb"), ids_all.get("tmdb"), ids_all.get("tvdb"))
    c = _cache_get(key)
    if c is not None:
        return c
    for k in ("tmdb", "imdb", "tvdb"):
        val = ids_all.get(k)
        if not val:
            continue
        try:
            r = trakt_paced_request(requests.get, "GET",
                f"{TRAKT_API}/search/{k}/{val}",
                params={"type": "movie", "limit": 1},
                headers=_headers(cfg),
                timeout=10,
            )
            if r.status_code != 200:
                continue
            arr = r.json() or []
            if not arr:
                continue
            tid = (((arr[0] or {}).get("movie") or {}).get("ids") or {}).get("trakt")
            if tid:
                _cache_put(key, int(tid))
                return int(tid)
        except Exception as e:
            _emit(logger, f"trakt movie id resolve error: {e}", "DEBUG")
    _cache_put(key, None)
    return None


def _resolve_trakt_show_id(
    ids_all: dict[str, Any],
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> int | None:
    key = ("show", ids_all.get("imdb"), ids_all.get("tmdb"), ids_all.get("tvdb"))
    c = _cache_get(key)
    if c is not None:
        return c
    for k in ("tmdb", "imdb", "tvdb"):
        val = ids_all.get(k)
        if not val:
            continue
        try:
            r = trakt_paced_request(requests.get, "GET",
                f"{TRAKT_API}/search/{k}/{val}",
                params={"type": "show", "limit": 1},
                headers=_headers(cfg),
                timeout=10,
            )
            if r.status_code != 200:
                continue
            arr = r.json() or []
            if not arr:
                continue
            tid = (((arr[0] or {}).get("show") or {}).get("ids") or {}).get("trakt")
            if tid:
                _cache_put(key, int(tid))
                return int(tid)
        except Exception as e:
            _emit(logger, f"trakt show id resolve error: {e}", "DEBUG")
    _cache_put(key, None)
    return None


def _guid_search_episode(
    ids_hint: dict[str, Any],
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any] | None:
    for key in ("tmdb", "imdb", "tvdb"):
        val = ids_hint.get(key)
        if not val:
            continue
        try:
            r = trakt_paced_request(requests.get, "GET",
                f"{TRAKT_API}/search/{key}/{val}",
                params={"type": "episode", "limit": 1},
                headers=_headers(cfg),
                timeout=10,
            )
        except Exception:
            continue
        if r.status_code != 200:
            continue
        try:
            arr = r.json() or []
        except Exception:
            arr = []
        for hit in arr:
            epi_ids = ((hit.get("episode") or {}).get("ids") or {})
            out = {k: epi_ids[k] for k in ("trakt", "tmdb", "imdb", "tvdb") if epi_ids.get(k)}
            if out:
                _emit(logger, f"guid search resolved episode ids: {out}", "DEBUG")
                return out
    return None


def _show_ids_from_episode_hint(
    ids_hint: dict[str, Any],
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any]:
    for key in ("tmdb", "imdb", "tvdb"):
        val = ids_hint.get(key)
        if not val:
            continue
        try:
            r = trakt_paced_request(requests.get, "GET",
                f"{TRAKT_API}/search/{key}/{val}",
                params={"type": "episode", "limit": 1},
                headers=_headers(cfg),
                timeout=10,
            )
            if r.status_code != 200:
                continue
            arr = r.json() or []
        except Exception:
            continue
        for hit in arr:
            show_ids = ((hit.get("show") or {}).get("ids") or {})
            out = {k: show_ids[k] for k in ("trakt", "tvdb", "tmdb", "imdb") if show_ids.get(k)}
            if out:
                _emit(logger, f"guid search resolved SHOW ids from episode: {out}", "DEBUG")
                return out
    return {}


def _title_search_show_ids(
    title: str,
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any]:
    try:
        if not title:
            return {}
        r = trakt_paced_request(requests.get, "GET",
            f"{TRAKT_API}/search/show",
            params={"query": title, "limit": 1},
            headers=_headers(cfg),
            timeout=10,
        )
        if r.status_code != 200:
            return {}
        arr = r.json() or []
        if not arr:
            return {}
        ids = (((arr[0] or {}).get("show") or {}).get("ids") or {})
        return {k: ids[k] for k in ("trakt", "tvdb", "tmdb", "imdb") if ids.get(k)}
    except Exception:
        return {}


def _resolve_trakt_episode_id(
    md: dict[str, Any],
    ids_all: dict[str, Any],
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> int | None:
    s = md.get("parentIndex")
    e = md.get("index")
    try:
        s = int(s) if s is not None else None
    except Exception:
        s = None
    try:
        e = int(e) if e is not None else None
    except Exception:
        e = None
    key = ("episode", ids_all.get("imdb"), ids_all.get("tmdb"), ids_all.get("tvdb"), s, e)
    c = _cache_get(key)
    if c is not None:
        return c
    hint = {**_episode_ids_from_md(md), **ids_all, **_all_ids_from_metadata(md)}
    found = _guid_search_episode(hint, cfg, logger=logger)
    tid = (found or {}).get("trakt")
    if isinstance(tid, int):
        _cache_put(key, tid)
        return tid
    show_tid = _resolve_trakt_show_id(ids_all, cfg, logger=logger)
    if show_tid and isinstance(s, int) and isinstance(e, int):
        try:
            r = trakt_paced_request(requests.get, "GET",
                f"{TRAKT_API}/shows/{show_tid}/seasons/{s}/episodes/{e}",
                headers=_headers(cfg),
                timeout=10,
            )
            if r.status_code == 200:
                ej = r.json() or {}
                tid2 = ((ej.get("ids") or {}).get("trakt"))
                if tid2:
                    _cache_put(key, int(tid2))
                    return int(tid2)
        except Exception as ex:
            _emit(logger, f"trakt ep id resolve error: {ex}", "DEBUG")
    _cache_put(key, None)
    return None


def _best_id_key_order(media_type: str) -> tuple[str, ...]:
    return ("tmdb", "imdb", "tvdb") if media_type == "movie" else ("tmdb", "imdb", "tvdb")


def _build_primary_body(
    media_type: str,
    md: dict[str, Any],
    ids_all: dict[str, Any],
    prog: float,
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any]:
    p = float(round(prog, 2))

    if media_type == "movie":
        tid = _resolve_trakt_movie_id(ids_all, cfg, logger=logger)
        if tid:
            return {"progress": p, "movie": {"ids": {"trakt": tid}}}
        for k in _best_id_key_order("movie"):
            if k in ids_all:
                return {"progress": p, "movie": {"ids": {k: ids_all[k]}}}
        return {}

    tid = _resolve_trakt_episode_id(md, ids_all, cfg, logger=logger)
    if tid:
        return {"progress": p, "episode": {"ids": {"trakt": tid}}}

    s = md.get("parentIndex")
    n = md.get("index")
    try:
        s = int(s) if s is not None else None
    except Exception:
        s = None
    try:
        n = int(n) if n is not None else None
    except Exception:
        n = None
    show_ids = _show_ids_from_md(md)

    if not show_ids:
        hint = {**_episode_ids_from_md(md), **ids_all, **_all_ids_from_metadata(md)}
        show_ids = _show_ids_from_episode_hint(hint, cfg, logger=logger)

    if not show_ids:
        show_tid = _resolve_trakt_show_id(ids_all, cfg, logger=logger)
        if show_tid:
            show_ids = {"trakt": int(show_tid)}

    if not show_ids:
        title = (md.get("grandparentTitle") or "").strip()
        if title:
            show_ids = _title_search_show_ids(title, cfg, logger=logger)

    if show_ids and isinstance(s, int) and isinstance(n, int):
        return {"progress": p, "show": {"ids": show_ids}, "episode": {"season": s, "number": n}}

    return {}


def _body_ids_desc(b: dict[str, Any]) -> str:
    if not b:
        return "none"
    ids = ((b.get("movie") or {}).get("ids")) or ((b.get("show") or {}).get("ids")) or ((b.get("episode") or {}).get("ids"))
    return _describe_ids(ids if ids else "none")


def _account_matches(
    allow_users: set[str],
    payload: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> bool:
    if not allow_users:
        return True

    from cw_platform.account_match import media_account_names_match

    title = ((payload.get("Account") or {}).get("title") or "")
    acc_id = str((payload.get("Account") or {}).get("id") or "")
    acc_uuid = str((payload.get("Account") or {}).get("uuid") or "").lower()
    wl = [str(x).strip() for x in allow_users if str(x).strip()]
    for e in wl:
        s = e.lower()
        if s.startswith("id:") and acc_id and s.split(":", 1)[1] == acc_id:
            return True
        if s.startswith("uuid:") and acc_uuid and s.split(":", 1)[1] == acc_uuid:
            return True
        if not s.startswith(("id:", "uuid:")) and media_account_names_match(e, title):
            return True
    return False


def _account_key(payload: dict[str, Any]) -> str:
    acc = payload.get("Account") or {}
    acc_uuid = str(acc.get("uuid") or "").lower()
    acc_id = str(acc.get("id") or "")
    title = str(acc.get("title") or "")
    acc_id_key = f"id:{acc_id}" if acc_id else ""
    return acc_uuid or acc_id_key or title or "unknown"


def _map_event(event: str) -> str | None:
    e = (event or "").lower()
    if e in ("media.play", "media.resume"):
        return "/scrobble/start"
    if e == "media.pause":
        return "pause"
    if e in ("media.stop", "media.scrobble"):
        return "/scrobble/stop"
    return None


def _completion_session_token(payload: Mapping[str, Any], md: Mapping[str, Any]) -> str:
    for source in (payload, md):
        for key in ("PlaySessionId", "playSessionId", "SessionId", "sessionId", "SessionKey", "sessionKey"):
            val = str(source.get(key) or "").strip()
            if val:
                return val
    return ""


def _completion_replay_key(
    provider_instance: str,
    account_key: str,
    session_token: str,
    rating_key: str,
) -> str:
    session_token = str(session_token or "").strip()
    rating_key = str(rating_key or "").strip()
    if not (session_token and rating_key):
        return ""
    account_key = str(account_key or "").strip().lower() or "unknown"
    return f"plex:{provider_instance}|u:{account_key}|s:{session_token}|m:{rating_key}"


def _verify_signature(raw: bytes | None, headers: Mapping[str, str], secret: str) -> bool:
    if not secret:
        return True
    if not raw:
        return False
    sig = headers.get("X-Plex-Signature") or headers.get("x-plex-signature")
    if not sig:
        return False
    digest = hmac.new(secret.encode("utf-8"), raw, hashlib.sha1).digest()
    expected = base64.b64encode(digest).decode("ascii")
    return hmac.compare_digest(sig.strip(), expected.strip())

def _plex_rating_to_trakt(v: Any) -> int | None:
    try:
        if v is None or isinstance(v, bool):
            return None
        f = float(str(v).strip())
    except Exception:
        return None
    if f <= 0:
        return 0
 
    if f <= 5.0 and not float(f).is_integer():
        f *= 2.0
    n = int(round(f))
    return max(1, min(10, n))


def _sanitize_trakt_ids(ids: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    imdb = ids.get("imdb")
    if imdb:
        s = str(imdb).strip()
        if s:
            out["imdb"] = s
    for k in ("trakt", "tmdb", "tvdb"):
        v = ids.get(k)
        if v is None:
            continue
        s = str(v).strip()
        if not s or not s.isdigit():
            continue
        out[k] = int(s)
    return out


def _rating_payload(
    media_type: str,
    md: dict[str, Any],
    ids_all: dict[str, Any],
    rating: int | None,
    cfg: dict[str, Any],
    logger: Callable[..., None] | Any | None = None,
) -> dict[str, Any]:
    mt = (media_type or "").lower()
    ids: dict[str, Any] = {}
    bucket = ""

    if mt == "movie":
        bucket = "movies"
        tid = _resolve_trakt_movie_id(ids_all, cfg, logger=logger)
        ids = {"trakt": tid} if tid else {k: ids_all.get(k) for k in ("tmdb", "imdb", "tvdb") if ids_all.get(k)}
    elif mt == "show":
        bucket = "shows"
        tid = _resolve_trakt_show_id(ids_all, cfg, logger=logger)
        ids = {"trakt": tid} if tid else {k: ids_all.get(k) for k in ("tmdb", "imdb", "tvdb") if ids_all.get(k)}
    elif mt == "episode":
        bucket = "episodes"
        tid = _resolve_trakt_episode_id(md, ids_all, cfg, logger=logger)
        ids = {"trakt": tid} if tid else {k: ids_all.get(k) for k in ("tmdb", "imdb", "tvdb") if ids_all.get(k)}
    else:
        return {}

    ids2 = _sanitize_trakt_ids(ids)
    if not ids2:
        return {}

    obj: dict[str, Any] = {"ids": ids2}
    if rating is not None:
        obj["rating"] = rating
    return {bucket: [obj]}



def process_webhook(
    payload: dict[str, Any],
    headers: Mapping[str, str],
    raw: bytes | None = None,
    logger: Callable[..., None] | None = None,
    cfg: dict[str, Any] | None = None,
    provider_instance: str | None = None,
) -> dict[str, Any]:
    cfg = _ensure_scrobble(cfg, persist=False) if isinstance(cfg, dict) else _ensure_scrobble(_load_config())
    provider_instance = str(provider_instance or "default").strip() or "default"

    sc = cfg.get("scrobble") or {}
    if not source_enabled(cfg, "webhook"):
        _emit(logger, "scrobble webhook disabled by config", "DEBUG")
        return {"ok": True, "ignored": True}

    secret = ((cfg.get("plex") or {}).get("webhook_secret") or "").strip()
    if not _verify_signature(raw, headers, secret):
        _emit(logger, "invalid X-Plex-Signature", "WARN")
        return {"ok": False, "error": "invalid_signature"}

    if not payload:
        _emit(logger, "empty payload", "WARN")
        return {"ok": True, "ignored": True}

    wh = (sc.get("webhook") or {})
    pause_debounce = int(wh.get("pause_debounce_seconds", _DEF_WEBHOOK["pause_debounce_seconds"]) or 0)
    suppress_start_at = float(wh.get("suppress_start_at", _DEF_WEBHOOK["suppress_start_at"]) or 99)
    probe_progress = bool(wh.get("probe_session_progress", True))
    selected_rating_sinks = _sinks_from_webhook_cfg(cfg, provider_instance)
    enable_trakt_ratings = bool(wh.get("plex_trakt_ratings", False)) and "trakt" in selected_rating_sinks
    enable_simkl_ratings = bool(wh.get("plex_simkl_ratings", False)) and "simkl" in selected_rating_sinks
    enable_mdblist_ratings = bool(wh.get("plex_mdblist_ratings", False)) and "mdblist" in selected_rating_sinks
    enable_crosswatch_ratings = bool(wh.get("plex_crosswatch_ratings", False)) and "crosswatch" in selected_rating_sinks
    enable_floppy_ratings = bool(wh.get("plex_floppy_ratings", False)) and "floppy" in selected_rating_sinks
    enable_punchplay_ratings = bool(wh.get("plex_punchplay_ratings", False)) and "punchplay" in selected_rating_sinks
    enable_flicklist_ratings = bool(wh.get("plex_flicklist_ratings", False)) and "flicklist" in selected_rating_sinks
    enable_scrob_ratings = bool(wh.get("plex_scrob_ratings", False)) and "scrob" in selected_rating_sinks
    enable_wetrakr_ratings = bool(wh.get("plex_wetrakr_ratings", False)) and "wetrakr" in selected_rating_sinks
    enable_movieparadise_ratings = bool(wh.get("plex_movieparadise_ratings", False)) and "movieparadise" in selected_rating_sinks
    enable_bingebase_ratings = bool(wh.get("plex_bingebase_ratings", False)) and "bingebase" in selected_rating_sinks
    enable_anilist_ratings = bool(wh.get("plex_anilist_ratings", False)) and "anilist" in selected_rating_sinks
    enable_kitsu_ratings = bool(wh.get("plex_kitsu_ratings", False)) and "kitsu" in selected_rating_sinks
    enable_myanimelist_ratings = bool(wh.get("plex_myanimelist_ratings", False)) and "myanimelist" in selected_rating_sinks
    enable_silo_ratings = bool(wh.get("plex_silo_ratings", False)) and "silo" in selected_rating_sinks
    flt = (wh.get("filters_plex") or {})
    allow_users = {str(x).strip() for x in (flt.get("username_whitelist") or []) if str(x).strip()}
    srv_uuid_allow = _as_filter_set(flt.get("server_uuid_whitelist"))
    legacy_srv_uuid = str(flt.get("server_uuid") or "").strip()
    if legacy_srv_uuid:
        srv_uuid_allow.add(legacy_srv_uuid)
    srv_uuid_block = _as_filter_set(flt.get("server_uuid_blacklist"))

    tset = (sc.get("trakt") or {})
    stop_pause_threshold = float(tset.get("stop_pause_threshold", _DEF_TRAKT["stop_pause_threshold"]))
    force_stop_at = float(tset.get("force_stop_at", stop_pause_threshold))
    watched_at = float(tset.get("watched_at", 90.0))
    regress_tol = float(tset.get("regress_tolerance_percent", _DEF_TRAKT["regress_tolerance_percent"]))

    acc_title = ((payload.get("Account") or {}).get("title") or "").strip()
    srv_uuid_evt = ((payload.get("Server") or {}).get("uuid") or "").strip()
    event = (payload.get("event") or "").lower()
    md = payload.get("Metadata") or {}
    media_type = (md.get("type") or "").lower()
    media_name_dbg = md.get("title") or md.get("grandparentTitle") or "?"
    if media_type == "episode":
        try:
            _show = (md.get("grandparentTitle") or "").strip()
            _ep = (md.get("title") or "").strip()
            _s = md.get("parentIndex")
            _e = md.get("index")
            if isinstance(_s, int) and isinstance(_e, int) and _show:
                media_name_dbg = f"{_show} S{_s:02d}E{_e:02d}" + (f" — {_ep}" if _ep else "")
            elif _show and _ep:
                media_name_dbg = f"{_show} — {_ep}"
            else:
                media_name_dbg = _show or _ep or media_name_dbg
        except Exception:
            pass

    _emit(logger, f"incoming '{event}' user='{_mask_account(acc_title)}' server='{srv_uuid_evt}' media='{media_name_dbg}'", "DEBUG")

    if srv_uuid_evt and srv_uuid_evt in srv_uuid_block:
        _emit(logger, f"ignored blacklisted server '{srv_uuid_evt}'", "DEBUG")
        return {"ok": True, "ignored": True}

    if srv_uuid_allow and (not srv_uuid_evt or srv_uuid_evt not in srv_uuid_allow):
        _emit(logger, f"ignored server '{srv_uuid_evt or 'none'}' (allowed={sorted(srv_uuid_allow)})", "DEBUG")
        return {"ok": True, "ignored": True}

    if not allow_users and profile_scoped_webhook(cfg, "plex", provider_instance):
        _emit(logger, "blocked - profile-scoped webhook has no username whitelist", "WARNING")
        return {"ok": True, "ignored": True}

    if not _account_matches(allow_users, payload, logger=logger):
        _emit(logger, f"ignored user '{_mask_account(acc_title)}'", "DEBUG")
        return {"ok": True, "ignored": True}

    if not md:
        return {"ok": True, "ignored": True}

    if event == "media.rate":
        if media_type not in ("movie", "show", "episode") and not (media_type == "season" and enable_anilist_ratings):
            return {"ok": True, "ignored": True}
    else:
        if media_type not in ("movie", "episode"):
            return {"ok": True, "ignored": True}

    libs_sc = {str(x).strip() for x in ((((cfg.get("plex") or {}).get("scrobble") or {}).get("libraries")) or []) if str(x).strip()}
    if libs_sc:
        lib_id = (md.get("librarySectionID") or md.get("librarySectionId") or md.get("librarySectionKey") or payload.get("librarySectionID") or payload.get("LibrarySectionID"))
        if lib_id is None:
            _emit(logger, f"event filtered by scrobble whitelist: lib=none allowed={sorted(libs_sc)} media={media_name_dbg}", "DEBUG")
            return {"ok": True, "ignored": True}
        lib_id_s = str(lib_id).strip()
        if lib_id_s not in libs_sc:
            _emit(logger, f"event filtered by scrobble whitelist: lib={lib_id_s} allowed={sorted(libs_sc)} media={media_name_dbg}", "DEBUG")
            return {"ok": True, "ignored": True}

    show_ids = _show_ids_from_md(md)
    epi_ids = _episode_ids_from_md(md)
    all_ids = _all_ids_from_metadata(md)
    ids_all2 = {**show_ids, **epi_ids} if (show_ids or epi_ids) else dict(all_ids)
    _emit(logger, f"ids resolved: {media_name_dbg} -> {_describe_ids((show_ids or epi_ids) or all_ids)}", "DEBUG")

    if event == "media.rate":
        if not (enable_trakt_ratings or enable_simkl_ratings or enable_mdblist_ratings or enable_crosswatch_ratings or enable_floppy_ratings or enable_punchplay_ratings or enable_flicklist_ratings or enable_scrob_ratings or enable_wetrakr_ratings or enable_movieparadise_ratings or enable_bingebase_ratings or enable_anilist_ratings or enable_kitsu_ratings or enable_myanimelist_ratings or enable_silo_ratings):
            _emit(logger, "rating forwarding disabled", "DEBUG")
            return {"ok": True, "ignored": True}

        rating_raw = md.get("userRating") if "userRating" in md else None
        if rating_raw is None:
            rating_raw = payload.get("userRating") or md.get("user_rating") or payload.get("user_rating")
        rating_val = _plex_rating_to_trakt(rating_raw) if rating_raw is not None else 0
        if rating_val is None:
            rating_val = 0
        from providers.scrobble.plex.ratings_sync import episode_rating_skips, plex_rating_value

        rating_precise = plex_rating_value(rating_raw)


        acc_key_r = _account_key(payload)
        rk_r = str(md.get("ratingKey") or md.get("ratingkey") or "")
        dedup_key = (provider_instance, acc_key_r, rk_r, media_type)
        prev = _LAST_RATING_BY_ACC.get(dedup_key) or {}
        if prev and prev.get("rating") == rating_precise and (time.time() - float(prev.get("ts", 0))) < 10:
            _emit(logger, "suppress duplicate rating event", "DEBUG")
            return {"ok": True, "dedup": True}
        _LAST_RATING_BY_ACC[dedup_key] = {"rating": rating_precise, "ts": time.time()}

        results: dict[str, Any] = {"ok": True, "action": "rating", "media_type": media_type, "rating": rating_precise}
        sent = False

        skipped = episode_rating_skips(media_type, (
            name for name, enabled in (
                ("simkl", enable_simkl_ratings), ("mdblist", enable_mdblist_ratings),
                ("anilist", enable_anilist_ratings), ("kitsu", enable_kitsu_ratings),
                ("myanimelist", enable_myanimelist_ratings), ("silo", enable_silo_ratings),
            ) if enabled
        ))
        results.update(skipped)

        if media_type == "season":
            from providers.scrobble.anilist.ratings import send_plex_rating

            season_show_ids = show_ids or _plex_show_ids_from_metadata(cfg, md, logger)
            results["anilist"] = send_plex_rating(cfg, webhook_sink_instance(wh, "anilist"), media_type, md, {}, season_show_ids, rating_precise)
            sent = True
        elif enable_anilist_ratings and media_type in ("movie", "show"):
            from providers.scrobble.anilist.ratings import send_plex_rating

            results["anilist"] = send_plex_rating(cfg, webhook_sink_instance(wh, "anilist"), media_type, md, ids_all2, ids_all2 if media_type == "show" else None, rating_precise)
            sent = True

        if enable_trakt_ratings and media_type != "season":
            if rating_val == 0:
                body_r = _rating_payload(media_type, md, ids_all2, None, cfg, logger=logger)
                if body_r:
                    sent = True
                    r = _post_trakt("/sync/ratings/remove", body_r, cfg, webhook_sink_instance(wh, "trakt"))
                else:
                    r = None
            else:
                body_r = _rating_payload(media_type, md, ids_all2, int(rating_val), cfg, logger=logger)
                if body_r:
                    sent = True
                    r = _post_trakt("/sync/ratings", body_r, cfg, webhook_sink_instance(wh, "trakt"))
                else:
                    r = None
            if r is None:
                results["trakt"] = {"ok": False, "error": "no_ids"}
            else:
                try:
                    rj_r: Any = r.json()
                except Exception:
                    rj_r = {"raw": (r.text or "")[:200]}
                results["trakt"] = {"ok": r.status_code < 400, "status": r.status_code, "resp": rj_r}

        if (enable_simkl_ratings or enable_mdblist_ratings) and media_type in ("movie", "show"):
            try:
                from providers.scrobble.plex.watch import _mdblist_send_rating, _simkl_send_rating
            except Exception as e:
                sent = True
                if enable_simkl_ratings:
                    results["simkl"] = {"ok": False, "error": str(e)}
                if enable_mdblist_ratings:
                    results["mdblist"] = {"ok": False, "error": str(e)}
            else:
                if enable_simkl_ratings:
                    sent = True
                    results["simkl"] = _simkl_send_rating(media_type, ids_all2, int(rating_val or 0), cfg, logger, webhook_sink_instance(wh, "simkl"))
                if enable_mdblist_ratings:
                    sent = True
                    results["mdblist"] = _mdblist_send_rating(media_type, ids_all2, rating_precise, cfg, logger, webhook_sink_instance(wh, "mdblist"))

        ops_enabled = [
            name
            for name, on in (
                ("crosswatch", enable_crosswatch_ratings),
                ("floppy", enable_floppy_ratings),
                ("punchplay", enable_punchplay_ratings),
                ("flicklist", enable_flicklist_ratings),
                ("scrob", enable_scrob_ratings),
                ("wetrakr", enable_wetrakr_ratings),
                ("movieparadise", enable_movieparadise_ratings),
                ("bingebase", enable_bingebase_ratings),
                ("kitsu", enable_kitsu_ratings),
                ("myanimelist", enable_myanimelist_ratings),
                ("silo", enable_silo_ratings),
            )
            if on and name not in skipped
        ]
        if ops_enabled and media_type != "season":
            from providers.scrobble.plex.ratings_sync import dispatch_ops_ratings

            if media_type == "episode":
                ids_all2 = _cw_ids_for_payload(media_type, md, ids_all2, cfg, logger=logger)
                show_ids = {
                    **show_ids,
                    **{key: ids_all2[f"{key}_show"] for key in ("tmdb", "imdb", "tvdb") if ids_all2.get(f"{key}_show")},
                }
            sent = True
            results.update(
                dispatch_ops_ratings(
                    media_type,
                    md,
                    ids_all2,
                    rating_precise,
                    cfg,
                    enabled=ops_enabled,
                    instance_for=lambda sink: webhook_sink_instance(wh, sink),
                    show_ids=show_ids,
                    episode_ids=epi_ids,
                )
            )

        if not sent and not skipped:
            _emit(logger, "no usable rating target; ignored", "DEBUG")
            return {"ok": True, "ignored": True}

        target_results = [v for k, v in results.items() if k in RATING_SINKS and isinstance(v, dict)]
        ok = any(bool(item.get("ok")) for item in target_results)
        results["ok"] = ok
        results["status"] = 200 if ok else 502
        archive_rating_results(
            results, media_type=media_type, md=md, ids=ids_all2, account=acc_title, rating=rating_precise,
            source_instance=provider_instance, instance_for=lambda sink: webhook_sink_instance(wh, sink),
        )

        if ok:
            try:
                if rating_precise == 0:
                    _emit(logger, f"user='{_mask_account(acc_title)}' unrated - {media_name_dbg}", "INFO")
                else:
                    _emit(logger, f"user='{_mask_account(acc_title)}' rated {rating_precise:g} - {media_name_dbg}", "INFO")
            except Exception:
                pass
            return results

        _emit(logger, f"rating forward failed {str(results)[:180]}", "ERROR")
        return results

    prog_raw = _progress(md)
    acc_key = _account_key(payload)
    rk = str(md.get("ratingKey") or md.get("ratingkey") or "")
    completion_session = _completion_session_token(payload, md)
    completion_key = _completion_replay_key(provider_instance, acc_key, completion_session, rk)
    player_uuid = str((payload.get("Player") or {}).get("uuid") or "")
    sess_token = completion_session or player_uuid or "na"
    sess = f"rk:{rk}|s:{sess_token}|p:{player_uuid or 'na'}|u:{acc_key}"

    now = time.time()
    st = _SCROBBLE_STATE.get(sess) or {}
    first_seen = float(st.get("first_seen") or now)
    st = {**st, "first_seen": first_seen}

    if st.get("last_event") == event and (now - float(st.get("ts", 0))) < 1.0 and not st.get("retry_completion"):
        return {"ok": True, "dedup": True}
    if event == "media.pause" and (now - float(st.get("last_pause_ts", 0))) < pause_debounce:
        _emit(logger, f"debounce pause ({pause_debounce}s)", "DEBUG")
        _SCROBBLE_STATE[sess] = {**st, "ts": now, "last_event": event}
        return {"ok": True, "debounced": True}

    progress_source = "Metadata" if prog_raw is not None else ""
    probed_duration_ms: int | None = None
    if (
        prog_raw is None
        and probe_progress
        and rk
        and event in ("media.play", "media.resume", "media.pause")
    ):
        playback_probe = _probe_active_progress(cfg, rk)
        if playback_probe is not None:
            p_probe, probed_duration_ms = playback_probe
            prog_raw = float(p_probe)
            progress_source = "Plex active session"

    progress_available = prog_raw is not None
    last_prog = float(st.get("prog", 0.0))
    if prog_raw is None:
        if "prog" in st:
            effective_prog = last_prog
            progress_source = "cache"
        else:
            effective_prog = 0.0
            progress_source = "event fallback"
    else:
        effective_prog = prog_raw

    if progress_source == "event fallback":
        _emit(logger, "progress unavailable; using event fallback", "DEBUG")
    else:
        _emit(logger, f"progress {effective_prog:.2f}% from {progress_source}", "DEBUG")

    is_start = event in ("media.play", "media.resume")
    finished_flag = bool(st.get("finished"))
    fresh_start = (
        is_start
        and effective_prog <= 5.0
        and (
            finished_flag
            or (st.get("last_event") in ("media.stop", "media.scrobble"))
            or (float(st.get("prog", 0.0)) >= force_stop_at)
        )
    )

    if fresh_start:
        st["first_seen"] = now

    tol_pts = max(0.0, regress_tol)
    prog = effective_prog

    last_prog_for_clamp = 0.0 if fresh_start else last_prog
    if progress_available and prog + tol_pts < last_prog_for_clamp:
        _emit(logger, f"regression clamp {prog_raw:.2f}% -> {last_prog_for_clamp:.2f}% (tol={tol_pts}%)", "DEBUG")
        prog = last_prog_for_clamp

    if event == "media.pause" and prog >= 99.9 and last_prog > 0.0:
        newp = max(last_prog, 95.0)
        _emit(logger, f"pause@100 clamp {prog:.2f}% -> {newp:.2f}%", "DEBUG")
        prog = newp

    if event == "media.stop" and last_prog >= force_stop_at and prog < last_prog:
        _emit(logger, f"promote STOP: using last progress {last_prog:.1f}% (current {prog:.1f}%)", "DEBUG")
        prog = last_prog

    if event == "media.scrobble" and prog < force_stop_at:
        authoritative_progress = max(95.0, force_stop_at, last_prog)
        _emit(
            logger,
            f"authoritative SCROBBLE: promote {prog:.1f}% -> {authoritative_progress:.1f}%",
            "DEBUG",
        )
        prog = authoritative_progress

    if event in ("media.stop", "media.scrobble") and prog < force_stop_at:
        if _probe_played_status(cfg, rk):
            _emit(logger, "PMS says played → force STOP at ≥95%", "DEBUG")
            prog = max(prog, last_prog, 95.0)

    def _update_playback_state() -> None:
        if event == "media.scrobble":
            return
        try:
            stop_flag = event == "media.stop"
            if (media_type or "").lower() == "episode":
                title = (md.get("grandparentTitle") or md.get("title") or "").strip()
            else:
                title = (md.get("title") or md.get("grandparentTitle") or "").strip()
            year = md.get("year")

            season_val = None
            episode_val = None
            if (media_type or "").lower() == "episode":
                try:
                    parent_index = md.get("parentIndex")
                    season_val = None if parent_index is None else int(parent_index)
                except Exception:
                    season_val = None
                try:
                    episode_val = int(md.get("index") or 0) or None
                except Exception:
                    episode_val = None

            duration_ms = probed_duration_ms
            try:
                dur_val = md.get("duration")
                if dur_val is not None:
                    metadata_duration_ms = int(dur_val)
                    if metadata_duration_ms > 0:
                        duration_ms = metadata_duration_ms
            except Exception:
                pass

            if event in ("media.play", "media.resume"):
                state_val = "playing"
            elif event == "media.pause":
                state_val = "paused"
            elif stop_flag:
                state_val = "stopped"
            else:
                state_val = "playing"

            cw_ids = _cw_ids_for_payload(media_type, md, ids_all2, cfg, logger=logger)
            _cw_update(
                source="plextrakt",
                media_type=(media_type or ""),
                title=title,
                year=year,
                season=season_val,
                episode=episode_val,
                progress=prog,
                stop=stop_flag,
                duration_ms=duration_ms,
                cover=None,
                state=state_val,
                clear_on_stop=True,
                ids=cw_ids,
                provider_instance=provider_instance,
                session_key=sess,
                account=acc_title,
            )
        except Exception:
            pass

    fast_cancel_stop = False
    if event == "media.stop" and prog < force_stop_at:
        age = now - float(st.get("first_seen", now))
        last_evt = str(st.get("last_event") or "")
        last_p = float(st.get("prog", 0.0) or 0.0)
        fast_cancel = (
            age < 2.0
            and last_evt in ("media.play", "media.resume")
            and last_p <= 5.0
        )
        fast_cancel_stop = bool(fast_cancel)

        if age < 2.0 and not fast_cancel:
            _emit(logger, f"drop stop due to debounce age={age:.2f}s p={prog:.1f}% (<{force_stop_at}%)", "DEBUG")
            _SCROBBLE_STATE[sess] = {**st,                "ts": now,
                "last_event": event,
                "prog": prog,
                "finished": False,
            }
            _update_playback_state()
            return {"ok": True, "suppressed": True}

        if fast_cancel and prog < last_p:
            _emit(logger, f"fast-cancel stop: use last progress {last_p:.1f}% (current {prog:.1f}%)", "DEBUG")
            prog = last_p

    path = _map_event(event)
    if not path:
        _SCROBBLE_STATE[sess] = {**st,            "ts": now,
            "last_event": event,
            "prog": prog,
            "finished": (prog >= force_stop_at),
        }
        return {"ok": True, "ignored": True}

    if path == "/scrobble/start" and prog >= suppress_start_at:
        _emit(logger, f"suppress start at {prog:.1f}% (>= {suppress_start_at}%)", "DEBUG")
        _SCROBBLE_STATE[sess] = {**st,            "ts": now,
            "last_event": event,
            "prog": prog,
            "finished": (prog >= force_stop_at),
        }
        return {"ok": True, "suppressed": True}

    intended = path


    if intended == "/scrobble/stop" and not fast_cancel_stop:
        if event != "media.scrobble" and prog < force_stop_at and last_prog >= 0 and (prog - last_prog) >= 30 and last_prog < stop_pause_threshold and prog >= 98:
            _emit(logger, f"suppress suspicious final progress jump {last_prog:.0f}%→{prog:.0f}% (thr={force_stop_at})", "DEBUG")
            prog = last_prog


    if event == "media.stop" and st.get("last_event") == "media.stop" and abs((st.get("prog", 0.0)) - prog) <= 1.0:
        _emit(logger, "suppress duplicate stop", "DEBUG")
        _SCROBBLE_STATE[sess] = {**st,            "ts": now,
            "last_event": event,
            "prog": prog,
            "finished": (prog >= force_stop_at),
        }
        _update_playback_state()
        return {"ok": True, "suppressed": True}

    if event in ("media.stop", "media.scrobble") and prog >= force_stop_at:
        fin = _LAST_FINISH_BY_ACC.get(acc_key)
        if fin and str(fin.get("rk") or "") == str(rk or "") and fin.get("sess") == sess and (now - float(fin.get("ts", 0))) <= 180:
            _emit(logger, "suppress duplicate finish (stop<->scrobble)", "DEBUG")
            _SCROBBLE_STATE[sess] = {**st,                "ts": now,
                "last_event": event,
                "last_pause_ts": st.get("last_pause_ts", 0),
                "prog": prog,
                "finished": True,
                **({"wl_removed": st.get("wl_removed")} if st.get("wl_removed") else {}),
            }
            _update_playback_state()
            return {"ok": True, "suppressed": True}

    if (
        intended == "/scrobble/stop"
        and prog >= watched_at
        and completion_key
        and st.get("completion_key") == completion_key
        and st.get("completion_done") is True
    ):
        _emit(logger, "suppress duplicate completion replay", "DEBUG")
        _SCROBBLE_STATE[sess] = {**st,            "ts": now,
            "last_event": event,
            "last_pause_ts": st.get("last_pause_ts", 0),
            "prog": prog,
            "finished": True,
            **({"wl_removed": st.get("wl_removed")} if st.get("wl_removed") else {}),
            "retry_completion": False,
        }
        _update_playback_state()
        return {"ok": True, "suppressed": True, "dedup": True}

    _update_playback_state()

    body = _build_primary_body(media_type, md, ids_all2, prog, cfg, logger=logger)
    cw_ids = _cw_ids_for_payload(media_type, md, ids_all2, cfg, logger=logger)
    if not body and not cw_ids:
        _emit(logger, "no usable IDs; skip scrobble", "DEBUG")
        _SCROBBLE_STATE[sess] = {**st,            "ts": now,
            "last_event": event,
            "prog": prog,
            "finished": (prog >= force_stop_at),
        }
        return {"ok": True, "ignored": True}

    if media_type == "episode":
        dispatch_title = (md.get("grandparentTitle") or md.get("title") or "").strip()
        dispatch_season = md.get("parentIndex")
        dispatch_episode = md.get("index")
    else:
        dispatch_title = (md.get("title") or md.get("grandparentTitle") or "").strip()
        dispatch_season = None
        dispatch_episode = None
    _emit(logger, f"webhook intent {intended} using {_body_ids_desc(body) if body else _describe_ids(cw_ids)}, prog={prog}", "DEBUG")
    r = _dispatch_scrobble(
        "plex",
        intended,
        media_type=media_type,
        ids=cw_ids or ids_all2,
        title=dispatch_title,
        year=md.get("year"),
        season=dispatch_season,
        episode=dispatch_episode,
        progress=prog,
        account=acc_title,
        server_uuid=srv_uuid_evt,
        session_key=sess,
        raw=payload,
        cfg=cfg,
        provider_instance=provider_instance,
        logger=logger,
    )
    try:
        rj: Any = r.json()
    except Exception:
        rj = {"raw": (r.text or "")[:200]}
    _emit(logger, f"webhook {intended} -> {r.status_code}", "DEBUG")
    activity_recorded = bool(rj.get("activity_recorded")) if isinstance(rj, dict) else False

    if r.status_code < 400:
        completed_success = activity_recorded and intended == "/scrobble/stop" and prog >= watched_at
        if activity_recorded and intended == "/scrobble/stop" and prog >= watched_at and not (st.get("wl_removed") is True):
            try:
                _call_remove_across(ids_all2 or {}, media_type, origin=f"plex:{provider_instance}")
                st = {**st, "wl_removed": True}
            except Exception:
                pass
        _SCROBBLE_STATE[sess] = {**st,            "ts": now,
            "last_event": event,
            "last_pause_ts": (now if intended == "pause" else st.get("last_pause_ts", 0)),
            "prog": prog,
            "finished": (activity_recorded and intended == "/scrobble/stop" and prog >= watched_at),
            **({"wl_removed": st.get("wl_removed")} if st.get("wl_removed") else {}),
            "completion_key": completion_key if completed_success and completion_key else "",
            "completion_done": bool(completed_success and completion_key),
            "retry_completion": False,
        }
        if activity_recorded and intended == "/scrobble/stop" and prog >= watched_at:
            _LAST_FINISH_BY_ACC[_account_key(payload)] = {"rk": str(rk or ""), "sess": sess, "ts": now}
        try:
            action_name = intended.rsplit("/", 1)[-1]
            _emit(logger, f"user='{_mask_account(acc_title)}' {action_name} {prog:.1f}% • {media_name_dbg}", "INFO")
        except Exception:
            pass
        return {"ok": True, "status": 200, "action": intended, "dispatch": rj, "ignored": not activity_recorded}

    _emit(logger, f"{intended} {r.status_code} {(str(rj)[:180])}", "ERROR")
    _SCROBBLE_STATE[sess] = {**st,        "ts": now,
        "last_event": event,
        "last_pause_ts": st.get("last_pause_ts", 0),
        "prog": prog,
        "finished": (prog >= force_stop_at),
        **({"wl_removed": st.get("wl_removed")} if st.get("wl_removed") else {}),
        "retry_completion": bool(intended == "/scrobble/stop" and prog >= watched_at),
    }
    return {"ok": False, "status": r.status_code, "dispatch": rj}
