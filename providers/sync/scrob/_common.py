# /providers/sync/scrob/_common.py
# Shared helpers for Scrob sync modules
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from cw_platform import capture_mode
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.config_base import state_dir as cw_state_dir
from cw_platform.provider_instances import resolve_provider_block
from cw_platform.run_control import raise_if_cancelled

from .._log import log as cw_log
from .._mod_common import SimpleRateLimiter
from providers.auth._auth_SCROB import (
    ScrobAuthError,
    is_configured as auth_configured,
    normalize_api_prefix,
    normalize_server_url,
    request_with_auth as scrob_request_with_auth,
    uses_api_key,
)

PATH_HISTORY = "history"
PATH_HISTORY_EVENT = "history/event/{event_id}"
PATH_HISTORY_EVENTS_DELETE = "history/events/delete"
PATH_RATINGS_ALL = "ratings/all"
PATH_COLLECTION_ALL = "media/collect/all"
PATH_HISTORY_ITEM = "history/item"
PATH_HISTORY_ITEM_EVENTS = "history/item-events"
PATH_NOW_PLAYING = "history/now-playing"
PATH_CONTINUE_WATCHING = "history/continue-watching"
PATH_RATINGS = "ratings"
PATH_LISTS = "lists"
PATH_LIST = "lists/{list_id}"
PATH_LIST_ITEMS = "lists/{list_id}/items"
PATH_LIST_ITEM = "lists/{list_id}/items/{item_id}"
PATH_WEBHOOK_KODI = "webhooks/kodi"
PATH_WEBHOOK_KODI_RATING = "webhooks/kodi/rating"
PATH_WEBHOOK_JELLYFIN = "webhooks/jellyfin"
PATH_SHOW = "shows/{tmdb_id}"
PATH_SHOW_SEASON = "shows/{tmdb_id}/season/{season}"
PATH_SHOW_EPISODE = "shows/{tmdb_id}/season/{season}/{episode}"

HISTORY_PAGE_MAX = 100
DEFAULT_TIMEOUT = 12.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_GET_PER_SEC = 10.0
DEFAULT_POST_PER_SEC = 5.0
SHOW_LOOKUP_TIMEOUT = 6.0
SHOW_TVDB_MISS_TTL = 3600.0
SHOW_TVDB_CACHE_MAX = 5000
HISTORY_CACHE_SCHEMA = 1
HISTORY_ROW_FIELDS = ("id", "completed", "watched_at", "play_count", "progress_percent", "progress_seconds", "source")
HISTORY_MEDIA_FIELDS = ("id", "tmdb_id", "tvdb_id", "imdb_id", "type", "title", "release_date", "season_number", "episode_number",
                        "show_title", "show_tmdb_id", "show_tvdb_id", "show_imdb_id", "watched", "play_count", "last_watched_at")
HISTORY_KEPT_WRITES = ("history/drop/", "history/next-up", "history/continue-watching")

MEDIA_TYPE_MOVIE = "movie"
MEDIA_TYPE_EPISODE = "episode"
MEDIA_TYPE_SERIES = "series"

WATCH_SOURCE = "crosswatch"

STATE_DIR: Path | None = None

_LIMITERS: dict[str, SimpleRateLimiter] = {}
_SHOW_TVDB: dict[tuple[str, int], tuple[int | None, float]] = {}
_HISTORY_GUARD = threading.Lock()
_HISTORY_GEN: dict[str, int] = {}


class ScrobError(RuntimeError):
    status_code: int | None = None
    endpoint: str | None = None


def _dbg(feature: str, msg: str, **fields: Any) -> None:
    cw_log("SCROB", feature, "debug", msg, **fields)


def _info(feature: str, msg: str, **fields: Any) -> None:
    cw_log("SCROB", feature, "info", msg, **fields)


def _warn(feature: str, msg: str, **fields: Any) -> None:
    cw_log("SCROB", feature, "warn", msg, **fields)


def mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def cfg_section(adapter: Any) -> Mapping[str, Any]:
    inst = instance_id(adapter)
    for source in (getattr(adapter, "config", None), getattr(adapter, "raw_cfg", None)):
        if isinstance(source, Mapping) and isinstance(source.get("scrob"), Mapping):
            return resolve_provider_block(source, "scrob", inst)
    return {}


def instance_id(adapter: Any) -> str:
    return str(getattr(adapter, "instance_id", None) or "default")


def has_auth(block: Mapping[str, Any] | None) -> bool:
    return auth_configured(block)


def cfg_int(data: Mapping[str, Any], key: str, default: int) -> int:
    raw = data.get(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except Exception:
        return default


def cfg_float(data: Mapping[str, Any], key: str, default: float) -> float:
    raw = data.get(key)
    if raw is None:
        return default
    try:
        return float(raw)
    except Exception:
        return default


def base_url(section: Mapping[str, Any]) -> str:
    server = normalize_server_url(section.get("server_url"))
    prefix = normalize_api_prefix(section.get("api_prefix"))
    return f"{server}{prefix}"


def url_for(section: Mapping[str, Any], path: str) -> str:
    return f"{base_url(section)}/{str(path or '').strip('/')}"


def _limiter(inst: str, section: Mapping[str, Any]) -> SimpleRateLimiter:
    limiter = _LIMITERS.get(inst)
    if limiter is None:
        rl = mapping(section.get("rate_limit"))
        limiter = SimpleRateLimiter(
            rates_per_sec={
                "GET": cfg_float(rl, "get_per_sec", DEFAULT_GET_PER_SEC),
                "POST": cfg_float(rl, "post_per_sec", DEFAULT_POST_PER_SEC),
                "PATCH": cfg_float(rl, "post_per_sec", DEFAULT_POST_PER_SEC),
                "DELETE": cfg_float(rl, "post_per_sec", DEFAULT_POST_PER_SEC),
            }
        )
        _LIMITERS[inst] = limiter
    return limiter


def scrob_request(adapter: Any, method: str, path: str, **kwargs: Any) -> requests.Response:
    cfg = getattr(adapter, "config", None) or getattr(adapter, "raw_cfg", None) or {}
    section = cfg_section(adapter)
    session = getattr(adapter, "session", None)
    if session is None:
        client = getattr(adapter, "client", None)
        session = getattr(client, "session", None) or requests.Session()
    inst = instance_id(adapter)
    timeout = kwargs.pop("timeout", cfg_float(section, "timeout", DEFAULT_TIMEOUT))

    verb = str(method).upper()
    _limiter(inst, section).wait(verb)
    route = str(path or "").strip("/")
    try:
        return scrob_request_with_auth(
            session,
            method,
            url_for(section, path),
            cfg=cfg,
            instance_id=inst,
            timeout=timeout,
            **kwargs,
        )
    finally:
        if verb not in ("GET", "HEAD", "OPTIONS") and (route == PATH_HISTORY or route.startswith(PATH_HISTORY + "/")) and not route.startswith(HISTORY_KEPT_WRITES):
            history_written(adapter)


def ok_status(resp: requests.Response) -> bool:
    return 200 <= int(getattr(resp, "status_code", 0) or 0) < 300


def error_of(resp: requests.Response) -> str:
    try:
        body = resp.json() or {}
    except Exception:
        return ""
    if not isinstance(body, Mapping):
        return ""
    detail = body.get("detail")
    if isinstance(detail, list):
        return "; ".join(str(x.get("msg") if isinstance(x, Mapping) else x) for x in detail)[:200]
    return str(detail or body.get("error") or "").strip()[:200]


def safe_json(resp: requests.Response) -> Any:
    try:
        if not (getattr(resp, "text", "") or "").strip():
            return None
        return resp.json()
    except Exception:
        return None


def as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(str(value).strip())
    except Exception:
        return None


def positive_int(value: Any) -> int | None:
    out = as_int(value)
    return out if out is not None and out > 0 else None


def as_imdb(value: Any) -> str | None:
    text = str(value or "").strip().lower()
    if not text:
        return None
    if not text.startswith("tt"):
        text = f"tt{text.lstrip('t')}"
    rest = text[2:]
    return text if rest.isdigit() and rest else None


def iso_z(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            secs = float(value)
            if secs > 1e11:
                secs = secs / 1000.0
            return datetime.fromtimestamp(secs, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        except Exception:
            return None
    text = str(value).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00").replace(" ", "T"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    except Exception:
        return None


def not_future(value: str | None) -> str | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        return value
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.000Z") if dt > now else value


def epoch_of(value: Any) -> int | None:
    text = iso_z(value)
    if not text:
        return None
    try:
        return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def ids_for_scrob(item: Mapping[str, Any]) -> dict[str, Any]:
    ids = item.get("ids") if isinstance(item.get("ids"), Mapping) else item
    out: dict[str, Any] = {}
    tmdb = positive_int((ids or {}).get("tmdb"))
    if tmdb:
        out["tmdb_id"] = tmdb
    imdb = as_imdb((ids or {}).get("imdb"))
    if imdb:
        out["imdb_id"] = imdb
    tvdb = positive_int((ids or {}).get("tvdb"))
    if tvdb:
        out["tvdb_id"] = tvdb
    return out


def show_ids_for_scrob(item: Mapping[str, Any]) -> dict[str, Any]:
    show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {}
    return ids_for_scrob({"ids": show_ids})


def episode_tmdb_for_scrob(item: Mapping[str, Any]) -> int | None:
    tmdb = positive_int(ids_for_scrob(item).get("tmdb_id"))
    return tmdb if tmdb and tmdb != positive_int(show_ids_for_scrob(item).get("tmdb_id")) else None


def media_type_of(item: Mapping[str, Any]) -> str:
    raw = str(item.get("type") or "").strip().lower()
    if raw in ("episode", "ep"):
        return MEDIA_TYPE_EPISODE
    if raw in ("show", "series", "tv"):
        return MEDIA_TYPE_SERIES
    return MEDIA_TYPE_MOVIE


def media_to_ids(media: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for namespace in ("tmdb", "tvdb"):
        value = positive_int(media.get(f"{namespace}_id"))
        if value:
            out[namespace] = str(value)
    imdb = as_imdb(media.get("imdb_id"))
    if imdb and positive_int(imdb[2:]):
        out["imdb"] = imdb
    return out


def media_show_ids(media: Mapping[str, Any]) -> dict[str, str]:
    return media_to_ids({namespace + "_id": media.get("show_" + namespace + "_id") for namespace in ("tmdb", "tvdb", "imdb")})


def show_tvdb_for(adapter: Any, tmdb_id: Any) -> int | None:
    tmdb = positive_int(tmdb_id)
    if not tmdb:
        return None
    try:
        key = (base_url(cfg_section(adapter)), tmdb)
    except Exception:
        return None
    now = time.time()
    cached = _SHOW_TVDB.get(key)
    if cached is not None and (cached[0] or cached[1] > now):
        return cached[0]
    tvdb: int | None = None
    try:
        resp = scrob_request(adapter, "GET", PATH_SHOW.format(tmdb_id=tmdb), timeout=SHOW_LOOKUP_TIMEOUT)
        if ok_status(resp):
            tvdb = positive_int(mapping(safe_json(resp)).get("tvdb_id"))
    except Exception:
        tvdb = None
    if len(_SHOW_TVDB) >= SHOW_TVDB_CACHE_MAX:
        _SHOW_TVDB.clear()
    _SHOW_TVDB[key] = (tvdb, now + SHOW_TVDB_MISS_TTL)
    _dbg("lookup", "show_tvdb_lookup", tmdb=tmdb, tvdb=tvdb)
    return tvdb


def episode_lookup(adapter: Any, item: Mapping[str, Any]) -> dict[str, int]:
    tmdb = positive_int(show_ids_for_scrob(item).get("tmdb_id"))
    season = as_int(item.get("season"))
    episode = positive_int(item.get("episode"))
    if not tmdb or season is None or season < 0 or not episode:
        return {}
    resp = scrob_request(adapter, "GET", PATH_SHOW_EPISODE.format(tmdb_id=tmdb, season=season, episode=episode))
    if not ok_status(resp):
        _dbg("lookup", "episode_lookup_failed", tmdb=tmdb, season=season, episode=episode, status=int(resp.status_code))
        return {}
    data = mapping(safe_json(resp))
    if as_int(data.get("canonical_season_number")) != season or as_int(data.get("canonical_episode_number")) != episode:
        return {}
    found = {"media_id": positive_int(data.get("id")), "tmdb_id": positive_int(data.get("tmdb_id"))}
    return {key: value for key, value in found.items() if value}


def season_episode_ids(adapter: Any, tmdb: int, season: int) -> dict[int, int]:
    try:
        resp = scrob_request(adapter, "GET", PATH_SHOW_SEASON.format(tmdb_id=tmdb, season=season))
    except requests.RequestException as exc:
        _dbg("lookup", "season_lookup_failed", tmdb=tmdb, season=season, error=type(exc).__name__)
        return {}
    if not ok_status(resp):
        _dbg("lookup", "season_lookup_failed", tmdb=tmdb, season=season, status=int(resp.status_code))
        return {}
    rows = mapping(safe_json(resp)).get("episodes")
    found: dict[int, int] = {}
    for row in map(mapping, rows if isinstance(rows, list) else []):
        episode = positive_int(row.get("canonical_episode_number"))
        ident = positive_int(row.get("tmdb_id"))
        if as_int(row.get("canonical_season_number")) == season and episode and ident:
            found[episode] = ident
    _dbg("lookup", "season_lookup", tmdb=tmdb, season=season, episodes=len(found))
    return found


def year_of(media: Mapping[str, Any]) -> int | None:
    raw = str(media.get("release_date") or "").strip()
    if len(raw) >= 4 and raw[:4].isdigit():
        return int(raw[:4])
    return None


def item_from_media(media: Mapping[str, Any]) -> dict[str, Any] | None:
    raw_type = str(media.get("type") or "").strip().lower()
    if raw_type == MEDIA_TYPE_EPISODE:
        season = as_int(media.get("season_number"))
        episode = as_int(media.get("episode_number"))
        show_ids = media_show_ids(media)
        if season is None or episode is None or not show_ids:
            return None
        out: dict[str, Any] = {
            "type": MEDIA_TYPE_EPISODE,
            "ids": media_to_ids(media),
            "show_ids": show_ids,
            "season": season,
            "episode": episode,
        }
        series_title = str(media.get("show_title") or "").strip()
        if series_title:
            out["series_title"] = series_title
        title = str(media.get("title") or "").strip()
        if title:
            out["title"] = title
        return out

    ids = media_to_ids(media)
    if not ids:
        return None
    out = {"type": MEDIA_TYPE_MOVIE, "ids": ids}
    title = str(media.get("title") or "").strip()
    if title:
        out["title"] = title
    year = year_of(media)
    if year:
        out["year"] = year
    return out


def paged_get(adapter: Any, path: str, *, feature: str, page_size: int, params: Mapping[str, Any] | None = None, strict: bool = False) -> list[Mapping[str, Any]]:
    rows: list[Mapping[str, Any]] = []
    page = 1
    size = max(1, min(int(page_size or HISTORY_PAGE_MAX), HISTORY_PAGE_MAX))
    total: int | None = None
    seen_pages: set[tuple[str, ...]] = set()
    expected_pages: int | None = None
    seen_ids: set[int] = set()
    while True:
        raise_if_cancelled()
        query = dict(params or {})
        query.update({"page": page, "page_size": size})
        resp = scrob_request(adapter, "GET", path, params=query)
        if not ok_status(resp):
            _warn(feature, "fetch_failed", status=int(resp.status_code), endpoint=str(path or "").strip("/"), page=page)
            error = ScrobError(f"scrob_{feature}_http_{int(resp.status_code)}")
            error.status_code = int(resp.status_code)
            error.endpoint = str(path or "").strip("/")
            raise error
        data = safe_json(resp)
        if not isinstance(data, Mapping) or not isinstance(data.get("results"), list):
            raise ScrobError(f"scrob_{feature}_invalid_response")
        if strict:
            if (type(data.get("page")) is not int or data["page"] != page or any(type(data.get(k)) is not int or data[k] < 0 for k in ("total_results", "total_pages"))
                    or any(not isinstance(row, Mapping) or type(row.get("id")) is not int for row in data["results"])):
                raise ScrobError(f"scrob_{feature}_invalid_pagination")
            if expected_pages is not None and expected_pages != data["total_pages"]:
                raise ScrobError(f"scrob_{feature}_pages_changed")
            expected_pages = data["total_pages"]
            for row in data["results"]:
                if row["id"] in seen_ids:
                    raise ScrobError(f"scrob_{feature}_duplicate_row")
                seen_ids.add(row["id"])
        page_total = as_int(data.get("total_results"))
        if total is not None and page_total is not None and page_total != total:
            raise ScrobError(f"scrob_{feature}_total_changed:{total}->{page_total}")
        total = page_total if page_total is not None else total
        chunk = [r for r in data["results"] if isinstance(r, Mapping)]
        if not chunk:
            if page > 1 or (total or 0) > 0:
                raise ScrobError(f"scrob_{feature}_incomplete_read:page {page}")
            break
        signature = tuple(str(r.get("id") or "") for r in chunk)
        if signature in seen_pages:
            raise ScrobError(f"scrob_{feature}_repeated_page")
        seen_pages.add(signature)
        rows.extend(chunk)
        total_pages = as_int(data.get("total_pages")) or 1
        if page >= total_pages:
            break
        page += 1
    if total is not None and len(rows) != total:
        raise ScrobError(f"scrob_{feature}_incomplete_read:{len(rows)}/{total}")
    return rows


def _state_dir() -> Path:
    return cw_state_dir() if STATE_DIR is None else STATE_DIR


def _history_owner(adapter: Any) -> str:
    section = cfg_section(adapter)
    if uses_api_key(section):
        return f"{base_url(section)}|key:{hashlib.sha256(str(section.get('api_key') or '').encode()).hexdigest()}"
    return f"{base_url(section)}|{str(section.get('username') or '').strip().lower()}"


def _history_path(owner: str) -> Path:
    return _state_dir() / f"scrob.history.{hashlib.sha256(owner.encode()).hexdigest()[:24]}.json"


def history_written(adapter: Any) -> None:
    try:
        owner = _history_owner(adapter)
    except Exception:
        return
    with _HISTORY_GUARD:
        _HISTORY_GEN[owner] = _HISTORY_GEN.get(owner, 0) + 1
        try:
            _history_path(owner).unlink(missing_ok=True)
        except OSError:
            pass


def _history_trim(row: Mapping[str, Any]) -> dict[str, Any]:
    out = {key: row[key] for key in HISTORY_ROW_FIELDS if key in row}
    media = row.get("media")
    if isinstance(media, Mapping):
        out["media"] = {key: media[key] for key in HISTORY_MEDIA_FIELDS if key in media}
    elif "media" in row:
        out["media"] = media
    return out


def _history_mark(rows: Sequence[Mapping[str, Any]]) -> str:
    marks = "\n".join(f"{row.get('id')}|{row.get('watched_at')}|{row.get('completed')}" for row in rows)
    return hashlib.sha256(marks.encode()).hexdigest()


def _history_probe(adapter: Any) -> tuple[int, list[dict[str, Any]]] | None:
    resp = scrob_request(adapter, "GET", PATH_HISTORY, params={"page": 1, "page_size": HISTORY_PAGE_MAX})
    data = safe_json(resp) if ok_status(resp) else None
    if not isinstance(data, Mapping) or type(data.get("total_results")) is not int or not isinstance(data.get("results"), list):
        return None
    return data["total_results"], [_history_trim(row) for row in data["results"] if isinstance(row, Mapping)]


def _history_unchanged(cached: Mapping[str, Any], probe: tuple[int, list[dict[str, Any]]] | None) -> bool:
    if probe is None or probe[0] != cached["count"] or (cached["count"] and not probe[1]):
        return False
    return _history_mark(cached["rows"][:len(probe[1])]) == _history_mark(probe[1])


def _history_load(path: Path, owner: str) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text("utf-8"))
    except Exception:
        return None
    if (not isinstance(data, dict) or data.get("schema") != HISTORY_CACHE_SCHEMA or data.get("owner") != owner
            or not isinstance(data.get("rows"), list) or type(data.get("count")) is not int
            or data["count"] != len(data["rows"]) or not all(isinstance(row, dict) for row in data["rows"])):
        return None
    return data


def _history_save(path: Path, data: Mapping[str, Any]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_text(json.dumps(dict(data), ensure_ascii=False, separators=(",", ":")), "utf-8")
        os.replace(tmp, path)
    except Exception as exc:
        _warn("history", "history_cache_write_failed", error=str(exc)[:200])


def history_rows(adapter: Any, *, feature: str) -> list[dict[str, Any]]:
    owner = _history_owner(adapter)
    capture = capture_mode.active("SCROB")
    with _HISTORY_GUARD:
        generation = _HISTORY_GEN.get(owner, 0)
    path = _history_path(owner)
    cached = None if capture else _history_load(path, owner)
    rows: list[dict[str, Any]] | None = None
    if cached is not None:
        probe = _history_probe(adapter)
        if _history_unchanged(cached, probe):
            hit: list[dict[str, Any]] = cached["rows"]
            rows = hit
            _info(feature, "history_cache_hit", plays=len(hit))
        else:
            _info(feature, "history_cache_stale", cached=cached["count"], plays=probe[0] if probe else None)
    fresh = rows is None
    if rows is None:
        try:
            rows = [_history_trim(row) for row in paged_get(adapter, PATH_HISTORY, feature=feature, page_size=HISTORY_PAGE_MAX, strict=True)]
        except ScrobError as exc:
            if feature == "status" or exc.status_code is not None or not str(exc).endswith(("_invalid_pagination", "_pages_changed", "_duplicate_row")):
                raise
            _warn(feature, "history_cache_skipped", reason=str(exc))
            return [_history_trim(row) for row in paged_get(adapter, PATH_HISTORY, feature=feature, page_size=HISTORY_PAGE_MAX)]
    if fresh and not capture:
        with _HISTORY_GUARD:
            if _HISTORY_GEN.get(owner, 0) == generation:
                _history_save(path, {"schema": HISTORY_CACHE_SCHEMA, "owner": owner, "count": len(rows), "rows": rows})
    return rows


def status_object(adapter: Any, path: str, **kwargs: Any) -> Mapping[str, Any]:
    raise_if_cancelled()
    response = scrob_request(adapter, "GET", path, **kwargs)
    if not ok_status(response):
        error = ScrobError(f"scrob_status_read_http_{response.status_code}")
        error.status_code = int(response.status_code)
        error.endpoint = str(path or "").strip("/")
        raise error
    data = response.json()
    if not isinstance(data, Mapping):
        raise ScrobError("scrob_status_invalid_object")
    return data


def status_rows(data: Mapping[str, Any], name: str) -> list[Mapping[str, Any]]:
    rows = data.get(name)
    if not isinstance(rows, list) or any(not isinstance(row, Mapping) for row in rows):
        raise ScrobError("scrob_status_invalid_rows")
    if (data.get("next") or data.get("next_cursor") or data.get("total_pages", 1) not in (0, 1)
            or any(k in data and data[k] != len(rows) for k in ("count", "total_results"))):
        raise ScrobError("scrob_status_incomplete_rows")
    return rows


def status_resume(adapter: Any) -> list[Mapping[str, Any]]:
    limit = 100
    previous: list[Any] = []
    while True:
        data = status_object(adapter, PATH_CONTINUE_WATCHING, params={"limit": limit, "include_hidden": "true"})
        rows = status_rows(data, "continue_watching")
        ids = [row.get("id") for row in rows]
        if (any(type(ident) is not int for ident in ids) or len(set(ids)) != len(ids)
                or ids[:len(previous)] != previous or len(rows) > limit):
            raise ScrobError("scrob_status_resume_changed")
        if len(rows) < limit:
            return rows
        previous = ids
        limit *= 2

def webhook_post(adapter: Any, path: str, payload: Mapping[str, Any]) -> requests.Response:
    section = cfg_section(adapter)
    session = getattr(adapter, "session", None) or requests.Session()
    inst = instance_id(adapter)
    _limiter(inst, section).wait("POST")
    api_key = str(section.get("api_key") or "").strip()
    if not api_key:
        raise ScrobError("Scrob API key is required for webhook delivery")
    return session.post(
        url_for(section, path),
        params={"api_key": api_key},
        json=dict(payload),
        headers={"Accept": "application/json", "X-Api-Key": api_key, "User-Agent": http_user_agent(override_env="CW_SCROB_UA")},
        timeout=cfg_float(section, "timeout", DEFAULT_TIMEOUT),
        verify=bool(section.get("verify_ssl", False)),
        allow_redirects=False,
    )


__all__ = [
    "ScrobAuthError",
    "ScrobError",
    "PATH_HISTORY",
    "PATH_HISTORY_EVENT",
    "PATH_HISTORY_EVENTS_DELETE",
    "PATH_RATINGS_ALL",
    "PATH_COLLECTION_ALL",
    "PATH_HISTORY_ITEM",
    "PATH_HISTORY_ITEM_EVENTS",
    "PATH_NOW_PLAYING",
    "PATH_CONTINUE_WATCHING",
    "PATH_RATINGS",
    "PATH_LISTS",
    "PATH_LIST",
    "PATH_LIST_ITEMS",
    "PATH_LIST_ITEM",
    "PATH_WEBHOOK_KODI",
    "PATH_WEBHOOK_KODI_RATING",
    "PATH_WEBHOOK_JELLYFIN",
    "PATH_SHOW",
    "PATH_SHOW_SEASON",
    "PATH_SHOW_EPISODE",
    "HISTORY_PAGE_MAX",
    "WATCH_SOURCE",
    "as_imdb",
    "as_int",
    "base_url",
    "cfg_float",
    "cfg_int",
    "cfg_section",
    "episode_lookup",
    "episode_tmdb_for_scrob",
    "epoch_of",
    "error_of",
    "has_auth",
    "history_rows",
    "history_written",
    "ids_for_scrob",
    "instance_id",
    "iso_z",
    "item_from_media",
    "mapping",
    "media_show_ids",
    "media_to_ids",
    "media_type_of",
    "not_future",
    "now_iso",
    "ok_status",
    "paged_get",
    "positive_int",
    "safe_json",
    "scrob_request",
    "season_episode_ids",
    "show_ids_for_scrob",
    "show_tvdb_for",
    "url_for",
    "webhook_post",
    "year_of",
    "_dbg",
    "_info",
    "_warn",
]
