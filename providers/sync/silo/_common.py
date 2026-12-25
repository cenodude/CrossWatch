# /providers/sync/silo/_common.py
# Shared helpers for Silo sync modules
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import math
import re
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import quote

from cw_platform import capture_mode
from cw_platform.log_context import log_run_id
from cw_platform.memory_release import register_cache
from cw_platform.run_control import raise_if_cancelled

import requests

from cw_platform.collection_media import stream_media_info
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.path_matching import PathIndex, guid_only, ids_conflict, path_keys
from cw_platform.value_coercion import coerce_bool
from cw_platform.config_base import state_dir as cw_state_dir
from providers.auth._auth_SILO import api_url, normalize_server_url, provider_block, request_with_auth

from .._log import log as cw_log
from .._mod_common import SimpleRateLimiter

STATE_DIR: Path | None = None


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR

PAGE_LIMIT = 200
WRITE_BATCH = 100
DEFAULT_TIMEOUT = 20.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_GET_PER_SEC = 20.0
DEFAULT_POST_PER_SEC = 10.0
ADMIN_ITEMS_BATCH = 100
CATALOG_TYPES = ("movie", "series", "episode")
FILES_STATE = "files"
LIBRARY_STATE = "library"

_MOVIE_RE = re.compile(r"^movie-(tmdb|imdb|tvdb)-([a-z0-9]+)$")
_SERIES_RE = re.compile(r"^series-(tvdb|tmdb|imdb)-([a-z0-9]+)$")
_EPISODE_RE = re.compile(r"^episode-(tvdb|tmdb|imdb)-([a-z0-9]+)-(\d+)-(\d+)$")

_LIMITERS: dict[str, SimpleRateLimiter] = {}
_LIBRARIES: dict[str, tuple[str, "Library"]] = {}
_SCOPED: ContextVar[dict[str, "Library"] | None] = ContextVar("cw_silo_library_scope", default=None)
_SHARED_LOCK = threading.Lock()
_STATE_LOCK = threading.Lock()


class SiloSyncError(RuntimeError):
    pass


class ItemUnavailable(SiloSyncError):
    pass


def _dbg(feature: str, msg: str, **fields: Any) -> None:
    cw_log("SILO", feature, "debug", msg, **fields)


def _info(feature: str, msg: str, **fields: Any) -> None:
    cw_log("SILO", feature, "info", msg, **fields)


def _warn(feature: str, msg: str, **fields: Any) -> None:
    cw_log("SILO", feature, "warn", msg, **fields)


def key_of(obj: Mapping[str, Any]) -> str:
    try:
        return str(canonical_key(id_minimal(obj)) or "").strip()
    except Exception:
        return ""


def as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(str(value).strip())
    except Exception:
        return None


def iso_z(value: Any) -> str | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch_of(value: Any) -> int | None:
    iso = iso_z(value)
    if not iso:
        return None
    return int(datetime.strptime(iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())


def cfg_section(adapter: Any) -> Mapping[str, Any]:
    cfg = getattr(adapter, "config", None) or {}
    block = provider_block(cfg, getattr(adapter, "instance_id", None)) if isinstance(cfg, Mapping) else {}
    return block if isinstance(block, Mapping) else {}


def account_scope(adapter: Any) -> str:
    sec = cfg_section(adapter)
    raw = f"{normalize_server_url(sec.get('server_url'))}|{sec.get('user_id') or ''}|{sec.get('profile_id') or ''}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def server_scope(adapter: Any) -> str:
    raw = normalize_server_url(cfg_section(adapter).get("server_url"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def state_path(name: str, scope: str) -> Path:
    return _state_dir() / f"silo_{name}.{scope}.json"


def read_state(name: str, scope: str) -> dict[str, Any]:
    try:
        with open(state_path(name, scope), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def write_state(name: str, scope: str, data: Mapping[str, Any]) -> None:
    if capture_mode.active("SILO"):
        return
    path = state_path(name, scope)
    with _STATE_LOCK:
        try:
            tmp = Path(str(path) + ".tmp")
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(dict(data), fh, ensure_ascii=False)
            tmp.replace(path)
        except Exception:
            pass


def shared_limiter(adapter: Any) -> SimpleRateLimiter:
    sec = cfg_section(adapter)
    rl = sec.get("rate_limit") if isinstance(sec.get("rate_limit"), Mapping) else {}
    get_rps = float((rl or {}).get("get_per_sec") or DEFAULT_GET_PER_SEC)
    post_rps = float((rl or {}).get("post_per_sec") or DEFAULT_POST_PER_SEC)
    key = f"{server_scope(adapter)}|{sec.get('user_id') or ''}|{get_rps}|{post_rps}"
    with _SHARED_LOCK:
        limiter = _LIMITERS.get(key)
        if limiter is None:
            limiter = SimpleRateLimiter(rates_per_sec={"GET": get_rps, "POST": post_rps})
            _LIMITERS[key] = limiter
        return limiter


def label_silo(method: str, url: str, kw: Mapping[str, Any]) -> str:
    path = url.split("/api/v2/", 1)[-1].split("?", 1)[0]
    head = path.split("/", 1)[0] or "unknown"
    m = method.upper()
    if m == "PATCH" and head in ("ratings", "watched"):
        body = kw.get("json")
        removing = isinstance(body, Mapping) and bool(body.get("remove") or body.get("unwatched"))
        return f"{'history' if head == 'watched' else head}:{'remove' if removing else 'add'}"
    if head == "catalog":
        return "library:index"
    if head in ("watchlist", "ratings"):
        return head if m == "GET" else f"{head}:{'remove' if m == 'DELETE' else 'add'}"
    if head == "progress":
        return "progress" if m == "GET" else "progress:remove"
    if head == "sync":
        return "progress:write"
    if head == "watched":
        return "history:add" if m == "POST" else "history:remove"
    if head == "history":
        return "history"
    return head


def silo_request(adapter: Any, method: str, path: str, *, params: Mapping[str, Any] | None = None, json_body: Any = None,
                 headers: Mapping[str, str] | None = None) -> requests.Response:
    sec = cfg_section(adapter)
    url = api_url(str(sec.get("server_url") or ""), path)
    kwargs: dict[str, Any] = {}
    if params:
        kwargs["params"] = dict(params)
    if json_body is not None:
        kwargs["json"] = json_body
    if headers:
        kwargs["headers"] = dict(headers)
    return request_with_auth(
        adapter.session,
        method,
        url,
        cfg=adapter.config,
        instance_id=adapter.instance_id,
        timeout=float(sec.get("timeout") or DEFAULT_TIMEOUT),
        max_retries=int(sec.get("max_retries") or DEFAULT_MAX_RETRIES),
        **kwargs,
    )


def has_more_pages(data: Mapping[str, Any]) -> bool:
    page = data.get("page")
    return bool(page.get("has_more")) if isinstance(page, Mapping) else False


def safe_json(resp: requests.Response) -> Any:
    try:
        if not (resp.text or "").strip():
            return None
        return resp.json()
    except Exception:
        return None


def problem_of(resp: requests.Response) -> str:
    body = safe_json(resp)
    if isinstance(body, Mapping):
        raw = str(body.get("type") or "")
        return raw.rsplit("/", 1)[-1] if raw else ""
    return ""


def _optional_unavailable(status: int) -> bool:
    return status in (403, 404, 409, 429) or status >= 500


def pages(adapter: Any, path: str, *, feature: str, params: Mapping[str, Any] | None = None, allow_disabled: bool = False) -> list[dict[str, Any]] | None:
    out: list[dict[str, Any]] = []
    cursor: str | None = None
    seen: set[str] = set()
    while True:
        raise_if_cancelled()
        query: dict[str, Any] = {"limit": PAGE_LIMIT, **dict(params or {})}
        if cursor:
            query["cursor"] = cursor
        resp = silo_request(adapter, "GET", path, params=query)
        if allow_disabled and _optional_unavailable(resp.status_code):
            reason = problem_of(resp) or f"http_{resp.status_code}"
            if resp.status_code == 409 and reason in ("capability_disabled", "capability_not_configured"):
                _dbg(feature, "capability_unavailable", path=path, reason=reason)
            else:
                _warn(feature, "optional_read_unavailable", path=path, status=resp.status_code, reason=reason)
            return None
        if resp.status_code != 200:
            _warn(feature, "read_failed", path=path, status=resp.status_code, problem=problem_of(resp) or None)
            raise SiloSyncError(f"silo_{feature}_http_{resp.status_code}")
        data = safe_json(resp)
        if not isinstance(data, Mapping) or not isinstance(data.get("items"), list):
            raise SiloSyncError(f"silo_{feature}_invalid_response")
        out.extend(dict(row) for row in data["items"] if isinstance(row, Mapping))
        raw_page = data.get("page")
        page: Mapping[str, Any] = raw_page if isinstance(raw_page, Mapping) else {}
        if not page.get("has_more"):
            return out
        nxt = str(page.get("next_cursor") or "")
        if not nxt or nxt in seen or not data["items"]:
            raise SiloSyncError(f"silo_{feature}_invalid_continuation")
        seen.add(nxt)
        cursor = nxt


def _anchor_ids(provider: str, value: str) -> dict[str, str]:
    if provider == "imdb":
        return {"imdb": value} if value.startswith("tt") else {}
    return {provider: value} if value.isdigit() else {}


def ids_from_content_id(content_id: str) -> tuple[str, dict[str, str]]:
    cid = str(content_id or "").strip().lower()
    m = _MOVIE_RE.match(cid)
    if m:
        return "movie", _anchor_ids(m.group(1), m.group(2))
    m = _SERIES_RE.match(cid)
    if m:
        return "show", _anchor_ids(m.group(1), m.group(2))
    return "", {}


def series_id_of(content_id: str) -> str:
    m = _EPISODE_RE.match(str(content_id or "").strip().lower())
    return f"series-{m.group(1)}-{m.group(2)}" if m else ""


def session_content_id(row: Mapping[str, Any]) -> str:
    return str(row.get("media_item_id") or row.get("content_id") or "").strip()


def row_ids(row: Mapping[str, Any]) -> dict[str, str]:
    ids = {k: str(row.get(f"{k}_id") or "").strip() for k in ("tmdb", "imdb", "tvdb")}
    return {k: v for k, v in ids.items() if v}


def overlay_of(row: Mapping[str, Any]) -> str:
    raw = row.get("overlay_summary")
    if not isinstance(raw, Mapping) or not raw:
        return ""
    return hashlib.sha256(json.dumps(raw, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:16]


class Library:
    def __init__(self) -> None:
        self.movies: dict[str, dict[str, Any]] = {}
        self.series: dict[str, dict[str, Any]] = {}
        self.episodes: dict[str, dict[str, Any]] = {}
        self.episode_by_coord: dict[tuple[str, int, int], str] = {}
        self.movie_by_id: dict[str, str] = {}
        self.series_by_id: dict[str, str] = {}
        self.detail_passes: set[str] = set()
        self.scoped = False
        self.library_of: dict[str, str] | None = None
        self.library_ids: set[str] = set()
        self.path_index: Any = None
        self.title_index: dict[tuple[str, str], list[str]] | None = None
        self.views: dict[frozenset[str], "Library"] = {}
        self.listed: set[str] = set()
        self.series_episodes: dict[str, list[str]] | None = None
        self.unknown: set[str] = set()
        self.head: dict[str, tuple[int, str]] = {}
        self.no_ids: set[str] = set()

    def has(self, cid: str) -> bool:
        return cid in self.movies or cid in self.series or cid in self.episodes

    def episodes_of(self, series_id: str) -> list[str]:
        if self.series_episodes is None:
            grouped: dict[str, list[str]] = {}
            for cid, rec in self.episodes.items():
                grouped.setdefault(rec["series_id"], []).append(cid)
            self.series_episodes = grouped
        return self.series_episodes.get(series_id, [])

    def subset(self, keep: set[str]) -> "Library":
        out = Library()
        out.scoped = True
        out.listed = self.listed
        for cid, rec in self.movies.items():
            if cid in keep:
                out.movies[cid] = rec
                for k, v in rec["ids"].items():
                    out.movie_by_id.setdefault(f"{k}:{v}", cid)
        for cid, rec in self.series.items():
            if cid in keep:
                out.series[cid] = rec
                for k, v in rec["ids"].items():
                    out.series_by_id.setdefault(f"{k}:{v}", cid)
        for cid, rec in self.episodes.items():
            if cid in keep:
                out.episodes[cid] = rec
                out.episode_by_coord.setdefault((rec["series_id"], rec["season"], rec["episode"]), cid)
        return out

    def _listed_ids(self, cid: str, row: Mapping[str, Any]) -> dict[str, str]:
        _kind, ids = ids_from_content_id(cid)
        listed = row_ids(row)
        if listed:
            self.listed.add(cid)
        return {**ids, **listed}

    def add_movie(self, row: Mapping[str, Any]) -> None:
        cid = str(row.get("content_id") or "")
        ids = self._listed_ids(cid, row)
        rec = {"content_id": cid, "ids": dict(ids), "title": str(row.get("title") or "").strip(), "year": as_int(row.get("year")), "runtime": as_int(row.get("runtime")),
               "added_at": iso_z(row.get("added_at")), "overlay": overlay_of(row)}
        self.movies[cid] = rec
        for k, v in ids.items():
            self.movie_by_id.setdefault(f"{k}:{v}", cid)

    def add_series(self, row: Mapping[str, Any]) -> None:
        cid = str(row.get("content_id") or "")
        ids = self._listed_ids(cid, row)
        rec = {"content_id": cid, "ids": dict(ids), "title": str(row.get("title") or "").strip(), "year": as_int(row.get("year")),
               "added_at": iso_z(row.get("added_at"))}
        self.series[cid] = rec
        for k, v in ids.items():
            self.series_by_id.setdefault(f"{k}:{v}", cid)

    def add_episode(self, row: Mapping[str, Any]) -> None:
        cid = str(row.get("content_id") or "")
        sid = str(row.get("series_id") or "") or series_id_of(cid)
        s, e = as_int(row.get("season_number")), as_int(row.get("episode_number"))
        if not cid or not sid or s is None or e is None:
            return
        self.episodes[cid] = {
            "content_id": cid,
            "series_id": sid,
            "season": s,
            "episode": e,
            "ids": row_ids(row),
            "title": str(row.get("title") or "").strip(),
            "series_title": str(row.get("series_title") or "").strip(),
            "runtime": as_int(row.get("runtime")),
            "added_at": iso_z(row.get("added_at")),
            "overlay": overlay_of(row),
        }
        self.episode_by_coord.setdefault((sid, s, e), cid)

    def merge_series_ids(self, cid: str, ids: Mapping[str, Any]) -> None:
        rec = self.series.get(cid)
        if rec is None:
            return
        for k in ("tvdb", "tmdb", "imdb"):
            v = str(ids.get(k) or "").strip()
            if v and k not in rec["ids"]:
                rec["ids"][k] = v
            if v:
                self.series_by_id.setdefault(f"{k}:{v}", cid)

    def merge_movie_ids(self, cid: str, ids: Mapping[str, Any]) -> None:
        rec = self.movies.get(cid)
        if rec is None:
            return
        for k in ("tmdb", "imdb", "tvdb"):
            v = str(ids.get(k) or "").strip()
            if v and k not in rec["ids"]:
                rec["ids"][k] = v
            if v:
                self.movie_by_id.setdefault(f"{k}:{v}", cid)


def selected_libraries(adapter: Any, feature: str) -> set[str]:
    block = cfg_section(adapter).get(feature)
    raw = block.get("libraries") if isinstance(block, Mapping) else None
    return {str(v).strip() for v in raw if str(v).strip()} if isinstance(raw, list) else set()


def list_libraries(adapter: Any) -> list[dict[str, str]]:
    resp = silo_request(adapter, "GET", "/user/libraries")
    if resp.status_code != 200:
        raise SiloSyncError(f"silo_libraries_http_{resp.status_code}")
    data = safe_json(resp)
    rows = data.get("items") if isinstance(data, Mapping) else None
    if not isinstance(rows, list):
        raise SiloSyncError("silo_libraries_invalid_response")
    if has_more_pages(data):
        raise SiloSyncError("silo_libraries_unexpected_pages")
    out: list[dict[str, str]] = []
    for row in rows:
        lid = str(row.get("id") or "").strip() if isinstance(row, Mapping) else ""
        if lid:
            out.append({"key": lid, "title": str(row.get("name") or lid).strip(), "type": str(row.get("type") or "").strip()})
    return out


def _membership(adapter: Any, lib: Library) -> dict[str, str]:
    if lib.library_of is None:
        found: dict[str, str] = {}
        rows = list_libraries(adapter)
        lib.library_ids = {row["key"] for row in rows}
        for row in rows:
            for typ in ("movie", "series", "episode"):
                params = {"type": typ, "skip_total": "true", "library_id": row["key"]}
                for item in pages(adapter, "/catalog", feature="library", params=params) or []:
                    cid = str(item.get("content_id") or "")
                    if cid:
                        found.setdefault(cid, row["key"])
        lib.library_of = found
        _info("library", "membership_done", libraries=len(set(found.values())), items=len(found))
        _save_library(adapter, lib)
    return lib.library_of


def library(adapter: Any, *, refresh: bool = False, feature: str | None = None, libraries: set[str] | None = None,
            need: Iterable[str] = (), recheck: bool = False) -> Library:
    full = _full_library(adapter, refresh=refresh, need=need, recheck=recheck)
    allowed = frozenset(libraries or (selected_libraries(adapter, feature) if feature else set()))
    if not allowed:
        return full
    view = full.views.get(allowed)
    if view is None:
        membership = _membership(adapter, full)
        missing = sorted(allowed - full.library_ids)
        if missing:
            _warn("library", "whitelisted_library_missing", scope_feature=feature, missing=missing)
            raise SiloSyncError("silo_whitelisted_library_missing")
        view = full.subset({cid for cid, lid in membership.items() if lid in allowed})
        full.views[allowed] = view
    return view


def _library_key(adapter: Any) -> str:
    return f"{server_scope(adapter)}|{account_scope(adapter)}"


def _release_libraries() -> None:
    with _SHARED_LOCK:
        _LIBRARIES.clear()


register_cache("silo_library", _release_libraries)


@contextmanager
def library_scope() -> Iterator[None]:
    token = _SCOPED.set({})
    try:
        yield
    finally:
        _SCOPED.reset(token)


def _save_library(adapter: Any, lib: Library) -> None:
    if lib.scoped:
        return
    write_state(LIBRARY_STATE, account_scope(adapter), {
        "head": {typ: list(value) for typ, value in lib.head.items()},
        "movies": lib.movies, "series": lib.series, "episodes": lib.episodes,
        "listed": sorted(lib.listed), "unknown": sorted(lib.unknown), "no_ids": sorted(lib.no_ids),
        "library_of": lib.library_of, "library_ids": sorted(lib.library_ids),
    })


def _load_library(adapter: Any) -> Library | None:
    try:
        return _library_from(adapter, read_state(LIBRARY_STATE, account_scope(adapter)))
    except Exception as exc:
        _dbg("library", "library_file_unreadable", error=str(exc))
        return None


def _library_from(adapter: Any, data: Any) -> Library | None:
    if not isinstance(data, Mapping):
        return None
    movies, series, episodes = (data.get(name) for name in ("movies", "series", "episodes"))
    if not (isinstance(movies, dict) and isinstance(series, dict) and isinstance(episodes, dict)) \
            or not isinstance(data.get("head"), dict):
        return None
    lib = Library()
    for cid, rec in movies.items():
        lib.movies[cid] = rec
        for k, v in (rec.get("ids") or {}).items():
            lib.movie_by_id.setdefault(f"{k}:{v}", cid)
    for cid, rec in series.items():
        lib.series[cid] = rec
        for k, v in (rec.get("ids") or {}).items():
            lib.series_by_id.setdefault(f"{k}:{v}", cid)
    for cid, rec in episodes.items():
        lib.episodes[cid] = rec
        lib.episode_by_coord.setdefault((rec["series_id"], rec["season"], rec["episode"]), cid)
    lib.head = {typ: (int(value[0]), str(value[1])) for typ, value in data["head"].items() if isinstance(value, list) and len(value) == 2}
    lib.listed = {str(c) for c in data.get("listed") or []}
    lib.unknown = {str(c) for c in data.get("unknown") or []}
    lib.no_ids = {str(c) for c in data.get("no_ids") or []}
    lib.library_ids = {str(c) for c in data.get("library_ids") or []}
    found = data.get("library_of")
    lib.library_of = {str(k): str(v) for k, v in found.items()} if isinstance(found, dict) else None
    _apply_cached_details(adapter, lib)
    return lib


def _keep(key: str, run: str, lib: Library) -> Library:
    if run:
        with _SHARED_LOCK:
            _LIBRARIES[key] = (run, lib)
    scoped = _SCOPED.get()
    if scoped is not None:
        scoped[key] = lib
    return lib


def _cached_library(key: str, run: str) -> Library | None:
    if run:
        with _SHARED_LOCK:
            hit = _LIBRARIES.get(key)
        return hit[1] if hit and hit[0] == run else None
    scoped = _SCOPED.get()
    return scoped.get(key) if scoped is not None else None


def _full_library(adapter: Any, *, refresh: bool = False, need: Iterable[str] = (), recheck: bool = False) -> Library:
    key = _library_key(adapter)
    run = log_run_id.get() or ""
    wanted = {str(c) for c in need or () if c}
    cached = None if refresh else _cached_library(key, run)
    if cached is not None and run:
        return cached
    if cached is None and not refresh and not run:
        cached = _load_library(adapter)
    previous: set[str] = set()
    if cached is not None:
        absent = {c for c in wanted if not cached.has(c)}
        pending = absent if recheck else absent - cached.unknown
        if not pending:
            return _keep(key, run, cached)
        if not catalog_moved(adapter, cached):
            cached.unknown |= pending
            _save_library(adapter, cached)
            return _keep(key, run, cached)
        previous = cached.unknown
    lib = _read_library(adapter)
    lib.unknown = {c for c in wanted | previous if not lib.has(c)}
    _save_library(adapter, lib)
    return _keep(key, run, lib)


def _has_library(adapter: Any) -> bool:
    run = log_run_id.get() or ""
    if _cached_library(_library_key(adapter), run) is not None:
        return True
    return not run and state_path(LIBRARY_STATE, account_scope(adapter)).exists()


class FreshResolver:
    def __init__(self, adapter: Any, feature: str, *, scope: str | None = None, libraries: set[str] | None = None) -> None:
        self.adapter = adapter
        self.feature = feature
        self.view: dict[str, Any] = {"feature": scope, "libraries": libraries}
        self.refreshed = not _has_library(adapter)
        self.lib = library(adapter, **self.view)

    def resolve(self, item: Mapping[str, Any]) -> tuple[str, str]:
        cid, kind = resolve_item(self.adapter, self.lib, item, feature=self.feature)
        if cid or kind not in ("movie", "episode", "show") or log_run_id.get() or self.refreshed:
            return cid, kind
        self.refreshed = True
        try:
            if catalog_moved(self.adapter, _full_library(self.adapter)):
                self.lib = library(self.adapter, refresh=True, **self.view)
                cid, kind = resolve_item(self.adapter, self.lib, item, feature=self.feature)
        except (SiloSyncError, requests.RequestException) as exc:
            _warn(self.feature, "catalog_recheck_failed", error=str(exc) or type(exc).__name__)
        return cid, kind


def _catalog_head(rows: list[dict[str, Any]]) -> tuple[int, str]:
    stamps = [stamp for stamp in (iso_z(row.get("added_at")) for row in rows) if stamp]
    return len(rows), max(stamps) if stamps else ""


def catalog_moved(adapter: Any, lib: Library) -> bool:
    if not lib.head:
        return True
    for typ in CATALOG_TYPES:
        try:
            resp = silo_request(adapter, "GET", "/catalog", params={"type": typ, "sort": "-added_at", "limit": 1})
        except requests.RequestException:
            return True
        data = safe_json(resp) if resp.status_code == 200 else None
        if not isinstance(data, Mapping):
            return True
        rows = data.get("items")
        total = as_int(data.get("total"))
        if total is None or not isinstance(rows, list):
            return True
        top = rows[0] if rows and isinstance(rows[0], Mapping) else {}
        stamp = iso_z(top.get("added_at")) or ""
        known = lib.head.get(typ)
        if known is None or total != known[0] or (stamp and stamp != known[1]):
            return True
    return False


def _read_library(adapter: Any) -> Library:
    lib = Library()
    rows = {typ: pages(adapter, "/catalog", feature="library", params={"type": typ, "skip_total": "true"}) or [] for typ in CATALOG_TYPES}
    for row in rows["movie"]:
        lib.add_movie(row)
    for row in rows["series"]:
        lib.add_series(row)
    for row in rows["episode"]:
        lib.add_episode(row)
    lib.head = {typ: _catalog_head(found) for typ, found in rows.items()}
    _apply_cached_details(adapter, lib)
    _info("library", "index_done", movies=len(lib.movies), series=len(lib.series), episodes=len(lib.episodes))
    return lib


def forget_library(adapter: Any) -> None:
    key = f"{server_scope(adapter)}|{account_scope(adapter)}"
    with _SHARED_LOCK:
        _LIBRARIES.pop(key, None)
    scoped = _SCOPED.get()
    if scoped is not None:
        scoped.pop(key, None)
    try:
        state_path(LIBRARY_STATE, account_scope(adapter)).unlink(missing_ok=True)
    except Exception:
        pass


def _row_stamp(lib: Library, cid: str) -> str | None:
    return (lib.series.get(cid) or lib.movies.get(cid) or {}).get("added_at")


def _ids_current(rec: Any, stamp: str | None) -> bool:
    if not isinstance(rec, Mapping) or not _cached_ids(rec):
        return False
    return stamp is None or ("stamp" in rec and rec.get("stamp") == stamp)


def _apply_cached_details(adapter: Any, lib: Library) -> None:
    cache = read_state("details", server_scope(adapter))
    for cid, rec in cache.items():
        ids = rec.get("ids") if isinstance(rec, Mapping) else None
        if not isinstance(ids, Mapping):
            continue
        if "stamp" in rec and rec.get("stamp") != _row_stamp(lib, cid):
            continue
        if cid in lib.series:
            lib.merge_series_ids(cid, ids)
        elif cid in lib.movies:
            lib.merge_movie_ids(cid, ids)


def ensure_details(adapter: Any, lib: Library, content_ids: list[str], *, feature: str) -> int:
    scope = server_scope(adapter)
    cache = read_state("details", scope)
    now = int(time.time())
    fetched = 0
    for cid in content_ids:
        stamp = _row_stamp(lib, cid)
        if cid in lib.no_ids or _ids_current(cache.get(cid), stamp):
            continue
        resp = silo_request(adapter, "GET", f"/catalog/items/{quote(cid, safe='')}")
        if resp.status_code != 200:
            _dbg(feature, "detail_lookup_failed", content_id=cid, status=resp.status_code)
            continue
        data = safe_json(resp)
        if not isinstance(data, Mapping):
            _dbg(feature, "detail_lookup_failed", content_id=cid, status=resp.status_code)
            continue
        ids = row_ids(data)
        if not ids:
            lib.no_ids.add(cid)
            continue
        cache[cid] = {"ids": ids, "stamp": stamp, "at": now}
        fetched += 1
    if fetched:
        write_state("details", scope, cache)
        _dbg(feature, "detail_lookups", fetched=fetched)
    _apply_cached_details(adapter, lib)
    return fetched


def read_detail(adapter: Any, content_id: str, *, feature: str) -> dict[str, Any] | None:
    resp = silo_request(adapter, "GET", f"/catalog/items/{quote(content_id, safe='')}")
    if resp.status_code != 200:
        _dbg(feature, "detail_lookup_failed", content_id=content_id, status=resp.status_code)
        return {} if resp.status_code == 404 else None
    data = safe_json(resp)
    if not isinstance(data, Mapping) or str(data.get("content_id") or "") != content_id:
        _dbg(feature, "detail_lookup_invalid", content_id=content_id)
        return None
    return dict(data)


def item_detail(adapter: Any, content_id: str, *, feature: str) -> dict[str, Any]:
    return read_detail(adapter, content_id, feature=feature) or {}


def item_ids(adapter: Any, content_id: str, *, feature: str, strict: bool = False) -> dict[str, str]:
    scope = server_scope(adapter)
    cache = read_state("details", scope)
    rec = cache.get(content_id)
    cached = _cached_ids(rec)
    if cached:
        return cached
    data = read_detail(adapter, content_id, feature=feature)
    if data is None and strict:
        raise ItemUnavailable("silo_item_unavailable")
    ids = row_ids(data) if data else {}
    if ids:
        cache[content_id] = {"ids": ids, "at": int(time.time())}
        write_state("details", scope, cache)
    return ids


def _cached_ids(rec: Any) -> dict[str, str]:
    ids = rec.get("ids") if isinstance(rec, Mapping) else None
    return {str(k): str(v) for k, v in ids.items() if v} if isinstance(ids, Mapping) else {}


def ids_of_value(ids: Mapping[str, Any] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for k in ("tmdb", "imdb", "tvdb"):
        v = str((ids or {}).get(k) or "").strip()
        if not v:
            continue
        if k == "imdb" and not v.startswith("tt"):
            continue
        if k != "imdb" and not v.isdigit():
            continue
        out[k] = v
    return out


def _norm_type(item: Mapping[str, Any]) -> str:
    raw = str(item.get("type") or "").strip().lower()
    if raw in ("movie", "movies", "film"):
        return "movie"
    if raw in ("episode", "episodes"):
        return "episode"
    if raw in ("season", "seasons"):
        return "season"
    return "show"


def _lookup(table: Mapping[str, str], ids: Mapping[str, str], order: tuple[str, ...]) -> str:
    for k in order:
        v = ids.get(k)
        if v and f"{k}:{v}" in table:
            return table[f"{k}:{v}"]
    return ""


def _series_pending(lib: Library) -> list[str]:
    return [c for c, rec in lib.series.items() if c not in lib.listed and not ({"tmdb", "imdb"} & set(rec["ids"]))]


def _movie_pending(lib: Library) -> list[str]:
    return [c for c in lib.movies if c not in lib.listed and c.startswith(("movie-imdb-", "movie-tvdb-"))]


def resolve_series(adapter: Any, lib: Library, show_ids: Mapping[str, Any] | None, *, feature: str) -> str:
    ids = ids_of_value(show_ids)
    if not ids:
        return ""
    cid = _lookup(lib.series_by_id, ids, ("tvdb", "tmdb", "imdb"))
    if cid:
        return cid
    if "series" in lib.detail_passes or not ({"tmdb", "imdb"} & set(ids)):
        return ""
    lib.detail_passes.add("series")
    pending = _series_pending(lib)
    if pending:
        ensure_details(adapter, lib, pending, feature=feature)
    return _lookup(lib.series_by_id, ids, ("tvdb", "tmdb", "imdb"))


def _own_episode_ids(ids: Mapping[str, str], show_ids: Mapping[str, str]) -> dict[str, str]:
    return {k: v for k, v in ids.items() if show_ids.get(k) and show_ids[k] != v}


def _episode_by_ids(lib: Library, series_id: str, wanted: Mapping[str, str], coord_cid: str) -> tuple[str, bool]:
    hits = [cid for cid in lib.episodes_of(series_id)
            if any((lib.episodes[cid].get("ids") or {}).get(k) == v for k, v in wanted.items())]
    if len(hits) == 1:
        return hits[0], False
    if len(hits) > 1:
        return "", True
    have = (lib.episodes.get(coord_cid) or {}).get("ids") or {} if coord_cid else {}
    shared = set(have) & set(wanted)
    return "", bool(shared) and all(have[k] != wanted[k] for k in shared)


def resolve_movie(adapter: Any, lib: Library, ids_in: Mapping[str, Any] | None, *, feature: str) -> str:
    ids = ids_of_value(ids_in)
    if not ids:
        return ""
    cid = _lookup(lib.movie_by_id, ids, ("tmdb", "imdb", "tvdb"))
    if cid:
        return cid
    if "movies" in lib.detail_passes:
        return ""
    lib.detail_passes.add("movies")
    pending = _movie_pending(lib)
    if pending:
        ensure_details(adapter, lib, pending, feature=feature)
    return _lookup(lib.movie_by_id, ids, ("tmdb", "imdb", "tvdb"))


def _streams(version: Mapping[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for v in version.get("video_tracks") or []:
        if isinstance(v, Mapping):
            out.append({"Type": "Video", "Width": v.get("width"), "Height": v.get("height"), "IsInterlaced": bool(v.get("interlaced")),
                        "VideoRangeType": "HDR10Plus" if v.get("hdr10_plus") else v.get("video_range_type"), "ColorTransfer": v.get("color_transfer")})
    for a in version.get("audio_tracks") or []:
        if isinstance(a, Mapping):
            out.append({"Type": "Audio", "Codec": a.get("codec"), "Profile": a.get("profile"), "Title": a.get("title"), "Language": a.get("language"),
                        "Channels": a.get("channels"), "ChannelLayout": a.get("layout"), "BitRate": a.get("bitrate"), "IsDefault": a.get("default") is True})
    return out


def media_info_of(detail: Mapping[str, Any]) -> dict[str, Any]:
    versions = [v for v in detail.get("versions") or [] if isinstance(v, Mapping)]
    if not versions:
        return {}
    best = max(versions, key=lambda v: (max((int(t.get("width") or 0) for t in v.get("video_tracks") or [] if isinstance(t, Mapping)), default=0),
                                         int(v.get("bitrate") or 0)))
    return stream_media_info({"MediaStreams": _streams(best)})


def paths_of(detail: Mapping[str, Any]) -> list[str]:
    found = {str(v.get("file_path") or "").strip() for v in detail.get("versions") or [] if isinstance(v, Mapping)}
    return sorted(p for p in found if p)


def _fresh_file(cache: dict[str, Any], cid: str, stamp: str | None, overlay: str, *, media: bool) -> tuple[Mapping[str, Any] | None, bool]:
    rec = cache.get(cid)
    if not isinstance(rec, Mapping) or rec.get("stamp") != stamp:
        return None, False
    adopted = "overlay" not in rec
    if adopted:
        cache[cid] = rec = {**rec, "overlay": overlay}
    if rec.get("overlay") != overlay or (media and "media" not in rec):
        return None, adopted
    return rec, adopted


def file_details(adapter: Any, rows: Iterable[tuple[str, tuple[str | None, str]]], *, feature: str, strict: bool) -> dict[str, dict[str, Any]]:
    scope = server_scope(adapter)
    cache = read_state(FILES_STATE, scope)
    now = int(time.time())
    fetched = failed = adopted = 0
    out: dict[str, dict[str, Any]] = {}
    for cid, (stamp, overlay) in rows:
        fresh, was_adopted = _fresh_file(cache, cid, stamp, overlay, media=True)
        adopted += was_adopted
        if fresh is not None:
            out[cid] = dict(fresh)
            continue
        rec = cache.get(cid)
        detail = item_detail(adapter, cid, feature=feature)
        if not detail:
            failed += 1
            if isinstance(rec, Mapping):
                out[cid] = dict(rec)
            elif strict:
                if fetched or adopted:
                    write_state(FILES_STATE, scope, cache)
                raise SiloSyncError(f"silo_{feature}_file_details_failed")
            continue
        cache[cid] = {"stamp": stamp, "overlay": overlay, "at": now, "media": media_info_of(detail), "paths": paths_of(detail)}
        out[cid] = dict(cache[cid])
        fetched += 1
    if fetched or adopted:
        write_state(FILES_STATE, scope, cache)
        _dbg(feature, "file_details_fetched", fetched=fetched)
    if failed:
        _warn(feature, "file_details_lookup_failed", count=failed)
    return out


def file_stamp(lib: Library, cid: str) -> tuple[str | None, str]:
    rec = lib.movies.get(cid) or lib.episodes.get(cid) or {}
    return rec.get("added_at"), str(rec.get("overlay") or "")


def _is_admin(adapter: Any) -> bool:
    return str(cfg_section(adapter).get("role") or "").strip().lower() in ("admin", "owner")


def admin_paths(adapter: Any, content_ids: list[str], *, feature: str) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    if not content_ids or not _is_admin(adapter):
        return out
    for batch in chunks(content_ids, ADMIN_ITEMS_BATCH):
        raise_if_cancelled()
        resp = silo_request(adapter, "GET", "/admin/catalog/items", params={"content_ids": batch, "include_file_paths": "true", "limit": len(batch)})
        data = safe_json(resp) if resp.status_code == 200 else None
        rows = data.get("items") if isinstance(data, Mapping) else None
        if not isinstance(data, Mapping) or not isinstance(rows, list) or has_more_pages(data):
            _dbg(feature, "admin_paths_unavailable", status=resp.status_code, problem=problem_of(resp) or None)
            break
        asked = set(batch)
        for row in rows:
            cid = str(row.get("content_id") or "") if isinstance(row, Mapping) else ""
            paths = paths_of(row)
            if cid in asked and paths:
                out[cid] = paths
    _dbg(feature, "admin_paths_done", items=len(content_ids), found=len(out))
    return out


def paths_for(adapter: Any, lib: Library, content_ids: list[str], *, feature: str) -> dict[str, list[str]]:
    scope = server_scope(adapter)
    cache = read_state(FILES_STATE, scope)
    out: dict[str, list[str]] = {}
    missing: list[str] = []
    dirty = False
    for cid in content_ids:
        fresh, adopted = _fresh_file(cache, cid, *file_stamp(lib, cid), media=False)
        dirty = dirty or adopted
        if fresh is None:
            missing.append(cid)
        else:
            out[cid] = list(fresh.get("paths") or [])
    found = admin_paths(adapter, missing, feature=feature) if missing else {}
    now = int(time.time())
    for cid, paths in found.items():
        stamp, overlay = file_stamp(lib, cid)
        out[cid] = list(paths)
        cache[cid] = {"stamp": stamp, "overlay": overlay, "at": now, "paths": out[cid]}
    if found or dirty:
        write_state(FILES_STATE, scope, cache)
    rest = [cid for cid in missing if cid not in found]
    if rest:
        details = file_details(adapter, [(cid, file_stamp(lib, cid)) for cid in rest], feature=feature, strict=True)
        out.update({cid: list((details.get(cid) or {}).get("paths") or []) for cid in rest})
    return out


def attach_paths(adapter: Any, lib: Library, rows: Iterable[tuple[str, dict[str, Any]]], *, feature: str) -> None:
    playable = [(cid, item) for cid, item in rows if item.get("type") in ("movie", "episode")]
    if not playable:
        return
    paths = paths_for(adapter, lib, [cid for cid, _item in playable], feature=feature)
    for cid, item in playable:
        if paths.get(cid):
            item["media_paths"] = list(paths[cid])


def with_paths(adapter: Any, lib: Library, collected: dict[str, dict[str, Any]], rows: Iterable[tuple[str, dict[str, Any]]], *,
               feature: str) -> dict[str, dict[str, Any]]:
    attach_paths(adapter, lib, rows, feature=feature)
    return {key: item for key, item in collected.items() if not guid_only(item) or path_keys(item)}


def path_index(adapter: Any, lib: Library, *, feature: str) -> PathIndex:
    cached = getattr(lib, "path_index", None)
    if cached is not None:
        return cached
    for name, pending in (("series", _series_pending(lib)), ("movies", _movie_pending(lib))):
        if name not in lib.detail_passes:
            lib.detail_passes.add(name)
            if pending:
                ensure_details(adapter, lib, pending, feature=feature)
    cids = list(lib.movies) + list(lib.episodes)
    found = paths_for(adapter, lib, cids, feature=feature)
    rows: list[tuple[str, Mapping[str, Any]]] = []
    for cid in cids:
        item = minimal_for(lib, cid, by_path=True)
        paths = found.get(cid) or []
        if item and paths:
            rows.append((cid, {**item, "media_paths": list(paths)}))
    index = PathIndex(rows)
    lib.path_index = index
    _info(feature, "path_index_done", items=len(rows))
    return index


def resolve_by_path(adapter: Any, lib: Library, item: Mapping[str, Any], *, feature: str) -> tuple[str, str]:
    if not getattr(adapter, "path_matching", False) or not path_keys(item):
        return "", "path_not_found"
    cid, reason = path_index(adapter, lib, feature=feature).resolve(item)
    if reason != "path_not_found":
        (_info if cid else _warn)(feature, reason, resolution_method="file_path", item_id=cid, title=item.get("title"))
    return cid or "", reason


def _by_path(adapter: Any, lib: Library, item: Mapping[str, Any], feature: str) -> str:
    if not getattr(adapter, "path_matching", False):
        return ""
    return resolve_by_path(adapter, lib, item, feature=feature)[0]


def strict_ids(adapter: Any) -> bool:
    return coerce_bool(cfg_section(adapter).get("strict_id_matching", True), True)


def _norm_title(value: Any) -> str:
    return " ".join(str(value or "").casefold().split())


def _title_index(lib: Library) -> dict[tuple[str, str], list[str]]:
    if lib.title_index is None:
        index: dict[tuple[str, str], list[str]] = {}
        for kind, table in (("movie", lib.movies), ("show", lib.series)):
            for cid, rec in table.items():
                title = _norm_title(rec.get("title"))
                if title:
                    index.setdefault((kind, title), []).append(cid)
        lib.title_index = index
    return lib.title_index


def _by_title(adapter: Any, lib: Library, kind: str, title: Any, year: Any, ids: Any, *, feature: str) -> str:
    name = _norm_title(title)
    if not name or strict_ids(adapter):
        return ""
    want = as_int(year)
    table = lib.movies if kind == "movie" else lib.series
    found = []
    for cid in _title_index(lib).get((kind, name), []):
        have = as_int(table[cid].get("year"))
        if want and not (have and abs(have - want) <= 1):
            continue
        if ids_conflict({"ids": ids_of_value(ids if isinstance(ids, Mapping) else {})}, {"ids": table[cid]["ids"]}):
            continue
        found.append(cid)
    if len(found) == 1:
        _dbg(feature, "resolve_hit", kind=kind, method="title", title=title, year=want, item_id=found[0])
        return found[0]
    if found:
        _dbg(feature, "resolve_miss", kind=kind, method="title_ambiguous", title=title, year=want, candidates=len(found))
    return ""


def resolve_item(adapter: Any, lib: Library, item: Mapping[str, Any], *, feature: str) -> tuple[str, str]:
    typ = _norm_type(item)
    ids = item.get("ids") if isinstance(item.get("ids"), Mapping) else {}
    if typ == "movie":
        cid = resolve_movie(adapter, lib, ids, feature=feature)
        return cid or _by_path(adapter, lib, item, feature) or _by_title(adapter, lib, "movie", item.get("title"), item.get("year"), ids, feature=feature), "movie"
    if typ == "episode":
        show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {}
        s, e = as_int(item.get("season")), as_int(item.get("episode"))
        sid = resolve_series(adapter, lib, show_ids, feature=feature)
        cid = lib.episode_by_coord.get((sid, s, e), "") if sid and s is not None and e is not None else ""
        wanted = _own_episode_ids(ids_of_value(ids), ids_of_value(show_ids))
        if sid and wanted:
            by_id, blocked = _episode_by_ids(lib, sid, wanted, cid)
            if by_id or blocked:
                return by_id, "episode"
        if not cid:
            cid = _by_path(adapter, lib, item, feature)
        if not cid and s is not None and e is not None:
            show = _by_title(adapter, lib, "show", item.get("series_title") or item.get("show_title"), item.get("show_year"), show_ids, feature=feature)
            cid = lib.episode_by_coord.get((show, s, e), "") if show else ""
        return cid, "episode"
    if typ == "season":
        return "", "season"
    return resolve_series(adapter, lib, ids, feature=feature) or _by_title(adapter, lib, "show", item.get("title"), item.get("year"), ids, feature=feature), "show"


def _existing(adapter: Any, content_id: str, *, feature: str, seen: dict[str, dict[str, Any]] | None = None) -> dict[str, Any] | None:
    detail = read_detail(adapter, content_id, feature=feature)
    if detail and seen is not None:
        seen[content_id] = detail
    return detail


def _ids_agree(wanted: Mapping[str, str], have: Mapping[str, str], *, movie: bool) -> bool:
    common = set(wanted) & set(have)
    if movie and common & {"tmdb", "imdb"}:
        common.discard("tvdb")
    return bool(common) and all(wanted[k] == have[k] for k in common)


def _search_catalog(adapter: Any, typ: str, title: Any, ids: Mapping[str, str], *, feature: str) -> str:
    name = str(title or "").strip()
    if not name or not ids:
        return ""
    rows = pages(adapter, "/catalog", feature=feature, params={"type": typ, "q": name, "skip_total": "true"}) or []
    hits = {str(r.get("content_id")) for r in rows if r.get("content_id") and _ids_agree(ids, row_ids(r), movie=typ == "movie")}
    return hits.pop() if len(hits) == 1 else ""


def _season_rows(adapter: Any, series_id: str, season: int | None = None) -> list[Mapping[str, Any]]:
    path = f"/catalog/series/{quote(series_id, safe='')}/seasons" + ("" if season is None else f"/{int(season)}/episodes")
    resp = silo_request(adapter, "GET", path)
    if resp.status_code == 404:
        return []
    data = safe_json(resp) if resp.status_code == 200 else None
    rows = data.get("items") if isinstance(data, Mapping) else data
    if not isinstance(rows, list):
        raise ItemUnavailable("silo_item_unavailable")
    return [r for r in rows if isinstance(r, Mapping)]


def _episodes_by_ids(adapter: Any, series_id: str, wanted: Mapping[str, str]) -> list[str]:
    hits: list[str] = []
    for season in _season_rows(adapter, series_id):
        num = as_int(season.get("season_number"))
        if num is None:
            continue
        for row in _season_rows(adapter, series_id, num):
            have = row_ids(row)
            if row.get("content_id") and any(have.get(k) == v for k, v in wanted.items()):
                hits.append(str(row["content_id"]))
    return hits


def _find_series(adapter: Any, item: Mapping[str, Any], show_ids: Mapping[str, str], *, feature: str,
                 seen: dict[str, dict[str, Any]]) -> str:
    failed = False
    for k in ("tvdb", "tmdb", "imdb"):
        if not show_ids.get(k):
            continue
        detail = _existing(adapter, f"series-{k}-{show_ids[k]}", feature=feature, seen=seen)
        if detail:
            return f"series-{k}-{show_ids[k]}"
        failed = failed or detail is None
    found = _search_catalog(adapter, "series", item.get("series_title") or item.get("show_title"), show_ids, feature=feature)
    if not found and failed:
        raise ItemUnavailable("silo_item_unavailable")
    return found


def _find_episode(adapter: Any, series_id: str, item: Mapping[str, Any], own: Mapping[str, str], *, feature: str,
                  seen: dict[str, dict[str, Any]]) -> str:
    s, e = as_int(item.get("season")), as_int(item.get("episode"))
    cid, have = "", {}
    m = _SERIES_RE.match(series_id)
    failed = False
    if m and s is not None and e is not None:
        detail = _existing(adapter, f"episode-{m.group(1)}-{m.group(2)}-{s}-{e}", feature=feature, seen=seen)
        if detail:
            cid, have = str(detail["content_id"]), row_ids(detail)
        failed = detail is None
    if not cid and s is not None and e is not None:
        for row in _season_rows(adapter, series_id, s):
            if as_int(row.get("episode_number")) == e and row.get("content_id"):
                cid, have = str(row["content_id"]), row_ids(row)
                break
    if not own:
        found = cid
    else:
        shared = set(have) & set(own)
        if cid and (not shared or any(have[k] == own[k] for k in shared)):
            return cid
        hits = _episodes_by_ids(adapter, series_id, own)
        found = hits[0] if len(hits) == 1 else ""
    if not found and failed:
        raise ItemUnavailable("silo_item_unavailable")
    return found


def find_item(adapter: Any, item: Mapping[str, Any], *, feature: str) -> tuple[str, str, str, dict[str, dict[str, Any]]]:
    seen: dict[str, dict[str, Any]] = {}
    typ = _norm_type(item)
    ids = ids_of_value(item.get("ids") if isinstance(item.get("ids"), Mapping) else {})
    if typ == "movie":
        failed = False
        for k in ("tmdb", "imdb", "tvdb"):
            if not ids.get(k):
                continue
            detail = _existing(adapter, f"movie-{k}-{ids[k]}", feature=feature, seen=seen)
            if detail:
                cid = f"movie-{k}-{ids[k]}"
                return cid, "movie", cid, seen
            failed = failed or detail is None
        cid = _search_catalog(adapter, "movie", item.get("title"), ids, feature=feature)
        if not cid and failed:
            raise ItemUnavailable("silo_item_unavailable")
        return cid, "movie", cid, seen
    if typ != "episode":
        return "", typ, "", seen
    show_ids = ids_of_value(item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {})
    sid = _find_series(adapter, item, show_ids, feature=feature, seen=seen) if show_ids else ""
    if not sid:
        return "", "episode", "", seen
    return _find_episode(adapter, sid, item, _own_episode_ids(ids, show_ids), feature=feature, seen=seen), "episode", sid, seen


def in_libraries(adapter: Any, content_id: str, allowed: Iterable[str], *, feature: str,
                 known: Mapping[str, Mapping[str, Any]] | None = None) -> bool | None:
    wanted = sorted({str(v).strip() for v in allowed or () if str(v).strip()})
    if not wanted:
        return True
    known = known or {}

    def detail_of(content: str) -> Mapping[str, Any] | None:
        return known.get(content) or read_detail(adapter, content, feature=feature)

    cid = str(content_id or "")
    if not cid:
        return False
    detail = detail_of(cid)
    if detail is None:
        return None
    kind = str(detail.get("type") or "").strip().lower()
    if not cid.startswith(("movie-", "series-")) and kind not in ("movie", "series"):
        series = str(detail.get("series_id") or "") or series_id_of(cid)
        if not series:
            return False
        cid, detail = series, detail_of(series)
        kind = "series"
        if detail is None:
            return None
    title = str(detail.get("title") or "").strip()
    if not title:
        return False
    typ = "movie" if cid.startswith("movie-") or kind == "movie" else "series"
    for lid in wanted:
        rows = pages(adapter, "/catalog", feature=feature, params={"type": typ, "q": title, "library_id": lid, "skip_total": "true"}) or []
        if any(str(r.get("content_id") or "") == cid for r in rows):
            return True
    return False


def _server_ids(content_id: str) -> dict[str, str]:
    return {"guid": f"silo:{content_id}"}


def minimal_for(lib: Library, content_id: str, *, by_path: bool = False) -> dict[str, Any] | None:
    cid = str(content_id or "")
    if cid in lib.movies:
        rec = lib.movies[cid]
        if not rec["ids"] and not by_path:
            return None
        out: dict[str, Any] = {"type": "movie", "ids": dict(rec["ids"]) or _server_ids(cid)}
        if rec["title"]:
            out["title"] = rec["title"]
        if rec["year"]:
            out["year"] = rec["year"]
        return out
    if cid in lib.series:
        rec = lib.series[cid]
        if not rec["ids"]:
            return None
        out = {"type": "show", "ids": dict(rec["ids"])}
        if rec["title"]:
            out["title"] = rec["title"]
        if rec["year"]:
            out["year"] = rec["year"]
        return out
    if cid in lib.episodes:
        rec = lib.episodes[cid]
        series = lib.series.get(rec["series_id"])
        show_ids = dict(series["ids"]) if series else ids_from_content_id(rec["series_id"])[1]
        if not show_ids and by_path:
            show_ids = _server_ids(rec["series_id"])
        if not show_ids:
            return None
        own = {k: v for k, v in rec["ids"].items() if str(show_ids.get(k) or "") != str(v)}
        out = {"type": "episode", "show_ids": show_ids, "ids": own, "season": rec["season"], "episode": rec["episode"]}
        series_title = rec["series_title"] or (series["title"] if series else "")
        if series_title:
            out["series_title"] = series_title
        if rec["title"]:
            out["title"] = rec["title"]
        return out
    if lib.scoped:
        return None
    kind, ids = ids_from_content_id(cid)
    if kind and ids:
        return {"type": kind, "ids": ids}
    m = _EPISODE_RE.match(cid.lower())
    if m:
        show_ids = _anchor_ids(m.group(1), m.group(2))
        if show_ids:
            return {"type": "episode", "show_ids": show_ids, "ids": {}, "season": int(m.group(3)), "episode": int(m.group(4))}
    return None


def runtime_seconds(lib: Library, content_id: str) -> int:
    rec = lib.movies.get(content_id) or lib.episodes.get(content_id) or {}
    minutes = as_int(rec.get("runtime"))
    return minutes * 60 if minutes and minutes > 0 else 0


def seconds_of(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    try:
        seconds = float(str(value).strip())
    except Exception:
        return 0
    return int(round(seconds)) if math.isfinite(seconds) and seconds > 0 else 0


def detail_duration_seconds(detail: Mapping[str, Any]) -> int:
    raw_data = detail.get("user_data")
    data: Mapping[str, Any] = raw_data if isinstance(raw_data, Mapping) else {}
    seconds = seconds_of(data.get("duration_seconds")) or seconds_of(detail.get("duration_seconds"))
    if seconds:
        return seconds
    minutes = as_int(detail.get("runtime"))
    if minutes and minutes > 0:
        return minutes * 60
    for version in detail.get("versions") or []:
        seconds = seconds_of(version.get("duration")) if isinstance(version, Mapping) else 0
        if seconds:
            return seconds
    return 0


def item_duration_seconds(adapter: Any, lib: Library, content_id: str, *, feature: str) -> int:
    seconds = runtime_seconds(lib, content_id)
    if seconds:
        return seconds
    return detail_duration_seconds(item_detail(adapter, content_id, feature=feature))


def chunks(rows: list[Any], size: int = WRITE_BATCH) -> list[list[Any]]:
    return [rows[i:i + size] for i in range(0, len(rows), max(1, size))]


def write_batches(adapter: Any, content_ids: list[str], path: str, body: Callable[[list[str]], dict[str, Any]],
                  single: Callable[[str], requests.Response], *, feature: str) -> Iterator[tuple[str, int, str]]:
    for batch in chunks(content_ids):
        if len(batch) > 1:
            resp = silo_request(adapter, "PATCH", path, json_body=body(batch))
            if resp.status_code == 401:
                raise SiloSyncError(f"silo_{feature}_unauthorized")
            if resp.status_code in (200, 204):
                yield from ((cid, resp.status_code, "") for cid in batch)
                continue
            _dbg(feature, "batch_write_refused", path=path, status=resp.status_code, problem=problem_of(resp) or None, items=len(batch))
        for cid in batch:
            resp = single(cid)
            if resp.status_code == 401:
                raise SiloSyncError(f"silo_{feature}_unauthorized")
            yield cid, resp.status_code, problem_of(resp)


def unresolved_entry(key: str, status: str, item: Mapping[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"key": key, "status": status}
    if item is not None:
        out["item"] = id_minimal(item)
    return out
