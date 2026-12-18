# /providers/sync/tofa/_common.py
# Shared helpers for Tofa sync modules
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import quote

from contextlib import contextmanager
from contextvars import ContextVar
from collections.abc import Iterator

from cw_platform import capture_mode, manual_mode
from cw_platform.config_base import state_dir as cw_state_dir
from cw_platform.log_context import log_run_id
from cw_platform.memory_release import register_cache
from cw_platform.run_control import raise_if_cancelled

import requests

from cw_platform.collection_media import stream_media_info
from cw_platform.id_map import canonical_key, minimal as id_minimal
from providers.auth._auth_TOFA import api_url, normalize_server_url, provider_block, request_with_auth

from .._log import log as cw_log
from .._mod_common import SimpleRateLimiter

STATE_DIR: Path | None = None

PAGE_LIMIT = 1000
WRITE_BATCH = 500
WATCHLIST_PAGE = 200
DEFAULT_TIMEOUT = 20.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_GET_PER_SEC = 10.0
DEFAULT_POST_PER_SEC = 5.0
FEED_PAGE = 500
DETAIL_BATCH = 50
DETAILS_STATE = "details"
DETAILS_HEAD_STATE = "details_head"
LIBRARY_STATE = "library"
MIN_POSITION_MS = 60000
REQUIRED_CAPABILITIES = ("sync.user_state", "watch.bulk_status")
WATCHED_RULE_CHOICES = (70, 75, 80, 85, 90, 95)

_LIMITERS: dict[str, SimpleRateLimiter] = {}
_LIBRARIES: dict[str, tuple[str, "Library"]] = {}
_SCOPED: ContextVar[dict[str, "Library"] | None] = ContextVar("cw_tofa_library_scope", default=None)
_RULES: dict[str, tuple[str, int]] = {}
_SHARED_LOCK = threading.Lock()
_STATE_LOCK = threading.Lock()


class TofaSyncError(RuntimeError):
    pass


def _dbg(feature: str, msg: str, **fields: Any) -> None:
    cw_log("TOFA", feature, "debug", msg, **fields)


def _info(feature: str, msg: str, **fields: Any) -> None:
    cw_log("TOFA", feature, "info", msg, **fields)


def _warn(feature: str, msg: str, **fields: Any) -> None:
    cw_log("TOFA", feature, "warn", msg, **fields)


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


def cfg_section(adapter: Any) -> Mapping[str, Any]:
    cfg = getattr(adapter, "config", None) or {}
    block = provider_block(cfg, getattr(adapter, "instance_id", None)) if isinstance(cfg, Mapping) else {}
    return block if isinstance(block, Mapping) else {}


def server_scope(adapter: Any) -> str:
    raw = normalize_server_url(cfg_section(adapter).get("server_url"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


_INCREMENTAL: ContextVar[bool] = ContextVar("cw_tofa_incremental", default=False)


def is_capture_mode() -> bool:
    return capture_mode.active("TOFA")


@contextmanager
def incremental_reads() -> Iterator[None]:
    token = _INCREMENTAL.set(True)
    try:
        yield
    finally:
        _INCREMENTAL.reset(token)


def full_reads_only() -> bool:
    return is_capture_mode() and not _INCREMENTAL.get() and not manual_mode.active("TOFA")


def account_scope(adapter: Any) -> str:
    sec = cfg_section(adapter)
    raw = f"{normalize_server_url(sec.get('server_url'))}|{sec.get('user_id') or ''}|{sec.get('profile_id') or ''}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR


def state_path(name: str, scope: str) -> Path:
    return _state_dir() / f"tofa_{name}.{scope}.json"


def read_state(name: str, scope: str) -> dict[str, Any]:
    try:
        with open(state_path(name, scope), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def write_state(name: str, scope: str, data: Mapping[str, Any]) -> None:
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
    key = f"{server_scope(adapter)}|{get_rps}|{post_rps}"
    with _SHARED_LOCK:
        limiter = _LIMITERS.get(key)
        if limiter is None:
            limiter = SimpleRateLimiter(rates_per_sec={"GET": get_rps, "POST": post_rps})
            _LIMITERS[key] = limiter
        return limiter


def label_tofa(method: str, url: str, kw: Mapping[str, Any]) -> str:
    path = url.split("/api/v1/", 1)[-1].split("?", 1)[0]
    m = method.upper()
    if path.startswith("media/files") or path == "libraries":
        return "library:index"
    if path.startswith("users/me/watchlist"):
        return "watchlist" if m == "GET" else "watchlist:write"
    if path.startswith("users/me/watch-state"):
        return "history"
    if path.startswith("media/watched/batch"):
        return "history:write"
    if path.endswith("/progress"):
        return "progress" if m == "GET" else "progress:write"
    if path.startswith("media/"):
        return "library:detail"
    return path.split("/", 1)[0] or "unknown"


def tofa_request(adapter: Any, method: str, path: str, *, params: Mapping[str, Any] | None = None, json_body: Any = None) -> requests.Response:
    sec = cfg_section(adapter)
    url = api_url(str(sec.get("server_url") or ""), path)
    kwargs: dict[str, Any] = {}
    if params:
        kwargs["params"] = dict(params)
    if json_body is not None:
        kwargs["json"] = json_body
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


def safe_json(resp: requests.Response) -> Any:
    try:
        if not (resp.text or "").strip():
            return None
        return resp.json()
    except Exception:
        return None


def error_of(resp: requests.Response) -> str:
    body = safe_json(resp)
    if isinstance(body, Mapping):
        return str(body.get("code") or body.get("error") or "")
    return ""


def failed_ids_of(resp: requests.Response) -> set[str]:
    body = safe_json(resp)
    raw = body.get("failed_ids") if isinstance(body, Mapping) else None
    return {str(v) for v in raw if str(v or "").strip()} if isinstance(raw, list) else set()


def _raise_for(resp: requests.Response, feature: str, path: str) -> None:
    if resp.status_code == 200:
        return
    _warn(feature, "read_failed", path=path, status=resp.status_code, code=error_of(resp) or None)
    raise TofaSyncError(f"tofa_{feature}_http_{resp.status_code}")


def valid_file_row(row: Mapping[str, Any]) -> bool:
    return bool(str(row.get("media_file_id") or "").strip() and str(row.get("media_id") or "").strip()) and row.get("media_type") in ("movie", "tv")


def valid_state_row(row: Mapping[str, Any]) -> bool:
    return bool(str(row.get("media_file_id") or "").strip()) and isinstance(row.get("completed"), bool)


def valid_change(row: Mapping[str, Any]) -> bool:
    kind = row.get("kind")
    if kind == "watched":
        return valid_state_row(row)
    if kind == "watchlist":
        return isinstance(row.get("on_watchlist"), bool) and bool(as_int(row.get("tmdb_id"))) and row.get("media_type") in ("movie", "tv")
    return bool(kind)


def cursor_pages(adapter: Any, path: str, *, feature: str, params: Mapping[str, Any] | None = None,
                 valid: Callable[[Mapping[str, Any]], bool] | None = None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    after: str | None = None
    seen: set[str] = set()
    while True:
        raise_if_cancelled()
        query: dict[str, Any] = {"limit": PAGE_LIMIT, **dict(params or {})}
        if after:
            query["after"] = after
        resp = tofa_request(adapter, "GET", path, params=query)
        _raise_for(resp, feature, path)
        data = safe_json(resp)
        if not isinstance(data, Mapping) or not isinstance(data.get("items"), list) or not all(isinstance(r, Mapping) for r in data["items"]):
            raise TofaSyncError(f"tofa_{feature}_invalid_response")
        if valid is not None and not all(valid(r) for r in data["items"]):
            raise TofaSyncError(f"tofa_{feature}_invalid_response")
        out.extend(dict(row) for row in data["items"])
        nxt = str(data.get("next_after") or "")
        if not nxt:
            return out
        if nxt in seen or not data["items"]:
            raise TofaSyncError(f"tofa_{feature}_invalid_continuation")
        seen.add(nxt)
        after = nxt


def capabilities(adapter: Any) -> set[str]:
    resp = tofa_request(adapter, "GET", "/system/info")
    _raise_for(resp, "health", "/system/info")
    data = safe_json(resp)
    caps = data.get("capabilities") if isinstance(data, Mapping) else None
    return {str(c) for c in caps} if isinstance(caps, list) else set()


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


def _row_ids(row: Mapping[str, Any]) -> dict[str, str]:
    return ids_of_value({"tmdb": row.get("tmdb_id"), "imdb": row.get("imdb_id"), "tvdb": row.get("tvdb_id")})


class Library:
    def __init__(self) -> None:
        self.movies: dict[str, dict[str, Any]] = {}
        self.shows: dict[str, dict[str, Any]] = {}
        self.episodes: dict[tuple[str, int, int], dict[str, Any]] = {}
        self.episode_by_tmdb: dict[int, set[tuple[str, int, int]]] = {}
        self.movie_by_id: dict[str, str] = {}
        self.show_by_id: dict[str, str] = {}
        self.file_of: dict[str, tuple[str, Any, str]] = {}
        self.library_ids: set[str] = set()
        self.views: dict[frozenset[str], "Library"] = {}
        self.rows_by_library: dict[str, list[dict[str, Any]]] = {}
        self.revision: int | None = None

    def add_row(self, row: Mapping[str, Any]) -> None:
        fid = str(row.get("media_file_id") or "")
        mid = str(row.get("media_id") or "")
        if not fid or not mid:
            return
        ids = _row_ids(row)
        edition = str(row.get("edition") or "")
        title = str(row.get("title") or "").strip()
        if str(row.get("media_type") or "") == "movie":
            rec = self.movies.setdefault(mid, {"media_id": mid, "ids": {}, "title": title, "editions": {}})
            for k, v in ids.items():
                rec["ids"].setdefault(k, v)
                self.movie_by_id.setdefault(f"{k}:{v}", mid)
            rec["editions"].setdefault(edition, []).append(fid)
            self.file_of[fid] = ("movie", mid, edition)
            return
        s, e = as_int(row.get("season_number")), as_int(row.get("episode_number"))
        show = self.shows.setdefault(mid, {"media_id": mid, "ids": {}, "title": title})
        for k, v in ids.items():
            show["ids"].setdefault(k, v)
            self.show_by_id.setdefault(f"{k}:{v}", mid)
        if s is None or e is None:
            return
        coord = (mid, s, e)
        ep = self.episodes.setdefault(coord, {"media_id": mid, "season": s, "episode": e, "episode_id": str(row.get("episode_id") or ""),
                                              "tmdb_episode_id": as_int(row.get("tmdb_episode_id")), "editions": {}})
        ep["editions"].setdefault(edition, []).append(fid)
        self.file_of[fid] = ("episode", coord, edition)
        if ep["tmdb_episode_id"]:
            self.episode_by_tmdb.setdefault(ep["tmdb_episode_id"], set()).add(coord)


def build_library(rows_by_library: Mapping[str, list[dict[str, Any]]], allowed: Iterable[str] | None = None, revision: int | None = None) -> Library:
    lib = Library()
    keep = set(allowed or rows_by_library.keys())
    lib.library_ids = set(rows_by_library.keys())
    lib.rows_by_library = dict(rows_by_library)
    lib.revision = revision
    for lid, rows in rows_by_library.items():
        if lid not in keep:
            continue
        for row in rows:
            lib.add_row(row)
    return lib


def selected_libraries(adapter: Any, feature: str) -> set[str]:
    block = cfg_section(adapter).get(feature)
    raw = block.get("libraries") if isinstance(block, Mapping) else None
    return {str(v).strip() for v in raw if str(v).strip()} if isinstance(raw, list) else set()


def list_libraries(adapter: Any) -> list[dict[str, str]]:
    resp = tofa_request(adapter, "GET", "/libraries")
    if resp.status_code != 200:
        raise TofaSyncError(f"tofa_libraries_http_{resp.status_code}")
    data = safe_json(resp)
    if not isinstance(data, list) or not all(isinstance(r, Mapping) for r in data):
        raise TofaSyncError("tofa_libraries_invalid_response")
    out: list[dict[str, str]] = []
    for row in data:
        lid = str(row.get("id") or "").strip()
        if lid:
            out.append({"key": lid, "title": str(row.get("name") or lid).strip(), "type": str(row.get("media_type") or "").strip()})
    return out


def media_head(adapter: Any, since: int | None) -> tuple[int | None, bool]:
    try:
        resp = tofa_request(adapter, "GET", "/media/changes", params={"since_revision": since or 0, "limit": 1})
    except requests.RequestException:
        return None, False
    data = safe_json(resp) if resp.status_code == 200 else None
    if not isinstance(data, Mapping):
        return None, False
    latest = as_int(data.get("latest_revision"))
    if latest is None:
        return None, False
    return latest, since is not None and not data.get("requires_full_sync") and latest == since


def media_changes(adapter: Any, since: int, *, feature: str) -> tuple[set[str], int, bool] | None:
    changed: set[str] = set()
    cursor = since
    while True:
        raise_if_cancelled()
        resp = tofa_request(adapter, "GET", "/media/changes", params={"since_revision": cursor, "limit": FEED_PAGE})
        if resp.status_code in (404, 405):
            return None
        _raise_for(resp, feature, "/media/changes")
        data = safe_json(resp)
        latest = as_int(data.get("latest_revision")) if isinstance(data, Mapping) else None
        rows = data.get("changes") if isinstance(data, Mapping) else None
        if latest is None or not isinstance(rows, list) or not all(
                isinstance(r, Mapping) and as_int(r.get("revision")) is not None and str(r.get("media_id") or "") for r in rows):
            raise TofaSyncError(f"tofa_{feature}_invalid_changes")
        if data.get("requires_full_sync"):
            return set(), latest, True
        if not rows:
            return (changed, latest, False) if cursor == latest else (set(), latest, True)
        revisions = [as_int(r.get("revision")) or 0 for r in rows]
        changed.update(str(r["media_id"]) for r in rows)
        last = max(revisions)
        if last >= latest:
            return changed, latest, False
        if last <= cursor:
            raise TofaSyncError(f"tofa_{feature}_invalid_continuation")
        cursor = last


def _release_libraries() -> None:
    with _SHARED_LOCK:
        _LIBRARIES.clear()


register_cache("tofa_library", _release_libraries)


@contextmanager
def library_scope() -> Iterator[None]:
    token = _SCOPED.set({})
    try:
        yield
    finally:
        _SCOPED.reset(token)


def _save_library(adapter: Any, lib: Library) -> None:
    if full_reads_only():
        return
    write_state(LIBRARY_STATE, account_scope(adapter), {"revision": lib.revision, "rows": lib.rows_by_library})


def _load_library(adapter: Any) -> Library | None:
    data = read_state(LIBRARY_STATE, account_scope(adapter))
    rows = data.get("rows")
    if not isinstance(rows, Mapping) or not all(isinstance(v, list) for v in rows.values()):
        return None
    return build_library({str(k): [dict(r) for r in v if isinstance(r, Mapping)] for k, v in rows.items()}, revision=as_int(data.get("revision")))


def _keep(key: str, run: str, lib: Library) -> Library:
    if run:
        with _SHARED_LOCK:
            _LIBRARIES[key] = (run, lib)
    scoped = _SCOPED.get()
    if scoped is not None:
        scoped[key] = lib
    return lib


def _full_library(adapter: Any, *, refresh: bool = False, recheck: bool = False) -> Library:
    key = account_scope(adapter)
    run = log_run_id.get() or ""
    cached: Library | None = None
    if not refresh and not full_reads_only():
        if run:
            with _SHARED_LOCK:
                hit = _LIBRARIES.get(key)
            if hit and hit[0] == run:
                return hit[1]
        scoped = _SCOPED.get()
        cached = scoped.get(key) if scoped is not None else None
        if cached is not None and not recheck:
            return cached
        if cached is None:
            cached = _load_library(adapter)
    since: int | None = None
    if cached is not None:
        if not run and not recheck:
            return _keep(key, run, cached)
        since = cached.revision
    head, current = media_head(adapter, since)
    if cached is not None and current:
        return _keep(key, run, cached)
    rows_by_library: dict[str, list[dict[str, Any]]] = {}
    for row in list_libraries(adapter):
        rows_by_library[row["key"]] = cursor_pages(adapter, "/media/files", feature="library", params={"library_id": row["key"]}, valid=valid_file_row)
    lib = build_library(rows_by_library, revision=head)
    _info("library", "index_done", libraries=len(rows_by_library), movies=len(lib.movies), shows=len(lib.shows),
          episodes=len(lib.episodes), files=len(lib.file_of), revision=head)
    _save_library(adapter, lib)
    return _keep(key, run, lib)


def library(adapter: Any, *, refresh: bool = False, recheck: bool = False, feature: str | None = None,
            libraries: set[str] | None = None) -> Library:
    full = _full_library(adapter, refresh=refresh, recheck=recheck)
    allowed = frozenset(libraries or (selected_libraries(adapter, feature) if feature else set()))
    if not allowed:
        return full
    view = full.views.get(allowed)
    if view is None:
        missing = sorted(allowed - full.library_ids)
        if missing and not refresh and set(missing) <= {row["key"] for row in list_libraries(adapter)}:
            full = _full_library(adapter, refresh=True)
            missing = sorted(allowed - full.library_ids)
            view = full.views.get(allowed)
        if missing:
            _warn("library", "whitelisted_library_missing", scope_feature=feature, missing=missing)
            raise TofaSyncError("tofa_whitelisted_library_missing")
    if view is None:
        view = build_library(full.rows_by_library, allowed, revision=full.revision)
        full.views[allowed] = view
    return view


class FreshResolver:
    def __init__(self, adapter: Any, *, feature: str | None = None, libraries: set[str] | None = None) -> None:
        self.adapter = adapter
        self.view: dict[str, Any] = {"feature": feature, "libraries": libraries}
        self.lib = library(adapter, **self.view)
        self.rechecked = False

    def resolve(self, item: Mapping[str, Any]) -> tuple[Any, str]:
        target, kind = resolve_item(self.lib, item)
        if target or kind not in ("movie", "episode", "show") or self.rechecked or log_run_id.get():
            return target, kind
        self.rechecked = True
        try:
            self.lib = library(self.adapter, recheck=True, **self.view)
        except (TofaSyncError, requests.RequestException) as exc:
            _warn("library", "library_recheck_failed", error=str(exc) or type(exc).__name__)
            return target, kind
        return resolve_item(self.lib, item)


def library_for(adapter: Any, file_ids: Iterable[str], *, feature: str | None = None) -> Library:
    lib = library(adapter, feature=feature)
    if log_run_id.get() or full_reads_only():
        return lib
    full = library(adapter)
    if full.revision is not None and any(fid not in full.file_of for fid in file_ids):
        lib = library(adapter, recheck=True, feature=feature)
    return lib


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


def resolve_item(lib: Library, item: Mapping[str, Any]) -> tuple[Any, str]:
    typ = _norm_type(item)
    ids = ids_of_value(item.get("ids") if isinstance(item.get("ids"), Mapping) else {})
    if typ == "movie":
        return _lookup(lib.movie_by_id, ids, ("tmdb", "imdb", "tvdb")), "movie"
    if typ == "episode":
        show_ids = ids_of_value(item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {})
        own_tmdb = as_int(ids.get("tmdb")) if show_ids.get("tmdb") and ids.get("tmdb") != show_ids.get("tmdb") else None
        if own_tmdb:
            hits = lib.episode_by_tmdb.get(own_tmdb) or set()
            if len(hits) == 1:
                return next(iter(hits)), "episode"
            if len(hits) > 1:
                return "", "episode"
        mid = _lookup(lib.show_by_id, show_ids, ("tvdb", "tmdb", "imdb"))
        s, e = as_int(item.get("season")), as_int(item.get("episode"))
        coord = (mid, s, e) if mid and s is not None and e is not None else None
        if coord not in lib.episodes:
            return "", "episode"
        have = lib.episodes[coord].get("tmdb_episode_id")
        if own_tmdb and have and have != own_tmdb:
            return "", "episode"
        return coord, "episode"
    if typ == "season":
        return "", "season"
    return _lookup(lib.show_by_id, ids, ("tvdb", "tmdb", "imdb")), "show"


def editions_of(lib: Library, kind: str, target: Any) -> dict[str, list[str]]:
    rec = lib.movies.get(target) if kind == "movie" else lib.episodes.get(target) if kind == "episode" else None
    return dict(rec.get("editions") or {}) if isinstance(rec, Mapping) else {}


def default_edition_files(lib: Library, kind: str, target: Any) -> list[str]:
    editions = editions_of(lib, kind, target)
    if not editions:
        return []
    key = "" if "" in editions else sorted(editions)[0]
    return list(editions[key])


def all_files(lib: Library, kind: str, target: Any) -> list[str]:
    return [fid for files in editions_of(lib, kind, target).values() for fid in files]


def minimal_for(lib: Library, kind: str, target: Any) -> dict[str, Any] | None:
    if kind == "movie":
        rec = lib.movies.get(target)
        if not rec or not rec["ids"]:
            return None
        out: dict[str, Any] = {"type": "movie", "ids": dict(rec["ids"])}
        if rec["title"]:
            out["title"] = rec["title"]
        return out
    if kind == "show":
        rec = lib.shows.get(target)
        if not rec or not rec["ids"]:
            return None
        out = {"type": "show", "ids": dict(rec["ids"])}
        if rec["title"]:
            out["title"] = rec["title"]
        return out
    if kind == "episode":
        ep = lib.episodes.get(target)
        show = lib.shows.get(ep["media_id"]) if ep else None
        if not ep or not show or not show["ids"]:
            return None
        ep_ids = {"tmdb": str(ep["tmdb_episode_id"])} if ep.get("tmdb_episode_id") else {}
        out = {"type": "episode", "show_ids": dict(show["ids"]), "ids": ep_ids, "season": ep["season"], "episode": ep["episode"]}
        if show["title"]:
            out["series_title"] = show["title"]
        return out
    return None


def watch_state(adapter: Any, *, completed_only: bool, feature: str) -> dict[str, dict[str, Any]]:
    params = {"completed_only": "true"} if completed_only else {}
    rows = cursor_pages(adapter, "/users/me/watch-state", feature=feature, params=params, valid=valid_state_row)
    return {str(r["media_file_id"]): r for r in rows}


def completed_editions(lib: Library, kind: str, target: Any, state: Mapping[str, Mapping[str, Any]]) -> list[tuple[str, str | None]]:
    out: list[tuple[str, str | None]] = []
    for edition, files in editions_of(lib, kind, target).items():
        rows = [state.get(fid) for fid in files]
        if files and all(r is not None and r.get("completed") for r in rows):
            stamps = [s for s in (iso_z((r or {}).get("completed_at")) for r in rows) if s]
            out.append((edition, max(stamps) if stamps else None))
    return out


def _dimensions(f: Mapping[str, Any]) -> tuple[int | None, int | None]:
    raw = str(f.get("resolution") or "").lower()
    if "x" in raw:
        w, _sep, h = raw.partition("x")
        if as_int(w) and as_int(h):
            return as_int(w), as_int(h)
    return as_int(f.get("width") or f.get("active_width")), as_int(f.get("height") or f.get("active_height"))


def _video_range(f: Mapping[str, Any]) -> str:
    raw = str(f.get("video_range") or "").strip().upper().replace(" ", "")
    if f.get("dolby_vision_profile") is not None or raw.startswith(("DV", "DOVI", "DOLBY")):
        return "DOVI"
    if raw in ("HDR10+", "HDR10PLUS"):
        return "HDR10Plus"
    if raw == "HLG":
        return "HLG"
    return "HDR10" if raw.startswith("HDR") else ""


def file_media_info(f: Mapping[str, Any]) -> dict[str, Any]:
    width, height = _dimensions(f)
    streams: list[dict[str, Any]] = [{"Type": "Video", "Width": width, "Height": height, "IsInterlaced": bool(f.get("interlaced")),
                                      "VideoRangeType": _video_range(f), "ColorTransfer": f.get("color_transfer")}]
    for i, a in enumerate(f.get("audio_tracks") or []):
        if not isinstance(a, Mapping):
            continue
        stream = {"Type": "Audio", "Codec": a.get("codec"), "Profile": a.get("profile"), "Title": a.get("title"), "Language": a.get("language"),
                  "Channels": a.get("channels"), "ChannelLayout": a.get("channel_layout"), "IsDefault": i == 0}
        if a.get("atmos") is True:
            stream["AudioSpatialFormat"] = "DolbyAtmos"
        elif "DTS:X" in str(a.get("profile") or "").upper():
            stream["AudioSpatialFormat"] = "DTSX"
        streams.append(stream)
    return stream_media_info({"MediaStreams": streams, "Video3DFormat": str(f.get("stereo_3d") or "")})


def _detail_files(data: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    files = [f for f in data.get("files") or [] if isinstance(f, Mapping)]
    for season in data.get("seasons") or []:
        for ep in (season or {}).get("episodes") or []:
            files.extend(f for f in (ep or {}).get("files") or [] if isinstance(f, Mapping))
    return files


def _files_by_media(lib: Library) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for fid, (kind, target, _e) in lib.file_of.items():
        out.setdefault(str(target if kind == "movie" else target[0]), []).append(fid)
    return {mid: sorted(fids) for mid, fids in out.items()}


def _detail_record(data: Mapping[str, Any], files: list[str]) -> dict[str, Any]:
    per_file: dict[str, dict[str, Any]] = {}
    for f in _detail_files(data):
        fid = str(f.get("id") or "")
        if not fid:
            continue
        width, _height = _dimensions(f)
        per_file[fid] = {"duration_ms": as_int(f.get("duration_ms")), "created_at": iso_z(f.get("created_at")),
                         "width": width or 0, "bitrate": as_int(f.get("bitrate")) or 0, "media": file_media_info(f)}
    return {"files": files, "added_at": iso_z(data.get("added_at")), "file": per_file}


def _expire_details(adapter: Any, cache: dict[str, Any], scope: str, revision: int | None, *, feature: str) -> None:
    if revision is None:
        return
    head = as_int(read_state(DETAILS_HEAD_STATE, scope).get("revision"))
    if head == revision:
        return
    if not cache:
        write_state(DETAILS_HEAD_STATE, scope, {"revision": revision})
        return
    try:
        found = media_changes(adapter, head, feature=feature) if head is not None and head < revision else None
    except (TofaSyncError, requests.RequestException) as exc:
        _warn(feature, "detail_changes_failed", error=str(exc) or type(exc).__name__)
        return
    if found is None or found[2]:
        dropped = len(cache)
        cache.clear()
        latest = revision if found is None else max(found[1], revision)
    else:
        changed, latest, _full = found
        dropped = sum(1 for mid in changed if cache.pop(mid, None) is not None)
    if dropped:
        write_state(DETAILS_STATE, scope, cache)
    write_state(DETAILS_HEAD_STATE, scope, {"revision": latest})
    _dbg(feature, "detail_changes", dropped=dropped, revision=latest)


def _fetch_details(adapter: Any, media_ids: list[str], *, feature: str) -> dict[str, Mapping[str, Any]]:
    out: dict[str, Mapping[str, Any]] = {}
    batch = True
    for group in chunks(media_ids, DETAIL_BATCH):
        raise_if_cancelled()
        if batch:
            resp = tofa_request(adapter, "POST", "/media/batch", json_body={"ids": group})
            if resp.status_code in (404, 405):
                batch = False
            else:
                rows = safe_json(resp) if resp.status_code == 200 else None
                if isinstance(rows, list):
                    for row in rows:
                        if isinstance(row, Mapping) and str(row.get("id") or "") in group:
                            out[str(row["id"])] = row
                else:
                    _dbg(feature, "detail_batch_failed", status=resp.status_code, count=len(group))
        for mid in group:
            if mid in out:
                continue
            resp = tofa_request(adapter, "GET", f"/media/{quote(mid, safe='')}")
            data = safe_json(resp) if resp.status_code == 200 else None
            if isinstance(data, Mapping):
                out[mid] = data
            else:
                _dbg(feature, "detail_lookup_failed", media_id=mid, status=resp.status_code)
    return out


def media_details(adapter: Any, lib: Library, media_ids: Iterable[str], *, feature: str, strict: bool = False) -> dict[str, dict[str, Any]]:
    scope = server_scope(adapter)
    cache = read_state(DETAILS_STATE, scope)
    _expire_details(adapter, cache, scope, lib.revision, feature=feature)
    out: dict[str, dict[str, Any]] = {}
    by_media = _files_by_media(lib)
    todo: list[str] = []
    for mid in dict.fromkeys(str(m) for m in media_ids if m):
        rec = cache.get(mid)
        if isinstance(rec, Mapping) and rec.get("files") == by_media.get(mid, []):
            out[mid] = dict(rec)
        else:
            todo.append(mid)
    fetched = _fetch_details(adapter, todo, feature=feature) if todo else {}
    failed = [mid for mid in todo if mid not in fetched]
    for mid, data in fetched.items():
        cache[mid] = _detail_record(data, by_media.get(mid, []))
        out[mid] = dict(cache[mid])
    if fetched:
        write_state(DETAILS_STATE, scope, cache)
    if fetched:
        _dbg(feature, "detail_lookups", fetched=len(fetched))
    if failed:
        _warn(feature, "detail_lookup_failed", count=len(failed))
        if strict:
            raise TofaSyncError(f"tofa_{feature}_detail_failed")
        for mid in failed:
            rec = cache.get(mid)
            if isinstance(rec, Mapping):
                out[mid] = dict(rec)
    return out


def media_id_of(lib: Library, kind: str, target: Any) -> str:
    if kind == "movie":
        return str(target)
    if kind == "episode":
        return str((lib.episodes.get(target) or {}).get("media_id") or "")
    return ""


def durations(adapter: Any, lib: Library, targets: Iterable[tuple[str, Any]], *, feature: str) -> dict[str, int]:
    targets = list(targets)
    details = media_details(adapter, lib, [media_id_of(lib, kind, target) for kind, target in targets], feature=feature)
    out: dict[str, int] = {}
    for kind, target in targets:
        files = (details.get(media_id_of(lib, kind, target)) or {}).get("file") or {}
        for fid in all_files(lib, kind, target):
            ms = as_int((files.get(fid) or {}).get("duration_ms"))
            if ms and ms > 0:
                out[fid] = ms
    return out


def _title_ids(data: Mapping[str, Any]) -> dict[str, str]:
    ids: dict[str, Any] = {"tmdb": data.get("tmdb_id"), "imdb": data.get("imdb_id"), "tvdb": data.get("tvdb_id")}
    for row in data.get("provider_ids") or []:
        if isinstance(row, Mapping) and row.get("provider") in ("tmdb", "imdb", "tvdb") and not ids.get(str(row["provider"])):
            ids[str(row["provider"])] = row.get("provider_id")
    return ids_of_value(ids)


def _title_record(data: Mapping[str, Any]) -> dict[str, Any]:
    kind = "movie" if str(data.get("media_type") or "") == "movie" else "show"
    files: dict[str, dict[str, Any]] = {}
    if kind == "movie":
        for f in data.get("files") or []:
            fid = str((f or {}).get("id") or "") if isinstance(f, Mapping) else ""
            if fid:
                files[fid] = {"edition": str(f.get("edition") or ""), "duration_ms": as_int(f.get("duration_ms"))}
    for season in data.get("seasons") or []:
        if not isinstance(season, Mapping):
            continue
        s = as_int(season.get("season_number"))
        for ep in season.get("episodes") or []:
            if not isinstance(ep, Mapping):
                continue
            e = as_int(ep.get("episode_number"))
            for f in ep.get("files") or []:
                fid = str((f or {}).get("id") or "") if isinstance(f, Mapping) else ""
                if fid and s is not None and e is not None:
                    files[fid] = {"season": s, "episode": e, "tmdb_episode_id": as_int(ep.get("tmdb_episode_id")),
                                  "edition": str(f.get("edition") or ""), "duration_ms": as_int(f.get("duration_ms"))}
    return {"type": kind, "title": str(data.get("title") or "").strip(), "library_id": str(data.get("library_id") or ""),
            "ids": _title_ids(data), "files": files}


def _title_complete(data: Mapping[str, Any]) -> bool:
    kind = data.get("media_type")
    if kind not in ("movie", "tv"):
        return kind is not None
    return isinstance(data.get("files" if kind == "movie" else "seasons"), list)


class TitleUnavailable(RuntimeError):
    pass


class TitleReader:
    def __init__(self, adapter: Any, *, feature: str) -> None:
        self.adapter = adapter
        self.feature = feature
        self.seen: dict[str, dict[str, Any] | None] = {}

    def get(self, media_id: str) -> dict[str, Any] | None:
        mid = str(media_id or "").strip()
        if not mid:
            return None
        if mid not in self.seen:
            self.seen[mid] = self._read(mid)
        rec = self.seen[mid]
        return dict(rec) if rec is not None else None

    def _read(self, mid: str) -> dict[str, Any] | None:
        try:
            resp = tofa_request(self.adapter, "GET", f"/media/{quote(mid, safe='')}", params={"title_files_only": "true"})
        except requests.RequestException as exc:
            raise TitleUnavailable("tofa_title_unavailable") from exc
        if resp.status_code == 404:
            return None
        data = safe_json(resp) if resp.status_code == 200 else None
        if not isinstance(data, Mapping) or str(data.get("id") or "") != mid or not _title_complete(data):
            _dbg(self.feature, "detail_lookup_failed", media_id=mid, status=resp.status_code)
            raise TitleUnavailable("tofa_title_unavailable")
        if data.get("media_type") not in ("movie", "tv"):
            return None
        rec = _title_record(data)
        return rec if rec["files"] else None


def title_record(adapter: Any, media_id: str, *, feature: str, titles: TitleReader | None = None) -> dict[str, Any] | None:
    return (titles or TitleReader(adapter, feature=feature)).get(media_id)


def record_target(rec: Mapping[str, Any], file_id: str) -> tuple[str, Any, str] | None:
    entry = (rec.get("files") or {}).get(file_id)
    if not isinstance(entry, Mapping):
        return None
    if rec.get("type") == "movie":
        return "movie", None, str(entry.get("edition") or "")
    return "episode", (entry.get("season"), entry.get("episode")), str(entry.get("edition") or "")


def record_editions(rec: Mapping[str, Any], kind: str, coord: Any) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for fid, entry in (rec.get("files") or {}).items():
        if not isinstance(entry, Mapping):
            continue
        if kind == "episode" and (entry.get("season"), entry.get("episode")) != tuple(coord or ()):
            continue
        out.setdefault(str(entry.get("edition") or ""), []).append(str(fid))
    return out


def record_default_files(rec: Mapping[str, Any], kind: str, coord: Any) -> list[str]:
    editions = record_editions(rec, kind, coord)
    if not editions:
        return []
    key = "" if "" in editions else sorted(editions)[0]
    return list(editions[key])


def record_metadata(rec: Mapping[str, Any], file_id: str) -> dict[str, Any] | None:
    hit = record_target(rec, file_id)
    ids = dict(rec.get("ids") or {})
    if hit is None or not ids:
        return None
    title = rec.get("title") or None
    if hit[0] == "movie":
        return {"media_type": "movie", "ids": ids, "title": title, "year": None, "season": None, "number": None}
    out_ids = {f"{k}_show": v for k, v in ids.items()}
    tmdb_episode = ((rec.get("files") or {}).get(file_id) or {}).get("tmdb_episode_id")
    if tmdb_episode:
        out_ids["tmdb_episode"] = str(tmdb_episode)
    season, episode = hit[1]
    return {"media_type": "episode", "ids": out_ids, "title": title, "year": None, "season": season, "number": episode}


def _title_lookup(adapter: Any, path: str, params: Mapping[str, Any]) -> requests.Response:
    try:
        return tofa_request(adapter, "GET", path, params=params)
    except requests.RequestException as exc:
        raise TitleUnavailable("tofa_title_unavailable") from exc


def _search_hits(adapter: Any, title: Any, tmdb: str, *, movie: bool) -> dict[str, str]:
    name = str(title or "").strip()
    if not name or not tmdb:
        return {}
    resp = _title_lookup(adapter, "/search", {"q": name, "limit": 20})
    data = safe_json(resp) if resp.status_code == 200 else None
    rows = data.get("movies") if isinstance(data, Mapping) else None
    if not isinstance(rows, list):
        raise TitleUnavailable("tofa_title_unavailable")
    return {str(r["id"]): str(r.get("library_id") or "") for r in rows if isinstance(r, Mapping) and r.get("id")
            and str(r.get("tmdb_id") or "") == tmdb and (str(r.get("media_type") or "") == "movie") == movie}


def _search_title(adapter: Any, title: Any, tmdb: str, *, movie: bool) -> str:
    hits = _search_hits(adapter, title, tmdb, movie=movie)
    return next(iter(hits)) if len(hits) == 1 else ""


def _allowed_copy(adapter: Any, item: Mapping[str, Any], tmdb: str, skip: str, allowed: set[str], *, movie: bool,
                  titles: TitleReader) -> tuple[dict[str, Any], Any] | None:
    title = item.get("title") if movie else item.get("series_title") or item.get("show_title")
    found: list[tuple[dict[str, Any], Any]] = []
    for mid, lid in _search_hits(adapter, title, tmdb, movie=movie).items():
        if mid == skip or lid not in allowed:
            continue
        rec = titles.get(mid)
        if rec is None or str(rec.get("library_id") or "") not in allowed:
            continue
        coord = None if movie else _episode_coord(rec, item, tmdb)
        if (movie and rec.get("type") == "movie") or coord is not None:
            found.append((rec, coord))
    return found[0] if len(found) == 1 else None


def _by_tmdb(adapter: Any, tmdb: str, *, movie: bool, season: int | None = None, episode: int | None = None) -> str:
    params: dict[str, Any] = {"media_type": "movie" if movie else "tv"}
    if not movie:
        if season is None or episode is None:
            return ""
        params.update(season=season, episode=episode)
    resp = _title_lookup(adapter, f"/media/by-tmdb/{quote(tmdb, safe='')}", params)
    if resp.status_code in (400, 404):
        return ""
    data = safe_json(resp) if resp.status_code == 200 else None
    if not isinstance(data, Mapping) or not str(data.get("media_id") or ""):
        raise TitleUnavailable("tofa_title_unavailable")
    return str(data["media_id"])


def _episode_coord(rec: Mapping[str, Any], item: Mapping[str, Any], show_tmdb: str = "") -> tuple[int, int] | None:
    ids = ids_of_value(item.get("ids") if isinstance(item.get("ids"), Mapping) else {})
    show_ids = ids_of_value(item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {})
    show = str(show_ids.get("tmdb") or show_tmdb or "")
    own_tmdb = as_int(ids.get("tmdb")) if show and str(ids.get("tmdb") or "") != show else None
    coords: dict[tuple[int, int], int | None] = {}
    for entry in (rec.get("files") or {}).values():
        if isinstance(entry, Mapping) and entry.get("season") is not None and entry.get("episode") is not None:
            coords[(int(entry["season"]), int(entry["episode"]))] = as_int(entry.get("tmdb_episode_id"))
    if own_tmdb:
        hits = [coord for coord, tmdb_ep in coords.items() if tmdb_ep == own_tmdb]
        if len(hits) == 1:
            return hits[0]
        if len(hits) > 1:
            return None
    s, e = as_int(item.get("season")), as_int(item.get("episode"))
    if s is None or e is None or (s, e) not in coords:
        return None
    have = coords[(s, e)]
    if own_tmdb and have and have != own_tmdb:
        return None
    return s, e


def _tmdb_for(adapter: Any, ids: Any, entity: str) -> str:
    from .._tmdb_lookup import TmdbLookupUnavailable, tmdb_id_for

    try:
        return tmdb_id_for(adapter, ids, entity)
    except TmdbLookupUnavailable as exc:
        raise TitleUnavailable("tofa_title_unavailable") from exc


def find_title(adapter: Any, item: Mapping[str, Any], *, feature: str,
               allowed: Iterable[str] | None = None) -> tuple[dict[str, Any], str, Any] | None:
    wanted = {str(v) for v in allowed or () if str(v)}
    titles = TitleReader(adapter, feature=feature)
    typ = _norm_type(item)
    failed: TitleUnavailable | None = None
    if typ == "movie":
        try:
            tmdb = _tmdb_for(adapter, item.get("ids"), "movie")
        except TitleUnavailable as exc:
            tmdb, failed = "", exc
        try:
            mid = _by_tmdb(adapter, tmdb, movie=True) if tmdb else ""
        except TitleUnavailable as exc:
            mid, failed = "", exc
        mid = mid or _search_title(adapter, item.get("title"), tmdb, movie=True)
        rec = titles.get(mid) if mid else None
        if rec is None or rec.get("type") != "movie":
            if failed:
                raise failed
            return None
        if wanted and str(rec.get("library_id") or "") not in wanted:
            other = _allowed_copy(adapter, item, tmdb, mid, wanted, movie=True, titles=titles)
            rec = other[0] if other else rec
        return rec, "movie", None
    if typ != "episode":
        return None
    tmdb = _tmdb_for(adapter, item.get("show_ids"), "tv")
    if not tmdb:
        return None
    try:
        mid = _by_tmdb(adapter, tmdb, movie=False, season=as_int(item.get("season")), episode=as_int(item.get("episode")))
    except TitleUnavailable as exc:
        mid, failed = "", exc
    rec = titles.get(mid) if mid else None
    coord = _episode_coord(rec, item, tmdb) if rec is not None else None
    if coord is None:
        found = _search_title(adapter, item.get("series_title") or item.get("show_title"), tmdb, movie=False)
        rec = titles.get(found) if found and found != mid else rec
        coord = _episode_coord(rec, item, tmdb) if rec is not None else None
    if rec is None or coord is None:
        if failed:
            raise failed
        return None
    if wanted and str(rec.get("library_id") or "") not in wanted:
        other = _allowed_copy(adapter, item, tmdb, mid, wanted, movie=False, titles=titles)
        rec, coord = other if other else (rec, coord)
    return rec, "episode", coord


def feed_changes(adapter: Any, cursor: str, *, feature: str) -> tuple[list[dict[str, Any]], str, bool]:
    rows: list[dict[str, Any]] = []
    seen = {cursor}
    while True:
        raise_if_cancelled()
        resp = tofa_request(adapter, "GET", "/users/me/state-changes", params={"cursor": cursor, "limit": FEED_PAGE})
        _raise_for(resp, feature, "/users/me/state-changes")
        data = safe_json(resp)
        if not isinstance(data, Mapping) or not isinstance(data.get("changes"), list) or not str(data.get("next_cursor") or ""):
            raise TofaSyncError(f"tofa_{feature}_invalid_feed")
        if data.get("requires_full_sync"):
            return [], "", True
        if not all(isinstance(r, Mapping) and valid_change(r) for r in data["changes"]):
            raise TofaSyncError(f"tofa_{feature}_invalid_feed")
        rows.extend(dict(r) for r in data["changes"])
        nxt = str(data["next_cursor"])
        if not data.get("has_more"):
            return rows, nxt, False
        if nxt in seen or not data["changes"]:
            raise TofaSyncError(f"tofa_{feature}_invalid_continuation")
        seen.add(nxt)
        cursor = nxt


def _snapshot(adapter: Any, name: str, *, feature: str, kind: str, full: Callable[[], tuple[dict[str, Any], str]],
              apply: Callable[[dict[str, Any], Mapping[str, Any]], None]) -> dict[str, Any]:
    if full_reads_only():
        rows, _head = full()
        _info(feature, "full_read", rows=len(rows), capture=True)
        return rows
    scope = account_scope(adapter)
    state = read_state(name, scope)
    rows = state.get("rows")
    cursor = str(state.get("cursor") or "")
    if cursor and isinstance(rows, dict):
        try:
            changes, nxt, reset = feed_changes(adapter, cursor, feature=feature)
        except (TofaSyncError, requests.RequestException) as exc:
            _warn(feature, "feed_read_failed_full_read", error=str(exc) or type(exc).__name__)
            changes, nxt, reset = [], "", True
        if not reset:
            applied = 0
            for change in changes:
                if change.get("kind") == kind:
                    apply(rows, change)
                    applied += 1
            write_state(name, scope, {"cursor": nxt, "rows": rows})
            _info(feature, "feed_applied", changes=len(changes), applied=applied, rows=len(rows))
            return rows
        _info(feature, "feed_full_read", reason="requires_full_sync")
    rows, head = full()
    write_state(name, scope, {"cursor": head, "rows": rows})
    _info(feature, "full_read", rows=len(rows))
    return rows


def _full_completed(adapter: Any, feature: str) -> tuple[dict[str, Any], str]:
    out: dict[str, Any] = {}
    head = ""
    after: str | None = None
    seen: set[str] = set()
    while True:
        raise_if_cancelled()
        query: dict[str, Any] = {"limit": PAGE_LIMIT, "completed_only": "true"}
        if after:
            query["after"] = after
        resp = tofa_request(adapter, "GET", "/users/me/watch-state", params=query)
        _raise_for(resp, feature, "/users/me/watch-state")
        data = safe_json(resp)
        if not isinstance(data, Mapping) or not isinstance(data.get("items"), list) or not all(isinstance(r, Mapping) for r in data["items"]):
            raise TofaSyncError(f"tofa_{feature}_invalid_response")
        head = head or str(data.get("changes_cursor") or "")
        if not all(valid_state_row(r) for r in data["items"]):
            raise TofaSyncError(f"tofa_{feature}_invalid_response")
        for row in data["items"]:
            if row["completed"]:
                out[str(row["media_file_id"])] = {"completed": True, "completed_at": iso_z(row.get("completed_at"))}
        nxt = str(data.get("next_after") or "")
        if not nxt:
            if not head:
                raise TofaSyncError(f"tofa_{feature}_missing_cursor")
            return out, head
        if nxt in seen or not data["items"]:
            raise TofaSyncError(f"tofa_{feature}_invalid_continuation")
        seen.add(nxt)
        after = nxt


def _apply_watched(rows: dict[str, Any], change: Mapping[str, Any]) -> None:
    fid = str(change.get("media_file_id") or "")
    if not fid:
        return
    if change.get("completed") is True:
        rows[fid] = {"completed": True, "completed_at": iso_z(change.get("completed_at"))}
    elif change.get("completed") is False:
        rows.pop(fid, None)


def completed_state(adapter: Any, *, feature: str) -> dict[str, Any]:
    return _snapshot(adapter, "feed_watched", feature=feature, kind="watched",
                     full=lambda: _full_completed(adapter, feature), apply=_apply_watched)


def watchlist_key(media_type: Any, tmdb: Any) -> str:
    return f"{'movie' if str(media_type or '').lower() == 'movie' else 'tv'}:{as_int(tmdb) or ''}"


def _apply_watchlist(rows: dict[str, Any], change: Mapping[str, Any]) -> None:
    tmdb = as_int(change.get("tmdb_id"))
    if not tmdb:
        return
    key = watchlist_key(change.get("media_type"), tmdb)
    if not change.get("on_watchlist"):
        rows.pop(key, None)
        return
    row = dict(rows.get(key) or {})
    row.update({"media_type": "movie" if key.startswith("movie:") else "tv", "tmdb_id": tmdb})
    for field in ("added_at", "media_id"):
        if change.get(field):
            row[field] = change[field]
    rows[key] = row


def watchlist_state(adapter: Any, *, feature: str, full: Callable[[], tuple[dict[str, Any], str]]) -> dict[str, Any]:
    return _snapshot(adapter, "feed_watchlist", feature=feature, kind="watchlist", full=full, apply=_apply_watchlist)


def feed_head(adapter: Any, *, feature: str) -> str:
    resp = tofa_request(adapter, "GET", "/users/me/watch-state", params={"completed_only": "true", "limit": 1})
    _raise_for(resp, feature, "/users/me/watch-state")
    data = safe_json(resp)
    head = str(data.get("changes_cursor") or "") if isinstance(data, Mapping) else ""
    if not head:
        raise TofaSyncError(f"tofa_{feature}_missing_cursor")
    return head


def chunks(rows: list[Any], size: int = WRITE_BATCH) -> list[list[Any]]:
    return [rows[i:i + size] for i in range(0, len(rows), max(1, size))]


def unresolved_entry(key: str, status: str, item: Mapping[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"key": key, "status": status}
    if item is not None:
        out["item"] = id_minimal(item)
    return out


def _preferences(adapter: Any) -> dict[str, Any]:
    resp = tofa_request(adapter, "GET", "/users/me")
    _raise_for(resp, "watched_rule", "/users/me")
    data = safe_json(resp)
    prefs = data.get("preferences") if isinstance(data, Mapping) else None
    if not isinstance(prefs, Mapping):
        raise TofaSyncError("tofa_watched_rule_invalid_response")
    return dict(prefs)


def watched_rule(adapter: Any) -> dict[str, Any]:
    resp = tofa_request(adapter, "GET", "/system/info")
    _raise_for(resp, "watched_rule", "/system/info")
    info = safe_json(resp)
    raw_default = info.get("watched_rule") if isinstance(info, Mapping) else None
    default: Mapping[str, Any] = raw_default if isinstance(raw_default, Mapping) else {}
    playback = _preferences(adapter).get("playback")
    raw_own = playback.get("watched_rule") if isinstance(playback, Mapping) else None
    own: Mapping[str, Any] = raw_own if isinstance(raw_own, Mapping) else {}
    custom = bool(own.get("custom"))
    rule = own if custom else default
    return {
        "percent": as_int(rule.get("percent")) or as_int(default.get("percent")) or 90,
        "credits": bool(rule.get("credits", default.get("credits", True))),
        "earlier_episodes": bool(rule.get("earlier_episodes", default.get("earlier_episodes", True))),
        "custom": custom,
        "default_percent": as_int(default.get("percent")) or 90,
        "choices": list(WATCHED_RULE_CHOICES),
    }


def watched_percent(adapter: Any) -> int:
    return watched_rule_percent(adapter) or min(WATCHED_RULE_CHOICES)


def watched_rule_percent(adapter: Any) -> int | None:
    run = log_run_id.get() or ""
    key = account_scope(adapter)
    with _SHARED_LOCK:
        hit = _RULES.get(key)
    if run and hit and hit[0] == run:
        return hit[1]
    try:
        percent = int(watched_rule(adapter)["percent"])
    except (TofaSyncError, requests.RequestException, KeyError, TypeError, ValueError) as exc:
        _dbg("watched_rule", "watched_rule_unavailable", error=str(exc) or type(exc).__name__)
        return None
    with _SHARED_LOCK:
        _RULES[key] = (run, percent)
    return percent


def below_watched_rule(adapter: Any, position_ms: int, duration_ms: int | None) -> int:
    if not duration_ms or duration_ms <= 0 or position_ms * 100 < duration_ms * min(WATCHED_RULE_CHOICES):
        return position_ms
    return min(position_ms, duration_ms * (watched_percent(adapter) - 1) // 100)


def set_watched_rule(adapter: Any, percent: Any) -> dict[str, Any]:
    value = as_int(percent)
    if value not in WATCHED_RULE_CHOICES:
        raise TofaSyncError("tofa_watched_rule_invalid_percent")
    current = watched_rule(adapter)
    playback = dict(_preferences(adapter).get("playback") or {})
    playback["watched_rule"] = {"custom": True, "percent": value, "credits": current["credits"], "earlier_episodes": current["earlier_episodes"]}
    resp = tofa_request(adapter, "PUT", "/users/me/preferences", json_body={"preferences": {"playback": playback}})
    _raise_for(resp, "watched_rule", "/users/me/preferences")
    after = watched_rule(adapter)
    if after["percent"] != value or not after["custom"]:
        raise TofaSyncError("tofa_watched_rule_not_saved")
    _info("watched_rule", "watched_rule_set", percent=value)
    return after
