# services/view_cache.py
# CrossWatch - Persistent page snapshots and bounded background refresh
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import ContextVar
from functools import partial
from pathlib import Path
from typing import Any, Callable

from fastapi.responses import JSONResponse

STRICT_READ = ContextVar("view_cache_strict_read", default=False)
_LOG = logging.getLogger("crosswatch.views")
_WATCH_RETENTION = 7 * 24 * 60 * 60
_RECHECK = 300
_QUICK_CHECK = 0.05
_WATCH_INTERVAL = 30
_WATCH_QUIET = 60
_WATCH_FAILURE_PAUSE = 600
_MAX_WATCHED = 16
_MAX_BODY = 2 * 1024 * 1024
_MAX_ENTRIES = 64
_MAX_FILES = 500
_MAX_DISK = 50 * 1024 * 1024
_MAX_PENDING = 32
_MAX_MEMORY = 32 * 1024 * 1024
_MAX_DROPS = 64
_SIGN_IN_KEYS = frozenset({"session", "sessions", "last_login_at"})
_CONFIG_FILE_LOCK = threading.Lock()
_CONFIG_FILE_DIGEST: dict[str, Any] = {}
_INDEX_CONFIG_DIGEST: dict[str, Any] = {}
_INDEX_CONFIG_SKIP = frozenset({"scheduling", "ui", "runtime", "assistant"})


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def _settled_sign_in(auth: dict[str, Any]) -> dict[str, Any]:
    settled = {key: item for key, item in auth.items() if key not in _SIGN_IN_KEYS}
    if isinstance(settled.get("api_tokens"), list):
        settled["api_tokens"] = [{key: item for key, item in row.items() if key != "last_used_at"} if isinstance(row, dict) else row
                                 for row in settled["api_tokens"]]
    return settled


def config_digest(cfg: Any) -> str:
    from cw_platform.config_base import without_rotating_auth

    settled = without_rotating_auth(cfg)
    if isinstance(cfg, dict) and isinstance(cfg.get("app_auth"), dict):
        settled["app_auth"] = _settled_sign_in(cfg["app_auth"])
    return digest(settled)


def index_config_digest(cfg: Any) -> str:
    from cw_platform.config_base import without_rotating_auth

    settled = without_rotating_auth(cfg)
    if not isinstance(settled, dict):
        return digest(settled)
    from cw_platform.provider_instances import list_user_profiles

    profiles = sorted((str(row.get("id") or ""), digest(row.get("instances") or {})) for row in list_user_profiles(settled))
    settled = {key: value for key, value in settled.items() if key not in _INDEX_CONFIG_SKIP and key != "user_profiles"}
    settled["user_profiles"] = profiles
    return digest(settled)


def index_config_file_digest(base: Any) -> str:
    from cw_platform.config_base import CONFIG, load_config

    path = Path(base) / "config.json"
    try:
        stat = path.stat()
    except OSError:
        return ""
    stamp = (str(path), stat.st_mtime_ns, stat.st_size)
    with _CONFIG_FILE_LOCK:
        if _INDEX_CONFIG_DIGEST.get("stamp") == stamp:
            return _INDEX_CONFIG_DIGEST["value"]
    try:
        if path.resolve() != (Path(CONFIG) / "config.json").resolve():
            return digest(stamp)
        value = index_config_digest(load_config() or {})
    except Exception:
        return digest(stamp)
    with _CONFIG_FILE_LOCK:
        _INDEX_CONFIG_DIGEST.update(stamp=stamp, value=value)
    return value


def config_file_digest(base: Any) -> str:
    from cw_platform.config_base import CONFIG, load_config

    path = Path(base) / "config.json"
    try:
        stat = path.stat()
    except OSError:
        return ""
    stamp = (str(path), stat.st_mtime_ns, stat.st_size)
    with _CONFIG_FILE_LOCK:
        if _CONFIG_FILE_DIGEST.get("stamp") == stamp:
            return _CONFIG_FILE_DIGEST["value"]
    try:
        if path.resolve() != (Path(CONFIG) / "config.json").resolve():
            return digest(stamp)
        value = config_digest(load_config() or {})
    except Exception:
        return digest(stamp)
    with _CONFIG_FILE_LOCK:
        _CONFIG_FILE_DIGEST.update(stamp=stamp, value=value)
    return value


def _view_name(query: Any) -> str:
    return str(query[0]) if isinstance(query, (tuple, list)) and query else ""


def _view_arguments(query: Any) -> dict[str, Any]:
    return dict(query[1]) if isinstance(query, (tuple, list)) and len(query) > 1 and isinstance(query[1], dict) else {}


def _selected(view: Any, arguments: Any, views: frozenset[str], match: Callable[[dict[str, Any]], bool] | None) -> bool:
    if view not in views:
        return False
    try:
        return match is None or bool(match(arguments if isinstance(arguments, dict) else {}))
    except Exception:
        return True


class ViewSuperseded(Exception):
    pass


class ViewCache:
    def __init__(self, *, workers: int = 1) -> None:
        self.workers = workers
        self.lock = threading.RLock()
        self.publication = threading.Lock()
        self.entries: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.pending: dict[str, int] = {}
        self.queue: dict[str, dict[str, Any]] = {}
        self.building: set[str] = set()
        self.failures: dict[str, float] = {}
        self.epochs: OrderedDict[str, int] = OrderedDict()
        self.running: dict[str, Any] = {}
        self.drops: list[tuple[float, frozenset[str], Callable[[dict[str, Any]], bool] | None]] = []
        self.generation = 0
        self.invalidated_at = 0.0
        self.pool: ThreadPoolExecutor | None = None
        self.stopped = False
        self.directories: set[Path] = set()
        self.watched: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.watcher: threading.Thread | None = None
        self.halt = threading.Event()

    def _trim(self) -> None:
        size = sum(entry.get("bytes", len(entry["body"]) * 2) for entry in self.entries.values())
        while len(self.entries) > _MAX_ENTRIES or size > _MAX_MEMORY:
            _, old = self.entries.popitem(last=False)
            size -= old.get("bytes", len(old["body"]) * 2)

    def _submit(self, key: str, call: Callable[[], None], *, foreground: bool) -> Future:
        done: Future = Future()
        self.queue[key] = {"call": call, "done": done, "foreground": foreground, "wanted": time.time()}
        if self.pool is None:
            self.pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="view-refresh")
        self.pool.submit(self._run_next)
        return done

    def _run_next(self) -> None:
        with self.lock:
            if not self.queue:
                return
            key = max(self.queue, key=lambda name: (self.queue[name]["foreground"], self.queue[name]["wanted"]))
            job = self.queue.pop(key)
        try:
            job["call"]()
        finally:
            if not job["done"].done():
                job["done"].set_result(None)

    def get(self, base: Path, scope: Any, query: Any, revision: Callable[[], Any], build: Callable[[], Any], *, retry: bool = False,
            max_age: float | None = None, reload: Callable[[], Any] | None = None, watch: bool = False, known: str = "",
            settling: Callable[[Any], bool] | None = None) -> JSONResponse:
        key = digest((str(Path(base).resolve()), scope, query))
        max_age = max_age or _RECHECK
        directory = Path(base) / ".cw_cache" / "views"
        path = directory / f"{key}.json"
        now = time.time()
        with self.lock:
            self.directories.add(directory)
            entry = self.entries.get(key)
            if entry is None:
                try:
                    if path.stat().st_size <= 3 * _MAX_BODY:
                        saved = json.loads(path.read_text("utf-8"))
                        if saved.get("schema") == 1 and self.invalidated_at < saved["generated"] and isinstance(saved.get("body"), str) and not self._dropped(query, saved["generated"]):
                            payload = json.loads(saved["body"])
                            if isinstance(payload, dict) and payload.get("ok") is not False and digest(payload) == saved.get("version") and isinstance(saved.get("revision"), str):
                                entry = {**saved, "checked": 0.0, "restored": True}
                                self.entries[key] = entry
                except (OSError, ValueError, KeyError, TypeError):
                    pass
            if entry is not None and "arguments" not in entry:
                entry.update(view=_view_name(query), arguments=_view_arguments(query))
            if retry:
                self.failures.pop(key, None)
                if entry:
                    entry["checked"] = 0.0
                    entry["stale"] = True
            failed = self.failures.get(key, 0) > now - 30
            needs_check = entry is None or now - entry.get("checked", 0) >= 5
            check = None
            if needs_check and key not in self.pending and not failed and not self.stopped and len(self.pending) < _MAX_PENDING:
                self.pending[key] = self.generation
                check = self._submit(key, partial(self._refresh, key, path, revision, build, self.generation, max_age, query, reload, settling), foreground=True)
            elif key in self.queue:
                self.queue[key]["foreground"] = True
                self.queue[key]["wanted"] = now
            pending = key in self.pending or (needs_check and not failed and not self.stopped)
        if check is not None and entry is not None:
            try:
                check.result(timeout=_QUICK_CHECK)
            except Exception:
                pass
        with self.lock:
            if check is not None and entry is not None and check.done() and key not in self.pending and self.entries.get(key) is entry:
                failed = self.failures.get(key, 0) > time.time() - 30
                pending = False
            if watch and reload is not None and not self.stopped:
                self._watch(key, query, path, revision, build, max_age, reload, settling)
            if entry and key in self.entries:
                self.entries.move_to_end(key)
            self._trim()
            if entry and known and known == entry["version"]:
                payload: dict[str, Any] = {"ok": True, "not_modified": True}
            else:
                payload = json.loads(entry["body"]) if entry else {"ok": True}
            payload["_view"] = {
                "ready": entry is not None,
                "refreshing": pending or bool(entry and entry.get("settling")),
                "building": key in self.pending and (entry is None or key in self.building or bool(entry.get("restored"))),
                "version": entry["version"] if entry else "",
                "revision": entry["revision"] if entry else "",
                "updated_at": entry["generated"] if entry else None,
                "checked_at": (entry.get("checked") or entry["generated"]) if entry else None,
                "error": "refresh_failed" if failed else None,
                "retry_after": 30 if failed else 2,
            }
        return JSONResponse(payload, headers={"Cache-Control": "no-store"})

    def _reloaded(self, key: str, query: Any, reload: Callable[[], Any] | None) -> Any:
        if reload is None:
            return None
        token = STRICT_READ.set(False)
        try:
            fresh = reload()
        finally:
            STRICT_READ.reset(token)
        if fresh is None or digest((str(Path(fresh[0]).resolve()), fresh[1], query)) != key:
            return None
        return fresh

    def _refresh(self, key: str, path: Path, revision: Callable[[], Any], build: Callable[[], Any], generation: int, max_age: float = _RECHECK,
                 query: Any = None, reload: Callable[[], Any] | None = None, settling: Callable[[Any], bool] | None = None) -> None:
        token = STRICT_READ.set(True)
        try:
            with self.lock:
                if generation != self.generation or self.stopped:
                    return
                epoch = self.epochs.get(key, 0)
                self.running[key] = query
            try:
                raw = revision()
            except ViewSuperseded:
                fresh = self._reloaded(key, query, reload)
                if fresh is None:
                    raise
                revision = fresh[2]
                raw = revision()
                with self.lock:
                    if key in self.watched:
                        self.watched[key]["revision"] = revision
            before = digest(raw)
            with self.lock:
                previous = self.entries.get(key)
            limit = _RECHECK if previous and previous.get("stale") else max_age
            if previous and previous["revision"] == before and time.time() - previous["generated"] < limit:
                with self.lock:
                    if generation == self.generation and self.entries.get(key) is previous:
                        previous["checked"] = time.time()
                        previous.pop("stale", None)
                        previous.pop("restored", None)
                return
            with self.lock:
                self.building.add(key)
            result = build()
            if isinstance(result, JSONResponse):
                if result.status_code >= 400:
                    raise RuntimeError("view_response_failed")
                result = json.loads(bytes(result.body))
            if not isinstance(result, dict) or result.get("ok") is False or result.get("not_modified"):
                raise RuntimeError("view_build_failed")
            body = json.dumps(result, separators=(",", ":"), ensure_ascii=False)
            if len(body.encode()) > _MAX_BODY:
                raise RuntimeError("view_snapshot_too_large")
            try:
                current = digest(revision()) == before
            except ViewSuperseded:
                fresh = self._reloaded(key, query, reload)
                if fresh is None:
                    raise
                current = False
                with self.lock:
                    if key in self.watched:
                        self.watched[key]["revision"] = fresh[2]
            entry = {"schema": 1, "revision": before, "body": body, "bytes": len(body.encode()), "version": digest(result), "generated": time.time(),
                     "checked": time.time() if current else 0.0, "view": _view_name(query), "arguments": _view_arguments(query)}
            if settling is not None and settling(raw):
                entry["settling"] = True
            with self.lock:
                if generation != self.generation or self.stopped or self.epochs.get(key, 0) != epoch:
                    return
                self.entries[key] = entry
                self.entries.move_to_end(key)
                self.failures.pop(key, None)
                self._trim()
            with self.publication:
                with self.lock:
                    publish = generation == self.generation and not self.stopped and self.epochs.get(key, 0) == epoch
                if publish:
                    self._persist(path, entry)
        except ViewSuperseded:
            with self.lock:
                if generation == self.generation and key in self.entries:
                    self.entries[key]["checked"] = 0.0
        except Exception:
            with self.lock:
                if generation == self.generation:
                    self.failures[key] = time.time()
                    while len(self.failures) > _MAX_ENTRIES:
                        self.failures.pop(next(iter(self.failures)))
            _LOG.warning("Page refresh failed", exc_info=True)
        finally:
            STRICT_READ.reset(token)
            with self.lock:
                self.building.discard(key)
                self.running.pop(key, None)
                if self.pending.get(key) == generation:
                    self.pending.pop(key, None)

    def mark_stale(self) -> None:
        with self.lock:
            for entry in self.entries.values():
                entry["checked"] = 0.0
                entry["stale"] = True
            self.failures.clear()

    def _dropped(self, query: Any, generated: Any) -> bool:
        view, arguments = _view_name(query), _view_arguments(query)
        try:
            stamp = float(generated)
        except (TypeError, ValueError):
            return True
        return any(stamp <= at and _selected(view, arguments, views, match) for at, views, match in self.drops)

    def drop(self, views: Any, match: Callable[[dict[str, Any]], bool] | None = None) -> None:
        wanted = frozenset(views)
        with self.publication:
            with self.lock:
                self.drops.append((time.time(), wanted, match))
                del self.drops[:-_MAX_DROPS]
                keys = {key for key, entry in self.entries.items() if _selected(entry.get("view"), entry.get("arguments"), wanted, match)}
                keys |= {key for key, item in self.watched.items() if _selected(_view_name(item.get("query")), _view_arguments(item.get("query")), wanted, match)}
                keys |= {key for key, query in self.running.items() if _selected(_view_name(query), _view_arguments(query), wanted, match)}
                for key in keys:
                    self.entries.pop(key, None)
                    self.failures.pop(key, None)
                    self.epochs[key] = self.epochs.pop(key, 0) + 1
                while len(self.epochs) > _MAX_FILES:
                    self.epochs.popitem(last=False)
                directories = tuple(self.directories)
            for key in keys:
                for directory in directories:
                    try:
                        (directory / f"{key}.json").unlink(missing_ok=True)
                    except OSError:
                        _LOG.warning("Could not drop page snapshot", exc_info=True)

    def invalidate(self, base: Path | None = None) -> None:
        with self.publication:
            with self.lock:
                if base is not None:
                    self.directories.add(Path(base) / ".cw_cache" / "views")
                self.generation += 1
                self.invalidated_at = time.time()
                self.entries.clear()
                self.failures.clear()
                self.watched.clear()
                self.building.clear()
                directories = tuple(self.directories)
            for directory in directories:
                for path in directory.glob("*.json"):
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        _LOG.warning("Could not invalidate page snapshot", exc_info=True)

    def _persist(self, path: Path, entry: dict[str, Any]) -> None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps(entry, ensure_ascii=False), "utf-8")
            temporary.replace(path)
            files = []
            for candidate in path.parent.glob("*.json"):
                try:
                    stat = candidate.stat()
                except OSError:
                    continue
                files.append((stat.st_mtime, stat.st_size, candidate))
            files.sort(key=lambda row: row[0], reverse=True)
            total = 0
            for index, (_, size, candidate) in enumerate(files):
                total += size
                if index >= _MAX_FILES or (index and total > _MAX_DISK):
                    candidate.unlink(missing_ok=True)
        except OSError:
            _LOG.warning("Could not persist page snapshot", exc_info=True)

    def _watch(self, key: str, query: Any, path: Path, revision: Callable[[], Any], build: Callable[[], Any], max_age: float, reload: Callable[[], Any],
               settling: Callable[[Any], bool] | None = None) -> None:
        item = self.watched.get(key) or {"observed": None, "changed": 0.0}
        item.update(query=query, path=path, revision=revision, build=build, max_age=max_age, reload=reload, settling=settling, seen=time.time())
        self.watched[key] = item
        self.watched.move_to_end(key)
        while len(self.watched) > _MAX_WATCHED:
            self.watched.popitem(last=False)
        if self.watcher is None or not self.watcher.is_alive():
            self.halt.clear()
            self.watcher = threading.Thread(target=self._watch_loop, name="view-watch", daemon=True)
            self.watcher.start()

    def _watch_loop(self) -> None:
        while not self.halt.wait(_WATCH_INTERVAL):
            with self.lock:
                if self.stopped or self.watcher is not threading.current_thread():
                    return
                now = time.time()
                for key in [key for key, item in self.watched.items() if now - item["seen"] >= _WATCH_RETENTION]:
                    self.watched.pop(key, None)
                if not self.watched:
                    self.watcher = None
                    return
                items = list(self.watched.items())
            for key, item in items:
                if self.halt.is_set():
                    return
                try:
                    self._check_watched(key, item)
                except Exception:
                    _LOG.debug("Page watch check failed", exc_info=True)

    def _check_watched(self, key: str, item: dict[str, Any]) -> None:
        token = STRICT_READ.set(True)
        try:
            current = digest(item["revision"]())
        except ViewSuperseded:
            current = None
        finally:
            STRICT_READ.reset(token)
        if current is None:
            self._revalidate(key, item)
            return
        saved = None if key in self.entries else self._saved_revision(item)
        now = time.time()
        with self.lock:
            entry = self.entries.get(key)
            stored = entry["revision"] if entry is not None else saved
            if stored == current:
                item["observed"] = current
                return
            if item["observed"] != current:
                item["observed"] = current
                item["changed"] = now
                return
            if now - item["changed"] < _WATCH_QUIET or key in self.pending or self.stopped or len(self.pending) >= _MAX_PENDING:
                return
            if self.failures.get(key, 0) > now - _WATCH_FAILURE_PAUSE or key not in self.watched:
                return
        if not self._revalidate(key, item):
            return
        with self.lock:
            if key in self.pending or self.stopped or key not in self.watched:
                return
            self.pending[key] = self.generation
            self.building.add(key)
            self._submit(key, partial(self._refresh, key, item["path"], item["revision"], item["build"], self.generation, item["max_age"], item["query"], item["reload"], item.get("settling")), foreground=False)

    def _revalidate(self, key: str, item: dict[str, Any]) -> bool:
        fresh = self._reloaded(key, item["query"], item["reload"])
        with self.lock:
            if fresh is None:
                self.watched.pop(key, None)
                return False
            item["revision"] = fresh[2]
            return True

    def _saved_revision(self, item: dict[str, Any]) -> str | None:
        path = item["path"]
        try:
            stat = path.stat()
        except OSError:
            return None
        stamp = (stat.st_mtime_ns, stat.st_size)
        cached = item.get("saved")
        if not cached or cached[0] != stamp:
            revision, generated = None, 0.0
            if stat.st_size <= 3 * _MAX_BODY:
                try:
                    saved = json.loads(path.read_text("utf-8"))
                except (OSError, ValueError):
                    saved = None
                if isinstance(saved, dict) and saved.get("schema") == 1 and isinstance(saved.get("revision"), str) and isinstance(saved.get("generated"), (int, float)):
                    revision, generated = saved["revision"], float(saved["generated"])
            cached = item["saved"] = (stamp, revision, generated)
        _, revision, generated = cached
        if revision is None or generated <= self.invalidated_at:
            return None
        return revision

    def stop(self) -> None:
        with self.lock:
            self.stopped = True
            self.generation += 1
            self.pending.clear()
            for job in self.queue.values():
                job["done"].cancel()
            self.queue.clear()
            self.building.clear()
            pool, self.pool = self.pool, None
            self.halt.set()
            self.watcher = None
        if pool:
            pool.shutdown(wait=False, cancel_futures=True)

    def start(self) -> None:
        with self.lock:
            self.stopped = False
            self.halt.clear()


CACHE = ViewCache()
AIRING_CACHE = ViewCache(workers=2)
CACHES = (CACHE, AIRING_CACHE)
