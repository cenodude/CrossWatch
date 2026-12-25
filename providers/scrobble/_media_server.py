# providers/scrobble/_media_server.py
# CrossWatch - Media Server Scrobble Delivery
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from typing import Any

from cw_platform.event_archive.scrobble_recorder import record_watch
from cw_platform.provider_instances import normalize_instance_id
from providers.scrobble._auto_remove_watchlist import remove_across_providers_by_ids
from providers.scrobble._episode_ids import PUBLIC_IDS, episode_ids
from providers.scrobble._watched_gate import resolve_stop_action
from providers.scrobble.routes import same_scrobble_endpoint, scrobble_sink_config
from providers.scrobble.scrobble import ScrobbleEvent, _log
from services.activity import record_scrobble_event
from providers.scrobble.routes import progress_step

CACHE_TTL = 900
CACHE_MAX = 1024


def event_item(event: ScrobbleEvent) -> dict[str, Any]:
    ids = {key: str(event.ids[key]) for key in PUBLIC_IDS if event.ids.get(key)}
    show_ids = {key: str(event.ids[f"{key}_show"]) for key in PUBLIC_IDS if event.ids.get(f"{key}_show")}
    if event.media_type == "episode":
        return {"type": "episode", "ids": episode_ids(event.ids, show_ids), "show_ids": show_ids,
                "series_title": event.title, "season": event.season, "episode": event.number}
    return {"type": "movie", "ids": ids, "title": event.title, "year": event.year}


def ids_match(wanted: dict, actual: dict, *, movie: bool = False) -> bool:
    common = set(wanted) & set(actual) & set(PUBLIC_IDS)
    if movie and common & {"tmdb", "imdb"}:
        common.discard("tvdb")
    return bool(common) and all(str(wanted[key]) == str(actual[key]) for key in common)


def identical_copies(wanted: dict, copies: list[dict], *, movie: bool = False) -> bool:
    if len(copies) < 2 or not all(ids_match(wanted, own, movie=movie) for own in copies):
        return False
    return all(str(a[key]) == str(b[key])
               for i, a in enumerate(copies) for b in copies[i + 1:]
               for key in set(a) & set(b) & set(PUBLIC_IDS))


def route_destination(cfg: dict[str, Any]) -> dict[str, Any]:
    scrobble = cfg.get("scrobble") if isinstance(cfg, dict) else None
    watch = scrobble.get("watch") if isinstance(scrobble, dict) else None
    options = watch.get("route_options") if isinstance(watch, dict) else None
    found = options.get("destination") if isinstance(options, dict) else None
    destination: dict[str, Any] = found if isinstance(found, dict) else {}
    raw = destination.get("libraries")
    libraries = sorted({str(value).strip() for value in raw if str(value).strip()}) if isinstance(raw, list) else []
    return {"libraries": libraries, "all_copies": destination.get("update_all_copies") is not False}


def _positive_int(value: Any) -> int | None:
    try:
        number = int(float(value))
    except (TypeError, ValueError, OverflowError):
        return None
    return number if number > 0 else None


def source_duration_ms(event: ScrobbleEvent) -> int | None:
    known = _positive_int(event.duration_ms)
    if known:
        return known
    raw: Mapping[str, Any] = event.raw if isinstance(event.raw, Mapping) else {}
    metadata = raw.get("Metadata")
    if isinstance(metadata, Mapping) and _positive_int(metadata.get("duration")):
        return _positive_int(metadata.get("duration"))
    for block in (raw, *(raw.get(name) for name in ("Item", "NowPlayingItem", "PlaybackInfo", "Session"))):
        if isinstance(block, Mapping) and _positive_int(block.get("RunTimeTicks")):
            return _positive_int(int(float(block["RunTimeTicks"])) // 10_000)
    return _positive_int(raw.get("DurationMs"))


def _played_at(event: ScrobbleEvent) -> int:
    now = int(time.time())
    raw = event.raw if isinstance(event.raw, dict) else {}
    value = raw.get("_cw_watched_at")
    if isinstance(value, int) and not isinstance(value, bool) and 0 < value <= now:
        return value
    return now


def combine_results(results: list[dict[str, Any]]) -> dict[str, Any]:
    written = [result for result in results if result.get("ok") and not result.get("skipped")]
    combined = dict(written[0] if written else results[0])
    if len(results) > 1:
        combined["copies"] = len(results)
    return combined


def auto_remove(event: ScrobbleEvent, cfg: dict[str, Any], provider: str, instance: str) -> None:
    sc = cfg.get("scrobble") or {}
    mode = str(((sc.get("watch") or {}).get("route_options") or {}).get("auto_remove_watchlist") or "inherit").lower()
    if mode == "off" or (mode != "on" and not sc.get("delete_plex")):
        return
    types = sc.get("delete_plex_types") or []
    types = [types] if isinstance(types, str) else types
    if event.media_type not in {str(t).lower().rstrip("s") for t in types}:
        return
    ids = event_item(event).get("ids") or {}
    if ids:
        remove_across_providers_by_ids(ids, event.media_type, scope=f"{provider}:{instance}")


class DeliveryError(RuntimeError):
    pass


class MediaServerSink:
    name = ""
    remember_misses = True

    def __init__(self, cfg_provider: Callable[[], dict[str, Any]] | None = None, instance_id: str | None = None) -> None:
        self._cfg_provider = cfg_provider
        self._instance_id = normalize_instance_id(instance_id)
        self._lock = threading.RLock()
        self._adapter: Any = None
        self._identity = ""
        self._connected_at = 0.0
        self._resolved: OrderedDict[str, tuple[float, list[str]]] = OrderedDict()
        self._sent: OrderedDict[str, tuple[float, str, float]] = OrderedDict()
        self._catalogs: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._misses: OrderedDict[str, tuple[float, str]] = OrderedDict()

    def _new_adapter(self, cfg: dict[str, Any]) -> Any:
        raise NotImplementedError

    def _deliver(self, adapter: Any, item: dict[str, Any], complete: bool, progress: float, destination: dict[str, Any], played_at: int) -> dict[str, Any]:
        raise NotImplementedError

    def _delivery_item(self, event: ScrobbleEvent, item: dict[str, Any]) -> dict[str, Any]:
        return item

    def _delivery_context(self, adapter: Any) -> Any:
        return None

    def _connect(self, cfg: dict[str, Any]) -> Any:
        identity = hashlib.sha256(json.dumps(cfg.get(self.name) or {}, sort_keys=True, default=str).encode()).hexdigest()
        if self._adapter is None or identity != self._identity or time.monotonic() - self._connected_at >= CACHE_TTL:
            old_adapter = self._adapter
            self._adapter = None
            if old_adapter is not None:
                try:
                    session = getattr(getattr(old_adapter, "client", None), "session", None)
                    if session is not None:
                        session.close()
                except Exception:
                    pass
            self._resolved.clear()
            if identity != self._identity:
                self._sent.clear()
                self._misses.clear()
                self._catalogs.clear()
            self._adapter = self._new_adapter(cfg)
            self._adapter.instance_id = self._instance_id
            self._identity = identity
            self._connected_at = time.monotonic()
        return self._adapter

    def _catalog(self, scope: Any, load: Callable) -> Any:
        key = json.dumps(scope, sort_keys=True)
        cached = self._catalogs.get(key)
        if cached and time.monotonic() - cached[0] < 21600:
            self._catalogs.move_to_end(key)
            return cached[1]
        rows = load()
        self._catalogs[key] = (time.monotonic(), rows)
        if len(self._catalogs) > 8:
            self._catalogs.popitem(last=False)
        return rows

    def _cached_targets(self, item: dict, scope: Any, *, fetch: Callable, matches: Callable, resolve: Callable, key_of: Callable) -> list[Any]:
        key = json.dumps([item, scope], sort_keys=True)
        now = time.monotonic()
        miss = self._misses.get(key)
        if miss and now - miss[0] < 300:
            self._misses.move_to_end(key)
            raise DeliveryError(miss[1])
        self._misses.pop(key, None)
        cached = self._resolved.get(key)
        if cached and now - cached[0] < CACHE_TTL:
            try:
                rows = [fetch(target) for target in cached[1]]
                if rows and all(matches(row) for row in rows):
                    return rows
            except Exception:
                pass
            self._resolved.pop(key, None)
        try:
            rows = resolve()
        except DeliveryError as exc:
            if self.remember_misses and (str(exc).startswith("unmatched_in_") or str(exc) == "ambiguous_ids"):
                self._misses[key] = (now, str(exc))
                if len(self._misses) > CACHE_MAX:
                    self._misses.popitem(last=False)
            raise
        self._resolved[key] = (now, [str(key_of(row)) for row in rows])
        if len(self._resolved) > CACHE_MAX:
            self._resolved.popitem(last=False)
        return rows

    def send(self, event: ScrobbleEvent, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
        cfg = cfg if isinstance(cfg, dict) else (self._cfg_provider() if self._cfg_provider else {})
        watch = ((cfg.get("scrobble") or {}).get("watch") or {})
        source = str(watch.get("route_provider") or "").lower()
        source_instance = normalize_instance_id(watch.get("route_provider_instance"))
        if same_scrobble_endpoint(source, source_instance, self.name, self._instance_id):
            return {"ok": False, "skipped": True, "error": "same_source_destination"}
        try:
            progress = float(event.progress)
            if event.action not in {"start", "pause", "stop"} or event.media_type not in {"movie", "episode"} or not math.isfinite(progress):
                raise ValueError
        except (ValueError, TypeError):
            return {"ok": False, "skipped": True, "error": "invalid_event"}
        from providers.webhooks.config import sink_configured
        if not sink_configured(cfg, self.name, self._instance_id):
            return {"ok": False, "skipped": True, "error": "not_configured"}
        item = event_item(event)
        if not item.get("ids") and not item.get("show_ids"):
            return {"ok": True, "skipped": True, "reason": "missing_external_ids", "retryable": False}
        view = scrobble_sink_config(cfg, self.name, self._instance_id)
        policy = ((watch.get("route_options") or {}).get("scrobble") or {})
        defaults = ((cfg.get("scrobble") or {}).get("trakt") or {})
        threshold = float(policy.get("watched_at", defaults.get("watched_at", 90)))
        step = progress_step(policy.get("progress_step", defaults.get("progress_step", 25)))
        progress = max(0.0, min(100.0, progress))
        action = resolve_stop_action(progress, threshold) if event.action == "stop" else event.action
        complete = action == "stop"
        session = json.dumps([source, source_instance, event.server_uuid, event.account, event.session_key, item], sort_keys=True)
        record = {"source_provider": source, "source_instance": source_instance,
                  "destination_provider": self.name, "destination_instance": self._instance_id,
                  "action": action, "progress": progress}
        with self._lock:
            try:
                adapter = self._connect(view)
                session = json.dumps([session, self._delivery_context(adapter)])
                now = time.monotonic()
                sent = self._sent.get(session)
                if sent and now - sent[0] < CACHE_TTL:
                    if sent[1] == "complete":
                        return {"ok": True, "skipped": True, "reason": "duplicate"}
                    if event.action == "start" and sent[1] == "start" and abs(progress - sent[2]) < step:
                        reason = "duplicate" if progress == sent[2] else "progress_step_not_reached"
                        return {"ok": True, "skipped": True, "reason": reason}
                result = self._deliver(adapter, self._delivery_item(event, item), complete, progress, route_destination(cfg), _played_at(event))
                outcome = f"skipped reason={result.get('reason') or result.get('error')}" if result.get("skipped") or not result.get("ok") else "written"
                _log(f"{self.name} delivery {'watched' if complete else 'progress'} {item.get('type')} '{event.title or ''}' "
                     f"p={progress:.1f} inst={self._instance_id} -> {outcome}", "DEBUG")
                if not result.get("ok") and not result.get("skipped"):
                    record_watch(event, **record, status="fail", reason=str(result.get("error") or result.get("reason") or f"{self.name}_scrobble_failed"))
                if not result.get("ok") or result.get("skipped"):
                    return result
                self._sent[session] = (now, "complete" if complete else event.action, progress)
                self._sent.move_to_end(session)
                if len(self._sent) > CACHE_MAX:
                    self._sent.popitem(last=False)
            except Exception as exc:
                reason = str(exc) if isinstance(exc, DeliveryError) else f"{self.name}_scrobble_failed"
                if not isinstance(exc, DeliveryError):
                    _log(f"{self.name} delivery error: {type(exc).__name__}: {exc}", "WARNING")
                record_watch(event, **record, status="fail", reason=reason)
                retryable = not (reason.startswith("unmatched_in_") or reason in {
                    "ambiguous_ids", "missing_destination_duration", "jellyfin_progress_write_unsupported",
                    "home_scope_not_applied",
                } or reason.endswith(("_http_400", "_http_401", "_http_403")))
                return {"ok": False, "error": reason, "retryable": retryable}
            record_watch(event, **record)
            if complete:
                try:
                    record_scrobble_event(event, source=source, source_instance=source_instance,
                                          target=self.name, target_instance=self._instance_id, progress=progress)
                except Exception:
                    pass
                try:
                    auto_remove(event, cfg, self.name, self._instance_id)
                except Exception:
                    pass
            return result
