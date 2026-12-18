# providers/sync/_mod_MOVIEPARADISE.py
# CrossWatch - Movie Paradise watchlist, ratings, history, resume point, list and status sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import time
from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform import capture_mode
from cw_platform.history_events import history_sync_key
from cw_platform.id_map import canonical_key
from cw_platform.provider_instances import list_instance_ids, normalize_instance_id
from cw_platform.run_control import raise_if_cancelled
from providers.auth import _auth_MOVIEPARADISE as auth
from providers.sync._log import log
from providers.sync._mod_common import build_op_result, build_session, make_snapshot_progress
from providers.sync.movieparadise import _history, _playlists, _progress, _ratings, _status, _watchlist
from providers.sync.movieparadise._common import WRITE_BATCH_SIZE, MovieParadiseSyncError, body_of, drop_capture_files, feed_lock, request

__VERSION__ = "0.4"
__all__ = ["get_manifest", "MOVIEPARADISEModule", "OPS"]

_FEATURES = {"watchlist": True, "history": True, "ratings": True, "progress": True, "playlists": True}
_FEATURE_MODULES = {"watchlist": _watchlist, "history": _history, "ratings": _ratings, "progress": _progress}
_IDS = ["tmdb", "imdb", "tvdb"]
_SHARED = {"read": True, "write": True, "upsert": True, "remove": True, "observed_deletes": True,
           "accepted_ids": _IDS, "provides_ids": _IDS, "batch_size": WRITE_BATCH_SIZE}
_UNKNOWN_DATES = {"read": True, "write": True, "rewatches": {"read": True, "write": False},
                  "multiple": {"read": True, "write": False}}
_PLAYLIST_CAPABILITIES: dict[str, Any] = {
    "read": True, "create": True, "rename": True, "delete": False, "add": True, "remove": True,
    "reorder": True, "smart": True, "discovery": False, "resolve": False, "media_types": ["movies", "shows"],
    "create_privacy": {"values": ["private", "public"], "default": "private", "editable": False},
}


class _NullCtx:
    def emit(self, *args: Any, **kwargs: Any) -> None:
        pass


if "ctx" not in globals():
    ctx = _NullCtx()


def _current_instance_id(cfg: Mapping[str, Any]) -> str:
    if cfg.get("_cw_provider_instance") is not None:
        return normalize_instance_id(cfg["_cw_provider_instance"])
    hint = cfg.get("_cw_probe")
    if isinstance(hint, Mapping) and hint.get("instance"):
        return normalize_instance_id(hint["instance"])
    for prefix in ("CW_PROBE", "CW_CAPTURE", "CW_PAIR_SRC", "CW_PAIR_DST"):
        if prefix == "CW_CAPTURE":
            scope = capture_mode.current()
            name, instance = (scope.provider, scope.instance) if scope is not None else ("", "")
        else:
            name = os.getenv(prefix + "_PROVIDER") if prefix == "CW_PROBE" else os.getenv(prefix)
            instance = os.getenv(prefix + "_INSTANCE")
        if str(name or "").upper() == "MOVIEPARADISE":
            return normalize_instance_id(instance)
    block = cfg.get("movieparadise")
    if isinstance(block, Mapping) and "instances" not in block and block.get("access_token"):
        full = auth._load_full_cfg()
        matches = [inst for inst in list_instance_ids(full, "movieparadise")
                   if auth.provider_block(full, inst).get("user_id") == block.get("user_id")
                   and auth.provider_block(full, inst).get("access_token")]
        if len(matches) == 1:
            return normalize_instance_id(matches[0])
        if len(matches) > 1:
            raise MovieParadiseSyncError("ambiguous_provider_instance")
    return "default"


def get_manifest() -> Mapping[str, Any]:
    return {"name": "MOVIEPARADISE", "label": "Movie Paradise", "version": __VERSION__, "type": "sync",
            "bidirectional": True, "experimental": True, "features": dict(_FEATURES), "requires": ["requests"],
            "capabilities": {"bidirectional": True, "experimental": True, "multi_profile": True,
                "provides_ids": True, "index_semantics": "present", "features": dict(_FEATURES),
                "watchlist": {**_SHARED, "types": {"movies": True, "shows": True, "seasons": False, "episodes": False}, "excludes_watched": True,
                          "cleared_by": {"history": {"movies": True, "shows": True}}},
                "history": {**_SHARED, "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                    "event_history": True, "rewatches": {"read": True, "write": True, "account_gate": False},
                    "unknown_dates": _UNKNOWN_DATES},
                "ratings": {**_SHARED, "needs_library": True, "manual_scale": {"step": 0.5}, "step": 0.1, "types": {"movies": True, "shows": True, "seasons": True, "episodes": True}},
                "progress": {**_SHARED, "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                    "requires_duration": False, "completion_policy": {"progress_write": {"mode": "none"},
                        "stop_scrobble": {"marks_watched_percent": 90, "comparison": "gte", "recommended_percent": 90}}},
                "playlists": _PLAYLIST_CAPABILITIES}}


def _item_key(adapter: Any, feature: str, item: Mapping[str, Any]) -> str:
    if feature == "history":
        return history_sync_key(item, item.get("_cw_event_key"), event_mode=bool(adapter.config.get("_cw_history_rewatches")))
    return canonical_key(item)


class MOVIEPARADISEModule:
    def __init__(self, cfg: Mapping[str, Any], instance_id: str | None = None):
        self.config = cfg or {}
        self.instance_id = normalize_instance_id(instance_id) if instance_id is not None else _current_instance_id(self.config)
        self.session = build_session("MOVIEPARADISE", ctx, emit_hits=True)
        self.progress_factory = lambda feature: make_snapshot_progress(ctx, dst="MOVIEPARADISE", feature=feature)
        self._read_progress: Any = None

    @staticmethod
    def supported_features() -> dict[str, bool]:
        return dict(_FEATURES)

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def health(self) -> Mapping[str, Any]:
        start = time.perf_counter()
        ok, status = False, "not_configured"
        if auth.is_configured(auth.provider_block(self.config, self.instance_id)):
            try:
                me = body_of(request(self, "GET", "/v1/me"))
                ok = bool(isinstance(me, Mapping) and me.get("id"))
                status = "ok" if ok else "invalid_account"
            except MovieParadiseSyncError as exc:
                status = exc.reason
        log("MOVIEPARADISE", "health", "info", "health", ok=ok, status=status)
        return {"ok": ok, "status": status, "latency_ms": int((time.perf_counter() - start) * 1000),
                "features": {key: bool(ok and value) for key, value in _FEATURES.items()}}

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        module = _FEATURE_MODULES.get(feature)
        if module is None:
            raise MovieParadiseSyncError("unsupported_feature")
        with feed_lock(self):
            self._read_progress = self.progress_factory(feature)
            self._read_progress.tick(0, force=True)
            complete = False
            total = None
            try:
                raise_if_cancelled()
                result = module.build_index(self, force=bool(kwargs.get("force_refresh")))
                raise_if_cancelled()
                total = len(result)
                self._read_progress.tick(total, total=total, force=True)
                complete = True
                return result
            finally:
                self._read_progress.done(ok=complete, total=total)
                self._read_progress = None

    def add(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        return self._write(feature, items, remove=False, dry_run=dry_run)

    def remove(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        return self._write(feature, items, remove=True, dry_run=dry_run)

    def dropped_show_tokens(self) -> set[str]:
        try:
            with feed_lock(self):
                return _history.dropped_show_tokens(self)
        except MovieParadiseSyncError as exc:
            log("MOVIEPARADISE", "history", "warn", "dropped_load_failed", reason=exc.reason)
            return set()

    def tag_dropped_shows(self, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        with feed_lock(self):
            return _status.tag_dropped_shows(self, list(items))

    def _write(self, feature: str, items: Iterable[Mapping[str, Any]], *, remove: bool, dry_run: bool) -> dict[str, Any]:
        module = _FEATURE_MODULES.get(feature)
        if module is None:
            return build_op_result(ok=False, unsupported=True)
        sources = list(items)
        try:
            result = (module.remove if remove else module.add)(self, sources, dry_run=dry_run)
        except MovieParadiseSyncError as exc:
            log("MOVIEPARADISE", feature, "error", "write_failed", reason=exc.reason, message=str(exc))
            keys = [_item_key(self, feature, item) for item in sources]
            if exc.reason == "rate_limited":
                reason = "movieparadise_waiting_daily_limit" if exc.detail == "write_items" else "movieparadise_retry_later"
            elif exc.reason == "premium_required":
                reason = "movieparadise_premium_required"
            else:
                reason = "movieparadise_request_failed"
            return build_op_result(ok=False, unresolved_keys=keys, error=exc.reason, message=str(exc),
                                   unresolved=[{"key": key, "reason": reason, "message": str(exc)} for key in keys])
        by_key = {_item_key(self, feature, item): item for item in sources}
        for row in result.get("unresolved", []):
            source = by_key.get(row.get("key"))
            if source is not None and "item" not in row:
                item = dict(source)
                if not item.get("title"):
                    item["title"] = item.get("series_title") or item.get("show_title") or row.get("key")
                row["item"] = item
        return result


class _MOVIEPARADISEOPS:
    def name(self) -> str:
        return "MOVIEPARADISE"

    def label(self) -> str:
        return "Movie Paradise"

    def features(self) -> Mapping[str, bool]:
        return dict(_FEATURES)

    def state_read_features(self) -> Mapping[str, bool]:
        return dict(_FEATURES)

    def capabilities(self) -> Mapping[str, Any]:
        return get_manifest()["capabilities"]

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        return auth.is_configured(auth.provider_block(cfg, _current_instance_id(cfg)))

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return MOVIEPARADISEModule(cfg).health()

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return MOVIEPARADISEModule(cfg).build_index(feature)

    def capture_done(self) -> None:
        drop_capture_files()

    def add(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return MOVIEPARADISEModule(cfg).add(feature, items, dry_run=dry_run)

    def remove(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return MOVIEPARADISEModule(cfg).remove(feature, items, dry_run=dry_run)

    def dropped_show_tokens(self, cfg: Mapping[str, Any]) -> set[str]:
        return MOVIEPARADISEModule(cfg).dropped_show_tokens()

    def tag_dropped_shows(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        return MOVIEPARADISEModule(cfg).tag_dropped_shows(items)

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None) -> list[Any]:
        return list(_playlists.list_resources(MOVIEPARADISEModule(cfg, instance_id=instance)))

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None) -> Any:
        return _playlists.get_snapshot(MOVIEPARADISEModule(cfg, instance_id=instance), playlist_id)

    def create_playlist(self, cfg: Mapping[str, Any], name: str, *, media_type: str | None = None,
                        items: Iterable[Mapping[str, Any]] | None = None, privacy: str | None = None,
                        instance: str | None = None, dry_run: bool = False) -> Any:
        return _playlists.create(MOVIEPARADISEModule(cfg, instance_id=instance), name, media_type=media_type,
                                 items=list(items or []), privacy=privacy, dry_run=dry_run)

    def rename_playlist(self, cfg: Mapping[str, Any], playlist_id: str, name: str, *, instance: str | None = None, dry_run: bool = False) -> Any:
        return _playlists.rename(MOVIEPARADISEModule(cfg, instance_id=instance), playlist_id, name, dry_run=dry_run)

    def add_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, items: Iterable[Mapping[str, Any]], *,
                           instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        rows = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(rows), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return _playlists.add(MOVIEPARADISEModule(cfg, instance_id=instance), playlist_id, rows)

    def remove_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, items: Iterable[Mapping[str, Any]], *,
                              instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        rows = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(rows), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return _playlists.remove(MOVIEPARADISEModule(cfg, instance_id=instance), playlist_id, rows)

    def reorder_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, ordered_keys: Iterable[str], *,
                               instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        keys = list(ordered_keys or [])
        if dry_run:
            return {"ok": True, "count": 0, "reordered": 0, "dry_run": True}
        return _playlists.reorder(MOVIEPARADISEModule(cfg, instance_id=instance), playlist_id, keys)


OPS = _MOVIEPARADISEOPS()
