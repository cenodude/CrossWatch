# providers/sync/_mod_WETRAKR.py
# CrossWatch - WeTrakr tracking, ratings, resume progress and list sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import time
from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform import capture_mode, manual_mode
from cw_platform.provider_instances import list_instance_ids, normalize_instance_id
from cw_platform.run_control import raise_if_cancelled
from providers.auth import _auth_WETRAKR as auth
from providers.sync._mod_common import build_op_result, build_session, make_snapshot_progress
from providers.sync._log import log
from providers.sync.wetrakr import _collection, _history, _playlists, _progress, _ratings, _watchlist
from providers.sync.wetrakr._common import WRITE_BATCH_SIZE, WeTrakrSyncError, body_of, commit_snapshot, dropped_show_tokens, item_key, request, tag_dropped_shows, write_lock

_UNKNOWN_DATES = {
    "read": True, "write": True,
    "rewatches": {"read": True, "write": False},
    "multiple": {"read": False, "write": False},
}

__VERSION__ = "1.5"
_MANUAL_RATING_SCALE = {"step": 0.5}
__all__ = ["get_manifest", "WETRAKRModule", "OPS"]
_FEATURES = {"watchlist": True, "history": True, "ratings": True, "progress": True, "playlists": True, "collection": True}
_FEATURE_MODULES = {"watchlist": _watchlist, "history": _history, "ratings": _ratings, "progress": _progress, "collection": _collection}
_PLAYLIST_CAPABILITIES: dict[str, Any] = {
    "read": True,
    "create": True,
    "rename": True,
    "delete": True,
    "add": True,
    "remove": True,
    "reorder": True,
    "smart": False,
    "discovery": False,
    "resolve": True,
    "link_example": "https://wetrakr.com/lists/12345",
    "media_types": ["movies", "shows", "seasons", "episodes"],
    "create_privacy": {"values": ["private", "friends", "public"], "default": "private", "editable": True},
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
        if str(name or "").upper() == "WETRAKR":
            return normalize_instance_id(instance)
    block = cfg.get("wetrakr")
    if isinstance(block, Mapping) and "instances" not in block and block.get("access_token"):
        full = auth._load_full_cfg()
        matches = [inst for inst in list_instance_ids(full, "wetrakr")
                   if auth.provider_block(full, inst).get("access_token") == block["access_token"]]
        if len(matches) == 1:
            return normalize_instance_id(matches[0])
        if len(matches) > 1:
            raise WeTrakrSyncError("ambiguous_provider_instance")
        raise WeTrakrSyncError("provider_credentials_changed")
    return "default"


def get_manifest() -> Mapping[str, Any]:
    shared = {"read": True, "write": True, "upsert": True, "remove": True, "observed_deletes": True,
              "accepted_ids": ["tmdb", "imdb", "tvdb", "wetrakr", "mal", "anilist", "kitsu", "anidb"],
              "provides_ids": ["tmdb", "imdb", "tvdb", "wetrakr", "mal", "anilist", "kitsu", "anidb"],
              "batch_size": WRITE_BATCH_SIZE, "verify_after_write": True}
    return {"name": "WETRAKR", "label": "WeTrakr", "version": __VERSION__, "type": "sync",
            "bidirectional": True, "experimental": True, "features": dict(_FEATURES), "requires": ["requests"],
            "capabilities": {"bidirectional": True, "experimental": True, "multi_profile": True,
                "provides_ids": True, "index_semantics": "present", "features": dict(_FEATURES),
                "watchlist": {**shared, "types": {"movies": True, "shows": True, "seasons": False, "episodes": False}, "custom_lists": False},
                "history": {**shared, "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                    "event_history": True, "rewatches": {"read": True, "write": True, "account_gate": False},
                    "unknown_dates": _UNKNOWN_DATES},
                "ratings": {"manual_scale": _MANUAL_RATING_SCALE, **shared, "step": 0.1, "zero_is_rating": True, "types": {"movies": True, "shows": True, "seasons": True, "episodes": True}},
                "progress": {**shared, "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                    "accepted_ids": ["tmdb", "imdb", "tvdb"], "requires_duration": False, "batch_size": 1,
                    "completion_policy": {"progress_write": {"mode": "none"},
                        "stop_scrobble": {"marks_watched_percent": 80, "comparison": "gte", "follows_threshold_from": 50, "recommended_percent": 90}}},
                "playlists": _PLAYLIST_CAPABILITIES,
                "collection": {"read": True, "write": True, "upsert": True, "remove": True, "observed_deletes": True,
                    "accepted_ids": ["tmdb", "imdb", "tvdb", "wetrakr"], "provides_ids": ["tmdb", "imdb", "tvdb", "wetrakr"],
                    "batch_size": WRITE_BATCH_SIZE, "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
                    "media_updates": True, "copies": True, "copy_details": "option"}}}


class WETRAKRModule:
    def __init__(self, cfg: Mapping[str, Any], instance_id: str | None = None):
        self.config = cfg or {}
        self.instance_id = normalize_instance_id(instance_id) if instance_id is not None else _current_instance_id(self.config)
        self.session = build_session("WETRAKR", ctx, emit_hits=True)
        self.progress_factory = lambda feature: make_snapshot_progress(ctx, dst="WETRAKR", feature=feature)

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
                account = body_of(request(self, "GET", "/account/settings"))
                ok = bool(isinstance(account, Mapping) and account.get("id"))
                status = "ok" if ok else "invalid_account"
            except WeTrakrSyncError as exc:
                status = exc.reason
        log("WETRAKR", "health", "info", "health", ok=ok, status=status)
        return {"ok": ok, "status": status, "latency_ms": int((time.perf_counter() - start) * 1000),
                "features": {key: bool(ok and value) for key, value in _FEATURES.items()}}

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        module = _FEATURE_MODULES.get(feature)
        if module is None:
            raise WeTrakrSyncError("unsupported_feature")
        with write_lock(self):
            self._pending_snapshot = None
            self._read_progress = self.progress_factory(feature)
            self._read_progress.tick(0, force=True)
            complete = False
            total = None
            try:
                raise_if_cancelled()
                capture = capture_mode.provider() == "WETRAKR" and not kwargs.get("incremental") and not manual_mode.active("WETRAKR")
                result = module.build_index(self, force=bool(kwargs.get("force_refresh")) or capture)
                raise_if_cancelled()
                commit_snapshot(self)
                total = len(result)
                self._read_progress.tick(total, total=total, force=True)
                complete = True
                return result
            finally:
                self._read_progress.done(ok=complete, total=total)
                self._read_progress = None
                self._pending_snapshot = None

    def add(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        return self._write(feature, items, remove=False, dry_run=dry_run)

    def remove(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        return self._write(feature, items, remove=True, dry_run=dry_run)

    def dropped_show_tokens(self) -> set[str]:
        try:
            return dropped_show_tokens(self)
        except WeTrakrSyncError as exc:
            log("WETRAKR", "history", "warn", "dropped_load_failed", reason=exc.reason)
            return set()

    def tag_dropped_shows(self, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        return tag_dropped_shows(self, items)

    def _write(self, feature: str, items: Iterable[Mapping[str, Any]], *, remove: bool, dry_run: bool) -> dict[str, Any]:
        module = _FEATURE_MODULES.get(feature)
        if module is None:
            return build_op_result(ok=False, unsupported=True)
        sources = list(items)
        result = (module.remove if remove else module.add)(self, sources, dry_run=dry_run)
        by_key = {item_key(self, feature, item): item for item in sources}
        details = {row["key"]: dict(row) for row in result.get("unresolved", [])}
        for key in result.get("unresolved_keys", []):
            row = details.setdefault(key, {"key": key, "reason": result.get("error") or "write_not_verified"})
            source = by_key.get(key)
            if source is not None:
                item = dict(source)
                if not item.get("title"):
                    item["title"] = item.get("series_title") or item.get("show_title") or key
                row["item"] = item
        result["unresolved"] = list(details.values())
        return result


class _WETRAKROPS:
    def name(self) -> str:
        return "WETRAKR"

    def label(self) -> str:
        return "WeTrakr"

    def features(self) -> Mapping[str, bool]:
        return dict(_FEATURES)

    def state_read_features(self) -> Mapping[str, bool]:
        return dict(_FEATURES)

    def capabilities(self) -> Mapping[str, Any]:
        return get_manifest()["capabilities"]

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        return auth.is_configured(auth.provider_block(cfg, _current_instance_id(cfg)))

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return WETRAKRModule(cfg).health()

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return WETRAKRModule(cfg).build_index(feature)

    def read_titles(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> Mapping[str, dict[str, Any]] | None:
        return WETRAKRModule(cfg).build_index(feature, incremental=True) if feature == "history" else None

    def add(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return WETRAKRModule(cfg).add(feature, items, dry_run=dry_run)

    def remove(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return WETRAKRModule(cfg).remove(feature, items, dry_run=dry_run)

    def same_watch_adds(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
        if feature != "history":
            return list(items), []
        from providers.scrobble.routes import REWATCH_WINDOW_HOURS

        return _history.same_watch_adds(WETRAKRModule(cfg), list(items), REWATCH_WINDOW_HOURS * 3600)

    def dropped_show_tokens(self, cfg: Mapping[str, Any]) -> set[str]:
        return WETRAKRModule(cfg).dropped_show_tokens()

    def tag_dropped_shows(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        return WETRAKRModule(cfg).tag_dropped_shows(items)

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None) -> WETRAKRModule:
        return WETRAKRModule(cfg, instance_id=instance)

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None) -> list[Any]:
        return list(_playlists.list_resources(self._playlist_adapter(cfg, instance)))

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None) -> Any:
        return _playlists.get_snapshot(self._playlist_adapter(cfg, instance), playlist_id)

    def resolve_playlist(self, cfg: Mapping[str, Any], ref: str, *, instance: str | None = None) -> Any:
        return _playlists.resolve(self._playlist_adapter(cfg, instance), ref)

    def create_playlist(self, cfg: Mapping[str, Any], name: str, *, media_type: str | None = None,
                        items: Iterable[Mapping[str, Any]] | None = None, privacy: str | None = None, instance: str | None = None, dry_run: bool = False) -> Any:
        return _playlists.create(self._playlist_adapter(cfg, instance), name, media_type=media_type, items=list(items or []), privacy=privacy, dry_run=dry_run)

    def rename_playlist(self, cfg: Mapping[str, Any], playlist_id: str, name: str, *, instance: str | None = None, dry_run: bool = False) -> Any:
        return _playlists.rename(self._playlist_adapter(cfg, instance), playlist_id, name, dry_run=dry_run)

    def update_playlist_privacy(self, cfg: Mapping[str, Any], playlist_id: str, privacy: str, *, instance: str | None = None, dry_run: bool = False) -> Any:
        return _playlists.set_privacy(self._playlist_adapter(cfg, instance), playlist_id, privacy, dry_run=dry_run)

    def delete_playlist(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        return _playlists.delete(self._playlist_adapter(cfg, instance), playlist_id, dry_run=dry_run)

    def add_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, items: Iterable[Mapping[str, Any]], *,
                           instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return _playlists.add(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def remove_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, items: Iterable[Mapping[str, Any]], *,
                              instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        return _playlists.remove(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def reorder_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, ordered_keys: Iterable[str], *,
                               instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        keys = list(ordered_keys or [])
        if dry_run:
            return {"ok": True, "count": 0, "reordered": 0, "dry_run": True}
        return _playlists.reorder(self._playlist_adapter(cfg, instance), playlist_id, keys)


OPS = _WETRAKROPS()
