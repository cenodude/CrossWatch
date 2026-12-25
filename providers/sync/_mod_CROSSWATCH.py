# /providers/sync/_mod_CROSSWATCH.py
# CrossWatch CROSSWATCH tracker module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

_UNKNOWN_DATES = {
    "read": True, "write": True,
    "rewatches": {"read": True, "write": False},
    "multiple": {"read": True, "write": False},
}

def _confirmed_keys(key_of, items: Iterable[Mapping[str, Any]], unresolved: Any) -> list[str]:
    attempted: list[str] = []
    for it in items or []:
        try:
            k = str(it.get("_cw_event_key") or "").strip() if isinstance(it, Mapping) and it.get("_cw_rewatch_sync") is True else ""
            if not k:
                k = str(key_of(it) or "").strip()
        except Exception:
            k = ""
        if k:
            attempted.append(k)

    unresolved_keys: set[str] = set()
    if unresolved:
        for u in unresolved:
            obj: Any = u
            if isinstance(u, Mapping):
                if isinstance(u.get("key"), str) and u.get("key"):
                    unresolved_keys.add(str(u.get("key")))
                    continue
                if "item" in u:
                    obj = u.get("item")
            if isinstance(obj, str) and obj:
                unresolved_keys.add(obj)
                continue
            if isinstance(obj, Mapping):
                try:
                    k = str(obj.get("_cw_event_key") or "").strip() if obj.get("_cw_rewatch_sync") is True else ""
                    if not k:
                        k = str(key_of(obj) or "").strip()
                except Exception:
                    k = ""
                if k:
                    unresolved_keys.add(k)

    out: list[str] = []
    seen: set[str] = set()
    for k in attempted:
        if k in unresolved_keys or k in seen:
            continue
        out.append(k)
        seen.add(k)
    return out

def _crosswatch_key_of(obj: Any) -> str:
    try:
        from cw_platform.id_map import canonical_key, minimal as id_minimal
        if isinstance(obj, Mapping):
            return str(canonical_key(id_minimal(obj)) or "").strip()
    except Exception:
        pass
    return ""

try:
    from ._log import log as cw_log
except Exception:  # pragma: no cover
    def cw_log(provider: str, feature: str, level: str, msg: str, **fields: Any) -> None:  # type: ignore[no-redef]
        pass

try:  # type: ignore[name-defined]
    ctx  # type: ignore[misc]
except Exception:
    ctx = None  # type: ignore[assignment]

try:
    from .crosswatch import _watchlist as feat_watchlist
except Exception as e:
    feat_watchlist = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="watchlist", error=str(e))

try:
    from .crosswatch import _history as feat_history
except Exception as e:
    feat_history = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="history", error=str(e))

try:
    from .crosswatch import _ratings as feat_ratings
except Exception as e:
    feat_ratings = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="ratings", error=str(e))

try:
    from .crosswatch import _progress as feat_progress
except Exception as e:
    feat_progress = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="progress", error=str(e))

try:
    from .crosswatch import _collection as feat_collection
except Exception as e:
    feat_collection = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="collection", error=str(e))

try:
    from .crosswatch import _playlists as feat_playlists
except Exception as e:
    feat_playlists = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="playlists", error=str(e))

try:
    from .crosswatch import _dropped as feat_dropped
except Exception as e:
    feat_dropped = None
    cw_log("CROSSWATCH", "module", "warn", "feature_import_failed", import_feature="dropped", error=str(e))

from .crosswatch._common import pair_scoped, readonly, tracker_store
from cw_platform.tracker_store import TrackerConflict
from cw_platform.config_base import tracker_root

_WRITE_ATTEMPTS = 3

try:
    from ._mod_common import make_snapshot_progress
except Exception:
    make_snapshot_progress = None  # type: ignore[assignment]

__VERSION__ = "2.6"
_MANUAL_RATING_SCALE = {"step": 0.5}
__all__ = ["get_manifest", "CROSSWATCHModule", "OPS"]

_FEATURES: dict[str, Any] = {}
if feat_watchlist:
    _FEATURES["watchlist"] = feat_watchlist
if feat_history:
    _FEATURES["history"] = feat_history
if feat_ratings:
    _FEATURES["ratings"] = feat_ratings
if feat_progress:
    _FEATURES["progress"] = feat_progress
if feat_collection:
    _FEATURES["collection"] = feat_collection
if feat_playlists:
    _FEATURES["playlists"] = feat_playlists


def _dbg(feature: str, msg: str, **fields: Any) -> None:
    cw_log("CROSSWATCH", feature, "debug", msg, **fields)


def _info(feature: str, msg: str, **fields: Any) -> None:
    cw_log("CROSSWATCH", feature, "info", msg, **fields)


def _warn(feature: str, msg: str, **fields: Any) -> None:
    cw_log("CROSSWATCH", feature, "warn", msg, **fields)


def _error(feature: str, msg: str, **fields: Any) -> None:
    cw_log("CROSSWATCH", feature, "error", msg, **fields)


def _features_flags() -> dict[str, bool]:
    return {
        "watchlist": "watchlist" in _FEATURES,
        "history": "history" in _FEATURES,
        "ratings": "ratings" in _FEATURES,
        "progress": "progress" in _FEATURES,
        "collection": "collection" in _FEATURES,
        "playlists": "playlists" in _FEATURES,
    }


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "CROSSWATCH",
        "label": "CrossWatch (local)",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": _features_flags(),
        "requires": [],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "observed_deletes": True,
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "unrate": True,
                "from_date": False,
                "scale": "0-10",
                "step": 0.1,
            },
            "history": {
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "upsert": True,
                "remove": True,
                "timestamp": True,
                "event_history": True,
                "rewatches": {"read": True, "write": True, "account_gate": False},
                "unknown_dates": _UNKNOWN_DATES,
            },
            "progress": {
                "upsert": True,
                "remove": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "position": "milliseconds",
                "timestamp": True,
            },
            "collection": {
                "index_semantics": "present",
                "observed_deletes": True,
                "types": {"movies": True, "shows": True, "seasons": True, "episodes": True},
                "read": True,
                "upsert": True,
                "remove": True,
                "media_updates": True,
                "copies": True,
                "copy_details": True,
            },
            "playlists": {
                "read": True,
                "create": True,
                "add": True,
                "remove": True,
                "reorder": True,
                "rename": True,
                "delete": True,
                "smart": False,
                "smart_writable": False,
                "media_types": ["movie", "show", "season", "episode"],
                "requires_ids": [],
                "endpoint_types": ["playlist"],
                "ordered_endpoint_types": ["playlist"],
                "unordered_endpoint_types": [],
            },
        },
    }


@dataclass
class CROSSWATCHConfig:
    root_dir: str
    retention_days: int = 30
    auto_snapshot: bool = True
    max_snapshots: int = 14
    
    restore_watchlist: str | None = None
    restore_history: str | None = None
    restore_ratings: str | None = None
    restore_progress: str | None = None
    restore_collection: str | None = None

    @property
    def base_path(self) -> Path:
        return Path(self.root_dir)


class CROSSWATCHModule:
    def __init__(self, cfg: Mapping[str, Any]):
        self.raw_cfg = cfg
        self.instance_id: str = "default"
        cw_cfg = dict((cfg.get("CrossWatch") or cfg.get("crosswatch") or {}) or {})

        def _bool(key: str, default: bool) -> bool:
            v = cw_cfg.get(key, default)
            if isinstance(v, bool):
                return v
            s = str(v).strip().lower()
            if s in ("1", "true", "yes", "on"):
                return True
            if s in ("0", "false", "no", "off"):
                return False
            return default

        def _int(key: str, default: int) -> int:
            try:
                return int(cw_cfg.get(key, default))
            except Exception:
                return int(default)
            
        def _restore_id(key: str) -> str | None:
            v = cw_cfg.get(key)
            if v is None:
                return None
            s = str(v).strip()
            if not s or s.lower() == "latest":
                return None
            return s

        root_dir = str(tracker_root(cw_cfg.get("root_dir")))
        self.cfg = CROSSWATCHConfig(
            root_dir=root_dir,
            retention_days=_int("retention_days", 30),
            auto_snapshot=_bool("auto_snapshot", True),
            max_snapshots=_int("max_snapshots", 14),
            restore_watchlist=_restore_id("restore_watchlist"),
            restore_history=_restore_id("restore_history"),
            restore_ratings=_restore_id("restore_ratings"),
            restore_progress=_restore_id("restore_progress"),
            restore_collection=_restore_id("restore_collection"),
        )

        try:
            if not cfg.get("_cw_readonly"):
                self.cfg.base_path.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            _warn("module", "provider_dir_create_failed", path=str(self.cfg.base_path), error=str(e))

        self.config = cfg

        class _Noop:
            def tick(self, *args: Any, **kwargs: Any) -> None:
                pass
            def done(self, *args: Any, **kwargs: Any) -> None:
                pass

        def _mk_prog(feature: str):
            if make_snapshot_progress is not None and ctx is not None:
                try:
                    return make_snapshot_progress(ctx, dst="CROSSWATCH", feature=feature)
                except Exception:
                    pass
            return _Noop()

        self.progress_factory: Callable[[str], Any] = _mk_prog

    def _guarded(self, feature: str, run: Callable[[], Any]) -> Any:
        store = tracker_store(self)
        for attempt in range(1, _WRITE_ATTEMPTS + 1):
            try:
                with store.mutation(), store.guarded():
                    return run()
            except TrackerConflict:
                if attempt == _WRITE_ATTEMPTS:
                    raise
                _info(feature, "write_retry", reason="changed_by_another_writer", attempt=attempt)
        raise TrackerConflict("changed_since")

    @staticmethod
    def supported_features() -> dict[str, bool]:
        toggles = {
            "watchlist": True,
            "history": True,
            "ratings": True,
            "progress": True,
            "collection": True,
            "playlists": True,
        }
        present = _features_flags()
        return {k: bool(toggles.get(k, False) and present.get(k, False)) for k in toggles.keys()}

    def _is_enabled(self, feature: str) -> bool:
        return bool(self.supported_features().get(feature, False))

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info(feature, "index_skipped", reason="disabled_or_missing")
            return {}
        mod = _FEATURES.get(feature)
        if not mod:
            _info(feature, "index_skipped", reason="module_missing")
            return {}
        started = time.perf_counter()
        if readonly(self) and not pair_scoped():
            out = mod.build_index(self, **kwargs)
        else:
            out = self._guarded(feature, lambda: mod.build_index(self, **kwargs))
        _info(feature, "index_done", count=len(out), dur_ms=int((time.perf_counter() - started) * 1000))
        return out

    def add(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info(feature, "write_skipped", op="add", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _info(feature, "write_skipped", op="add", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            started = time.perf_counter()
            cnt, unresolved = self._guarded(feature, lambda: mod.add(self, lst))
            _info(feature, "write_done", op="add", ok=len(unresolved) == 0, applied=int(cnt), unresolved=len(unresolved), dur_ms=int((time.perf_counter() - started) * 1000))
            confirmed_keys = _confirmed_keys(_crosswatch_key_of, lst, unresolved)
            result = {"ok": True, "count": int(cnt), "unresolved": unresolved, "confirmed_keys": confirmed_keys}
            merged = int(getattr(self, "_cw_history_window_merged", 0) or 0) if feature == "history" else 0
            if merged:
                result["window_merged"] = merged
            return result
        except Exception as e:
            _error(feature, "write_failed", op="add", error=str(e))
            return {"ok": False, "error": str(e)}

    def remove(
        self,
        feature: str,
        items: Iterable[Mapping[str, Any]],
        *,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        if not self._is_enabled(feature) or feature not in _FEATURES:
            _info(feature, "write_skipped", op="remove", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        mod = _FEATURES.get(feature)
        if not mod:
            _info(feature, "write_skipped", op="remove", reason="module_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        try:
            started = time.perf_counter()
            cnt, unresolved = self._guarded(feature, lambda: mod.remove(self, lst))
            _info(feature, "write_done", op="remove", ok=len(unresolved) == 0, applied=int(cnt), unresolved=len(unresolved), dur_ms=int((time.perf_counter() - started) * 1000))
            confirmed_keys = _confirmed_keys(_crosswatch_key_of, lst, unresolved)
            return {"ok": True, "count": int(cnt), "unresolved": unresolved, "confirmed_keys": confirmed_keys}
        except Exception as e:
            _error(feature, "write_failed", op="remove", error=str(e))
            return {"ok": False, "error": str(e)}

    def health(self) -> Mapping[str, Any]:
        started = time.perf_counter()
        enabled = self.supported_features()
        ok = True
        error: str | None = None

        try:
            base = self.cfg.base_path
            if self.config.get("_cw_readonly"):
                while not base.exists() and base != base.parent:
                    base = base.parent
                if not base.is_dir() or not os.access(base, os.R_OK | os.W_OK):
                    raise OSError("Tracker storage is unavailable")
            else:
                base.mkdir(parents=True, exist_ok=True)
                test = base / ".health.touch"
                test.write_text("ok", encoding="utf-8")
                try:
                    test.unlink()
                except Exception:
                    pass
        except Exception as e:
            ok = False
            error = str(e)

        latency_ms = int((time.perf_counter() - started) * 1000)

        if ok:
            features = dict(enabled)
            status = "ok"
        else:
            features = {k: False for k in enabled.keys()}
            status = "down"

        details: dict[str, Any] = {}
        if error:
            details["error"] = error
        disabled = [k for k, v in enabled.items() if not v]
        if disabled:
            details["disabled"] = disabled

        return {
            "ok": ok,
            "status": status,
            "latency_ms": latency_ms,
            "features": features,
            "details": details or None,
            "api": {},
        }

    def feature_names(self) -> tuple[str, ...]:
        return tuple(k for k, v in self.supported_features().items() if v and k in _FEATURES)

class _CrossWatchOPS:
    def name(self) -> str:
        return "CROSSWATCH"

    def label(self) -> str:
        return "CrossWatch"

    def features(self) -> Mapping[str, bool]:
        return CROSSWATCHModule.supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return get_manifest()["capabilities"]

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        root = (cfg or {}).get("CrossWatch") or (cfg or {}).get("crosswatch") or {}
        if not isinstance(root, Mapping):
            return False
        if root.get("connected") is not True:
            return False
        v = root.get("enabled")
        if v is None:
            return True
        if isinstance(v, bool):
            return v
        s = str(v).strip().lower()
        return s not in ("0", "false", "no", "off", "disabled")

    def _adapter(self, cfg: Mapping[str, Any]) -> CROSSWATCHModule:
        return CROSSWATCHModule(cfg)

    def _playlist_adapter(self, cfg: Mapping[str, Any], instance: str | None) -> CROSSWATCHModule:
        from cw_platform.provider_instances import normalize_instance_id

        adapter = self._adapter(cfg)
        try:
            adapter.instance_id = normalize_instance_id(instance)
        except Exception:
            adapter.instance_id = "default"
        return adapter

    def build_index(
        self,
        cfg: Mapping[str, Any],
        *,
        feature: str,
    ) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

    def filter_cached_adds(self, cfg, items, *, feature):
        if feature != "history" or not feat_history:
            return items
        return feat_history.filter_cached_adds(self._adapter(cfg), items)

    def same_watch_adds(self, cfg, items, *, feature, stored_only=False):
        if feature != "history" or not feat_history:
            return list(items), []
        from providers.scrobble.routes import tracker_rewatch_window_seconds

        return feat_history.same_watch_adds(self._adapter(cfg), list(items), tracker_rewatch_window_seconds(),
                                            stored_only=stored_only)

    def watchlist_absent(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]]) -> list[bool]:
        if not feat_watchlist:
            raise RuntimeError("CrossWatch watchlist is unavailable")
        return feat_watchlist.absent_flags(self._adapter(cfg), items)

    def add(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).add(feature, items, dry_run=dry_run)

    def remove(
        self,
        cfg: Mapping[str, Any],
        items: Iterable[Mapping[str, Any]],
        *,
        feature: str,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        return self._adapter(cfg).remove(feature, items, dry_run=dry_run)

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._adapter(cfg).health()

    def dropped_show_tokens(self, cfg: Mapping[str, Any]) -> set[str]:
        if not feat_dropped:
            raise RuntimeError("CrossWatch dropped shows are unavailable")
        return feat_dropped.dropped_show_tokens(self._adapter(cfg))

    def tag_dropped_shows(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
        if not feat_dropped:
            raise RuntimeError("CrossWatch dropped shows are unavailable")
        return feat_dropped.tag_dropped_shows(self._adapter(cfg), items)

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None):
        return list(feat_playlists.list_resources(self._playlist_adapter(cfg, instance))) if feat_playlists else []

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None):
        if not feat_playlists:
            raise RuntimeError("CrossWatch playlists are unavailable")
        return feat_playlists.get_snapshot(self._playlist_adapter(cfg, instance), playlist_id)

    def create_playlist(
        self,
        cfg: Mapping[str, Any],
        name: str,
        *,
        media_type: str | None = None,
        items: Iterable[Mapping[str, Any]] | None = None,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        if not feat_playlists:
            raise RuntimeError("CrossWatch playlists are unavailable")
        return feat_playlists.create(
            self._playlist_adapter(cfg, instance),
            name,
            media_type=media_type,
            items=list(items or []),
            dry_run=dry_run,
        )

    def add_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        if not feat_playlists:
            return {"ok": False, "error": "CrossWatch playlists are unavailable"}
        return feat_playlists.add(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def remove_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        lst = list(items or [])
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True, "unresolved": [], "confirmed_keys": []}
        if not feat_playlists:
            return {"ok": False, "error": "CrossWatch playlists are unavailable"}
        return feat_playlists.remove(self._playlist_adapter(cfg, instance), playlist_id, lst)

    def reorder_playlist_items(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        ordered_keys: Iterable[str],
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        keys = list(ordered_keys or [])
        if dry_run:
            return {"ok": True, "count": len(keys), "dry_run": True}
        if not feat_playlists:
            return {"ok": False, "error": "CrossWatch playlists are unavailable"}
        return feat_playlists.reorder(self._playlist_adapter(cfg, instance), playlist_id, keys)

    def rename_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        name: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ):
        if not feat_playlists:
            raise RuntimeError("CrossWatch playlists are unavailable")
        if dry_run:
            return feat_playlists.create(self._playlist_adapter(cfg, instance), name, dry_run=True)
        return feat_playlists.rename(self._playlist_adapter(cfg, instance), playlist_id, name)

    def delete_playlist(
        self,
        cfg: Mapping[str, Any],
        playlist_id: str,
        *,
        instance: str | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        if dry_run:
            return {"ok": True, "dry_run": True, "playlist_id": playlist_id}
        if not feat_playlists:
            return {"ok": False, "error": "CrossWatch playlists are unavailable"}
        return feat_playlists.delete(self._playlist_adapter(cfg, instance), playlist_id)

OPS = _CrossWatchOPS()
