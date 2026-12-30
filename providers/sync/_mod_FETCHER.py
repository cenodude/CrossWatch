# providers/sync/_mod_FETCHER.py
# CrossWatch - CrossWatch Fetcher sync module (history and progress)
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from ._log import log as cw_log

__VERSION__ = "0.1"
__all__ = ["get_manifest", "FETCHERModule", "OPS"]

_FEATURES = {"watchlist": False, "ratings": False, "history": True, "progress": True, "playlists": False}
_CAPABILITIES: dict[str, Any] = {
    "bidirectional": False,
    "provides_ids": True,
    "index_semantics": "present",
    "can_source": True,
    "can_target": False,
    "read_only": True,
    "history": {
        "read": True,
        "write": False,
        "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
        "index_semantics": "event",
        "observed_deletes": False,
        "event_history": True,
        "rewatches": {"read": True, "write": False, "account_gate": False},
    },
    "progress": {
        "read": True,
        "write": False,
        "types": {"movies": True, "shows": False, "seasons": False, "episodes": True},
        "index_semantics": "present",
        "observed_deletes": True,
        "timestamp": True,
        "late_positions": True,
    },
}


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "FETCHER",
        "label": "Fetcher",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": False,
        "experimental": True,
        "features": dict(_FEATURES),
        "requires": [],
        "capabilities": _CAPABILITIES,
        "description": "Netflix and other streaming services through the browser extension (history and progress).",
    }


class FETCHERModule:
    def __init__(self, cfg: Mapping[str, Any]):
        self.config = cfg
        block = cfg.get("fetcher") if isinstance(cfg.get("fetcher"), Mapping) else {}
        from services.fetcher import is_configured

        if not is_configured(block):
            raise RuntimeError("Fetcher has no connected browser")
        self.instance = str((block or {}).get("instance_id") or "default")

    @staticmethod
    def supported_features() -> dict[str, bool]:
        return dict(_FEATURES)

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def health(self) -> Mapping[str, Any]:
        from services import fetcher_store as store

        try:
            if store.path().exists():
                with store.reading() as conn:
                    store.counts(conn, self.instance)
        except store.StoreUnreadable as exc:
            return {"ok": False, "status": "down", "latency_ms": 0, "reason": str(exc)}
        return {"ok": True, "status": "ok", "latency_ms": 0}

    def _review(self) -> bool:
        return "_cw_interactive_planned_at" in self.config

    def activities(self) -> Mapping[str, Any]:
        from services import fetcher_store as store

        if not store.path().exists():
            return {}
        try:
            with store.reading() as conn:
                row = conn.execute("SELECT COUNT(*), MAX(id), MAX(watched_at) FROM rows WHERE instance=? AND status='ready'",
                                   (self.instance,)).fetchone()
                counts = store.counts(conn, self.instance) if self._review() else {}
        except store.StoreUnreadable:
            return {}
        waiting = [f"review-{sum(counts[status] for status in store.UNCERTAIN)}"] if counts else []
        return {"history": ":".join([*(str(value or 0) for value in row), *waiting])}

    def build_index(self, feature: str) -> Mapping[str, dict[str, Any]]:
        if feature not in ("history", "progress"):
            return {}
        from services import fetcher

        out = (fetcher.build_progress(self.instance) if feature == "progress" else
               fetcher.build_index(self.instance, events=bool(self.config.get("_cw_history_rewatches")), review=self._review()))
        cw_log("FETCHER", feature, "info", "index_done", count=len(out))
        return out

    def add(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        _ = (feature, items, dry_run)
        return {"ok": True, "count": 0, "unresolved": [], "reason": "read_only"}

    remove = add


class _FETCHEROPS:
    def name(self) -> str:
        return "FETCHER"

    def label(self) -> str:
        return "Fetcher"

    def features(self) -> Mapping[str, bool]:
        return dict(_FEATURES)

    def capabilities(self) -> Mapping[str, Any]:
        return _CAPABILITIES

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        from services.fetcher import is_configured

        return is_configured(cfg.get("fetcher") if isinstance(cfg.get("fetcher"), Mapping) else {})

    def activities(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return FETCHERModule(cfg).activities()

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return FETCHERModule(cfg).health()

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return FETCHERModule(cfg).build_index(feature)

    def confirm(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str) -> int:
        from services import fetcher

        return fetcher.confirm(FETCHERModule(cfg).instance, items) if feature == "history" else 0

    def add(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return FETCHERModule(cfg).add(feature, items, dry_run=dry_run)

    def remove(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return FETCHERModule(cfg).remove(feature, items, dry_run=dry_run)


OPS = _FETCHEROPS()
