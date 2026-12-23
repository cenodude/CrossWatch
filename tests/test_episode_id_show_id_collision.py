# tests/test_episode_id_show_id_collision.py
# CrossWatch - An episode ID that equals another show's ID never marks that show's episode as synced
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.orchestrator.facade import Orchestrator


SPORTS_NIGHT = {"type": "episode", "title": "Sports Night", "series_title": "Sports Night", "season": 2, "episode": 3,
                "ids": {}, "show_ids": {"tvdb": "71969", "tmdb": "2207"}, "watched_at": "2026-01-10T20:00:00Z"}
DS9 = {"type": "episode", "title": "Deep Space Nine", "series_title": "Star Trek: Deep Space Nine", "season": 2, "episode": 3,
       "ids": {"tvdb": "71969", "tmdb": "79001"}, "show_ids": {"tvdb": "72073", "tmdb": "580"},
       "watched_at": "2026-01-09T20:00:00Z"}


@dataclass
class HistoryOps:
    provider: str
    index: dict[str, dict[str, Any]]
    add_calls: list[list[dict[str, Any]]] = field(default_factory=list)

    def name(self) -> str:
        return self.provider

    def label(self) -> str:
        return self.provider

    def features(self) -> Mapping[str, bool]:
        return {"history": True}

    def capabilities(self) -> Mapping[str, Any]:
        return {"features": {"history": True}, "observed_deletes": True, "index_semantics": "present"}

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        return True

    def health(self, cfg: Mapping[str, Any], **_: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": {"history": True}, "api": {}}

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return copy.deepcopy(self.index)

    def add(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        batch = [dict(x) for x in items]
        self.add_calls.append(batch)
        for it in batch:
            self.index[canonical_key(it)] = dict(it)
        return {"ok": True, "added": len(batch), "count": len(batch)}

    def remove(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return {"ok": True, "removed": 0, "count": 0}


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_show_id_equal_to_another_shows_episode_id_still_syncs(config_base, monkeypatch, mode):
    src = HistoryOps("CROSSWATCH", {canonical_key(SPORTS_NIGHT): copy.deepcopy(SPORTS_NIGHT),
                                    canonical_key(DS9): copy.deepcopy(DS9)})
    dst = HistoryOps("MDBLIST", {canonical_key(DS9): copy.deepcopy(DS9)})
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"CROSSWATCH": src, "MDBLIST": dst})
    monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda *a: True)
    cfg = {
        "runtime": {"snapshot_ttl_sec": 0, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": False},
        "pairs": [{"id": "collision", "enabled": True, "source": "CROSSWATCH", "target": "MDBLIST", "mode": mode,
                   "feature": "history", "features": {"history": {"enable": True, "add": True, "remove": False}}}],
    }

    Orchestrator(cfg).run()

    added = [row for batch in dst.add_calls for row in batch]
    assert [(row.get("show_ids") or {}).get("tvdb") for row in added] == ["71969"]
    assert canonical_key(SPORTS_NIGHT) in dst.index
