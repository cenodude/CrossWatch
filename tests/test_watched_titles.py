# tests/test_watched_titles.py
# CrossWatch - Sync leaves titles off a watchlist when the destination already has them as watched
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

import services.analyzer as A
from cw_platform.id_map import canonical_key
from cw_platform.orchestrator._interactive import InteractivePlan
from cw_platform.orchestrator._watched_titles import REASON, split_watched_titles
from cw_platform.orchestrator.facade import Orchestrator
from providers.sync._mod_SIMKL import OPS as SIMKL
from providers.sync.simkl import _watchlist as simkl_watchlist

ODYSSEY = {"type": "movie", "title": "The Odyssey", "year": 2026, "ids": {"tmdb": "1368337"}}
HEAT = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}


class WatchlistOps:
    def __init__(self, provider: str, *items: dict[str, Any], watched: tuple[str, ...] = ()) -> None:
        self.provider = provider
        self.index = {canonical_key(item): dict(item) for item in items}
        self.watched = set(watched)
        self.added: list[str] = []
        self.removed: list[str] = []
        if watched:
            self.watched_watchlist_adds = self._watched_adds

    def _watched_adds(self, _cfg: Any, items: list[Any]) -> tuple[list[Any], list[Any]]:
        return ([it for it in items if canonical_key(it) not in self.watched], [it for it in items if canonical_key(it) in self.watched])

    def name(self) -> str:
        return self.provider

    def label(self) -> str:
        return self.provider

    def features(self) -> dict[str, bool]:
        return {"watchlist": True}

    def capabilities(self) -> dict[str, Any]:
        return {"bidirectional": True, "provides_ids": True, "index_semantics": "present", "observed_deletes": True}

    def is_configured(self, _cfg: Any) -> bool:
        return True

    def health(self, _cfg: Any, **_kw: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": {"watchlist": True}}

    def activities(self, _cfg: Any) -> dict[str, Any]:
        return {}

    def build_index(self, _cfg: Any, *, feature: str) -> dict[str, Any]:
        return {key: dict(item) for key, item in self.index.items()}

    def add(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        keys = [canonical_key(item) for item in items]
        self.added.extend(keys)
        self.index.update({canonical_key(item): dict(item) for item in items})
        return {"ok": True, "count": len(keys), "confirmed_keys": keys, "unresolved": []}

    def remove(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        keys = [canonical_key(item) for item in items]
        self.removed.extend(keys)
        for key in keys:
            self.index.pop(key, None)
        return {"ok": True, "count": len(keys), "confirmed_keys": keys, "unresolved": []}


def _run(monkeypatch: pytest.MonkeyPatch, source: WatchlistOps, target: WatchlistOps, mode: str, plan: InteractivePlan | None = None) -> tuple[dict[str, Any], dict[str, Any], list[Any]]:
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {source.provider: source, target.provider: target})
    monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda _cfg, _name: True)
    monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *_a, **_k: None)
    pair = {"id": "p1", "enabled": True, "source": source.provider, "target": target.provider, "mode": mode, "feature": "watchlist",
            "features": {"watchlist": {"enable": True, "add": True, "remove": True}}}
    config: dict[str, Any] = {"runtime": {"snapshot_ttl_sec": 0}, "pairs": [pair],
                              "sync": {"enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": True}}
    events: list[Any] = []
    engine = Orchestrator(config, interactive=plan)
    preview = bool(plan and plan.preview)
    result = engine.run(dry_run=preview, pair_scope_ids=["p1"], write_state_json=not preview, progress=events.append)
    return config, result, events


@pytest.fixture(autouse=True)
def _isolated(config_base, monkeypatch):
    monkeypatch.setattr(A, "CONFIG_DIR", config_base)
    return config_base


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("watched_first", [False, True])
def test_a_watched_title_is_never_added_and_never_removed_from_the_other_side(monkeypatch, mode, watched_first) -> None:
    if watched_first and mode == "one-way":
        pytest.skip("one-way only writes to the target")
    tracker, simkl = WatchlistOps("CROSSWATCH", ODYSSEY, HEAT), WatchlistOps("SIMKL", watched=(canonical_key(ODYSSEY),))
    order = (simkl, tracker) if watched_first else (tracker, simkl)
    for _ in range(3):
        _config, result, _events = _run(monkeypatch, *order, mode)
        assert not result.get("unresolved") and not result.get("errors")
    assert simkl.added == [canonical_key(HEAT)]
    assert tracker.removed == [] and simkl.removed == []
    assert set(tracker.index) == {canonical_key(ODYSSEY), canonical_key(HEAT)}


def test_a_title_is_added_again_once_it_is_no_longer_watched(monkeypatch) -> None:
    tracker, simkl = WatchlistOps("CROSSWATCH", ODYSSEY), WatchlistOps("SIMKL", watched=(canonical_key(ODYSSEY),))
    _run(monkeypatch, tracker, simkl, "one-way")
    assert simkl.added == []
    simkl.watched.clear()
    _run(monkeypatch, tracker, simkl, "one-way")
    assert simkl.added == [canonical_key(ODYSSEY)]


def test_the_review_lists_the_title_with_the_reason_and_proposes_nothing(monkeypatch) -> None:
    tracker, simkl = WatchlistOps("CROSSWATCH", ODYSSEY), WatchlistOps("SIMKL", watched=(canonical_key(ODYSSEY),))
    plan = InteractivePlan()
    _run(monkeypatch, tracker, simkl, "one-way", plan)
    [row] = plan.rows.values()
    assert (row["result"], row["selectable"], row["reason"], row["reason_label"]) == ("skipped", False, REASON, "Already watched or started")
    assert simkl.added == []


def test_analyzer_does_not_count_the_title_as_missing(monkeypatch) -> None:
    tracker, simkl = WatchlistOps("CROSSWATCH", ODYSSEY), WatchlistOps("SIMKL", watched=(canonical_key(ODYSSEY),))
    config, _result, _events = _run(monkeypatch, tracker, simkl, "one-way")
    keys = [canonical_key(ODYSSEY), canonical_key(HEAT)]
    state = {"providers": {"CROSSWATCH": {"watchlist": {"baseline": {"items": dict(zip(keys, (ODYSSEY, HEAT)))}}}, "SIMKL": {"watchlist": {"baseline": {"items": {}}}}}}
    ctx = A._analysis_context(state, config)
    assert A._missing_targets(ctx, "CROSSWATCH", "watchlist", keys[0], ODYSSEY) == []
    assert A._missing_targets(ctx, "CROSSWATCH", "watchlist", keys[1], HEAT) == ["SIMKL"]
    [row] = A._pair_exclusions(state, ctx=ctx)
    assert row["excluded_already_watched"] == 1 and row["excluded_total"] == 1


def test_events_name_the_title_once(tmp_path) -> None:
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.recorder import RunRecorder
    from cw_platform.orchestrator._pair_skips import record_pair_skips
    from cw_platform.orchestrator._watched_titles import watched_title_marks

    conn = connect(":memory:")
    try:
        recorder = RunRecorder(lambda event, **fields: None, run_id="watched", conn=conn)
        recorder.emit("feature:start", src="CROSSWATCH", dst="SIMKL", feature="watchlist")
        ctx = SimpleNamespace(state_store=SimpleNamespace(base_path=tmp_path, pair_scope="pair-1"), emit=recorder.emit, emit_info=lambda _line: None)
        simkl = WatchlistOps("SIMKL", watched=(canonical_key(ODYSSEY),))
        for _ in range(2):
            kept, skipped = split_watched_titles(ctx, simkl, {}, "watchlist", [ODYSSEY, HEAT], call=lambda fn, cfg: fn(cfg), provider="SIMKL", instance="default")
            assert kept == [HEAT] and skipped == [(ODYSSEY, REASON)]
            record_pair_skips(ctx.state_store, "watchlist", (("CROSSWATCH", "default"), ("SIMKL", "default")),
                              skipped={("SIMKL", "default"): watched_title_marks(skipped)}, emit=recorder.emit)
        recorder.close()
        rows = [dict(row) for row in conn.execute("SELECT title, feature, item_key, reason_code, destination_provider FROM events WHERE event_type = 'write_skipped'")]
    finally:
        conn.close()
    assert rows == [{"title": "The Odyssey", "feature": "watchlist", "item_key": canonical_key(ODYSSEY), "reason_code": REASON, "destination_provider": "SIMKL"}]


def test_simkl_uses_its_saved_cover_and_a_failed_read_keeps_the_adds(monkeypatch) -> None:
    ctx = SimpleNamespace(state_store=SimpleNamespace(base_path=None, pair_scope=None), emit=lambda *a, **k: None, emit_info=lambda _line: None)
    split = lambda: split_watched_titles(ctx, SIMKL, {}, "watchlist", [ODYSSEY, HEAT], call=lambda fn, cfg: fn(cfg), provider="SIMKL", instance="default")
    monkeypatch.setattr(simkl_watchlist, "_history_cover_load", lambda: {canonical_key(ODYSSEY): ODYSSEY})
    assert split() == ([HEAT], [(ODYSSEY, REASON)])

    def broken() -> dict[str, Any]:
        raise OSError("unreadable")

    monkeypatch.setattr(simkl_watchlist, "_history_cover_load", broken)
    assert split() == ([ODYSSEY, HEAT], [])
    with pytest.raises(OSError):
        simkl_watchlist.split_history_covered([ODYSSEY])
