# tests/test_analyzer_state_cache.py
# CrossWatch - Analyzer state loads are shared between parallel requests and never outlive a data change
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time

import pytest

from services import analyzer


@pytest.fixture
def loads(monkeypatch):
    stamp = ["v1"]
    calls: list[str] = []

    def handles(pairs_raw, features):
        calls.append(str(pairs_raw))
        time.sleep(0.2)
        return [{"pair": pairs_raw, "safe": f"scope-{pairs_raw}", "state": {"pair": pairs_raw, "stamp": stamp[0]}}]

    monkeypatch.setattr(analyzer, "_state_signature", lambda pairs_raw: (False, (str(pairs_raw),), stamp[0]))
    monkeypatch.setattr(analyzer, "_load_state_handles", handles)
    monkeypatch.setattr(analyzer, "_merge_states", lambda hs, features: dict(hs[0]["state"]))
    monkeypatch.setattr(analyzer, "_cfg", lambda: {"pairs": []})
    monkeypatch.setattr(analyzer, "_analysis_context", lambda state, cfg: object())
    monkeypatch.setattr(analyzer, "_analysis_pair_ids", lambda pairs_raw: [str(pairs_raw)])
    analyzer._clear_analyzer_caches()
    yield calls, stamp
    analyzer._clear_analyzer_caches()


def test_parallel_requests_share_one_state_load(loads) -> None:
    calls, _ = loads
    results = []
    threads = [threading.Thread(target=lambda: results.append(analyzer._load_analysis_state("p1")[0])) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(5)
    assert calls == ["p1"]
    assert len(results) == 3 and all(result is results[0] for result in results)


def test_each_pair_keeps_its_own_entry(loads) -> None:
    calls, _ = loads
    first = analyzer._load_analysis_state("p1")[0]
    analyzer._load_analysis_state("p2")
    assert analyzer._load_analysis_state("p1")[0] is first
    assert calls == ["p1", "p2"]


def test_changed_data_loads_fresh_and_drops_old_entries(loads) -> None:
    calls, stamp = loads
    analyzer._load_analysis_state("p1")
    analyzer._load_analysis_state("p2")
    stamp[0] = "v2"
    fresh = analyzer._load_analysis_state("p1")[0]
    assert fresh["stamp"] == "v2"
    assert calls == ["p1", "p2", "p1"]
    assert list(analyzer._STATE_CACHE) == [(False, ("p1",), "v2")]


def test_cache_stays_bounded(loads) -> None:
    for index in range(analyzer._STATE_CACHE_MAX + 3):
        analyzer._load_analysis_state(f"p{index}")
    assert len(analyzer._STATE_CACHE) <= analyzer._STATE_CACHE_MAX
