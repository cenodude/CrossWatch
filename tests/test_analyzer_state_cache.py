# tests/test_analyzer_state_cache.py
# CrossWatch - Analyzer state is shared while requests use it and released when they finish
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


def _hold(pairs_raw: str, results: list, gate: threading.Event | None = None) -> None:
    with analyzer._shared_state(pairs_raw):
        results.append(analyzer._load_analysis_state(pairs_raw)[0])
        if gate is not None:
            gate.wait(5)


def test_parallel_requests_share_one_state_load(loads) -> None:
    calls, _ = loads
    results: list = []
    threads = [threading.Thread(target=_hold, args=("p1", results)) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(5)
    assert calls == ["p1"]
    assert len(results) == 3 and all(result is results[0] for result in results)


def test_state_is_released_when_the_last_request_ends(loads) -> None:
    calls, _ = loads
    results: list = []
    _hold("p1", results)
    assert analyzer._STATE_CACHE == {}
    assert analyzer._STATE_USERS == {}
    _hold("p1", results)
    assert calls == ["p1", "p1"]


def test_a_load_outside_a_request_is_not_kept(loads) -> None:
    calls, _ = loads
    analyzer._load_analysis_state("p1")
    analyzer._load_analysis_state("p1")
    assert calls == ["p1", "p1"]
    assert analyzer._STATE_CACHE == {}


def test_changed_data_loads_fresh_while_shared(loads) -> None:
    calls, stamp = loads
    gate = threading.Event()
    results: list = []
    worker = threading.Thread(target=_hold, args=("p1", results, gate))
    worker.start()
    time.sleep(0.4)
    stamp[0] = "v2"
    with analyzer._shared_state("p1"):
        fresh = analyzer._load_analysis_state("p1")[0]
    gate.set()
    worker.join(5)
    assert fresh["stamp"] == "v2"
    assert calls == ["p1", "p1"]
    assert analyzer._STATE_CACHE == {}


def test_cache_stays_bounded(loads) -> None:
    gate = threading.Event()
    results: list = []
    workers = [threading.Thread(target=_hold, args=(f"p{index}", results, gate)) for index in range(analyzer._STATE_CACHE_MAX + 3)]
    for worker in workers:
        worker.start()
    time.sleep(0.5)
    assert len(analyzer._STATE_CACHE) <= analyzer._STATE_CACHE_MAX
    gate.set()
    for worker in workers:
        worker.join(5)
    assert analyzer._STATE_CACHE == {}
