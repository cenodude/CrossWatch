# tests/test_summary_stream_idle.py
# CrossWatch - The run summary stream only rebuilds while idle when the sync log or run state moves
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import asyncio
import json
import sys
from types import SimpleNamespace
from typing import Any

import pytest

from api import syncAPI as sync


@pytest.fixture
def stream(monkeypatch):
    buffers = {"SYNC": []}
    procs: dict = {}
    runtime = SimpleNamespace(LOG_BUFFERS=buffers, LOG_NEXT_SEQ={"SYNC": 1}, RUNNING_PROCS=procs)
    state = {"running": False, "features": {"watchlist": {"added": 0}}}
    builds = []
    ticks = []
    signal = sync._summary_stream_signal
    monkeypatch.setattr(sync, "_summary_stream_signal", lambda: ticks.append(1) or signal())
    monkeypatch.setitem(sys.modules, "crosswatch", runtime)
    monkeypatch.setattr(sync, "_rt", lambda: (buffers, procs, None, None, None, None, None, lambda line: line))
    monkeypatch.setattr(sync, "_env", lambda: (lambda: {}, None))
    monkeypatch.setattr(sync, "_request_user", lambda request: None)
    monkeypatch.setattr(sync, "_summary_snapshot_for_response", lambda: json.loads(json.dumps(state)))
    monkeypatch.setattr(sync, "_hydrate_summary_spotlights_from_log", lambda *_: None)

    def scoped(cfg, request, snap):
        builds.append(snap)
        return snap

    monkeypatch.setattr(sync, "_scope_request_summary", scoped)
    request = SimpleNamespace(query_params={}, state=SimpleNamespace(), is_disconnected=lambda: asyncio.sleep(0, result=False))
    return SimpleNamespace(runtime=runtime, procs=procs, state=state, builds=builds, ticks=ticks, request=request)


def _run(stream, steps):
    async def scenario():
        response = await sync.api_run_summary_stream(stream.request)
        chunks: list[Any] = []

        async def consume():
            async for chunk in response.body_iterator:
                chunks.append(chunk)

        task = asyncio.create_task(consume())
        try:
            for wait, action in steps:
                await asyncio.sleep(wait)
                action(chunks)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        return chunks

    return asyncio.run(scenario())


def test_idle_stream_skips_rebuilds_until_the_sync_log_moves(stream):
    seen = {}

    def bump(chunks):
        seen["idle_builds"] = len(stream.builds)
        seen["idle_ticks"] = len(stream.ticks)
        seen["idle_chunks"] = len(chunks)
        stream.state["features"]["watchlist"]["added"] = 1
        stream.runtime.LOG_NEXT_SEQ["SYNC"] += 1

    chunks = _run(stream, [(1.2, bump), (0.6, lambda chunks: None)])
    assert seen["idle_ticks"] >= 2
    assert seen["idle_builds"] == 1
    assert seen["idle_chunks"] == 1
    assert len(stream.builds) == 2
    assert json.loads(chunks[-1].removeprefix("data: "))["features"]["watchlist"]["added"] == 1


def test_running_sync_rebuilds_every_tick(stream):
    stream.procs["SYNC"] = SimpleNamespace(is_alive=lambda: True)
    _run(stream, [(1.2, lambda chunks: None)])
    assert len(stream.ticks) >= 3
    assert len(stream.builds) >= len(stream.ticks) - 1


def test_busy_summary_rebuilds_every_tick_without_a_sync_thread(stream):
    stream.state["running"] = True
    _run(stream, [(1.2, lambda chunks: None)])
    assert len(stream.ticks) >= 3
    assert len(stream.builds) >= len(stream.ticks) - 1


def test_idle_stream_still_rechecks_on_the_safety_interval(stream, monkeypatch):
    monkeypatch.setattr(sync, "_SUMMARY_STREAM_IDLE_SEC", 0.5)
    _run(stream, [(1.3, lambda chunks: None)])
    assert len(stream.builds) >= 2
    assert len(stream.builds) < len(stream.ticks)


def test_unknown_runtime_keeps_the_old_rate(stream, monkeypatch):
    monkeypatch.setitem(sys.modules, "crosswatch", SimpleNamespace(LOG_BUFFERS={"SYNC": []}, LOG_NEXT_SEQ={"SYNC": 1}))
    _run(stream, [(1.2, lambda chunks: None)])
    assert len(stream.ticks) >= 3
    assert len(stream.builds) >= len(stream.ticks) - 1
