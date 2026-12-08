# tests/test_unresolved_run_summary.py
# CrossWatch - Run summaries list only unresolved items stored during that run
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time

import pytest

from cw_platform.id_map import canonical_key


def movie(tmdb="1318413", title="Pressure"):
    return {"type": "movie", "title": title, "ids": {"tmdb": tmdb}, "watched_at": "2026-09-12T14:47:58+00:00"}


def test_unresolved_items_since_skips_older_records(tmp_path, monkeypatch):
    from cw_platform.orchestrator import _unresolved as unresolved

    monkeypatch.setattr(unresolved, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_SCOPE", "cw2_since_test")
    old, new = movie("1", "Old"), movie("2", "New")
    unresolved.record_unresolved("SIMKL", "history", [old, new], hint="apply:add:no_confirmations_fallback")
    path = unresolved._pending_path("SIMKL", "history")
    data = json.loads(path.read_text("utf-8"))
    data["hints"][canonical_key(old)]["ts"] = int(time.time()) - 3600
    path.write_text(json.dumps(data), "utf-8")
    since = int(time.time()) - 60
    assert {row["key"] for row in unresolved.load_unresolved_items(since=since)} == {canonical_key(new)}
    assert {row["key"] for row in unresolved.load_unresolved_items()} == {canonical_key(old), canonical_key(new)}


@pytest.mark.parametrize("started", [None, 0])
def test_run_summary_without_run_items_or_start_lists_nothing(monkeypatch, started):
    from api import syncAPI
    from cw_platform.orchestrator import _unresolved as unresolved

    lines = []
    monkeypatch.setattr(syncAPI, "_sync_progress_ui", lines.append)
    monkeypatch.setattr(unresolved, "load_unresolved_items", lambda *a, **k: [{"key": "tmdb:1", "reason": "x", "item": movie("1", "Stale")}])
    monkeypatch.setitem(syncAPI.SUMMARY, "unresolved_items", [])
    monkeypatch.setitem(syncAPI.SUMMARY, "raw_started_ts", started)
    syncAPI._emit_unresolved_details(1)
    assert not lines


def test_run_summary_fallback_asks_only_for_this_run(monkeypatch):
    from api import syncAPI
    from cw_platform.orchestrator import _unresolved as unresolved

    seen = {}

    def load(*_a, since=None, **_k):
        seen["since"] = since
        return []

    monkeypatch.setattr(syncAPI, "_sync_progress_ui", lambda _line: None)
    monkeypatch.setattr(unresolved, "load_unresolved_items", load)
    monkeypatch.setitem(syncAPI.SUMMARY, "unresolved_items", [])
    monkeypatch.setitem(syncAPI.SUMMARY, "raw_started_ts", 1797000000.7)
    syncAPI._emit_unresolved_details(1)
    assert seen["since"] == 1797000000
