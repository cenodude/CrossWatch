# tests/test_mdblist_activity_gates.py
# CrossWatch - MDBList reads gated on last_activities, larger status pages and reused progress snapshots
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from cw_platform.orchestrator._reviewed import issue_run_id
from cw_platform.status_mapping import Status
from providers.sync.mdblist import _common, _history as history, _progress
from tests.test_mdblist_status_mapping import server

OLD = "2026-01-01T00:00:00Z"
NEWER = "2026-01-02T00:00:00Z"


@pytest.fixture(autouse=True)
def state_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)


def test_status_pages_ask_for_a_thousand_rows():
    seen = []

    def get(url, params):
        seen.append(params)
        return SimpleNamespace(raise_for_status=lambda: None, headers={},
                               json=lambda: {"shows": [], "pagination": {"total": 0, "has_more": False}})

    _common.status_pages(SimpleNamespace(get=get), "/sync/watched")
    assert seen == [{"limit": 1000}]


def _events_remote(monkeypatch, acts):
    calls = []
    snapshot = {"movies": [{"play_id": 1, "watched_at": "2025-12-01T00:00:00.000Z", "movie": {"ids": {"tmdb": 70667}}}],
                "episodes": [], "pagination": {"has_more": False}}

    def request(adapter, method, url, **kwargs):
        calls.append(url)
        return SimpleNamespace(status_code=200, text=json.dumps(snapshot), json=lambda: snapshot)

    monkeypatch.setattr(history, "mdblist_request", request)
    adapter = SimpleNamespace(
        config={"_cw_history_rewatches": True, "mdblist": {"api_key": "acct", "history_write_delay_ms": 0}},
        instance_id="default", cfg=SimpleNamespace(timeout=1, max_retries=0),
        client=SimpleNamespace(session=object(), last_activities=lambda: dict(acts)))
    return adapter, calls


def test_rewatch_history_reuses_the_plays_read_while_stamps_are_unchanged(monkeypatch):
    acts = {"watched_at": OLD, "journal_at": OLD, "server_time": NEWER}
    adapter, calls = _events_remote(monkeypatch, acts)
    first = history.build_index(adapter)
    assert len(calls) == 1
    assert history.build_index(adapter) == first
    assert len(calls) == 1
    acts["journal_at"] = NEWER
    history.build_index(adapter)
    assert len(calls) == 2


def test_rewatch_history_rereads_until_the_newest_stamp_settles(monkeypatch):
    acts = {"watched_at": OLD, "journal_at": NEWER, "server_time": "2026-01-02T00:01:00Z"}
    adapter, calls = _events_remote(monkeypatch, acts)
    history.build_index(adapter)
    history.build_index(adapter)
    assert len(calls) == 2
    acts["server_time"] = "2026-01-02T00:02:00Z"
    history.build_index(adapter)
    history.build_index(adapter)
    assert len(calls) == 3


def test_own_history_write_drops_the_plays_cache(monkeypatch):
    acts = {"watched_at": OLD, "journal_at": OLD, "server_time": NEWER}
    adapter, calls = _events_remote(monkeypatch, acts)
    history.build_index(adapter)
    history.clear_titles(adapter, [])
    history.build_index(adapter)
    assert len(calls) == 2


def _list_calls(state):
    return [path for path, _ in state.calls if path not in {"/sync/last_activities"} and not path.startswith("/sync/state/")]


def test_status_lists_are_reused_but_native_state_is_always_fresh(server):
    server.activity = OLD
    server.adapter.read()
    lists = len(_list_calls(server))
    states = sum(1 for path, _ in server.calls if path.startswith("/sync/state/"))
    server.native[1]["watchlist"] = True
    rows = server.adapter.read()
    assert len(_list_calls(server)) == lists
    assert sum(1 for path, _ in server.calls if path.startswith("/sync/state/")) == 2 * states
    assert rows["show:1"].observation.native_status == "mdblist_status_watchlist_changed"


def test_status_lists_reread_when_stamps_move_or_after_own_write(server):
    server.activity = OLD
    before = server.adapter.read()["show:1"]
    lists = len(_list_calls(server))
    server.activity = NEWER
    server.adapter.read()
    assert len(_list_calls(server)) == 2 * lists
    server.adapter.write(before, Status.DROPPED)
    assert server.adapter.read()["show:1"].observation.status == Status.DROPPED
    assert len(_list_calls(server)) == 3 * lists


class _Playback:
    def __init__(self):
        self.gets = 0
        self.posts = []

    def get(self, url, **kwargs):
        self.gets += 1
        return SimpleNamespace(status_code=200, text="[]", json=lambda: [])

    def post(self, url, **kwargs):
        self.posts.append(url)
        return SimpleNamespace(status_code=200, text="{}", json=lambda: {})


def _progress_adapter():
    client = _Playback()
    client.BASE = "https://api.mdblist.com"
    return SimpleNamespace(client=client, cfg=SimpleNamespace(api_key="acct"), config={"mdblist": {"api_key": "acct"}})


def test_progress_reuses_the_run_snapshot_before_writing():
    adapter = _progress_adapter()
    token = issue_run_id.set("run-1")
    try:
        _progress.build_index(adapter)
        _progress.add(adapter, [], dry_run=True)
        assert adapter.client.gets == 1
    finally:
        issue_run_id.reset(token)
        _progress._SNAPSHOTS.clear()


def test_progress_reads_fresh_outside_a_sync_run():
    adapter = _progress_adapter()
    _progress.build_index(adapter)
    _progress.add(adapter, [], dry_run=True)
    assert adapter.client.gets == 2
    assert not _progress._SNAPSHOTS


def test_status_lists_ignore_unrelated_activity(server):
    server.activity = OLD
    calls = []
    real = server.client.get

    def get(url, **kwargs):
        response = real(url, **kwargs)
        if url.endswith("/sync/last_activities"):
            body = {**response.json(), "external_lists_updated_at": f"2026-01-01T00:00:{len(calls):02d}Z"}
            calls.append(1)
            return SimpleNamespace(json=lambda: dict(body), headers={}, raise_for_status=lambda: None)
        return response

    server.client.get = get
    server.adapter.read()
    lists = len(_list_calls(server))
    server.adapter.read()
    assert len(_list_calls(server)) == lists
