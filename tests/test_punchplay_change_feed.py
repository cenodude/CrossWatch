# tests/test_punchplay_change_feed.py
# CrossWatch - PunchPlay change feed mirror, per-title status tokens and the same watch window.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from copy import deepcopy
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform.log_context import log_run_id
from providers.sync.punchplay import _common


class Resp:
    def __init__(self, payload, status=200):
        self.status_code = status
        self._payload = payload
        self.text = json.dumps(payload)
        self.headers = {}

    def json(self):
        return self._payload


class Account:
    def __init__(self, changes=None, snapshots=None):
        self.changes = list(changes or [])
        self.snapshots = snapshots or {}
        self.calls = []

    def __call__(self, adapter, method, url, **kwargs):
        params = dict(kwargs.get("params") or {})
        self.calls.append((url.rsplit("/", 1)[-1], params.get("resource") or params.get("cursor")))
        if url == _common.URL_SYNC_CHANGES:
            return self.changes.pop(0)
        rows = deepcopy(self.snapshots[params["resource"]])
        return Resp({"items": rows, "hasMore": False, "nextAfter": None, "resource": params["resource"]})


def page(changes, cursor, reset=False):
    return Resp({"changes": changes, "hasMore": False, "nextCursor": cursor, "resetRequired": reset,
                 "resources": list(_common.SNAPSHOT_RESOURCES)})


def change(resource, rid, data=None):
    return {"cursor": "c", "resource": resource, "resourceId": str(rid), "operation": "upsert" if data else "delete",
            "changedAt": "2026-12-13T21:04:35.410Z", "data": data}


ROW = {"id": 1012924, "tmdbId": 19849, "kind": "show", "scope": "title", "showStatus": None, "updatedAt": "2026-12-13T20:23:01.496Z"}


@pytest.fixture
def feed(monkeypatch, tmp_path):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(_common, "_FEED_RUNS", {})
    monkeypatch.setattr(_common, "_WRITTEN", {})
    monkeypatch.setattr(_common, "_WRITE_GEN", {})
    adapter = SimpleNamespace(config={"punchplay": {"access_token": "at", "user_id": "7", "scope": "history:read"}}, instance_id="default")

    def run(account, name, resource="interaction"):
        monkeypatch.setattr(_common, "punchplay_request", account)
        token = log_run_id.set(name)
        try:
            return [row for rows in _common.resource_pages(adapter, resource, feature="ratings") for row in rows]
        finally:
            log_run_id.reset(token)

    return SimpleNamespace(adapter=adapter, run=run, path=tmp_path)


def test_first_read_opens_a_cursor_then_takes_one_snapshot(feed):
    account = Account([page([], "c1", reset=True)], {"interaction": [ROW]})

    assert feed.run(account, "run-1") == [ROW]
    assert account.calls == [("changes", None), ("snapshot", "interaction")]
    stored = json.loads(next((feed.path / "punchplay").glob("feed.*.json")).read_text(encoding="utf-8"))
    assert stored["cursor"] == "c1" and stored["resources"]["interaction"] == {"1012924": ROW}


def test_later_runs_read_only_the_changes_and_match_the_snapshot_form(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW, {**ROW, "id": 5, "tmdbId": 5}]}), "run-1")
    dropped = {**ROW, "showStatus": "DROPPED", "updatedAt": "2026-12-13T21:04:35.4"}
    account = Account([page([change("interaction", 1012924, dropped), change("interaction", 5), change("history", 9, {"id": 9})], "c2")])

    rows = feed.run(account, "run-2")

    assert account.calls == [("changes", "c1")]
    assert rows == [{**ROW, "showStatus": "DROPPED", "updatedAt": "2026-12-13T21:04:35.400Z"}]
    assert feed.run(Account([page([], "c3")]), "run-3") == rows


def test_one_run_reads_the_feed_once(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW], "history": []}), "run-1")
    account = Account([page([], "c2")], {"history": []})

    feed.run(account, "run-2")
    feed.run(account, "run-2")
    feed.run(account, "run-2", resource="history")
    assert account.calls == [("changes", "c1"), ("snapshot", "history")]


def test_the_rest_of_a_run_reads_the_feed_file_and_keeps_no_rows_in_memory(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    account = Account([page([], "c2"), page([], "c3")])

    assert feed.run(account, "run-2") == [ROW]
    assert all(isinstance(part, str) for marker in _common._FEED_RUNS.values() for part in marker)
    path = next((feed.path / "punchplay").glob("feed.*.json"))
    stored = json.loads(path.read_text(encoding="utf-8"))
    stored["resources"]["interaction"]["1012924"]["rating"] = 4
    path.write_text(json.dumps(stored), encoding="utf-8")
    assert feed.run(account, "run-2")[0]["rating"] == 4

    stored["cursor"] = "old"
    path.write_text(json.dumps(stored), encoding="utf-8")
    feed.run(account, "run-2")
    assert account.calls == [("changes", "c1"), ("changes", "old")]


def test_reads_after_an_own_write_skip_the_lagging_feed(feed, monkeypatch):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    token = log_run_id.set("run-2")
    try:
        _common.feed_written(feed.adapter)
    finally:
        log_run_id.reset(token)
    account = Account([page([change("interaction", 1012924, {**ROW, "rating": 8})], "c2")], {"interaction": [{**ROW, "rating": 8}]})

    assert feed.run(account, "run-2")[0]["rating"] == 8
    assert account.calls == [("snapshot", "interaction")]

    monkeypatch.setattr(_common.time, "monotonic", lambda: 10 ** 9)
    assert feed.run(account, "run-3")[0]["rating"] == 8
    assert account.calls[-1] == ("changes", "c1")


def write(feed, name):
    token = log_run_id.set(name)
    try:
        _common.feed_written(feed.adapter)
    finally:
        log_run_id.reset(token)


def test_a_snapshot_after_an_own_write_serves_the_rest_of_the_run_until_the_next_write(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    write(feed, "run-2")
    account = Account(snapshots={"interaction": [ROW], "history": [{"id": 9}]})

    first = feed.run(account, "run-2")
    first[0]["rating"] = 3
    assert feed.run(account, "run-2") == [ROW]
    assert feed.run(account, "run-2", resource="history") == [{"id": 9}]
    assert feed.run(account, "run-2", resource="history") == [{"id": 9}]
    assert account.calls == [("snapshot", "interaction"), ("snapshot", "history")]
    assert len(list((feed.path / "punchplay").glob("written.*.json"))) == 2

    write(feed, "run-2")
    assert not list((feed.path / "punchplay").glob("written.*.json"))
    account.snapshots["interaction"] = [{**ROW, "rating": 8}]
    assert feed.run(account, "run-2")[0]["rating"] == 8
    assert feed.run(account, "run-3")[0]["rating"] == 8
    assert account.calls[2:] == [("snapshot", "interaction"), ("snapshot", "interaction")]


def test_kept_rows_leave_the_disk_when_the_sync_ends(feed):
    from cw_platform import memory_release

    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    write(feed, "run-2")
    account = Account(snapshots={"interaction": [ROW]})
    feed.run(account, "run-2")
    assert list((feed.path / "punchplay").glob("written.*.json"))

    memory_release._CACHES["punchplay_written"]()

    assert not list((feed.path / "punchplay").glob("written.*.json"))
    assert list((feed.path / "punchplay").glob("feed.*.json"))
    assert feed.run(account, "run-2") == [ROW]
    assert account.calls == [("snapshot", "interaction"), ("snapshot", "interaction")]


def test_a_write_during_a_snapshot_keeps_the_rows_out_of_the_run(feed, monkeypatch):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    write(feed, "run-2")
    account = Account(snapshots={"interaction": [ROW]})
    monkeypatch.setattr(_common, "punchplay_request", account)
    token = log_run_id.set("run-2")
    try:
        for _ in _common.resource_pages(feed.adapter, "interaction", feature="ratings"):
            _common.feed_written(feed.adapter)
    finally:
        log_run_id.reset(token)

    feed.run(account, "run-2")
    assert account.calls == [("snapshot", "interaction"), ("snapshot", "interaction")]


def test_a_snapshot_read_that_stops_early_leaves_no_file_behind(feed, monkeypatch):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    write(feed, "run-2")
    account = Account(snapshots={"interaction": [ROW]})
    monkeypatch.setattr(_common, "punchplay_request", account)
    token = log_run_id.set("run-2")
    try:
        pages: Any = _common.resource_pages(feed.adapter, "interaction", feature="ratings")
        next(pages)
        pages.close()
    finally:
        log_run_id.reset(token)

    assert not list((feed.path / "punchplay").glob("written.*"))
    assert feed.run(account, "run-2") == [ROW]
    assert [path.name.endswith(".json") for path in (feed.path / "punchplay").glob("written.*")] == [True]


def test_reads_without_a_run_keep_the_direct_snapshot_after_a_write(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    write(feed, "")
    account = Account(snapshots={"interaction": [ROW]})

    feed.run(account, "")
    feed.run(account, "")
    assert account.calls == [("snapshot", "interaction"), ("snapshot", "interaction")]


def test_reset_or_a_broken_feed_rebuilds_from_snapshots(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    changed = {**ROW, "rating": 9}
    reset = Account([page([], "c9", reset=True)], {"interaction": [changed]})
    assert feed.run(reset, "run-2") == [changed]
    assert reset.calls == [("changes", "c1"), ("snapshot", "interaction")]

    broken = Account([Resp({"unexpected": True}), page([], "c10", reset=True)], {"interaction": [ROW]})
    assert feed.run(broken, "run-3") == [ROW]
    assert broken.calls == [("changes", "c9"), ("changes", None), ("snapshot", "interaction")]


class Revoked(Account):
    def __call__(self, adapter, method, url, **kwargs):
        if url == _common.URL_SYNC_CHANGES:
            return super().__call__(adapter, method, url, **kwargs)
        self.calls.append(("snapshot", None))
        return Resp({"error": "invalid_token"}, status=401)


def test_auth_failures_are_not_hidden_by_the_snapshot_fallback(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    with pytest.raises(_common.PunchPlayError):
        feed.run(Revoked([Resp({"error": "invalid_token"}, status=401)]), "run-2")


def test_a_feed_outage_falls_back_to_the_snapshot_and_keeps_the_cursor(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    account = Account([Resp({"error": "down"}, status=503), Resp({"error": "down"}, status=503)], {"interaction": [ROW]})

    assert feed.run(account, "run-2") == [ROW]
    assert account.calls[-1] == ("snapshot", "interaction")
    stored = json.loads(next((feed.path / "punchplay").glob("feed.*.json")).read_text(encoding="utf-8"))
    assert stored["cursor"] == "c1"


def test_invalid_feed_data_falls_back_to_the_snapshot_and_drops_the_cursor(feed):
    feed.run(Account([page([], "c1", reset=True)], {"interaction": [ROW]}), "run-1")
    account = Account([Resp({"unexpected": True}), Resp({"unexpected": True})], {"interaction": [ROW]})

    assert feed.run(account, "run-2") == [ROW]
    assert account.calls[-1] == ("snapshot", "interaction")
    assert not list((feed.path / "punchplay").glob("feed.*.json"))


def test_accounts_without_an_id_keep_the_direct_snapshot(monkeypatch, tmp_path):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    account = Account(snapshots={"interaction": [ROW]})
    monkeypatch.setattr(_common, "punchplay_request", account)
    adapter = SimpleNamespace(config={"punchplay": {"access_token": "at"}}, instance_id="default")

    assert [row for rows in _common.resource_pages(adapter, "interaction", feature="ratings") for row in rows] == [ROW]
    assert account.calls == [("snapshot", "interaction")]
    assert not (tmp_path / "punchplay").exists()


def test_a_status_token_only_follows_plays_of_its_own_title(monkeypatch):
    from providers.sync.punchplay import _status as module
    interactions = [{"id": 1, "tmdbId": 37854, "kind": "show", "scope": "title", "showStatus": "WATCHING"},
                    {"id": 2, "tmdbId": 550, "kind": "movie", "scope": "title", "showStatus": "WATCHED"}]
    snapshots = {"interaction": interactions, "playback": [],
                 "history": [{"id": 7287415, "type": "episode", "tmdbId": 37854, "showTmdbId": 37854, "season": 1, "episode": 1,
                              "watchedAt": "1999-10-20T12:00:00.000Z"}]}
    monkeypatch.setattr(module.StatusAdapter, "adapter", lambda self: object())
    monkeypatch.setattr(module, "resource_pages", lambda adapter, resource, **kwargs: iter([deepcopy(snapshots[resource])]))
    monkeypatch.setattr(module, "build_index", lambda adapter: {})
    adapter = module.StatusAdapter({})
    before = adapter.read()

    snapshots["history"].append({"id": 9, "type": "movie", "tmdbId": 603, "watchedAt": "2026-12-13T20:00:00.000Z"})
    after = adapter.read()
    assert after["show:37854"].observation.protected_token == before["show:37854"].observation.protected_token
    assert after["movie:550"].observation.protected_token == before["movie:550"].observation.protected_token

    snapshots["playback"].append({"id": 3, "type": "movie", "tmdbId": 550, "progress": 0.4})
    snapshots["history"].append({"id": 10, "type": "episode", "tmdbId": 37854, "showTmdbId": 37854, "season": 1, "episode": 2,
                                 "watchedAt": "2026-12-13T20:00:00.000Z"})
    changed = adapter.read()
    assert changed["show:37854"].observation.protected_token != after["show:37854"].observation.protected_token
    assert changed["movie:550"].observation.protected_token != after["movie:550"].observation.protected_token


def test_episode_rows_without_a_show_id_never_borrow_their_own_tmdb_id():
    from providers.sync.punchplay._status import _title_of
    assert _title_of({"type": "episode", "tmdbId": 1234567}) is None
    assert _title_of({"type": "season", "tmdbId": 99}) is None
    assert _title_of({"type": "episode", "tmdbId": 1234567, "showTmdbId": 37854}) == ("show", "37854")
    assert _title_of({"kind": "show", "tmdbId": 37854}) == ("show", "37854")


def episode(show, season, number, watched_at):
    return {"type": "episode", "show_ids": {"tmdb": show}, "ids": {}, "season": season, "episode": number, "watched_at": watched_at}


def test_plays_within_twelve_hours_of_a_known_play_are_one_watch(monkeypatch):
    from providers.sync.punchplay import _history
    known = {"a": episode("37854", 1, 1, "2026-02-26T20:33:00.000Z"), "b": {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-03-01T10:00:00.000Z"}}
    monkeypatch.setattr(_history, "build_index", lambda adapter: deepcopy(known))
    adapter = SimpleNamespace(config={"_cw_history_rewatches": True})
    items = [episode(37854, 1, 1, "2026-02-26T09:00:00Z"), episode("37854", 1, 1, "2026-02-27T20:00:00Z"),
             episode("37854", 1, 1, "2026-02-28T01:00:00Z"), episode("37854", 1, 2, "2026-02-26T20:40:00Z"),
             {"type": "movie", "ids": {"tmdb": 550, "imdb": "tt0137523"}, "watched_at": "2026-03-01T21:59:00Z"},
             {"type": "movie", "ids": {"imdb": "tt0137523"}, "watched_at": "2026-03-01T10:00:00Z"}]

    kept, merged = _history.same_watch_adds(adapter, items, 12 * 3600)

    assert merged == [items[0], items[2], items[4]]
    assert kept == [items[1], items[3], items[5]]
    assert _history.same_watch_adds(SimpleNamespace(config={}), items, 12 * 3600) == (items, [])


def test_the_sync_hook_only_handles_history(monkeypatch):
    from providers.sync import _mod_PUNCHPLAY
    seen = []
    monkeypatch.setattr(_mod_PUNCHPLAY.feat_history, "same_watch_adds", lambda adapter, items, window: seen.append(window) or (items[:1], items[1:]))
    items = [{"type": "movie"}, {"type": "movie"}]

    assert _mod_PUNCHPLAY.OPS.same_watch_adds({}, items, feature="ratings") == (items, [])
    assert _mod_PUNCHPLAY.OPS.same_watch_adds({}, items, feature="history") == (items[:1], items[1:])
    assert seen == [12 * 3600]
