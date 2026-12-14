# tests/test_wetrakr_rewatch_writes.py
# CrossWatch - WeTrakr allow_rewatch writes, show fallback, same watch window and status reads
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace

import pytest

from cw_platform.status_mapping import Status
from providers.sync._mod_WETRAKR import OPS
from providers.sync.wetrakr import _common as common, _status
from test_wetrakr_status_mapping import server
from test_wetrakr_sync import EPISODE, MOVIE, WHEN, Response, env, item

TVDB_ONLY = {"type": "episode", "title": "Pilot", "ids": {"tvdb": "999"}, "show_ids": {"tmdb": "1396"},
             "season": 1, "episode": 1, "watched_at": WHEN}


def posts(env):
    return [kwargs["json"] for method, path, kwargs in env.server.calls if method == "POST" and path == "/sync/tracking"]


@pytest.mark.parametrize("rewatches", [False, True])
def test_history_writes_say_whether_a_rewatch_is_meant(env, rewatches):
    if rewatches:
        env.view["_cw_history_rewatches"] = True
    assert env.adapter.add("history", [item(MOVIE, WHEN)])["ok"]
    assert [write["allow_rewatch"] for write in posts(env)] == [rewatches]
    env.server.calls.clear()
    assert env.adapter.add("watchlist", [item(MOVIE)])["ok"]
    assert all("allow_rewatch" not in write for write in posts(env))


def test_same_watch_and_already_watched_answers_are_held_not_rejected():
    errored = {"episodes": [
        {"error": "Already added! A play within the hour counts as the same watch"},
        {"error": "Already added! A play on the same day counts as the same watch"},
        {"error": "Already watched! Send allow_rewatch: true to add another play"},
        {"error": "Already added!"},
        {"error": "Invalid"},
    ]}
    assert common._write_errors(errored) == {"episodes": [{"error": "Invalid"}]}


def unknown_episode_ids(env):
    def hook(method, path, kwargs):
        if method == "POST" and path == "/sync/tracking" and "episodes" in kwargs["json"]:
            env.server.bump()
            return Response({"added": {"total": 0}, "notFound": {"episodes": deepcopy(kwargs["json"]["episodes"])}})
        return None

    env.server.hook = hook


def test_episode_ids_unknown_to_wetrakr_are_retried_by_show_and_number(env):
    unknown_episode_ids(env)
    result = env.adapter.add("history", [TVDB_ONLY])
    assert result["ok"] and len(result["confirmed_keys"]) == 1
    first, second = posts(env)
    assert first["episodes"][0]["ids"] == {"tvdb": 999}
    assert second == {"shows": [{"ids": {"tmdb": 1396}, "seasons": [{"number": 1, "episodes": [
        {"number": 1, "status": "watched", "tracked_at": WHEN}]}]}], "allow_rewatch": False}
    assert len(env.server.history) == 1


def test_known_episode_ids_are_not_retried(env):
    result = env.adapter.add("history", [item(EPISODE, WHEN)])
    assert result["ok"] and len(posts(env)) == 1


def test_interactive_apply_accepts_the_show_retry(env, monkeypatch):
    from cw_platform.interactive_reads import ReviewReads, use_review_reads

    reads = ReviewReads()
    try:
        with use_review_reads(reads, collecting=True):
            env.adapter.build_index("history")
        original = common.request
        answers = [lambda body: {"added": {"total": 0}, "notFound": {"episodes": deepcopy(body["episodes"])}},
                   lambda body: {"added": {"total": 1}}]
        sent = []

        def request(adapter, method, path, **kwargs):
            if method == "POST":
                sent.append(kwargs["json"])
                return Response(answers[len(sent) - 1](kwargs["json"]))
            return original(adapter, method, path, **kwargs)

        monkeypatch.setattr(common, "request", request)
        with use_review_reads(reads):
            result = env.adapter.add("history", [TVDB_ONLY])
    finally:
        reads.close()
    assert len(sent) == 2 and "shows" in sent[1]
    assert result["ok"] and not result["unresolved"] and len(result["confirmed_keys"]) == 1


def test_interactive_apply_rejects_a_failed_show_retry(env, monkeypatch):
    from cw_platform.interactive_reads import ReviewReads, use_review_reads

    reads = ReviewReads()
    try:
        with use_review_reads(reads, collecting=True):
            env.adapter.build_index("history")
        original = common.request

        def request(adapter, method, path, **kwargs):
            if method == "POST":
                group = "episodes" if "episodes" in kwargs["json"] else "shows"
                return Response({"added": {"total": 0}, "notFound": {group: deepcopy(kwargs["json"][group])}})
            return original(adapter, method, path, **kwargs)

        monkeypatch.setattr(common, "request", request)
        with use_review_reads(reads):
            result = env.adapter.add("history", [TVDB_ONLY])
    finally:
        reads.close()
    assert [row["reason"] for row in result["unresolved"]] == ["write_partially_rejected"]


def test_same_watch_window_skips_plays_wetrakr_already_has(env):
    env.view["_cw_history_rewatches"] = True
    env.server.play(EPISODE, WHEN)
    near = item(EPISODE, "2026-09-15T21:39:53Z")
    midnight = item(EPISODE, "2026-09-15T00:00:00Z")
    later = item(EPISODE, "2026-09-16T10:09:53Z")
    movie = item(MOVIE, WHEN)
    kept, merged = OPS.same_watch_adds(env.view, [near, midnight, later, movie], feature="history")
    assert merged == [near, midnight]
    assert kept == [later, movie]
    assert not posts(env)


def test_same_watch_window_needs_rewatch_mode(env):
    env.server.play(EPISODE, WHEN)
    items = [item(EPISODE, "2026-09-15T21:39:53Z")]
    assert OPS.same_watch_adds(env.view, items, feature="history") == (items, [])
    assert OPS.same_watch_adds(env.view, items, feature="watchlist") == (items, [])


def tracking_rows_with_progress(server, favorite):
    def hook(method, path, kwargs):
        if method != "GET" or not path.startswith("/sync/tracking/") or "/history/" in path or "/playing/" in path:
            return None
        rows = []
        for row in server.lists.get(path, []):
            last = {"status": server.statuses[row["id"]], "tracked_at": "now", "progress_percent": 0}
            if last["status"] == "watching":
                last.update(progress=25, episodes_watched=5, minutes_left=600)
            rows.append({**row, "interactions": {"user": {"tracking": {"last": last}, "favorite": {"value": favorite[0]}}}})
        page = kwargs["params"]["page"]
        return SimpleNamespace(json=lambda: deepcopy(rows[page - 1:page]), headers={
            "X-Pagination-Page": str(page), "X-Pagination-Page-Count": str(max(1, len(rows))),
            "X-Pagination-Item-Count": str(len(rows)),
        })

    server.hook = hook


def test_status_write_is_not_flagged_for_progress_fields_that_follow_the_status(server):
    favorite = [True]
    tracking_rows_with_progress(server, favorite)
    before = server.adapter.read()["show:1"]
    server.adapter.write(before, Status.DROPPED)
    after = server.adapter.read()["show:1"]
    assert after.observation.status == Status.DROPPED
    assert after.observation.protected_token == before.observation.protected_token
    favorite[0] = False
    server.activity = "favorite changed"
    assert server.adapter.read()["show:1"].observation.protected_token != after.observation.protected_token


def test_status_reads_only_the_lists_whose_activity_moved(server):
    acts = {"all": "t1", "movies": {"all": "t1", "last_tracking_dropped_at": "a"},
            "shows": {"all": "t1", "last_tracking_watching_at": "a", "last_tracking_removed_at": "a"},
            "episodes": {"all": "t1"}, "ratings": {"all": "r1"}, "notes": {"all": "n1"}}
    server.hook = lambda method, path, kwargs: SimpleNamespace(json=lambda: deepcopy(acts)) if path == "/sync/last_activities" else None
    status_lists = {"/sync/ratings/all", "/sync/notes/all"}

    def reads():
        server.calls.clear()
        _status._SNAPSHOTS.clear()
        result = server.adapter.read()
        return result, {path for _, path, _ in server.calls if path in status_lists or (
            path.startswith("/sync/tracking/") and "/history/" not in path and "/playing/" not in path)}

    airing = {"/sync/tracking/watching/shows", "/sync/tracking/waiting/shows"}
    first, _ = reads()
    again, read = reads()
    assert again == first and read == airing
    acts["all"] = acts["shows"]["all"] = "t2"
    acts["shows"]["last_tracking_watching_at"] = "b"
    assert reads()[1] == airing
    acts["all"] = acts["shows"]["all"] = "t3"
    acts["shows"]["last_tracking_removed_at"] = "b"
    assert reads()[1] == {f"/sync/tracking/{state}/shows" for state in ("planning", "watching", "hold", "dropped", "waiting", "watched")}
    acts["all"] = "t4"
    acts["ratings"] = {"all": "r2"}
    assert reads()[1] == airing | {"/sync/ratings/all"}


def test_status_lists_without_activity_times_are_always_read(server):
    server.adapter.read()
    server.calls.clear()
    _status._SNAPSHOTS.clear()
    server.adapter.read()
    assert any(path == "/sync/tracking/watching/shows" for _, path, _ in server.calls)
