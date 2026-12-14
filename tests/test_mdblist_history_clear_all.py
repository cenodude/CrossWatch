# tests/test_mdblist_history_clear_all.py
# CrossWatch - MDBList history clears for the provider cleanup tool and Hub removals
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync import _mod_MDBLIST
from providers.sync.mdblist import _common, _history as history


def adapter():
    return SimpleNamespace(
        config={"mdblist": {"auth_method": "api_key", "api_key": "k"}},
        instance_id="default",
        cfg=SimpleNamespace(timeout=1, max_retries=0),
        client=SimpleNamespace(session=object()),
    )


class Remote:
    def __init__(self, movies, episodes, *, hidden=(), stuck=(), stale=False, bare=(), lagging=(), failing=()):
        self.plays = [{"play_id": 1000 + i, "movie": {"ids": {"tmdb": m}}} for i, m in enumerate(movies)]
        self.plays += [{"play_id": 5000 + i, "episode": {"ids": {"tmdb": e}, "season": 1, "show": {"ids": {"tmdb": s}}}} for i, (s, e) in enumerate(episodes)]
        self.lagging = set(lagging)
        self.failing = set(failing)
        self.sinces = []
        self.saved: list[Any] = []
        self.bare = set(bare)
        self.hidden = set(hidden)
        self.stuck = set(stuck)
        self.stale = stale
        self.deleted = []
        self.posts = []
        self.plays_reads = 0

    def watched(self):
        movies = sorted({p["movie"]["ids"]["tmdb"] for p in self.plays if "movie" in p} | self.bare)
        shows = sorted({p["episode"]["show"]["ids"]["tmdb"] for p in self.plays if "episode" in p})
        return {"movies": [{"movie": {"ids": {"tmdb": m}}} for m in movies], "shows": [{"show": {"ids": {"tmdb": s}}} for s in shows]}

    def read(self, params):
        if params.get("plays") != "all":
            return self.watched()
        self.plays_reads += 1
        self.sinces.append(params.get("since"))
        rows = [p for p in self.plays if self.plays_reads > 1 or p["play_id"] not in self.hidden]
        if self.stale and self.plays_reads == 2:
            rows += self.deleted
        return {"movies": [p for p in rows if "movie" in p], "episodes": [p for p in rows if "episode" in p]}

    def write(self, path, payload):
        self.posts.append((path, payload))
        if path == "/sync/watched/remove":
            self.bare -= {ref["ids"]["tmdb"] for ref in payload.get("movies") or []}
            return {}
        if path == "/sync/watched/plays/remove":
            gone = set(payload["play_ids"]) - self.stuck
            self.deleted += [p for p in self.plays if p["play_id"] in gone]
            self.plays = [p for p in self.plays if p["play_id"] not in gone]
            return {"removed": sorted(gone), "not_found": []}
        kind, tmdb = payload["mediatype"], payload["id"]
        if tmdb in self.failing:
            return None

        def scoped(p):
            episode = p.get("episode", {})
            if kind == "movie":
                return p.get("movie", {}).get("ids", {}).get("tmdb") == tmdb
            if kind == "episode":
                return episode.get("ids", {}).get("tmdb") == tmdb
            if kind == "season" and episode.get("season") != payload["season"]:
                return False
            return episode.get("show", {}).get("ids", {}).get("tmdb") == tmdb

        before = len(self.plays)
        self.plays = [p for p in self.plays if not scoped(p) or p["play_id"] in self.stuck | self.lagging]
        return {"removed_count": before - len(self.plays)}

    def request(self, _adapter, method, url, **kwargs):
        path = url.replace(history.BASE, "")
        if method == "GET":
            body = {**self.read(kwargs.get("params") or {}), "pagination": {"has_more": False}}
        else:
            body = self.write(path, kwargs.get("json") or {})
        status = 500 if body is None else 200
        return SimpleNamespace(status_code=status, text=json.dumps(body), json=lambda: body, headers={})


@pytest.fixture
def remote(tmp_path, monkeypatch):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    saved = []
    monkeypatch.setattr(history, "_save_cache", lambda items, **_k: saved.append(dict(items)))
    monkeypatch.setattr(history, "_mark_cache_stale", lambda: saved.append("stale"))

    def make(*args, **kwargs):
        server = Remote(*args, **kwargs)
        monkeypatch.setattr(history, "mdblist_request", server.request)
        server.saved = saved
        return server

    return make


def test_clear_all_removes_every_play_in_batches_without_extra_writes(remote, monkeypatch):
    server = remote(movies=list(range(1, 4)), episodes=[(70, 700), (70, 701), (80, 800)])
    monkeypatch.setattr(history, "WRITE_BATCH", 2)

    assert history.clear_all(adapter()) is True

    assert [path for path, _ in server.posts] == ["/sync/watched/plays/remove"] * 3
    assert not server.plays and server.watched() == {"movies": [], "shows": []}
    assert server.plays_reads == 2
    assert server.saved == [{}]


def test_plays_missed_by_a_lagging_read_are_cleared_per_title(remote):
    server = remote(movies=[1, 2], episodes=[(70, 700)], hidden={1001, 5000})

    assert history.clear_all(adapter()) is True

    clears = [payload for path, payload in server.posts if path == "/sync/watched/history/clear"]
    assert clears == [
        {"mediatype": "movie", "provider": "tmdb", "id": 2},
        {"mediatype": "show", "provider": "tmdb", "id": 70},
    ]
    assert not server.plays


def test_cached_rows_of_confirmed_removals_do_not_trigger_title_clears(remote):
    server = remote(movies=[1, 2, 3], episodes=[(70, 700)], stale=True)

    assert history.clear_all(adapter()) is True

    assert [path for path, _ in server.posts] == ["/sync/watched/plays/remove"]


def test_watched_status_without_plays_is_removed(remote):
    server = remote(movies=[1], episodes=[], bare=[9])

    assert history.clear_all(adapter()) is True

    assert ("/sync/watched/remove", {"movies": [{"ids": {"tmdb": 9}}]}) in server.posts
    assert server.watched() == {"movies": [], "shows": []}


def test_clear_all_reports_failure_when_plays_remain(remote):
    server = remote(movies=[1], episodes=[], stuck={1000})

    assert history.clear_all(adapter()) is False
    assert server.plays
    assert server.saved == ["stale"]


def test_module_clear_all_only_handles_history(monkeypatch):
    calls = []
    monkeypatch.setattr(_mod_MDBLIST.feat_history, "clear_all", lambda mod: calls.append(mod) or True)
    module: Any = SimpleNamespace(_is_enabled=lambda feature: True)

    assert _mod_MDBLIST.MDBLISTModule.clear_all(module, "history") is True
    assert _mod_MDBLIST.MDBLISTModule.clear_all(module, "ratings") is False
    assert calls == [module]


SHOW_70 = {"tmdb": 70, "tvdb": 7000}


def titles():
    return [
        {"type": "movie", "ids": {"tmdb": 1, "imdb": "tt1"}},
        {"type": "episode", "ids": {"tmdb": 700}, "show_ids": SHOW_70, "season": 1, "episode": 1},
        {"type": "show", "ids": {"tmdb": 80}},
        {"type": "movie", "ids": {"imdb": "tt9"}},
        {"type": "episode", "ids": dict(SHOW_70), "show_ids": SHOW_70, "season": 1, "episode": 2},
    ]


def test_clear_titles_clears_each_title_server_side(remote):
    server = remote(movies=[1, 2], episodes=[(70, 700), (70, 701), (80, 800), (80, 801)])

    result = history.clear_titles(adapter(), titles())

    assert [payload for path, payload in server.posts if path == "/sync/watched/history/clear"] == [
        {"mediatype": "movie", "provider": "tmdb", "id": 1},
        {"mediatype": "episode", "provider": "tmdb", "id": 700},
        {"mediatype": "show", "provider": "tmdb", "id": 80},
    ]
    assert result == {"ok": False, "cleared": 4, "fresh": 0, "unhandled": [3, 4]}
    assert sorted(p["play_id"] for p in server.plays) == [1001, 5001]
    assert server.sinces and all(server.sinces)


def test_season_title_is_cleared_by_show_and_season(remote):
    server = remote(movies=[], episodes=[(70, 700)])

    result = history.clear_titles(adapter(), [{"type": "season", "ids": {"tmdb": 99}, "show_ids": SHOW_70, "season": 1}])

    assert ("/sync/watched/history/clear", {"mediatype": "season", "provider": "tmdb", "id": 70, "season": 1}) in server.posts
    assert result["ok"] is True and not server.plays


def test_fresh_plays_missed_by_a_lagging_clear_are_removed_by_play_id(remote):
    server = remote(movies=[1, 2], episodes=[(70, 700)], lagging={1000, 5000})

    result = history.clear_titles(adapter(), titles()[:2])

    assert ("/sync/watched/plays/remove", {"play_ids": [1000, 5000]}) in server.posts
    assert result == {"ok": True, "cleared": 0, "fresh": 2, "unhandled": []}
    assert [p["play_id"] for p in server.plays] == [1001]


def test_failed_title_clear_is_left_for_the_play_by_play_path(remote):
    server = remote(movies=[1, 2], episodes=[], failing={2})

    result = history.clear_titles(adapter(), [{"type": "movie", "ids": {"tmdb": 1}}, {"type": "movie", "ids": {"tmdb": 2}}])

    assert result["unhandled"] == [1]
    assert [p["play_id"] for p in server.plays] == [1001]


def test_module_clear_titles_only_handles_history(monkeypatch):
    monkeypatch.setattr(_mod_MDBLIST.feat_history, "clear_titles", lambda mod, items: {"ok": True, "unhandled": []})
    module: Any = SimpleNamespace(_is_enabled=lambda feature: True)

    assert _mod_MDBLIST.MDBLISTModule.clear_titles(module, "history", []) == {"ok": True, "unhandled": []}
    assert _mod_MDBLIST.MDBLISTModule.clear_titles(module, "ratings", []) is None
