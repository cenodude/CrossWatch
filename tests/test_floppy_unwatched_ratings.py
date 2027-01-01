# tests/test_floppy_unwatched_ratings.py
# CrossWatch - Ratings for episodes that are not watched on Floppy
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from api import maintenanceAPI
from cw_platform import capture_mode
from providers.sync.floppy import _common, _ratings
from tests.test_floppy_sync import AdapterStub, ResponseStub

EPISODES = re.compile(r"^media/tv/tmdb/(\d+)/(\d+)/episodes$")
DETAIL = re.compile(r"^media/tv/tmdb/(\d+)/(\d+)/(\d+)$")
SCORE = re.compile(r"^media/tv/tmdb/(\d+)/(\d+)/episodes/(\d+)/score$")


class Floppy:
    def __init__(self, *, tracked_seasons=(("22", 1),), watched=(), stores=True, reports=True):
        self.tracked_seasons = set(tracked_seasons)
        self.watched = set(watched)
        self.scores: dict[tuple[str, int, int], float] = {}
        self.stores = stores
        self.reports = reports
        self.fail_season_list = 0
        self.unlisted: set[tuple[str, int, int]] = set()
        self.calls: list[tuple[str, str, Any]] = []

    def get(self, route, default=None):
        method, path = route
        return lambda call: self.answer(method, path, call)

    def answer(self, method, path, call):
        self.calls.append((method, path, call.get("json")))
        if method == "PATCH" and (hit := SCORE.match(path)):
            place = (hit[1], int(hit[2]), int(hit[3]))
            if self.stores:
                if call["json"]["score"] is None:
                    self.scores.pop(place, None)
                else:
                    self.scores[place] = call["json"]["score"]
                    self.tracked_seasons.add(place[:2])
            return {"score": str(call["json"]["score"])}
        if hit := EPISODES.match(path):
            if self.fail_season_list:
                return ResponseStub(self.fail_season_list, {"detail": "no"})
            return {"results": [self.row(hit[1], int(hit[2]), n) for n in (1, 2, 3)], "pagination": {"total": 3}}
        if hit := DETAIL.match(path):
            return {"tracked": (hit[1], int(hit[2]), int(hit[3])) in self.watched}
        if path == "media/tv":
            rows = [{"item_id": f"tv/tmdb/{show}", "item": {"source": "tmdb", "media_id": show, "media_type": "tv", "title": "Show"}} for show, _ in sorted(self.tracked_seasons)]
            return {"results": rows, "pagination": {"total": len(rows)}}
        if path == "media/episode":
            rows = [{"item_id": f"tv/tmdb/{s}/{n}/{e}", "score": score, "item": {"title": "Show"}} for (s, n, e), score in self.scores.items() if (s, n, e) in self.watched - self.unlisted]
            return {"results": rows, "pagination": {"total": len(rows)}}
        if path in {"media/movie", "media/season", "media/anime"}:
            return {"results": [], "pagination": {"total": 0}}
        return ResponseStub(404, {"detail": "not found"})

    def row(self, show, season, episode):
        place = (show, season, episode)
        row = {"item_id": f"tv/tmdb/{show}/{season}/{episode}", "item": {"episode_number": episode, "title": "Episode name"}, "tracked": place in self.watched, "score": None}
        if self.reports:
            row.update(score=self.scores.get(place), can_rate=(show, season) in self.tracked_seasons)
        return row

    def patches(self):
        return [path for method, path, _ in self.calls if method == "PATCH"]


def adapter_for(server: Floppy, instance: str = "default") -> Any:
    adapter = AdapterStub({})
    adapter.client.session.routes = server
    adapter.instance_id = instance
    return adapter


def rated(episode: int = 2, rating: float = 6.0, show: str = "22") -> dict[str, Any]:
    return {"type": "episode", "show_ids": {"tmdb": show}, "season": 1, "episode": episode, "rating": rating}


def record() -> Path:
    return _common._state_dir() / "floppy.unwatched_ratings.default.json"


def test_an_unwatched_episode_is_rated_and_found_by_the_next_read():
    server = Floppy()
    res = _ratings.add(adapter_for(server), [rated()])
    assert (res["count"], res["unresolved"]) == (1, [])
    assert res["confirmed_keys"] == ["tmdb:22#s01e02"]
    index = _ratings.build_index(adapter_for(server))
    assert {key: (row["rating"], row["title"]) for key, row in index.items()} == {"tmdb:22#s01e02": (6.0, "Show")}


def test_a_season_is_listed_twice_for_all_its_ratings_together():
    server = Floppy()
    res = _ratings.add(adapter_for(server), [rated(1), rated(2), rated(3)])
    assert res["count"] == 3
    assert sum(1 for method, path, _ in server.calls if method == "GET" and EPISODES.match(path)) == 2


@pytest.mark.parametrize("server", [Floppy(tracked_seasons=()), Floppy(reports=False)], ids=["season not in library", "older Floppy"])
def test_nothing_is_written_when_floppy_cannot_keep_the_rating(server):
    res = _ratings.add(adapter_for(server), [rated()])
    assert [row["reason"] for row in res["unresolved"]] == ["floppy_rating_episode_unwatched"]
    assert server.patches() == []
    assert not record().exists()


def test_a_rating_floppy_does_not_keep_is_not_confirmed():
    server = Floppy(stores=False)
    res = _ratings.add(adapter_for(server), [rated()])
    assert (res["count"], [row["reason"] for row in res["unresolved"]]) == (0, ["floppy_rating_episode_unwatched"])


def test_a_failed_episode_check_writes_nothing():
    server = Floppy(tracked_seasons=())
    adapter = adapter_for(server)
    answer = server.answer
    server.answer = lambda method, path, call: ResponseStub(503, {"detail": "busy"}) if DETAIL.match(path) else answer(method, path, call)
    res = _ratings.add(adapter, [rated()])
    assert res["unresolved"][0]["reason"].startswith("floppy_http_503")
    assert server.patches() == []


def test_removing_the_rating_clears_it_and_forgets_the_season():
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    assert _ratings.remove(adapter_for(server), [rated()])["count"] == 1
    assert _ratings.build_index(adapter_for(server)) == {}
    assert json.loads(record().read_text("utf-8"))["seasons"] == []


def test_an_episode_watched_later_is_read_once_and_its_season_forgotten():
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    server.watched.add(("22", 1, 2))
    assert list(_ratings.build_index(adapter_for(server))) == ["tmdb:22#s01e02"]
    assert json.loads(record().read_text("utf-8"))["seasons"] == []


def test_a_rating_stays_when_its_season_is_marked_completed():
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    server.watched.add(("22", 1, 2))
    server.unlisted.add(("22", 1, 2))
    for _ in range(2):
        assert _ratings.build_index(adapter_for(server))["tmdb:22#s01e02"]["rating"] == 6.0
        assert json.loads(record().read_text("utf-8"))["seasons"] == [["22", 1]]
    server.unlisted.clear()
    assert list(_ratings.build_index(adapter_for(server))) == ["tmdb:22#s01e02"]
    assert json.loads(record().read_text("utf-8"))["seasons"] == []


def test_a_season_recorded_during_a_read_is_kept():
    server = Floppy(tracked_seasons=(("22", 1), ("33", 1)))
    _ratings.add(adapter_for(server), [rated()])
    server.scores.clear()
    answer = server.answer

    def rate_meanwhile(method, path, call):
        if method == "GET" and EPISODES.match(path):
            server.answer = answer
            _ratings.add(adapter_for(server), [rated(show="33")])
        return answer(method, path, call)

    server.answer = rate_meanwhile
    _ratings.build_index(adapter_for(server))
    assert json.loads(record().read_text("utf-8"))["seasons"] == [["33", 1]]


def test_a_failed_season_read_fails_the_ratings_read():
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    server.fail_season_list = 503
    with pytest.raises(_common.FloppyRequestError):
        _ratings.build_index(adapter_for(server))
    assert json.loads(record().read_text("utf-8"))["seasons"] == [["22", 1]]


def test_an_unreadable_record_stops_the_read_and_the_write():
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    record().write_text("{", "utf-8")
    with pytest.raises(RuntimeError, match="unreadable"):
        _ratings.build_index(adapter_for(server))
    before = server.patches()
    assert _ratings.add(adapter_for(server), [rated(3)])["count"] == 0
    assert server.patches() == before
    assert record().read_text("utf-8") == "{"


def test_a_record_that_cannot_be_saved_stops_the_write(monkeypatch):
    server = Floppy()
    monkeypatch.setattr(_ratings, "_write_file", lambda *_args: False)
    assert _ratings.add(adapter_for(server), [rated()])["count"] == 0
    assert server.patches() == []


def test_a_capture_does_not_change_the_record():
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    server.scores.clear()
    with capture_mode.capture("FLOPPY", "default", "ratings"):
        assert _ratings.build_index(adapter_for(server)) == {}
    assert json.loads(record().read_text("utf-8"))["seasons"] == [["22", 1]]


def test_profiles_keep_their_own_record():
    _ratings.add(adapter_for(Floppy(), "FLOPPY-P01"), [rated()])
    assert not record().exists()
    assert _ratings._unwatched_seasons(adapter_for(Floppy(), "FLOPPY-P01")) == {("22", 1)}


def test_clear_cache_keeps_the_record(monkeypatch):
    server = Floppy()
    _ratings.add(adapter_for(server), [rated()])
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (None, None, _common._state_dir()))
    monkeypatch.setattr(maintenanceAPI, "_provider_cache_extra_files", lambda: [])
    maintenanceAPI._clear_cw_state_files()
    assert record().exists()
