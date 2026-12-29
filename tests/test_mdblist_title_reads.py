# tests/test_mdblist_title_reads.py
# CrossWatch - MDBList play reads of a single title
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.mdblist import _history as history

PLAYS = {
    "movie/tmdb/550": {"truncated": False, "plays": [{"play_id": 2, "watched_at": "2022-05-06T12:00:00.000Z"},
                                                      {"play_id": 1, "watched_at": "2021-03-04T12:00:00.000Z"}]},
    "show/tmdb/99": {"truncated": False, "plays": [
        {"play_id": 7, "watched_at": "2022-05-06T12:00:00.000Z", "season_num": 1, "episode_num": 2},
        {"play_id": 6, "watched_at": "2021-03-04T12:00:00.000Z", "season_num": 1, "episode_num": 1},
    ]},
}


def adapter(event_mode: bool = True) -> Any:
    return SimpleNamespace(config={"_cw_history_rewatches": event_mode, "mdblist": {"api_key": "key"}},
                           instance_id="default", cfg=SimpleNamespace(timeout=1, max_retries=0), client=SimpleNamespace(session=object()))


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Any:
    state = SimpleNamespace(calls=[], body=None, status=200)

    def request(_adapter: Any, method: str, url: str, **_kw: Any) -> Any:
        path = url.split("/sync/history/", 1)[1]
        state.calls.append(path)
        body = state.body if state.body is not None else PLAYS.get(path, {"truncated": False, "plays": []})
        return SimpleNamespace(status_code=state.status, text=json.dumps(body), json=lambda: body)

    monkeypatch.setattr(history, "mdblist_request", request)
    return state


def test_a_movie_read_returns_every_play_with_its_play_id(server: Any) -> None:
    rows = history.read_titles(adapter(), [{"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club"}])
    assert rows is not None
    assert sorted((row["history_id"], row["watched_at"]) for row in rows.values()) == [("1", "2021-03-04T12:00:00Z"), ("2", "2022-05-06T12:00:00Z")]
    assert all(row["ids"] == {"tmdb": "550", "imdb": "tt0137523"} and row["title"] == "Fight Club" for row in rows.values())


def test_an_episode_read_keeps_only_that_episode_and_a_show_read_keeps_all(server: Any) -> None:
    episode = history.read_titles(adapter(), [{"type": "episode", "show_ids": {"tmdb": "99"}, "season": 1, "episode": 2}])
    show = history.read_titles(adapter(), [{"type": "show", "ids": {"tmdb": "99"}}])
    assert [(row["season"], row["episode"], row["history_id"]) for row in episode.values()] == [(1, 2, "7")]
    assert sorted(row["history_id"] for row in show.values()) == ["6", "7"]
    assert server.calls == ["show/tmdb/99", "show/tmdb/99"]


def test_a_special_is_found_although_mdblist_numbers_it_as_season_minus_one(server: Any) -> None:
    server.body = {"truncated": False, "plays": [
        {"play_id": 9, "watched_at": "2022-05-06T12:00:00.000Z", "season_num": -1, "episode_num": 14},
        {"play_id": 8, "watched_at": "2021-03-04T12:00:00.000Z", "season_num": 1, "episode_num": 14},
    ]}
    episode = history.read_titles(adapter(), [{"type": "episode", "show_ids": {"tmdb": "99"}, "season": 0, "episode": 14}])
    show = history.read_titles(adapter(), [{"type": "show", "ids": {"tmdb": "99"}}])
    assert [(row["season"], row["episode"], row["title"], row["history_id"]) for row in episode.values()] == [(0, 14, "S00E14", "9")]
    assert sorted((row["season"], row["history_id"]) for row in show.values()) == [(0, "9"), (1, "8")]


@pytest.mark.parametrize("item", [{"type": "movie", "ids": {"imdb": "tt1"}}, {"type": "season", "show_ids": {"tmdb": "99"}, "season": 1}])
def test_an_item_without_a_tmdb_title_is_left_to_the_full_read(server: Any, item: dict[str, Any]) -> None:
    assert history.read_titles(adapter(), [item]) is None
    assert history.read_titles(adapter(False), [{"type": "movie", "ids": {"tmdb": "550"}}]) is None
    assert server.calls == []


@pytest.mark.parametrize("status,body,result", [
    (404, {}, None), (200, {"truncated": True, "plays": []}, None), (500, {}, "raises"), (200, {"truncated": False, "plays": [{"play_id": 1}]}, "raises"),
])
def test_an_unclear_answer_never_counts_as_no_plays(server: Any, status: int, body: dict[str, Any], result: Any) -> None:
    server.status, server.body = status, body
    if result == "raises":
        with pytest.raises(history.MDBListFetchError):
            history.read_titles(adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])
    else:
        assert history.read_titles(adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}]) is result
