# tests/test_trakt_title_reads.py
# CrossWatch - Trakt history reads of a single title
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.trakt import _history

MOVIE = {"trakt": 10, "tmdb": 550, "imdb": "tt0137523"}
SHOW = {"trakt": 20, "tmdb": 99}
PLAYS = [
    {"id": 2, "type": "movie", "watched_at": "2026-01-05T10:00:00.000Z", "movie": {"title": "Fight Club", "year": 1999, "ids": MOVIE}},
    {"id": 1, "type": "movie", "watched_at": "2026-01-03T10:00:00.000Z", "movie": {"title": "Fight Club", "year": 1999, "ids": MOVIE}},
]
EPISODES = [{"id": 3, "type": "episode", "watched_at": "2026-01-04T10:00:00.000Z", "show": {"title": "Show", "ids": SHOW},
             "episode": {"season": 1, "number": 2, "title": "Two", "ids": {"trakt": 30}}}]
ADAPTER = SimpleNamespace(client=SimpleNamespace(session=None), config={})


@pytest.fixture
def trakt(monkeypatch: pytest.MonkeyPatch) -> Any:
    calls: list[str] = []
    state = SimpleNamespace(calls=calls, search=[{"type": "movie", "movie": {"ids": MOVIE}}], status=200)

    def request(_sess: Any, _method: str, url: str, **kwargs: Any) -> Any:
        path = url.removeprefix(_history.BASE)
        calls.append(path)
        first = (kwargs.get("params") or {}).get("page", 1) == 1
        body: Any = []
        if path.startswith("/search/"):
            body = state.search
        elif path == "/sync/history/movies/10" and first:
            body = PLAYS
        elif path == "/sync/history/shows/20" and first:
            body = EPISODES
        return SimpleNamespace(status_code=state.status, headers={}, json=lambda: body)

    monkeypatch.setattr(_history, "request_with_retries", request)
    monkeypatch.setattr(_history, "headers_for_adapter", lambda _adapter: {})
    monkeypatch.setattr(_history, "_save_cache_doc", lambda *_a, **_k: pytest.fail("a title read must not replace the saved history"))
    return state


@pytest.mark.parametrize("ids", [{"trakt": "10"}, {"tmdb": "550"}, {"imdb": "tt0137523"}], ids=["trakt", "tmdb", "imdb"])
def test_a_movie_read_returns_every_play_of_that_movie(trakt: Any, ids: dict[str, str]) -> None:
    rows = _history.read_titles(ADAPTER, [{"type": "movie", "ids": ids}])
    assert rows is not None
    assert sorted(row["_trakt_history_id"] for row in rows.values()) == ["1", "2"]
    assert len({key.split("@")[0] for key in rows}) == 1
    assert not any(path in ("/sync/history/movies", "/sync/history/episodes") for path in trakt.calls)


def test_episodes_of_one_show_take_one_read(trakt: Any) -> None:
    rows = _history.read_titles(ADAPTER, [{"type": "episode", "show_ids": {"trakt": 20}, "season": 1, "episode": n} for n in (1, 2, 3)])
    assert rows is not None and [(row["season"], row["episode"]) for row in rows.values()] == [(1, 2)]
    assert set(trakt.calls) == {"/sync/history/shows/20"}


@pytest.mark.parametrize("item", [{"type": "movie", "ids": {}}, {"type": "show", "ids": {"trakt": 20}}, {"type": "episode", "ids": {"tmdb": "1"}}])
def test_an_item_that_cannot_be_looked_up_is_left_to_the_full_read(trakt: Any, item: dict[str, Any]) -> None:
    assert _history.read_titles(ADAPTER, [item]) is None
    assert trakt.calls == []


@pytest.mark.parametrize("search", [[], [{"movie": {"ids": MOVIE}}, {"movie": {"ids": {**MOVIE, "trakt": 11}}}], [{"movie": {"ids": {"trakt": 12, "tmdb": 551}}}]],
                         ids=["none", "two", "other"])
def test_an_unclear_search_is_left_to_the_full_read(trakt: Any, search: list[dict[str, Any]]) -> None:
    trakt.search = search
    assert _history.read_titles(ADAPTER, [{"type": "movie", "ids": {"tmdb": "550"}}]) is None


def test_many_titles_are_left_to_the_full_read(trakt: Any) -> None:
    items = [{"type": "movie", "ids": {"trakt": n}} for n in range(1, _history.TITLE_READ_MAX + 2)]
    assert _history.read_titles(ADAPTER, items) is None
    assert trakt.calls == []


def test_a_failed_read_never_counts_as_empty(trakt: Any) -> None:
    trakt.status = 500
    with pytest.raises(Exception):
        _history.read_titles(ADAPTER, [{"type": "movie", "ids": {"trakt": 10}}])
