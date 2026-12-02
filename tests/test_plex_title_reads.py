# tests/test_plex_title_reads.py
# CrossWatch - Plex watched state reads of a single title
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.plex import _history as history

INDEX = {
    "movies": {}, "shows": {},
    "movie_copies": {"tmdb://550": [("10", "1"), ("11", "2")], "imdb://tt0137523": [("10", "1")]},
    "show_copies": {"tmdb://99": [("20", "3"), ("21", "3")]},
}


@pytest.fixture
def index(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(history, "_build_guid_index", lambda adapter, allow, **kw: INDEX)


def test_a_movie_is_read_from_every_library_that_has_a_copy(index) -> None:
    filters = history._title_filters(None, set(), [{"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}}])
    assert filters == {"1": [{"id": "10"}], "2": [{"id": "11"}]}


def test_an_episode_is_read_from_every_copy_of_its_show(index) -> None:
    filters = history._title_filters(None, set(), [{"type": "episode", "show_ids": {"tmdb": "99"}, "season": 2, "episode": 5}])
    assert filters == {"3": [{"show.id": "20,21", "season.index": 2, "episode.index": 5}]}


def test_a_title_outside_the_libraries_reads_nothing(index) -> None:
    assert history._title_filters(None, set(), [{"type": "movie", "ids": {"tmdb": "1"}}]) == {}


@pytest.mark.parametrize("item", [{"type": "show", "ids": {"tmdb": "99"}}, {"type": "episode", "show_ids": {"tmdb": "99"}}])
def test_a_show_or_an_episode_without_numbers_is_left_to_the_full_read(index, item: dict[str, Any]) -> None:
    with pytest.raises(RuntimeError):
        history._title_filters(None, set(), [item])


@pytest.mark.parametrize("row,matches", [
    ({"ratingKey": "10"}, True), ({"ratingKey": "12"}, False),
    ({"grandparentRatingKey": "21", "parentIndex": 2, "index": 5}, True),
    ({"grandparentRatingKey": "21", "parentIndex": 2, "index": 6}, False),
    ({"grandparentRatingKey": "22", "parentIndex": 2, "index": 5}, False),
])
def test_a_row_the_server_did_not_filter_is_caught(row: dict[str, Any], matches: bool) -> None:
    wanted = {"id": "10,11"} if "ratingKey" in row else {"show.id": "20,21", "season.index": 2, "episode.index": 5}
    assert history._title_row_matches(row, wanted) is matches


@pytest.mark.parametrize("config", [{}, {"_cw_history_state_only": True, "plex": {"history": {"read_cloud_history": True}}}])
def test_a_title_read_only_runs_where_the_watched_state_read_would(monkeypatch: pytest.MonkeyPatch, config: dict[str, Any]) -> None:
    monkeypatch.setattr(history, "home_scope_enter", lambda adapter: (False, False, None, None))
    monkeypatch.setattr(history, "home_scope_exit", lambda adapter, switched: None)
    monkeypatch.setattr(history, "plex_feature_library_ids", lambda adapter, feature: set())
    monkeypatch.setattr(history, "_playback_cache_path", lambda adapter, allow: None)
    monkeypatch.setattr(history, "_title_filters", lambda *a: pytest.fail("no title read here"))
    monkeypatch.setattr("providers.sync.plex._cloud_history.enabled", lambda adapter: bool(config.get("plex")))
    adapter = SimpleNamespace(client=SimpleNamespace(server=object(), user_account_id=None, user_username=""), config=config)
    with pytest.raises(RuntimeError, match="plex_title_read_unavailable"):
        history.build_index(adapter, titles=[{"type": "movie", "ids": {"tmdb": "550"}}])
