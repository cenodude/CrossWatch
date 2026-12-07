# /tests/test_simkl_single_episode_anime_movie.py
# CrossWatch - SIMKL one-episode anime entries linked to a TMDb movie read back as that movie
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cw_platform.anime_mapping.service import anime_only_adds
from cw_platform.orchestrator._planner import _strong_keys
from providers.sync.simkl import _history as history

WATCHED = "2025-03-10T20:00:00Z"

TRUNKS_ROW = {
    "last_watched_at": WATCHED,
    "status": "completed",
    "watched_episodes_count": 1,
    "total_episodes_count": 1,
    "not_aired_episodes_count": 0,
    "show": {
        "title": "Dragon Ball Z: Zetsubou e no Hankou!! Nokosareta Chousenshi - Gohan to Trunks",
        "year": 1993,
        "ids": {
            "simkl": 41115, "slug": "dragon-ball-z-zetsubou-e-no-hankou-nokosareta-chousenshi---gohan-to-trunks",
            "mal": "985", "imdb": "tt0142247", "anilist": "985", "kitsu": "875", "anidb": "1474",
            "tmdbm": "39324", "tvdb": "81472", "traktslug": "distant-shores-266642",
            "letterboxd": "dragon-ball-z-the-history-of-trunks",
        },
    },
    "anime_type": "special",
    "mapped_tvdb_seasons": [1],
    "seasons": [{"number": 1, "episodes": [
        {"number": 1, "watched_at": WATCHED, "tvdb": {"season": 0, "episode": 11}, "ids": {"tvdb_id": 411422}},
    ]}],
}

JELLYFIN_MOVIE = {
    "type": "movie", "title": "Dragon Ball Z: The History of Trunks", "year": 1993,
    "ids": {"tmdb": "39324", "imdb": "tt0142247", "jellyfin": "abc123"},
    "watched": True, "watched_at": "2026-11-12T12:33:00Z",
}


def _row(**changes):
    row = deepcopy(TRUNKS_ROW)
    ids = changes.pop("ids", None)
    if ids is not None:
        row["show"]["ids"] = ids
    row.update(changes)
    return row


def _parse(row):
    out, *_ = history._parse_rows([], [], [row], limit=None)
    return out


def _movies(out):
    return [item for item in out.values() if item.get("type") == "movie"]


def _episodes(out):
    return [item for item in out.values() if item.get("type") == "episode"]


@pytest.fixture
def env(config_base, monkeypatch):
    monkeypatch.setattr(history, "state_file", lambda name: config_base / name)
    monkeypatch.setattr(history, "_headers", lambda *a, **k: {})
    return config_base


def test_special_linked_to_a_tmdb_movie_also_reads_as_that_movie(env):
    out = _parse(_row())
    movies = _movies(out)
    assert len(movies) == 1
    assert movies[0]["ids"] == {"simkl": "41115", "imdb": "tt0142247", "mal": "985", "anilist": "985", "tmdb": "39324"}
    assert movies[0]["watched_at"] == WATCHED
    assert movies[0]["anime_type"] == "special"
    assert "tvdb" not in movies[0]["ids"]


def test_episode_item_is_kept_unchanged(env):
    episodes = _episodes(_parse(_row()))
    assert len(episodes) == 1
    assert (episodes[0]["season"], episodes[0]["episode"]) == (0, 11)
    assert episodes[0]["show_ids"]["tvdb"] == "81472"


def test_source_movie_matches_for_planner_and_add_check(env):
    movie = _movies(_parse(_row()))[0]
    assert _strong_keys(movie) & _strong_keys(JELLYFIN_MOVIE)
    assert history._history_verification_tokens(movie) & history._history_verification_tokens(JELLYFIN_MOVIE)


@pytest.mark.parametrize("changes", [
    {"ids": {k: v for k, v in TRUNKS_ROW["show"]["ids"].items() if k != "tmdbm"}},
    {"ids": {**{k: v for k, v in TRUNKS_ROW["show"]["ids"].items() if k != "tmdbm"}, "tmdb": "39324"}},
    {"total_episodes_count": 2},
    {"total_episodes_count": None},
    {"anime_type": None},
])
def test_no_movie_without_tmdbm_or_with_more_episodes(env, changes):
    out = _parse(_row(**changes))
    assert _movies(out) == []
    assert len(_episodes(out)) == 1


def test_anime_movie_type_keeps_its_own_path(env):
    ids = {"simkl": 37137, "tmdb": "113082", "imdb": "tt2210479"}
    out = _parse(_row(ids=ids, anime_type="movie", total_episodes_count=3))
    movies = _movies(out)
    assert len(movies) == 1
    assert movies[0]["ids"] == {"simkl": "37137", "tmdb": "113082", "imdb": "tt2210479"}
    assert _episodes(out) == []


def test_add_check_confirms_the_movie_from_a_full_read(env):
    payload = {"anime": [_row()]}
    response = SimpleNamespace(status_code=200, ok=True, text=json.dumps(payload), json=lambda: payload, headers={})
    session = SimpleNamespace(get=Mock(return_value=response), post=Mock())
    adapter = SimpleNamespace(client=SimpleNamespace(session=session), cfg=SimpleNamespace(timeout=5), config={}, raw_cfg={})
    item = {**JELLYFIN_MOVIE, "ids": {**JELLYFIN_MOVIE["ids"], "simkl": "41115"}}
    verified = history._verify_history_adds(adapter, [item], rewatches=False)
    assert verified == {history._thaw_key(item)}


@pytest.mark.parametrize("target", ["myanimelist", "kitsu"])
def test_special_movie_is_not_sent_to_mal_or_kitsu(env, target):
    movie = {**_movies(_parse(_row()))[0], "ids": {"mal": "985", "kitsu": "875", "tmdb": "39324"}}
    kept, skipped = anime_only_adds([movie], {"anime_mapping": {"enabled": False}}, {}, "history", target=target)
    assert (kept, skipped) == ([], 1)


@pytest.mark.parametrize("anime_type", ["movie", None])
def test_real_movies_still_reach_mal(env, anime_type):
    movie = {"type": "movie", "ids": {"mal": "985"}, "watched": True, "watched_at": WATCHED}
    if anime_type:
        movie["anime_type"] = anime_type
    kept, skipped = anime_only_adds([movie], {"anime_mapping": {"enabled": False}}, {}, "history", target="myanimelist")
    assert (len(kept), skipped) == (1, 0)


def test_movie_keeps_its_own_title_when_simkl_sends_the_parent_show_slug(env):
    ids = {**TRUNKS_ROW["show"]["ids"], "tvdbslug": "dragon-ball-z"}
    movie = _movies(_parse(_row(ids=ids)))[0]
    assert movie["title"] == TRUNKS_ROW["show"]["title"]


def test_rewatch_row_without_episodes_reads_as_a_movie_rewatch(env):
    rewatch = _row(last_watched_at="2025-06-01T20:00:00Z", watched_episodes_count=0, seasons=None,
                   is_rewatch=True, rewatch_id=903793, rewatch_status="active")
    out = _parse(rewatch)
    movies = _movies(out)
    assert _episodes(out) == []
    assert len(movies) == 1
    assert movies[0]["watched_at"] == "2025-06-01T20:00:00Z"
    assert (movies[0]["rewatch_id"], movies[0]["rewatch_status"], movies[0]["is_rewatch"]) == (903793, "active", True)


@pytest.mark.parametrize("status", ["watching", "plantowatch"])
def test_unwatched_row_does_not_invent_a_movie_watch(env, status):
    out = _parse(_row(status=status, last_watched_at=None, watched_episodes_count=0, seasons=None))
    assert _movies(out) == []
