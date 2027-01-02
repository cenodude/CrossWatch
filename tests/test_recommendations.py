# tests/test_recommendations.py
# CrossWatch - Tests for personal title suggestions
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import pytest

from services import profile_history
from services import recommendations as rec
from services.profile_history_store import write_memory

NOW = 1_798_850_000
DAY = 86400


def store(rows):
    return write_memory({}, rows, **profile_history._builders())


def movie(tmdb, days, **extra):
    return {"key": f"movie:{tmdb}", "_type": "movie", "type": "movie", "tmdb": str(tmdb), "ids": {"tmdb": str(tmdb)}, "title": f"Movie {tmdb}", "sort_epoch": NOW - days * DAY, **extra}


def episode(show, number, days):
    return {"key": f"show:{show}:{number}", "_type": "episode", "type": "episode", "_show": f"tmdb:{show}", "tmdb": str(show), "season": 1, "episode": number,
            "ids": {"show_ids": {"tmdb": str(show)}}, "title": f"Show {show}", "sort_epoch": NOW - days * DAY}


def row(tmdb, released="2026-12-20", genres=(18,), votes=300, score=7.0, **extra):
    return {"id": tmdb, "release_date": released, "genre_ids": list(genres), "vote_count": votes, "vote_average": score, "original_language": "en", **extra}


def details(genres, related=(), released="2026-01-01"):
    return {"genres": [{"id": genre} for genre in genres], "original_language": "en", "release_date": released, "recommendations": {"results": list(related)}}


def found(rows, **options):
    return {taste.token: taste for taste in rec.tastes(store(rows), NOW, **options)}


def test_one_watch_saved_by_several_accounts_is_not_a_rewatch():
    synced = {("PLEX", "default"): [NOW - 720], ("SIMKL", "default"): [NOW]}
    again = {("PLEX", "default"): [NOW - 90 * DAY, NOW]}
    titles = found([movie(1, 3, _watches=synced), movie(2, 3, _watches=again)])
    assert not titles["movie:1"].rewatched
    assert titles["movie:2"].rewatched
    assert titles["movie:2"].weight > titles["movie:1"].weight


def test_bulk_import_dates_do_not_count_as_recent_watching():
    titles = found([movie(number, 1) for number in range(1, 20)] + [movie(99, 2)])
    assert titles["movie:1"].last == 0
    assert titles["movie:99"].weight > titles["movie:1"].weight


def test_abandoned_low_rated_and_dropped_titles_are_not_used_as_favorites():
    rows = [episode(5, 1, 200), *(episode(6, number, 200) for number in range(1, 9)), movie(7, 10), movie(8, 10), movie(9, 10)]
    ratings = store([{**movie(7, 10), "rating": 2}, {**movie(8, 10), "rating": 9}])
    titles = found(rows, ratings=ratings, dropped={"movie:9"})
    seeds = {taste.token for taste in rec.pick_seeds(list(titles.values()))}
    assert seeds == {"show:6", "movie:8"}


def test_new_releases_follow_the_genres_someone_watches():
    tastes = rec.tastes(store([movie(number, number * 10) for number in range(1, 11)]), NOW)
    fresh = {"movie": [row(100 + number, genres=(27,) if number % 2 else (10749,)) for number in range(20)]}
    new = rec.suggest(tastes, lambda _seed: details((27,)), fresh, NOW)["movie"]["new"]
    assert all(item.row["genre_ids"] == [27] for item in new[:10])


def test_a_long_running_show_counts_from_the_first_episode_watched():
    tastes = rec.tastes(store([episode(5, 1, 700), episode(5, 2, 690), episode(5, 3, 5)]), NOW)
    shows = rec.suggest(tastes, lambda _seed: details((18,), released="2025-01-20"), {}, NOW)["show"]
    assert shows["fresh_share"] > 0.5


def test_watched_hidden_unreleased_and_badly_rated_titles_are_left_out():
    synced = store([movie(1, 5), movie(50, 400)])
    tastes = [taste for taste in rec.tastes(synced, NOW) if taste.token == "movie:1"]
    related = [row(50, "2010-01-01"), row(51, "2010-01-01"), row(52, "2010-01-01"), row(53, "2010-01-01", score=3.0, votes=900)]
    fresh = {"movie": [row(60), row(61, "2027-06-01"), row(62, score=2.0, votes=900), row(1)]}
    found_titles = rec.suggest(tastes, lambda _seed: details((18,), related), fresh, NOW, hidden={"movie:52"}, known=lambda tokens: rec.known_tokens(synced, tokens))["movie"]
    assert [item.tmdb for item in found_titles["new"]] == ["60"]
    assert [item.tmdb for item in found_titles["linked"]] == ["51"]
    assert [taste.token for taste in found_titles["linked"][0].reasons] == ["movie:1"]


def test_no_history_and_missing_details_give_a_usable_answer():
    empty = rec.suggest([], lambda _seed: None, {"movie": [row(1), row(2, votes=900)]}, NOW)
    assert [item.tmdb for item in empty["movie"]["new"]] == ["2", "1"]
    assert empty["show"] == {"new": [], "linked": [], "groups": [], "fresh_share": 0.5}
    tastes = rec.tastes(store([movie(5, 3)]), NOW)
    assert rec.suggest(tastes, lambda _seed: None, {}, NOW)["movie"]["new"] == []


@pytest.mark.parametrize(("share", "expected"), [(0.5, ["a", "x", "b", "y"]), (1.0, ["a", "b", "c", "x"]), (0.0, ["x", "y", "z", "a"])])
def test_blend_follows_the_share(share, expected):
    assert rec.blend(["a", "b", "c"], ["x", "y", "z"], share, 4) == expected
