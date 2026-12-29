# tests/test_ignored_items.py
# CrossWatch - Tests for which items an ignore rule covers and how rules are stored
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time

import pytest

from cw_platform.ignored_items import ITEM, SHOW, WATCH, IgnoredItems, can_ignore, make_rule
from cw_platform.local_db import ignored_items as store

SHOW_IDS = {"tmdb": "1396", "tvdb": "81189", "imdb": "tt0903747"}


def episode(season=1, number=2, **extra):
    return {"type": "episode", "title": "Cat's in the Bag", "series_title": "Breaking Bad", "season": season, "episode": number,
            "ids": {"tmdb": "62086"}, "show_ids": SHOW_IDS, **extra}


def movie(**extra):
    return {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949", "imdb": "tt0113277"}, **extra}


def ignored(item, kind=ITEM, **extra):
    rule = make_rule(item, kind, provider="PLEX", **extra)
    assert rule is not None
    return IgnoredItems([{**rule, "id": 7}])


def test_movie_matches_on_any_shared_id_but_not_on_a_show_with_the_same_number():
    rules = ignored(movie())
    assert rules.rule_for({"type": "movie", "title": "Other name", "ids": {"imdb": "tt0113277"}}) == 7
    assert rules.rule_for({"type": "show", "title": "Heat", "ids": {"tmdb": "949"}}) is None
    assert rules.rule_for({"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "1"}}) is None


def test_whole_show_covers_seasons_and_future_episodes_from_an_episode_row():
    rules = ignored(episode(), SHOW)
    assert rules.rule_for(episode(9, 99, ids={"tmdb": "5"})) == 7
    assert rules.rule_for({"type": "season", "season": 3, "show_ids": {"tvdb": "81189"}, "ids": {}}) == 7
    assert rules.rule_for({"type": "show", "title": "Breaking Bad", "ids": {"imdb": "tt0903747"}}) == 7
    assert rules.rule_for({"type": "episode", "season": 1, "episode": 1, "ids": {"tvdb": "81189"}, "show_ids": {"tvdb": "5"}}) is None
    assert rules.rule_for({"type": "movie", "ids": {"tmdb": "1396"}}) is None


def test_episode_rule_leaves_other_episodes_alone():
    rules = ignored(episode())
    assert rules.rule_for(episode(ids={})) == 7
    assert rules.rule_for({"type": "episode", "season": 5, "episode": 5, "ids": {"tmdb": "62086"}, "show_ids": {"tmdb": "1396"}}) == 7
    assert rules.rule_for(episode(1, 3, ids={"tmdb": "62087"})) is None
    assert rules.rule_for(episode(1, 2, ids={"tmdb": "62087"})) is None
    assert rules.rule_for({"type": "show", "ids": SHOW_IDS}) is None


def test_watch_rule_covers_one_watch_only():
    rules = ignored(episode(watched_at="2026-12-01T20:00:00Z"), WATCH)
    assert rules.rule_for(episode(watched_at="2026-12-01T20:00:30Z")) == 7
    assert rules.rule_for(episode(watched_at="2026-12-02T20:00:00Z")) is None
    assert rules.rule_for(episode()) is None
    moved = episode(watched_at="2026-12-05T20:00:00Z", _cw_redate_from=episode(watched_at="2026-12-01T20:00:00Z"))
    assert rules.rule_for(moved) == 7


def test_undated_watch_rule_matches_only_undated_watches():
    rules = ignored(movie(), WATCH)
    assert rules.rule_for(movie()) == 7
    assert rules.rule_for(movie(watched_at="2026-12-01T20:00:00Z")) is None


def test_item_without_media_id_stays_ignored_after_a_match():
    plain = {"type": "movie", "title": "Home video", "year": 2020, "ids": {"plex": "4411"}}
    rules = ignored(plain)
    assert rules.rule_for({**plain, "ids": {"tmdb": "77", "plex": "4411"}}) == 7
    assert rules.rule_for({"type": "movie", "title": "home  Video", "year": 2020, "ids": {"tmdb": "77"}}) == 7
    assert rules.rule_for({"type": "movie", "title": "Home video", "year": 2021, "ids": {}}) is None
    clip = {"type": "episode", "title": "Pilot", "series_title": "Mystery", "season": 1, "episode": 1, "ids": {}}
    rules = ignored(clip)
    assert rules.rule_for({**clip, "show_ids": {"tmdb": "9"}, "ids": {"tmdb": "10"}}) == 7
    assert rules.rule_for({**clip, "series_title": "Another"}) is None


def test_nothing_to_recognise_cannot_be_ignored():
    for item in ({"type": "movie", "ids": {}}, {"type": "episode", "title": "Pilot", "ids": {}}):
        assert not can_ignore(item)
        assert make_rule(item, ITEM, provider="PLEX") is None


def test_part_rule_keeps_the_other_part():
    rules = ignored(movie(part=2))
    assert rules.rule_for(movie(part=2)) == 7
    assert rules.rule_for(movie(part=1)) is None
    assert ignored(movie()).rule_for(movie(part=1)) == 7


def test_anime_and_show_rows_of_one_title_match():
    rules = ignored({"type": "anime", "title": "Frieren", "ids": {"tvdb": "424536", "mal": "52991"}}, SHOW)
    assert rules.rule_for({"type": "show", "ids": {"tvdb": "424536"}}) == 7
    assert rules.rule_for({"type": "episode", "season": 1, "episode": 4, "ids": {}, "show_ids": {"mal": "52991"}}) == 7


def test_store_scopes_and_undo(tmp_path):
    here = make_rule(movie(), ITEM, provider="PLEX", pair_id="p1")
    account = make_rule(episode(), SHOW, provider="TRAKT", instance="two")
    only = make_rule(movie(title="Ran", ids={"tmdb": "11645"}), ITEM, provider="PLEX", pair_id="p1", feature="ratings")
    assert store.add(tmp_path, [here, account, only], "b1") == 3
    assert store.add(tmp_path, [here], "b2") == 0
    accounts = [("PLEX", "default"), ("TRAKT", "two")]
    assert len(list(store.rows(tmp_path, pair_id="p1", accounts=accounts, feature="history"))) == 2
    assert len(list(store.rows(tmp_path, pair_id="p1", accounts=accounts, feature="ratings"))) == 3
    assert [row["kind"] for row in store.rows(tmp_path, pair_id="p2", accounts=accounts, feature="history")] == [SHOW]
    assert list(store.rows(tmp_path, pair_id="p2", accounts=[("TRAKT", "default")], feature="history")) == []
    found = store.find(tmp_path, batch="b1")
    first = found[0]
    assert store.remove(tmp_path, [first["id"]], [("p1", "history", first)]) == 1
    rules, last = store.releases(tmp_path, "p1", "history")
    assert IgnoredItems(rules).rule_for(movie()) == first["id"]
    store.settle_releases(tmp_path, "p1", "history", last)
    assert store.releases(tmp_path, "p1", "history") == ([], 0)
    assert store.forget(tmp_path, pairs=["p9"], scopes=[]) == 1
    assert [row["provider"] for row in store.rows(tmp_path)] == ["TRAKT"]


@pytest.mark.parametrize("kind", [ITEM, WATCH])
def test_large_lists_stay_fast(tmp_path, kind):
    rules = [make_rule({"type": "movie", "title": f"T{n}", "ids": {"tmdb": str(n)}, "watched_at": "2026-01-01T00:00:00Z"}, kind, provider="PLEX") for n in range(1, 20001)]
    started = time.perf_counter()
    assert store.add(tmp_path, rules, "b") == 20000
    matcher = IgnoredItems(store.rows(tmp_path))
    kept, left_out = matcher.split({"type": "movie", "ids": {"tmdb": str(n)}, "watched_at": "2026-01-01T00:00:00Z"} for n in range(1, 40001))
    assert (len(kept), len(left_out)) == (20000, 20000)
    assert time.perf_counter() - started < 15
