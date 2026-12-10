# tests/test_show_titles.py
# CrossWatch - show titles filled on Hub copies and Fix match
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest

from cw_platform import show_titles


@pytest.fixture()
def lookups(monkeypatch):
    calls = []

    def lookup(show_ids):
        calls.append(dict(show_ids))
        return {"2190": "South Park", "1407": "Homeland"}.get(str(show_ids.get("tmdb")), "")

    monkeypatch.setattr(show_titles, "_lookup_show_title", lookup)
    return calls


def _episode(show, number, **extra):
    return {"type": "episode", "title": f"S01E{number:02d}", "season": 1, "episode": number, "show_ids": {"tmdb": show}, **extra}


def test_episodes_get_the_show_title_from_stored_rows_without_a_lookup(lookups):
    stored = [_episode("97546", 1, series_title="Ted Lasso"), {"type": "show", "title": "FROM", "ids": {"tmdb": "124364"}}]
    out = show_titles.fill_missing_show_titles([_episode("97546", 2), _episode("124364", 3)], stored)
    assert [item["series_title"] for item in out] == ["Ted Lasso", "FROM"]
    assert lookups == []


def test_one_lookup_per_show_and_existing_titles_stay(lookups):
    items = [_episode("2190", 1), _episode("2190", 2), _episode("1", 3, series_title="Keep"), _episode("2190", 4, series_title="S01E04")]
    out = show_titles.fill_missing_show_titles(items)
    assert [item["series_title"] for item in out] == ["South Park", "South Park", "Keep", "South Park"]
    assert lookups == [{"tmdb": "2190"}]


def test_movies_shows_and_unknown_shows_are_left_alone(lookups):
    items = [
        {"type": "movie", "title": "S01E01", "ids": {"tmdb": "1"}},
        {"type": "show", "title": "Dark", "ids": {"tmdb": "70523"}},
        _episode("999", 1),
        {"type": "episode", "title": "S01E01", "season": 1, "episode": 1},
    ]
    out = show_titles.fill_missing_show_titles(items)
    assert out[:2] == items[:2] and out[0] is items[0]
    assert "series_title" not in out[2] and "series_title" not in out[3]
    assert lookups == [{"tmdb": "999"}]


def test_nothing_missing_returns_the_same_list(lookups):
    items = [_episode("2190", 1, series_title="South Park")]
    assert show_titles.fill_missing_show_titles(items) is items
    assert lookups == []
