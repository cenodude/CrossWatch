# tests/test_trakt_rating_failures.py
# CrossWatch - Trakt rating writes report rejected and missing items as unresolved
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.trakt import _ratings as trakt_ratings

ARRIVAL = {"type": "movie", "ids": {"imdb": "tt2543164", "tmdb": "329865"}, "title": "Arrival", "year": 2016, "rating": 8}
DUNE = {"type": "movie", "ids": {"imdb": "tt1160419"}, "title": "Dune", "year": 2021, "rating": 9}
EXPANSE = {"type": "episode", "show_ids": {"tmdb": "63639"}, "season": 2, "episode": 5, "rating": 7}


class _Session:
    def __init__(self, status: int = 201, body: Any = None) -> None:
        self.status = status
        self.body = body or {}
        self.posts: list[Any] = []

    def post(self, url: str, *, headers: Any = None, json: Any = None, timeout: Any = None) -> Any:
        self.posts.append(json)
        return SimpleNamespace(status_code=self.status, json=lambda: self.body, text="rejected")


@pytest.fixture()
def cache(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    saved: dict[str, Any] = {}
    monkeypatch.setattr(trakt_ratings, "headers_for_adapter", lambda _adapter: {})
    monkeypatch.setattr(trakt_ratings, "_load_cache_doc", lambda: {"items": {}, "wm": {}})
    monkeypatch.setattr(trakt_ratings, "_save_cache_doc", lambda items, wm: saved.update(items))
    return saved


def _adapter(session: _Session) -> Any:
    return SimpleNamespace(client=SimpleNamespace(session=session), cfg=SimpleNamespace(timeout=10, ratings_chunk_size=100))


def _hints(unresolved: list[dict[str, Any]]) -> list[str]:
    return sorted(str(u["hint"]) for u in unresolved)


def test_rejected_add_marks_every_item_in_the_request(cache: dict[str, Any]) -> None:
    count, unresolved = trakt_ratings.add(_adapter(_Session(422)), [ARRIVAL, DUNE])

    assert count == 0
    assert _hints(unresolved) == ["http:422", "http:422"]
    assert all(u.get("key") for u in unresolved)
    assert cache == {}


def test_not_found_items_are_unresolved_and_the_rest_is_cached(cache: dict[str, Any]) -> None:
    session = _Session(201, {"added": {"movies": 1}, "not_found": {"movies": [{"ids": {"imdb": "tt1160419"}}]}})
    count, unresolved = trakt_ratings.add(_adapter(session), [ARRIVAL, DUNE])

    assert count == 1
    assert _hints(unresolved) == ["not_found"]
    assert unresolved[0]["item"]["ids"]["imdb"] == "tt1160419"
    assert len(cache) == 1


def test_a_show_that_trakt_does_not_know_fails_its_episodes(cache: dict[str, Any]) -> None:
    session = _Session(201, {"added": {}, "not_found": {"shows": [{"ids": {"tmdb": 63639}}]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [EXPANSE])

    assert _hints(unresolved) == ["not_found"]


MISSING_EPISODE = {**EXPANSE, "episode": 999}


@pytest.mark.parametrize("bucket", ["episodes", "shows"])
def test_one_missing_episode_under_a_show_fails_only_that_episode(cache: dict[str, Any], bucket: str) -> None:
    missing = {"ids": {"tmdb": 63639}, "seasons": [{"number": 2, "episodes": [{"number": 999, "rating": 7}]}]}
    session = _Session(201, {"added": {"episodes": 1}, "not_found": {bucket: [missing]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [EXPANSE, MISSING_EPISODE])

    assert [u["item"]["episode"] for u in unresolved] == [999]
    assert len(cache) == 1


def test_nothing_written_with_an_unmatched_not_found_fails_the_request(cache: dict[str, Any]) -> None:
    session = _Session(201, {"added": {}, "not_found": {"episodes": [{"ids": {"trakt": 1}}]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [EXPANSE])

    assert _hints(unresolved) == ["not_found"]
    assert cache == {}


def test_a_shared_id_does_not_fail_the_item_that_was_written(cache: dict[str, Any]) -> None:
    found = {"type": "movie", "ids": {"trakt": "100", "tmdb": "999999"}, "title": "Found", "rating": 8}
    lost = {"type": "movie", "ids": {"tmdb": "999999"}, "title": "Lost", "rating": 8}
    session = _Session(201, {"added": {"movies": 1}, "not_found": {"movies": [{"ids": {"tmdb": 999999}}]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [found, lost])

    assert [u["item"]["title"] for u in unresolved] == ["Lost"]
    assert len(cache) == 1


def test_an_entry_without_show_context_fails_every_episode_it_could_mean(cache: dict[str, Any]) -> None:
    other = {"type": "episode", "show_ids": {"tmdb": "1399"}, "season": 2, "episode": 5, "rating": 7}
    session = _Session(201, {"added": {"episodes": 1}, "not_found": {"episodes": [{"season": 2, "number": 5}]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [EXPANSE, other])

    assert _hints(unresolved) == ["not_found", "not_found"]
    assert cache == {}


def test_a_loose_match_on_two_rows_fails_both(cache: dict[str, Any]) -> None:
    one = {"type": "movie", "ids": {"tmdb": "1", "imdb": "tt0000001"}, "title": "One", "rating": 8}
    two = {"type": "movie", "ids": {"tmdb": "1", "imdb": "tt0000002"}, "title": "Two", "rating": 8}
    session = _Session(201, {"added": {"movies": 1}, "not_found": {"movies": [{"ids": {"tmdb": 1}}]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [one, two])

    assert sorted(u["item"]["title"] for u in unresolved) == ["One", "Two"]


def test_a_not_found_entry_that_matches_nothing_fails_the_request(cache: dict[str, Any]) -> None:
    session = _Session(201, {"added": {"movies": 1}, "not_found": {"movies": [{"ids": {"tmdb": 42}}]}})
    _count, unresolved = trakt_ratings.add(_adapter(session), [ARRIVAL, DUNE])

    assert _hints(unresolved) == ["not_found", "not_found"]
    assert cache == {}


def test_remove_keeps_the_cache_entry_of_a_missing_episode(monkeypatch: pytest.MonkeyPatch) -> None:
    keys = [trakt_ratings.key_of(EXPANSE), trakt_ratings.key_of(MISSING_EPISODE)]
    saved: list[dict[str, Any]] = []
    monkeypatch.setattr(trakt_ratings, "headers_for_adapter", lambda _adapter: {})
    monkeypatch.setattr(trakt_ratings, "_load_cache_doc", lambda: {"items": {k: {} for k in keys}, "wm": {}})
    monkeypatch.setattr(trakt_ratings, "_save_cache_doc", lambda items, wm: saved.append(dict(items)))
    missing = {"ids": {"tmdb": 63639}, "seasons": [{"number": 2, "episodes": [{"number": 999}]}]}
    session = _Session(200, {"deleted": {"episodes": 1}, "not_found": {"episodes": [missing]}})
    _count, unresolved = trakt_ratings.remove(_adapter(session), [EXPANSE, MISSING_EPISODE])

    assert [u["item"]["episode"] for u in unresolved] == [999]
    assert list(saved[0]) == [keys[1]]


def test_unresolved_episode_keeps_its_coordinates(cache: dict[str, Any]) -> None:
    item = {"type": "episode", "show_ids": {"tmdb": "63639"}, "season_number": 2, "episode_number": 5, "rating": 8}
    _count, unresolved = trakt_ratings.add(_adapter(_Session(422)), [item])

    stored = unresolved[0]["item"]
    assert (stored["season"], stored["episode"]) == (2, 5)
    assert trakt_ratings.key_of(stored) == unresolved[0]["key"]


def test_items_that_cannot_be_sent_are_unresolved(cache: dict[str, Any]) -> None:
    session = _Session()
    count, unresolved = trakt_ratings.add(_adapter(session), [{"type": "movie", "ids": {}, "rating": 8}, {**ARRIVAL, "rating": "great"}])

    assert count == 0
    assert session.posts == []
    assert _hints(unresolved) == ["invalid_rating", "missing_ids"]


def test_rejected_remove_is_unresolved_and_keeps_the_cache(monkeypatch: pytest.MonkeyPatch, cache: dict[str, Any]) -> None:
    popped: list[Any] = []
    monkeypatch.setattr(trakt_ratings, "_load_cache_doc", lambda: {"items": {"x": {}}, "wm": {}})
    monkeypatch.setattr(trakt_ratings, "_save_cache_doc", lambda items, wm: popped.append(dict(items)))
    count, unresolved = trakt_ratings.remove(_adapter(_Session(500)), [ARRIVAL])

    assert count == 0
    assert _hints(unresolved) == ["http:500"]
    assert popped == []


def test_module_add_reports_unresolved_without_confirming_them(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync import _mod_TRAKT

    monkeypatch.setattr(trakt_ratings, "add", lambda adapter, items: (0, [{"item": dict(ARRIVAL), "hint": "http:422"}]))
    module = _mod_TRAKT.TRAKTModule({"trakt": {"access_token": "x", "client_id": "y"}}, connect=False)
    res = module.add("ratings", [ARRIVAL])

    assert res["confirmed_keys"] == []
    assert res["unresolved"][0]["hint"] == "http:422"


def test_send_rating_fails_with_the_writer_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.plex import ratings_sync

    class FakeOps:
        def capabilities(self) -> dict[str, Any]:
            return {"ratings": {"step": 1}}

        def add(self, cfg: Any, items: Any, *, feature: str, dry_run: bool) -> dict[str, Any]:
            return {"ok": True, "count": 0, "unresolved": [{"item": {}, "hint": "not_found"}], "confirmed_keys": []}

    monkeypatch.setattr(ratings_sync, "_ops", lambda provider, sinks=None: FakeOps())
    res = ratings_sync.send_rating("trakt", {}, "default", dict(ARRIVAL), 8.0, sinks=("trakt",))

    assert res["ok"] is False and res["error"] == "not_found"
