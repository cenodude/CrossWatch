# tests/test_detail_ratings_watches.py
# CrossWatch - Exact season and episode ratings, rewatches and single watch edits from the detail views
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import trackerAPI
from cw_platform.tracker_store import TrackerStore
from services import profile_history

SHOW_IDS = {"tmdb": "95396"}
SHOW_RATING = {"type": "show", "title": "Severance", "ids": {"tmdb": "95396"}, "rating": 8, "rated_at": "2026-01-01T00:00:00.000Z"}
EPISODE = {
    "type": "episode", "title": "S01E02", "series_title": "Severance", "season": 1, "episode": 2,
    "ids": {}, "show_ids": SHOW_IDS, "watched_at": "2026-03-01T00:00:00.000Z",
}
MOVIE = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": "2026-01-02T00:00:00.000Z"}
TRAKT = {"provider": "TRAKT", "instance": "default"}
PLEX = {"provider": "PLEX", "instance": "default"}


def _items(base, feature: str) -> dict[str, Any]:
    return TrackerStore(base).read_current(feature)["items"]


@pytest.fixture()
def base(tmp_path):
    root = tmp_path / ".cw_provider"
    store = TrackerStore(root)
    store.write_state("history", {"tmdb:95396#s01e02": EPISODE, "tmdb:949": MOVIE})
    store.write_state("ratings", {"tmdb:95396#show": SHOW_RATING})
    return root


@pytest.fixture()
def client(base, monkeypatch):
    monkeypatch.setattr(trackerAPI, "load_config", lambda: {"crosswatch": {"root_dir": str(base)}})
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: False)
    monkeypatch.setattr(trackerAPI, "_pair_scoped", lambda: False)
    app = FastAPI()
    app.include_router(trackerAPI.router)
    return TestClient(app)


def _add(client, feature: str, payload: dict[str, Any], **extra: Any):
    return client.post("/api/tracker/add", json={"feature": feature, "provider_instance": "default", **payload, **extra})


def _rate(client, item: dict[str, Any]):
    return _add(client, "ratings", {"item": {"series_title": "Severance", "show_ids": SHOW_IDS, **item}})


def test_season_and_episode_ratings_stay_on_their_own_records(client, base):
    history = _items(base, "history")

    season = _rate(client, {"type": "season", "season": 1, "rating": 7})
    episode = _rate(client, {"type": "episode", "season": 1, "episode": 2, "rating": 9.5})

    assert season.status_code == 200 and episode.status_code == 200
    ratings = _items(base, "ratings")
    saved_season = ratings[season.json()["key"]]
    saved_episode = ratings[episode.json()["key"]]
    assert (saved_season["type"], saved_season["season"], saved_season["rating"]) == ("season", 1, 7)
    assert "episode" not in saved_season
    assert (saved_episode["type"], saved_episode["season"], saved_episode["episode"], saved_episode["rating"]) == ("episode", 1, 2, 9.5)
    assert ratings["tmdb:95396#show"] == SHOW_RATING
    assert _items(base, "history") == history


def test_changing_an_episode_rating_leaves_the_show_rating(client, base):
    key = _rate(client, {"type": "episode", "season": 1, "episode": 2, "rating": 6}).json()["key"]

    edited = client.post("/api/tracker/edit", json={"feature": "ratings", "provider_instance": "default", "key": key, "changes": {"rating": 4}})

    assert edited.status_code == 200
    ratings = _items(base, "ratings")
    assert ratings[key]["rating"] == 4
    assert ratings["tmdb:95396#show"]["rating"] == 8


def test_title_rows_say_which_entity_each_rating_belongs_to(client):
    _rate(client, {"type": "season", "season": 1, "rating": 7})
    _rate(client, {"type": "episode", "season": 1, "episode": 2, "rating": 6})

    data = client.get("/api/tracker/title", params={"provider_instance": "default", "show": "tmdb:95396"}).json()

    rows = {(row["type"], row["season"], row["episode"]): row["rating"] for row in data["ratings"]}
    assert rows == {("show", None, None): 8, ("season", 1, None): 7, ("episode", 1, 2): 6}


def test_seasons_cannot_be_logged_as_watches_or_listed(client, base):
    history = _items(base, "history")

    watched = _add(client, "history", {"item": {"type": "season", "series_title": "Severance", "show_ids": SHOW_IDS, "season": 1}})
    listed = _add(client, "watchlist", {"item": {"type": "season", "series_title": "Severance", "show_ids": SHOW_IDS, "season": 1}})

    assert watched.status_code == 400 and watched.json()["error"] == "invalid_type"
    assert listed.status_code == 400 and listed.json()["error"] == "invalid_type"
    assert _items(base, "history") == history


def test_season_rating_needs_the_show_and_a_season(client):
    missing_show = _add(client, "ratings", {"item": {"type": "season", "series_title": "Severance", "season": 1, "rating": 7}})
    missing_season = _rate(client, {"type": "season", "rating": 7})

    assert missing_show.json()["error"] == "invalid_episode"
    assert missing_season.json()["error"] == "invalid_episode"


def test_movie_rewatch_adds_a_watch_and_keeps_the_first(client, base):
    ratings = _items(base, "ratings")

    response = _add(client, "history", {"items": [{"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": "2026-02-01T20:00:00.000Z"}]}, rewatch=True)

    assert response.status_code == 200
    heat = {key: item for key, item in _items(base, "history").items() if key.split("@", 1)[0] == "tmdb:949"}
    assert len(heat) == 2
    assert heat["tmdb:949"]["watched_at"] == MOVIE["watched_at"]
    assert response.json()["key"] in heat and response.json()["key"].startswith("tmdb:949@")
    assert _items(base, "ratings") == ratings


def test_rewatch_at_an_existing_watch_time_is_refused(client, base):
    history = _items(base, "history")

    response = _add(client, "history", {"items": [{"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": MOVIE["watched_at"]}]}, rewatch=True)

    assert response.status_code == 409 and response.json()["error"] == "duplicate_watch_times"
    assert _items(base, "history") == history


def test_editing_or_removing_one_episode_watch_keeps_the_other(client, base):
    added = _add(client, "history", {"items": [{
        "type": "episode", "series_title": "Severance", "show_ids": SHOW_IDS, "season": 1, "episode": 2, "watched_at": "2026-04-01T21:00:00.000Z",
    }]}, rewatch=True)
    rewatch = added.json()["key"]

    edited = client.post("/api/tracker/edit", json={"feature": "history", "provider_instance": "default", "key": rewatch, "changes": {"date": "2026-04-02T21:00:00.000Z"}})
    assert edited.status_code == 200
    history = _items(base, "history")
    assert history["tmdb:95396#s01e02"]["watched_at"] == EPISODE["watched_at"]
    moved = edited.json().get("key") or rewatch
    assert history[moved]["watched_at"].startswith("2026-04-02T21:00:00")

    removed = client.post("/api/tracker/delete", json={"feature": "history", "provider_instance": "default", "keys": ["tmdb:95396#s01e02"]})
    assert removed.status_code == 200
    history = _items(base, "history")
    assert "tmdb:95396#s01e02" not in history
    assert history[moved]["season"] == 1 and history[moved]["episode"] == 2


@pytest.mark.parametrize(("guard", "code"), [("_sync_running", "sync_running"), ("_pair_scoped", "pair_scoped")])
def test_blocked_writes_change_nothing(client, base, monkeypatch, guard, code):
    monkeypatch.setattr(trackerAPI, guard, lambda: True)
    ratings, history = _items(base, "ratings"), _items(base, "history")

    rated = _rate(client, {"type": "episode", "season": 1, "episode": 2, "rating": 6})
    watched = _add(client, "history", {"items": [{"type": "movie", "title": "Heat", "ids": {"tmdb": "949"}, "watched_at": "2026-02-01T20:00:00.000Z"}]}, rewatch=True)

    assert (rated.status_code, rated.json()["error"]) == (409, code)
    assert (watched.status_code, watched.json()["error"]) == (409, code)
    assert _items(base, "ratings") == ratings and _items(base, "history") == history


def _ratings_index(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"source": "ratings", "endpoints": [("TRAKT", "default"), ("PLEX", "default")], "rows": rows}


def test_show_rating_ignores_season_and_episode_ratings() -> None:
    index = _ratings_index([
        {"key": "tmdb:1399#show", "_type": "show", "ids": {"tmdb": 1399}, "rating": 6, "sort_epoch": 10, "_endpoints": [("TRAKT", "default")], "_ratings": {("TRAKT", "default"): 6}},
        {"key": "tmdb:1399#season:1", "_type": "season", "ids": {"show_ids": {"tmdb": 1399}}, "season": 1, "rating": 7, "sort_epoch": 20, "_endpoints": [("TRAKT", "default")], "_ratings": {("TRAKT", "default"): 7}},
        {"key": "tmdb:1399#s01e02", "_type": "episode", "ids": {"show_ids": {"tmdb": 1399}}, "season": 1, "episode": 2, "rating": 10, "sort_epoch": 30, "_endpoints": [("PLEX", "default")], "_ratings": {("PLEX", "default"): 10}},
    ])

    result = profile_history.title_presence(index, "show", 1399)

    assert result is not None
    assert result["rating"] == 6
    assert result["present"] == [{**TRAKT, "rating": 6}] and result["missing"] == [PLEX]
    assert result["entry"]["key"] == "tmdb:1399#show"
    assert result["seasons"] == [{"season": 1, "rating": 7, "epoch": 20, "present": [{**TRAKT, "rating": 7}]}]
    assert result["episodes"] == [{"season": 1, "episode": 2, "epoch": 30, "present": [{**PLEX, "rating": 10}], "rating": 10}]


def test_episode_ratings_alone_do_not_rate_the_show() -> None:
    index = _ratings_index([
        {"key": "tmdb:1399#s01e02", "_type": "episode", "ids": {"show_ids": {"tmdb": 1399}}, "season": 1, "episode": 2, "rating": 10, "sort_epoch": 30, "_endpoints": [("PLEX", "default")], "_ratings": {("PLEX", "default"): 10}},
    ])

    result = profile_history.title_presence(index, "show", 1399)

    assert result is not None
    assert result["rating"] is None and result["present"] == [] and "entry" not in result
    assert result["episodes"][0]["rating"] == 10


def _history_state(items: dict[str, Any]) -> dict[str, Any]:
    return {"providers": {"TRAKT": {"history": {"baseline": {"items": items}}}}}


def _episode(episode: int, watched_at: str) -> dict[str, Any]:
    return {"type": "episode", "title": f"S01E0{episode}", "ids": {}, "show_ids": {"tmdb": 1399}, "season": 1, "episode": episode, "watched_at": watched_at}


def test_episode_play_summary_lists_only_that_episodes_watches() -> None:
    state = _history_state({
        "tmdb:1399#s01e02@1767225600": _episode(2, "2026-01-01T00:00:00Z"),
        "tmdb:1399#s01e02@1769904000": _episode(2, "2026-02-01T00:00:00Z"),
        "tmdb:1399#s01e03": _episode(3, "2026-02-02T00:00:00Z"),
    })

    summary = profile_history.title_play_summary(state, {}, None, 1399, "", (1, 2))

    assert [(play["type"], play["season"], play["episode"]) for play in summary["plays"]] == [("episode", 1, 2), ("episode", 1, 2)]
    assert summary["plays"][0]["epoch"] > summary["plays"][1]["epoch"]
    assert all(play["present"][0]["provider"] == "TRAKT" for play in summary["plays"])
    assert profile_history.title_play_summary(state, {}, None, 1399)["plays"] == []
