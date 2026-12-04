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
