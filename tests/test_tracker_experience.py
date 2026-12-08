# tests/test_tracker_experience.py
# CrossWatch - Tracker timeline, title panel, shows, stats and logging watches
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import trackerAPI
from cw_platform.tracker_store import TrackerStore

NOW = datetime.now(timezone.utc)


def _at(days: float) -> str:
    return (NOW - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


HEAT = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949", "imdb": "tt0113277"}}
MATRIX = {"type": "movie", "title": "The Matrix", "year": 1999, "ids": {"tmdb": "603"}}


def _ep(season, episode, days, title="Severance", tmdb="95396"):
    return {"type": "episode", "title": f"S{season:02d}E{episode:02d}", "series_title": title, "series_year": 2022,
            "season": season, "episode": episode, "ids": {}, "show_ids": {"tmdb": tmdb}, "watched_at": _at(days)}


@pytest.fixture()
def base(tmp_path):
    root = tmp_path / ".cw_provider"
    store = TrackerStore(root)
    store.write_state("history", {
        "tmdb:949": {**HEAT, "watched_at": _at(2)},
        "tmdb:95396#s01e01": _ep(1, 1, 0.1),
        "tmdb:95396#s01e02": _ep(1, 2, 0.05),
        "tmdb:95396#s02e01": _ep(2, 1, 40),
        "tmdb:1399#s01e01": _ep(1, 1, 400, title="Game of Thrones", tmdb="1399"),
    })
    store.write_state("ratings", {"tmdb:949": {**HEAT, "rating": 8, "rated_at": _at(2)}})
    store.write_state("watchlist", {"tmdb:603": MATRIX})
    return root


class FakeTmdb:
    def lookup(self, kind, tmdb, **_):
        assert kind == "show"
        return SimpleNamespace(data={
            "id": int(tmdb), "name": "Severance", "status": "Returning Series",
            "seasons": [{"season_number": 0, "episode_count": 3, "name": "Specials"},
                        {"season_number": 1, "episode_count": 9, "name": "Season 1"},
                        {"season_number": 2, "episode_count": 10, "name": "Season 2"}],
            "next_episode_to_air": {"season_number": 2, "episode_number": 4, "air_date": "2026-12-01"},
        }, fetched_at=1.0, source="cache")


@pytest.fixture()
def client(base, monkeypatch):
    cfg = {"crosswatch": {"root_dir": str(base)}, "tmdb": {"api_key": "k"}}
    monkeypatch.setattr(trackerAPI, "load_config", lambda: cfg)
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: False)
    monkeypatch.setattr(trackerAPI, "_tmdb_provider", lambda: FakeTmdb())
    app = FastAPI()
    app.include_router(trackerAPI.router)
    test_client = TestClient(app)
    test_client.cfg = cfg
    return test_client


def _items(base, feature):
    return TrackerStore(base).read_current(feature)["items"]


def test_history_rows_include_saved_half_point_ratings(client, base):
    store = TrackerStore(base)
    store.write_state("ratings", {"tmdb:949": {**HEAT, "rating": 7.5, "rated_at": _at(1)}})
    rows = client.get("/api/tracker/items", params={"feature": "history"}).json()["items"]
    heat = next(row for row in rows if row["title"] == "Heat")
    assert heat["user_rating"] == 7.5
    assert heat["rating"] is None
    assert all(row["user_rating"] is None for row in rows if row["type"] == "episode")


def test_history_episode_rating_does_not_leak_to_other_episodes(client, base):
    store = TrackerStore(base)
    store.write_state("ratings", {"tmdb:95396#s01e01": {**_ep(1, 1, 1), "rating": 8.5, "rated_at": _at(1)}})
    rows = client.get("/api/tracker/items", params={"feature": "history"}).json()["items"]
    assert next(row for row in rows if row["key"] == "tmdb:95396#s01e01")["user_rating"] == 8.5
    assert next(row for row in rows if row["key"] == "tmdb:95396#s01e02")["user_rating"] is None


def test_show_progress_without_a_key_stays_quiet(client):
    client.cfg.pop("tmdb")
    assert client.get("/api/tracker/show-progress", params={"tmdb": "95396"}).json() == {"ok": True, "available": False}


def _aired_detail(last, upcoming):
    return {"status": "Returning Series",
            "seasons": [{"season_number": 1, "episode_count": 9, "name": "Season 1"},
                        {"season_number": 2, "episode_count": 10, "name": "Season 2"},
                        {"season_number": 3, "episode_count": 6, "name": "Season 3"}],
            "last_episode_to_air": last, "next_episode_to_air": upcoming}


@pytest.mark.parametrize(("last", "upcoming", "total", "seasons"), [
    ({"season_number": 2, "episode_number": 3}, {"season_number": 2, "episode_number": 4, "air_date": "2099-01-01"}, 12, [(1, 9), (2, 3)]),
    ({"season_number": 2, "episode_number": 3}, {"season_number": 2, "episode_number": 4, "air_date": "2020-01-01"}, 13, [(1, 9), (2, 4)]),
    ({"season_number": 2, "episode_number": 10}, None, 19, [(1, 9), (2, 10)]),
    (None, None, 10, [(1, 9), (2, 1)]),
])
def test_show_progress_counts_only_aired_episodes(client, monkeypatch, last, upcoming, total, seasons):
    monkeypatch.setattr(trackerAPI, "_show_detail", lambda *_: _aired_detail(last, upcoming))
    data = client.get("/api/tracker/show-progress", params={"tmdb": "95396"}).json()
    assert data["total"] == total
    assert [(row["season"], row["episodes"]) for row in data["seasons"]] == seasons
    assert data["watched"] == (3 if total else 0)


def test_show_progress_counts_watched_episodes_past_stale_last_aired(client, base, monkeypatch):
    rows = {"tmdb:95396#s01e01": _ep(1, 1, 0.1), "tmdb:95396#s01e02": _ep(1, 2, 0.05)}
    rows.update({f"tmdb:95396#s02e0{n}": _ep(2, n, 1) for n in range(1, 6)})
    rows["tmdb:95396#s09e01"] = _ep(9, 1, 1)
    TrackerStore(base).write_state("history", rows)
    monkeypatch.setattr(trackerAPI, "_show_detail", lambda *_: _aired_detail({"season_number": 2, "episode_number": 1}, None))
    data = client.get("/api/tracker/show-progress", params={"tmdb": "95396"}).json()
    assert [(row["season"], row["episodes"]) for row in data["seasons"]] == [(1, 9), (2, 5)]
    assert data["watched"] == 7


@pytest.mark.parametrize(("cached", "available"), [(True, True), (False, False)])
def test_show_progress_uses_the_cached_show_when_tmdb_fails(client, monkeypatch, cached, available):
    class DownTmdb(FakeTmdb):
        def lookup(self, kind, tmdb, **_):
            raise ConnectionError("down")

        def peek_show(self, tmdb):
            return FakeTmdb.lookup(self, "show", tmdb) if cached else None

    monkeypatch.setattr(trackerAPI, "_tmdb_provider", lambda: DownTmdb())
    data = client.get("/api/tracker/show-progress", params={"tmdb": "95396"}).json()
    assert data["available"] is available


@pytest.mark.parametrize(("air_date", "nxt", "next_air"), [
    ("2020-01-01", {"season": 2, "episode": 2}, None),
    ("2099-01-01", None, {"season": 2, "episode": 2, "date": "2099-01-01"}),
])
def test_show_progress_next_up_once_the_next_episode_aired(client, monkeypatch, air_date, nxt, next_air):
    upcoming = {"season_number": 2, "episode_number": 2, "air_date": air_date}
    monkeypatch.setattr(trackerAPI, "_show_detail", lambda *_: _aired_detail({"season_number": 2, "episode_number": 1}, upcoming))
    data = client.get("/api/tracker/show-progress", params={"tmdb": "95396"}).json()
    assert data["next"] == nxt
    assert data["next_air"] == next_air


def test_summary_lists_where_an_add_spreads(client):
    client.cfg["pairs"] = [{"source": "CROSSWATCH", "target": "TRAKT", "features": {"history": {"enable": True, "add": True}}}]
    effects = client.get("/api/tracker/summary").json()["delete_effects"]
    assert effects["history"]["adds"] == [{"provider": "TRAKT", "instance": "default"}]
