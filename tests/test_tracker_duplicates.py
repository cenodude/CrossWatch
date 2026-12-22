# tests/test_tracker_duplicates.py
# CrossWatch - Tracker near-duplicate watches
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import trackerAPI
from cw_platform.tracker_store import TrackerStore
from providers.scrobble import routes

MOVIE = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}
EPISODE = {"type": "episode", "title": "Pilot", "series_title": "Goliath", "season": 1, "episode": 1,
           "ids": {}, "show_ids": {"tmdb": "68716"}}


def play(item, when):
    return {**item, "watched_at": when}


@pytest.fixture()
def tracker(tmp_path, monkeypatch):
    root = tmp_path / ".cw_provider"
    TrackerStore(root).write_state("history", {
        "heat@1": play(MOVIE, "2026-01-01T20:00:00.000Z"),
        "heat@2": play(MOVIE, "2026-01-01T20:00:32.000Z"),
        "heat@3": play(MOVIE, "2026-01-01T20:06:00.000Z"),
        "heat@4": play(MOVIE, "2026-01-04T20:00:00.000Z"),
        "goliath@1": play(EPISODE, "2026-02-01T00:00:00.000Z"),
        "goliath@2": play(EPISODE, "2026-02-01T10:00:00.000Z"),
        "goliath@3": play(EPISODE, "2026-02-01T20:00:00.000Z"),
        "goliath-e2": play({**EPISODE, "episode": 2}, "2026-02-01T00:05:00.000Z"),
        "loose-a@1": play({**EPISODE, "series_title": "A", "show_ids": {}}, "2026-03-01T00:00:00.000Z"),
        "loose-b@1": play({**EPISODE, "series_title": "B", "show_ids": {}}, "2026-03-01T00:01:00.000Z"),
        "undated": play(MOVIE, None),
    })
    hours = {"value": 12}
    monkeypatch.setattr(routes, "tracker_rewatch_window_seconds", lambda cfg=None: hours["value"] * 3600)
    monkeypatch.setattr(trackerAPI, "load_config", lambda: {"crosswatch": {"root_dir": str(root)}})
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: False)
    monkeypatch.setattr(trackerAPI, "_pair_scoped", lambda: False)
    app = FastAPI()
    app.include_router(trackerAPI.router)
    return TestClient(app), TrackerStore(root), hours


def groups(client, **params):
    data = client.get("/api/tracker/duplicates", params=params).json()
    return data, [[row["key"] for row in group] for group in data["groups"]]


def test_near_plays_group_from_the_earliest_watch(tracker):
    client, _, _ = tracker
    data, found = groups(client)
    assert found == [["goliath@1", "goliath@2"], ["heat@1", "heat@2", "heat@3"]]
    assert (data["total"], data["removable"], data["window_hours"]) == (2, 3, 12)
    assert groups(client, limit=1, offset=1)[1] == [["heat@1", "heat@2", "heat@3"]]


def test_window_off_only_groups_identical_times(tracker):
    client, store, hours = tracker
    hours["value"] = 0
    assert groups(client)[1] == []
    store.write_state("history", {"a": play(MOVIE, "2026-01-01T20:00:00Z"), "b": play(MOVIE, "2026-01-01T20:00:00.000Z")})
    assert groups(client)[1] == [["a", "b"]]


def test_resolve_keeps_the_earliest_watch_and_can_be_undone(tracker):
    client, store, _ = tracker
    before = set(store.read_current("history")["items"])
    stale = client.post("/api/tracker/duplicates/resolve", json={"expected": 2})
    assert stale.status_code == 409 and stale.json()["error"] == "duplicates_changed"
    assert set(store.read_current("history")["items"]) == before

    done = client.post("/api/tracker/duplicates/resolve", json={"expected": 3})
    assert done.status_code == 200, done.text
    assert done.json()["count"] == 3
    assert before - set(store.read_current("history")["items"]) == {"heat@2", "heat@3", "goliath@2"}
    assert groups(client)[1] == []

    assert client.post("/api/tracker/undo", json={"batch": done.json()["batch"]}).status_code == 200
    assert set(store.read_current("history")["items"]) == before


def test_resolve_waits_for_a_running_sync(tracker, monkeypatch):
    client, store, _ = tracker
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: True)
    before = set(store.read_current("history")["items"])
    assert client.post("/api/tracker/duplicates/resolve", json={"expected": 3}).status_code == 409
    assert set(store.read_current("history")["items"]) == before


def test_resolve_reports_a_play_removed_meanwhile_as_changed(tracker, monkeypatch):
    client, store, _ = tracker
    monkeypatch.setattr(TrackerStore, "duplicate_groups", lambda self, window: [["heat@1", "gone"]])
    before = set(store.read_current("history")["items"])
    response = client.post("/api/tracker/duplicates/resolve", json={"expected": 1})
    assert response.status_code == 409 and response.json()["error"] == "duplicates_changed"
    assert set(store.read_current("history")["items"]) == before
