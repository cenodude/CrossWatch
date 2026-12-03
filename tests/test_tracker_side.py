# tests/test_tracker_side.py
# CrossWatch - Tracker side block with sources, recent changes and activity
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, cast

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import eventsAPI, trackerAPI
from cw_platform.tracker_store import TrackerStore

MOVIE = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": "2026-01-02T00:00:00.000Z"}
RATED = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "rating": 9, "rated_at": "2026-01-03T00:00:00.000Z"}
PAIRS = [
    {"id": "a", "source": "TRAKT", "target": "CROSSWATCH", "mode": "one-way", "features": {"history": {"enable": True}}},
    {"id": "b", "source": "CROSSWATCH", "target": "SIMKL", "mode": "two-way", "features": {"history": True}},
    {"id": "c", "source": "CROSSWATCH", "target": "MDBLIST", "mode": "one-way", "features": {"history": True}},
    {"id": "d", "source": "PLEX", "target": "CROSSWATCH", "mode": "one-way", "features": {"ratings": {"enable": True}}},
    {"id": "e", "source": "EMBY", "target": "CROSSWATCH", "mode": "one-way", "enabled": False, "features": {"history": True}},
]


@pytest.fixture()
def store(tmp_path) -> TrackerStore:
    store = TrackerStore(tmp_path / ".cw_provider")
    store.write_state("history", {"tmdb:949": MOVIE})
    store.write_state("ratings", {"tmdb:949": RATED})
    return store


@pytest.fixture()
def client(store: TrackerStore, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    cfg = {"crosswatch": {"root_dir": str(store.root)}, "pairs": PAIRS}
    monkeypatch.setattr(trackerAPI, "load_config", lambda: cfg)
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda: cfg)
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: False)
    app = FastAPI()
    app.include_router(trackerAPI.router)
    return TestClient(app)


def test_the_change_log_can_be_read_for_one_list(store: TrackerStore) -> None:
    store.change_items("history", [("tmdb:949", "tmdb:949", {**MOVIE, "watched_at": "2026-02-02T00:00:00.000Z"})], action="edit")
    store.change_items("ratings", [("tmdb:949", "tmdb:949", {**RATED, "rating": 7})], action="edit")
    assert store.change_log()[0] == 2
    total, rows = store.change_log(feature="ratings")
    assert total == 1 and [row.feature for row in rows] == ["ratings"]


def test_a_change_that_spans_lists_is_left_to_the_full_log(store: TrackerStore) -> None:
    store.apply([("history", "tmdb:949", None, None), ("ratings", "tmdb:949", None, None)], action="delete")
    store.change_items("ratings", [(None, "tmdb:949", RATED)], action="add")
    assert store.change_log()[0] == 2
    assert [row.action for row in store.change_log(feature="ratings")[1]] == ["add"]
    assert store.change_log(feature="history")[0] == 0


def test_the_side_block_lists_what_feeds_this_list(client: TestClient, store: TrackerStore) -> None:
    store.save_job("import_sources", {"sources": [{"source": "JELLYFIN", "instance": "default", "features": ["history"]},
                                                 {"source": "TRAKT", "instance": "default", "features": ["history"]}]})
    data = client.get("/api/tracker/side", params={"feature": "history"}).json()
    assert [(row["provider"], row["kind"]) for row in data["sources"]] == [("JELLYFIN", "import"), ("SIMKL", "pair"), ("TRAKT", "pair")]
    ratings = client.get("/api/tracker/side", params={"feature": "ratings"}).json()
    assert [row["provider"] for row in ratings["sources"]] == ["PLEX"]


def test_the_side_block_shows_the_last_changes_of_this_list_only(client: TestClient, store: TrackerStore) -> None:
    for rating in (5, 6, 7, 8):
        store.change_items("ratings", [("tmdb:949", "tmdb:949", {**RATED, "rating": rating})], action="edit")
    store.change_items("history", [("tmdb:949", "tmdb:949", {**MOVIE, "watched_at": "2026-02-02T00:00:00.000Z"})], action="edit")
    changes = client.get("/api/tracker/side", params={"feature": "ratings"}).json()["changes"]
    assert len(changes) == 3 and {row["feature"] for row in changes} == {"ratings"}
    assert all(row["undoable"] for row in changes)


def _plan(source: str, target: str, target_instance: str = "default") -> dict[str, Any]:
    return {"event_type": "plan_created", "feature": "history", "source_provider": source, "source_instance": "default",
            "destination_provider": target, "destination_instance": target_instance}


def test_activity_can_be_limited_to_runs_into_one_tracker(monkeypatch: pytest.MonkeyPatch) -> None:
    runs = {1: [_plan("TRAKT", "CROSSWATCH")], 2: [_plan("TRAKT", "SIMKL")], 3: [_plan("TRAKT", "CROSSWATCH", "other")]}
    monkeypatch.setattr(eventsAPI, "get_conn", lambda: None)
    groups = [{"id": gid, "domain": "sync", "operation": "run", "status": "completed", "summary": "Sync run completed"} for gid in runs]
    monkeypatch.setattr(eventsAPI, "_list_groups", lambda **_kw: {"items": groups})
    monkeypatch.setattr(eventsAPI, "_group_events", lambda gid, **_kw: {"items": runs[gid]})
    monkeypatch.setattr(eventsAPI, "_event_row_allowed", lambda *_a: True)
    every = eventsAPI._feature_runs({}, cast(Any, None), "all", "history", 10, None)
    mine = eventsAPI._feature_runs({}, cast(Any, None), "all", "history", 10, None, ("CROSSWATCH", "default"))
    assert [row["id"] for row in every] == [1, 2, 3]
    assert [row["id"] for row in mine] == [1]


def test_a_run_is_only_marked_with_issues_when_this_tracker_had_them(monkeypatch: pytest.MonkeyPatch) -> None:
    import sqlite3

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE events (run_id, feature, event_type, item_key, source_provider, source_instance, destination_provider, destination_instance)")
    conn.execute("INSERT INTO events VALUES ('r1','history','write_failed','k','CROSSWATCH','default','SIMKL','default')")
    conn.execute("INSERT INTO events VALUES ('r1','history','write_failed','k2','TRAKT','default','PLEX','default:2')")
    monkeypatch.setattr(eventsAPI, "get_conn", lambda: conn)
    monkeypatch.setattr(eventsAPI, "_run_feature_issues", lambda _conn, _rid: {"history": 1})
    group = {"id": 1, "domain": "sync", "operation": "run", "status": "warning", "severity": "warn", "summary": "Sync run completed with issues"}
    events = [{"run_id": "r1", **_plan("TRAKT", "CROSSWATCH")}]
    assert eventsAPI._feature_run_item(group, events, events, "history", ("CROSSWATCH", "default"))["status"] == "completed"
    assert eventsAPI._feature_run_item(group, events, events, "history", ("SIMKL", "default"))["status"] == "warning"
    assert eventsAPI._feature_run_item(group, events, events, "history", ("PLEX", "default"))["status"] == "warning"
    assert eventsAPI._feature_run_item(group, events, events, "history")["status"] == "warning"
    conn.execute("DELETE FROM events")
    assert eventsAPI._feature_run_item(group, events, events, "history", ("CROSSWATCH", "default"))["status"] == "warning"


def test_activity_for_one_tracker_looks_back_a_short_way(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[int] = []
    monkeypatch.setattr(eventsAPI, "_list_groups", lambda **kw: asked.append(kw["limit"]) or {"items": []})
    eventsAPI._feature_runs({}, cast(Any, None), "all", "history", 3, None, ("CROSSWATCH", "default"))
    eventsAPI._feature_runs({}, cast(Any, None), "all", "history", 3, None)
    assert asked == [eventsAPI._FEED_ENDPOINT_RUNS, eventsAPI._FEED_FEATURE_RUNS]
