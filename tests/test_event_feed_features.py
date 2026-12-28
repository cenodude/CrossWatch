# tests/test_event_feed_features.py
# CrossWatch - Activity feed filtered on one feature
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import eventsAPI


def _plan(src: str, dst: str, feature: str, instance: str = "default") -> dict[str, Any]:
    return {"event_type": "plan_created", "feature": feature, "run_id": "r", "source_provider": src, "source_instance": instance,
            "destination_provider": dst, "destination_instance": "default"}


RUNS: dict[int, dict[str, Any]] = {
    1: {"summary": "Sync run completed successfully", "status": "completed", "events": [_plan("PLEX", "TRAKT", "watchlist"), _plan("TRAKT", "PLEX", "watchlist")]},
    2: {"summary": "Sync run completed with issues, 3 unresolved (Watchlist 3)", "status": "warning",
        "events": [_plan("PLEX", "SIMKL", "watchlist"), _plan("PLEX", "TRAKT", "ratings")]},
    3: {"summary": "Sync run completed successfully", "status": "completed", "events": [_plan("PLEX", "TRAKT", "ratings", "home")]},
}


@pytest.fixture()
def calls() -> list[dict[str, Any]]:
    return []


@pytest.fixture()
def client(monkeypatch: pytest.MonkeyPatch, calls: list[dict[str, Any]]) -> TestClient:
    def list_groups(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        if kwargs["domain"] != "sync":
            return {"items": [{"id": 9, "domain": kwargs["domain"], "operation": "scrobble", "status": "completed", "summary": "Watching", "last_event_at": 1}]}
        return {"items": [{"id": key, "domain": "sync", "operation": "run", "last_event_at": 100 - key, **{name: run[name] for name in ("summary", "status")}} for key, run in RUNS.items()]}

    monkeypatch.setattr(eventsAPI, "load_config", lambda: {})
    monkeypatch.setattr(eventsAPI, "_effective_profile_from_request", lambda _request, requested: requested)
    monkeypatch.setattr(eventsAPI, "_profile_filter", lambda _cfg, _profile: {"PLEX": {"home"}})
    monkeypatch.setattr(eventsAPI, "_event_row_allowed", lambda *_args: True)
    monkeypatch.setattr(eventsAPI, "_capture_in_feed", lambda *_args: False)
    monkeypatch.setattr(eventsAPI, "_list_groups", list_groups)
    monkeypatch.setattr(eventsAPI, "_group_events", lambda group_id, **_kwargs: {"items": RUNS.get(group_id, {}).get("events", [])})
    monkeypatch.setattr(eventsAPI, "get_conn", lambda: object())
    monkeypatch.setattr(eventsAPI, "_run_feature_issues", lambda _conn, _run_id: {"watchlist": 3})
    app = FastAPI()
    app.include_router(eventsAPI.router)
    return TestClient(app)


def _items(client: TestClient, query: str) -> list[dict[str, Any]]:
    return client.get(f"/api/events/feed?{query}").json()["items"]


def test_only_runs_with_the_feature_are_returned_with_their_own_routes(client: TestClient) -> None:
    ratings = _items(client, "feature=ratings")
    assert [item["id"] for item in ratings] == [2, 3]
    assert {item["feature"] for item in ratings} == {"ratings"}
    assert "PLEX → TRAKT (Ratings)" in ratings[0]["summary"]
    assert "SIMKL" not in ratings[0]["summary"]
    watchlist = _items(client, "feature=watchlist")
    assert [item["id"] for item in watchlist] == [1, 2]
    assert "PLEX ⇄ TRAKT (Watchlist)" in watchlist[0]["summary"]
    assert watchlist[0]["routes"] == [{"source": {"provider": "PLEX", "instance": "default"},
                                       "destinations": [{"provider": "TRAKT", "instance": "default"}], "more": 0, "both": True}]
    assert ratings[1]["routes"][0]["source"] == {"provider": "PLEX", "instance": "home"}
    assert _items(client, "feature=collection") == []


def test_issues_of_another_feature_are_not_blamed_on_this_one(client: TestClient) -> None:
    assert next(item for item in _items(client, "feature=ratings") if item["id"] == 2)["status"] == "completed"
    assert next(item for item in _items(client, "feature=watchlist") if item["id"] == 2)["status"] == "warning"


def test_limit_and_profile_scope_apply(client: TestClient) -> None:
    assert [item["id"] for item in _items(client, "feature=ratings&limit=1")] == [2]
    assert [item["id"] for item in _items(client, "feature=ratings&user_profile=family")] == [3]


def test_scrobbles_have_their_own_feed_and_the_full_feed_is_unchanged(client: TestClient, calls: list[dict[str, Any]]) -> None:
    assert [item["domain"] for item in _items(client, "feature=scrobble")] == ["scrobble"]
    assert [call["domain"] for call in calls] == ["scrobble"]
    calls.clear()
    everything = _items(client, "limit=8")
    assert {item["id"] for item in everything} >= {1, 2, 3}
    assert [call["domain"] for call in calls] == ["sync", "scrobble", "capture", "backup", "download"]
    assert all("operation" not in call for call in calls)
    calls.clear()
    _items(client, "feature=unknown")
    assert len(calls) == 5


def test_scrobble_feed_items_carry_the_episode_and_sync_items_do_not() -> None:
    group = {"id": 5, "domain": "scrobble", "operation": "scrobble", "status": "completed", "summary": "The Institute -> MOVIEPARADISE, 94%", "last_event_at": 1}
    events = [{"source_provider": "plex", "destination_provider": "movieparadise", "title": "The Institute", "media_type": "episode", "season": "1", "episode": 5}]
    item = eventsAPI._feed_item(group, events)
    assert (item["season"], item["episode"], item["route"]) == (1, 5, "PLEX -> MOVIEPARADISE")
    movie = eventsAPI._feed_item(group, [{"source_provider": "plex", "destination_provider": "movieparadise", "title": "Arrival", "media_type": "movie"}])
    assert (movie["season"], movie["episode"]) == (None, None)
    sync = eventsAPI._feed_item({"id": 6, "domain": "sync", "operation": "run", "status": "completed", "last_event_at": 1}, [{"season": 2, "episode": 3}])
    assert (sync["season"], sync["episode"]) == (None, None)
