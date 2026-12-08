# tests/test_event_titles_profile.py
# CrossWatch - Event titles scoped to a viewed user profile
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import eventsAPI


@pytest.fixture()
def seen() -> dict[str, Any]:
    return {}


@pytest.fixture()
def client(monkeypatch: pytest.MonkeyPatch, seen: dict[str, Any]) -> TestClient:
    def list_titles(**kwargs: Any) -> dict[str, Any]:
        seen["row_filter"] = kwargs["row_filter"]
        return {"items": [{"id": 1, "destinations": seen.get("destinations", [])}], "total": 1}

    monkeypatch.setattr(eventsAPI, "load_config", lambda: {})
    monkeypatch.setattr(eventsAPI, "_effective_profile_from_request", lambda _request, requested: requested)
    monkeypatch.setattr(eventsAPI, "_profile_filter", lambda _cfg, profile: {"PLEX": {"home"}} if profile == "family" else {})
    monkeypatch.setattr(eventsAPI._titles, "list_titles", list_titles)
    app = FastAPI()
    app.include_router(eventsAPI.router)
    return TestClient(app)


def test_titles_without_a_profile_stay_unfiltered(client: TestClient, seen: dict[str, Any]) -> None:
    seen["destinations"] = [{"provider": "TRAKT", "instance": "default"}]
    assert client.get("/api/events/titles?domain=sync").json()["items"] == [{"id": 1, "destinations": [{"provider": "TRAKT", "instance": "default"}]}]
    assert seen["row_filter"] is None


def test_titles_for_all_profiles_stay_unfiltered(client: TestClient, seen: dict[str, Any]) -> None:
    seen["destinations"] = [{"provider": "TRAKT", "instance": "default"}]
    assert client.get("/api/events/titles?domain=sync&user_profile=all").json()["items"] == [{"id": 1, "destinations": [{"provider": "TRAKT", "instance": "default"}]}]
    assert seen["row_filter"] is None


def test_titles_only_list_destinations_of_the_viewed_profile(client: TestClient, seen: dict[str, Any]) -> None:
    seen["destinations"] = [{"provider": "PLEX", "instance": "home"}, {"provider": "TRAKT", "instance": "default"}]
    items = client.get("/api/events/titles?domain=sync&user_profile=family").json()["items"]
    assert items == [{"id": 1, "destinations": [{"provider": "PLEX", "instance": "home"}]}]


def test_titles_follow_the_viewed_profile(client: TestClient, seen: dict[str, Any]) -> None:
    assert client.get("/api/events/titles?domain=scrobble&user_profile=family").json()["items"] == [{"id": 1, "destinations": []}]
    allowed = seen["row_filter"]
    assert allowed({"source_provider": "PLEX", "source_instance": "home"})
    assert allowed({"source_provider": "TRAKT", "source_instance": "default", "destination_provider": "PLEX", "destination_instance": "home"})
    assert not allowed({"source_provider": "PLEX", "source_instance": "default", "destination_provider": "TRAKT", "destination_instance": "default"})


def test_titles_are_empty_for_a_profile_without_providers(client: TestClient, seen: dict[str, Any]) -> None:
    assert client.get("/api/events/titles?domain=sync&user_profile=nobody").json()["items"] == []
    assert "row_filter" not in seen
