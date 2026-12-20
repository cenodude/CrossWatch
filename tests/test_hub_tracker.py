# tests/test_hub_tracker.py
# CrossWatch - CW Tracker status and notes on Hub rows
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import trackerAPI
from cw_platform.tracker_store import TrackerStore
from services import hub_tracker

MOVIE = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949", "imdb": "tt0113277"}, "watched_at": "2026-01-02T00:00:00.000Z"}


@pytest.fixture()
def base(tmp_path):
    root = tmp_path / ".cw_provider"
    TrackerStore(root).write_state("history", {"tmdb:949": MOVIE})
    return root


@pytest.fixture()
def api(base, monkeypatch):
    monkeypatch.setattr(trackerAPI, "load_config", lambda: {"crosswatch": {"root_dir": str(base)}})
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: True)
    app = FastAPI()
    app.include_router(trackerAPI.router)
    return TestClient(app)


def test_hub_rows_find_movie_and_show_notes(base, monkeypatch):
    store = TrackerStore(base)
    store.save_note("movie:tmdb:949", {"type": "movie", "title": "Heat", "status": "completed", "notes": "Great"})
    store.save_note("show:tmdb:95396", {"type": "show", "title": "Severance", "status": "watching"})
    monkeypatch.setattr(hub_tracker, "tracker_instance", lambda *_args: "CW-P01")
    monkeypatch.setattr(hub_tracker, "tracker_store", lambda _cfg, instance: store if instance == "CW-P01" else None)
    monkeypatch.setattr(hub_tracker, "instances", lambda _cfg, _request: [])
    items = [
        {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": 949}},
        {"type": "episode", "title": "Severance", "season": 1, "episode": 2, "ids": {"show_ids": {"tmdb": "95396"}}},
        {"type": "show", "title": "Severance", "ids": {"tmdb": "95396"}},
        {"type": "movie", "title": "Arrival", "ids": {"imdb": "tt2543164"}},
        {"type": "movie", "title": "No ids"},
    ]
    assert hub_tracker.attach_notes({}, None, items) == {"instance": "CW-P01", "tags": [], "instances": [], "automatic_status": True, "month_review": True, "wrapped": True}
    heat, episode, show, arrival, bare = items
    assert heat["cw_note"] == {"key": "movie:tmdb:949", "status": "completed", "notes": True, "type": "movie", "title": "Heat", "year": 1995, "tmdb": "949"}
    assert episode["cw_note"]["key"] == show["cw_note"]["key"] == "show:tmdb:95396"
    assert episode["cw_note"]["status"] == show["cw_note"]["status"] == "watching"
    assert episode["cw_note"]["notes"] is False
    assert arrival["cw_note"] == {"key": "movie:imdb:tt2543164", "status": "", "notes": False, "type": "movie", "title": "Arrival", "year": None, "tmdb": ""}
    assert "cw_note" not in bare


def test_hub_rows_stay_untouched_without_an_active_tracker(monkeypatch):
    monkeypatch.setattr(hub_tracker, "tracker_instance", lambda *_args: "")
    items = [{"type": "movie", "title": "Heat", "ids": {"tmdb": 949}}]
    assert hub_tracker.attach_notes({}, None, items) is None
    assert "cw_note" not in items[0]


def test_status_from_the_hub_creates_a_note_and_clearing_removes_it(api, base):
    key = "movie:tmdb:603"
    refused = api.post("/api/tracker/notes/bulk", json={"keys": [key], "action": "status", "status": "planned"})
    assert refused.status_code == 404
    saved = api.post("/api/tracker/notes/bulk", json={"keys": [key], "action": "status", "status": "planned", "defaults": {key: {"title": "The Matrix", "year": 1999}}})
    assert saved.status_code == 200, saved.text
    note = api.get("/api/tracker/note", params={"key": key}).json()["note"]
    assert (note["status"], note["title"], note["year"], note["type"], note["tmdb"]) == ("planned", "The Matrix", 1999, "movie", "603")
    cleared = api.post("/api/tracker/notes/bulk", json={"keys": [key], "action": "status", "status": ""})
    assert cleared.status_code == 200
    assert api.get("/api/tracker/note", params={"key": key}).json()["note"] is None


def test_note_read_returns_the_note_and_custom_fields(api):
    assert api.post("/api/tracker/note", json={"key": "movie:tmdb:949", "status": "completed", "notes": "Again", "tags": ["crime"]}).status_code == 200
    data = api.get("/api/tracker/note", params={"key": "movie:tmdb:949"}).json()
    assert data["note"]["notes"] == "Again" and data["note"]["tags"] == ["crime"]
    assert isinstance(data["fields"], list)
    assert api.get("/api/tracker/note", params={"key": "bogus"}).status_code == 400


def test_hub_follows_the_tracker_instance_of_the_viewed_profile(monkeypatch):
    monkeypatch.setattr(hub_tracker, "profile_instances_map", lambda _cfg, profile: {"CROSSWATCH": ["CW-P02"]} if profile == "P2" else {})
    monkeypatch.setattr(hub_tracker, "user_can_access_instance", lambda _cfg, user, _provider, instance: user is None or instance == "CW-P02")
    for user, profile, expected in [(None, "", "default"), (None, "P2", "CW-P02"), (None, "P9", ""), ({"profile_id": "P2"}, "P2", "CW-P02"), ({"profile_id": "P3"}, "", "")]:
        monkeypatch.setattr(hub_tracker, "request_user", lambda _request, user=user: user)
        monkeypatch.setattr(hub_tracker, "_profile", lambda _cfg, _request, _requested="", profile=profile: profile)
        assert hub_tracker.tracker_instance({}, object()) == expected


def test_hub_uses_the_picked_tracker_only_when_the_user_may_open_it(monkeypatch):
    monkeypatch.setattr(hub_tracker, "list_instance_ids", lambda _cfg, _provider: ["default", "CW-P02"])
    monkeypatch.setattr(hub_tracker, "user_can_access_instance", lambda _cfg, user, _provider, instance: user is None or instance == "default")
    monkeypatch.setattr(hub_tracker, "_profile", lambda *_args: "")
    monkeypatch.setattr(hub_tracker, "request_user", lambda _request: None)
    assert hub_tracker.tracker_instance({}, object(), "", "CW-P02") == "CW-P02"
    assert hub_tracker.tracker_instance({}, object(), "", "CW-P09") == "default"
    monkeypatch.setattr(hub_tracker, "request_user", lambda _request: {"profile_id": "P1"})
    assert hub_tracker.tracker_instance({}, object(), "", "CW-P02") == ""


def test_hub_reviews_follow_the_tracker_options(base, monkeypatch):
    from services import tracker_month

    store = TrackerStore(base)
    monkeypatch.setattr(hub_tracker, "tracker_instance", lambda *_args: "default")
    monkeypatch.setattr(hub_tracker, "tracker_store", lambda _cfg, instance: store)
    monkeypatch.setattr(tracker_month, "available_month_review", lambda _store, _cfg: {"month": "2026-11", "titles": [{"poster": "a.jpg"}]})
    monkeypatch.setattr(tracker_month, "available_wrapped", lambda _store, _cfg: {"year": "2026", "posters": []})
    assert hub_tracker.reviews({}, None) == {"instance": "default", "review_month": "2026-11", "month_titles": [{"poster": "a.jpg"}], "wrapped": {"year": "2026", "posters": []}}
    assert hub_tracker.reviews({"crosswatch": {"month_review": False, "wrapped": "off"}}, None) == {"instance": "default", "review_month": "", "month_titles": [], "wrapped": {}}
    monkeypatch.setattr(hub_tracker, "tracker_store", lambda _cfg, instance: None)
    assert hub_tracker.reviews({}, None) == {"instance": ""}


def test_hub_status_and_tag_filters_match_rows_by_id_and_title(base, monkeypatch):
    store = TrackerStore(base)
    store.save_note("movie:tmdb:949", {"type": "movie", "title": "Heat", "status": "completed", "tags": ["crime"]})
    store.save_note("show:tmdb:95396", {"type": "show", "title": "Severance", "status": "watching"})
    monkeypatch.setattr(hub_tracker, "tracker_instance", lambda *_args: "default")
    monkeypatch.setattr(hub_tracker, "tracker_store", lambda _cfg, instance: store)
    heat = {"type": "movie", "title": "Heat", "ids": {"tmdb": 949}}
    episode = {"type": "episode", "title": "Severance", "ids": {"tvdb": 1}}
    other = {"type": "movie", "title": "Arrival", "ids": {"tmdb": 329865}}

    def kept(**filters):
        keep = hub_tracker.note_matcher({}, None, "", filters.get("status", ""), filters.get("tag", ""))
        assert keep is not None
        return [row["title"] for row in (heat, episode, other) if keep(row)]

    assert hub_tracker.note_matcher({}, None) is None
    assert kept(status="completed") == ["Heat"]
    assert kept(status="watching") == ["Severance"]
    assert kept(status="none") == ["Arrival"]
    assert kept(tag="crime") == ["Heat"]
    assert kept(tag="crime", status="watching") == []
    assert hub_tracker.note_matcher({}, None, "", "bogus", "") is None


def test_hub_status_filter_reads_every_note_past_the_first_page(base, monkeypatch):
    store = TrackerStore(base)
    store.save_note("movie:tmdb:949", {"type": "movie", "title": "Heat", "status": "completed"})
    newer = {f"movie:tmdb:{900000 + n}": {"title": f"Movie {n}"} for n in range(250)}
    store.change_notes(list(newer), status="completed", defaults=newer)
    monkeypatch.setattr(hub_tracker, "tracker_instance", lambda *_args: "default")
    monkeypatch.setattr(hub_tracker, "tracker_store", lambda _cfg, instance: store)
    keep = hub_tracker.note_matcher({}, None, "", "completed", "")
    assert keep is not None
    assert keep({"type": "movie", "title": "Heat", "ids": {"tmdb": 949}})
    assert keep({"type": "movie", "title": "Movie 0", "ids": {"tmdb": 900000}})


def test_bulk_status_targets_reuse_existing_notes_and_skip_rows_without_ids(base, monkeypatch):
    store = TrackerStore(base)
    store.save_note("movie:imdb:tt0113277", {"type": "movie", "title": "Heat", "status": "planned"})
    monkeypatch.setattr(hub_tracker, "tracker_store", lambda _cfg, instance: store if instance == "default" else None)
    items = [
        {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949", "imdb": "tt0113277"}},
        {"type": "episode", "title": "Severance", "season": 1, "episode": 1, "show_ids": {"tmdb": "95396"}},
        {"type": "episode", "title": "Severance", "season": 1, "episode": 2, "show_ids": {"tmdb": "95396"}},
        {"type": "movie", "title": "No ids"},
    ]
    assert hub_tracker.note_targets({}, "default", items) == {
        "movie:imdb:tt0113277": {"title": "Heat", "year": 1995},
        "show:tmdb:95396": {"title": "Severance", "year": None},
    }
    assert hub_tracker.note_targets({}, "other", items) == {}
