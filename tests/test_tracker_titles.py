# tests/test_tracker_titles.py
# CrossWatch - Removing every tracker record of a title in one change
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from api import trackerAPI
from cw_platform import access_policy
from cw_platform.tracker_store import FEATURES, TrackerStore
from services import editor_removal, tracker_titles

SHOW = {"tmdb": "4586", "tvdb": "72546"}
GILMORE = {"type": "show", "title": "Gilmore Girls", "year": 2000, "ids": SHOW}
OTHER = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949", "imdb": "tt0113277"}}


def _episode(number: int, ids: dict[str, str] | None = None, title: str = "Gilmore Girls", **extra: Any) -> dict[str, Any]:
    return {"type": "episode", "title": f"S01E{number:02d}", "series_title": title, "season": 1, "episode": number, "ids": {},
            "show_ids": ids if ids is not None else SHOW, **extra}


def _watch(day: int) -> dict[str, Any]:
    return {"watched_at": f"2026-03-{day:02d}T00:00:00.000Z"}


@pytest.fixture()
def base(tmp_path):
    root = tmp_path / "tracker"
    store = TrackerStore(root)
    store.write_state("history", {
        "tmdb:4586#s01e01@1772323200": _episode(1, **_watch(1)),
        "tmdb:4586#s01e01@1772409600": _episode(1, **_watch(2)),
        "tmdb:4586#s01e02@1772496000": _episode(2, **_watch(3)),
        "tmdb:4586#s01e03@1772582400": _episode(3, **_watch(4)),
        "tmdb:949@1772582400": {**OTHER, **_watch(4)},
    })
    store.write_state("ratings", {
        "tmdb:4586": {**GILMORE, "rating": 8}, "tmdb:4586#s01e01": _episode(1, rating=9), "tmdb:949": {**OTHER, "rating": 9},
    })
    store.write_state("progress", {"tmdb:4586#s01e04": _episode(4, progress_percent=40.0)})
    store.write_state("watchlist", {"tmdb:4586": GILMORE, "tmdb:949": OTHER})
    store.write_state("collection", {"tmdb:4586#s01e01": _episode(1)})
    return root


@pytest.fixture(autouse=True)
def baseline(monkeypatch):
    removed: dict[str, set[str]] = {}
    monkeypatch.setattr(editor_removal, "_remove_baseline", lambda provider, instance, feature, keys: removed.setdefault(feature, set()).update(keys))
    return removed


@pytest.fixture()
def cfg(base):
    return {"crosswatch": {"root_dir": str(base)}}


@pytest.fixture()
def client(cfg, monkeypatch):
    return _client(cfg, monkeypatch)


def _client(cfg, monkeypatch, user: dict[str, Any] | None = None) -> TestClient:
    monkeypatch.setattr(trackerAPI, "load_config", lambda: cfg)
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: False)
    app = FastAPI()

    @app.middleware("http")
    async def as_user(request: Request, call_next):
        request.state.cw_user = user
        return await call_next(request)

    app.include_router(trackerAPI.router)
    return TestClient(app)


def _all(root) -> dict[str, dict[str, Any]]:
    return {feature: TrackerStore(root).read_current(feature)["items"] for feature in FEATURES}


def _preview(client, *items):
    return client.post("/api/tracker/titles/preview", json={"items": list(items)}).json()


def _delete(client, expected, *items, instance="default"):
    return client.post("/api/tracker/titles/delete", json={"items": list(items), "expected": expected, "provider_instance": instance})


def test_show_removes_every_type_season_and_episode(client, base, baseline):
    found = _preview(client, GILMORE)["trackers"][0]
    assert found["counts"] == {"watchlist": 1, "history": 4, "ratings": 2, "progress": 1, "collection": 1}
    assert found["titles"] == [{"title": "Gilmore Girls", "year": 2000, "type": "show", "total": 9,
                                "counts": {"watchlist": 1, "history": 4, "ratings": 2, "progress": 1, "collection": 1}}]
    assert _delete(client, 9, GILMORE).json()["count"] == 9
    assert {feature: list(items) for feature, items in _all(base).items()} == {
        "watchlist": ["tmdb:949"], "history": ["tmdb:949@1772582400"], "ratings": ["tmdb:949"], "progress": [], "collection": []}
    assert {"tmdb:4586#s01e01", "tmdb:4586#s01e01@1772323200"} <= baseline["history"]


def test_one_undo_restores_all_types_and_the_status(client, base):
    before = _all(base)
    store = TrackerStore(base)
    client.post("/api/tracker/note", json={"key": "show:tmdb:4586", "status": "dropped"})
    note = store.note("show:tmdb:4586")
    assert note and note["status"] == "dropped"
    batch = _delete(client, 9, GILMORE).json()["batch"]
    assert store.note("show:tmdb:4586") is None
    assert client.post("/api/tracker/undo", json={"batch": batch}).json()["ok"] is True
    assert _all(base) == before
    assert store.note("show:tmdb:4586") == note


def test_movie_and_show_with_the_same_tmdb_number_stay_apart(client, base):
    movie = {"type": "movie", "title": "Gilmore Girls", "year": 1990, "ids": {"tmdb": "4586"}}
    TrackerStore(base).write_state("watchlist", {"tmdb:4586": GILMORE, "tmdb:4586#movie": movie})
    assert _delete(client, 1, movie).json()["counts"]["watchlist"] == 1
    assert _all(base)["watchlist"] == {"tmdb:4586": GILMORE}
    assert len(_all(base)["history"]) == 5


def test_same_name_needs_a_shared_id_and_no_other_tmdb_number(client, base):
    store = TrackerStore(base)
    store.write_state("collection", {
        "a#s01e01": _episode(1, {}), "b#s01e01": _episode(1, {"tvdb": "99"}), "c#s01e01": _episode(1, {"tmdb": "7", "tvdb": "72546"}),
        "tvdb:72546#s01e09": _episode(9, {"tvdb": "72546"}),
    })
    _delete(client, 9, GILMORE)
    assert sorted(_all(base)["collection"]) == ["a#s01e01", "b#s01e01", "c#s01e01"]


def test_rows_follow_an_id_that_only_the_tracker_knows(client, base):
    TrackerStore(base).write_state("collection", {"tvdb:72546#s01e09": _episode(9, {"tvdb": "72546"})})
    assert _preview(client, {"type": "show", "title": "Gilmore Girls", "ids": {"tmdb": "4586"}})["trackers"][0]["counts"]["collection"] == 1


def test_a_title_without_ids_is_not_guessed(client):
    assert _preview(client, {"type": "show", "title": "Gilmore Girls"})["trackers"] == []


def test_episode_selection_becomes_its_show_once(client):
    titles = tracker_titles.titles_of([_episode(1), _episode(2), {"type": "season", "title": "Gilmore Girls", "season": 1, "show_ids": SHOW}, GILMORE])
    assert [(title["show"], title["title"], title["ids"]) for title in titles] == [(True, "Gilmore Girls", SHOW)]
    assert _preview(client, _episode(1))["trackers"][0]["total"] == 9


def test_the_same_show_under_two_ids_counts_once(client):
    by_tvdb = {"type": "show", "title": "Gilmore Girls", "ids": {"tvdb": "72546"}}
    assert _preview(client, GILMORE, by_tvdb)["trackers"][0]["total"] == 9
    assert _delete(client, 9, GILMORE, by_tvdb).json()["count"] == 9


def test_several_titles_are_one_change(client, base):
    batch = _delete(client, 12, GILMORE, OTHER).json()["batch"]
    assert not any(_all(base).values())
    assert [row["count"] for row in client.get("/api/tracker/changes").json()["changes"]] == [12]
    client.post("/api/tracker/undo", json={"batch": batch})
    assert sum(map(len, _all(base).values())) == 12


def test_delete_refuses_when_records_changed_after_the_preview(client, base):
    before = _all(base)
    res = _delete(client, 8, GILMORE)
    assert (res.status_code, res.json()["error"]) == (409, "titles_changed")
    assert _all(base) == before
    assert client.get("/api/tracker/changes").json()["changes"] == []


def test_delete_waits_for_a_running_sync(client, base, monkeypatch):
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: True)
    assert _delete(client, 9, GILMORE).json()["error"] == "sync_running"
    assert len(_all(base)["history"]) == 5


def test_delete_still_succeeds_when_the_saved_inventory_cannot_be_updated(client, base, monkeypatch):
    def broken(*args):
        raise RuntimeError("locked")

    monkeypatch.setattr(editor_removal, "_remove_baseline", broken)
    assert _delete(client, 9, GILMORE).json()["ok"] is True
    assert len(_all(base)["history"]) == 1


def test_too_many_titles_are_refused(client):
    items = [{"type": "movie", "title": str(n), "ids": {"tmdb": n}} for n in range(1, tracker_titles.MAX_TITLES + 2)]
    assert _preview(client, *items)["error"] == "too_many_titles"
    assert _delete(client, 1, *items).json()["error"] == "too_many_titles"


def test_user_reaches_only_their_own_tracker(tmp_path, monkeypatch):
    conf = {"crosswatch": {"root_dir": str(tmp_path / "default"), "instances": {
        "CW-P01": {"label": "Ann", "root_dir": str(tmp_path / "ann")}, "CW-P02": {"label": "Bob", "root_dir": str(tmp_path / "bob")}}}}
    for name in ("default", "ann", "bob"):
        TrackerStore(tmp_path / name).write_state("watchlist", {"tmdb:949": OTHER})
    monkeypatch.setattr(access_policy, "instances_for_user_profile", lambda _cfg, pid, **_: {"CROSSWATCH": ["CW-P01"]})
    client = _client(conf, monkeypatch, {"username": "ann", "profile_id": "ann", "is_admin": False, "permissions": {"write": True}})
    assert [row["instance"] for row in _preview(client, OTHER)["trackers"]] == ["CW-P01"]
    assert _delete(client, 1, OTHER, instance="CW-P02").status_code == 403
    assert _delete(client, 1, OTHER, instance="CW-P01").json()["ok"] is True
    assert [len(TrackerStore(tmp_path / name).read_current("watchlist")["items"]) for name in ("default", "ann", "bob")] == [1, 0, 1]


def test_read_only_user_is_refused():
    from crosswatch import _non_admin_permission_allowed

    for path in ("/api/tracker/titles/preview", "/api/tracker/titles/delete"):
        assert not _non_admin_permission_allowed({"permissions": {"write": False}}, path, "POST")


def test_returns_from_lists_only_accounts_that_can_add_it_back(client, cfg):
    on = {"enable": True, "add": True, "remove": False}
    cfg["pairs"] = [
        {"source": "TRAKT", "target": "CROSSWATCH", "mode": "one-way", "enabled": True, "features": {"history": on}},
        {"source": "CROSSWATCH", "target": "MDBLIST", "mode": "one-way", "enabled": True, "features": {"history": on}},
        {"source": "SIMKL", "target": "CROSSWATCH", "mode": "one-way", "enabled": False, "features": {"history": on}},
    ]
    assert _preview(client, GILMORE)["trackers"][0]["returns_from"] == [{"provider": "TRAKT", "instance": "default"}]
