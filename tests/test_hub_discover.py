# tests/test_hub_discover.py
# CrossWatch - Tests for the Hub Discover lists, suggestions and hidden titles
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import time
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import ui_frontend
from api import profileAPI
from cw_platform.config_base import save_config
from cw_platform.local_db import discover as store
from services import hub_discover, profile_history
from services.profile_history_store import write_memory
from services.request_servers import marks as title_marks

DAY = 86400
TODAY = hub_discover.today()
URL = "/api/profile/discover"


def _row(tmdb, days=-10, genres=(18,), **extra):
    released = (TODAY + timedelta(days=days)).isoformat()
    return {"id": tmdb, "title": f"Title {tmdb}", "release_date": released, "first_air_date": released, "genre_ids": list(genres), "vote_count": 400, "vote_average": 7.6,
            "poster_path": "/p.jpg", "backdrop_path": "/b.jpg", "overview": "Words about it.", "original_language": "en", **extra}


class Tmdb:
    def __init__(self):
        self.calls = []
        self.down = False
        self.at = 1.0

    def get_response(self, url, params, **_options):
        path = url.removeprefix(hub_discover.API)
        self.calls.append(path)
        if self.down:
            raise RuntimeError("TMDB is down")
        return SimpleNamespace(data=self.answer(path, params), fetched_at=self.at)

    def answer(self, path, params):
        base = 1000 if "movie" in path else 2000
        if path.startswith("genre/"):
            return {"genres": [{"id": 18, "name": "Drama"}, {"id": 35, "name": "Comedy"}]}
        if path.startswith("trending/"):
            return {"results": [_row(base + number) for number in range(3)]}
        if not path.startswith("discover/"):
            return {"title": "Favourite", "name": "Favourite", "genres": [{"id": 18}], "original_language": "en", "release_date": "2026-01-01",
                    "recommendations": {"results": [_row(base + 400 + number, -900) for number in range(6)]}}
        if params.get("vote_count.gte"):
            return {"results": [_row(base, -900), *(_row(base + 100 + number + 10 * params.get("page", 1), -900) for number in range(4))]}
        first = params.get("primary_release_date.gte") or params.get("first_air_date.gte")
        if first >= (TODAY - timedelta(days=7)).isoformat():
            return {"results": [_row(base + 200, -1), _row(base + 201, 30), _row(base + 202, 3), _row(base + 203, 5, poster_path=None)]}
        return {"results": [_row(base + 300 + number) for number in range(8)]} if params["page"] == 1 else {"results": []}


@pytest.fixture
def app(config_base, monkeypatch):
    tmdb = Tmdb()
    now = time.time()
    rows = [{"key": f"movie:{tmdb_id}", "_type": "movie", "type": "movie", "tmdb": str(tmdb_id), "ids": {"tmdb": str(tmdb_id)}, "title": f"Seen {tmdb_id}", "sort_epoch": int(now - 3 * DAY)} for tmdb_id in (1302, 1111)]
    seen = {"_store": write_memory({}, rows, **profile_history._builders()), "rows": None}
    none = {"_store": write_memory({}, [], **profile_history._builders()), "rows": None}
    world = SimpleNamespace(tmdb=tmdb, cfg={"tmdb": {"api_key": "key"}}, user={"is_admin": True, "username": "admin"}, uid="admin", own="", history=seen, none=none, signal="a", base=config_base)
    monkeypatch.setattr(profileAPI, "CONFIG_DIR", str(config_base))
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: (world.cfg, {}, world.uid, {}, world.user, "token"))
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda cfg, token, wanted: wanted or world.own)
    monkeypatch.setattr(profileAPI, "_origin_allowed", lambda request: request.headers.get("origin") != "https://other.test")
    monkeypatch.setattr(profileAPI, "_profile_history_index", lambda cfg, profile, source, **_: (world.history if source == "synced" else world.none, "v1"))
    monkeypatch.setattr(profileAPI, "_search_history_index", lambda cfg, profile, source: world.history if source == "synced" else world.none)
    monkeypatch.setattr(profileAPI, "build_title_marks", lambda cfg, profile, kind, ids, *, watchlist: {"1302": {"history": ["X"]}, "1001": {"history": ["X"]}, **({"2001": {"watchlist": ["X"]}} if watchlist else {})})
    monkeypatch.setattr(title_marks, "signal", lambda cfg, profile: world.signal)
    monkeypatch.setattr(title_marks, "dropped_tokens", lambda cfg, profile: set())
    monkeypatch.setattr("providers.metadata._meta_TMDB.TmdbProvider", lambda *_args: tmdb)
    server = FastAPI()
    server.include_router(profileAPI.router)
    with TestClient(server) as client:
        world.client = client
        world.get = lambda path="": client.get(URL + path).json()
        world.hide = lambda token, on=True, query="", **more: client.post(f"{URL}/hidden{query}", json={"type": token.split(":")[0], "tmdb": token.split(":")[1], "title": "Some title", "year": 2026, "hidden": on}, **more)
        yield world


def ids(items):
    return [f"{item['type']}:{item['tmdb']}" for item in items]


def test_lists_skip_what_is_watched_or_already_shown_and_sort_coming_soon(app):
    body = app.get()
    assert ids(body["trending"]) == ["movie:1000", "show:2000", "movie:1001", "show:2001", "movie:1002", "show:2002"]
    assert body["trending"][0] == {"type": "movie", "tmdb": "1000", "title": "Title 1000", "year": int((TODAY - timedelta(days=10)).isoformat()[:4]), "date": (TODAY - timedelta(days=10)).isoformat(),
                                   "overview": "Words about it.", "score": 7.6, "votes": 400, "genres": ["Drama"], "backdrop": True}
    assert body["trending"][2]["watched"] is True and body["trending"][3]["listed"] is True
    assert "movie:1000" not in ids(body["popular"]) and "movie:1111" not in ids(body["popular"]) and "movie:1112" in ids(body["popular"])
    assert ids(body["soon"]) == ["movie:1202", "show:2202", "movie:1201", "show:2201"]
    assert body["hidden"] == 0


def test_picks_use_the_history_and_leave_out_what_is_known(app):
    body = app.get("/picks")
    assert body["personal"] is True and body["stale"] is False
    assert "movie:1302" not in ids(body["new"]) and "movie:1303" in ids(body["new"])
    assert body["linked"][0]["seed"] in [{"type": "movie", "tmdb": tmdb, "title": "Favourite"} for tmdb in ("1302", "1111")]
    assert len(body["linked"][0]["items"]) >= 4


def test_without_history_the_picks_are_new_releases(app):
    app.history = app.none
    body = app.get("/picks")
    assert body["personal"] is False and body["linked"] == [] and len(body["new"]) == 16
    assert not any("because" in item for item in body["new"])


def test_saved_picks_answer_first_and_are_only_rebuilt_when_something_changed(app):
    first = app.get("/picks")
    app.tmdb.calls.clear()
    assert app.get("/picks") == first
    assert not [path for path in app.tmdb.calls if not path.startswith("discover/")]
    app.signal = "b"
    assert app.get("/picks")["stale"] is True
    assert app.get("/picks?refresh=1")["stale"] is False
    assert app.get("/picks")["stale"] is False


def test_saved_picks_survive_when_tmdb_does_not_answer(app):
    first = app.get("/picks")
    app.tmdb.down, app.signal = True, "b"
    assert ids(app.get("/picks?refresh=1")["new"]) == ids(first["new"])
    assert app.get()["trending"] == []


def test_without_an_answer_from_tmdb_no_titles_are_looked_up_and_nothing_is_saved(app):
    app.tmdb.down = True
    assert app.get("/picks") == {"ok": True, "available": True, "personal": False, "new": [], "linked": [], "stale": False}
    assert app.tmdb.calls and all(path.startswith("discover/") for path in app.tmdb.calls)
    app.tmdb.down = False
    assert app.get("/picks")["personal"] is True


def test_suggestions_do_not_keep_ratings_and_watchlist_warm(app, monkeypatch):
    asked = {}

    def read(cfg, profile, source, **options):
        asked[source] = options
        return (app.history if source == "synced" else app.none), "v1"

    monkeypatch.setattr(profileAPI, "_profile_history_index", read)
    app.get("/picks")
    assert asked == {**dict.fromkeys(("synced", "scrobble"), {"remember": True, "settle": True}), **dict.fromkeys(("ratings", "watchlist"), {"remember": False, "settle": False})}


def test_not_interested_hides_a_title_everywhere_and_can_be_put_back(app):
    app.get("/picks")
    for token in ("movie:1303", "show:2000"):
        assert app.hide(token).json() == {"ok": True}
    stale = app.get("/picks")
    assert stale["stale"] is True and "movie:1303" not in ids(stale["new"])
    assert "movie:1303" not in ids(app.get("/picks?refresh=1")["new"])
    lists = app.get()
    assert "show:2000" not in ids(lists["trending"]) and lists["hidden"] == 2
    assert sorted(ids(app.get("/hidden")["items"])) == ["movie:1303", "show:2000"]
    app.hide("movie:1303", False)
    assert "movie:1303" in ids(app.get("/picks?refresh=1")["new"])
    assert app.get("/hidden")["items"] == [{"type": "show", "tmdb": "2000", "title": "Some title", "year": 2026}]


def test_only_valid_titles_of_the_own_profile_can_be_hidden(app):
    for token in ("movie:0", "movie:1x", "person:5", "movie:12345678901"):
        assert app.hide(token).status_code == 400
    assert app.client.post(f"{URL}/hidden", json={"type": "movie", "tmdb": "5", "hidden": "yes"}).status_code == 400
    assert app.hide("movie:5", query="?user_profile=bob").status_code == 403
    assert app.hide("movie:5", headers={"Origin": "https://other.test"}).status_code == 403
    assert app.get("/hidden")["items"] == []


def test_profiles_keep_their_own_list_and_lose_it_when_removed(app):
    app.own = "alice"
    app.hide("movie:7")
    app.get("/picks")
    assert ids(app.get("/hidden")["items"]) == ["movie:7"]
    app.own = "bob"
    assert app.get("/hidden")["items"] == []
    store.forget(app.base, "alice")
    assert store.hidden(app.base, "alice") == [] and store.saved(app.base, "alice") is None


def test_without_watchlist_permission_nothing_about_the_watchlist_is_told(app):
    app.uid, app.user = "sam", {"id": "sam", "permissions": {"watchlist": False}}
    assert not any(item.get("listed") for item in app.get()["trending"])


def test_without_a_tmdb_key_nothing_is_read(app):
    app.cfg = {"tmdb": {"api_key": " "}}
    assert app.get() == app.get("/picks") == {"ok": True, "available": False}
    assert app.tmdb.calls == []


@pytest.mark.parametrize(("key", "shown"), [("key", True), ("", False)])
def test_the_tab_and_the_row_need_a_tmdb_key(config_base, key, shown):
    save_config({"tmdb": {"api_key": key}})
    hub = ui_frontend.get_hub_html({"is_admin": True, "username": "admin"})
    page = ui_frontend.get_profile_html({"is_admin": True, "username": "admin"})
    for part in ('data-profile-tab="discover"', 'id="profile-panel-discover"', 'id="profile-discover-row"', "hub-discover.js"):
        assert (part in hub) is shown, part
    assert ("profile.discover.spotlight" in page) is shown
