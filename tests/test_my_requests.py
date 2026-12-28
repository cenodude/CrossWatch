# tests/test_my_requests.py
# CrossWatch - My requests page tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from datetime import date, timedelta
from typing import Any

import pytest
import requests
from fastapi import FastAPI, Request, Response
from fastapi.testclient import TestClient

from cw_platform import config_base as config
from cw_platform.local_db import request_asks as store
from services.request_servers import asks, library, service
from services.request_servers.base import ADDED, ALREADY_THERE, FAILED, UPDATED, Result, Title
from services.request_servers.radarr import Radarr
from services.request_servers.sonarr import Sonarr
from tests.test_request_servers import ARR, KIDS, UID, Server

MOVIES = "0c1cec66a4c4907a0b7e04c2551fcc3a"[:32]
SHOWS = "ab5feac061b64db2a41a06e4b474eedd"
ALICE = "alice-0001"
OWNER = {"id": "admin", "is_admin": True}
KID = {"id": "u1", "is_admin": False, "profile_id": KIDS, "permissions": {"write": True}}
ALI = {"id": "u2", "is_admin": False, "profile_id": ALICE, "permissions": {"write": True}}
LOST = {"id": "u3", "is_admin": False, "profile_id": ""}
DUNE = {"media_type": "movie", "tmdb": 438631, "title": "Dune", "year": 2021, "servers": [{"server": "RADARR:default", "op": "add"}]}


def _cfg() -> dict[str, Any]:
    arr = {"server_url": "http://one.test", "api_key": "one", "root_folder": "/media", "quality_profile_id": 4}
    both = {"instance_uids": [UID, SHOWS], "manual_instance_uids": [UID, SHOWS]}
    return {
        "radarr": dict(arr), "sonarr": dict(arr),
        "provider_instance_ids": {UID: {"provider": "RADARR", "instance": "default"}, SHOWS: {"provider": "SONARR", "instance": "default"}},
        "user_profiles": {KIDS: {"label": "Kids", **both}, ALICE: {"label": "Alice", **both}},
    }


class Site:
    def __init__(self, server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
        from api import downloadsAPI, myRequestsAPI, requestsAPI

        self.cfg, self.user, self.server = _cfg(), OWNER, server
        for module in (downloadsAPI, myRequestsAPI, requestsAPI, config):
            monkeypatch.setattr(module, "load_config", lambda: self.cfg)
        monkeypatch.setattr(library, "refresh", lambda *_args, **_kwargs: None)
        app = FastAPI()

        @app.middleware("http")
        async def signed_in(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
            request.state.cw_user = self.user
            return await call_next(request)

        for module in (downloadsAPI, myRequestsAPI, requestsAPI):
            app.include_router(module.router)
        self.http = TestClient(app)

    def get(self, path: str = "", **params: Any) -> dict[str, Any]:
        return self.http.get(f"/api/requests/mine{path}", params=params).json()

    def post(self, path: str, body: dict[str, Any], **params: Any) -> dict[str, Any]:
        return self.http.post(f"/api/requests/{path}", json=body, params=params).json()

    def titles(self, **params: Any) -> list[str]:
        return [row["media"]["title"] for row in self.get(**params)["requests"]]


@pytest.fixture()
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    return Server(monkeypatch)


@pytest.fixture()
def site(config_base: Any, server: Server, monkeypatch: pytest.MonkeyPatch) -> Site:
    return Site(server, monkeypatch)


def _movie(tmdb: int = 438631, **extra: Any) -> dict[str, Any]:
    return {"id": 7, "title": "Dune", "year": 2021, "tmdbId": tmdb, "monitored": True, "isAvailable": True, "hasFile": False, **extra}


def _transfer(**extra: Any) -> dict[str, Any]:
    return {"id": 1, "movieId": 7, "movie": _movie(), "downloadId": "A", "title": "Dune.2021.GROUP-secret", "size": 1000, "sizeleft": 400, "timeleft": "00:10:00", "status": "downloading", "trackedDownloadState": "downloading", "indexer": "HiddenIndexer", **extra}


def _paged(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"records": rows, "totalRecords": len(rows)}


def _ask(site: Site, user: dict[str, Any], tmdb: int = 1, title: str = "Dune", **extra: Any) -> None:
    server = service.get_server(site.cfg, extra.pop("kind", "radarr"))
    assert server is not None
    kind = "show" if server.kind == "sonarr" else "movie"
    asks.record(site.cfg, asks.owner_of(user), server, Title(kind, title, tmdb=tmdb), extra.pop("result", Result(ADDED)), **extra)


def test_everyone_sees_only_their_own_requests(site: Site) -> None:
    server = site.server
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "/api/v3/movie", (201, {"id": 7}))
    site.user = KID
    assert site.post("add", DUNE)["ok"]
    site.user = ALI
    assert site.titles() == [] and site.titles(everyone=True) == []
    _ask(site, ALI, 2, "Heat")
    data = site.get(everyone=True)
    assert ([row["media"]["title"] for row in data["requests"]], data["people"], data["admin"]) == (["Heat"], [], False)
    assert site.get("/check", server="RADARR:default", ids="1", everyone=True)["requests"] == []
    assert site.post("mine/again", {"id": 1}) == {"ok": False, "error": "request_gone"}
    assert site.post("mine/remove", {"ids": [1]})["removed"] == 0
    site.user = OWNER
    assert site.titles() == []
    data = site.get(everyone=True)
    assert [row["media"]["title"] for row in data["requests"]] == ["Heat", "Dune"] or {row["media"]["title"] for row in data["requests"]} == {"Heat", "Dune"}
    assert {row["label"] for row in data["people"]} == {"Kids", "Alice"}


def test_view_as_shows_and_asks_for_that_person(site: Site) -> None:
    server = site.server
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "/api/v3/movie", (201, {"id": 7}))
    assert site.post("add", DUNE, user_profile=KIDS)["ok"]
    assert site.titles() == []
    assert site.http.get("/api/requests/mine", headers={"X-CW-View-As": KIDS}).json()["requests"][0]["mine"] is True
    seen = site.http.get("/api/requests/mine?everyone=true", headers={"X-CW-View-As": ALICE}).json()
    assert seen["requests"] == [] and seen["people"] == []


def test_a_user_without_a_profile_or_server_gets_nothing(site: Site) -> None:
    _ask(site, KID)
    site.user = LOST
    assert site.http.get("/api/requests/mine").status_code == 403
    assert site.http.post("/api/requests/mine/remove", json={"ids": [1]}).status_code == 403
    site.user = KID
    site.cfg["user_profiles"][KIDS].update(instance_uids=[], manual_instance_uids=[])
    assert site.get()["requests"] == [] and site.get()["servers"] == []
    assert site.http.get("/api/requests/mine/live?server=RADARR:default").status_code == 403
    assert site.http.get("/api/requests/mine/check?server=RADARR:default").status_code == 403
    assert not site.server.calls


@pytest.mark.parametrize(("user", "result", "again", "seasons", "kept"), [
    (KID, Result(ADDED), False, (), True), (OWNER, Result(ADDED), False, (), True), (KID, Result(FAILED, reason="timeout"), False, (), False),
    (KID, Result(ALREADY_THERE), False, (), True), (OWNER, Result(ALREADY_THERE), False, (), False), (KID, Result(ALREADY_THERE, reason="available"), False, (), False),
    (KID, Result(ALREADY_THERE, reason="not_monitored"), False, (), False), (LOST, Result(ADDED), False, (), False),
    (KID, Result(UPDATED), True, (), True), (OWNER, Result(UPDATED), True, (), True), (OWNER, Result(UPDATED), True, (2,), True),
])
def test_what_counts_as_a_request(site: Site, user: dict[str, Any], result: Result, again: bool, seasons: tuple[int, ...], kept: bool) -> None:
    _ask(site, user, result=result, again=again, seasons=seasons, kind="sonarr")
    assert bool(store.read(config.CONFIG, limit=9)) is kept


def test_an_admin_searching_again_does_not_take_over_a_request(site: Site) -> None:
    _ask(site, KID)
    _ask(site, OWNER, result=Result(UPDATED), again=True)
    assert [row["owner"] for row in store.read(config.CONFIG, limit=9)] == [f"p:{KIDS}"]


def test_asking_again_adds_to_the_same_request(site: Site) -> None:
    def held() -> tuple[Any, Any]:
        row, = store.read(config.CONFIG, limit=9)
        return row["seasons"], row["episodes"]

    _ask(site, KID, kind="sonarr", episodes=[(1, 3), (2, 1)])
    _ask(site, KID, kind="sonarr", episodes=[(1, 1), (1, 3)])
    assert held() == ([], [(1, 1), (1, 3), (2, 1)])
    _ask(site, KID, kind="sonarr", seasons=[1])
    assert held() == ([1], [(2, 1)])
    _ask(site, KID, kind="sonarr")
    assert held() == ([], [])
    _ask(site, KID, kind="sonarr", seasons=[4])
    assert held() == ([], [])
    _ask(site, ALI, kind="sonarr", seasons=[4])
    assert len(store.read(config.CONFIG, limit=9)) == 2


def test_only_your_own_download_is_shown_without_private_details(site: Site) -> None:
    _ask(site, KID, 438631)
    _ask(site, ALI, 5, "Other")
    site.server.on("GET", "/api/v3/queue", _paged([_transfer(), _transfer(id=2, downloadId="B", movie=_movie(5), status="warning", errorMessage="no space in /secret")]))
    site.user = KID
    reply = site.http.get("/api/requests/mine/live?server=RADARR:default&everyone=true")
    assert reply.json()["downloads"] == [{"id": 1, "state": "downloading", "size": 1000, "left": 400, "speed": 0, "seconds": 600, "episodes": []}]
    site.user = ALI
    other = site.http.get("/api/requests/mine/live?server=RADARR:default")
    assert [(row["id"], row["state"]) for row in other.json()["downloads"]] == [(2, "problem")]
    for text in (reply.text, other.text):
        assert not any(word in text for word in ("secret", "HiddenIndexer", "one.test", "GROUP"))


def test_only_the_episodes_you_asked_for_count(site: Site) -> None:
    series = {"id": 3, "title": "Severance", "tmdbId": 95396, "tvdbId": 371980}

    def part(number: int, season: int = 1, download: str = "") -> dict[str, Any]:
        episode = {"id": 100 * season + number, "seasonNumber": season, "episodeNumber": number, "title": f"Part {number}", "airDate": "2022-02-18"}
        return {"id": number, "seriesId": 3, "series": series, "episode": episode, "downloadId": download or f"D{season}{number}", "size": 100, "sizeleft": 50, "status": "downloading", "trackedDownloadState": "downloading"}

    _ask(site, KID, 95396, "Severance", kind="sonarr", episodes=[(1, 2)])
    _ask(site, ALI, 95396, "Severance", kind="sonarr", seasons=[2])
    site.server.on("GET", "/api/v3/queue", _paged([part(1), part(2), part(1, 2, "PACK"), part(2, 2, "PACK")]))
    site.user = KID
    assert [[(row["season"], row["episode"]) for row in entry["episodes"]] for entry in site.get("/live", server="SONARR:default")["downloads"]] == [[(1, 2)]]
    site.user = ALI
    entry, = site.get("/live", server="SONARR:default")["downloads"]
    assert ([(row["season"], row["episode"]) for row in entry["episodes"]], entry["size"]) == ([(2, 1), (2, 2)], 100)


SOON = (date.today() + timedelta(days=5)).isoformat()


@pytest.mark.parametrize(("found", "state", "extra"), [
    ([], "not_requested", {}), ([_movie()], "requested", {}), ([_movie(monitored=False)], "not_monitored", {}),
    ([_movie(isAvailable=False, digitalRelease=f"{SOON}T00:00:00Z", physicalRelease="2090-01-01", inCinemas="2020-01-01")], "waiting", {"day": SOON}),
    ([_movie(isAvailable=False)], "waiting", {"day": ""}),
    ([_movie(hasFile=True, monitored=False, movieFile={"dateAdded": "2026-01-02T03:04:05Z"})], "available", {"have": 1, "done": "2026-01-02T03:04:05Z"}),
])
def test_how_far_a_movie_is(server: Server, found: list[dict[str, Any]], state: str, extra: dict[str, Any]) -> None:
    server.on("GET", "/api/v3/movie", found)
    progress = Radarr(ARR).progress(Title("movie", tmdb=438631))
    assert progress["state"] == state and all(progress[key] == value for key, value in extra.items())


def _season(number: int, have: int, aired: int, total: int, monitored: bool = True, **extra: Any) -> dict[str, Any]:
    return {"seasonNumber": number, "monitored": monitored, "statistics": {"episodeFileCount": have, "episodeCount": aired, "totalEpisodeCount": total, **extra}}


def _series(have: int, aired: int, seasons: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
    return {"id": 5, "tvdbId": 9, "title": "Silo", "year": 2023, "monitored": True, "monitorNewItems": "none", "status": "ended", "seasons": seasons, "statistics": {"episodeFileCount": have, "episodeCount": aired}, **extra}


@pytest.mark.parametrize(("series", "seasons", "expected"), [
    (_series(3, 10, []), (), ("partly_available", 3, 10, False, "")),
    (_series(10, 10, []), (), ("available", 10, 10, False, "")),
    (_series(10, 10, [], status="continuing", monitorNewItems="all", nextAiring="2027-01-01T00:00:00Z"), (), ("available", 10, 10, True, "2027-01-01T00:00:00Z")),
    (_series(0, 0, [], nextAiring="2027-01-01T00:00:00Z"), (), ("waiting", 0, 0, True, "2027-01-01T00:00:00Z")),
    (_series(0, 0, [], monitored=False), (), ("not_monitored", 0, 0, False, "")),
    (_series(10, 20, [_season(1, 10, 10, 10), _season(2, 0, 10, 10)]), (1,), ("available", 10, 10, False, "")),
    (_series(10, 20, [_season(1, 10, 10, 10), _season(2, 0, 10, 10)]), (2,), ("requested", 0, 10, False, "")),
    (_series(10, 12, [_season(2, 2, 2, 8, nextAiring="2027-02-01T00:00:00Z")]), (2,), ("available", 2, 2, True, "2027-02-01T00:00:00Z")),
    (_series(10, 10, [_season(2, 0, 0, 8, False)]), (2,), ("not_monitored", 0, 0, False, "")),
])
def test_how_far_a_show_is(server: Server, series: dict[str, Any], seasons: tuple[int, ...], expected: tuple[Any, ...]) -> None:
    server.on("GET", "/api/v3/series", [series])
    found = Sonarr(ARR).progress(Title("show", tvdb=9), seasons)
    assert tuple(found[key] for key in ("state", "have", "total", "more", "day")) == expected


def test_how_far_single_episodes_are(server: Server) -> None:
    rows = [
        {"id": 1, "seasonNumber": 1, "episodeNumber": 1, "hasFile": True, "monitored": True, "airDateUtc": "2020-01-01T00:00:00Z"},
        {"id": 2, "seasonNumber": 1, "episodeNumber": 2, "hasFile": False, "monitored": True, "airDateUtc": "2020-01-08T00:00:00Z"},
        {"id": 3, "seasonNumber": 1, "episodeNumber": 3, "hasFile": False, "monitored": True, "airDateUtc": "2090-01-08T00:00:00Z"},
    ]
    server.on("GET", "/api/v3/series", [_series(1, 2, [])])
    server.on("GET", "/api/v3/episode", rows)
    client = Sonarr(ARR)
    states = {number: client.progress(Title("show", tvdb=9), (), [(1, number)])["state"] for number in (1, 2, 3)}
    assert states == {1: "available", 2: "requested", 3: "waiting"}
    both = client.progress(Title("show", tvdb=9), (), [(1, 1), (1, 3)])
    assert (both["state"], both["more"], both["day"][:4]) == ("available", True, "2090")
    assert client.got(5, (), [(1, 1), (1, 2)]) == {1: [1]}


def test_checking_saves_the_state_and_starts_with_the_oldest(site: Site) -> None:
    _ask(site, KID, 438631)
    site.user = KID
    site.server.on("GET", "/api/v3/movie", [_movie(hasFile=True, movieFile={"dateAdded": "2026-01-02T03:04:05Z"})])
    now = int(asks.time.time()) + 1
    data = site.get("/check", server="RADARR:default", since=now)
    assert (data["requests"][0]["state"], data["left"], data["error"]) == ("available", 0, "")
    assert site.get()["requests"][0]["done_at"] == 1767323045
    calls = len(site.server.calls)
    assert site.get("/check", server="RADARR:default", since=now)["requests"] == []
    assert len(site.server.calls) == calls


def test_a_server_that_is_down_changes_nothing(site: Site) -> None:
    for number in range(1, 31):
        _ask(site, KID, number, f"Movie {number}")
    site.user = KID
    site.server.on("GET", "/api/v3/movie", requests.ConnectionError())
    data = site.get("/check", server="RADARR:default")
    assert (data["requests"], data["error"]) == ([], "unreachable")
    assert len(site.server.calls) <= asks.WORKERS
    assert {row["state"] for row in site.get()["requests"]} == {"requested"}
    site.server.on("GET", "/api/v3/queue", requests.ConnectionError())
    assert site.get("/live", server="RADARR:default") == {"ok": False, "error": "unreachable"}


def test_the_saved_library_finishes_movies_without_a_call(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.local_db import request_titles

    _ask(site, KID, 438631)
    _ask(site, KID, 5, "Heat")
    site.user = KID
    request_titles.replace(config.CONFIG, ("radarr", "default"), "http://one.test", [(7, 438631, 0, "available"), (8, 5, 0, "requested")], int(asks.time.time()) + 5)
    assert {row["media"]["title"]: row["state"] for row in site.get()["requests"]} == {"Dune": "available", "Heat": "requested"}
    assert not site.server.calls


def test_watched_counts_what_arrived(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    from services.request_servers.personal import Viewer

    _ask(site, KID, 9, "Silo", kind="sonarr", seasons=[1, 2])
    _ask(site, KID, 438631)
    rows = {row["title"]: row for row in store.read(config.CONFIG, limit=9)}
    store.checked(config.CONFIG, [
        {**rows["Silo"], "state": "available", "have": 3, "total": 3, "got": json.dumps({"1": [1, 2], "2": [1]})},
        {**rows["Dune"], "state": "available", "have": 1, "total": 1},
    ])
    site.user = KID
    seen: set[tuple[int, int]] = {(1, 1), (7, 1)}
    profiles: list[str] = []
    monkeypatch.setattr(Viewer, "seen", lambda self, _tmdb: profiles.append(self.profile) or seen)
    monkeypatch.setattr(Viewer, "watched", lambda _self, _media: True)
    show, movie = rows["Silo"]["id"], rows["Dune"]["id"]
    found = {row["id"]: row for row in site.get("/watched", profile=ALICE)["requests"]}
    assert found == {show: {"id": show, "left": 2, "season": 1, "episode": 2}, movie: {"id": movie, "left": 0}}
    assert set(profiles) == {KIDS}
    seen |= {(1, 2), (2, 1)}
    assert {row["id"]: row["left"] for row in site.get("/watched")["requests"]}[show] == 0


def test_episodes_and_bulk_are_remembered(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    server = site.server
    server.on("GET", "/api/v3/episode", [{"id": 12, "seriesId": 5, "seasonNumber": 2, "episodeNumber": 4, "hasFile": False, "monitored": True, "airDateUtc": "2020-01-01T00:00:00Z"}])
    server.on("GET", "/api/v3/series/5", {**_series(0, 1, []), "tmdbId": 125})
    server.on("POST", "/api/v3/command", (201, {}))
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "/api/v3/movie", (201, {"id": 7}))
    site.user = KID
    assert site.post("episodes", {"episodes": [{"server": "SONARR:default", "id": 12}]})["ok"]
    assert site.post("bulk", {"groups": [{"servers": ["RADARR:default"], "titles": [{"media_type": "movie", "tmdb": 1, "title": "One"}, {"media_type": "movie", "tmdb": 2, "title": "Two"}]}]})["ok"]
    rows = {row["media"]["title"]: row for row in site.get()["requests"]}
    assert set(rows) == {"Silo", "One", "Two"}
    assert (rows["Silo"]["episodes"], rows["Silo"]["media"]["tmdb"], rows["Silo"]["media"]["tvdb"]) == ([[2, 4]], 125, 9)


def test_ask_again_adds_a_removed_title_and_searches_the_rest(site: Site) -> None:
    server = site.server
    _ask(site, KID, 438631)
    site.user = KID
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "/api/v3/movie", (201, {"id": 7}))
    assert site.post("mine/again", {"id": 1})["ok"]
    assert server.sent("POST")[0]["json"]["tmdbId"] == 438631
    server.on("GET", "/api/v3/movie", [_movie()])
    server.on("POST", "/api/v3/command", (201, {}))
    assert site.post("mine/again", {"id": 1})["searching"] is True
    assert server.sent("POST")[-1]["json"] == {"name": "MoviesSearch", "movieIds": [7]}


def test_downloads_page_names_who_asked(site: Site) -> None:
    _ask(site, KID, 438631)
    _ask(site, OWNER, 438631)
    site.server.on("GET", "/api/v3/queue", _paged([_transfer(), _transfer(id=2, downloadId="B", movie=_movie(5))]))
    rows = site.http.get("/api/requests/center/queue?server=RADARR:default").json()["transfers"]
    assert [row["asked_by"] for row in rows] == [["Kids"], []]


def test_a_removed_profile_takes_its_requests_along(site: Site) -> None:
    _ask(site, KID)
    _ask(site, ALI)
    asks.forget(KIDS)
    asks.forget("")
    assert [row["owner"] for row in store.read(config.CONFIG, limit=9)] == [f"p:{ALICE}"]


def test_downloads_page_stays_open_while_viewing_a_profile(site: Site) -> None:
    site.server.on("GET", "/api/v3/history", _paged([]))
    path = f"/api/requests/center/arrivals?server=RADARR:default&profile={KIDS}"
    assert site.http.get(path, headers={"X-CW-View-As": KIDS}).json() == {"ok": True, "arrivals": []}
    site.user = KID
    assert site.http.get(path).status_code == 403


def test_an_unusable_database_never_stops_a_request(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store, "get_conn", lambda _base: None)
    site.server.on("GET", "/api/v3/movie", [])
    site.server.on("POST", "/api/v3/movie", (201, {"id": 7}))
    assert site.post("add", DUNE)["ok"]
    assert site.http.get("/api/requests/mine").status_code == 503


def test_popular_titles_come_with_what_is_already_there(site: Site, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import myRequestsAPI

    asked: list[str] = []

    def trending(_cfg: Any, kind: str, limit: int, *, max_retries: int | None = None) -> list[dict[str, Any]] | None:
        asked.append(kind)
        return [{"type": kind, "tmdb": number, "title": f"{kind} {number}"} for number in (1, 2)][:limit] if kind == "movie" else None

    def attach(_cfg: Any, _user: Any, items: list[dict[str, Any]]) -> None:
        items[0]["download"] = "available"

    monkeypatch.setattr(myRequestsAPI, "trending_titles", trending)
    monkeypatch.setattr(library, "attach", attach)
    body = site.get("/popular")
    assert [(row["tmdb"], row["rank"], row.get("download", "")) for row in body["titles"]] == [(1, 1, "available"), (2, 2, "")]
    assert sorted(asked) == ["movie", "show"]
    site.user, asked[:] = LOST, []
    assert site.get("/popular") == {"ok": False, "error": "no_profile"}
    assert asked == []
