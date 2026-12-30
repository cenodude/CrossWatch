# tests/test_downloads_center.py
# CrossWatch - Downloads page and download rule tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cw_platform import config_base as config_module
from cw_platform.local_db import request_autopilot as store
from services.request_servers import attempts, autopilot, events, library, problems, service
from services.request_servers.base import FAILED, UPDATED, RequestServerError, Result, Search, Title
from services.request_servers.radarr import Radarr
from services.request_servers.sonarr import Sonarr
from tests.test_request_servers import ARR, Server

SERIES = {"id": 3, "title": "Severance", "year": 2022, "tmdbId": 95396, "tvdbId": 371980}
MOVIE = {"id": 7, "title": "Dune", "year": 2021, "tmdbId": 438631}
NOW = 1_800_000_000


@pytest.fixture()
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    return Server(monkeypatch)


def _part(row_id: int, number: int, **extra: Any) -> dict[str, Any]:
    return {
        "id": row_id, "seriesId": 3, "series": SERIES, "episodeId": 100 + number, "downloadId": "PACK", "title": "Severance.S01.1080p",
        "episode": {"id": 100 + number, "seasonNumber": 1, "episodeNumber": number, "title": f"Part {number}", "airDate": "2022-02-18"},
        "size": 1000, "sizeleft": 250, "timeleft": "1.00:00:10", "status": "downloading", "trackedDownloadState": "downloading", **extra,
    }


def _paged(rows: list[dict[str, Any]], total: int | None = None) -> dict[str, Any]:
    return {"records": rows, "totalRecords": len(rows) if total is None else total}


def test_a_season_pack_is_one_transfer_with_its_own_size(server: Server) -> None:
    server.on("GET", "/api/v3/queue", _paged([_part(1, 1), _part(2, 2), _part(9, 5, downloadId="X", status="completed", trackedDownloadState="importPending")], 9))
    data = Sonarr(ARR).queue()
    pack, single = data["transfers"]
    assert (pack["percent"], pack["size"], pack["seconds"], pack["state"], [row["episode"] for row in pack["episodes"]]) == (75, 1000, 86410, "downloading", [1, 2])
    assert (pack["media"]["title"], pack["media"]["tmdb"], pack["problem"], single["state"], data["more"]) == ("Severance", 95396, None, "importing", 6)
    params = server.sent("GET")[0]["params"]
    assert params["includeSeries"] == "true" and params["includeUnknownSeriesItems"] == "true"


@pytest.mark.parametrize(("text", "state", "status", "code", "fix"), [
    ("Caution: Found executable file with extension: '.exe'", "importPending", "completed", "dangerous", problems.RETRY),
    ("Not an upgrade for existing episode file(s)", "importPending", "completed", "already", problems.REMOVE),
    ("No files found are eligible for import in /downloads/x", "importPending", "completed", "files", problems.RETRY),
    ("Not enough free space", "importPending", "completed", "space", problems.MANUAL),
    ("The download is stalled with no connections", "downloading", "warning", "stalled", problems.RETRY),
    ("", "failedPending", "failed", "failed", problems.RETRY),
    ("Found matching series via grab history, but release was matched to series by ID.", "importBlocked", "completed", "match", problems.MANUAL),
    ("Something new", "importBlocked", "completed", "import", problems.MANUAL),
    ("Failed to import episode due to permission issues. Access to the path '/tv/Sample' is denied.", "importBlocked", "completed", "import", problems.MANUAL),
    ("Failed to import movie, Root folder missing.", "importBlocked", "completed", "import", problems.MANUAL),
    ("Failed to import episode No space left on device", "importBlocked", "completed", "space", problems.MANUAL),
    ("qBittorrent is reporting an error", "downloading", "warning", "unknown", problems.MANUAL),
    ("qBittorrent is reporting missing files", "downloading", "warning", "unknown", problems.MANUAL),
    ("Transmission is reporting an error: Connection failed", "downloading", "warning", "unknown", problems.MANUAL),
    ("qBittorrent is downloading metadata", "downloading", "warning", "metadata", problems.RETRY),
    ("De download is vastgelopen zonder verbindingen", "downloading", "warning", "stalled", problems.RETRY),
    ("Unpacking failed, write error or disk is full?", "downloading", "warning", "space", problems.MANUAL),
    ("PAR Status: SUCCESS - Unpack Status: SPACE - Move Status: NONE", "downloading", "warning", "space", problems.MANUAL),
    ("PAR Status: SUCCESS - Unpack Status: SUCCESS - Move Status: FAILURE", "downloading", "warning", "unknown", problems.MANUAL),
    ("PAR Status: FAILURE - Unpack Status: NONE - Move Status: NONE", "failedPending", "failed", "failed", problems.RETRY),
    ("qBittorrent meldet einen Fehler", "downloading", "warning", "unknown", problems.MANUAL),
    ("Aborted, cannot be completed - https://sabnzbd.org/not-complete", "failedPending", "failed", "failed", problems.RETRY),
])
def test_a_stuck_download_says_what_helps(text: str, state: str, status: str, code: str, fix: str) -> None:
    assert problems.explain(text, state, status) == (code, fix)


def test_a_message_from_a_healthy_download_is_not_a_problem(server: Server) -> None:
    magnet = "qBittorrent is downloading metadata"
    nzb = {"status": "completed", "errorMessage": "PAR Status: SUCCESS - Unpack Status: SUCCESS - Move Status: SUCCESS"}
    started = lambda minutes: (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z")
    server.on("GET", "/api/v3/queue", _paged([
        _part(1, 1, downloadId="A", status="queued", errorMessage=magnet, added=started(5)),
        _part(2, 2, downloadId="B", status="queued", errorMessage=magnet, added=started(45)),
        _part(3, 3, downloadId="C", status="queued", errorMessage=magnet),
        _part(4, 4, downloadId="D", **nzb, trackedDownloadState="importPending"),
        _part(5, 5, downloadId="E", **nzb, trackedDownloadState="importPending", statusMessages=[{"title": "x", "messages": ["Not an upgrade for existing episode file(s)"]}]),
        _part(6, 6, downloadId="F", status="downloading", errorMessage="Tracker: [Timed out]"),
    ]))
    rows = [(row["state"], row["problem"] and (row["problem"]["code"], row["problem"]["fix"])) for row in Sonarr(ARR).queue()["transfers"]]
    assert rows == [("queued", None), ("problem", problems.NO_METADATA), ("queued", None), ("importing", None), ("problem", ("already", problems.REMOVE)), ("downloading", None)]


def test_a_title_shows_the_same_problem_as_the_page(server: Server) -> None:
    rows = [
        _part(1, 1, downloadId="A", status="warning", errorMessage="The download is stalled with no connections"),
        _part(2, 2, downloadId="B", status="completed", trackedDownloadState="importPending", statusMessages=[{"title": "x", "messages": ["Not enough free space"]}]),
        _part(3, 3, downloadId="C", status="failed", trackedDownloadState="failedPending"),
        _part(4, 4, downloadId="D"),
    ]
    server.on("GET", "/api/v3/queue/details", rows)
    server.on("GET", "/api/v3/queue", _paged(rows))
    client = Sonarr(ARR)
    title = [row["problem"] for row in client.downloads(3)]
    assert title == [row["problem"] for row in client.queue()["transfers"]]
    assert [row and row["fix"] for row in title] == [problems.RETRY, problems.MANUAL, problems.RETRY, None]


def test_replacing_a_pack_searches_its_season(server: Server) -> None:
    server.on("GET", "/api/v3/queue", _paged([_part(1, 1), _part(2, 2)]))
    server.on("DELETE", "/api/v3/queue/2", {})
    server.on("POST", "/api/v3/command", {})
    result = Sonarr(ARR).settle(2, again=True, block=True)
    assert (result.outcome, result.searching) == (UPDATED, True)
    assert server.sent("DELETE")[0]["params"]["blocklist"] == "true"
    assert server.sent("POST")[0]["json"] == {"name": "SeasonSearch", "seriesId": 3, "seasonNumber": 1}
    assert Sonarr(ARR).settle(77, again=True, block=True).reason == "download_gone"


@pytest.mark.parametrize("way", ["settle", "cancel"])
def test_a_download_that_is_removed_but_not_searched_says_so(server: Server, way: str) -> None:
    queue = [{"id": 5, "movieId": 7, "movie": MOVIE, "downloadId": "M"}]
    server.on("GET", "/api/v3/queue", _paged(queue))
    server.on("GET", "/api/v3/queue/details", queue)
    server.on("GET", "/api/v3/movie", [MOVIE])
    server.on("DELETE", "/api/v3/queue/5", {})
    server.on("POST", "/api/v3/command", (500, {"message": "busy"}))
    client = Radarr(ARR)
    result = client.settle(5, again=True, block=True) if way == "settle" else client.cancel(Title("movie", tmdb=MOVIE["tmdbId"]), 5, again=True)
    assert (result.outcome, result.reason, result.item_id, result.searching) == (FAILED, "not_searched", 7, False)
    assert len(server.sent("DELETE")) == 1 and result.asked[0][0].title == MOVIE["title"]


def test_a_search_reports_what_it_found(server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "time", SimpleNamespace(time=lambda: datetime(2026, 12, 27, 10, 5, tzinfo=timezone.utc).timestamp()))

    def command(number: int, status: str) -> dict[str, Any]:
        return {"id": number, "status": status, "queued": f"2026-12-27T10:00:0{number}Z"}

    def grabbed(number: int, at: str = "2026-12-27T10:00:09Z") -> dict[str, Any]:
        return {"movieId": number, "date": at, "quality": {"quality": {"name": "WEBDL-1080p"}}}

    server.on("POST", "/api/v3/command", (201, command(4, "queued")))
    search = Radarr(ARR).find_items([7, 8]).search
    assert search is not None and search.as_dict() == {"commands": [4], "items": [7, 8], "since": "2026-12-27T10:00:04Z"}
    server.on("GET", "/api/v3/command", [command(4, "started"), command(5, "failed")], [command(4, "completed")])
    server.on("GET", "/api/v3/history/since", [], [grabbed(7), grabbed(7), grabbed(8, "2026-12-26T10:00:00Z"), grabbed(9)])
    client = Radarr(ARR)
    assert service.search_result(client, "4", "7,8", search.since) == {"done": False, "broken": False, "found": []}
    assert service.search_result(client, "4", "7,8", search.since) == {"done": True, "broken": False, "found": [{"id": 7, "quality": "WEBDL-1080p"}]}
    assert server.sent("GET", "/history/since")[0]["params"] == {"date": search.since, "eventType": 1}
    asked = len(server.sent("GET", "/history/since"))
    for since in ("yesterday", "1970-01-01T00:00:00Z", "2026-12-26T10:00:00Z", "9999-99-99T00:00:00Z"):
        assert service.search_result(client, "4,x", "7", since)["found"] == [] and len(server.sent("GET", "/history/since")) == asked


def test_a_new_title_is_followed_until_its_own_search_ran(server: Server) -> None:
    now = datetime.now(timezone.utc)
    since, long_ago = now.strftime("%Y-%m-%dT%H:%M:%SZ"), (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    client = Radarr(ARR)
    search = client.on_add({"id": 7, "added": since})
    assert search is not None and search.as_dict() == {"commands": [], "items": [7], "since": since, "whole": True}
    assert client.on_add({"id": 7}) is None and client.on_add(None) is None

    def told(name: str, state: str, number: int = 7) -> dict[str, Any]:
        return {"id": 4, "status": state, "name": name, "body": {"movieIds": [number]}}

    server.on("GET", "/api/v3/history/since", [])
    for rows, at, done in (
        ([], since, False), ([], long_ago, True), ([told("RefreshMovie", "started")], long_ago, False), ([told("RefreshMovie", "completed")], since, False),
        ([told("MoviesSearch", "completed", 8)], since, False), ([told("MoviesSearch", "started")], since, False), ([told("MoviesSearch", "completed")], since, True),
    ):
        server.on("GET", "/api/v3/command", rows)
        assert service.search_result(client, "", "7", at, whole=True)["done"] is done, (rows, at)
    server.on("GET", "/api/v3/command", [told("MoviesSearch", "failed")])
    assert service.search_result(client, "", "7", since, whole=True)["broken"] is True


def test_a_name_from_a_request_never_adds_lines_to_the_log(server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import downloadsAPI, requestsAPI

    lines: list[str] = []
    app = FastAPI()
    for api in (downloadsAPI, requestsAPI):
        app.include_router(api.router)
        monkeypatch.setattr(api, "load_config", lambda: {"radarr": ARR})
        monkeypatch.setattr(api, "log", lambda text, **_rest: lines.append(text))
    client = TestClient(app)
    assert client.post("/api/requests/center/act", json={"op": "search\nfake", "items": [{"server": "RADARR:default", "id": 1}]}).json()["error"] == "wrong_action"
    body = {"op": "remove", "server": "RADARR:x\r\nfake\u2028" + "y" * 500, "media_type": "movie", "tmdb": 5}
    assert client.post("/api/requests/manage", json={**body, "op": "monitor", "monitored": True}).json()["ok"] is False
    assert len(lines) == 1 and len(lines[0].splitlines()) == 1 and len(lines[0]) < 200
    assert server.sent("DELETE") == []


def test_missing_titles_can_be_ordered(server: Server) -> None:
    server.on("GET", "/api/v3/wanted/missing", _paged([]))
    for order in ("newest", "oldest", "title", "waiting"):
        Sonarr(ARR).missing(1, 50, order=order)
    assert [(call["params"]["sortKey"], call["params"]["sortDirection"]) for call in server.sent("GET")] == [
        ("episodes.airDateUtc", "descending"), ("episodes.airDateUtc", "ascending"), ("series.sortTitle", "ascending"), ("episodes.lastSearchTime", "ascending"),
    ]


def test_a_removed_download_is_not_searched_again(server: Server) -> None:
    server.on("GET", "/api/v3/queue", _paged([{"id": 5, "movieId": 7, "movie": MOVIE, "downloadId": "M"}]))
    server.on("DELETE", "/api/v3/queue/5", {})
    assert Radarr(ARR).settle(5, again=False, block=False).searching is False
    assert server.sent("DELETE")[0]["params"] == {"removeFromClient": "true", "blocklist": "false", "skipRedownload": "true"}
    assert not server.sent("POST")


def test_movies_show_each_release_day_in_the_period(server: Server) -> None:
    server.on("GET", "/api/v3/calendar", [{**MOVIE, "inCinemas": "2026-01-02T00:00:00Z", "digitalRelease": "2026-01-10T00:00:00Z", "physicalRelease": "2026-03-01T00:00:00Z", "hasFile": False}])
    rows = Radarr(ARR).upcoming(date(2026, 1, 1), date(2026, 1, 14))
    assert [(row["step"], row["at"]) for row in rows] == [("cinema", "2026-01-02"), ("digital", "2026-01-10")]


def test_many_episodes_of_one_season_are_searched_as_a_season(server: Server) -> None:
    server.on("GET", "/api/v3/episode", [{"id": number, "seriesId": 3, "seasonNumber": 1 if number < 4 else 2} for number in range(1, 6)])
    server.on("POST", "/api/v3/command", {})
    assert Sonarr(ARR).find_items([1, 2, 3, 4, 5]).searching
    assert [call["json"] for call in server.sent("POST")] == [{"name": "SeasonSearch", "seriesId": 3, "seasonNumber": 1}, {"name": "EpisodeSearch", "episodeIds": [4, 5]}]


def test_a_part_of_a_season_does_not_search_the_rest(server: Server) -> None:
    aired = {"monitored": True, "hasFile": False, "airDate": "2020-01-01", "airDateUtc": "2020-01-01T00:00:00Z"}
    rows = [{"id": number, "seriesId": 3, "seasonNumber": 1, **aired} for number in range(1, 5)]
    server.on("GET", "/api/v3/episode", rows[:3], rows)
    server.on("POST", "/api/v3/command", {})
    assert Sonarr(ARR).find_items([1, 2, 3]).searching
    assert [call["json"] for call in server.sent("POST")] == [{"name": "EpisodeSearch", "episodeIds": [1, 2, 3]}]


def test_history_keeps_only_events_worth_showing(server: Server) -> None:
    rows = [{"id": 1, "eventType": "grabbed", "date": "2026-01-01T00:00:00Z", "movie": MOVIE}, {"id": 2, "eventType": "movieFileRenamed", "movie": MOVIE}]
    server.on("GET", "/api/v3/history", _paged(rows, 80))
    data = Radarr(ARR).activity(1, 50)
    assert (data["total"], data["read"], [row["event"] for row in data["events"]]) == (80, 2, ["grabbed"])


def test_folders_on_one_disk_count_once(server: Server) -> None:
    server.on("GET", "/api/v3/rootfolder", [{"path": "/media/tv", "freeSpace": 10}, {"path": "/media/kids", "freeSpace": 10}, {"path": "/other/tv", "freeSpace": 4, "accessible": False}])
    server.on("GET", "/api/v3/diskspace", [{"path": "/", "freeSpace": 1, "totalSpace": 2}, {"path": "/media", "freeSpace": 10, "totalSpace": 100}])
    rows = {row["path"]: row for row in Sonarr(ARR).storage()}
    assert (rows["/media"]["folders"], rows["/media"]["total"], rows["/"]["reachable"]) == (["/media/tv", "/media/kids"], 100, False)


def test_next_episodes_need_a_known_place_and_stop_at_the_future(server: Server) -> None:
    def episode(season: int, number: int, day: str, **extra: Any) -> dict[str, Any]:
        return {"id": season * 100 + number, "seasonNumber": season, "episodeNumber": number, "airDateUtc": f"{day}T00:00:00Z", **extra}

    server.on("GET", "/api/v3/episode", [episode(0, 1, "2020-01-01"), episode(1, 9, "2020-01-01"), episode(2, 1, "2020-02-01", hasFile=True), episode(2, 2, "2020-02-08"), episode(2, 3, "2999-01-01")])
    rows = Sonarr(ARR).after(3, 1, 9, 5)
    assert [(row["season"], row["episode"], row["have"]) for row in rows] == [(2, 1, True), (2, 2, False)]
    assert Sonarr(ARR).after(3, 1, 40, 5) == []


def _season(season: int, numbers: range, day: str = "2020-01-01", **extra: Any) -> list[dict[str, Any]]:
    return [{"id": season * 1000 + number, "seriesId": 3, "seasonNumber": season, "episodeNumber": number, "airDateUtc": f"{day}T00:00:00Z", "monitored": False, **extra} for number in numbers]


def _codes(rows: list[dict[str, Any]]) -> list[tuple[int, int]]:
    return [(row["season"], row["episode"]) for row in rows]


def test_a_new_season_is_taken_whole_only_when_asked(server: Server) -> None:
    server.on("GET", "/api/v3/episode", _season(1, range(1, 11)) + _season(2, range(1, 9)) + _season(3, range(1, 9)))
    client = Sonarr(ARR)
    second = [(2, number) for number in range(1, 9)]
    assert _codes(client.after(3, 1, 8, 3)) == [(1, 9), (1, 10), (2, 1)]
    assert _codes(client.after(3, 1, 8, 3, True)) == [(1, 9), (1, 10), *second]
    assert _codes(client.after(3, 1, 10, 3, True)) == second
    assert _codes(client.after(3, 1, 7, 3, True)) == [(1, 8), (1, 9), (1, 10)]
    assert _codes(client.after(3, 2, 2, 3, True)) == [(2, 3), (2, 4), (2, 5)]


@pytest.mark.parametrize("late", ["2999-01-01", ""])
def test_a_season_that_is_still_running_comes_one_episode_at_a_time(server: Server, late: str) -> None:
    server.on("GET", "/api/v3/episode", _season(1, range(1, 3)) + _season(2, range(1, 6)) + _season(2, range(6, 9), late))
    rows = Sonarr(ARR).after(3, 1, 2, 3, True)
    assert _codes(rows) == [(2, 1), (2, 2), (2, 3)] and not any(row.get("whole") for row in rows)


def test_a_whole_season_is_searched_as_a_season(server: Server) -> None:
    server.on("GET", "/api/v3/episode", _season(1, range(1, 3)) + _season(2, range(1, 301)))
    server.on("GET", "/api/v3/series/3", {**SERIES, "monitored": True, "seasons": []})
    server.on("PUT", "/api/v3/episode/monitor", {})
    server.on("POST", "/api/v3/command", {"id": 1})
    season = [2000 + number for number in range(1, 301)]
    result = Sonarr(ARR).monitor_episodes([1002, *season], 3, [2])
    assert result.outcome == UPDATED and result.search and result.search.items == (1002, *season)
    assert server.sent("GET", "/episode")[0]["params"] == {"seriesId": 3}
    assert server.sent("PUT", "/episode/monitor")[0]["json"] == {"episodeIds": [1002, *season], "monitored": True}
    assert [call["json"] for call in server.sent("POST")] == [{"name": "SeasonSearch", "seriesId": 3, "seasonNumber": 2}, {"name": "EpisodeSearch", "episodeIds": [1002]}]


class Fake:
    features = ("queue", "missing")

    def __init__(self) -> None:
        self.done: list[Any] = []
        self.transfers: list[dict[str, Any]] = []
        self.wanted: list[dict[str, Any]] = []
        self.pages: list[int] = []
        self.reply: Any = Result(UPDATED, searching=True)
        self.found: Any = []

    def _answer(self, call: Any) -> Result:
        self.done.append(call)
        return self.reply

    def queue(self) -> dict[str, Any]:
        return {"transfers": self.transfers, "more": 0}

    def grabbed(self, since: int) -> list[dict[str, Any]]:
        if isinstance(self.found, RequestServerError):
            raise self.found
        return [{"id": number, "item_id": number, "at": since + 5, "media": {"type": "movie", "tmdb": number, "title": f"M{number}"}} for number in self.found]

    def settle(self, number: int, *, again: bool, block: bool) -> Result:
        return self._answer((number, again))

    def find_items(self, ids: list[int]) -> Result:
        self._answer(ids)
        return self.reply if self.reply.outcome == FAILED else Result(UPDATED, searching=True, search=Search((1,), tuple(ids), ""), looked=True)

    def missing(self, number: int, size: int, *, upgrades: bool = False, order: str = "newest") -> dict[str, Any]:
        self.pages.append(number)
        return {"total": len(self.wanted), "read": len(self.wanted[(number - 1) * size:number * size]), "items": self.wanted[(number - 1) * size:number * size]}


@pytest.fixture()
def fake(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> Fake:
    client = Fake()
    row = service.Server("radarr", "default", "Radarr", {**ARR, "server_url": "http://arr.test"})
    monkeypatch.setattr(service.Server, "client", lambda _self: client)
    monkeypatch.setattr(service, "list_servers", lambda *_args, **_kwargs: [row])
    monkeypatch.setattr(service, "servers_for", lambda *_args, **_kwargs: [row])
    monkeypatch.setattr(autopilot.time, "time", lambda: float(NOW))
    monkeypatch.setattr(autopilot, "log", lambda *_args, **_kwargs: None)
    autopilot.reset()
    return client


def _transfer(number: int, fix: str = problems.RETRY) -> dict[str, Any]:
    return {"id": number, "key": f"K{number}", "name": "x", "items": [number], "episodes": [], "media": {"type": "movie", "tmdb": number, "title": f"M{number}"}, "problem": {"code": "stalled", "fix": fix, "text": ""}}


def _on(**rules: dict[str, Any]) -> dict[str, Any]:
    return {"downloads": {name: {"enabled": True, **values} for name, values in rules.items()}}


def test_rules_are_off_and_stay_within_their_limits() -> None:
    chosen = autopilot.settings({})
    assert not any(chosen[rule]["enabled"] for rule in autopilot.RULES)
    odd = autopilot.settings({"downloads": {"stuck": {"enabled": "yes", "hours": 900}, "missing": {"enabled": True, "count": -4, "hours": "x"}}})
    assert (odd["stuck"], odd["missing"]) == ({"enabled": False, "hours": 72}, {"enabled": True, "count": 1, "hours": 12})


def test_the_whole_season_switch_is_off_until_it_is_turned_on() -> None:
    assert autopilot.settings({})["next"] == {"enabled": False, "episodes": 3, "season": False}
    assert autopilot.settings(_on(next={"season": "yes"}))["next"]["season"] is False
    assert autopilot.settings(_on(next={"season": True}))["next"] == {"enabled": True, "episodes": 3, "season": True}


class Shelf:
    features = ("queue",)

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows, self.sent = rows, []

    def queue(self) -> dict[str, Any]:
        return {"transfers": []}

    def series(self, _item_id: int) -> dict[str, Any]:
        return {"monitored": True, "seriesType": "standard"}

    def after(self, _item_id: int, season: int, episode: int, count: int, whole: bool = False) -> list[dict[str, Any]]:
        out = [row for row in self.rows if (row["season"], row["episode"]) > (season, episode)]
        return [{**row, "whole": True} if row["season"] > season else row for row in out] if whole else out[:count]

    def monitor_episodes(self, ids: list[int], series_id: int = 0, seasons: tuple[int, ...] = ()) -> Result:
        self.sent.append((ids, series_id, list(seasons)))
        return Result(UPDATED, searching=True)


def test_the_next_rule_asks_for_a_season_once(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    shelf = Shelf([{"id": season * 100 + number, "season": season, "episode": number, "title": "", "have": number == 1, "monitored": number != 3} for season in (1, 2) for number in range(1, 6)])
    row = service.Server("sonarr", "default", "Sonarr", {**ARR})
    monkeypatch.setattr(service.Server, "client", lambda _self: shelf)
    monkeypatch.setattr(service, "servers_for", lambda *_args, **_kwargs: [row])
    monkeypatch.setattr(autopilot.request_titles, "item_id", lambda *_args: 3)
    show = {"type": "show", "tmdb": 95396, "tvdb": 371980, "title": "Severance", "season": 1, "episode": 4}
    monkeypatch.setattr(autopilot, "Viewer", lambda *_args: SimpleNamespace(recent=lambda _limit: [show], watched=lambda _media: False))
    store.mark(config_module.CONFIG, "deleted", ("sonarr", "default"), ["203"], NOW)
    whole = _on(next={"episodes": 3, "season": True})
    assert [step["media"]["count"] for step in autopilot.preview(whole, "next", autopilot.settings(whole))["steps"]] == [4]
    assert autopilot.run_rule(whole, "next") == (1, 0) and autopilot.run_rule(whole, "next") == (0, 0)
    assert shelf.sent == [([105, 202, 204, 205], 3, [2])]
    store.forget_rule(config_module.CONFIG, "next")
    autopilot.run_rule(_on(next={"episodes": 3}), "next")
    assert shelf.sent[1:] == [([105, 202], 0, [])]


def test_a_stuck_download_is_replaced_only_after_its_wait(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _on(stuck={"hours": 2})
    fake.transfers = [_transfer(1), _transfer(2, problems.MANUAL), _transfer(3, problems.REMOVE)]
    assert autopilot.run_rule(cfg, "stuck") == (0, 0) and not fake.done
    assert [step["due"] - NOW for step in autopilot.preview(cfg, "stuck", autopilot.settings(cfg))["steps"]] == [7200, 7200]
    fake.transfers = [_transfer(1), _transfer(3, problems.REMOVE)]
    monkeypatch.setattr(autopilot.time, "time", lambda: float(NOW + 7200))
    assert autopilot.run_rule(cfg, "stuck") == (2, 0)
    assert fake.done == [(1, True), (3, False)]
    assert [row["media"]["title"] for row in autopilot.journal(10, [])] == ["M3", "M1"]


def test_a_problem_that_went_away_starts_its_wait_again(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _on(stuck={"hours": 1})
    fake.transfers = [_transfer(1)]
    autopilot.run_rule(cfg, "stuck")
    fake.transfers = []
    autopilot.run_rule(cfg, "stuck")
    fake.transfers = [_transfer(1)]
    monkeypatch.setattr(autopilot.time, "time", lambda: float(NOW + 3600))
    assert autopilot.run_rule(cfg, "stuck") == (0, 0) and not fake.done


def test_an_unreachable_server_is_tried_again_and_not_counted(fake: Fake) -> None:
    cfg = _on(stuck={"hours": 1})
    fake.transfers = [_transfer(1), _transfer(2)]
    fake.reply = Result(FAILED, reason="unreachable")
    assert autopilot.run_rule(cfg, "stuck", at_once=True) == (0, autopilot.RETRY_AFTER)
    assert len(fake.done) == 1 and not autopilot.journal(10, [])


def test_one_failure_does_not_stop_the_other_steps(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    lines: list[str] = []
    monkeypatch.setattr(attempts, "log", lambda text, **_kwargs: lines.append(text))
    fake.transfers = [_transfer(number) for number in range(1, 7)]
    fake.settle = lambda number, *, again, block: (fake.done.append(number), Result(FAILED, reason="server_error") if number != 2 else Result(UPDATED))[1]
    assert autopilot.run_rule(_on(stuck={"hours": 1}), "stuck", at_once=True) == (1, autopilot.RETRY_AFTER)
    assert fake.done == [1, 2, 3, 4, 5]
    assert lines[0] == "Autopilot (stuck): not sent, server_error, tried again later (M1, default)" and len(lines) == 4


def test_a_removed_download_without_a_new_search_is_recorded_and_stops_the_server(fake: Fake) -> None:
    fake.transfers = [_transfer(1), _transfer(2)]
    fake.reply = Result(FAILED, reason="not_searched")
    assert autopilot.run_rule(_on(stuck={"hours": 1}), "stuck", at_once=True) == (0, autopilot.RETRY_AFTER)
    assert fake.done == [(1, True)]
    assert [(row["media"]["title"], row["outcome"], row["reason"]) for row in autopilot.journal(10, [])] == [("M1", FAILED, "not_searched")]


def test_a_server_that_cannot_be_read_is_logged_until_it_answers(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    lines: list[str] = []
    monkeypatch.setattr(attempts, "log", lambda text, **_kwargs: lines.append(text))
    cfg, queue = _on(stuck={"hours": 1}), fake.queue
    down = lambda: (_ for _ in ()).throw(RequestServerError("unreachable"))
    for answer in (down, down, queue, down):
        fake.queue = answer
        autopilot.run_rule(cfg, "stuck")
    assert lines == ["Autopilot (stuck): could not read Radarr, tried again later"] * 2


def test_missing_titles_are_searched_a_few_at_a_time_and_not_again(fake: Fake) -> None:
    fake.wanted = [{"id": number, "released": number != 2, "media": {"type": "movie", "tmdb": 0, "title": f"M{number}"}} for number in range(1, 121)]
    fake.transfers = [_transfer(4)]
    cfg = _on(missing={"count": 3, "hours": 6})
    assert autopilot.run_rule(cfg, "missing") == (3, 0)
    autopilot.run_rule(cfg, "missing")
    assert fake.done == [[1], [3], [5], [6], [7], [8]]
    assert autopilot._due(cfg, "missing", autopilot.settings(cfg), NOW + 6 * 3600 - 1) is False
    assert autopilot._due(cfg, "missing", autopilot.settings(cfg), NOW + 6 * 3600) is True


def test_a_search_is_an_event_only_when_it_found_something(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    told: list[tuple[str, int]] = []
    monkeypatch.setattr(autopilot.events, "record", lambda _op, _how, media, *_args, at=0, **_kwargs: told.append((media["title"], at)))
    monkeypatch.setattr(autopilot, "start", lambda cfg, rule, **_kwargs: started.append(rule) or autopilot.run_rule(cfg, rule))
    started: list[str] = []
    fake.wanted = [{"id": number, "released": True, "media": {"type": "movie", "tmdb": number, "title": f"M{number}"}} for number in (1, 2)]
    cfg = _on(missing={"count": 3, "hours": 12})
    autopilot.run_once(cfg, lambda: False)
    autopilot.run_once(cfg, lambda: False)
    assert started == ["missing"] and not told
    monkeypatch.setattr(autopilot.time, "time", lambda: float(NOW + events.LOOK_AFTER))
    fake.found = RequestServerError("timeout")
    assert events.look_back(cfg, NOW + events.LOOK_AFTER) == (0, True)
    fake.found = [2, 5]
    autopilot.run_once(cfg, lambda: False)
    autopilot.run_once(cfg, lambda: False)
    assert started == ["missing", events.SEARCHED] and told == [("M2", NOW + 5)]
    store.mark(config_module.CONFIG, events.SEARCHED, ("radarr", "gone"), ["9|missing|request||"], NOW)
    autopilot.run_once(cfg, lambda: False)
    autopilot.run_once(cfg, lambda: False)
    assert started.count(events.SEARCHED) == 2


def test_what_was_grabbed_since_a_search(server: Any) -> None:
    movie = {"tmdbId": 7, "title": "Dune", "year": 2021}
    rows = [{"movieId": 7, "date": "2026-12-26T12:00:05Z", "movie": movie}]
    server.on("GET", "/api/v3/history/since", rows)
    since = 1798286400
    found = Radarr(ARR).grabbed(since)
    assert [(row["id"], row["item_id"], row["at"], row["media"]["title"]) for row in found] == [(7, 7, since + 5, "Dune")]
    assert server.sent("GET", "/history/since")[0]["params"] == {"date": "2026-12-26T12:00:00Z", "eventType": 1, "includeMovie": "true"}


def test_missing_titles_do_not_wait_a_full_turn_when_nothing_answered(fake: Fake) -> None:
    fake.wanted = [{"id": 1, "released": True, "media": {"type": "movie", "tmdb": 0, "title": "M1"}}]
    fake.reply = Result(FAILED, reason="unreachable")
    cfg = _on(missing={"count": 3, "hours": 168})
    assert autopilot.run_rule(cfg, "missing") == (0, autopilot.RETRY_AFTER)
    assert autopilot._due(cfg, "missing", autopilot.settings(cfg), NOW + 1800) is True
    fake.reply = Result(UPDATED)
    assert autopilot.run_rule(cfg, "missing") == (1, 0)
    assert autopilot._due(cfg, "missing", autopilot.settings(cfg), NOW + 1800) is False


def test_the_daily_limit_stops_a_rule(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(autopilot.PER_DAY, "stuck", 2)
    fake.transfers = [_transfer(number) for number in range(1, 6)]
    assert autopilot.run_rule(_on(stuck={"hours": 1}), "stuck", at_once=True) == (2, autopilot.RETRY_AFTER)
    assert len(fake.done) == 2


def test_a_finished_rule_is_not_kept_forever(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store, "KEEP", 3)
    for number in range(6):
        store.write(config_base, "stuck", ("radarr", "default"), {"title": str(number)}, UPDATED, "", number)
    assert [row["media"]["title"] for row in store.read(config_base, 10)] == ["5", "4", "3"]


def test_a_hidden_message_comes_back_when_it_changes_or_returns(server: Server, config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import downloadsAPI

    app = FastAPI()
    app.include_router(downloadsAPI.router)
    monkeypatch.setattr(downloadsAPI, "load_config", lambda: {"radarr": {**ARR, "instances": {"4k": dict(ARR)}}})
    monkeypatch.setattr(service, "is_admin", lambda _user: True)
    client = TestClient(app)

    def told(*texts: str) -> None:
        server.on("GET", "/api/v3/health", [{"type": "warning", "message": text} for text in texts])

    def seen(name: str = "RADARR:default") -> dict[str, bool]:
        return {row["text"]: row["hidden"] for row in client.get("/api/requests/center/state", params={"server": name}).json()["health"]}

    def note(text: Any, hidden: bool, name: str = "RADARR:default") -> Any:
        return client.post("/api/requests/center/notes", json={"server": name, "text": text, "hidden": hidden})

    server.on("GET", "/api/v3/rootfolder", [])
    server.on("GET", "/api/v3/diskspace", [])
    told("No indexers", "2 titles gone")
    assert note("No indexers", True).json()["ok"] and note("No indexers", True).json()["ok"] and note("2 titles gone", True).json()["ok"]
    assert (seen(), seen("RADARR:4k")) == ({"No indexers": True, "2 titles gone": True}, {"No indexers": False, "2 titles gone": False})
    note("No indexers", False)
    told("No indexers", "3 titles gone")
    assert seen() == {"No indexers": False, "3 titles gone": False}
    told("No indexers", "2 titles gone")
    assert seen()["2 titles gone"] is False
    assert (note("", True).status_code, note("x" * 401, True).status_code, note("x", True, "RADARR:gone").status_code) == (400, 400, 404)
    note("No indexers", True)
    monkeypatch.setattr(downloadsAPI.request_notes, "get_conn", lambda _base: None)
    assert seen()["No indexers"] is False
    assert note("No indexers", True).json() == {"ok": False, "error": "not_saved"}


def test_the_page_is_for_administrators_and_names_no_address(fake: Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import downloadsAPI

    app = FastAPI()
    app.include_router(downloadsAPI.router)
    client = TestClient(app)
    monkeypatch.setattr(library, "refresh", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(downloadsAPI, "_server", lambda _cfg, _name: service.list_servers({})[0])
    fake.transfers = [_transfer(1)]
    assert "arr.test" not in client.get("/api/requests/center/servers").text
    assert client.get("/api/requests/center/queue?server=RADARR:default").json()["transfers"][0]["id"] == 1
    fake.queue = lambda: (_ for _ in ()).throw(RequestServerError("unreachable"))
    assert client.get("/api/requests/center/queue?server=RADARR:default").json() == {"ok": False, "error": "unreachable"}
    assert client.get("/api/requests/center/activity?server=RADARR:default").json()["error"] == "not_supported"
    done = client.post("/api/requests/center/act", json={"op": "retry", "items": [{"server": "RADARR:default", "id": 1}, {"server": "RADARR:default", "id": 1}, {"server": "RADARR:default", "id": 2}]}).json()
    assert (done["ok"], done["done"], fake.done) == (True, 2, [(1, True), (2, True)])
    fake.done.clear()
    fake.reply = Result(FAILED, reason="not_searched")
    client.post("/api/requests/center/act", json={"op": "retry", "items": [{"server": "RADARR:default", "id": number} for number in (1, 2)]})
    assert fake.done == [(1, True)]
    monkeypatch.setattr(service, "is_admin", lambda _user: False)
    for path in ("servers", "queue?server=x", "state?server=x", "arrivals?server=x", "missing?server=x", "search?server=x&commands=1&items=1", "activity?server=x", "next", "autopilot", "upcoming?server=x&start=2026-01-01&end=2026-01-02"):
        assert client.get(f"/api/requests/center/{path}").status_code == 403
    for path in ("act", "notes", "autopilot", "autopilot/preview", "autopilot/run"):
        assert client.post(f"/api/requests/center/{path}", json={"rule": "stuck"}).status_code == 403
