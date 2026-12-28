# tests/test_request_servers.py
# CrossWatch - Radarr and Sonarr request server tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cw_platform.config_base import load_config, redact_config
from cw_platform.modules_registry import PROVIDER_CONNECTION_FIELDS, REQUEST_SERVERS, provider_names
from cw_platform.provider_instances import instances_for_user_profile
from cw_platform.user_profile_resources import resource_counts_for_profile
from services.request_servers import base, service
from services.request_servers.base import Choices, RequestServerError, Title
from services.request_servers.radarr import Radarr
from services.request_servers.sonarr import Sonarr

MOVIE = Title("movie", "Dune", 2021, tmdb=438631)
SHOW = Title("show", "Severance", 2022, tmdb=95396, tvdb=371980)
ARR = {"server_url": "http://arr.test/base", "api_key": "secret-key", "root_folder": "/media", "quality_profile_id": 4, "tags": []}


class Server:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.routes: dict[tuple[str, str], Any] = {}
        self.calls: list[dict[str, Any]] = []
        monkeypatch.setattr(base.requests, "request", self.request)

    def on(self, method: str, path: str, *replies: Any) -> None:
        self.routes[(method, path)] = list(replies)

    def sent(self, method: str, part: str = "") -> list[dict[str, Any]]:
        return [call for call in self.calls if call["method"] == method and part in call["url"]]

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        self.calls.append({"method": method, "url": url, **kwargs})
        path = next(path for verb, path in self.routes if verb == method and url.endswith(path))
        replies = self.routes[(method, path)]
        reply = replies.pop(0) if len(replies) > 1 else replies[0]
        if isinstance(reply, Exception):
            raise reply
        status, body = reply if isinstance(reply, tuple) else (200, reply)
        response = requests.Response()
        response.status_code = status
        response._content = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        setattr(response, "_content_consumed", True)
        return response


@pytest.fixture()
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    return Server(monkeypatch)


def test_key_stays_out_of_the_url_and_redirects_are_not_followed(server: Server) -> None:
    server.on("GET", "/api/v3/system/status", {"appName": "Radarr", "version": "6.0"})
    assert Radarr(ARR).info() == {"version": "6.0"}
    call = server.calls[0]
    assert call["url"] == "http://arr.test/base/api/v3/system/status"
    assert call["headers"]["X-Api-Key"] == "secret-key" and call["allow_redirects"] is False
    server.on("GET", "/api/v3/system/status", (302, ""))
    with pytest.raises(RequestServerError, match="redirected"):
        Radarr(ARR).info()


@pytest.mark.parametrize(("reply", "code"), [
    ((401, ""), "invalid_api_key"),
    ((404, ""), "not_found"),
    ((503, ""), "server_error"),
    ("<html>", "bad_response"),
    ({"appName": "Sonarr", "version": "4"}, "wrong_server"),
    (requests.Timeout(), "timeout"),
    (requests.ConnectionError(), "unreachable"),
    (requests.exceptions.SSLError(), "invalid_ssl"),
])
def test_connection_errors_are_named(server: Server, reply: Any, code: str) -> None:
    server.on("GET", "/api/v3/system/status", reply)
    with pytest.raises(RequestServerError) as caught:
        Radarr(ARR).info()
    assert caught.value.code == code


def test_radarr_adds_once_and_reports_an_existing_movie(server: Server) -> None:
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "/api/v3/movie", (201, {"id": 7}))
    result = Radarr({**ARR, "monitor": "movieAndCollection"}).add(MOVIE, Choices(search=False))
    assert (result.outcome, result.item_id, result.searching) == ("added", 7, False)
    body = server.sent("POST")[0]["json"]
    assert body["addOptions"] == {"monitor": "movieAndCollection", "searchForMovie": False}
    assert (body["rootFolderPath"], body["qualityProfileId"], body["monitored"]) == ("/media", 4, True)

    server.on("GET", "/api/v3/movie", [{"id": 7, "tmdbId": MOVIE.tmdb, "hasFile": True}])
    again = Radarr(ARR).add(MOVIE, Choices())
    assert (again.outcome, again.reason) == ("already_there", "available")
    assert len(server.sent("POST")) == 1


def test_radarr_timeout_is_checked_and_never_sent_twice(server: Server) -> None:
    server.on("GET", "/api/v3/movie", [], [{"id": 9, "tmdbId": MOVIE.tmdb, "monitored": True}])
    server.on("POST", "/api/v3/movie", requests.Timeout())
    assert Radarr(ARR).add(MOVIE, Choices()).outcome == "added"
    server.on("GET", "/api/v3/movie", [])
    lost = Radarr(ARR).add(MOVIE, Choices())
    assert (lost.outcome, lost.reason) == ("failed", "unconfirmed")
    assert len(server.sent("POST")) == 2


@pytest.mark.parametrize(("change", "reason"), [
    ({"root_folder": ""}, "root_folder_required"),
    ({"quality_profile_id": 0}, "quality_profile_required"),
    ({"tags": [5]}, "tag_missing"),
])
def test_missing_settings_stop_before_anything_is_added(server: Server, change: dict[str, Any], reason: str) -> None:
    server.on("GET", "/api/v3/movie", [])
    server.on("GET", "/api/v3/tag", [{"id": 1, "label": "cw"}])
    assert Radarr({**ARR, **change}).add(MOVIE, Choices()).reason == reason
    assert not server.sent("POST")


def test_sonarr_adds_only_the_chosen_seasons(server: Server) -> None:
    server.on("GET", "/api/v3/series", [])
    server.on("GET", "/api/v3/series/lookup", [{"tvdbId": SHOW.tvdb, "seasons": [{"seasonNumber": n} for n in (0, 1, 2)]}])
    server.on("POST", "/api/v3/series", (201, {"id": 3}))
    result = Sonarr(ARR).add(SHOW, Choices(seasons=(2, 9)))
    assert (result.outcome, result.seasons, result.missing_seasons) == ("added", [2], [9])
    body = server.sent("POST")[0]["json"]
    assert [row["seasonNumber"] for row in body["seasons"] if row["monitored"]] == [2]
    assert body["monitorNewItems"] == "none"


@pytest.mark.parametrize(("setting", "genres", "sent"), [("standard", ["Animation", "Anime"], "anime"), ("standard", ["Animation"], "standard"), ("standard", None, "standard"), ("daily", ["Anime"], "daily")])
def test_sonarr_adds_anime_as_anime(server: Server, setting: str, genres: list[str] | None, sent: str) -> None:
    server.on("GET", "/api/v3/series", [])
    server.on("GET", "/api/v3/series/lookup", [{"tvdbId": SHOW.tvdb, "genres": genres, "seasons": []}])
    server.on("POST", "/api/v3/series", (201, {"id": 3}))
    assert Sonarr({**ARR, "series_type": setting}).add(SHOW, Choices()).outcome == "added"
    assert server.sent("POST")[0]["json"]["seriesType"] == sent


@pytest.mark.parametrize("reply", [{}, "null", (204, ""), "<html>"])
def test_an_unexpected_answer_is_not_read_as_absent(server: Server, reply: Any) -> None:
    server.on("GET", "/api/v3/movie", reply)
    assert Radarr(ARR).add(MOVIE, Choices()).reason == "bad_response"
    assert not server.sent("POST")


def test_adding_at_the_same_time_reports_what_is_there(server: Server) -> None:
    clash = (409, {"message": "constraint failed"})
    server.on("GET", "/api/v3/movie", [], [{"id": 7, "tmdbId": MOVIE.tmdb, "monitored": True}])
    server.on("POST", "/api/v3/movie", clash)
    server.on("GET", "/api/v3/series", [], [{"id": 3, "tvdbId": SHOW.tvdb, "monitored": True}])
    server.on("GET", "/api/v3/series/lookup", [{"tvdbId": SHOW.tvdb}])
    server.on("POST", "/api/v3/series", clash)
    for result, item in ((Radarr(ARR).add(MOVIE, Choices()), 7), (Sonarr(ARR).add(SHOW, Choices()), 3)):
        assert (result.outcome, result.item_id) == ("already_there", item)


def test_a_season_without_episodes_is_not_called_downloaded(server: Server) -> None:
    server.on("GET", "/api/v3/series", [{"id": 3, "tvdbId": SHOW.tvdb, "monitored": True, "seasons": [{"seasonNumber": 3, "monitored": True}]}])
    server.on("GET", "/api/v3/episode", [])
    result = Sonarr(ARR).add(SHOW, Choices(seasons=(3,)))
    assert (result.outcome, result.reason, result.searching) == ("already_there", "", False)


def test_sonarr_extra_season_leaves_the_others_alone(server: Server) -> None:
    series = {"id": 3, "tvdbId": SHOW.tvdb, "monitored": True, "seasons": [{"seasonNumber": 1, "monitored": True}, {"seasonNumber": 2, "monitored": False}]}
    server.on("GET", "/api/v3/series", [series])
    server.on("PUT", "/api/v3/series/3", {})
    server.on("GET", "/api/v3/episode", [{"id": 21, "seasonNumber": 2, "monitored": False}, {"id": 11, "seasonNumber": 1, "monitored": False}])
    server.on("PUT", "/api/v3/episode/monitor", {})
    server.on("POST", "/api/v3/command", {})
    result = Sonarr(ARR).add(SHOW, Choices(seasons=(2,)))
    assert (result.outcome, result.seasons, result.searching) == ("updated", [2], True)
    assert [row["monitored"] for row in server.sent("PUT", "/series/3")[0]["json"]["seasons"]] == [True, True]
    assert server.sent("PUT", "/episode/monitor")[0]["json"]["episodeIds"] == [21]
    assert server.sent("POST")[0]["json"] == {"name": "SeasonSearch", "seriesId": 3, "seasonNumber": 2}


def test_show_without_tvdb_id_is_not_sent(server: Server) -> None:
    assert Sonarr(ARR).add(Title("show", "X", tmdb=1), Choices()).reason == "no_tvdb_id"
    assert not server.calls


KIDS = "5bb6cec66a4c4907a0b7e04c2551fcc3"
UID = "dc5feac061b64db2a41a06e4b474eedd"


def _cfg() -> dict[str, Any]:
    arr = {"server_url": "http://one.test", "api_key": "one", "use_for": ["standard"]}
    return {
        "radarr": {**arr, "instances": {"RADARR-P01": {"server_url": "http://two.test", "api_key": "two", "use_for": ["anime"]}, "RADARR-P02": {}}},
        "sonarr": dict(arr),
        "provider_instance_ids": {UID: {"provider": "RADARR", "instance": "RADARR-P01"}},
        "user_profiles": {KIDS: {"label": "Kids", "instance_uids": [UID], "manual_instance_uids": [UID]}},
    }


KID = {"id": "u1", "role": "user", "is_admin": False, "profile_id": KIDS}
OWNER = {"id": "admin", "is_admin": True}


def test_instances_never_borrow_the_default_connection() -> None:
    cfg = _cfg()
    assert [server.instance for server in service.list_servers(cfg, "radarr")] == ["default", "RADARR-P01"]
    assert service.get_server(cfg, "radarr", "RADARR-P02") is None


def test_server_choice_follows_the_title() -> None:
    servers = service.servers_for(_cfg(), OWNER, "movie")
    assert {server.kind for server in servers} == {"radarr"}
    assert [server.instance for server in service.preselect(servers)] == ["default"]
    assert [server.instance for server in service.preselect(servers, anime=True)] == ["RADARR-P01"]
    assert [server.instance for server in service.preselect(servers[1:])] == ["RADARR-P01"]


def test_managed_user_only_reaches_assigned_servers(server: Server) -> None:
    cfg = _cfg()
    cfg["radarr"]["instances"]["RADARR-P01"].update(root_folder="/kids", quality_profile_id=1)
    assert [row.instance for row in service.servers_for(cfg, KID, "movie")] == ["RADARR-P01"]
    assert service.servers_for(cfg, KID, "show") == []
    assert service.request_title(cfg, KID, "radarr", "default", MOVIE).reason == "not_assigned"
    assert service.request_title(cfg, OWNER, "sonarr", "default", MOVIE).reason == "wrong_media_type"
    assert not server.calls
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "/api/v3/movie", (201, {"id": 1}))
    assert service.request_title(cfg, KID, "radarr", "RADARR-P01", MOVIE, Choices(root_folder="/other", quality_profile_id=9)).outcome == "added"
    body = server.sent("POST")[0]["json"]
    assert (body["rootFolderPath"], body["qualityProfileId"]) == ("/kids", 1)


def test_new_address_needs_the_key_again() -> None:
    block = {"server_url": "http://one.test", "api_key": "one"}
    with pytest.raises(RequestServerError, match="api_key_again"):
        service.merge_connection(block, {"server_url": "http://evil.test", "api_key": "••••••••"})
    assert service.merge_connection(block, {"server_url": "one.test/"})["api_key"] == "one"
    assert service.merge_connection(block, {"server_url": "http://two.test", "api_key": "two"})["api_key"] == "two"


def test_request_servers_stay_out_of_sync() -> None:
    names = {kind.upper() for kind in REQUEST_SERVERS}
    assert names == {"RADARR", "SONARR"}
    assert not names & set(provider_names())
    assert not names & {str(key).upper() for key in PROVIDER_CONNECTION_FIELDS}
    cfg = _cfg()
    assert instances_for_user_profile(cfg, KIDS) == {}
    assert instances_for_user_profile(cfg, KIDS, request_servers=True) == {"RADARR": ["RADARR-P01"]}
    assert resource_counts_for_profile(cfg, KIDS)["providers"] == 1


@pytest.fixture()
def api(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    from api import providerInstancesAPI, requestServersAPI

    monkeypatch.setattr(requestServersAPI, "_admin_required_response", lambda *_: None)
    monkeypatch.setattr(providerInstancesAPI, "_admin_required_response", lambda *_: None)
    app = FastAPI()
    app.include_router(requestServersAPI.router)
    app.include_router(providerInstancesAPI.router)
    return TestClient(app)


def test_connection_is_saved_only_after_it_works(api: TestClient, server: Server) -> None:
    server.on("GET", "/api/v3/system/status", (401, ""), {"appName": "Radarr", "version": "6.0"})
    server.on("GET", "/api/v3/rootfolder", [{"path": "/only", "freeSpace": 1}])
    server.on("GET", "/api/v3/qualityprofile", [{"id": 4, "name": "HD"}])
    server.on("GET", "/api/v3/tag", [])
    body = {"server_url": "arr.test", "api_key": "top-secret"}
    refused = api.post("/api/request-servers/radarr/connect", json=body)
    assert (refused.status_code, refused.json()["error"]) == (400, "invalid_api_key")
    assert not load_config()["radarr"]["api_key"]

    done = api.post("/api/request-servers/radarr/connect", json=body)
    assert done.json()["connected"] and done.json()["problems"] == ["quality_profile_required"]
    assert "top-secret" not in done.text
    assert load_config()["radarr"]["root_folder"] == "/only"

    api.post("/api/request-servers/radarr/settings", json={"quality_profile_id": 4, "server_url": "http://evil.test", "monitor": "bogus"})
    saved = load_config()["radarr"]
    assert (saved["quality_profile_id"], saved["server_url"], saved["monitor"]) == (4, "http://arr.test", "movieOnly")
    assert redact_config(load_config())["radarr"]["api_key"] != "top-secret"

    assert "RADARR" not in api.get("/api/provider-instances").json()
    assert "RADARR" in api.get("/api/provider-instances?request_servers=true").json()

    assert api.post("/api/request-servers/radarr/disconnect").json() == {"ok": True}
    assert not load_config()["radarr"]["api_key"]
    assert api.get("/api/request-servers/radarr").json()["configured"] is False


def test_certificates_are_only_checked_when_turned_on(api: TestClient, server: Server) -> None:
    server.on("GET", "/api/v3/system/status", {"appName": "Radarr", "version": "6.0"})
    for path in ("rootfolder", "qualityprofile", "tag"):
        server.on("GET", f"/api/v3/{path}", [])
    assert api.post("/api/provider-instances/radarr/next", json={}).status_code == 200
    body = {"server_url": "https://arr.test", "api_key": "k"}
    for query in ("", "?instance=RADARR-P01"):
        url = f"/api/request-servers/radarr{query}"
        assert api.get(url).json()["verify_ssl"] is False
        for extra, expected in (({}, False), ({"verify_ssl": True}, True), ({"verify_ssl": False}, False)):
            server.calls.clear()
            reply = api.post(f"/api/request-servers/radarr/connect{query}", json={**body, **extra})
            assert reply.json()["verify_ssl"] is expected
            assert {call["verify"] for call in server.calls} == {expected}
    assert {row.instance for row in service.list_servers(load_config(), "radarr")} == {"default", "RADARR-P01"}


def test_unknown_servers_and_instances_are_refused(api: TestClient) -> None:
    assert api.get("/api/request-servers/plex").status_code == 404
    assert api.post("/api/request-servers/radarr/connect?instance=RADARR-P09", json={}).status_code == 404


def test_managed_users_cannot_open_the_connection_settings() -> None:
    from api.appAuthAPI import non_admin_api_allowed

    for method, path in (("GET", "/api/request-servers/radarr"), ("POST", "/api/request-servers/radarr/connect")):
        assert not non_admin_api_allowed(path, method)


@pytest.fixture()
def titles(config_base: Any, monkeypatch: pytest.MonkeyPatch, server: Server) -> tuple[TestClient, dict[str, Any], Server]:
    from api import requestsAPI

    person: dict[str, Any] = {"user": OWNER}
    cfg = _cfg()
    for block in (cfg["radarr"], cfg["radarr"]["instances"]["RADARR-P01"], cfg["sonarr"]):
        block.update(root_folder="/media", quality_profile_id=4)
    monkeypatch.setattr(requestsAPI, "load_config", lambda: cfg)
    monkeypatch.setattr(requestsAPI, "request_user", lambda _: person["user"])
    app = FastAPI()
    app.include_router(requestsAPI.router)
    person["cfg"] = cfg
    return TestClient(app), person, server


def test_title_status_names_only_your_servers_and_keeps_details_private(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, person, server = titles
    server.on("GET", "one.test/api/v3/movie", requests.ConnectionError())
    server.on("GET", "two.test/api/v3/movie", [{"id": 3, "tmdbId": 438631, "monitored": True, "isAvailable": True}])
    server.on("GET", "/api/v3/queue/details", [{"downloadId": "a", "size": 100, "sizeleft": 60, "timeleft": "00:10:00", "status": "warning", "errorMessage": "no space in /secret"}])
    rows = client.get("/api/requests/title?media_type=movie&tmdb=438631").json()["servers"]
    assert [(row["instance"], row["state"], row.get("error")) for row in rows] == [("default", "unavailable", "unreachable"), ("RADARR-P01", "downloading", None)]
    shown = {"percent": 40, "time_left": "00:10:00", "episodes": [], "seasons": [], "episode": None, "stuck": True}
    assert rows[1]["downloads"] == [{**shown, "problem": "no space in /secret", "id": 0, "name": "", "fix": ""}]
    person["user"] = KID
    reply = client.get("/api/requests/title?media_type=movie&tmdb=438631")
    assert [row["instance"] for row in reply.json()["servers"]] == ["RADARR-P01"]
    assert reply.json()["servers"][0]["downloads"][0]["stuck"] is True
    assert "/secret" not in reply.text and "/media" not in reply.text and "two.test" not in reply.text
    assert client.get("/api/requests/servers").json()["media_types"] == ["movie"]


def test_title_details_are_read_only_when_asked(server: Server) -> None:
    movie = {"id": 3, "tmdbId": MOVIE.tmdb, "hasFile": True, "monitored": True, "added": "2026-12-01T10:00:00Z", "inCinemas": "0001-01-01T00:00:00Z",
             "digitalRelease": "2022-01-02T00:00:00Z", "qualityProfileId": 4, "movieFile": {"size": 9, "dateAdded": "2026-12-02T10:00:00Z", "quality": {"quality": {"name": "Bluray-1080p"}}}}
    server.on("GET", "/api/v3/movie", [movie])
    server.on("GET", "/api/v3/queue/details", [])
    assert "quality" not in Radarr(ARR).status(MOVIE) and not server.sent("GET", "queue")
    full = Radarr(ARR).status(MOVIE, full=True)
    assert (full["state"], full["quality"], full["size"], full["downloaded"], full["cinema"], full["digital"], full["profile_id"]) == ("available", "Bluray-1080p", 9, "2026-12-02", "", "2022-01-02", 4)
    assert len(server.sent("GET", "queue")) == 1


def test_a_season_pack_is_one_download_with_all_its_episodes(server: Server) -> None:
    row = {"downloadId": "pack", "seasonNumber": 2, "size": 10, "sizeleft": 5}
    server.on("GET", "/api/v3/queue/details", [{**row, "id": 1, "episodeId": 11}, {**row, "id": 2, "episodeId": 12}, {"id": 3, "episodeId": 13, "episode": {"seasonNumber": 0, "episodeNumber": 4, "title": "Extra", "airDate": "2020-01-02"}}])
    found = Sonarr(ARR).downloads(5)
    assert [(entry["id"], entry["episodes"], entry["seasons"]) for entry in found] == [(1, [11, 12], [2]), (3, [13], [])]
    assert [entry["episode"] for entry in found] == [None, {"season": 0, "number": 4, "title": "Extra", "date": "2020-01-02"}]
    assert server.sent("GET", "queue")[0]["params"] == {"seriesId": 5, "includeEpisode": "true"}


OWN_SERIES = {"id": 5, "tvdbId": SHOW.tvdb, "monitored": True, "seasons": [{"seasonNumber": 1, "monitored": True}, {"seasonNumber": 2, "monitored": True}]}


def test_season_episodes_show_their_file_also_on_older_servers(server: Server) -> None:
    server.on("GET", "/api/v3/series", [OWN_SERIES])
    episode = {"seasonNumber": 1, "monitored": True, "airDateUtc": "2020-01-01T00:00:00Z"}
    server.on("GET", "/api/v3/episode", [
        {**episode, "id": 12, "episodeNumber": 2}, {**episode, "id": 11, "episodeNumber": 1, "hasFile": True, "episodeFileId": 8},
        {**episode, "id": 13, "episodeNumber": 3, "airDateUtc": "2999-01-01T00:00:00Z"}, {**episode, "id": 14, "episodeNumber": 4, "monitored": False}, {**episode, "id": 21, "seasonNumber": 2},
    ])
    server.on("GET", "/api/v3/episodefile", [{"id": 8, "size": 70, "quality": {"quality": {"name": "WEBDL-720p"}}}])
    rows = Sonarr(ARR).episodes(SHOW, 1)
    assert [(row["number"], row["state"], row["quality"], row["size"]) for row in rows] == [(1, "available", "WEBDL-720p", 70), (2, "missing", "", 0), (3, "requested", "", 0), (4, "not_monitored", "", 0)]


def test_monitoring_changes_only_what_was_asked(server: Server) -> None:
    listed = [{"id": 11, "seasonNumber": 1, "monitored": True}, {"id": 21, "seasonNumber": 2, "monitored": True}]
    server.on("GET", "/api/v3/series", [json.loads(json.dumps(OWN_SERIES))])
    server.on("GET", "/api/v3/episode", listed)
    for path in ("/api/v3/series/5", "/api/v3/series/editor", "/api/v3/episode/monitor"):
        server.on("PUT", path, {})
    sonarr = Sonarr(ARR)
    assert sonarr.set_monitored(SHOW, False, seasons=[2]).outcome == "updated"
    assert [row["monitored"] for row in server.sent("PUT", "series/5")[0]["json"]["seasons"]] == [True, False]
    assert server.sent("PUT", "episode/monitor")[0]["json"] == {"episodeIds": [21], "monitored": False}
    assert sonarr.set_monitored(SHOW, False, episodes=[11, 999]).outcome == "updated"
    assert server.sent("PUT", "episode/monitor")[1]["json"] == {"episodeIds": [11], "monitored": False}
    assert sonarr.set_monitored(SHOW, True, episodes=[999]).reason == "episode_missing"
    assert sonarr.set_monitored(SHOW, False).outcome == "updated"
    assert server.sent("PUT", "series/editor")[0]["json"] == {"seriesIds": [5], "monitored": False}
    assert not server.sent("POST")


def test_a_download_is_cancelled_only_for_its_own_title(server: Server) -> None:
    server.on("GET", "/api/v3/series", [OWN_SERIES])
    server.on("GET", "/api/v3/queue/details", [{"id": 4, "downloadId": "x", "episodeId": 11, "seasonNumber": 1}, {"id": 5, "downloadId": "x", "episodeId": 12, "seasonNumber": 1}])
    server.on("DELETE", "/api/v3/queue/4", {})
    server.on("POST", "/api/v3/command", {})
    sonarr = Sonarr(ARR)
    assert sonarr.cancel(SHOW, 77, again=False).reason == "download_gone" and not server.sent("DELETE")
    assert sonarr.cancel(SHOW, 4, again=False).searching is False
    assert server.sent("DELETE")[0]["params"]["blocklist"] == "false" and not server.sent("POST")
    assert sonarr.cancel(SHOW, 4, again=True).searching is True
    assert server.sent("DELETE")[1]["params"]["blocklist"] == "true"
    assert server.sent("POST")[0]["json"] == {"name": "SeasonSearch", "seriesId": 5, "seasonNumber": 1}


def test_releases_never_carry_their_download_address(server: Server) -> None:
    row = {"guid": "g", "indexerId": 2, "title": "R", "downloadUrl": "http://indexer/secret-key", "quality": {"quality": {"name": "HD"}}, "protocol": "torrent", "seeders": 4}
    server.on("GET", "/api/v3/movie", [{"id": 3, "tmdbId": MOVIE.tmdb}])
    server.on("GET", "/api/v3/release", [{**row, "rejected": True, "rejections": ["Too big"]}, {**row, "guid": "h", "protocol": "usenet"}, {"title": "broken"}])
    found = Radarr(ARR).releases(MOVIE)
    assert [(entry["guid"], entry["rejected"], entry["seeders"]) for entry in found] == [("h", False, None), ("g", True, 4)]
    assert "secret-key" not in json.dumps(found)
    server.on("POST", "/api/v3/release", (404, {"message": "gone"}))
    assert Radarr(ARR).grab(MOVIE, "g", 2).reason == "release_gone"
    server.on("GET", "/api/v3/qualityprofile", [{"id": 4}])
    assert Radarr(ARR).set_quality(MOVIE, 9).reason == "quality_profile_missing" and not server.sent("PUT")


def test_extra_tools_are_for_administrators(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, person, server = titles
    server.on("GET", "/api/v3/movie", [{"id": 3, "tmdbId": 438631, "monitored": True}])
    server.on("PUT", "/api/v3/movie/editor", {})
    body = {"server": "RADARR:RADARR-P01", "media_type": "movie", "tmdb": 438631, "op": "monitor", "monitored": False}
    assert client.post("/api/requests/manage", json=body).json()["ok"] is True
    assert client.post("/api/requests/manage", json={**body, "op": "delete"}).json()["error"] == "wrong_action"
    person["user"], server.calls = KID, []
    assert client.post("/api/requests/manage", json=body).status_code == 403
    assert client.get("/api/requests/releases?server=RADARR:RADARR-P01&media_type=movie&tmdb=438631").status_code == 403
    assert client.get("/api/requests/episodes?server=SONARR:default&tmdb=1&season=1").json()["ok"] is False
    assert not server.calls


def test_without_servers_nothing_is_contacted(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, person, server = titles
    person["cfg"].update(radarr={}, sonarr={})
    assert client.get("/api/requests/servers").json()["media_types"] == []
    assert client.get("/api/requests/title?media_type=movie&tmdb=1").json() == {"ok": True, "servers": []}
    assert not server.calls


def test_download_goes_to_each_chosen_server(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, person, server = titles
    server.on("GET", "/api/v3/movie", [])
    server.on("POST", "one.test/api/v3/movie", (201, {"id": 7}))
    server.on("POST", "two.test/api/v3/movie", (400, [{"errorMessage": "bad /secret", "propertyName": "Title"}]))
    body = {"media_type": "movie", "tmdb": "438631", "title": "Dune", "year": 2021, "servers": [
        {"server": "RADARR:default", "op": "add", "options": {"root_folder": "/other", "quality_profile_id": 9, "tags": [], "search": False}},
        {"server": "RADARR:RADARR-P01", "op": "add"},
    ]}
    reply = client.post("/api/requests/add", json=body).json()
    assert reply["ok"] is False
    assert [(row["provider"], row["instance"], row["ok"], row["outcome"]) for row in reply["results"]] == [("RADARR", "default", True, "added"), ("RADARR", "RADARR-P01", False, "failed")]
    sent = server.sent("POST", "one.test")[0]["json"]
    assert (sent["rootFolderPath"], sent["qualityProfileId"], sent["addOptions"]["searchForMovie"]) == ("/other", 9, False)
    person["user"] = KID
    refused = client.post("/api/requests/add", json=body).json()["results"]
    assert (refused[0]["reason"], refused[1]["reason"], refused[1]["message"]) == ("not_assigned", "rejected", "")
    assert len(server.sent("POST", "one.test")) == 1
    assert client.get("/api/requests/options?server=RADARR:RADARR-P01").status_code == 403


def test_search_again_picks_the_seasons(titles: tuple[TestClient, dict[str, Any], Server], monkeypatch: pytest.MonkeyPatch) -> None:
    client, _, server = titles
    monkeypatch.setattr(service, "complete_title", lambda title: SHOW)
    series = {"id": 5, "tvdbId": 371980, "monitored": True, "seasons": [{"seasonNumber": 0, "monitored": False}, {"seasonNumber": 1, "monitored": False}]}
    server.on("GET", "/api/v3/series", [series])
    server.on("PUT", "/api/v3/series/5", series)
    server.on("GET", "/api/v3/episode", [{"id": 1, "seasonNumber": 1, "monitored": True, "hasFile": False}])
    server.on("POST", "/api/v3/command", (201, {}))
    reply = client.post("/api/requests/add", json={"media_type": "show", "tmdb": 95396, "servers": [{"server": "SONARR:default", "op": "search", "seasons": [1]}]}).json()
    assert reply["results"][0]["outcome"] == "updated"
    assert server.sent("POST", "/command")[0]["json"] == {"name": "SeasonSearch", "seriesId": 5, "seasonNumber": 1}


@pytest.mark.parametrize("write", [True, False])
def test_managed_users_need_write_permission_to_download(write: bool) -> None:
    from api.appAuthAPI import non_admin_api_allowed
    from crosswatch import _non_admin_permission_allowed

    user = {"permissions": {"write": write}}
    assert non_admin_api_allowed("/api/requests/add", "POST")
    assert _non_admin_permission_allowed(user, "/api/requests/add", "POST") is write
    assert _non_admin_permission_allowed(user, "/api/requests/title", "GET")


def _episode(number: int, date: str, **extra: Any) -> dict[str, Any]:
    series = {"id": 5, "tmdbId": 95396, "monitored": extra.pop("series_monitored", True)}
    return {"id": number, "seriesId": 5, "seasonNumber": 2, "episodeNumber": number, "airDate": date, "airDateUtc": f"{date}T02:00:00Z", "monitored": True, "hasFile": False, "series": series, **extra}


def test_calendar_combines_servers_and_keeps_going_without_one(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, person, server = titles
    block = person["cfg"]["sonarr"]
    block["instances"] = {name: {"server_url": f"http://{host}.test", "api_key": "k", "use_for": [use]} for name, host, use in (("SONARR-P01", "uhd", "4k"), ("SONARR-P02", "down", "standard"))}
    server.on("GET", "one.test/api/v3/calendar", [
        _episode(1, "2020-01-01", hasFile=True), _episode(2, "2020-01-08"), _episode(3, "2090-01-01"),
        _episode(4, "2020-01-15", monitored=False), _episode(5, "2020-01-22", series_monitored=False), _episode(6, "2020-01-29", series={"id": 9, "tmdbId": 0}),
    ])
    server.on("GET", "uhd.test/api/v3/calendar", [_episode(1, "2020-01-01"), _episode(4, "2020-01-15", id=44, monitored=False), _episode(2, "2020-01-08", id=42)])
    server.on("GET", "down.test/api/v3/calendar", requests.ConnectionError())
    data = client.get("/api/requests/calendar?start=2020-01-01&end=2020-01-31").json()
    assert [(row["episode"], row["state"], [(place["server"], place["id"]) for place in row["on"]]) for row in data["episodes"]] == [
        (1, "available", [("SONARR:default", 1)]),
        (2, "missing", [("SONARR:default", 2), ("SONARR:SONARR-P01", 42)]),
        (3, "requested", [("SONARR:default", 3)]),
        (4, "not_monitored", [("SONARR:default", 4)]),
        (5, "not_monitored", [("SONARR:default", 5)]),
    ]
    assert [row["error"] for row in data["servers"]] == ["", "", "unreachable"]
    asked = server.sent("GET", "one.test")[0]["params"]
    assert (asked["start"], asked["end"], asked["unmonitored"]) == ("2019-12-31", "2020-02-02", "true")
    assert len(server.calls) == 3


def test_calendar_contacts_only_your_servers_for_a_short_period(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, person, server = titles
    for start, end in (("2020-01-01", "2021-01-01"), ("2020-02-01", "2020-01-01"), ("x", "2020-01-01"), ("0001-01-01", "0001-01-02")):
        assert client.get(f"/api/requests/calendar?start={start}&end={end}").status_code == 400
    person["user"] = KID
    assert client.get("/api/requests/calendar?start=2020-01-01&end=2020-01-31").json() == {"ok": True, "servers": [], "episodes": []}
    refused = client.post("/api/requests/episodes", json={"episodes": [{"server": "SONARR:default", "id": 1}]}).json()
    assert refused["results"][0]["reason"] == "not_assigned"
    assert client.post("/api/requests/episodes", json={"episodes": []}).status_code == 400
    assert not server.calls


def test_one_episode_is_searched_without_starting_the_rest(titles: tuple[TestClient, dict[str, Any], Server]) -> None:
    client, _, server = titles
    series = {"id": 5, "monitored": False, "monitorNewItems": "all", "seasons": [{"seasonNumber": 1, "monitored": True}, {"seasonNumber": 2, "monitored": True}]}
    server.on("GET", "/api/v3/episode", [_episode(2, "2020-01-08", monitored=False)], [_episode(1, "2020-01-01"), _episode(2, "2020-01-08", monitored=False)])
    server.on("GET", "/api/v3/series/5", series)
    server.on("PUT", "/api/v3/series/5", {})
    server.on("PUT", "/api/v3/episode/monitor", {})
    server.on("POST", "/api/v3/command", (201, {}))
    reply = client.post("/api/requests/episodes", json={"episodes": [{"server": "SONARR:default", "id": 2}]}).json()
    assert (reply["ok"], reply["results"][0]["outcome"], reply["results"][0]["searching"]) == (True, "updated", True)
    saved = server.sent("PUT", "/series/5")[0]["json"]
    assert (saved["monitored"], saved["monitorNewItems"], [row["monitored"] for row in saved["seasons"]]) == (True, "none", [False, False])
    assert [call["json"] for call in server.sent("PUT", "/episode/monitor")] == [{"episodeIds": [1], "monitored": False}, {"episodeIds": [2], "monitored": True}]
    assert server.sent("POST")[0]["json"] == {"name": "EpisodeSearch", "episodeIds": [2]}


@pytest.mark.parametrize(("row", "outcome", "writes"), [
    ({"hasFile": True}, "already_there", []),
    ({"airDate": "2090-01-01", "airDateUtc": "2090-01-01T00:00:00Z"}, "already_there", []),
    ({"airDate": "2090-01-01", "airDateUtc": "2090-01-01T00:00:00Z", "monitored": False}, "updated", ["PUT"]),
    ({}, "updated", ["POST"]),
])
def test_an_episode_only_gets_what_it_still_needs(server: Server, row: dict[str, Any], outcome: str, writes: list[str]) -> None:
    server.on("GET", "/api/v3/episode", [_episode(2, "2020-01-08", **row)])
    server.on("GET", "/api/v3/series/5", {"id": 5, "monitored": True})
    server.on("PUT", "/api/v3/episode/monitor", {})
    server.on("POST", "/api/v3/command", (201, {}))
    assert Sonarr(ARR).monitor_episodes([2]).outcome == outcome
    assert [call["method"] for call in server.calls if call["method"] != "GET"] == writes


def test_seasons_on_a_paused_show_leave_other_episodes_off(server: Server) -> None:
    series = {"id": 3, "tvdbId": SHOW.tvdb, "monitored": False, "seasons": [{"seasonNumber": 1, "monitored": False}, {"seasonNumber": 2, "monitored": False}]}
    server.on("GET", "/api/v3/series", [series])
    server.on("PUT", "/api/v3/series/3", {})
    server.on("GET", "/api/v3/episode", [{"id": 21, "seasonNumber": 2, "monitored": True}, {"id": 11, "seasonNumber": 1, "monitored": True}])
    server.on("PUT", "/api/v3/episode/monitor", {})
    server.on("POST", "/api/v3/command", {})
    assert Sonarr(ARR).add(SHOW, Choices(seasons=(2,))).outcome == "updated"
    assert [call["json"] for call in server.sent("PUT", "/episode/monitor")] == [{"episodeIds": [11], "monitored": False}]


@pytest.mark.parametrize("size", [1, 7, 4096])
def test_titles_are_read_in_pieces(size: int) -> None:
    raw = json.dumps([{"id": 1, "title": "Amélie ]["}, 5, {"id": 2, "seasons": [{"n": 1}]}], ensure_ascii=False).encode()
    pieces = lambda data: [data[at:at + size] for at in range(0, len(data), size)]
    assert [row["id"] for row in base.json_rows(pieces(raw))] == [1, 2]
    assert list(base.json_rows([b" [ ] "])) == []
    for broken in (raw[:-1], raw[:-9], b"", b"<html>", b"{}", b"[\xff"):
        with pytest.raises(RequestServerError, match="bad_response"):
            list(base.json_rows(pieces(broken)))


MOVIES = [
    {"id": 1, "tmdbId": 11, "monitored": True, "hasFile": True, "isAvailable": True},
    {"id": 2, "tmdbId": 12, "monitored": True, "isAvailable": True},
    {"id": 3, "tmdbId": 13, "monitored": True, "isAvailable": False},
    {"id": 4, "tmdbId": 14, "monitored": False, "isAvailable": True},
    {"id": 5, "tmdbId": 0, "monitored": True},
]
SERIES = [
    {"id": 1, "tvdbId": 21, "tmdbId": 31, "monitored": True, "seasons": [], "statistics": {"episodeFileCount": 2, "episodeCount": 2}},
    {"id": 2, "tvdbId": 22, "monitored": False, "seasons": []},
]


@pytest.fixture()
def saved(titles: tuple[TestClient, dict[str, Any], Server]) -> Any:
    from services.request_servers import library

    library.reset()
    client, person, server = titles
    server.on("GET", "one.test/api/v3/movie", MOVIES)
    server.on("GET", "two.test/api/v3/movie", [{"id": 9, "tmdbId": 12, "monitored": True, "hasFile": True}])
    server.on("GET", "/api/v3/series", SERIES)

    def read(path: str = "/api/requests/library", method: str = "GET") -> list[dict[str, Any]]:
        client.request(method, path)
        for thread in [one for one in threading.enumerate() if one.name == "cw-request-library"]:
            thread.join(10)
        return client.get("/api/requests/library").json()["servers"] if method == "GET" else []

    yield client, person, server, read, library
    library.reset()


def _label(library: Any, person: dict[str, Any], kind: str, **ids: int) -> str | None:
    items = [{"type": kind, "ids": ids}]
    library.attach(person["cfg"], person["user"], items)
    return items[0].get("download")


def test_list_titles_tell_absent_from_unknown(saved: Any) -> None:
    _, person, server, read, library = saved

    def states() -> list[str | None]:
        items = [{"type": "movie", "ids": {"tmdb": "11"}}, {"type": "movie", "ids": {"tmdb": "987"}}, {"type": "season", "ids": {}, "show_ids": {"tmdb": "1"}}]
        library.attach(person["cfg"], person["user"], items, absent="none")
        return [item.get("download") for item in items]

    assert states() == [None, None, None]
    read()
    found = states()
    assert found[0] not in (None, "none") and found[1:] == ["none", None]


@pytest.mark.parametrize("wrong", [10 ** 30, str(10 ** 30), float("inf"), "tt1", {}])
def test_one_wrong_id_does_not_break_the_list(saved: Any, wrong: Any) -> None:
    client, person, _, read, library = saved
    read()
    items = [{"type": "movie", "ids": {"tmdb": wrong}}, {"type": "movie", "ids": {"tmdb": 11}}]
    library.attach(person["cfg"], person["user"], items, absent="none")
    assert [item.get("download") for item in items] == [None, "available"]
    assert not library.matcher(person["cfg"], person["user"], "missing", None)(items[0])
    assert client.get(f"/api/requests/title?media_type=movie&tmdb={10 ** 30}").status_code == 422


def test_saved_titles_give_each_watchlist_title_a_state(saved: Any) -> None:
    _, person, server, read, library = saved
    assert _label(library, person, "movie", tmdb=11) is None
    rows = read()
    assert [(row["server"], bool(row["checked_at"]), row["refreshing"], row["error"]) for row in rows] == [
        ("RADARR:default", True, False, ""), ("RADARR:RADARR-P01", True, False, ""), ("SONARR:default", True, False, "")]
    states = {tmdb: _label(library, person, "movie", tmdb=tmdb) for tmdb in (11, 12, 13, 14, 15)}
    assert states == {11: "available", 12: "available", 13: "waiting", 14: "not_monitored", 15: None}
    assert _label(library, person, "show", tvdb=21) == _label(library, person, "show", tmdb=31) == _label(library, person, "anime", tvdb=21) == "available"
    assert _label(library, person, "movie", tmdb=31) is None and _label(library, person, "anime", tmdb=31) is None
    assert _label(library, person, "movie", tvdb=21) is None
    person["user"] = KID
    assert _label(library, person, "movie", tmdb=11) is None and _label(library, person, "movie", tmdb=12) == "available"
    assert len(server.calls) == 3


def test_a_saved_state_tells_if_every_server_has_the_title(saved: Any) -> None:
    client, person, server, read, library = saved

    def state(kind: str, tmdb: int) -> tuple[str, bool]:
        found = client.get(f"/api/requests/title?media_type={kind}&tmdb={tmdb}&saved=1").json()
        return found["saved"], found["everywhere"]

    assert state("movie", 11) == ("", False)
    read()
    calls = len(server.calls)
    assert calls == 3
    assert (state("movie", 11), state("movie", 987), state("show", 31)) == (("available", False), ("not_requested", False), ("available", True))
    person["user"] = KID
    assert state("movie", 12) == ("available", True)
    assert len(server.calls) == calls


def test_titles_are_only_read_again_when_asked_or_old(saved: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    _, person, server, read, library = saved
    read()
    read()
    read("/api/requests/library/refresh", "POST")
    assert len(server.calls) == 3
    now = library.time.time()
    monkeypatch.setattr(library.time, "time", lambda: now + 120)
    read()
    assert len(server.calls) == 3
    before = library.revision(person["cfg"], OWNER)
    read("/api/requests/library/refresh", "POST")
    assert len(server.calls) == 6 and library.revision(person["cfg"], OWNER) == before
    server.on("GET", "one.test/api/v3/movie", MOVIES[1:])
    monkeypatch.setattr(library.time, "time", lambda: now + 7 * 3600)
    read()
    assert len(server.calls) == 9 and library.revision(person["cfg"], OWNER) != before
    assert _label(library, person, "movie", tmdb=11) is None


@pytest.mark.parametrize("reply", [requests.ConnectionError(), (500, ""), json.dumps(MOVIES[1:])[:-40], {"error": "x"}])
def test_a_failed_read_never_makes_titles_missing(saved: Any, monkeypatch: pytest.MonkeyPatch, reply: Any) -> None:
    _, person, server, read, library = saved
    read()
    now = library.time.time()
    monkeypatch.setattr(library.time, "time", lambda: now + 7 * 3600)
    server.on("GET", "one.test/api/v3/movie", reply)
    row = read()[0]
    assert row["error"] and row["checked_at"]
    assert _label(library, person, "movie", tmdb=11) == "available"
    calls = len(server.calls)
    read()
    assert len(server.calls) == calls


def test_unread_servers_and_new_addresses_leave_titles_unknown(saved: Any) -> None:
    _, person, server, read, library = saved
    server.on("GET", "two.test/api/v3/movie", requests.Timeout())
    read()
    keep = library.matcher(person["cfg"], OWNER, "missing", None)
    assert not keep({"type": "movie", "ids": {"tmdb": 99}}) and keep({"type": "show", "ids": {"tmdb": 99}})
    assert not keep({"type": "show", "ids": {}})
    server.on("GET", "two.test/api/v3/movie", [])
    person["cfg"]["radarr"]["instances"]["RADARR-P01"]["api_key"] = "new-key"
    assert read()[1]["error"] == ""
    keep = library.matcher(person["cfg"], OWNER, "missing", lambda item: item["ids"]["tmdb"] != 98)
    assert [keep({"type": "movie", "ids": {"tmdb": tmdb}}) for tmdb in (99, 98, 11)] == [True, False, False]
    person["cfg"]["radarr"]["server_url"] = "http://moved.test"
    assert _label(library, person, "movie", tmdb=11) is None
    assert not library.matcher(person["cfg"], OWNER, "missing", None)({"type": "movie", "ids": {"tmdb": 99}})


def test_removed_servers_are_forgotten(saved: Any) -> None:
    from cw_platform.local_db import request_titles

    _, person, _, read, library = saved
    read()
    del person["cfg"]["radarr"]["instances"]["RADARR-P01"]
    read()
    assert set(request_titles.libraries(library.config_base.CONFIG)) == {("radarr", "default"), ("sonarr", "default")}


def test_an_unusable_database_only_hides_the_labels(saved: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.local_db import request_titles

    client, person, server, read, library = saved
    read()

    def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise sqlite3.OperationalError("disk I/O error")

    for name in ("libraries", "replace", "put", "drop", "forget"):
        monkeypatch.setattr(request_titles, name, broken)
    monkeypatch.setattr(request_titles, "finder", lambda _base: broken)
    assert [row["error"] for row in read()] == ["not_saved"] * 3
    assert _label(library, person, "movie", tmdb=11) is None
    server.on("POST", "one.test/api/v3/movie", (201, {"id": 7}))
    server.on("GET", "one.test/api/v3/movie", [])
    body = {"media_type": "movie", "tmdb": 99, "title": "New", "servers": [{"server": "RADARR:default", "op": "add"}]}
    assert client.post("/api/requests/add", json=body).json()["ok"] is True


def test_adding_or_opening_a_title_updates_its_own_label(saved: Any) -> None:
    client, person, server, read, library = saved
    read()
    calls = len(server.calls)
    server.on("GET", "one.test/api/v3/movie", [])
    server.on("POST", "one.test/api/v3/movie", (201, {"id": 7}))
    body = {"media_type": "movie", "tmdb": 99, "title": "New", "servers": [{"server": "RADARR:default", "op": "add"}]}
    assert client.post("/api/requests/add", json=body).json()["ok"] is True
    assert _label(library, person, "movie", tmdb=99) == "requested"
    assert len(server.calls) == calls + 2
    server.on("GET", "two.test/api/v3/movie", [])
    server.on("GET", "/api/v3/queue/details", [])
    client.get("/api/requests/title?media_type=movie&tmdb=99")
    assert _label(library, person, "movie", tmdb=99) is None


def test_many_titles_go_one_by_one_and_show_what_failed(saved: Any) -> None:
    client, person, server, read, library = saved
    read()
    rows = [{"media_type": "movie", "tmdb": tmdb, "title": f"Movie {tmdb}", "year": 2020} for tmdb in (12, 41, 42, 41)]
    server.on("GET", "one.test/api/v3/movie", [MOVIES[1]], [], [])
    server.on("POST", "one.test/api/v3/movie", (201, {"id": 70}), (400, [{"errorMessage": "bad /secret"}]))
    reply = client.post("/api/requests/bulk", json={"groups": [{"servers": ["RADARR:default"], "titles": [*rows, {"media_type": "movie"}, "x"]}]}).json()
    row = reply["results"][0]
    assert (reply["ok"], row["added"], row["already"], row["failed"], row["left"]) == (False, 1, 1, 1, 0)
    assert row["problems"] == [{"title": "Movie 42", "year": 2020, "reason": "rejected"}]
    assert _label(library, person, "movie", tmdb=41) == "requested"
    assert client.post("/api/requests/bulk", json={"groups": []}).status_code == 400
    assert client.post("/api/requests/bulk", json={"groups": [{"servers": ["RADARR:default"], "titles": []}]}).status_code == 400
    person["user"] = KID
    refused = client.post("/api/requests/bulk", json={"groups": [{"servers": ["RADARR:default"], "titles": rows}]}).json()["results"][0]
    assert (refused["reason"], refused["failed"], refused["left"]) == ("not_assigned", 1, 2)


@pytest.mark.parametrize(("reply", "tried", "reason"), [(requests.ConnectionError(), 1, "unreachable"), ((500, ""), 3, "server_error")])
def test_many_titles_stop_when_the_server_stops_answering(saved: Any, reply: Any, tried: int, reason: str) -> None:
    client, _, server, _, _ = saved
    server.on("GET", "one.test/api/v3/movie", reply)
    rows = [{"media_type": "movie", "tmdb": tmdb, "title": "x"} for tmdb in range(1, 11)]
    row = client.post("/api/requests/bulk", json={"groups": [{"servers": ["RADARR:default"], "titles": rows}]}).json()["results"][0]
    assert (row["failed"], row["left"], row["reason"]) == (tried, 10 - tried, reason)


def test_a_running_bulk_download_can_be_stopped_by_its_owner(saved: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from services import action_jobs

    client, _, server, _, _ = saved
    people = {"me": "admin"}
    monkeypatch.setattr(action_jobs, "owner", lambda _request: people["me"])
    going, stopped = threading.Event(), threading.Event()

    def add(_self: Any, title: Title, _choices: Any) -> Any:
        going.set()
        assert stopped.wait(10)
        return base.Result("added", item_id=title.tmdb)

    monkeypatch.setattr(Radarr, "add", add)
    rows = [{"media_type": "movie", "tmdb": tmdb, "title": "x"} for tmdb in range(1, 6)]
    job = client.post("/api/requests/bulk", json={
        "groups": [{"servers": ["RADARR:default"], "titles": rows}],
        "background": {"op": "download", "count": 5, "accounts": [{"provider": "RADARR", "instance": "default"}]},
    }).json()["job"]
    assert going.wait(10)
    people["me"] = "someone"
    assert action_jobs.stop(None, job["id"]) is False
    people["me"] = "admin"
    assert action_jobs.stop(None, job["id"]) is True
    stopped.set()
    for thread in [one for one in threading.enumerate() if one.name == "cw-action-job"]:
        thread.join(10)
    done = action_jobs.get(None, job["id"])
    assert done and done["state"] == "done"
    row = done["result"]["results"][0]
    assert (row["added"], row["left"], row["reason"]) == (1, 4, "stopped")
    assert (done["accounts"][0]["done"], done["accounts"][0]["total"]) == (1, 5)
    assert action_jobs.stop(None, job["id"]) is False


class SonarrShows:
    def __init__(self, server: Server, shows: list[dict[str, Any]]) -> None:
        self.server, self.shows, self.edits, self.fail = server, {row["id"]: row for row in shows}, [], None
        original = server.request

        def answer(method: str, url: str, **kwargs: Any) -> requests.Response:
            if "/api/v3/series" not in url:
                return original(method, url, **kwargs)
            server.calls.append({"method": method, "url": url, **kwargs})
            if method == "GET":
                tvdb = (kwargs.get("params") or {}).get("tvdbId")
                body: Any = [row for row in self.shows.values() if not tvdb or row["tvdbId"] == tvdb]
            else:
                body = []
                if self.fail != "refused":
                    self.edits.append((sorted(self.shows[one]["title"] for one in kwargs["json"]["seriesIds"]), kwargs["json"]["monitored"]))
                    for one in kwargs["json"]["seriesIds"]:
                        self.shows[one]["monitored"] = kwargs["json"]["monitored"]
                if self.fail:
                    raise requests.ConnectionError()
            response = requests.Response()
            response.status_code, response._content = 200, json.dumps(body).encode()
            setattr(response, "_content_consumed", True)
            return response

        requests.request = answer

    def on(self) -> set[str]:
        return {row["title"] for row in self.shows.values() if row["monitored"]}


@pytest.fixture()
def dropping(config_base: Any, monkeypatch: pytest.MonkeyPatch, server: Server) -> Any:
    from cw_platform.tracker_store import TrackerStore, tracker_context
    from services.request_servers import dropped

    monkeypatch.setattr(requests, "request", requests.request)
    monkeypatch.setattr(service, "complete_title", lambda title: title)
    dropped.reset()
    sonarr = SonarrShows(server, [{"id": at, "title": name, "tmdbId": at * 10, "tvdbId": at * 100, "monitored": name != "Off"} for at, name in enumerate(("A", "B", "C", "Off"), 1)])
    cfg = {"sonarr": {"server_url": "http://one.test", "api_key": "k", "dropped_from": "default"}, "crosswatch": {}}
    root = config_base
    store = TrackerStore(tracker_context(cfg, root, "default")[1])

    def status(name: str, value: str, origin: str = "manual") -> str | None:
        return store.save_note(f"show:tmdb:{10 * (1 + 'ABCOX'.index(name))}", {"type": "show", "title": name, "tmdb": str(10 * (1 + 'ABCOX'.index(name))), "status": value}, origin=origin)

    def run(busy: bool = False) -> int:
        before = len(server.calls)
        dropped.run_once(cfg, root, lambda: busy)
        for thread in [one for one in threading.enumerate() if one.name == "cw-dropped-shows"]:
            thread.join(10)
        return len(server.calls) - before

    yield sonarr, cfg, store, status, run, dropped
    dropped.reset()


def test_dropped_shows_are_no_longer_monitored_until_resumed(dropping: Any) -> None:
    sonarr, _, store, status, run, _ = dropping
    status("A", "dropped")
    status("O", "dropped")
    status("X", "dropped", "sync")
    status("B", "watching")
    assert run(busy=True) == 0
    assert run() == 2
    assert sonarr.on() == {"B", "C"} and sonarr.edits == [(["A"], False)]
    assert run() == 0
    status("B", "completed")
    assert run() == 0
    status("A", "watching")
    status("O", "watching")
    status("X", "watching")
    run()
    assert sonarr.on() == {"A", "B", "C"}
    batch = status("C", "dropped")
    run()
    assert "C" not in sonarr.on()
    store.undo(batch)
    run()
    assert "C" in sonarr.on()


def test_own_choices_in_sonarr_stay(dropping: Any) -> None:
    sonarr, cfg, _, status, run, _ = dropping
    status("A", "dropped")
    run()
    sonarr.shows[1]["monitored"] = True
    status("B", "dropped")
    run()
    assert sonarr.on() == {"A", "C"}
    status("A", "watching")
    cfg["sonarr"]["dropped_from"] = ""
    status("B", "watching")
    assert run() == 0
    cfg["sonarr"]["dropped_from"] = "CROSSWATCH-P09"
    assert run() == 0
    cfg["sonarr"]["dropped_from"] = "default"
    run()
    assert sonarr.on() == {"A", "B", "C"}


@pytest.mark.parametrize("fail", ["refused", "answer lost"])
def test_dropped_shows_survive_a_failed_or_unclear_answer(dropping: Any, monkeypatch: pytest.MonkeyPatch, fail: str) -> None:
    sonarr, _, _, status, run, dropped = dropping
    levels: list[str] = []
    monkeypatch.setattr(dropped, "log", lambda _text, *, level, module: levels.append(level))
    status("A", "dropped")
    sonarr.fail = fail
    run()
    assert run() == 0
    monkeypatch.setattr(dropped, "RETRY_AFTER", 0)
    if fail == "refused":
        run()
        assert levels == ["WARN", "DEBUG"]
    sonarr.fail = None
    run()
    assert "A" not in sonarr.on() and run() == 0
    status("A", "watching")
    run()
    assert "A" in sonarr.on()


def test_a_dropped_show_with_a_corrected_match_stays_off(dropping: Any) -> None:
    sonarr, _, store, status, run, _ = dropping
    status("A", "dropped")
    run()
    store.save_note("show:tvdb:100", {"type": "show", "title": "A", "status": "dropped"})
    store.save_note("show:tmdb:10", None)
    run()
    assert "A" not in sonarr.on()
    store.save_note("show:tvdb:100", None)
    run()
    assert "A" in sonarr.on()


def test_many_dropped_shows_take_one_read_and_one_change(dropping: Any) -> None:
    sonarr, _, _, status, run, _ = dropping
    sonarr.shows = {at: {"id": at, "title": str(at), "tmdbId": at * 10, "tvdbId": 0, "monitored": True} for at in range(1, 6)}
    for name in "ABCOX":
        status(name, "dropped")
    assert run() == 2 and not sonarr.on()


def test_title_window_tells_the_admin_why_a_show_is_off(titles: Any, server: Server) -> None:
    from cw_platform.config_base import CONFIG
    from cw_platform.local_db import request_dropped

    client, person, _ = titles
    server.on("GET", "/api/v3/series", [{"id": 1, "tmdbId": 10, "tvdbId": 100, "monitored": False}])
    server.on("GET", "/api/v3/queue/details", [])
    request_dropped.save(CONFIG, ("sonarr", "default"), person["cfg"]["sonarr"]["server_url"], [("show:tmdb:10", request_dropped.Handled(1, 10, 100, request_dropped.STOPPED))])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(service, "complete_title", lambda title: Title("show", tmdb=10, tvdb=100))
        assert client.get("/api/requests/title?media_type=show&tmdb=10").json()["servers"][0]["dropped"] is True


def test_dropped_setting_only_lists_existing_trackers(api: TestClient, server: Server) -> None:
    server.on("GET", "/api/v3/system/status", {"appName": "Sonarr", "version": "4"})
    for path in ("rootfolder", "qualityprofile", "tag"):
        server.on("GET", f"/api/v3/{path}", [])
    first = api.post("/api/request-servers/sonarr/connect", json={"server_url": "arr.test", "api_key": "k"}).json()
    assert (first["settings"]["dropped_from"], [row["id"] for row in first["trackers"]]) == ("", ["default"])
    for sent, shown in (("default", "default"), ("CROSSWATCH-P09", ""), ("", "")):
        api.post("/api/request-servers/sonarr/settings", json={"dropped_from": sent})
        assert api.get("/api/request-servers/sonarr").json()["settings"]["dropped_from"] == shown
