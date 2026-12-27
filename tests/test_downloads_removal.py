# tests/test_downloads_removal.py
# CrossWatch - Deleting files and titles on Radarr and Sonarr tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import re
import threading
from typing import Any

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cw_platform import config_base as config_module
from cw_platform.local_db import request_autopilot, request_library, request_titles
from services.request_servers import autopilot, base, library, service

CFG = {"radarr": {"server_url": "http://one.test", "api_key": "k"}, "sonarr": {"server_url": "http://tv.test", "api_key": "k"}}
FILMS, SHOWS = ("radarr", "default"), ("sonarr", "default")


class Arr:
    def __init__(self) -> None:
        self.movies = {number: {"id": number, "title": f"M{number}", "tmdbId": 10 + number, "monitored": True, "hasFile": number != 3, "isAvailable": True, "sizeOnDisk": 0 if number == 3 else 1000, "movieFileId": 0 if number == 3 else 100 + number} for number in range(1, 5)}
        self.series = {1: {"id": 1, "title": "S", "tmdbId": 31, "tvdbId": 21, "monitored": True, "monitorNewItems": "all", "seasons": [{"seasonNumber": 1, "monitored": True}, {"seasonNumber": 2, "monitored": True}]}}
        self.episodes = {row[0]: {"id": row[0], "seriesId": 1, "seasonNumber": row[1], "episodeNumber": row[2], "episodeFileId": row[3], "hasFile": bool(row[3]), "monitored": True, "airDateUtc": "2020-01-01T00:00:00Z"} for row in ((11, 1, 1, 51), (12, 1, 2, 52), (13, 1, 3, 52), (21, 2, 1, 53), (22, 2, 2, 0))}
        self.files = {51: 100, 52: 200, 53: 400}
        self.locked: set[int] = set()
        self.lost: set[str] = set()
        self.calls: list[tuple[str, str, dict[str, Any], Any]] = []

    def writes(self) -> list[tuple[str, str]]:
        return [(method, path) for method, path, _params, _body in self.calls if method != "GET"]

    def request(self, method: str, url: str, *, params: Any = None, json: Any = None, **_rest: Any) -> requests.Response:
        path, params = url.split("/api/v3")[1], dict(params or {})
        self.calls.append((method, path, params, json))
        status, body = self.answer(method, path, params, json)
        if f"{method} {path}" in self.lost:
            raise requests.Timeout
        return reply(status, body)

    def answer(self, method: str, path: str, params: dict[str, Any], body: Any) -> tuple[int, Any]:
        number = int(found[0]) if (found := re.findall(r"/(\d+)$", path)) else 0
        if path.startswith("/moviefile/"):
            row = next(row for row in self.movies.values() if row["movieFileId"] == number)
            if number in self.locked:
                return 500, {"message": "Unable to delete movie file"}
            row.update(movieFileId=0, hasFile=False, sizeOnDisk=0)
            return 200, {}
        if path == "/episodefile/bulk":
            for one in body["episodeFileIds"]:
                if one in self.locked:
                    return 500, {"message": "Unable to delete episode file"}
                self.files.pop(one)
                for row in self.episodes.values():
                    if row["episodeFileId"] == one:
                        row.update(episodeFileId=0, hasFile=False)
            return 200, {}
        if path == "/episodefile":
            return 200, [{"id": one, "size": size} for one, size in self.files.items()]
        if path in ("/movie/editor", "/series/editor"):
            rows, ids = (self.movies, body["movieIds"]) if "movieIds" in body else (self.series, body["seriesIds"])
            for one in ids:
                rows[one]["monitored"] = body["monitored"]
            return 200, []
        if path == "/episode":
            return 200, list(self.episodes.values())
        if path == "/episode/monitor":
            for one in body["episodeIds"]:
                self.episodes[one]["monitored"] = body["monitored"]
            return 200, []
        rows = self.movies if path.startswith("/movie") else self.series
        if not number:
            return 200, [self.shown(row) for row in rows.values()]
        if number not in rows:
            return 404, {"message": "NotFound"}
        if method == "DELETE":
            return 200, rows.pop(number) and {}
        if method == "PUT":
            rows[number] = body
        return 200, self.shown(rows[number])

    def shown(self, row: dict[str, Any]) -> dict[str, Any]:
        if "tvdbId" not in row:
            return row
        have = sum(bool(one["episodeFileId"]) for one in self.episodes.values())
        return {**row, "statistics": {"episodeFileCount": have, "episodeCount": 5, "sizeOnDisk": sum(self.files.values())}}


def reply(status: int, body: Any) -> requests.Response:
    response = requests.Response()
    response.status_code, response._content = status, json.dumps(body).encode()
    setattr(response, "_content_consumed", True)
    return response


class Page:
    def __init__(self, arr: Arr, monkeypatch: pytest.MonkeyPatch) -> None:
        from api import downloadsAPI, requestsAPI

        app = FastAPI()
        app.include_router(downloadsAPI.router)
        app.include_router(requestsAPI.router)
        self.arr, self.client = arr, TestClient(app)
        for module in (downloadsAPI, requestsAPI):
            monkeypatch.setattr(module, "load_config", lambda: CFG)
        monkeypatch.setattr(service, "complete_title", lambda title: base.Title(title.media_type, tmdb=title.tmdb, tvdb=21 if title.media_type == "show" else 0))

    def act(self, op: str, ids: list[int], value: Any = "", server: str = "RADARR:default") -> dict[str, Any]:
        return self.client.post("/api/requests/center/library/act", json={"op": op, "ids": ids, "value": value, "server": server}).json()

    def manage(self, media: str = "show", tmdb: int = 31, **body: Any) -> dict[str, Any]:
        return self.client.post("/api/requests/manage", json={"server": "SONARR:default" if media == "show" else "RADARR:default", "media_type": media, "tmdb": tmdb, **body}).json()

    def row(self, place: tuple[str, str], number: int) -> dict[str, Any] | None:
        found = request_library.search(config_module.CONFIG, [place], "", {}, limit=50)["rows"]
        return next((row for row in found if row["item_id"] == number), None)


@pytest.fixture()
def page(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    library.reset()
    arr = Arr()
    monkeypatch.setattr(base.requests, "request", arr.request)
    library.refresh(CFG, None, view=True)
    for thread in [one for one in threading.enumerate() if one.name == "cw-request-library"]:
        thread.join(10)
    arr.calls.clear()
    yield Page(arr, monkeypatch)
    library.reset()


def test_files_go_and_the_title_stays_without_monitoring(page: Page) -> None:
    assert page.client.post("/api/requests/center/library/size", json={"ids": {"RADARR:default": [1, 2, 3]}}).json() == {"ok": True, "held": 2, "size": 2000}
    out = page.act("delete_files", [1, 2, 3])
    assert (out["ok"], out["done"], out["skipped"], out["size"], out["undo"]) == (True, 2, 1, 2000, [])
    assert [(row["hasFile"], row["monitored"]) for row in page.arr.movies.values()] == [(False, False), (False, False), (False, True), (True, True)]
    row = page.row(FILMS, 1)
    assert row and (row["have"], row["size"], row["monitored"], row["status"]) == (0, 0, 0, "missing")


@pytest.mark.parametrize("value", [{}, {"files": True, "block": True}, "files"])
def test_a_title_goes_with_only_what_was_chosen(page: Page, value: Any) -> None:
    out = page.act("remove", [1, 4], value)
    chosen = str(isinstance(value, dict) and bool(value)).lower()
    assert out["ok"] and out["done"] == 2 and sorted(page.arr.movies) == [2, 3]
    assert [params for method, _path, params, _body in page.arr.calls if method == "DELETE"] == [{"deleteFiles": chosen, "addImportExclusion": chosen}] * 2
    assert page.row(FILMS, 1) is None and page.row(FILMS, 2) is not None
    assert {"movie:11", "movie:14"} <= set(request_autopilot.seen(config_module.CONFIG, "watchlist", autopilot.NOWHERE))


def test_another_title_behind_the_same_number_is_never_deleted(page: Page) -> None:
    page.arr.movies[1]["tmdbId"] = 999
    for op in ("remove", "delete_files"):
        out = page.act(op, [1, 2], {"files": True})
        assert (out["error"], out["done"]) == ("title_changed", 1)
        page.arr.movies[2] = {**page.arr.movies[1], "id": 2, "tmdbId": 12, "movieFileId": 102, "hasFile": True}
        request_titles.put(config_module.CONFIG, FILMS, (2, 12, 0, "available"))
    assert page.arr.movies[1]["hasFile"] and page.arr.movies[1]["monitored"]


def test_a_file_that_cannot_be_deleted_keeps_its_title_as_it_was(page: Page) -> None:
    page.arr.locked.add(101)
    out = page.act("delete_files", [1, 2])
    assert (out["ok"], out["error"], out["message"], out["done"], out["stopped"]) == (False, "server_error", "Unable to delete movie file", 1, False)
    assert page.arr.movies[1]["monitored"] and not page.arr.movies[2]["monitored"]


def test_a_lost_answer_is_checked_before_it_counts_as_failed(page: Page) -> None:
    page.arr.lost |= {"DELETE /movie/1", "DELETE /moviefile/102"}
    assert page.act("remove", [1])["done"] == 1
    assert page.act("delete_files", [2])["done"] == 1 and not page.arr.movies[2]["monitored"]


def test_a_server_that_is_away_stops_at_once(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    def away(*_args: Any, **_kwargs: Any) -> Any:
        page.arr.calls.append(("GET", "", {}, None))
        raise requests.ConnectionError

    monkeypatch.setattr(base.requests, "request", away)
    out = page.act("remove", [1, 2, 4], {"files": True})
    assert (out["error"], out["done"], out["stopped"], len(page.arr.calls)) == ("unreachable", 0, True, 1)


def test_a_season_and_an_episode_take_only_their_own_files(page: Page) -> None:
    assert page.manage(op="delete_files", episodes=[12])["ok"]
    assert sorted(page.arr.files) == [51, 53]
    assert [number for number, row in page.arr.episodes.items() if not row["monitored"]] == [12, 13]
    assert page.arr.series[1]["monitored"] and all(row["monitored"] for row in page.arr.series[1]["seasons"])
    assert page.manage(op="delete_files", seasons=[2])["ok"]
    assert sorted(page.arr.files) == [51]
    assert [row["monitored"] for row in page.arr.series[1]["seasons"]] == [True, False] and not page.arr.episodes[22]["monitored"]
    assert set(request_autopilot.seen(config_module.CONFIG, "deleted", SHOWS)) == {"12", "13", "21"}
    assert page.manage(op="delete_files", seasons=[2])["reason"] == "no_files"
    assert page.manage(op="delete_files", whole=True)["ok"] and not page.arr.files and not page.arr.series[1]["monitored"]


def test_what_could_not_be_deleted_in_a_season_stays_monitored(page: Page) -> None:
    page.arr.locked.add(52)
    out = page.manage(op="delete_files", seasons=[1])
    assert (out["ok"], out["reason"]) == (False, "server_error")
    assert sorted(page.arr.files) == [52, 53]
    assert [number for number, row in page.arr.episodes.items() if not row["monitored"]] == [11]


@pytest.mark.parametrize("body", [{}, {"seasons": []}, {"seasons": ["x"]}, {"episodes": "12"}, {"whole": "yes"}])
def test_an_unclear_choice_never_means_the_whole_show(page: Page, body: dict[str, Any]) -> None:
    assert page.manage(op="delete_files", **body)["error"] == "wrong_action"
    assert page.act("remove", list(range(1, 30)))["error"] == "item_required"
    assert not page.arr.writes()


def test_only_administrators_can_delete(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import downloadsAPI, requestsAPI

    person = {"is_admin": False, "profile_id": "p"}
    monkeypatch.setattr(requestsAPI, "request_user", lambda _request: person)
    monkeypatch.setattr(downloadsAPI, "_is_admin", lambda _request: False)
    bodies: list[dict[str, Any]] = [{"op": "remove"}, {"op": "delete_files", "whole": True}]
    for body in bodies:
        assert page.manage(**body)["error"] == "admin_required"
        assert page.act(body["op"], [1])["error"] == "admin_required"
    assert not page.arr.calls


def test_a_deleted_episode_only_returns_when_it_is_asked_for(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    server = service.list_servers(CFG, "sonarr")[0]
    assert page.manage(op="delete_files", episodes=[12])["ok"]
    monkeypatch.setattr(autopilot, "Viewer", lambda *_args: None)
    monkeypatch.setattr(autopilot, "upcoming_gaps", lambda *_args: ([{"server": server, "item_id": 1, "show": {"type": "show", "tmdb": 31, "title": "S"}, "episodes": [{"id": number, "season": 1, "episode": number, "title": "", "monitored": page.arr.episodes[number]["monitored"]} for number in (12, 22)]}], []))

    def planned() -> list[str]:
        return [step.key for step in autopilot.plan_next(CFG, {"episodes": 2}, 10 ** 9, "").steps]

    assert planned() == ["22"]
    page.arr.episodes[12]["monitored"] = True
    assert planned() == ["12,22"]
