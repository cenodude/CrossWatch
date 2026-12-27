# tests/test_downloads_library.py
# CrossWatch - Library tab of the Downloads page tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cw_platform.local_db import request_library, request_titles
from services.request_servers import catalog, library, marks, service
from services.request_servers.sonarr import Sonarr, aired_episodes
from tests.test_request_servers import ARR, Server

CFG = {
    "radarr": {"server_url": "http://one.test", "api_key": "k", "instances": {"RADARR-P01": {"server_url": "http://two.test", "api_key": "k"}}},
    "sonarr": {"server_url": "http://tv.test", "api_key": "k"},
}
OLD = (datetime.now(timezone.utc) - timedelta(days=500)).isoformat()
NEW = (datetime.now(timezone.utc) - timedelta(days=3)).isoformat()


def _movie(number: int, title: str, **extra: Any) -> dict[str, Any]:
    return {
        "id": number, "title": title, "sortTitle": title.lower(), "year": 2000 + number, "tmdbId": 10 + number, "imdbId": f"tt{number}", "monitored": True, "hasFile": True, "isAvailable": True,
        "sizeOnDisk": number * 1000, "qualityProfileId": 1, "tags": [], "rootFolderPath": "/movies", "added": OLD, **extra,
    }


def _season(number: int, total: int, **extra: Any) -> dict[str, Any]:
    stats = {"episodeFileCount": total, "episodeCount": total, "totalEpisodeCount": total, **extra}
    return {"seasonNumber": number, "monitored": True, "statistics": stats}


MOVIES = [_movie(1, "Amélie"), _movie(2, "Heat", hasFile=False, sizeOnDisk=0, added=NEW), _movie(3, "Dune: Part Three", hasFile=False, isAvailable=False, sizeOnDisk=0), _movie(4, "The Matrix", monitored=False, qualityProfileId=2, tags=[7])]
SHOWS = [
    {"id": 1, "title": "The Wire", "sortTitle": "wire", "year": 2002, "tmdbId": 1438, "tvdbId": 79126, "monitored": True, "ended": True, "status": "ended", "monitorNewItems": "all", "qualityProfileId": 5,
     "tags": [], "rootFolderPath": "/tv", "added": OLD, "statistics": {"episodeFileCount": 3, "episodeCount": 3, "sizeOnDisk": 9000}, "seasons": [_season(0, 4), _season(1, 3)]},
    {"id": 2, "title": "Severance", "sortTitle": "severance", "year": 2022, "tmdbId": 95396, "tvdbId": 371980, "monitored": True, "ended": False, "status": "continuing", "monitorNewItems": "none", "qualityProfileId": 5,
     "tags": [], "rootFolderPath": "/tv", "added": NEW, "statistics": {"episodeFileCount": 1, "episodeCount": 2, "sizeOnDisk": 500}, "seasons": [_season(1, 4, episodeFileCount=1, episodeCount=2, nextAiring="2030-01-01T00:00:00Z")]},
]
SEEN = {
    "synced": [
        {"_type": "movie", "title": "Amélie", "ids": {"tmdb": "11"}, "sort_epoch": 1000},
        {"_type": "episode", "title": "The Wire", "season": 1, "episode": 1, "ids": {"show_ids": {"tmdb": "1438"}}, "sort_epoch": 100},
        {"_type": "episode", "title": "The Wire", "season": 1, "episode": 2, "ids": {"show_ids": {"tmdb": "1438"}}, "sort_epoch": 200},
        {"_type": "episode", "title": "The Wire", "season": 0, "episode": 1, "ids": {"show_ids": {"tmdb": "1438"}}, "sort_epoch": 900},
        {"_type": "episode", "title": "Severance", "season": 1, "episode": 1, "ids": {"show_ids": {"tmdb": "95396"}}, "sort_epoch": 50},
    ],
    "scrobble": [
        {"_type": "episode", "title": "The Wire", "season": 1, "episode": 2, "ids": {"show_ids": {"tmdb": "1438"}}, "sort_epoch": 300},
        {"_type": "episode", "title": "The Wire", "season": 1, "episode": 3, "ids": {"show_ids": {"tmdb": "1438"}}, "sort_epoch": 400},
    ],
    "ratings": [{"_type": "movie", "title": "The Matrix", "ids": {"imdb": "tt4"}, "rating": 9}],
    "watchlist": [{"_type": "movie", "title": "Heat", "ids": {"tmdb": "12"}}],
}


class Page:
    def __init__(self, server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
        from api import downloadsAPI

        app = FastAPI()
        app.include_router(downloadsAPI.router)
        self.client, self.server, self.signal = TestClient(app), server, "one"
        monkeypatch.setattr(downloadsAPI, "load_config", lambda: CFG)
        monkeypatch.setattr(marks, "signal", lambda _cfg, _profile: self.signal)
        monkeypatch.setattr(marks, "_dropped", lambda _cfg, _profile: iter(["show:tvdb:371980"]))
        monkeypatch.setattr(marks.Viewer, "index", lambda _self, source: {"rows": SEEN[source]})
        monkeypatch.setattr(marks.Viewer, "current", lambda _self, _source: True)

    def settle(self) -> None:
        for thread in [one for one in threading.enumerate() if one.name in ("cw-request-library", "cw-request-marks")]:
            thread.join(10)

    def get(self, **query: Any) -> dict[str, Any]:
        return self.client.get("/api/requests/center/library", params=query).json()

    def titles(self, **query: Any) -> list[str]:
        return [row["title"] for row in self.get(wait=True, **query)["items"]]

    def act(self, op: str, ids: list[int], value: Any = "", server: str = "RADARR:default") -> dict[str, Any]:
        return self.client.post("/api/requests/center/library/act", json={"op": op, "ids": ids, "value": value, "server": server}).json()


@pytest.fixture()
def page(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    library.reset()
    server = Server(monkeypatch)
    server.on("GET", "one.test/api/v3/movie", MOVIES)
    server.on("GET", "two.test/api/v3/movie", [_movie(1, "Amélie", sizeOnDisk=70_000)])
    server.on("GET", "/api/v3/series", SHOWS)
    server.on("GET", "/api/v3/rootfolder", [{"path": "/movies"}])
    server.on("GET", "tv.test/api/v3/qualityprofile", [{"id": 5, "name": "HD"}])
    server.on("GET", "/api/v3/qualityprofile", [{"id": 1, "name": "HD"}, {"id": 2, "name": "4K"}])
    server.on("GET", "/api/v3/tag", [{"id": 7, "label": "keep"}])
    server.on("PUT", "/api/v3/movie/editor", [])
    server.on("PUT", "/api/v3/series/editor", [])
    found = Page(server, monkeypatch)
    found.get()
    found.settle()
    yield found
    found.settle()
    library.reset()


def test_every_title_is_listed_with_what_is_known(page: Page) -> None:
    body = page.get(wait=True, limit=3)
    assert (body["total"], body["size"], len(body["items"]), body["reading"], body["personal"]) == (7, 84500, 3, False, True)
    assert [(row["title"], row["server"]) for row in body["items"][:2]] == [("Amélie", "RADARR:RADARR-P01"), ("Amélie", "RADARR:default")]
    assert {row["server"]: row["quality"] for row in body["choices"]}["RADARR:default"] == [{"id": 1, "name": "HD"}, {"id": 2, "name": "4K"}]
    wire = page.get(wait=True, q="wire")["items"][0]
    assert (wire["watched"], wire["last_at"], wire["status"], wire["have"], wire["total"], wire["profile"], wire["ended"], wire["new_seasons"]) == ("yes", 400, "complete", 3, 3, "HD", True, True)
    assert "one.test" not in str(body) and [row["error"] for row in body["servers"]] == ["", "", ""]


@pytest.mark.parametrize(("query", "expected"), [
    ({"q": "AMELIE", "server": "RADARR:default"}, ["Amélie"]),
    ({"q": "matrix the"}, ["The Matrix"]),
    ({"q": "100%"}, []),
    ({"type": "show"}, ["Severance", "The Wire"]),
    ({"monitored": "no"}, ["The Matrix"]),
    ({"status": "missing"}, ["Heat"]),
    ({"status": "soon"}, ["Dune: Part Three"]),
    ({"status": "partly,soon"}, ["Dune: Part Three", "Severance"]),
    ({"watched": "yes", "monitored": "yes", "server": "RADARR:default"}, ["Amélie"]),
    ({"watched": "yes", "type": "show"}, ["The Wire"]),
    ({"watched": "partly"}, ["Severance"]),
    ({"watched": "no", "added": "older"}, ["Dune: Part Three", "The Matrix"]),
    ({"wanted": "yes"}, ["Heat"]),
    ({"rating": "high"}, ["The Matrix"]),
    ({"dropped": "yes"}, ["Severance"]),
    ({"quality": "hd", "type": "show"}, ["Severance", "The Wire"]),
    ({"quality": "4K"}, ["The Matrix"]),
    ({"quality": "gone"}, []),
    ({"tag": "keep"}, ["The Matrix"]),
    ({"tag": "-", "type": "show"}, ["Severance", "The Wire"]),
    ({"folder": "/tv"}, ["Severance", "The Wire"]),
    ({"run": "ended"}, ["The Wire"]),
    ({"seasons": "no"}, ["Severance"]),
    ({"added": "month"}, ["Heat", "Severance"]),
    ({"type": "movie", "server": "RADARR:default", "order": "size", "down": True}, ["The Matrix", "Amélie", "Dune: Part Three", "Heat"]),
    ({"type": "show", "order": "added", "down": True}, ["Severance", "The Wire"]),
    ({"type": "show", "order": "watched", "down": True}, ["The Wire", "Severance"]),
    ({"monitored": "maybe' OR 1=1", "server": "SONARR:gone"}, []),
])
def test_filters_and_orders(page: Page, query: dict[str, Any], expected: list[str]) -> None:
    assert page.titles(**query) == expected
    ids = page.client.get("/api/requests/center/library/ids", params=query).json()["ids"]
    assert sum(map(len, ids.values())) == len(expected)


def test_a_change_is_saved_and_can_be_undone(page: Page) -> None:
    done = page.act("unmonitor", [1, 2, 4, 999])
    assert done["ok"] and done["undo"] == [{"op": "monitor", "value": "", "ids": [1, 2], "server": "RADARR:default"}]
    assert page.server.sent("PUT")[-1]["json"] == {"movieIds": [1, 2, 4], "monitored": False}
    assert page.titles(monitored="no") == ["Amélie", "Heat", "The Matrix"]
    items: list[dict[str, Any]] = [{"type": "movie", "ids": {"tmdb": 12}}]
    library.attach(CFG, None, items)
    assert items[0]["download"] == "not_monitored"
    back = done["undo"][0]
    assert page.act(back["op"], back["ids"], back["value"])["ok"] and page.titles(monitored="no") == ["The Matrix"]


def test_quality_tags_and_new_seasons_go_back_to_what_each_title_had(page: Page) -> None:
    done = page.act("quality", [1, 4], 2)
    assert done["undo"] == [{"op": "quality", "value": 1, "ids": [1], "server": "RADARR:default"}] and page.titles(quality="4K") == ["Amélie", "The Matrix"]
    done = page.act("tag_add", [1, 4], "Keep")
    assert page.server.sent("PUT")[-1]["json"] == {"movieIds": [1, 4], "tags": [7], "applyTags": "add"}
    assert done["undo"] == [{"op": "tag_remove", "value": "Keep", "ids": [1], "server": "RADARR:default"}] and page.titles(tag="keep") == ["Amélie", "The Matrix"]
    assert page.act("tag_remove", [1, 4], "keep")["undo"][0]["ids"] == [1, 4] and page.titles(tag="keep") == []
    done = page.act("new_seasons", [1, 2], "none", "SONARR:default")
    assert page.server.sent("PUT")[-1]["json"] == {"seriesIds": [1, 2], "monitorNewItems": "none"} and done["undo"] == [{"op": "new_seasons", "value": "all", "ids": [1], "server": "SONARR:default"}]
    sent = len(page.server.sent("PUT"))
    assert page.act("new_seasons", [1], "none")["error"] == "wrong_action"
    assert page.act("quality", [1], 99)["error"] == "quality_profile_missing" and len(page.server.sent("PUT")) == sent


def test_a_tag_is_made_where_it_does_not_exist_yet(page: Page) -> None:
    page.server.on("POST", "/api/v3/tag", {"id": 9, "label": "anime"})
    assert page.act("tag_add", [2], "anime")["ok"] and page.titles(tag="anime") == ["Heat"]
    assert "anime" in page.get(wait=True)["choices"][0]["tags"]
    sent = len(page.server.sent("PUT"))
    assert page.act("tag_remove", [1], "unknown") == {"ok": True, "error": "", "message": "", "undo": [], "search": None} and len(page.server.sent("PUT")) == sent


def test_an_unclear_answer_changes_nothing_here_and_reads_again(page: Page) -> None:
    page.server.on("PUT", "/api/v3/movie/editor", requests.Timeout())
    reads = len(page.server.sent("GET", "one.test/api/v3/movie"))
    done = page.act("unmonitor", [1])
    assert (done["ok"], done["error"], done["undo"]) == (False, "timeout", []) and page.titles(monitored="no") == ["The Matrix"]
    page.settle()
    assert len(page.server.sent("GET", "one.test/api/v3/movie")) == reads + 1
    page.get()
    page.settle()
    assert len(page.server.sent("GET", "one.test/api/v3/movie")) == reads + 1


def test_shows_are_searched_whole_and_followed_by_show(page: Page) -> None:
    page.server.on("POST", "/api/v3/command", {"id": 31, "queued": "2027-01-01T10:00:00Z"}, {"id": 32, "queued": "2027-01-01T10:00:01Z"})
    done = page.act("search", [1, 2], server="SONARR:default")
    assert [call["json"] for call in page.server.sent("POST")] == [{"name": "SeriesSearch", "seriesId": 1}, {"name": "SeriesSearch", "seriesId": 2}]
    assert (done["search"]["commands"], done["search"]["items"], done["search"]["whole"]) == ([31, 32], [1, 2], True)
    page.server.on("GET", "/api/v3/command", [{"id": 31, "status": "completed"}])
    page.server.on("GET", "/api/v3/history/since", [{"seriesId": 2, "episodeId": 900, "date": "2027-01-01T10:01:00Z"}, {"seriesId": 8, "episodeId": 1, "date": "2027-01-01T10:01:00Z"}])
    assert [row["id"] for row in Sonarr(ARR).search_result([31, 32], [1, 2], done["search"]["since"], whole=True)["found"]] == [2]
    request_titles.replace(library.config_base.CONFIG, ("sonarr", "default"), "http://tv.test", [request_titles.Entry(number, title="x") for number in range(1, 40)], int(time.time()))
    assert page.act("search", list(range(1, 27)), server="SONARR:default")["error"] == "too_many"


def test_a_change_during_a_read_is_read_again(config_base: Any) -> None:
    place = ("radarr", "default")
    rows = [request_titles.Entry(1, 11, title="A", monitored=1)]
    request_titles.replace(config_base, place, "x", rows, 5, "{}")

    def slow() -> Any:
        request_library.change(config_base, place, [1], "monitored", 0)
        yield rows[0]

    request_titles.replace(config_base, place, "x", slow(), 6)
    assert request_titles.libraries(config_base)[place]["detailed"] == 0 and request_titles.libraries(config_base)[place]["options"] == "{}"


def test_only_label_changes_reach_the_watchlist(config_base: Any) -> None:
    place = ("radarr", "default")
    row = request_titles.Entry(1, 11, state="available", title="A", size=5)
    request_titles.replace(config_base, place, "x", [row], 5)
    before = request_titles.libraries(config_base)[place]["changed"]
    request_titles.replace(config_base, place, "x", [row._replace(size=9)], 6)
    assert request_titles.libraries(config_base)[place]["changed"] == before
    request_titles.put(config_base, place, (1, 11, 0, "available"), False)
    assert request_library.current(config_base, place, [1])[1]["monitored"] == 0 and request_titles.libraries(config_base)[place]["changed"] == before
    request_titles.put(config_base, place, (2, 12, 0, "requested"))
    known = request_titles.libraries(config_base)[place]
    assert (known["changed"], known["detailed"]) == (before + 1, 0)
    assert request_library.search(config_base, [place], "", {})["total"] == 1


def test_personal_filters_wait_until_the_history_was_read(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(marks, "ready", lambda _profile: False)
    assert page.titles(watched="no") == [] and page.titles(order="rating") == [] and len(page.titles()) == 7
    assert page.client.get("/api/requests/center/library/ids", params={"watched": "no"}).json()["ids"] == {}


def test_history_is_read_again_only_after_a_change(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[str] = []
    save = request_library.save_marks
    monkeypatch.setattr(request_library, "save_marks", lambda base, profile, signal, rows: (built.append(signal), save(base, profile, signal, rows)))
    page.get()
    page.settle()
    assert built == []
    page.signal = "two"
    page.get()
    page.settle()
    page.get()
    page.settle()
    assert built == ["two"]


def test_a_history_that_is_still_being_built_is_read_again(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    answers = iter([False] * 4 + [True] * 4)
    monkeypatch.setattr(marks, "SETTLE", (0, 0.05))
    monkeypatch.setattr(marks.Viewer, "current", lambda _self, _source: next(answers))
    page.signal = "three"
    page.get()
    page.settle()
    assert request_library.marked(library.config_base.CONFIG, "") == "three" and not page.get(wait=True)["reading"]


def test_aired_counts_stay_careful() -> None:
    running = {"status": "continuing", "seasons": [_season(1, 10, episodeCount=0), {**_season(2, 8, episodeCount=0), "monitored": False}]}
    assert aired_episodes(running) == 18
    assert aired_episodes({**running, "seasons": [_season(1, 10), _season(2, 8, episodeCount=3)]}) == 13
    assert aired_episodes({**running, "ended": True, "seasons": [_season(0, 5), _season(1, 10, episodeCount=2)]}) == 10


def test_filters_can_be_saved(page: Page) -> None:
    def post(**body: Any) -> dict[str, Any]:
        return page.client.post("/api/requests/center/library/filters", json=body).json()

    assert post(name=" Old ", query="watched=yes")["filters"] == [{"id": 1, "name": "Old", "query": "watched=yes"}]
    assert post(name="old", query="watched=no")["filters"] == [{"id": 1, "name": "Old", "query": "watched=no"}]
    assert post(name="", query="x")["error"] == "item_required" and page.get(wait=True)["filters"][0]["query"] == "watched=no"
    assert post(remove=1)["filters"] == []


def test_the_library_is_for_administrators(page: Page, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "is_admin", lambda _user: False)
    for path in ("library", "library/ids"):
        assert page.client.get(f"/api/requests/center/{path}").status_code == 403
    for path in ("library/act", "library/filters"):
        assert page.client.post(f"/api/requests/center/{path}", json={"op": "monitor", "ids": [1], "server": "RADARR:default"}).status_code == 403
    assert not page.server.sent("PUT")


def test_a_wrong_request_is_refused(page: Page) -> None:
    assert page.act("delete", [1])["error"] == "wrong_action"
    assert page.act("monitor", [])["error"] == page.act("monitor", list(range(1, 102)))["error"] == "item_required"
    assert page.act("monitor", [1], server="RADARR:gone")["error"] == "not_configured"
    assert page.act("monitor", [555])["error"] == "not_on_server"
    assert catalog.MAX_SEARCH["show"] < catalog.MAX_SEARCH["movie"]
