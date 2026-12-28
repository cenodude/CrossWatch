# tests/test_downloads_events.py
# CrossWatch - Downloads in Events and Statistics tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cw_platform.event_archive import correlate, events_db_path, get_conn, list_groups, statistics
from cw_platform.event_archive.retention import apply_retention
from cw_platform.reason_labels import friendly_reason
from services.request_servers import autopilot, events, removal, service
from services.request_servers.base import ADDED, ALREADY_THERE, FAILED, UPDATED, RequestServerError, Result, Search, Title, Wiped
from tests.test_downloads_watchlist import PLEX, TRAKT, World, movie, world

SONARR = service.Server("sonarr", "default", "Sonarr", {"server_url": "http://secret.test", "api_key": "KEY"})
RADARR = service.Server("radarr", "default", "Radarr", {"server_url": "http://secret.test", "api_key": "KEY"})
__all__ = ["world"]


@pytest.fixture(autouse=True)
def _archive(config_base: Any) -> None:
    assert str(events_db_path()).startswith(str(config_base))


def _rows() -> list[dict[str, Any]]:
    conn = get_conn()
    assert conn is not None
    return [{**dict(row), "detail": json.loads(row["detail"] or "{}")} for row in conn.execute("SELECT * FROM events WHERE domain='download' ORDER BY id")]


def _groups() -> list[dict[str, Any]]:
    correlate()
    return list_groups(domain="download", visibility="all")["items"]


def test_a_watchlist_download_says_where_it_came_from(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.rule["accounts"] = {"TRAKT:default": ["movie"], "PLEX:home": ["movie"]}
    world.turn()
    world.put(TRAKT, movie(1))
    world.put(PLEX, movie(1))
    world.turn()
    world.put(PLEX, movie(2))
    world.arr.reply = Result(FAILED, reason="rejected")
    world.turn()
    first, second = _rows()
    assert (first["event_type"], first["operation"], first["source_kind"], first["source_provider"], first["destination_provider"], first["title"]) == ("download_request", "request", "watchlist", "TRAKT", "RADARR", "M1")
    assert first["detail"]["accounts"] == ["Trakt"] and first["detail"]["found_at"] and first["item_key"] == "tmdb:1"
    assert (second["event_type"], second["severity"], second["reason_code"], second["source_instance"]) == ("download_failed", "error", "download_rejected", "home")
    assert [(row["title"], row["status"]) for row in _groups()] == [("M2", "failed"), ("M1", "completed")]


def test_a_server_that_is_down_is_not_an_event(world: World) -> None:
    world.turn()
    world.put(TRAKT, movie(1))
    world.arr.reply = Result(FAILED, reason="unreachable")
    world.turn()
    assert not _rows()


def test_a_request_by_hand_names_the_person_and_no_secret(config_base: Any) -> None:
    user = {"username": "kim", "is_admin": True}
    events.asked({}, user, RADARR, Title("movie", "Dune", 2021, 438631), Result(ADDED))
    events.asked({}, user, RADARR, Title("movie", "Dune", 2021, 438631), Result(ALREADY_THERE, reason="available"))
    events.asked({}, None, RADARR, Title("movie", "Heat", 1995, 949), Result(FAILED, reason="title_not_found", message="http://secret.test KEY"))
    events.asked_parts({}, user, RADARR, Result(UPDATED, asked=[(Title("show", "Severance", 2022, 95396), [(1, 1), (1, 2)])]))
    rows = _rows()
    assert [(row["title"], row["detail"].get("people"), row["detail"].get("count")) for row in rows] == [("Dune", ["kim"], None), ("Heat", None, None), ("Severance", ["kim"], 2)]
    assert "secret" not in str(rows) and "KEY" not in str(rows) and friendly_reason(rows[1]["reason_code"]) == "Download request failed"


def test_one_episode_by_hand_is_named(config_base: Any) -> None:
    events.asked_parts({}, {"username": "kim", "is_admin": True}, RADARR, Result(UPDATED, asked=[(Title("show", "Severance", 2022, 95396), [(2, 3)])]))
    assert [(row["season"], row["episode"]) for row in _rows()] == [(2, 3)]


class History:
    kind = "sonarr"

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.reads = 0

    def grabbed(self, _since: int) -> list[dict[str, Any]]:
        self.reads += 1
        return self.rows

    def search_result(self, _commands: Any, items: Any, _since: str, *, whole: bool = False) -> dict[str, Any]:
        return {"done": True, "broken": False, "found": [{"id": number, "quality": "HD"} for number in items if any(row["item_id" if whole else "id"] == number for row in self.rows)]}

    def grab(self, episode: int, at: int, series: int = 3) -> None:
        self.rows.append({"id": episode, "item_id": series, "at": at, "media": {"type": "show", "tmdb": 95396, "title": "Severance", "year": 2022, "season": 1, "episode": episode}})


@pytest.fixture()
def history(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> History:
    client = History()
    monkeypatch.setattr(service.Server, "client", lambda _self: client)
    monkeypatch.setattr(service, "list_servers", lambda *_args, **_kwargs: [SONARR])
    return client


KIM = {"username": "kim", "is_admin": True}


def _looked(*items: int, whole: bool = False) -> Result:
    return Result(UPDATED, searching=True, looked=True, search=Search((1,), items, "", whole))


def test_a_search_by_hand_counts_only_when_it_found_something(history: History) -> None:
    now = int(time.time())
    events.asked({}, KIM, SONARR, Title("show", "Severance", 2022, 95396), _looked(1, 2, 9))
    events.wait(SONARR, Search((1,), (1, 7), ""), "missing")
    assert not _rows() and events.look_back({}, now + 60) == (0, False) and not history.reads
    for episode in (1, 2, 7, 8):
        history.grab(episode, now + 5)
    assert events.look_back({}, now + events.LOOK_AFTER + 5) == (2, False)
    assert [(row["source_kind"], row["detail"].get("people"), row["detail"].get("count"), row["episode"], row["created_at"]) for row in _rows()] == [("manual", ["kim"], 2, None, now + 5), ("missing", None, 1, 7, now + 5)]
    assert events.look_back({}, now + events.LOOK_AFTER + 5) == (0, False) and history.reads == 1


def test_a_followed_search_is_recorded_at_once_and_only_once(history: History) -> None:
    now = int(time.time())
    events.asked_parts({}, KIM, SONARR, _looked(3, whole=True))
    events.asked_parts({}, KIM, SONARR, _looked(4))
    assert events.followed(SONARR, "1", "3", "", whole=True)["found"] == [] and not history.reads
    history.grab(4, now + 1)
    assert events.followed(SONARR, "1", "3", "", whole=True)["found"] and len(_rows()) == 1
    events.followed(SONARR, "1", "3", "", whole=True)
    assert history.reads == 1 and events.store.seen(events.config_base.CONFIG, events.SEARCHED, ("sonarr", "default")).keys() == {"4|manual|request||kim"}


def test_a_retry_and_a_picked_release_name_the_person(history: History) -> None:
    about = [(Title("show", "Severance", 2022, 95396), [(2, 3)])]
    events.asked_parts({}, KIM, SONARR, Result(UPDATED, searching=True, asked=about, search=Search((1,), (3,), "")), op=events.REPLACE)
    assert not _rows()
    history.grab(3, int(time.time()) + 1)
    events.followed(SONARR, "1", "3", "")
    events.asked_parts({}, KIM, SONARR, Result(UPDATED, asked=about), op=events.REPLACE)
    events.asked_parts({}, KIM, SONARR, Result(UPDATED, asked=about))
    events.asked_parts({}, KIM, SONARR, Result(ALREADY_THERE, asked=about))
    events.asked_parts({}, KIM, SONARR, Result(FAILED, reason="release_gone", asked=about))
    assert [(row["event_type"], row["operation"], row["episode"], row["detail"]["people"]) for row in _rows()] == [
        ("download_replace", "replace", 3, ["kim"]), ("download_request", "request", 3, ["kim"]), ("download_failed", "request", 3, ["kim"]),
    ]


def test_deleting_is_recorded_per_title(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    items = {1: {"id": 1, "tmdbId": 11, "title": "Dune", "year": 2021}, 2: {"id": 2, "tmdbId": 12, "title": "Heat"}, 3: {"id": 3, "tmdbId": 99, "title": "Other"}}

    class Client:
        def item(self, number: int) -> Any:
            return items.get(number)

        def existing(self, _title: Title) -> Any:
            return items[1]

        def remove_item(self, number: int, **_kwargs: Any) -> None:
            if number == 2:
                raise RequestServerError("server_error")

        def size_of(self, _item: Any) -> int:
            return 50

        def delete_files(self, _item: Any, _seasons: Any, _episodes: Any) -> Wiped:
            return Wiped(files=1, size=70)

    monkeypatch.setattr(service.Server, "client", lambda _self: Client())
    monkeypatch.setattr(removal.request_library, "current", lambda *_args: {1: {"tmdb": 11}, 2: {"tmdb": 12}, 3: {"tmdb": 13}})
    out = removal.titles(RADARR, "remove", [1, 2, 3, 4], files=True, person="kim")
    removal.one(RADARR, Title("movie", tmdb=11), "delete_files", person="kim")
    rows = _rows()
    assert out.size == 50 and [(row["title"], row["event_type"], row["detail"].get("size")) for row in rows] == [("Dune", "download_remove", 50), ("Heat", "download_failed", None), ("Dune", "download_remove", 70)]
    assert {row["operation"] for row in rows} == {"remove"} and rows[0]["detail"]["people"] == ["kim"]


def test_a_rule_that_replaces_is_counted_as_replaced(history: History) -> None:
    step = autopilot.Step(SONARR, {"type": "movie", "tmdb": 7, "title": "Dune", "problem": "stalled"}, "K", 0, lambda _client: Result(UPDATED))
    autopilot._finish("stuck", step, Result(UPDATED), 5)
    autopilot._finish("stuck", step, Result(UPDATED, searching=True, search=Search((1,), (4,), "")), 5)
    assert not _rows()
    history.grab(4, int(time.time()) + 1)
    history.rows[0]["media"] = {"type": "movie", "tmdb": 7, "title": "Dune"}
    assert events.look_back({}, int(time.time()) + events.LOOK_AFTER) == (1, False)
    autopilot._finish("next", autopilot.Step(RADARR, {"type": "show", "tmdb": 8, "title": "Severance", "season": 1, "episode": 2, "count": 3}, "9", 0, step.run), Result(UPDATED), 5)
    assert [(row["operation"], row["source_kind"], row["season"], row["detail"].get("problem"), row["detail"].get("count")) for row in _rows()] == [("replace", "stuck", None, "stalled", None), ("request", "next", 1, None, 3)]


def _fill() -> None:
    for number in range(3):
        events.record(events.REQUEST, "watchlist", {"type": "movie", "tmdb": number + 1, "title": f"M{number}"}, RADARR, account=("TRAKT", "default"))
    events.record(events.REQUEST, events.MANUAL, {"type": "movie", "tmdb": 9, "title": "Heat"}, RADARR)
    events.record(events.REQUEST, events.MANUAL, {"type": "movie", "tmdb": 9, "title": "Heat"}, RADARR, ok=False, reason="rejected")
    events.record(events.DELETE, events.MANUAL, {"type": "movie", "tmdb": 9, "title": "Heat"}, RADARR)
    events.record(events.APPROVE, "watchlist", {"title": "A, B", "count": 2})


def test_statistics_count_downloads_apart_from_deletions(config_base: Any) -> None:
    _fill()
    now = int(time.time()) + 1
    found = statistics(since=now - 1000, until=now)
    assert (found["kpis"]["downloads"]["value"], found["kpis"]["activities"]["value"], found["kpis"]["success_rate"]["value"]) == (5, 5, 80.0)
    assert found["downloads"] == {"sources": [{"how": "watchlist", "provider": "TRAKT", "instance": "default", "count": 3}, {"how": "manual", "provider": "", "instance": "", "count": 1}], "deleted": 1}
    assert found["trend"][0]["download"] == 5 and found["failure_reasons"][0]["label"] == "Radarr or Sonarr refused it"


def test_downloads_are_for_administrators(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import eventsAPI

    _fill()
    correlate()
    app = FastAPI()
    app.include_router(eventsAPI.router)
    client = TestClient(app)
    monkeypatch.setattr(eventsAPI, "load_config", lambda: {})
    monkeypatch.setattr(service, "list_servers", lambda _cfg: [])
    monkeypatch.setattr(eventsAPI._time, "time", lambda later=time.time() + 5: later)
    shown = client.get("/api/events/statistics?range=24h").json()["downloads"]
    assert shown["shown"] is True and shown["sources"][0]["label"] == "Trakt"
    feed = client.get("/api/events/feed?limit=20").json()["items"]
    assert [row["kind"] for row in feed] == ["download"] * 4 and {row["title"] for row in feed} == {"M0", "M1", "M2", "Heat"}
    monkeypatch.setattr(eventsAPI, "request_user", lambda _request: {"username": "kid", "is_admin": False, "profile_id": "kid"})
    assert client.get("/api/events/feed?limit=20").json()["items"] == []
    assert client.get("/api/events/statistics?range=24h").json()["downloads"] == {"sources": [], "deleted": 0}
    assert not client.get("/api/events/groups?domain=download&visibility=all").json().get("items")


def test_old_downloads_leave_the_archive(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    _fill()
    correlate()
    apply_retention(now=int(time.time()) + 366 * 86400)
    assert not _rows() and not _groups()


def test_a_broken_archive_does_not_stop_a_download(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(events, "record_events", lambda _rows: (_ for _ in ()).throw(RuntimeError("locked")))
    world.turn()
    world.put(TRAKT, movie(1))
    assert world.turn() == (1, 0)
    assert SimpleNamespace(sent=world.arr.sent).sent == [("radarr", 1)]
