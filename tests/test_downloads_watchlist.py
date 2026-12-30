# tests/test_downloads_watchlist.py
# CrossWatch - Watchlist download rule tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cw_platform import config_base as config_module
from cw_platform.local_db import request_titles
from cw_platform.local_db import request_watchlist as store
from cw_platform.local_db.state import save_pair_blocks
from cw_platform.pair_scope import pair_feature_scope
from services.request_servers import asks, attempts, autopilot, library, service, watchlist
from services.request_servers.base import ADDED, FAILED, RequestServerError, Result, Title

NOW = 1_800_000_000
TRAKT, PLEX, SIMKL = ("TRAKT", "default"), ("PLEX", "home"), ("SIMKL", "default")
BOTH = ["movie", "show"]
RADARR, SONARR = ("radarr", "default"), ("sonarr", "default")
REAL_LIBRARY = library.Library


def movie(number: int, **extra: Any) -> dict[str, Any]:
    return {"type": "movie", "title": f"M{number}", "year": 2020, "ids": {"tmdb": str(number)}, **extra}


def show(number: int, **extra: Any) -> dict[str, Any]:
    return {"type": "show", "title": f"S{number}", "year": 2020, "ids": {"tmdb": str(number), "tvdb": str(number + 5000)}, **extra}


class Arr:
    def __init__(self) -> None:
        self.sent: list[tuple[str, int]] = []
        self.reply: Any = Result(ADDED, item_id=1)
        self.excluded: Any = set()
        self.items: Any = {}
        self.looked: list[int] = []

    def item(self, item_id: int) -> dict[str, Any] | None:
        self.looked.append(item_id)
        found = self.items if isinstance(self.items, RequestServerError) else self.items.get(item_id)
        if isinstance(found, RequestServerError):
            raise found
        return found


class World:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.arr = Arr()
        self.lists: dict[tuple[str, str], dict[str, Any]] = {TRAKT: {}, PLEX: {}, SIMKL: {}}
        self.pairs = [self.pair("one", TRAKT, PLEX)]
        self.cfg: dict[str, Any] = {
            "pairs": self.pairs, "trakt": {}, "plex": {"instances": {"home": {"label": "Home"}}}, "simkl": {},
            "downloads": {"watchlist": {"enabled": True, "ask_over": 10, "accounts": {"TRAKT:default": BOTH}}},
        }
        self.runs: dict[str, dict[str, Any]] = {}
        self.at = 100
        self.now = NOW
        self.there: set[int] = set()
        self.unread: set[str] = set()
        self.watched: set[int] = set()
        self.notes: dict[int, str] = {}
        self.current = True
        self.lines: list[tuple[str, str]] = []
        self.asked: list[tuple[str, int]] = []
        world = self

        class Known:
            def __init__(self, *_args: Any) -> None:
                self.unread = {kind: [RADARR if kind == "movie" else SONARR] for kind in world.unread}

            def missing(self, item: dict[str, Any]) -> bool:
                return item["type"] not in world.unread and item["ids"]["tmdb"] not in world.there

            def holders(self, _item: dict[str, Any]) -> dict[tuple[str, str], int]:
                return {RADARR: world.now + 1}

        class Viewer:
            def __init__(self, _cfg: Any, profile: str) -> None:
                self.profile = profile

            def current(self, _source: str) -> bool:
                return world.current

            def index(self, _source: str) -> dict[str, Any]:
                return {}

            def watched(self, media: dict[str, Any]) -> bool:
                return media["tmdb"] in world.watched

            def seen(self, _tmdb: int) -> set[tuple[int, int]]:
                return set()

            def statuses(self, media: list[dict[str, Any]]) -> list[str]:
                return [world.notes.get(row["tmdb"], "") for row in media]

            def dropped(self, _shows: Any) -> Any:
                return lambda _show: False

        def send(_cfg: Any, _user: Any, kind: str, _instance: str, title: Title, _choices: Any = None) -> Result:
            world.arr.sent.append((kind, title.tmdb or title.tvdb))
            return world.arr.reply

        def excluded() -> set[int]:
            if isinstance(world.arr.excluded, RequestServerError):
                raise world.arr.excluded
            return world.arr.excluded

        ready = {"root_folder": "/m", "quality_profile_id": 1}
        self.servers = [service.Server("radarr", "default", "Radarr", dict(ready)), service.Server("sonarr", "default", "Sonarr", dict(ready))]
        monkeypatch.setattr(service.Server, "client", lambda _self: SimpleNamespace(excluded=excluded, item=world.arr.item))
        monkeypatch.setattr(service, "servers_for", lambda _cfg, _user, kind: [row for row in world.servers if row.kind in service.MEDIA_KINDS[kind]])
        monkeypatch.setattr(service, "list_servers", lambda *_args: world.servers)
        monkeypatch.setattr(service, "request_title", send)
        monkeypatch.setattr(service, "complete_title", lambda title: title)
        monkeypatch.setattr(library, "Library", Known)
        monkeypatch.setattr(library, "remember_result", lambda *_args: None)
        monkeypatch.setattr(watchlist, "Viewer", Viewer)
        monkeypatch.setattr(watchlist, "_follows", lambda _name: True)
        monkeypatch.setattr(watchlist, "_runs", lambda ids: {pair: world.runs[pair] for pair in ids if pair in world.runs})
        monkeypatch.setattr(asks, "record", lambda _cfg, owner, _server, title, _result, **_kwargs: world.asked.append((owner, title.tmdb)))
        monkeypatch.setattr(autopilot.time, "time", lambda: float(world.now))
        self.reads: list[set[tuple[str, str]]] = []
        self.broken: set[tuple[str, str]] = set()
        monkeypatch.setattr(library, "refresh", lambda _cfg, _user, *, force=False, only=None: world.reads.append(set(only or ())))
        monkeypatch.setattr(library, "failing", lambda _cfg: world.broken)
        for module in (attempts, autopilot, watchlist):
            monkeypatch.setattr(module, "log", lambda text, level="INFO", module="": world.lines.append((level, text)))

    @staticmethod
    def pair(name: str, source: tuple[str, str], target: tuple[str, str], **extra: Any) -> dict[str, Any]:
        return {"id": name, "enabled": True, "source": source[0], "source_instance": source[1], "target": target[0], "target_instance": target[1],
                "mode": "one-way", "features": {"watchlist": {"enable": True}}, **extra}

    def sync(self, status: str = "ok", done: tuple[str, ...] = ()) -> None:
        self.at += 100
        for index, pair in enumerate((pair for pair in self.pairs if pair["enabled"]), 1):
            self.runs[pair["id"]] = {"status": status, "finished_at": self.at, "done": done}
            if status != "ok" and "watchlist" not in done:
                continue
            scope = pair_feature_scope(self.cfg, pair, "watchlist", index)
            ends = [(pair["source"], pair["source_instance"]), (pair["target"], pair["target_instance"])]
            save_pair_blocks(config_module.CONFIG, scope, {(*end, "watchlist"): {"baseline": {"items": dict(self.lists[end])}} for end in ends})

    def put(self, end: tuple[str, str], *items: dict[str, Any]) -> None:
        for item in items:
            name, value = next(iter(item["ids"].items()))
            self.lists[end][f"{name}:{value}"] = item

    def drop(self, end: tuple[str, str], *keys: str) -> None:
        for key in keys:
            self.lists[end].pop(key)

    def saved(self, *numbers: int, at: int = NOW - 3600) -> None:
        rows = [request_titles.Entry(number + 700, number, 0, "available") for number in numbers]
        request_titles.replace(config_module.CONFIG, RADARR, library.address_of(self.servers[0]), rows, at)

    def said(self, level: str = "") -> list[str]:
        return [text for at, text in self.lines if not level or at == level]

    def run(self) -> tuple[int, int]:
        return autopilot.run_rule(self.cfg, "watchlist")

    def turn(self) -> tuple[int, int]:
        self.sync()
        return self.run()

    @property
    def rule(self) -> dict[str, Any]:
        return self.cfg["downloads"]["watchlist"]

    def why(self) -> dict[str, str]:
        shown = watchlist.preview(self.cfg, autopilot.settings(self.cfg)["watchlist"])
        return {row["media"]["title"]: row["reason"] for name in ("skipped", "held") for row in shown[name]}


@pytest.fixture()
def world(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> World:
    autopilot.reset()
    return World(monkeypatch)


def test_nothing_happens_until_an_account_is_chosen(world: World) -> None:
    world.rule["accounts"] = {}
    world.put(TRAKT, movie(1))
    world.turn()
    world.put(TRAKT, movie(2))
    assert world.turn() == (0, 0) and not world.arr.sent


def test_titles_that_were_already_there_are_left_alone(world: World) -> None:
    world.put(TRAKT, movie(1), show(2))
    assert world.turn() == (0, 0)
    world.put(TRAKT, movie(3), show(4))
    assert world.turn() == (2, 0)
    assert sorted(world.arr.sent) == [("radarr", 3), ("sonarr", 4)]
    assert world.turn() == (0, 0) and world.asked == [("admin", 3), ("admin", 4)]


def test_only_the_chosen_kind_and_account_count(world: World) -> None:
    world.rule["accounts"] = {"TRAKT:default": ["show"]}
    world.turn()
    world.put(TRAKT, movie(1), show(2))
    world.put(PLEX, movie(9))
    world.turn()
    assert world.arr.sent == [("sonarr", 2)]
    world.rule["accounts"] = {"TRAKT:default": BOTH}
    world.put(TRAKT, movie(3))
    world.turn()
    assert world.arr.sent == [("sonarr", 2), ("radarr", 3)]


def test_a_kind_that_was_off_on_one_account_does_not_hide_the_title_on_another(world: World) -> None:
    world.rule["accounts"] = {"TRAKT:default": ["show"], "PLEX:home": ["movie"]}
    world.turn()
    world.put(TRAKT, movie(1))
    world.put(PLEX, movie(1))
    world.turn()
    assert world.arr.sent == [("radarr", 1)]


def test_a_title_that_the_sync_copies_is_not_new(world: World) -> None:
    world.rule["accounts"] = {"TRAKT:default": BOTH, "PLEX:home": BOTH}
    world.put(TRAKT, movie(1))
    world.turn()
    world.put(PLEX, movie(1))
    world.turn()
    assert not world.arr.sent
    world.put(TRAKT, movie(2))
    world.put(PLEX, movie(2))
    world.turn()
    assert world.arr.sent == [("radarr", 2)]


def test_a_failed_or_empty_read_never_brings_titles_back(world: World) -> None:
    world.put(TRAKT, movie(1), movie(2))
    world.turn()
    world.sync("failed")
    world.run()
    kept = dict(world.lists[TRAKT])
    world.lists[TRAKT].clear()
    for _ in range(3):
        world.turn()
    world.lists[TRAKT].update(kept)
    world.turn()
    assert not world.arr.sent


def test_one_sync_without_a_title_is_not_enough_to_call_it_gone(world: World) -> None:
    world.put(TRAKT, movie(1), movie(2))
    world.turn()
    world.turn()
    world.drop(TRAKT, "tmdb:2")
    world.turn()
    world.put(TRAKT, movie(2))
    world.turn()
    assert not world.arr.sent
    world.drop(TRAKT, "tmdb:2")
    world.turn()
    world.sync("failed")
    world.run()
    world.turn()
    world.put(TRAKT, movie(2))
    world.turn()
    assert world.arr.sent == [("radarr", 2)]


def test_a_deleted_download_stays_away_while_it_is_still_on_the_watchlist(world: World) -> None:
    world.turn()
    world.put(TRAKT, movie(1))
    world.turn()
    world.there.clear()
    world.turn()
    assert world.arr.sent == [("radarr", 1)]


def test_a_pair_that_comes_back_starts_again(world: World) -> None:
    world.turn()
    world.pairs[0]["enabled"] = False
    world.run()
    assert not store.started(config_module.CONFIG)
    world.pairs[0]["enabled"] = True
    world.put(TRAKT, movie(1))
    world.turn()
    world.put(TRAKT, movie(2))
    world.turn()
    assert world.arr.sent == [("radarr", 2)]


def test_changed_pair_settings_do_not_lose_what_is_known(world: World) -> None:
    world.put(TRAKT, movie(1))
    world.turn()
    world.pairs[0]["features"]["watchlist"]["remove"] = True
    world.run()
    world.put(TRAKT, movie(2))
    world.turn()
    assert world.arr.sent == [("radarr", 2)]


def test_a_title_that_changes_its_key_is_not_new(world: World) -> None:
    world.put(TRAKT, movie(1, ids={"imdb": "tt1", "tmdb": "1"}))
    world.turn()
    world.drop(TRAKT, "imdb:tt1")
    world.put(TRAKT, movie(1))
    for _ in range(3):
        world.turn()
    assert not world.arr.sent


def test_the_reasons_for_leaving_a_title_out(world: World) -> None:
    world.turn()
    world.there, world.watched, world.notes, world.arr.excluded = {1}, {2}, {3: "dropped", 4: "completed"}, {5}
    world.put(TRAKT, movie(1), movie(2), show(3), show(4), movie(5), movie(6, ids={"trakt": "6"}), movie(7))
    world.turn()
    assert world.arr.sent == [("radarr", 7)]
    assert world.why() == {"M1": "there", "M2": "watched", "S3": "dropped", "S4": "watched", "M5": "excluded", "M6": "no_match"}


@pytest.mark.parametrize("trouble", ["library", "exclusions", "history"])
def test_a_title_waits_when_something_could_not_be_read(world: World, trouble: str) -> None:
    world.turn()
    world.put(TRAKT, movie(1))
    if trouble == "library":
        world.unread = {"movie"}
    elif trouble == "exclusions":
        world.arr.excluded = RequestServerError("unreachable")
    else:
        world.current = False
    done, again = world.turn()
    assert (done, bool(again), world.arr.sent) == (0, True, [])
    assert world.why()["M1"] == ("settling" if trouble == "history" else "unread")
    world.unread, world.arr.excluded, world.current = set(), set(), True
    assert world.run() == (1, 0)


def test_a_server_that_drops_out_halfway_is_tried_again_and_a_refusal_is_not(world: World) -> None:
    world.turn()
    world.put(TRAKT, movie(1), movie(2))
    world.arr.reply = Result(FAILED, reason="unreachable")
    assert world.turn() == (0, watchlist.LATER)
    assert len(world.arr.sent) == 1 and not autopilot.journal(10, [])
    world.arr.reply = Result(FAILED, reason="rejected")
    assert world.run() == (0, 0)
    assert world.run() == (0, 0) and len(world.arr.sent) == 3
    assert set(world.why().values()) == {"rejected"}


def test_a_big_batch_asks_first(world: World) -> None:
    world.rule["ask_over"] = 3
    world.turn()
    world.put(TRAKT, *(movie(number) for number in range(1, 5)))
    assert world.turn() == (0, 0)
    options = autopilot.settings(world.cfg)["watchlist"]
    held = watchlist.waiting(world.cfg, options)
    assert [row["media"]["title"] for row in held] == ["M1", "M2", "M3", "M4"] and watchlist.overview(world.cfg, options)["wait"] == 4
    world.put(TRAKT, movie(9))
    world.turn()
    assert world.arr.sent == [("radarr", 9)]
    media = watchlist.answer(world.cfg, options, True, held[1]["account"], held[1]["item"])
    assert media is not None and (media["title"], media["count"]) == ("M2", 1)
    assert watchlist.answer(world.cfg, options, True, held[1]["account"], held[1]["item"]) is None
    world.drop(TRAKT, "tmdb:3")
    world.turn()
    assert watchlist.answer(world.cfg, options, False) == {"title": "M1, M4", "count": 2}
    world.turn()
    assert world.arr.sent == [("radarr", 9), ("radarr", 2)] and world.why() == {"M1": "refused", "M4": "refused"}


def test_a_big_batch_on_one_account_does_not_hold_up_another(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(watchlist, "user_profile_for_instance", lambda _cfg, provider, _instance: {"id": provider.lower()})
    world.rule.update(ask_over=3, accounts={"TRAKT:default": BOTH, "PLEX:home": BOTH})
    world.turn()
    world.put(TRAKT, *(movie(number) for number in range(1, 6)))
    world.put(PLEX, movie(20), movie(21))
    world.turn()
    assert sorted(world.arr.sent) == [("radarr", 20), ("radarr", 21)]
    assert store.counts(config_module.CONFIG) == {store.GO: 0, store.WAIT: 5}


def test_a_show_waits_when_its_tvdb_id_cannot_be_read(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    answer: list[Any] = [requests.ConnectionError("down")]

    class Tmdb:
        def get_response(self, url: str, **_options: Any) -> Any:
            assert url.endswith("/tv/1/external_ids")
            if isinstance(answer[0], Exception):
                raise answer[0]
            return SimpleNamespace(data=answer[0])

    world.cfg["tmdb"] = {"api_key": "x"}
    monkeypatch.setattr(watchlist._Judge, "_provider", lambda _self: Tmdb())
    world.turn()
    world.put(TRAKT, {"type": "show", "title": "S1", "year": 2020, "ids": {"tmdb": "1"}})
    assert world.turn() == (0, watchlist.LATER) and not world.arr.sent
    answer[0] = {"tvdb_id": 77}
    assert world.run() == (1, 0) and world.arr.sent == [("sonarr", 1)]


def test_tmdb_is_asked_once_when_it_is_down(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[str] = []

    class Down:
        def get_response(self, url: str, **_options: Any) -> Any:
            asked.append(url)
            raise requests.ConnectionError("down")

        def find_imdb(self, number: str, _kind: str) -> dict[str, str]:
            asked.append(number)
            raise requests.ConnectionError("down")

    world.cfg["tmdb"] = {"api_key": "x"}
    monkeypatch.setattr(watchlist._Judge, "_provider", lambda _self: Down())
    world.turn()
    world.put(TRAKT, *({"type": "show", "title": f"S{number}", "ids": {"tmdb": str(number)}} for number in range(1, 9)))
    assert world.turn() == (0, watchlist.LATER) and len(asked) == 1 and not world.arr.sent
    world.put(TRAKT, *({"type": "movie", "title": f"I{number}", "ids": {"imdb": f"tt{number}"}} for number in range(1, 5)), movie(50))
    assert world.turn() == (1, watchlist.LATER) and len(asked) == 2 and world.arr.sent == [("radarr", 50)]


def test_a_show_tmdb_does_not_know_is_not_kept_waiting(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    class Gone:
        def lookup(self, _kind: str, _number: int) -> Any:
            response = requests.Response()
            response.status_code = 404
            raise requests.HTTPError("404", response=response)

    world.cfg["tmdb"] = {"api_key": "x"}
    monkeypatch.setattr(watchlist._Judge, "_provider", lambda _self: Gone())
    monkeypatch.setattr(watchlist.Viewer, "seen", lambda _self, _tmdb: {(1, 1)})
    world.turn()
    world.put(TRAKT, show(1))
    assert world.turn() == (1, 0) and world.arr.sent == [("sonarr", 1)]


def test_the_daily_limit_is_shared(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(autopilot.PER_DAY, "watchlist", 4)
    world.rule["accounts"] = {"TRAKT:default": BOTH, "PLEX:home": BOTH}
    world.turn()
    world.put(TRAKT, *(movie(number) for number in range(10, 16)))
    world.put(PLEX, movie(1), movie(2))
    assert world.turn() == (4, watchlist.LATER)
    assert {number for _kind, number in world.arr.sent} >= {1, 2}
    assert world.run() == (0, watchlist.LATER)
    world.now += autopilot.DAY + 1
    assert world.run() == (4, 0)


def test_two_people_share_one_download(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.rule["accounts"] = {"TRAKT:default": BOTH, "PLEX:home": BOTH}
    monkeypatch.setattr(watchlist, "user_profile_for_instance", lambda _cfg, provider, _instance: {"id": provider.lower()})
    world.put(PLEX, movie(5))
    world.turn()
    world.put(TRAKT, movie(1), movie(5))
    world.put(PLEX, movie(1))
    world.turn()
    assert sorted(world.arr.sent) == [("radarr", 1), ("radarr", 5)]
    assert sorted(world.asked) == [("p:plex", 1), ("p:trakt", 1), ("p:trakt", 5)]


def test_a_person_only_gets_their_own_servers(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(watchlist, "user_profile_for_instance", lambda *_args: {"id": "kid"})
    monkeypatch.setattr(watchlist, "profile_instances_map", lambda *_args, **_kwargs: {"SONARR": ["default"]})
    world.turn()
    world.put(TRAKT, movie(1), show(2))
    world.turn()
    assert world.arr.sent == [("sonarr", 2)] and world.why() == {"M1": "no_server"}


def test_a_title_without_a_tmdb_id_is_looked_up_first(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    answers: dict[str, Any] = {"tt1": requests.ConnectionError(), "tt2": {}}

    class Tmdb:
        def find_imdb(self, number: str, _kind: str) -> dict[str, str]:
            if isinstance(answers[number], Exception):
                raise answers[number]
            return answers[number]

    monkeypatch.setattr(watchlist._Judge, "_provider", lambda _self: Tmdb())
    world.cfg["tmdb"] = {"api_key": "x"}
    world.turn()
    world.put(TRAKT, movie(1, ids={"imdb": "tt1"}), movie(2, ids={"imdb": "tt2"}))
    assert world.turn() == (0, watchlist.LATER)
    assert world.why() == {"M1": "unread", "M2": "unread"}
    answers["tt1"] = {"tmdb": "77"}
    assert world.run() == (1, 0) and world.arr.sent == [("radarr", 77)] and world.why() == {"M2": "no_match"}


def test_jellyfin_and_emby_are_not_offered(world: World) -> None:
    world.cfg["pairs"] = world.pairs = [world.pair("one", TRAKT, ("JELLYFIN", "default")), world.pair("two", ("EMBY", "default"), SIMKL, features={"history": {"enable": True}})]
    assert [account.id for account in watchlist.accounts(world.cfg)] == ["TRAKT:default"]


def test_saving_takes_the_starting_point_at_once(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "update_config", lambda apply: (apply(world.cfg), (world.cfg, None))[1])
    autopilot.save({"watchlist": {"accounts": {}}})
    world.put(TRAKT, movie(1))
    world.sync()
    autopilot.save({"watchlist": {"accounts": {"trakt:": ["movie", "x"], "PLEX:home": []}}})
    assert world.rule["accounts"] == {"TRAKT:default": ["movie"]}
    world.put(TRAKT, movie(2))
    world.turn()
    assert world.arr.sent == [("radarr", 2)]
    autopilot.save({"watchlist": {"enabled": False}})
    assert not store.started(config_module.CONFIG) and not store.listed(config_module.CONFIG, store.DONE, 5)


def test_a_kind_that_is_turned_off_leaves_the_queue(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(autopilot.PER_DAY, "watchlist", 1)
    world.rule["ask_over"] = 3
    world.turn()
    world.put(TRAKT, movie(1), movie(2), show(3))
    world.turn()
    world.put(TRAKT, *(movie(number) for number in range(10, 14)), show(20))
    world.turn()
    options = autopilot.settings(world.cfg)["watchlist"]
    assert store.counts(config_module.CONFIG) == {store.GO: 2, store.WAIT: 5}
    world.rule["accounts"] = {"TRAKT:default": ["show"]}
    world.turn()
    assert store.counts(config_module.CONFIG) == {store.GO: 1, store.WAIT: 1}
    assert [row["media"]["title"] for row in watchlist.waiting(world.cfg, options)] == ["S20"]
    world.rule["accounts"] = {"TRAKT:default": BOTH}
    world.now += autopilot.DAY + 1
    world.turn()
    assert world.arr.sent == [("radarr", 1), ("sonarr", 3)]


def test_a_change_during_a_run_is_saved_at_once_and_stops_it(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "update_config", lambda apply: (apply(world.cfg), (world.cfg, None))[1])
    world.turn()
    world.put(TRAKT, movie(1), movie(2), movie(3))
    world.sync()
    saves: list[threading.Thread] = []

    def send(_cfg: Any, _user: Any, kind: str, _instance: str, title: Title, _choices: Any = None) -> Result:
        world.arr.sent.append((kind, title.tmdb))
        if not saves:
            saves.append(threading.Thread(target=autopilot.save, args=({"watchlist": {"enabled": False}},), daemon=True))
            saves[0].start()
            saves[0].join(5)
            assert not saves[0].is_alive()
        return Result(ADDED, item_id=1)

    monkeypatch.setattr(service, "request_title", send)
    world.run()
    assert len(world.arr.sent) == 1
    world.put(TRAKT, movie(4))
    world.sync()
    autopilot.save({"watchlist": {"enabled": True}})
    world.turn()
    assert len(world.arr.sent) == 1


def test_a_new_sync_is_the_signal(world: World) -> None:
    world.sync()
    before = watchlist.signal(world.cfg, autopilot.settings(world.cfg)["watchlist"])
    assert before == watchlist.signal(world.cfg, autopilot.settings(world.cfg)["watchlist"])
    world.sync()
    assert before != watchlist.signal(world.cfg, autopilot.settings(world.cfg)["watchlist"])


def test_only_an_administrator_answers_a_waiting_batch(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    from api import downloadsAPI

    app = FastAPI()
    app.include_router(downloadsAPI.router)
    client = TestClient(app)
    monkeypatch.setattr(downloadsAPI, "load_config", lambda: world.cfg)
    monkeypatch.setattr(autopilot, "start", lambda *_args, **_kwargs: True)
    world.rule["ask_over"] = 1
    world.turn()
    world.put(TRAKT, movie(1), movie(2))
    world.turn()
    body = client.get("/api/requests/center/autopilot").json()["watchlist"]
    assert [row["id"] for row in body["accounts"]] == ["TRAKT:default", "PLEX:home"] and (body["wait"], len(body["waiting"])) == (2, 2)
    assert client.post("/api/requests/center/autopilot/waiting", json={"op": "download"}).json()["watchlist"]["go"] == 2
    assert client.post("/api/requests/center/autopilot/waiting", json={"op": "nope"}).status_code == 400
    monkeypatch.setattr(service, "is_admin", lambda _user: False)
    assert client.post("/api/requests/center/autopilot/waiting", json={"op": "skip"}).status_code == 403


@pytest.fixture()
def shelf(world: World, monkeypatch: pytest.MonkeyPatch) -> World:
    monkeypatch.setattr(library, "Library", REAL_LIBRARY)
    world.turn()
    return world


def test_a_title_that_left_the_server_is_sent_although_the_saved_list_still_has_it(shelf: World) -> None:
    shelf.saved(1, 2)
    shelf.arr.items = {702: {"id": 702, "tmdbId": 2}}
    shelf.put(TRAKT, movie(1), movie(2))
    assert shelf.turn() == (1, 0)
    assert shelf.arr.sent == [("radarr", 1)] and shelf.why() == {"M2": "there"}


def test_a_number_that_now_belongs_to_another_title_does_not_count(shelf: World) -> None:
    shelf.saved(1)
    shelf.arr.items = {701: {"id": 701, "tmdbId": 99}}
    shelf.put(TRAKT, movie(1))
    assert shelf.turn() == (1, 0)


@pytest.mark.parametrize("later", [0, 5])
def test_a_list_that_is_read_after_the_title_came_needs_no_look(shelf: World, later: int) -> None:
    shelf.saved(1, at=NOW + later)
    shelf.put(TRAKT, movie(1))
    shelf.turn()
    assert not shelf.arr.sent and not shelf.arr.looked and shelf.why() == {"M1": "there"}


def test_a_title_waits_when_the_server_cannot_say_if_it_still_has_it(shelf: World) -> None:
    shelf.saved(1, 2)
    shelf.arr.items = RequestServerError("timeout")
    shelf.put(TRAKT, movie(1), movie(2))
    assert shelf.turn() == (0, watchlist.LATER)
    assert len(shelf.arr.looked) == 1 and shelf.why() == {"M1": "unread", "M2": "unread"}
    shelf.arr.items = {}
    assert shelf.run() == (2, 0)


def test_many_titles_are_settled_with_one_read_of_the_server(shelf: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(watchlist, "LOOKUPS", 2)
    shelf.saved(*range(1, 21))
    shelf.arr.items = {number + 700: {"id": number + 700, "tmdbId": number} for number in range(1, 21)}
    shelf.put(TRAKT, *(movie(number) for number in range(1, 21)))
    assert shelf.turn() == (0, watchlist.SOON)
    assert len(shelf.arr.looked) == 2 and shelf.reads == [{RADARR}]
    shelf.saved(*range(1, 20), at=NOW + 5)
    assert shelf.run() == (1, 0)
    assert len(shelf.arr.looked) == 2 and shelf.reads == [{RADARR}] and shelf.arr.sent == [("radarr", 20)]


def test_one_title_that_cannot_be_looked_up_does_not_hold_up_the_rest(shelf: World) -> None:
    shelf.saved(1, 2, 3)
    shelf.arr.items = {701: RequestServerError("server_error"), 702: {"id": 702, "tmdbId": 2}}
    shelf.put(TRAKT, movie(1), movie(2), movie(3))
    assert shelf.turn() == (1, watchlist.SOON)
    assert shelf.arr.sent == [("radarr", 3)] and shelf.reads == [{RADARR}] and shelf.why() == {"M1": "unread", "M2": "there"}
    shelf.saved(1, 2, 3, at=NOW + 5)
    assert shelf.run() == (0, 0) and shelf.why() == {"M1": "there", "M2": "there"}


def test_a_server_that_keeps_failing_is_left_alone_for_the_rest_of_the_run(shelf: World) -> None:
    shelf.saved(*range(1, 10))
    shelf.arr.items = RequestServerError("server_error")
    shelf.put(TRAKT, *(movie(number) for number in range(1, 10)))
    shelf.turn()
    assert len(shelf.arr.looked) == service.STOP_AFTER and not shelf.arr.sent


def test_an_approved_title_that_cannot_be_looked_up_gets_a_new_list(shelf: World) -> None:
    shelf.rule["ask_over"] = 1
    shelf.saved()
    shelf.put(TRAKT, movie(1), movie(2))
    shelf.turn()
    assert store.counts(config_module.CONFIG)[store.WAIT] == 2
    watchlist.answer(shelf.cfg, autopilot.settings(shelf.cfg)["watchlist"], True)
    shelf.saved(1)
    shelf.arr.items = {701: RequestServerError("server_error")}
    assert shelf.run() == (1, watchlist.SOON)
    assert shelf.arr.sent == [("radarr", 2)] and shelf.reads == [{RADARR}]


def test_a_big_batch_still_asks_when_only_a_part_could_be_checked(shelf: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(watchlist, "LOOKUPS", 3)
    shelf.rule["ask_over"] = 3
    shelf.saved(*range(1, 6))
    shelf.put(TRAKT, *(movie(number) for number in range(1, 6)))
    assert shelf.turn() == (0, watchlist.SOON) and not shelf.arr.sent
    assert store.counts(config_module.CONFIG) == {store.GO: 0, store.WAIT: 0}
    assert shelf.run() == (0, 0) and not shelf.arr.sent
    assert store.counts(config_module.CONFIG) == {store.GO: 0, store.WAIT: 5}


def test_a_batch_only_waits_for_a_server_that_can_still_answer(world: World) -> None:
    world.rule["ask_over"] = 1
    world.turn()
    world.unread = {"show"}
    world.put(TRAKT, movie(1), show(2), show(3))
    assert world.turn() == (0, watchlist.SOON) and not world.arr.sent
    world.broken = {SONARR}
    assert world.run() == (1, watchlist.LATER) and world.arr.sent == [("radarr", 1)]


def test_a_server_that_was_never_read_is_read_at_once(world: World) -> None:
    world.turn()
    world.unread = {"movie"}
    world.put(TRAKT, movie(1))
    assert world.turn() == (0, watchlist.SOON) and world.reads == [{RADARR}]
    world.broken = {RADARR}
    assert world.run() == (0, watchlist.LATER)
    world.unread = set()
    assert world.run() == (1, 0) and world.reads == [{RADARR}, {RADARR}]


def test_trouble_on_another_server_does_not_delay_the_first_read(world: World) -> None:
    world.turn()
    world.unread, world.broken = {"movie", "show"}, {SONARR}
    world.put(TRAKT, movie(1), show(2))
    assert world.turn() == (0, watchlist.SOON) and world.reads == [{RADARR, SONARR}]


def test_only_the_named_servers_are_read_again(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    library.reset()
    cfg = {"radarr": {"server_url": "http://arr.test", "api_key": "k", "instances": {"second": {"server_url": "http://two.test", "api_key": "k"}}}}
    second, read = ("radarr", "second"), []

    def catalog(server: service.Server) -> Any:
        read.append(library.place_of(server))
        raise RequestServerError("unreachable")

    def refresh(only: Any = None) -> list[tuple[str, str]]:
        read.clear()
        library.refresh(cfg, None, force=True, only=only)
        for thread in [one for one in threading.enumerate() if one.name == "cw-request-library"]:
            thread.join(10)
        return sorted(read)

    monkeypatch.setattr(service.Server, "client", lambda self: SimpleNamespace(catalog=lambda: catalog(self)))
    assert library.Library(cfg, None).unread["movie"] == [RADARR, second]
    assert refresh([second]) == [second] and library.failing(cfg) == {second}
    assert refresh() == [RADARR, second] and library.failing(cfg) == {RADARR, second}
    library.reset()


def _answers(world: World, monkeypatch: pytest.MonkeyPatch, broken: dict[int, str]) -> list[int]:
    tried: list[int] = []

    def send(_cfg: Any, _user: Any, _kind: str, _instance: str, title: Title, _choices: Any = None) -> Result:
        tried.append(title.tmdb)
        return Result(FAILED, reason=broken[title.tmdb]) if title.tmdb in broken else Result(ADDED, item_id=1)

    monkeypatch.setattr(service, "request_title", send)
    world.turn()
    return tried


def test_one_title_the_server_chokes_on_does_not_hold_up_the_rest(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    tried = _answers(world, monkeypatch, {1: "server_error"})
    world.put(TRAKT, movie(1), movie(2), movie(3))
    assert world.turn() == (2, watchlist.LATER) and tried == [1, 2, 3]


def test_titles_that_failed_go_to_the_back_of_the_queue(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    broken = {1: "server_error", 2: "unconfirmed", 3: "bad_response"}
    tried = _answers(world, monkeypatch, broken)
    world.put(TRAKT, *(movie(number) for number in range(1, 5)))
    assert world.turn() == (0, watchlist.LATER) and tried == [1, 2, 3]
    found = {row["item"]: row["at"] for row in store.turns(config_module.CONFIG, 9)}
    world.now += watchlist.LATER
    assert world.run() == (1, watchlist.LATER) and tried[3] == 4
    assert {row["item"]: row["at"] for row in store.turns(config_module.CONFIG, 9)}.items() <= found.items()
    broken.clear()
    world.now += watchlist.LATER
    assert world.run() == (3, 0)


def test_trouble_elsewhere_in_the_pair_does_not_keep_a_title_from_coming_back(world: World) -> None:
    world.turn()
    world.put(TRAKT, movie(1), movie(9))
    world.turn()
    world.drop(TRAKT, "tmdb:1")
    for _ in range(2):
        world.sync("failed", ("watchlist",))
        world.run()
    world.put(TRAKT, movie(1))
    world.sync("failed", ("watchlist",))
    world.run()
    assert world.arr.sent.count(("radarr", 1)) == 2


def test_a_title_that_is_tried_again_leaves_a_line_in_the_log(world: World) -> None:
    world.turn()
    world.put(TRAKT, movie(1))
    world.arr.reply = Result(FAILED, reason="root_folder_missing")
    world.turn()
    assert world.said("WARN") == ["Autopilot (watchlist): not sent, root_folder_missing, tried again later (M1, default)"]


def test_the_log_counts_what_was_left_out(world: World) -> None:
    world.turn()
    world.there, world.watched = {1}, {2, 3}
    world.put(TRAKT, movie(1), movie(2), movie(3), movie(7))
    world.turn()
    assert world.said()[-1] == "Autopilot (watchlist): 1 sent, 3 skipped (2 already watched, 1 already on the server)"
    before = len(world.lines)
    world.turn()
    assert len(world.lines) == before


def test_what_the_preview_leaves_out_is_logged_too(world: World) -> None:
    world.turn()
    world.watched = {2}
    world.put(TRAKT, movie(2))
    world.sync()
    world.why()
    assert world.said() == ["Autopilot (watchlist): 1 skipped (1 already watched)"]


def test_waiting_titles_are_logged_once(world: World) -> None:
    world.turn()
    world.servers = []
    world.put(TRAKT, movie(1), movie(2))
    world.turn()
    world.turn()
    assert world.said("WARN") == ["Autopilot (watchlist): 2 titles wait (2 without a server that is set up)"]
    world.servers = [service.Server("radarr", "default", "Radarr", {"root_folder": "/m", "quality_profile_id": 1})]
    world.run()
    world.servers = []
    world.put(TRAKT, movie(3), movie(4))
    world.turn()
    assert len(world.said("WARN")) == 2


def test_a_batch_that_waits_for_an_answer_is_logged_once(world: World) -> None:
    world.rule["ask_over"] = 1
    world.turn()
    world.put(TRAKT, movie(1), movie(2))
    world.turn()
    world.turn()
    assert world.said() == ["Autopilot (watchlist): 2 new titles wait for approval"]


def test_the_log_says_when_there_is_nothing_to_follow(world: World) -> None:
    accounts, world.rule["accounts"] = world.rule["accounts"], {}
    world.turn()
    world.turn()
    assert world.said("WARN") == ["Autopilot (watchlist): no account is chosen, so nothing is downloaded"]
    world.rule["accounts"] = accounts
    world.pairs[0]["enabled"] = False
    world.run()
    world.run()
    assert world.said("WARN")[1:] == ["Autopilot (watchlist): not followed, no active sync pair with Watchlist on (TRAKT:default)"]


def test_a_rule_that_breaks_leaves_a_line_in_the_log(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_args: Any, **_kwargs: Any) -> None:
        raise ValueError("secret detail")

    done = threading.Event()
    monkeypatch.setattr(autopilot, "run_rule", broken)
    monkeypatch.setattr(autopilot._LOG, "exception", lambda *_args: done.set())
    assert autopilot.start(world.cfg, "watchlist") and done.wait(5)
    for thread in threading.enumerate():
        if thread.name == "cw-autopilot":
            thread.join(5)
    assert world.said("ERROR") == ["Autopilot (watchlist): stopped by an error, ValueError"]
