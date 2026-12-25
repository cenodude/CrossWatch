# tests/test_library_selection_unwatch.py
# CrossWatch - Unwatches and cleared resume points with a library selection
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from typing import Any

import pytest

from cw_platform.orchestrator import _pairs_utils as utils
from test_media_server_path_local_items import MODES, MediaServer, Sync

MOVIES, SHOWS, KIDS = "movies", "shows", "kids"
HOME = {"alien": MOVIES, "one": KIDS, "two": MOVIES, "family": SHOWS, "trips": SHOWS}
PAIRS = [("JELLYFIN", "EMBY"), ("EMBY", "JELLYFIN")]
IDS = {"one": {"Tmdb": "901"}, "two": {"Tmdb": "902"}, "family": {"Tvdb": "903"}, "trips": {"Tvdb": "904"}}


class Libraries(Sync):
    def __init__(self, monkeypatch: pytest.MonkeyPatch, base: Any, left: str, right: str, mode: str, feature: str = "history",
                 remove_mode: str = "source_deletes", selected: tuple[str, ...] = (MOVIES, SHOWS)) -> None:
        super().__init__(monkeypatch, base, left, right, mode, feature, remove_mode)
        self.pair["path_matching"] = False
        self.lookups: list[str] = []
        self.present: dict[str, set[str] | None] = {}
        for provider in (left, right):
            server = self.sides[provider]
            server.home = {server.prefix + part + name: f"{provider.lower()}-{lib}" for name, lib in HOME.items() for part in ("", "show-")}
            self.settle(provider)
            for name, ids in IDS.items():
                show = server.rows.get(f"{server.prefix}show-{name}")
                (show or server.rows[server.prefix + name])["ProviderIds"] = dict(ids)
            self.select(provider, *selected)
            module = __import__(f"providers.sync.{provider.lower()}._utils", fromlist=["x"])
            monkeypatch.setattr(module, "fetch_libraries_from_cfg", lambda cfg, instance=None, p=provider: self.lookup(p))
        original = MediaServer.items

        def items(server: Any, params: dict[str, Any]) -> Any:
            parent = params.get("ParentId")
            if not parent:
                return original(server, params)
            rows, server.rows = server.rows, {iid: row for iid, row in server.rows.items() if server.home.get(iid) == parent}
            try:
                return original(server, params)
            finally:
                server.rows = rows

        monkeypatch.setattr(MediaServer, "items", items)

    def lookup(self, provider: str) -> list[dict[str, str]]:
        self.lookups.append(provider)
        return [{"key": lib} for lib in self.present[provider] or ()]

    def select(self, provider: str, *libs: str) -> None:
        for feature in ("history", "progress"):
            self.cfg[provider.lower()][feature] = {"libraries": [f"{provider.lower()}-{lib}" for lib in libs]}

    def rename(self, provider: str, lib: str) -> None:
        server = self.sides[provider]
        old = f"{provider.lower()}-{lib}"
        server.home = {iid: old + "-new" if home == old else home for iid, home in server.home.items()}
        self.settle(provider)

    def settle(self, provider: str) -> None:
        server = self.sides[provider]
        self.present[provider] = set(server.home.values())
        for iid, row in server.rows.items():
            row["ParentId"] = server.home.get(iid, "")

    def saved(self, provider: str, feature: str = "history") -> dict[str, Any]:
        from cw_platform.orchestrator._state_store import StateStore

        found: dict[str, Any] = {}

        def walk(node: Any) -> None:
            if not isinstance(node, dict):
                return
            for key, value in node.items():
                if key == provider and isinstance(value, dict):
                    found.update(((value.get(feature) or {}).get("baseline") or {}).get("items") or {})
                walk(value)

        walk(json.loads(json.dumps(StateStore(self.state.parent).load_state_features({feature}))))
        return found


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_unwatch_is_synced_with_a_library_selection(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode)
    sync.sides[left].watch(*HOME)
    sync.run(3)
    assert sync.log() == {right: [("watch", name) for name in ("alien", "family", "trips", "two")]}
    sync.clear()
    sync.sides[left].unwatch("two", "trips")
    sync.run(3)
    assert sync.log() == {right: [("unwatch", "trips"), ("unwatch", "two")]} and not sync.lookups


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_last_watched_title_of_a_library(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode)
    sync.sides[left].watch("alien", "family")
    sync.run(3)
    sync.clear()
    sync.sides[left].unwatch("alien")
    sync.run(3)
    assert sync.log() == {right: [("unwatch", "alien")]} and set(sync.lookups) <= {left, right} and len(sync.lookups) <= 2


@pytest.mark.parametrize("left,right", PAIRS)
def test_unwatch_on_the_second_side_of_two_way(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, "two-way")
    sync.sides[left].watch("alien", "two")
    sync.run(3)
    sync.clear()
    sync.sides[right].unwatch("two")
    sync.run(3)
    assert sync.log() == {left: [("unwatch", "two")]}


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
@pytest.mark.parametrize("known", [True, False])
@pytest.mark.parametrize("selected", [True, False])
def test_replaced_library_unwatches_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str, known: bool, selected: bool) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode)
    if not selected:
        sync.select(right)
    sync.sides[left].watch("alien", "two", "family")
    sync.run(3)
    sync.clear()
    sync.rename(left, MOVIES)
    sync.sides[left].watch("trips")
    if not known:
        sync.present[left] = None
    sync.run(3)
    assert not [entry for log in sync.log().values() for entry in log if entry[0] == "unwatch"]
    assert sync.sides[right].watched() == {"alien", "family", "trips", "two"} and left in sync.lookups


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_smaller_selection_unwatches_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str, side: str) -> None:
    if remove_mode == "mirror" and side == "left":
        pytest.skip("mirror follows the source selection")
    sync = Libraries(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode, selected=(MOVIES, SHOWS, KIDS))
    sync.sides[left].watch(*HOME)
    sync.run(3)
    sync.clear()
    for provider in {"left": [left], "right": [right], "both": [left, right]}[side]:
        sync.select(provider, SHOWS)
    sync.run(3)
    assert not [entry for log in sync.log().values() for entry in log if entry[0] == "unwatch"]
    assert sync.sides[left].watched() == sync.sides[right].watched() == set(HOME)


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_selection_added_later_unwatches_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode, selected=())
    sync.sides[left].watch(*HOME)
    sync.run(3)
    assert not any("library_id" in item for provider in (left, right) for item in sync.saved(provider).values())
    sync.clear()
    sync.select(left, SHOWS)
    sync.select(right, SHOWS)
    sync.run(3)
    assert not [entry for log in sync.log().values() for entry in log if entry[0] == "unwatch"]
    sync.clear()
    sync.sides[left].unwatch("trips")
    sync.run(2)
    assert sync.log() == {right: [("unwatch", "trips")]}


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_saved_rows_keep_the_library_of_their_own_server(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, mode)
    sync.sides[left].watch("alien", "family")
    sync.run(1)
    assert not any("library_id" in item for item in sync.saved(right).values())
    sync.run(1)
    for provider in (left, right):
        assert sorted(item["library_id"] for item in sync.saved(provider).values()) == [f"{provider.lower()}-{MOVIES}", f"{provider.lower()}-{SHOWS}"]


@pytest.mark.parametrize("left,right", PAIRS)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_cleared_resume_point_is_synced(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str) -> None:
    sync = Libraries(monkeypatch, config_base, left, right, mode, feature="progress")
    for name in ("alien", "two"):
        sync.sides[left].resume(name, 600)
    sync.run(3)

    def resumed() -> set[str]:
        server = sync.sides[right]
        return {iid.removeprefix(server.prefix) for iid, row in server.rows.items() if row["UserData"].get("PlaybackPositionTicks")}

    assert resumed() == {"alien", "two"}
    sync.sides[left].unwatch("alien")
    sync.run(2)
    assert resumed() == {"two"}
    sync.rename(left, MOVIES)
    sync.run(2)
    assert resumed() == {"two"}


def test_watched_title_without_a_known_library_is_not_a_deletion(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(utils, "server_library_ids", lambda provider, cfg: calls.append(provider) or {"1"})
    saved = {key: {"library_id": "1"} for key in ("tmdb:1", "tmdb:2", "tmdb:3", "tmdb:4")}
    watched = {"watched": True, "watched_at": "2026-10-27T19:00:00Z"}
    read = {"tmdb:1@100": {"library_id": "1", **watched}, "tmdb:2@100": {"library_id": None, **watched}, "tmdb:4": {"library_id": None}}
    selected = {"tmdb:1@100": read["tmdb:1@100"]}
    kept = utils.library_baseline(saved, read, selected, provider="EMBY", cfg={}, feature="history", emit=lambda *_a, **_kw: None)
    assert set(kept) == {"tmdb:1", "tmdb:3", "tmdb:4"} and not calls


@pytest.mark.parametrize("extra", [{}, {"media_paths": ["/media/a/b.mkv"], "part": 2}])
def test_library_survives_saving(tmp_path: Any, extra: dict[str, Any]) -> None:
    from cw_platform.orchestrator._state_store import StateStore

    item = {"type": "movie", "title": "Alien", "year": 1979, "ids": {"tmdb": "348"}, "library_id": "7", **extra}
    store = StateStore(tmp_path)
    store.save_feature_blocks({("EMBY", "default", "progress"): {"baseline": {"items": {"tmdb:348": item}}, "checkpoint": None}})
    saved = store.load_state_features({"progress"})["providers"]["EMBY"]["progress"]["baseline"]["items"]["tmdb:348"]
    assert {k: saved.get(k) for k in ("library_id", "media_paths", "part")} == {"library_id": "7", "media_paths": extra.get("media_paths"), "part": extra.get("part")}


def test_library_list_is_read_without_touching_the_config(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.plex import _utils as plex

    def fetch(cfg: dict[str, Any], instance: Any = None, *, persist: bool = True) -> list[dict[str, Any]]:
        cfg["plex"]["server_url"] = "changed"
        assert persist is False and instance is None
        return [{"key": 1}, {"key": "2"}]

    monkeypatch.setattr(plex, "fetch_libraries_from_cfg", fetch)
    cfg = {"plex": {"server_url": "http://plex.local"}, "_cw_provider_instance": "PLEX-P01", "_cw_endpoint_instance": "PLEX-P01"}
    assert utils.server_library_ids("PLEX", cfg) == {"1", "2"} and cfg["plex"]["server_url"] == "http://plex.local"
    assert utils.server_library_ids("TRAKT", cfg) == set()
