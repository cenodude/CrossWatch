# tests/test_library_selection_silo_tofa.py
# CrossWatch - Silo and TOFA library selections on the connection and in a pair
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

import test_silo_libraries as silo
import test_tofa_sync as tofa
from cw_platform.id_map import canonical_key

STAMP = "2026-10-01T20:00:00Z"
MOVIES, SHOWS, KIDS = "1", "2", "3"
TITLES = {"alpha": (100, MOVIES), "beta": (200, MOVIES), "delta": (400, KIDS), "gamma": (300, SHOWS), "omega": (500, SHOWS)}
KEYS = {name: f"tvdb:{number}#s01e01" if lib == SHOWS else f"tmdb:{number}" for name, (number, lib) in TITLES.items()}
NAMES = {key: name for name, key in KEYS.items()}
PLACES = ["connection", "pair"]
MODES = [("one-way", "source_deletes"), ("one-way", "mirror"), ("two-way", "source_deletes")]


class SiloServer:
    block = silo.CREDS

    def __init__(self, rows: dict[str, dict[str, Any]]) -> None:
        self.rows = rows
        self.libraries = {MOVIES, SHOWS, KIDS}
        self.cids = {name: f"episode-tvdb-{number}-1-1" if lib == SHOWS else f"movie-tmdb-{number}" for name, (number, lib) in TITLES.items()}

    def unwatch(self, name: str) -> None:
        self.rows.pop(name)

    def catalog(self, typ: str, lib: str | None) -> list[dict[str, Any]]:
        out = []
        for name, (number, home) in TITLES.items():
            if home not in self.libraries or (lib and lib != home) or (typ == "movie") == (home == SHOWS):
                continue
            row = {"content_id": self.cids[name], "title": name.title(), "runtime": 100, "added_at": STAMP}
            if typ == "episode":
                row.update(series_id=f"series-tvdb-{number}", season_number=1, episode_number=1)
            elif typ == "series":
                row["content_id"] = f"series-tvdb-{number}"
            out.append(row)
        return out

    def __call__(self, _session: Any, method: str, url: str, **kwargs: Any) -> Any:
        path, params = url.split("/api/v2", 1)[1], kwargs.get("params") or {}
        if path == "/user/libraries":
            return silo.ResponseStub(200, {"items": [{"id": lib, "name": lib, "type": "movies"} for lib in sorted(self.libraries)]})
        if path == "/catalog":
            return silo._page(self.catalog(params["type"], params.get("library_id")))
        if path == "/progress":
            done = params.get("status") == "completed"
            return silo._page([{"media_item_id": self.cids[name], "completed": not row.get("position"), "position_seconds": row.get("position", 0),
                                "duration_seconds": 6000, "updated_at": STAMP} for name, row in self.rows.items() if done != bool(row.get("position"))])
        if path == "/ratings" and method == "GET":
            return silo._page([{"item_id": self.cids[name], "rating": 8, "rated_at": STAMP} for name in self.rows])
        if method == "PATCH":
            return silo.ResponseStub(404, None)
        if path == "/history/remove":
            return silo.ResponseStub(204, None)
        if method == "DELETE" and path.startswith("/watched/"):
            self.unwatch({cid: name for name, cid in self.cids.items()}[path.rsplit("/", 1)[1]])
            return silo.ResponseStub(204, None)
        if path.startswith("/catalog/items/"):
            return silo.ResponseStub(404, {})
        raise AssertionError(f"unexpected {method} {path}")


class TofaServer(tofa.FakeServer):
    block = tofa.CREDS

    def __init__(self, rows: dict[str, dict[str, Any]]) -> None:
        super().__init__()
        self.rows = rows
        self.libraries = {MOVIES, SHOWS, KIDS}
        self.on("GET", "/libraries", lambda kw: tofa.ResponseStub(200, [{"id": lib, "name": lib, "media_type": "movie"} for lib in sorted(self.libraries)]))

    def _files(self, kw: dict[str, Any]) -> Any:
        rows = []
        for name, (number, home) in TITLES.items():
            if home == kw["params"]["library_id"]:
                row = tofa._movie(name, f"m-{name}", number, name.title())
                if home == SHOWS:
                    row.update(media_type="tv", tmdb_id=None, tvdb_id=str(number), season_number=1, episode_number=1, episode_id=f"e-{name}")
                rows.append(row)
        return tofa.ResponseStub(200, {"items": rows, "next_after": None})

    def _watch_state(self, kw: dict[str, Any]) -> Any:
        rows = [{"media_file_id": name, "completed": not row.get("position"), "completed_at": STAMP, "last_watched_at": STAMP,
                 "position_ms": row.get("position", 0) * 1000} for name, row in self.rows.items()]
        if kw["params"].get("completed_only") == "true":
            rows = [row for row in rows if row["completed"]]
        return tofa.ResponseStub(200, {"items": rows, "next_after": None, "changes_cursor": f"{len(self.feed)}-0"})

    def _watched_batch(self, kw: dict[str, Any]) -> Any:
        for item in kw["json"]["items"]:
            assert item["watched"] is False
            self.unwatch(item["media_file_id"])
        return tofa.ResponseStub(200, {"updated": len(kw["json"]["items"])})

    def unwatch(self, name: str) -> None:
        self.rows.pop(name)
        self.mark(name, False)

    def _media_batch(self, kw: dict[str, Any]) -> Any:
        return tofa.ResponseStub(200, [{"id": mid, "added_at": STAMP, "files": [{"id": mid[2:], "duration_ms": 6_000_000}]} for mid in kw["json"]["ids"]])


class Tracker:
    def __init__(self) -> None:
        self.index: dict[str, dict[str, Any]] = {}
        self.log: list[tuple[str, str]] = []

    def name(self) -> str:
        return "PLEX"

    label = name

    def features(self) -> dict[str, bool]:
        return {"history": True, "progress": True, "ratings": True, "collection": True}

    def capabilities(self) -> dict[str, Any]:
        return {"features": self.features(), "index_semantics": "present"}

    def is_configured(self, _cfg: Any) -> bool:
        return True

    def health(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": self.features()}

    def build_index(self, _cfg: Any, *, feature: str) -> dict[str, Any]:
        return {key: dict(row) for key, row in self.index.items()}

    def add(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        done = {canonical_key(item): dict(item) for item in items}
        self.log += [("add", NAMES[key]) for key in done]
        self.index.update(done)
        return {"ok": True, "count": len(done), "confirmed_keys": list(done)}

    def remove(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        done = [canonical_key(item) for item in items]
        self.log += [("remove", NAMES[key]) for key in done]
        for key in done:
            self.index.pop(key, None)
        return {"ok": True, "count": len(done), "confirmed_keys": done}


class Sync:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, base: Any, provider: str, place: str, mode: str = "one-way", feature: str = "history",
                 remove_mode: str = "source_deletes") -> None:
        import importlib

        from test_orchestrator_dry_run_no_side_effects import _cfg

        self.rows: dict[str, dict[str, Any]] = {}
        self.server: Any = (SiloServer if provider == "SILO" else TofaServer)(self.rows)
        self.common = importlib.import_module(f"providers.sync.{provider.lower()}._common")
        ops = importlib.import_module(f"providers.sync._mod_{provider}").OPS
        self.tracker = Tracker()
        state = base / ".cw_state"
        state.mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr(self.common, "request_with_auth", self.server)
        monkeypatch.setattr(self.common, "STATE_DIR", state)
        monkeypatch.setattr(type(ops), "health", self.tracker.health)
        monkeypatch.setattr("cw_platform.played_writes.note_write", lambda *_a, **_kw: None)
        monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *_a: None)
        monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {provider: ops, "PLEX": self.tracker})
        monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda *_a: True)
        monkeypatch.setattr("cw_platform.orchestrator._unresolved.STATE_DIR", state)
        monkeypatch.setattr("cw_platform.orchestrator._blackbox.STATE_DIR", state)
        self.provider, self.place, self.feature = provider, place, feature
        self.cfg = _cfg(False)
        self.cfg[provider.lower()] = dict(self.server.block)
        self.cfg["sync"].update(enable_remove=True, include_observed_deletes=True, drop_guard=False, one_way_remove_mode=remove_mode)
        self.pair = self.cfg["pairs"][0]
        self.pair.update(source=provider, target="PLEX", mode=mode, feature=feature,
                         features={feature: {"enable": True, "add": True, "remove": True, "remove_mode": remove_mode}})

    def select(self, *libs: str) -> None:
        if self.place == "pair":
            self.pair["features"][self.feature]["libraries"] = {self.provider: list(libs)}
        else:
            self.cfg[self.provider.lower()][self.feature] = {"libraries": list(libs)}

    def watch(self, *names: str, position: int = 0) -> None:
        self.rows.update({name: {"position": position} for name in names})

    def run(self, times: int = 3, errors: bool = False) -> list[tuple[str, str]]:
        from cw_platform.orchestrator import Orchestrator

        self.tracker.log.clear()
        for _ in range(times):
            self.common._LIBRARIES.clear()
            assert bool(Orchestrator(self.cfg).run()["errors"]) is errors
        return sorted(self.tracker.log)


@pytest.fixture(autouse=True)
def _release() -> Iterator[None]:
    yield
    from providers.sync.silo import _common as silo_common
    from providers.sync.tofa import _common as tofa_common

    silo_common._LIBRARIES.clear()
    tofa_common._LIBRARIES.clear()


@pytest.mark.parametrize("provider", ["SILO", "TOFA"])
@pytest.mark.parametrize("place", PLACES)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_selected_libraries_sync_and_unwatch(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, place: str, mode: str, remove_mode: str) -> None:
    sync = Sync(monkeypatch, config_base, provider, place, mode, remove_mode=remove_mode)
    sync.select(MOVIES, SHOWS)
    sync.watch(*TITLES)
    assert sync.run() == [("add", name) for name in ("alpha", "beta", "gamma", "omega")]
    sync.server.unwatch("beta")
    sync.server.unwatch("gamma")
    assert sync.run() == [("remove", "beta"), ("remove", "gamma")]
    sync.server.unwatch("alpha")
    assert sync.run() == [("remove", "alpha")]
    assert set(sync.rows) == {"delta", "omega"}


@pytest.mark.parametrize("provider", ["SILO", "TOFA"])
@pytest.mark.parametrize("place", PLACES)
def test_unwatch_on_the_other_side_reaches_the_server(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, place: str) -> None:
    sync = Sync(monkeypatch, config_base, provider, place, "two-way")
    sync.select(MOVIES, SHOWS)
    sync.watch(*TITLES)
    sync.run()
    sync.tracker.index.pop(KEYS["beta"])
    sync.tracker.index.pop(KEYS["gamma"])
    assert sync.run() == [] and set(sync.rows) == {"alpha", "delta", "omega"}


@pytest.mark.parametrize("provider", ["SILO", "TOFA"])
@pytest.mark.parametrize("place", PLACES)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("before", [(), (MOVIES, SHOWS, KIDS)])
def test_smaller_selection_unwatches_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, place: str, mode: str, before: tuple[str, ...]) -> None:
    sync = Sync(monkeypatch, config_base, provider, place, mode)
    sync.select(*before)
    sync.watch(*TITLES)
    assert len(sync.run()) == len(TITLES)
    sync.select(SHOWS)
    assert sync.run() == [] and set(sync.rows) == set(TITLES)
    sync.server.unwatch("omega")
    assert sync.run() == [("remove", "omega")]


@pytest.mark.parametrize("provider", ["SILO", "TOFA"])
@pytest.mark.parametrize("place", PLACES)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_removed_library_unwatches_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, place: str, mode: str, remove_mode: str) -> None:
    sync = Sync(monkeypatch, config_base, provider, place, mode, remove_mode=remove_mode)
    sync.select(MOVIES, SHOWS)
    sync.watch("alpha", "gamma")
    sync.run()
    sync.server.libraries.discard(MOVIES)
    if provider == "TOFA":
        sync.server.touch("m-alpha", "delete")
    before = set(sync.tracker.index)
    from cw_platform.orchestrator import Orchestrator

    sync.tracker.log.clear()
    sync.common._LIBRARIES.clear()
    Orchestrator(sync.cfg).run()
    assert not sync.tracker.log and set(sync.tracker.index) == before


@pytest.mark.parametrize("provider,feature", [("SILO", "progress"), ("TOFA", "progress"), ("SILO", "ratings")])
@pytest.mark.parametrize("place", PLACES)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_other_features_follow_the_selection(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, feature: str, place: str, mode: str) -> None:
    sync = Sync(monkeypatch, config_base, provider, place, mode, feature)
    sync.select(MOVIES)
    sync.watch(*TITLES, position=600)
    assert sync.run() == [("add", "alpha"), ("add", "beta")]


@pytest.mark.parametrize("provider", ["SILO", "TOFA"])
@pytest.mark.parametrize("place", PLACES)
def test_collection_follows_the_selection(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, place: str) -> None:
    sync = Sync(monkeypatch, config_base, provider, place, feature="collection")
    sync.select(MOVIES)
    assert sync.run() == [("add", "alpha"), ("add", "beta")]
