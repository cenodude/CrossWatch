# tests/test_stremio_feed.py
# CrossWatch - Saved Stremio library copy, its guards and its fallbacks
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import capture_mode
from providers.auth._auth_STREMIO import StremioAuthError
from providers.sync.stremio import _common, _feed, _history, _progress, _watchlist

BASE = 1_785_441_200_000


def record(number: int, **extra: Any) -> dict[str, Any]:
    row = {"_id": f"tt{number:07}", "name": f"Title {number}", "type": "movie", "poster": "p", "background": "b", "logo": "l", "removed": False,
           "temp": False, "_mtime": _common.iso_from_epoch_ms(BASE + number),
           "state": {"timesWatched": number % 2, "timeOffset": number * 1000, "duration": 6_000_000, "lastWatched": _common.iso_from_epoch_ms(BASE)}}
    return row | extra


class Server:
    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.sizes: list[int] = []
        self.fail: dict[str, Exception] = {}
        self.meta: Any = None
        self.key = "key-a"

    def auth_key(self) -> str:
        return self.key

    def fill(self, count: int) -> None:
        for number in range(1, count + 1):
            self.put(record(number))

    def put(self, row: dict[str, Any]) -> None:
        self.rows[row["_id"]] = row

    def request_json(self, path: str, payload: Any = None, **_: Any) -> Any:
        call = "meta" if path == "datastoreMeta" else "all" if payload.get("all") else "some"
        assert path in {"datastoreMeta", "datastoreGet"}
        self.calls.append(call)
        if call in self.fail:
            raise self.fail[call]
        if call == "meta":
            return {"result": [[key, _common.epoch_ms(row["_mtime"])] for key, row in self.rows.items()] if self.meta is None else self.meta}
        wanted = list(self.rows) if call == "all" else payload["ids"]
        if call == "some":
            self.sizes.append(len(wanted))
        return {"result": [copy.deepcopy(self.rows[key]) for key in wanted if key in self.rows]}

    def take(self) -> list[str]:
        calls, self.calls = self.calls, []
        return calls


@pytest.fixture()
def world(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> SimpleNamespace:
    monkeypatch.setattr(_feed, "state_dir", lambda: tmp_path)
    monkeypatch.setattr(_feed, "KEEP_ABOVE", 3)
    monkeypatch.setattr(_common, "cinemeta_cache_dir", lambda: None)
    server = Server()
    adapter = SimpleNamespace(client=server, instance_id="default", config={})

    def strip(rows: Any) -> dict[str, Any]:
        return {row["_id"]: {key: value for key, value in row.items() if key not in _feed.UNUSED_FIELDS} for row in rows}

    return SimpleNamespace(server=server, adapter=adapter, read=lambda: strip(_feed.library_records(adapter)),
                           truth=lambda: strip(server.rows.values()), files=lambda: sorted(tmp_path.iterdir()))


def test_only_changed_titles_are_read_again(world: Any) -> None:
    world.server.fill(6)
    assert world.read() == world.truth()
    assert world.server.take() == ["all"]
    before = world.files()[0].read_bytes()
    assert world.read() == world.truth()
    assert (world.server.take(), world.files()[0].read_bytes()) == (["meta"], before)
    world.server.put(record(2, name="Renamed", _mtime=_common.iso_from_epoch_ms(BASE - 5)))
    world.server.put(record(9))
    del world.server.rows["tt0000001"]
    assert world.read() == world.truth()
    assert (world.server.take(), world.server.sizes) == (["meta", "some"], [2])
    assert world.read() == world.truth()
    assert world.server.take() == ["meta"]


def test_every_feature_builds_the_same_index_from_the_saved_copy(world: Any) -> None:
    world.server.fill(6)
    for module in (_history, _watchlist, _progress):
        world.server.take()
        for path in world.files():
            path.unlink()
        full = module.build_index(world.adapter)
        assert full and module.build_index(world.adapter) == full
        assert world.server.take() == ["all", "meta"]


def test_a_small_library_is_read_directly_and_saves_nothing(world: Any) -> None:
    world.server.fill(3)
    for _ in range(2):
        assert world.read() == world.truth()
    assert (world.server.take(), world.files()) == (["all", "all"], [])


def test_a_library_that_becomes_small_drops_its_file(world: Any) -> None:
    world.server.fill(4)
    world.read()
    del world.server.rows["tt0000001"]
    assert world.read() == world.truth()
    assert world.files() == []


def test_many_changes_are_read_in_parts_and_too_many_as_a_whole(world: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_common, "WRITE_CHUNK", 2)
    monkeypatch.setattr(_feed, "MAX_CHANGED", 5)
    world.server.fill(5)
    world.read()
    for number in range(10, 15):
        world.server.put(record(number))
    assert world.read() == world.truth()
    assert world.server.sizes == [2, 2, 1]
    world.server.take()
    for number in range(20, 26):
        world.server.put(record(number))
    assert world.read() == world.truth()
    assert world.server.take() == ["meta", "all"]


@pytest.mark.parametrize("content", ["", "{", "[]", '{"schema":0}', '{"schema":1,"account":"x","rows":[]}'])
def test_an_unreadable_file_counts_as_empty(world: Any, content: str) -> None:
    world.server.fill(5)
    world.read()
    world.files()[0].write_text(content, encoding="utf-8")
    world.server.take()
    assert world.read() == world.truth()
    assert world.server.take() == ["all"]
    assert world.read() == world.truth()
    assert world.server.take() == ["meta"]


def test_a_failed_save_still_returns_current_titles(world: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_: Any) -> None:
        raise OSError("disk full")

    world.server.fill(5)
    world.read()
    monkeypatch.setattr(_feed.os, "replace", broken)
    world.server.put(record(8))
    assert world.read() == world.truth()
    assert len(world.files()) == 1


@pytest.mark.parametrize("meta", [[], {}, [{"_id": "tt0000001"}], [["tt0000001"]], [["tt0000001", "x"]], [["tt0000001", None]], [["", 1]]])
def test_an_unusable_change_list_falls_back_to_a_full_read(world: Any, meta: Any) -> None:
    world.server.fill(5)
    world.read()
    world.server.take()
    world.server.meta = meta
    assert world.read() == world.truth()
    assert world.server.take() == ["meta", "all"]


@pytest.mark.parametrize("call", ["meta", "some"])
def test_a_failed_change_read_falls_back_to_a_full_read(world: Any, call: str) -> None:
    world.server.fill(5)
    world.read()
    world.server.put(record(8))
    world.server.take()
    world.server.fail[call] = StremioAuthError("down", reason="service_unavailable")
    assert world.read() == world.truth()
    assert world.server.take()[-1] == "all"


def test_a_listed_title_that_cannot_be_read_falls_back_to_a_full_read(world: Any) -> None:
    world.server.fill(5)
    world.read()
    world.server.take()
    world.server.meta = [*[[key, _common.epoch_ms(row["_mtime"])] for key, row in world.server.rows.items()], ["tt0000099", 1]]
    assert world.read() == world.truth()
    assert world.server.take() == ["meta", "some", "all"]


def test_a_failed_library_read_raises_and_keeps_the_file(world: Any) -> None:
    world.server.fill(5)
    world.read()
    before = world.files()[0].read_bytes()
    world.server.fail = {call: StremioAuthError("down", reason="service_unavailable") for call in ("meta", "all")}
    with pytest.raises(StremioAuthError):
        world.read()
    assert world.files()[0].read_bytes() == before


def test_another_account_never_sees_the_saved_titles(world: Any) -> None:
    world.server.fill(5)
    world.read()
    world.server.key = "key-b"
    world.server.rows = {row["_id"]: row for row in (record(number) for number in range(50, 55))}
    world.server.take()
    assert world.read() == world.truth()
    assert world.server.take() == ["all"]
    world.adapter.instance_id = "second"
    world.read()
    assert len(world.files()) == 2
    assert all("key-" not in path.read_text(encoding="utf-8") + path.name for path in world.files())


def test_a_capture_reads_everything_and_saves_nothing(world: Any) -> None:
    world.server.fill(5)
    world.read()
    before = world.files()[0].read_bytes()
    world.server.put(record(8))
    world.server.take()
    with capture_mode.capture("STREMIO", capture_id="1"):
        assert world.read() == world.truth()
    assert world.server.take() == ["all"]
    assert [path.read_bytes() for path in world.files()] == [before]


def test_clear_cache_removes_the_file_and_other_readers_ignore_it(world: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    from api import maintenanceAPI
    from cw_platform.event_archive import importer
    from services import analyzer
    world.server.fill(5)
    world.read()
    monkeypatch.setattr(analyzer, "CWS_DIR", tmp_path)
    monkeypatch.setattr(analyzer, "CONFIG_DIR", tmp_path / "config")
    assert analyzer._artifact_diagnostics() == []
    assert analyzer._cw_state_semantic_diagnostics() == []
    assert importer._rows_for_file(world.files()[0]) == []
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (tmp_path / "cache", tmp_path / "config", tmp_path))
    assert maintenanceAPI._clear_cw_state_files() == [_feed.library_path(world.adapter).name]
    assert not _feed.library_path(world.adapter).exists()
