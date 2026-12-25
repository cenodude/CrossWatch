# tests/test_stremio_twins.py
# CrossWatch - Older resume points of the same title under another Stremio ID
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.stremio import _common, _history, _progress
from providers.scrobble.stremio import sink as mod
from tests.test_stremio_scrobble import HOUR, MOVIE, SHOW, FakeStremio, config, episode, movie, stremio, watched_episodes

__all__ = ["stremio"]

TV, FILM = "tmdb:1396", "tmdb:550"
AT = "2026-06-01T00:00:00.000Z"
LATER = "2099-01-01T00:00:00.000Z"


def seed_twins(server: FakeStremio, number: int = 2, **state: Any) -> None:
    server.seed(TV, "series", removed=True, temp=True,
                **{"video_id": f"{TV}:1:{number}", "season": 1, "episode": number, "timeOffset": 900_000, "duration": HOUR, "watched": "keep", **state})
    server.seed(FILM, "movie", removed=True, temp=True, **{"timeOffset": 900_000, "duration": HOUR, "timesWatched": 1, **state})


def offsets(server: FakeStremio) -> dict[str, int]:
    return {key: row["state"]["timeOffset"] for key, row in server.records.items()}


def sync_item(kind: str, **extra: Any) -> dict[str, Any]:
    base = {"progress_ms": 1_200_000, "duration_ms": HOUR, "progress_at": AT, "watched_at": AT}
    if kind == "movie":
        return {"type": "movie", "ids": {"tmdb": "550", "imdb": MOVIE}, **base, **extra}
    return {"type": "episode", "season": 1, "episode": 2, "ids": {}, "show_ids": {"tmdb": "1396", "imdb": SHOW}, **base, **extra}


def test_pausing_leaves_one_resume_point_and_everything_else(stremio: FakeStremio) -> None:
    seed_twins(stremio)
    sink = mod.StremioSink(config)
    assert sink.send(episode("pause", 50))["ok"]
    assert sink.send(movie("pause", 50, session_key="2"))["ok"]
    assert offsets(stremio) == {TV: 0, FILM: 0, SHOW: HOUR // 2, MOVIE: HOUR}
    old = stremio.records[TV]
    assert (old["state"]["watched"], old["state"]["lastWatched"], old["removed"], old["temp"], old["custom"]) == ("keep", "2026-01-01T00:00:00.000Z", True, True, {"keep": True})
    assert stremio.calls == ["datastoreGet", "datastorePut"] * 2


def test_finishing_takes_the_old_resume_point_away(stremio: FakeStremio) -> None:
    seed_twins(stremio)
    sink = mod.StremioSink(config)
    assert sink.send(episode("stop", 95))["ok"]
    assert sink.send(movie("stop", 95, session_key="2"))["ok"]
    assert offsets(stremio) == {TV: 0, FILM: 0, SHOW: 0, MOVIE: 0}
    assert watched_episodes(stremio) == {f"{SHOW}:1:2"}


def test_finishing_keeps_the_resume_point_of_another_episode(stremio: FakeStremio) -> None:
    seed_twins(stremio, number=5)
    assert mod.StremioSink(config).send(episode("stop", 95))["ok"]
    assert offsets(stremio)[TV] == 900_000


@pytest.mark.parametrize("action,progress", [("pause", 50), ("stop", 95)])
def test_a_newer_resume_point_is_left_alone(stremio: FakeStremio, action: str, progress: float) -> None:
    seed_twins(stremio, lastWatched=LATER)
    sink = mod.StremioSink(config)
    assert sink.send(episode(action, progress))["ok"]
    assert sink.send(movie(action, progress, session_key="2"))["ok"]
    assert (offsets(stremio)[TV], offsets(stremio)[FILM]) == (900_000, 900_000)


def test_a_movie_never_touches_a_show_with_the_same_number(stremio: FakeStremio) -> None:
    stremio.seed(FILM, "series", timeOffset=900_000, duration=HOUR)
    assert mod.StremioSink(config).send(movie("pause", 50))["ok"]
    assert offsets(stremio)[FILM] == 900_000


@pytest.mark.parametrize("kind,old,new", [("movie", FILM, MOVIE), ("episode", TV, SHOW)])
def test_syncing_a_resume_point_leaves_one(stremio: FakeStremio, kind: str, old: str, new: str) -> None:
    seed_twins(stremio)
    adapter = SimpleNamespace(client=stremio)
    assert _progress.add(adapter, [sync_item(kind)])["count"] == 1
    assert (offsets(stremio)[old], offsets(stremio)[new]) == (0, 1_200_000)
    assert stremio.calls == ["datastoreGet", "datastorePut"]
    stremio.state(old)["timeOffset"] = 900_000
    stremio.state(old)["lastWatched"] = LATER
    assert _progress.add(adapter, [sync_item(kind)])["count"] == 1
    assert offsets(stremio)[old] == 900_000


@pytest.mark.parametrize("kind,old", [("movie", FILM), ("episode", TV)])
@pytest.mark.parametrize("last", ["2026-01-01T00:00:00.000Z", LATER])
def test_clearing_does_not_bring_the_old_one_back(stremio: FakeStremio, kind: str, old: str, last: str) -> None:
    seed_twins(stremio, lastWatched=last)
    adapter = SimpleNamespace(client=stremio)
    _progress.add(adapter, [sync_item(kind)])
    assert _progress.remove(adapter, [sync_item(kind)])["count"] == 1
    assert offsets(stremio)[old] == 0
    assert not [row for row in _progress.build_index(SimpleNamespace(client=Listing(stremio))).values() if row["type"] == kind]


def test_clearing_keeps_the_resume_point_of_another_episode(stremio: FakeStremio) -> None:
    seed_twins(stremio, number=5)
    assert _progress.remove(SimpleNamespace(client=stremio), [sync_item("episode")])["ok"]
    assert offsets(stremio)[TV] == 900_000


def test_a_watched_movie_in_history_takes_the_old_resume_point_away(stremio: FakeStremio) -> None:
    seed_twins(stremio)
    adapter = SimpleNamespace(client=stremio)
    assert _history.add(adapter, [sync_item("movie")])["count"] == 1
    assert offsets(stremio) == {TV: 900_000, FILM: 0, MOVIE: 0}
    stremio.state(FILM).update(timeOffset=900_000, lastWatched=LATER)
    assert _history.add(adapter, [sync_item("movie")])["count"] == 1
    assert _history.remove(adapter, [sync_item("movie")])["count"] == 1
    assert offsets(stremio)[FILM] == 900_000


def test_two_items_that_use_both_entries_keep_their_own_resume_points(stremio: FakeStremio) -> None:
    seed_twins(stremio)
    own = sync_item("movie", _stremio_record_id=FILM, _stremio_id=FILM, ids={"tmdb": "550"}, progress_ms=300_000)
    assert _progress.add(SimpleNamespace(client=stremio), [sync_item("movie"), own])["count"] == 2
    assert offsets(stremio)[FILM] == 300_000


def test_a_failed_save_is_retried_with_both_entries(stremio: FakeStremio, monkeypatch: pytest.MonkeyPatch) -> None:
    seed_twins(stremio)
    real, sizes = _progress.datastore_put, []

    def flaky(adapter: Any, rows: list[Any]) -> Any:
        sizes.append(len(rows))
        if len(sizes) == 1:
            raise RuntimeError("busy")
        return real(adapter, rows)

    monkeypatch.setattr(_progress, "datastore_put", flaky)
    assert _progress.add(SimpleNamespace(client=stremio), [sync_item("movie"), sync_item("episode")])["count"] == 2
    assert sizes == [4, 2, 2]
    assert (offsets(stremio)[TV], offsets(stremio)[FILM]) == (0, 0)


class Listing:
    def __init__(self, server: FakeStremio) -> None:
        self.server = server

    def request_json(self, path: str, payload: Any = None, **_: Any) -> dict[str, Any]:
        assert path == "datastoreGet" and payload["all"]
        return {"result": [dict(row) for row in self.server.records.values()]}


def test_ids_come_from_the_show_for_episodes() -> None:
    assert _common.twin_ids(sync_item("episode", ids={"tmdb": "1", "imdb": "tt0000001"})) == [SHOW, TV]
    assert _common.twin_ids({"type": "movie", "ids": {"imdb": MOVIE}}) == [MOVIE]
