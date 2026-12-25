# tests/test_stremio_scrobble.py
# CrossWatch - Stremio scrobble sink regression tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import time
from collections.abc import Mapping
from typing import Any

import pytest

from providers.auth._auth_STREMIO import StremioAuthError
from providers.scrobble.scrobble import ScrobbleEvent
from providers.scrobble.stremio import sink as mod
from providers.sync.stremio import _common, _history

HOUR = 3_600_000
OLD = "2026-01-01T00:00:00.000Z"
MOVIE, SHOW = "tt0137523", "tt0903747"
VIDEOS = [{"id": f"{SHOW}:1:{number}", "season": 1, "episode": number, "name": f"Episode {number}"} for number in range(1, 8)]
VIDEO_IDS = [video["id"] for video in VIDEOS]


class FakeStremio:
    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.error: Exception | None = None

    def request_json(self, path: str, payload: Mapping[str, Any] | None = None, **_: Any) -> dict[str, Any]:
        self.calls.append(path)
        if self.error:
            raise self.error
        body = dict(payload or {})
        assert body["collection"] == "libraryItem"
        if path == "datastoreGet":
            assert body["ids"] and not body.get("all")
            return {"result": [copy.deepcopy(self.records[key]) for key in body["ids"] if key in self.records]}
        assert path == "datastorePut"
        for row in body["changes"]:
            self.records[row["_id"]] = copy.deepcopy(row)
        return {"result": {"success": True}}

    def seed(self, record_id: str, kind: str, *, removed: bool = False, temp: bool = False, **state: Any) -> None:
        row = _common.default_record(record_id, kind, {"title": "Saved"})
        row.update(removed=removed, temp=temp, custom={"keep": True})
        row["state"].update({"lastWatched": OLD, **state})
        self.records[record_id] = row

    def state(self, record_id: str) -> dict[str, Any]:
        return self.records[record_id]["state"]


@pytest.fixture()
def stremio(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> FakeStremio:
    server = FakeStremio()
    real = mod.STREMIOModule

    def build(cfg: Mapping[str, Any]) -> Any:
        adapter = real(cfg)
        assert adapter.client.auth_key()
        adapter.client = server
        return adapter

    monkeypatch.setattr(mod, "STREMIOModule", build)
    monkeypatch.setattr(_common, "cinemeta_cache_dir", lambda: tmp_path / "cinemeta")
    monkeypatch.setattr(_history, "cinemeta_videos", lambda *_a, **_k: VIDEOS)
    monkeypatch.setattr("providers.scrobble._media_server.record_watch", lambda *_a, **_k: None)
    monkeypatch.setattr("providers.scrobble._media_server.record_scrobble_event", lambda *_a, **_k: None)
    return server


def config(watched_at: float = 90, source: str = "plex") -> dict[str, Any]:
    return {
        "stremio": {"auth_key": "key"},
        "scrobble": {"watch": {"route_provider": source, "route_provider_instance": "default", "route_sink": "stremio",
                               "route_options": {"scrobble": {"watched_at": watched_at}, "auto_remove_watchlist": "off"}}},
    }


def movie(action: str, progress: float, **changes: Any) -> ScrobbleEvent:
    fields: dict[str, Any] = {
        "action": action, "media_type": "movie", "ids": {"tmdb": "550", "imdb": MOVIE}, "title": "Fight Club", "year": 1999,
        "season": None, "number": None, "progress": progress, "account": "me", "server_uuid": "s", "session_key": "1", "raw": {},
        "duration_ms": 2 * HOUR,
    }
    return ScrobbleEvent(**{**fields, **changes})


def episode(action: str, progress: float, number: int = 2, **changes: Any) -> ScrobbleEvent:
    return movie(action, progress, **{"media_type": "episode", "ids": {"tmdb_show": "1396", "imdb_show": SHOW}, "title": "Breaking Bad",
                                      "season": 1, "number": number, "duration_ms": HOUR, **changes})


def watched_episodes(server: FakeStremio) -> set[str]:
    return _history.decode_watched_episodes(server.state(SHOW)["watched"], VIDEO_IDS)


def test_pause_creates_a_continue_watching_entry_without_adding_it_to_the_library(stremio: FakeStremio) -> None:
    before = int(time.time()) * 1000
    assert mod.StremioSink(config).send(movie("pause", 40)) == {"ok": True}
    record = stremio.records[MOVIE]
    assert (record["name"], record["type"], record["removed"], record["temp"]) == ("Fight Club", "movie", True, True)
    assert (record["state"]["timeOffset"], record["state"]["duration"]) == (int(0.4 * 2 * HOUR), 2 * HOUR)
    assert (_common.epoch_ms(record["state"]["lastWatched"]) or 0) >= before
    assert stremio.calls == ["datastoreGet", "datastorePut"]


def test_stop_marks_a_movie_watched_and_keeps_its_library_place(stremio: FakeStremio) -> None:
    stremio.seed(MOVIE, "movie", timeOffset=HOUR, duration=2 * HOUR)
    sink = mod.StremioSink(config)
    assert sink.send(movie("stop", 95)) == {"ok": True}
    record = stremio.records[MOVIE]
    assert (record["state"]["timeOffset"], record["state"]["timesWatched"], record["state"]["flaggedWatched"]) == (0, 1, 1)
    assert (record["removed"], record["custom"]) == (False, {"keep": True})
    assert sink.send(movie("stop", 96))["reason"] == "duplicate"


def test_episode_pause_and_finish(stremio: FakeStremio) -> None:
    stremio.seed(SHOW, "series", watched=_history.set_episode_watched_value("", VIDEO_IDS, VIDEO_IDS[0], True))
    sink = mod.StremioSink(config)
    assert sink.send(episode("pause", 50))["ok"]
    state = stremio.state(SHOW)
    assert (state["video_id"], state["season"], state["episode"], state["timeOffset"]) == (VIDEO_IDS[1], 1, 2, HOUR // 2)
    assert watched_episodes(stremio) == {VIDEO_IDS[0]}
    assert sink.send(episode("stop", 95))["ok"]
    assert watched_episodes(stremio) == set(VIDEO_IDS[:2])
    assert stremio.state(SHOW)["timeOffset"] == 0


def test_finishing_an_episode_keeps_the_resume_point_of_another_one(stremio: FakeStremio) -> None:
    stremio.seed(SHOW, "series", video_id=VIDEO_IDS[4], season=1, episode=5, timeOffset=HOUR // 3, duration=HOUR)
    assert mod.StremioSink(config).send(episode("stop", 95))["ok"]
    state = stremio.state(SHOW)
    assert (state["video_id"], state["timeOffset"], state["flaggedWatched"]) == (VIDEO_IDS[4], HOUR // 3, 0)
    assert watched_episodes(stremio) == {VIDEO_IDS[1]}


def test_newer_playback_in_stremio_is_left_alone(stremio: FakeStremio) -> None:
    future = _common.iso_from_epoch_ms((int(time.time()) + 600) * 1000)
    stremio.seed(MOVIE, "movie", lastWatched=future, timeOffset=HOUR, duration=2 * HOUR)
    stremio.seed(SHOW, "series", lastWatched=future, video_id=VIDEO_IDS[1], timeOffset=HOUR // 4, duration=HOUR)
    assert mod.StremioSink(config).send(movie("pause", 20))["reason"] == "destination_newer"
    assert mod.StremioSink(config).send(episode("pause", 60))["reason"] == "destination_newer"
    assert "datastorePut" not in stremio.calls
    assert mod.StremioSink(config).send(episode("stop", 95))["ok"]
    assert watched_episodes(stremio) == {VIDEO_IDS[1]}
    assert (stremio.state(SHOW)["lastWatched"], stremio.state(SHOW)["timeOffset"]) == (future, HOUR // 4)
    assert mod.StremioSink(config).send(episode("stop", 95))["reason"] == "destination_already_watched"


def test_the_end_of_a_watched_title_does_not_become_a_resume_point(stremio: FakeStremio) -> None:
    stremio.seed(MOVIE, "movie", timesWatched=1)
    stremio.seed(SHOW, "series", watched=_history.set_episode_watched_value("", VIDEO_IDS, VIDEO_IDS[1], True))
    for event in (movie("start", 97), episode("start", 97)):
        assert mod.StremioSink(config).send(event)["reason"] == "destination_already_watched"
    assert mod.StremioSink(config).send(movie("start", 0))["reason"] == "barely_started"
    assert "datastorePut" not in stremio.calls
    assert mod.StremioSink(config).send(movie("pause", 40)) == {"ok": True}


def test_the_watched_threshold_can_be_changed(stremio: FakeStremio) -> None:
    assert mod.StremioSink(lambda: config(80)).send(movie("stop", 85))["ok"]
    assert stremio.state(MOVIE)["timesWatched"] == 1


def test_an_existing_tmdb_entry_is_used_and_no_new_one_is_made(stremio: FakeStremio) -> None:
    only_tmdb = movie("pause", 40, ids={"tmdb": "550"})
    result = mod.StremioSink(config).send(only_tmdb)
    assert (result["error"], result["retryable"]) == ("unmatched_in_stremio", False)
    stremio.seed("tmdb:550", "movie")
    assert mod.StremioSink(config).send(only_tmdb)["ok"]
    assert mod.StremioSink(config).send(movie("pause", 60))["ok"]
    assert set(stremio.records) == {"tmdb:550"}


def test_tmdb_only_events_find_the_imdb_entry(stremio: FakeStremio, monkeypatch: pytest.MonkeyPatch) -> None:
    class Tmdb:
        def fetch(self, **_: Any) -> dict[str, Any]:
            return {"ids": {"tmdb": "550", "imdb": MOVIE}, "runtime_minutes": 120}

    monkeypatch.setattr("providers.sync.stremio._progress.tmdb_metadata_provider", lambda _adapter: Tmdb())
    assert mod.StremioSink(config).send(movie("pause", 50, ids={"tmdb": "550"}, duration_ms=None))["ok"]
    assert (set(stremio.records), stremio.state(MOVIE)["timeOffset"]) == ({MOVIE}, HOUR)


def test_unknown_duration(stremio: FakeStremio) -> None:
    result = mod.StremioSink(config).send(movie("pause", 50, duration_ms=None))
    assert (result["error"], result["retryable"]) == ("missing_destination_duration", False)
    stremio.seed(MOVIE, "movie", duration=HOUR)
    assert mod.StremioSink(config).send(movie("pause", 50, duration_ms=None))["ok"]
    assert stremio.state(MOVIE)["timeOffset"] == HOUR // 2


def test_unknown_episode_is_reported(stremio: FakeStremio, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_history, "_refreshed_videos", lambda *_a: [])
    result = mod.StremioSink(config).send(episode("stop", 95, number=99))
    assert (result["error"], result["retryable"]) == ("unmatched_in_stremio", False)
    assert "datastorePut" not in stremio.calls


@pytest.mark.parametrize(("error", "reason", "retryable"), [
    (StremioAuthError("x", reason="invalid_credentials"), "stremio_http_401", False),
    (StremioAuthError("x", reason="service_unavailable", status_code=503), "stremio_http_503", True),
    (StremioAuthError("x", reason="unreachable"), "stremio_scrobble_failed", True),
])
def test_failures_are_retried_only_when_that_can_help(stremio: FakeStremio, error: Exception, reason: str, retryable: bool) -> None:
    sink = mod.StremioSink(config)
    stremio.error = error
    assert sink.send(movie("stop", 95)) == {"ok": False, "error": reason, "retryable": retryable}
    stremio.error = None
    assert sink.send(movie("stop", 95)) == {"ok": True}


def test_playback_from_stremio_is_not_sent_back(stremio: FakeStremio) -> None:
    assert mod.StremioSink(lambda: config(source="stremio")).send(movie("pause", 40))["error"] == "same_source_destination"
    assert stremio.calls == []


def test_instances_use_their_own_account(stremio: FakeStremio) -> None:
    from providers.webhooks.config import sink_configured

    cfg = config()
    cfg["stremio"] = {"auth_key": "", "instances": {"kid": {"auth_key": "kid-key"}}}
    assert mod.StremioSink(lambda: cfg, "kid").send(movie("pause", 40)) == {"ok": True}
    assert sink_configured(cfg, "stremio", "kid")
    assert not sink_configured(cfg, "stremio")
    assert not sink_configured(cfg, "stremio", "missing")


def test_watcher_and_webhooks_create_the_sink() -> None:
    from providers.scrobble import routes
    from providers.scrobble.watch_manager import _make_sink as watcher_sink
    from providers.webhooks.dispatch import _make_sink as webhook_sink

    assert "stremio" in routes.ROUTE_SINKS and "stremio" not in routes.ROUTE_RATING_SINKS
    assert isinstance(webhook_sink("stremio", "default", config), mod.StremioSink)
    watcher = watcher_sink("stremio", config, "kid")
    assert isinstance(watcher, mod.StremioSink) and (watcher._cfg_provider, watcher._instance_id) == (config, "kid")
