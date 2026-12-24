# tests/test_nuvio_scrobble.py
# CrossWatch - Nuvio scrobble sink regression tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import time
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qsl

import pytest

from providers.scrobble.nuvio import sink as mod
from providers.scrobble.scrobble import ScrobbleEvent

HOUR = 3_600_000


class FakeNuvio:
    def __init__(self) -> None:
        self.progress: list[dict[str, Any]] = []
        self.watched: list[dict[str, Any]] = []
        self.library: list[dict[str, Any]] = []
        self.queries: list[str] = []
        self.writes: list[tuple[str, dict[str, Any]]] = []
        self.fail: str = ""

    @staticmethod
    def _select(rows: list[dict[str, Any]], query: str) -> list[dict[str, Any]]:
        params = dict(parse_qsl(query))
        wanted = params["content_id"].removeprefix("in.(").removesuffix(")").split(",")
        rows = [row for row in rows if row["content_id"] in wanted]
        if "content_type" in params:
            kinds = params["content_type"].removeprefix("in.(").removesuffix(")").split(",")
            rows = [row for row in rows if row["content_type"] in kinds]
        for field in ("season", "episode"):
            if field in params:
                rows = [row for row in rows if f"eq.{row.get(field)}" == params[field]]
        if "order" in params:
            rows = sorted(rows, key=lambda row: row[params["order"].removesuffix(".desc")], reverse=True)
        return copy.deepcopy(rows[:int(params.get("limit", 1000))])

    def request_json(self, method: str, path: str, *, payload: Mapping[str, Any] | None = None, **_: Any) -> Any:
        name, _sep, query = path.rsplit("/", 1)[-1].partition("?")
        body = dict(payload or {})
        if name == self.fail:
            raise RuntimeError("down")
        self.queries.append(path)
        if name == "sync_pull_watch_progress":
            assert body == {"p_profile_id": 2}
            return self._select(self.progress, query)
        if name == "watched_items":
            assert method == "GET"
            return self._select(self.watched, query)
        if name == "library_items":
            assert method == "GET"
            return self._select(self.library, query)
        assert body["p_profile_id"] == 2
        self.writes.append((name, body))
        if name == "sync_push_watch_progress":
            for entry in body["p_entries"]:
                key = (entry["content_id"], entry["season"], entry["episode"])
                self.progress = [row for row in self.progress if (row["content_id"], row["season"], row["episode"]) != key]
                self.progress.append(dict(entry))
            return None
        if name == "sync_push_watched_items":
            self.watched.extend({**entry, "profile_id": 2} for entry in body["p_items"])
            return None
        raise AssertionError(f"unexpected call {name}")


@pytest.fixture()
def nuvio(monkeypatch: pytest.MonkeyPatch) -> FakeNuvio:
    server = FakeNuvio()
    real = mod.NUVIOModule

    def build(cfg: Mapping[str, Any]) -> Any:
        adapter = real(cfg)
        adapter.client = server
        return adapter

    monkeypatch.setattr(mod, "NUVIOModule", build)
    monkeypatch.setattr("providers.scrobble._media_server.record_watch", lambda *_a, **_k: None)
    monkeypatch.setattr("providers.scrobble._media_server.record_scrobble_event", lambda *_a, **_k: None)
    return server


def config(watched_at: float = 90) -> dict[str, Any]:
    return {
        "nuvio": {"base_url": "https://api.nuvio.tv", "access_token": "a", "refresh_token": "r", "profile_id": 2},
        "scrobble": {"watch": {"route_provider": "plex", "route_provider_instance": "default", "route_sink": "nuvio",
                               "route_options": {"scrobble": {"watched_at": watched_at}, "auto_remove_watchlist": "off"}}},
    }


def movie(action: str, progress: float, **changes: Any) -> ScrobbleEvent:
    fields: dict[str, Any] = {
        "action": action, "media_type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club", "year": 1999,
        "season": None, "number": None, "progress": progress, "account": "me", "server_uuid": "s", "session_key": "1", "raw": {},
        "duration_ms": 2 * HOUR,
    }
    return ScrobbleEvent(**{**fields, **changes})


def episode(action: str, progress: float, **changes: Any) -> ScrobbleEvent:
    return movie(action, progress, **{"media_type": "episode", "ids": {"tmdb_show": "1396", "imdb_show": "tt0903747"}, "title": "Breaking Bad",
                                      "season": 1, "number": 2, "duration_ms": HOUR, **changes})


class FakeTmdb:
    SEASONS = {("1396", 1): [{"episode_number": 2, "name": "Cat's in the Bag...", "air_date": "2008-01-27"}],
               ("30984", 2): [{"episode_number": 1, "name": "The Blood Warfare", "air_date": "2022-10-11"}]}
    IMDB = {"1396": "tt0903747", "550": "tt0137523", "30984": "tt0434665"}

    def __init__(self) -> None:
        self.down = False

    def fetch(self, *, entity: str, ids: Mapping[str, str], need: Any = None) -> dict[str, Any]:
        return {"ids": {"tmdb": ids["tmdb"], "imdb": self.IMDB[ids["tmdb"]]}}

    def _get(self, url: str, params: Any = None, **_: Any) -> dict[str, Any]:
        if self.down:
            raise RuntimeError("down")
        parts = url.rsplit("/", 3)
        return {"episodes": self.SEASONS.get((parts[1], int(parts[3])), [])}


VIDEOS = {
    "tt0903747": [{"id": "tt0903747:1:2", "season": 1, "episode": 2, "name": "Cat's in the Bag...", "released": "2008-01-27T00:00:00.000Z"}],
    "tt0434665": [{"id": "tt0434665:2:1", "season": 2, "episode": 1, "name": "Enter! The World of the Shinigami", "released": "2005-03-02T00:00:00.000Z"}],
}
BLEACH = {"ids": {"tmdb_show": "30984"}, "title": "Bleach", "season": 2, "number": 1}


@pytest.fixture()
def tmdb(nuvio: FakeNuvio, monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> FakeTmdb:
    fake = FakeTmdb()
    monkeypatch.setattr("providers.sync.nuvio._common._tmdb_metadata_provider", lambda _adapter: fake)
    monkeypatch.setattr("providers.sync.stremio._history.tmdb_metadata_provider", lambda _adapter: fake)
    monkeypatch.setattr(mod, "tmdb_metadata_provider", lambda _adapter: fake)
    monkeypatch.setattr("providers.sync.stremio._common.cinemeta_cache_dir", lambda: tmp_path / "cinemeta")
    monkeypatch.setattr("providers.sync.nuvio._history.cinemeta_videos", lambda _adapter, imdb, **_: VIDEOS[imdb])
    return fake


def progress_row(content_id: str, kind: str = "movie", season: int | None = None, number: int | None = None, **changes: Any) -> dict[str, Any]:
    return {"content_id": content_id, "content_type": kind, "season": season, "episode": number, "video_id": f"video-{content_id}",
            "position": HOUR // 2, "duration": HOUR, "last_watched": 1_700_000_000_000, **changes}


def watched_row(content_id: str, kind: str = "movie", **changes: Any) -> dict[str, Any]:
    return {"content_id": content_id, "content_type": kind, "season": None, "episode": None, "profile_id": 2, "title": "x",
            "watched_at": 1_700_000_000_000, **changes}


def test_pause_saves_the_position(nuvio: FakeNuvio) -> None:
    before = int(time.time()) * 1000
    assert mod.NuvioSink(config).send(movie("pause", 40)) == {"ok": True}
    assert [name for name, _ in nuvio.writes] == ["sync_push_watch_progress"]
    entry = nuvio.writes[0][1]["p_entries"][0]
    assert entry.pop("last_watched") >= before
    assert entry == {"content_id": "tmdb:550", "content_type": "movie", "video_id": "tmdb:550", "season": None, "episode": None,
                     "position": int(0.4 * 2 * HOUR), "duration": 2 * HOUR}


def test_stop_marks_an_episode_watched_and_closes_its_resume_point(nuvio: FakeNuvio) -> None:
    sink = mod.NuvioSink(config)
    assert sink.send(episode("start", 10))["ok"]
    assert nuvio.progress[0]["video_id"] == "tmdb:1396:1:2"
    assert sink.send(episode("stop", 95)) == {"ok": True}
    assert nuvio.progress[0]["position"] == nuvio.progress[0]["duration"] == HOUR
    assert len(nuvio.watched) == 1
    row = nuvio.watched[0]
    assert (row["content_id"], row["content_type"], row["season"], row["episode"], row["title"]) == ("tmdb:1396", "series", 1, 2, "Breaking Bad - S01E02")
    assert sink.send(episode("stop", 96))["reason"] == "duplicate"


def test_watched_without_a_resume_point_or_duration_only_writes_history(nuvio: FakeNuvio) -> None:
    assert mod.NuvioSink(config).send(movie("stop", 100, duration_ms=None)) == {"ok": True}
    assert [name for name, _ in nuvio.writes] == ["sync_push_watched_items"]


def test_position_stays_below_the_nuvio_watched_mark(nuvio: FakeNuvio) -> None:
    assert mod.NuvioSink(lambda: config(95)).send(movie("stop", 93))["ok"]
    assert nuvio.progress[0]["position"] / nuvio.progress[0]["duration"] < 0.9
    assert nuvio.watched == []


def test_a_lower_route_threshold_marks_watched(nuvio: FakeNuvio) -> None:
    assert mod.NuvioSink(lambda: config(80)).send(movie("stop", 82))["ok"]
    assert len(nuvio.watched) == 1


def test_existing_imdb_rows_keep_their_identity(nuvio: FakeNuvio) -> None:
    nuvio.progress = [progress_row("tt0903747", "series", 1, 2), progress_row("tt0903747", "series", 1, 3)]
    sink = mod.NuvioSink(config)
    assert sink.send(episode("pause", 60))["ok"]
    entry = nuvio.writes[0][1]["p_entries"][0]
    assert (entry["content_id"], entry["video_id"], entry["episode"]) == ("tt0903747", "video-tt0903747", 2)
    assert sink.send(episode("stop", 95))["ok"]
    assert nuvio.watched[0]["content_id"] == "tt0903747"
    assert next(row for row in nuvio.progress if row["episode"] == 3)["position"] == HOUR // 2


def test_tmdb_only_events_find_imdb_rows(nuvio: FakeNuvio, tmdb: FakeTmdb) -> None:
    nuvio.progress = [progress_row("tt0137523"), progress_row("tt0903747", "series", 1, 2)]
    sink = mod.NuvioSink(config)
    assert sink.send(movie("pause", 40, ids={"tmdb": "550"}))["ok"]
    assert sink.send(episode("pause", 60, ids={"tmdb_show": "1396"}))["ok"]
    assert {row["content_id"] for row in nuvio.progress} == {"tt0137523", "tt0903747"}


def test_new_episodes_follow_the_id_the_show_already_uses(nuvio: FakeNuvio, tmdb: FakeTmdb) -> None:
    nuvio.watched = [watched_row("tt0903747", "series", season=1, episode=1)]
    assert mod.NuvioSink(config).send(episode("pause", 60, ids={"tmdb_show": "1396"}))["ok"]
    assert (nuvio.progress[0]["content_id"], nuvio.progress[0]["video_id"]) == ("tt0903747", "tt0903747:1:2")
    nuvio.progress = []
    nuvio.watched.append(watched_row("tmdb:1396", "series", season=1, episode=3, watched_at=1_700_000_100_000))
    assert mod.NuvioSink(config).send(episode("pause", 60))["ok"]
    assert nuvio.progress[0]["content_id"] == "tmdb:1396"


def test_unverified_numbering_stays_on_tmdb(nuvio: FakeNuvio, tmdb: FakeTmdb) -> None:
    nuvio.watched = [watched_row("tt0903747", "series", season=1, episode=1), watched_row("tt0434665", "series", season=1, episode=1)]
    assert mod.NuvioSink(config).send(episode("pause", 60, **BLEACH))["ok"]
    tmdb.down = True
    assert mod.NuvioSink(config).send(episode("pause", 60))["ok"]
    assert [row["content_id"] for row in nuvio.progress] == ["tmdb:30984", "tmdb:1396"]


def test_a_different_episode_under_the_same_number_is_left_alone(nuvio: FakeNuvio, tmdb: FakeTmdb) -> None:
    nuvio.progress = [progress_row("tt0434665", "series", 2, 1)]
    assert mod.NuvioSink(config).send(episode("stop", 95, **BLEACH))["ok"]
    assert nuvio.progress == [progress_row("tt0434665", "series", 2, 1)]
    assert [row["content_id"] for row in nuvio.watched] == ["tmdb:30984"]


def test_new_movies_follow_the_library_and_otherwise_use_tmdb(nuvio: FakeNuvio) -> None:
    assert mod.NuvioSink(config).send(movie("pause", 40))["ok"]
    nuvio.progress = []
    nuvio.library = [{"content_id": "tt0137523", "content_type": "movie"}]
    assert mod.NuvioSink(config).send(movie("pause", 40))["ok"]
    assert (nuvio.progress[0]["content_id"], nuvio.progress[0]["video_id"]) == ("tt0137523", "tt0137523")
    nuvio.queries.clear()
    assert mod.NuvioSink(config).send(movie("pause", 50))["ok"]
    assert len(nuvio.queries) == 3


def test_a_show_with_the_same_number_is_not_the_movie(nuvio: FakeNuvio) -> None:
    nuvio.progress = [progress_row("tmdb:550", "series")]
    assert mod.NuvioSink(config).send(movie("pause", 40))["ok"]
    assert nuvio.writes[0][1]["p_entries"][0]["video_id"] == "tmdb:550"


def test_duration_comes_from_the_existing_resume_point(nuvio: FakeNuvio) -> None:
    nuvio.progress = [progress_row("tmdb:550")]
    assert mod.NuvioSink(config).send(movie("pause", 60, duration_ms=None))["ok"]
    assert nuvio.progress[0]["position"] == int(HOUR * 0.6)


def test_unknown_duration_is_reported_and_not_retried(nuvio: FakeNuvio) -> None:
    result = mod.NuvioSink(config).send(movie("pause", 60, duration_ms=None))
    assert (result["error"], result["retryable"]) == ("missing_destination_duration", False)
    assert nuvio.writes == []


@pytest.mark.parametrize("raw", [{"Metadata": {"duration": HOUR}}, {"RunTimeTicks": HOUR * 10_000}, {"Item": {"RunTimeTicks": HOUR * 10_000}}])
def test_webhook_payloads_provide_the_duration(nuvio: FakeNuvio, raw: dict[str, Any]) -> None:
    assert mod.NuvioSink(config).send(movie("pause", 50, duration_ms=None, raw=raw))["ok"]
    assert nuvio.progress[0]["duration"] == HOUR


def test_newer_and_finished_titles_are_left_alone(nuvio: FakeNuvio) -> None:
    future = (int(time.time()) + 600) * 1000
    nuvio.watched = [watched_row("tmdb:550", watched_at=future)]
    assert mod.NuvioSink(config).send(movie("pause", 40))["reason"] == "destination_newer"
    assert mod.NuvioSink(config).send(movie("stop", 95))["reason"] == "destination_already_watched"
    nuvio.watched = [watched_row("tmdb:550")]
    assert mod.NuvioSink(config).send(movie("start", 97))["reason"] == "destination_already_watched"
    assert mod.NuvioSink(config).send(movie("start", 0))["reason"] == "barely_started"
    assert nuvio.writes == []
    assert mod.NuvioSink(config).send(movie("pause", 40)) == {"ok": True}


def test_a_known_watch_date_is_used(nuvio: FakeNuvio) -> None:
    assert mod.NuvioSink(config).send(movie("stop", 100, raw={"_cw_watched_at": 1_700_000_500}))["ok"]
    assert nuvio.watched[0]["watched_at"] == 1_700_000_500_000


def test_failed_watched_write_is_sent_again(nuvio: FakeNuvio) -> None:
    sink = mod.NuvioSink(config)
    nuvio.fail = "sync_push_watched_items"
    assert sink.send(movie("stop", 95)) == {"ok": False, "error": "nuvio_scrobble_failed", "retryable": True}
    nuvio.fail = ""
    assert sink.send(movie("stop", 95)) == {"ok": True}
    assert len(nuvio.watched) == 1


def test_titles_without_usable_ids_are_reported(nuvio: FakeNuvio) -> None:
    result = mod.NuvioSink(config).send(movie("pause", 40, ids={"tvdb": "99"}))
    assert (result["error"], result["retryable"]) == ("unmatched_in_nuvio", False)


def test_instances_use_their_own_account(nuvio: FakeNuvio) -> None:
    from providers.webhooks.config import sink_configured

    cfg = config()
    cfg["nuvio"] = {**cfg["nuvio"], "profile_id": 1, "instances": {"kid": {**cfg["nuvio"]}}}
    assert mod.NuvioSink(lambda: cfg, "kid").send(movie("pause", 40)) == {"ok": True}
    assert sink_configured(cfg, "nuvio", "kid")
    cfg["nuvio"]["instances"]["kid"]["profile_id"] = None
    assert not sink_configured(cfg, "nuvio", "kid")
    assert not sink_configured(cfg, "nuvio", "missing")


def test_watcher_and_webhooks_create_the_sink() -> None:
    from providers.scrobble import routes
    from providers.scrobble.watch_manager import _make_sink as watcher_sink
    from providers.webhooks.dispatch import _make_sink as webhook_sink

    assert "nuvio" in routes.ROUTE_SINKS and "nuvio" not in routes.ROUTE_RATING_SINKS | routes.ROUTE_PROVIDERS
    assert isinstance(webhook_sink("nuvio", "default", config), mod.NuvioSink)
    watcher = watcher_sink("nuvio", config, "kid")
    assert isinstance(watcher, mod.NuvioSink) and (watcher._cfg_provider, watcher._instance_id) == (config, "kid")
