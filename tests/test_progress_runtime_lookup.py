# tests/test_progress_runtime_lookup.py
# CrossWatch - TMDb runtime for resume points without a duration on Nuvio and PublicMetaDB
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
import requests

from cw_platform.orchestrator._planner import diff_progress
from providers.sync import _mod_PUBLICMETADB as pmdb_mod
from providers.sync import _tmdb_lookup
from providers.sync.nuvio import _progress as nuvio
from providers.sync.publicmetadb import _progress as pmdb
from providers.tests.test_nuvio_progress import FakeAdapter as NuvioAdapter
from services.playback_progress.adapters.publicmetadb import _progress_payload_from_record
from tests.test_publicmetadb_bulk_writes import Client, Server

AT = "2026-12-01T20:00:00Z"
EARLIER, LATER = "2026-11-01T20:00:00Z", "2026-12-20T20:00:00Z"
MOVIE = {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}, "progress_percent": 40.0, "progress_at": AT}
EPISODE = {"type": "episode", "series_title": "Dark", "show_ids": {"tmdb": "70523"}, "season": 1, "episode": 2, "progress_percent": 50.0, "progress_at": AT}


class Tmdb:
    def __init__(self, movies: dict[int, Any] | None = None, seasons: dict[tuple[int, int], Any] | None = None, status: int = 0) -> None:
        self.movies = {550: 139} if movies is None else movies
        self.seasons = {(70523, 1): {1: 51, 2: 44}} if seasons is None else seasons
        self.status, self.calls = status, []

    def _fail(self, status: int) -> None:
        raise requests.HTTPError(str(status), response=SimpleNamespace(status_code=status))  # type: ignore[arg-type]

    def lookup(self, entity: str, tmdb_id: Any, *, season: int | None = None, **_kw: Any) -> Any:
        self.calls.append((entity, int(tmdb_id), season))
        if self.status:
            self._fail(self.status)
        if entity == "movie":
            if int(tmdb_id) not in self.movies:
                self._fail(404)
            return SimpleNamespace(data={"id": int(tmdb_id), "runtime": self.movies[int(tmdb_id)]})
        rows = self.seasons.get((int(tmdb_id), int(season or 0)))
        if rows is None:
            self._fail(404)
        return SimpleNamespace(data={"season_number": season, "episodes": [{"episode_number": n, "runtime": m} for n, m in rows.items()]})

    def find_imdb(self, imdb: str, entity: str) -> dict[str, str]:
        return {"tmdb": "550"} if imdb == "tt0137523" and entity == "movie" else {}


def with_tmdb(adapter: Any, tmdb: Tmdb | None) -> Any:
    if tmdb is not None:
        setattr(adapter, _tmdb_lookup._PROVIDER_ATTR, tmdb)
    return adapter


@pytest.fixture
def server(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Server:
    monkeypatch.setattr(_tmdb_lookup, "_links_path", lambda: tmp_path / "links.json")
    monkeypatch.setattr(pmdb, "state_file", lambda name: tmp_path / name)
    return Server()


def pmdb_adapter(server: Server, tmdb: Tmdb | None) -> Any:
    return with_tmdb(SimpleNamespace(client=Client(server), config={}, instance_id="default"), tmdb)


def posts(server: Server) -> list[Any]:
    return [body for method, _path, body in server.calls if method == "POST"]


def pushed(adapter: Any) -> list[dict[str, Any]]:
    return [entry for name, body in adapter.client.calls if name == "sync_push_watch_progress" for entry in body["p_entries"]]


def test_a_season_is_read_once_for_all_its_episodes() -> None:
    tmdb = Tmdb()
    runtime = _tmdb_lookup.tmdb_runtime(with_tmdb(SimpleNamespace(), tmdb))
    assert [runtime("tv", 70523, 1, n) for n in (1, 2, 3)] == [51 * 60_000, 44 * 60_000, None]
    assert runtime("movie", "550") == runtime("movie", 550) == 139 * 60_000
    assert tmdb.calls == [("tv", 70523, 1), ("movie", 550, None)]


@pytest.mark.parametrize("value", [None, 0, "x", True, -5])
def test_an_unusable_runtime_is_no_runtime(value: Any) -> None:
    assert _tmdb_lookup.tmdb_runtime(with_tmdb(SimpleNamespace(), Tmdb({550: value})))("movie", 550) is None


def test_an_unknown_title_does_not_stop_the_others_but_an_outage_does() -> None:
    tmdb = Tmdb()
    runtime = _tmdb_lookup.tmdb_runtime(with_tmdb(SimpleNamespace(), tmdb))
    assert (runtime("movie", 1), runtime("movie", 550)) == (None, 139 * 60_000)
    down = Tmdb(status=503)
    runtime = _tmdb_lookup.tmdb_runtime(with_tmdb(SimpleNamespace(), down))
    assert (runtime("movie", 1), runtime("movie", 550)) == (None, None)
    assert len(down.calls) == 1


def test_no_tmdb_key_means_no_runtime() -> None:
    assert _tmdb_lookup.tmdb_runtime(SimpleNamespace(config={}))("movie", 550) is None


def test_nuvio_gets_a_position_from_a_percentage() -> None:
    adapter = with_tmdb(NuvioAdapter([]), Tmdb())
    result = nuvio.add(adapter, [MOVIE])
    assert (result["ok"], result["count"]) == (True, 1)
    assert [(e["position"], e["duration"]) for e in pushed(adapter)] == [(139 * 24_000, 139 * 60_000)]
    index = nuvio.build_index(adapter)
    assert diff_progress({"tmdb:550": MOVIE}, index)[0] == []


def test_nuvio_uses_the_length_of_the_episode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(nuvio, "resolve_episode", lambda *_a, **_k: SimpleNamespace(
        ok=True, content_id="tmdb:70523", video_id="tmdb:70523:1:2", destination_season=1, destination_episode=2))
    adapter = with_tmdb(NuvioAdapter([]), Tmdb())
    nuvio.add(adapter, [EPISODE])
    assert [(e["position"], e["duration"]) for e in pushed(adapter)] == [(22 * 60_000, 44 * 60_000)]


def test_nuvio_keeps_a_newer_position() -> None:
    adapter = with_tmdb(NuvioAdapter([]), Tmdb())
    nuvio.add(adapter, [{**MOVIE, "progress_percent": 70.0, "progress_at": LATER}])
    result = nuvio.add(adapter, [MOVIE])
    assert (result["skipped"], len(pushed(adapter))) == (1, 1)


@pytest.mark.parametrize("tmdb", [None, Tmdb({}), Tmdb(status=503)])
def test_nuvio_without_a_runtime_stays_unresolved(tmdb: Tmdb | None) -> None:
    adapter = with_tmdb(NuvioAdapter([]), tmdb)
    result = nuvio.add(adapter, [MOVIE])
    assert [row["reason"] for row in result["unresolved"]] == ["nuvio_duration_missing"]
    assert pushed(adapter) == []


def test_a_known_duration_needs_no_lookup(server: Server) -> None:
    item, tmdb = {**MOVIE, "duration_ms": 6_000_000}, Tmdb()
    adapter = with_tmdb(NuvioAdapter([]), tmdb)
    nuvio.add(adapter, [item])
    pmdb.add(pmdb_adapter(server, tmdb), [item])
    assert (pushed(adapter)[0]["duration"], posts(server)[0]["runtime_ms"], tmdb.calls) == (6_000_000, 6_000_000, [])


@pytest.mark.parametrize("minutes, nuvio_sent, pmdb_sent", [(60, 1, 1), (115, 1, 0), (130, 0, 0), (150, 0, 0)])
def test_a_looked_up_runtime_never_marks_a_title_watched(server: Server, minutes: int, nuvio_sent: int, pmdb_sent: int) -> None:
    item = {"type": "movie", "ids": {"tmdb": "550"}, "progress_ms": minutes * 60_000, "progress_at": AT}
    adapter = with_tmdb(NuvioAdapter([]), Tmdb())
    nuvio.add(adapter, [item])
    pmdb.add(pmdb_adapter(server, Tmdb()), [item])
    assert (len(pushed(adapter)), len(posts(server))) == (nuvio_sent, pmdb_sent)


def test_publicmetadb_gets_positions_from_percentages(server: Server) -> None:
    adapter = pmdb_adapter(server, Tmdb())
    by_imdb = {**MOVIE, "ids": {"imdb": "tt0137523"}}
    assert pmdb.add(adapter, [by_imdb, EPISODE]) == (2, [])
    assert [(i["tmdb_id"], i["position_ms"], i["runtime_ms"]) for i in posts(server)[0]["items"]] == [
        (550, 139 * 24_000, 139 * 60_000), (70523, 22 * 60_000, 44 * 60_000)]


def test_publicmetadb_is_not_written_again_on_the_next_sync(server: Server) -> None:
    adapter = pmdb_adapter(server, Tmdb())
    pmdb.add(adapter, [MOVIE])
    index = pmdb.build_index(adapter)
    assert index["tmdb:550"]["progress_percent"] == 40.0
    assert diff_progress({"tmdb:550": MOVIE}, index)[0] == []
    assert len(diff_progress({"tmdb:550": {**MOVIE, "progress_percent": 55.0}}, index)[0]) == 1


@pytest.mark.parametrize("held, stamp, sent", [(70, LATER, 0), (70, EARLIER, 1), (20, LATER, 1), (40, EARLIER, 0)])
def test_publicmetadb_keeps_a_newer_position_that_is_further(server: Server, held: int, stamp: str, sent: int) -> None:
    server.resume.append({"id": "r1", "tmdb_id": 550, "media_type": "movie", "position_ms": held * 60_000, "runtime_ms": 6_000_000, "updated": stamp})
    module = object.__new__(pmdb_mod.PUBLICMETADBModule)
    module.__dict__.update(vars(pmdb_adapter(server, Tmdb())))
    result = module.add("progress", [MOVIE])
    assert (len(posts(server)), result["count"], result["unresolved"]) == (sent, sent, [])
    assert result["skipped_keys"] == ([] if sent else ["tmdb:550"])
    assert result["confirmed_keys"] == (["tmdb:550"] if sent else [])


def test_publicmetadb_does_not_write_blind_when_the_check_fails(server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[int] = []

    def broken(*_a: Any, **_k: Any) -> Any:
        reads.append(1)
        raise RuntimeError("down")

    adapter = pmdb_adapter(server, Tmdb())
    monkeypatch.setattr(pmdb, "paged_items", broken)
    count, unresolved = pmdb.add(adapter, [MOVIE, EPISODE, {**MOVIE, "ids": {"tmdb": "551"}, "duration_ms": 6_000_000}])
    assert (count, len(reads), [row["hint"] for row in unresolved]) == (1, 1, ["target_state_or_write_failed"] * 2)


def test_publicmetadb_reads_nothing_extra_when_every_duration_is_known(server: Server) -> None:
    pmdb.add(pmdb_adapter(server, Tmdb()), [{**MOVIE, "duration_ms": 6_000_000}])
    assert [method for method, _path, _body in server.calls] == ["POST"]


@pytest.mark.parametrize("tmdb", [None, Tmdb({}), Tmdb(status=503)])
def test_publicmetadb_without_a_runtime_stays_unresolved(server: Server, tmdb: Tmdb | None) -> None:
    count, unresolved = pmdb.add(pmdb_adapter(server, tmdb), [MOVIE])
    assert (count, [row["hint"] for row in unresolved], posts(server)) == (0, ["missing_duration"], [])


def test_publicmetadb_names_season_and_episode_zero_so_an_existing_movie_is_updated(server: Server) -> None:
    movie = {**MOVIE, "duration_ms": 6_000_000}
    pmdb.add(pmdb_adapter(server, None), [movie])
    pmdb.add(pmdb_adapter(server, None), [movie, {**EPISODE, "duration_ms": 3_000_000}])
    single, batch = posts(server)
    assert [(i["media_type"], i["season"], i["episode"]) for i in (single, *batch["items"])] == [("movie", 0, 0), ("movie", 0, 0), ("tv", 1, 2)]


def test_the_playback_page_updates_an_existing_movie_the_same_way() -> None:
    payload, reason = _progress_payload_from_record({"media_type": "movie", "ids": {"tmdb": "550"}, "duration_seconds": 6000}, 60)
    assert reason == "" and payload is not None
    assert (payload["tmdb_id"], payload["season"], payload["episode"], payload["position_ms"]) == (550, 0, 0, 3_600_000)


@pytest.mark.parametrize("ids", [{"tmdb": "550"}, {"imdb": "tt0137523"}])
def test_the_length_the_target_already_has_wins_over_tmdb(server: Server, ids: dict[str, str]) -> None:
    minutes, tmdb = 60_000, Tmdb()
    item = {**MOVIE, "progress_percent": 60.0}
    adapter = with_tmdb(NuvioAdapter([]), tmdb)
    nuvio.add(adapter, [{**MOVIE, "duration_ms": 151 * minutes, "progress_at": EARLIER}])
    nuvio.add(adapter, [item])
    server.resume.append({"id": "r1", "tmdb_id": 550, "media_type": "movie", "position_ms": 65 * minutes, "runtime_ms": 151 * minutes, "updated": EARLIER})
    pmdb.add(pmdb_adapter(server, tmdb), [{**item, "ids": ids}])
    sent, stored = pushed(adapter)[-1], posts(server)[-1]
    assert (sent["position"], sent["duration"]) == (stored["position_ms"], stored["runtime_ms"]) == (5_436_000, 151 * minutes)
    assert tmdb.calls == []


def test_nuvio_finds_the_length_of_its_own_episode() -> None:
    tmdb = Tmdb()
    adapter = with_tmdb(NuvioAdapter([]), tmdb)
    nuvio.add(adapter, [{**EPISODE, "duration_ms": 3_000_000, "progress_percent": 10.0, "progress_at": EARLIER}])
    nuvio.add(adapter, [EPISODE])
    assert [(e["position"], e["duration"]) for e in pushed(adapter)] == [(300_000, 3_000_000), (1_500_000, 3_000_000)]
    assert tmdb.calls == []
