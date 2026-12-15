# tests/test_tmdb_sync_ids.py
# CrossWatch - TMDb sync id lookups through the shared metadata cache and strict account reads.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.metadata import _meta_TMDB
from providers.sync.tmdb import _common
from providers.sync.tmdb import _ratings as ratings
from providers.sync.tmdb import _watchlist as watchlist


@pytest.fixture
def lookups(monkeypatch):
    calls: list[tuple[str, dict[str, Any]]] = []
    answers = {
        "movie/862/external_ids": {"imdb_id": "tt0114709", "tvdb_id": None},
        "tv/1399/external_ids": {"imdb_id": "tt0944947", "tvdb_id": 121361},
        "find/tt0114709": {"movie_results": [{"id": 862}], "tv_results": []},
    }

    def request(self, url, q, **_kw):
        path = url.split("/3/", 1)[1]
        calls.append((path, dict(q)))
        return answers.get(path, {})

    monkeypatch.setattr(_meta_TMDB.TmdbProvider, "_request_json", request)
    return calls


def adapter(raw_cfg: dict[str, Any] | None = None, client: Any = None) -> Any:
    prog = SimpleNamespace(tick=lambda *a, **kw: None, done=lambda **kw: None)
    return SimpleNamespace(raw_cfg=raw_cfg or {}, cfg=SimpleNamespace(api_key="sync-key"), client=client, progress_factory=lambda _f: prog)


def test_ids_are_looked_up_once_for_every_reader(lookups, monkeypatch):
    first = _common.external_ids(adapter(), 862, media_type="movie")
    monkeypatch.setenv("CW_PAIR_KEY", "other_pair")
    second = _common.external_ids(adapter(), 862, media_type="movie")
    assert first == second == {"imdb": "tt0114709"}
    assert [path for path, _ in lookups] == ["movie/862/external_ids"]


def test_show_ids_include_tvdb(lookups):
    ids: dict[str, Any] = {"tmdb": 1399}
    _common.enrich_ids_dict(adapter(), ids, media_type="tv", tmdb_id=1399)
    assert ids == {"tmdb": 1399, "imdb": "tt0944947", "tvdb": "121361"}


def test_metadata_key_is_used_when_set(lookups):
    _common.external_ids(adapter({"tmdb": {"api_key": "metadata-key"}}), 862, media_type="movie")
    assert lookups[0][1]["api_key"] == "metadata-key"


def test_sync_key_is_used_without_a_metadata_key(lookups):
    _common.external_ids(adapter({"tmdb": {"api_key": ""}}), 862, media_type="movie")
    assert lookups[0][1]["api_key"] == "sync-key"


def test_write_lookups_use_the_shared_cache(lookups):
    item = {"type": "movie", "ids": {"imdb": "tt0114709"}}
    assert _common.resolve_tmdb_id(adapter(), item, want="movie") == 862
    assert _common.resolve_tmdb_id(adapter(), item, want="movie") == 862
    assert lookups == [("find/tt0114709", {"external_source": "imdb_id", "api_key": "sync-key"})]


def test_failed_lookups_leave_ids_alone(monkeypatch):
    def fail(self, url, q, **_kw):
        raise RuntimeError("down")

    monkeypatch.setattr(_meta_TMDB.TmdbProvider, "_request_json", fail)
    ids: dict[str, Any] = {"tmdb": 862}
    _common.enrich_ids_dict(adapter(), ids, media_type="movie", tmdb_id=862)
    assert ids == {"tmdb": 862}


class Resp:
    def __init__(self, payload: Any) -> None:
        self.status_code = 200
        self.text = "x"
        self.payload = payload

    def json(self) -> Any:
        return self.payload


class Client:
    BASE = "https://api.themoviedb.org/3"

    def __init__(self, *reads: dict[str, Any]) -> None:
        self.reads = list(reads)
        self.calls: list[str] = []

    def account_id(self) -> str:
        return "1"

    def _user_params(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        return dict(extra or {})

    def get(self, url: str, params: Any = None) -> Resp:
        path = url.split("/account/1/", 1)[1]
        page = int(params["page"])
        self.calls.append(f"{path}#{page}")
        nth = sum(1 for call in self.calls if call == f"{path}#1") - 1
        pages = self.reads[min(nth, len(self.reads) - 1)]
        found = pages.get(f"{path}#{page}")
        return Resp(found if found is not None else {"total_pages": 0, "total_results": 0, "results": []})


def movie(n: int) -> dict[str, Any]:
    return {"id": n, "title": f"M{n}", "rating": 7}


@pytest.fixture(autouse=True)
def _offline(monkeypatch):
    for mod in (watchlist, ratings):
        monkeypatch.setattr(mod, "enrich_ids_dict", lambda *a, **kw: None)


def two_pages(second: dict[str, Any]) -> dict[str, Any]:
    return {"watchlist/movies#1": {"total_pages": 2, "total_results": 3, "results": [movie(1), movie(2)]}, "watchlist/movies#2": second}


COMPLETE = two_pages({"total_pages": 2, "total_results": 3, "results": [movie(3)]})
SHORT = two_pages({"total_pages": 2, "total_results": 3, "results": []})


def test_complete_pages_are_read_once():
    client = Client(COMPLETE)
    idx = watchlist.build_index(adapter(client=client))
    assert len(idx) == 3
    assert client.calls == ["watchlist/movies#1", "watchlist/movies#2", "watchlist/tv#1"]


def test_a_steady_count_gap_is_accepted_after_one_reread():
    client = Client(SHORT)
    idx = watchlist.build_index(adapter(client=client))
    assert len(idx) == 2
    assert client.calls.count("watchlist/movies#1") == 2


def test_a_reread_that_comes_back_complete_is_used():
    client = Client(two_pages({"total_pages": 2, "total_results": 3, "results": [movie(2)] * 2}), COMPLETE)
    assert len(watchlist.build_index(adapter(client=client))) == 3


@pytest.mark.parametrize("reads", [
    (SHORT, {"watchlist/movies#1": {"total_pages": 2, "total_results": 3, "results": [movie(1), movie(4)]}, "watchlist/movies#2": SHORT["watchlist/movies#2"]}),
    (SHORT, {"watchlist/movies#1": {"total_pages": 1, "total_results": 4, "results": [movie(1), movie(2)]}}),
    (two_pages({"total_pages": 2, "total_results": 3, "results": [movie(2)] * 2}),),
])
def test_a_gap_that_moves_or_repeats_rows_fails_the_read(reads):
    with pytest.raises(RuntimeError, match="incomplete"):
        watchlist.build_index(adapter(client=Client(*reads)))


@pytest.mark.parametrize("second", [
    {"total_pages": 2, "total_results": 4, "results": [movie(3), movie(4)]},
    {"total_pages": 2, "total_results": 3, "results": ["bad"]},
    {"total_pages": 2, "results": [movie(3)]},
])
def test_shifted_or_broken_pages_fail_the_read(second):
    with pytest.raises(RuntimeError):
        watchlist.build_index(adapter(client=Client(two_pages(second))))


def test_ratings_use_the_same_reread():
    steady = {"rated/movies#1": {"total_pages": 1, "total_results": 2, "results": [movie(1)]}}
    moved = {"rated/movies#1": {"total_pages": 1, "total_results": 2, "results": [movie(2)]}}
    assert len(ratings.build_index(adapter(client=Client(steady)))) == 1
    with pytest.raises(RuntimeError, match="incomplete"):
        ratings.build_index(adapter(client=Client(steady, moved)))
