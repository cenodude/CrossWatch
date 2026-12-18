# CrossWatch test scripts
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest

SERVER = "http://silo.local:8090"
CREDS = {"server_url": SERVER, "access_token": "a", "refresh_token": "r", "profile_id": "p-1", "profile_name": "Alice", "user_id": "1"}

MOVIES_4K = [{"content_id": "movie-tmdb-200", "title": "Beta", "added_at": "2026-10-27T12:00:00Z"}]
MOVIES = [{"content_id": "movie-tmdb-100", "title": "Alpha", "added_at": "2026-10-27T12:00:00Z"}]
SERIES = [{"content_id": "series-tvdb-300", "title": "Gamma", "added_at": "2026-10-27T12:00:00Z"}]
EPISODES = [{"content_id": "episode-tvdb-300-1-1", "series_id": "series-tvdb-300", "season_number": 1, "episode_number": 1, "added_at": "2026-10-27T12:00:00Z"}]
BY_LIBRARY = {
    "1": {"movie": MOVIES, "series": [], "episode": []},
    "2": {"movie": [], "series": SERIES, "episode": EPISODES},
    "3": {"movie": MOVIES_4K, "series": [], "episode": []},
}


@dataclass
class ResponseStub:
    status_code: int = 200
    payload: Any = None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return "" if self.payload is None else "x"

    def json(self) -> Any:
        return self.payload


def _page(items: list[dict[str, Any]]) -> ResponseStub:
    return ResponseStub(200, {"items": items, "page": {"has_more": False}})


class FakeServer:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.libraries_status = 200
        self.detail_status: Any = 200

    def __call__(self, session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        params = kwargs.get("params") or {}
        self.calls.append(f"{method} {path}")
        if path == "/user/libraries":
            return ResponseStub(self.libraries_status, {"items": [{"id": "1", "name": "Movies", "type": "movies"},
                                                                  {"id": "2", "name": "Series", "type": "series"},
                                                                  {"id": "3", "name": "Movies 4K", "type": "movies"}]})
        if path.startswith("/catalog/items/"):
            row = {r["content_id"]: r for r in MOVIES + MOVIES_4K + SERIES + EPISODES}.get(path.rsplit("/", 1)[1])
            if self.detail_status != 200:
                return ResponseStub(200 if self.detail_status == "empty" else self.detail_status, {})
            return ResponseStub(200, row) if row else ResponseStub(404, {})
        if path == "/catalog":
            lid = params.get("library_id")
            rows = BY_LIBRARY[lid][params["type"]] if lid else {"movie": MOVIES + MOVIES_4K, "series": SERIES, "episode": EPISODES}[params["type"]]
            q = str(params.get("q") or "").lower()
            return _page([r for r in rows if q in str(r.get("title") or "").lower()] if q else rows)
        if path == "/progress":
            rows = [{"media_item_id": cid, "completed": True, "updated_at": "2026-10-27T18:00:00Z"}
                    for cid in ("movie-tmdb-100", "movie-tmdb-200", "episode-tvdb-300-1-1")]
            return _page(rows if params.get("status") == "completed" else [])
        raise AssertionError(f"unexpected {method} {path}")


@pytest.fixture()
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> Iterator[FakeServer]:
    from providers.sync.silo import _common

    fake = FakeServer()
    monkeypatch.setattr(_common, "request_with_auth", fake)
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    _common._LIBRARIES.clear()
    yield fake
    _common._LIBRARIES.clear()


def _adapter(**features: list[str]) -> Any:
    from providers.sync._mod_SILO import SILOModule

    block: dict[str, Any] = dict(CREDS)
    for feature, libs in features.items():
        block[feature] = {"libraries": libs}
    return SILOModule({"silo": block})


def test_no_whitelist_reads_everything_without_membership_calls(server: FakeServer) -> None:
    idx = _adapter().build_index("history")

    assert sorted(idx) == ["tmdb:100", "tmdb:200", "tvdb:300#s01e01"]
    assert "GET /user/libraries" not in server.calls


def test_history_whitelist_limits_index_and_writes(server: FakeServer) -> None:
    ad = _adapter(history=["1"], collection=["2"])

    assert sorted(ad.build_index("history")) == ["tmdb:100"]
    assert sorted(ad.build_index("collection")) == ["tvdb:300", "tvdb:300#s01e01"]
    assert sorted(ad.build_index("history")) == ["tmdb:100"]
    assert server.calls.count("GET /user/libraries") == 1

    res = ad.add("history", [{"type": "movie", "ids": {"tmdb": "200"}, "watched_at": "2026-10-27T19:00:00Z"}])
    assert res["count"] == 0 and res["unresolved_keys"] == ["tmdb:200"]
    assert res["unresolved"][0]["status"] == "not_in_library"


def test_failed_library_list_is_not_an_empty_scope(server: FakeServer) -> None:
    server.libraries_status = 500
    with pytest.raises(Exception, match="silo_libraries_http_500"):
        _adapter(history=["1"]).build_index("history")


def test_watcher_skips_sessions_outside_scrobble_libraries(server: FakeServer) -> None:
    from providers.scrobble.silo import watch

    class Dispatch:
        def needs_user_resolution(self) -> bool:
            return False

        def dispatch(self, ev: Any) -> bool:
            return True

    cfg = {"silo": {**CREDS, "scrobble": {"libraries": ["1"]}}}
    svc = watch.SiloWatchService(dispatcher=Dispatch(), cfg_provider=lambda: cfg)
    assert svc._outside_whitelist("movie-tmdb-200") is True
    assert svc._outside_whitelist("movie-tmdb-100") is False
    assert svc._create_session({"content_id": "movie-tmdb-200", "media_type": "movie"}, "s1") is None
    cfg["silo"]["scrobble"] = {"libraries": []}
    assert svc._outside_whitelist("movie-tmdb-200") is False


def test_watcher_checks_again_after_a_failed_library_check(server: FakeServer) -> None:
    from providers.scrobble.silo import watch

    class Dispatch:
        def needs_user_resolution(self) -> bool:
            return False

        def dispatch(self, ev: Any) -> bool:
            return True

    cfg = {"silo": {**CREDS, "scrobble": {"libraries": ["1"]}}}
    svc = watch.SiloWatchService(dispatcher=Dispatch(), cfg_provider=lambda: cfg)
    for broken in (503, "empty"):
        server.detail_status = broken
        assert svc._outside_whitelist("movie-tmdb-100", "s1") is True
        server.detail_status = 200
        assert svc._outside_whitelist("movie-tmdb-100", "s1") is False
        svc._outside.clear()


def test_sink_uses_route_libraries_before_connection_whitelist(server: FakeServer) -> None:
    from providers.scrobble._media_server import DeliveryError
    from providers.scrobble.silo.sink import SiloSink

    sink = SiloSink(cfg_provider=lambda: {"silo": dict(CREDS)})
    ad = _adapter(history=["3"])
    item = {"type": "movie", "ids": {"tmdb": "200"}}
    with pytest.raises(DeliveryError, match="unmatched_in_silo"):
        sink._deliver(ad, item, True, 100.0, {"libraries": ["1"], "all_copies": True}, 0)


def test_pair_libraries_override_reaches_named_instance(server: FakeServer) -> None:
    from cw_platform.orchestrator._pairs_utils import config_with_pair_libraries
    from cw_platform.provider_instances import build_provider_config_view
    from providers.sync._mod_SILO import SILOModule

    cfg = {"silo": {"instances": {"SILO-P01": {**CREDS, "history": {"libraries": ["1", "3"]}}}}}
    view = {**build_provider_config_view(cfg, "silo", "SILO-P01"), "_cw_provider_instance": "SILO-P01"}
    scoped = config_with_pair_libraries(view, {"libraries": {"SILO#SILO-P01": ["3"]}}, "history", ("SILO", "TRAKT"))

    assert sorted(SILOModule(view).build_index("history")) == ["tmdb:100", "tmdb:200"]
    assert sorted(SILOModule(scoped).build_index("history")) == ["tmdb:200"]


def test_missing_whitelisted_library_fails_instead_of_empty_scope(server: FakeServer) -> None:
    with pytest.raises(Exception, match="silo_whitelisted_library_missing"):
        _adapter(history=["1", "9"]).build_index("history")
    with pytest.raises(Exception, match="silo_whitelisted_library_missing"):
        _adapter(collection=["9"]).build_index("collection")


def test_run_catalog_is_released_at_sync_end_and_later_reads_use_the_snapshot(server: FakeServer) -> None:
    from cw_platform.log_context import log_run_id
    from cw_platform.memory_release import clear_caches
    from providers.sync.silo import _common

    ad = _adapter()
    token = log_run_id.set("run-1")
    try:
        lib = _common.library(ad)
        assert _common.library(ad) is lib
    finally:
        log_run_id.reset(token)
    reads = server.calls.count("GET /catalog")
    clear_caches()
    assert not _common._LIBRARIES

    again = _common.library(ad)
    assert server.calls.count("GET /catalog") == reads
    assert sorted(again.movies) == sorted(lib.movies) and sorted(again.episodes) == sorted(lib.episodes)
    assert not _common._LIBRARIES


def test_library_scope_loads_the_snapshot_once(server: FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    _common.library(ad)
    loads: list[int] = []
    load = _common._load_library
    monkeypatch.setattr(_common, "_load_library", lambda adapter: loads.append(1) or load(adapter))
    with _common.library_scope():
        assert _common.library(ad) is _common.library(ad)
    _common.library(ad)
    assert len(loads) == 2


def test_a_damaged_library_file_is_read_again_from_the_server(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    lib = _common.library(ad)
    data = _common.read_state(_common.LIBRARY_STATE, _common.account_scope(ad))
    data["episodes"] = {cid: {"season": 1} for cid in data["episodes"]}
    data["movies"] = {"movie-tmdb-100": "broken"}
    _common.write_state(_common.LIBRARY_STATE, _common.account_scope(ad), data)
    assert _common._load_library(ad) is None

    reads = server.calls.count("GET /catalog")
    again = _common.library(ad)
    assert server.calls.count("GET /catalog") > reads
    assert sorted(again.movies) == sorted(lib.movies) and sorted(again.episodes) == sorted(lib.episodes)


def test_in_libraries_checks_the_title_per_selected_library(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    assert _common.in_libraries(ad, "movie-tmdb-100", ["1"], feature="scrobble") is True
    assert _common.in_libraries(ad, "movie-tmdb-200", ["1"], feature="scrobble") is False
    assert _common.in_libraries(ad, "movie-tmdb-200", ["1", "3"], feature="scrobble") is True
    assert _common.in_libraries(ad, "episode-tvdb-300-1-1", ["2"], feature="scrobble") is True
    assert _common.in_libraries(ad, "episode-tvdb-300-1-1", ["1"], feature="scrobble") is False
    assert _common.in_libraries(ad, "movie-tmdb-404", ["1"], feature="scrobble") is False
    assert _common.in_libraries(ad, "movie-tmdb-404", [], feature="scrobble") is True


def test_library_check_reuses_the_details_found_by_the_lookup(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    item = {"type": "episode", "ids": {}, "show_ids": {"tvdb": "300"}, "series_title": "Gamma", "season": 1, "episode": 1}
    cid, _kind, anchor, seen = _common.find_item(ad, item, feature="scrobble")
    assert (cid, anchor) == ("episode-tvdb-300-1-1", "series-tvdb-300") and set(seen) == {cid, anchor}
    before = len(server.calls)
    assert _common.in_libraries(ad, anchor, ["2"], feature="scrobble", known=seen) is True
    assert not [c for c in server.calls[before:] if c.startswith("GET /catalog/items/")]
