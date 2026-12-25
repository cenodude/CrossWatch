# CrossWatch test scripts
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest

SERVER = "http://silo.local:8090"
CREDS = {"server_url": SERVER, "access_token": "a", "refresh_token": "r", "profile_id": "p-1", "user_id": "1"}
MOVIE_PATH = "/mnt/media/movies/Alpha (2024)/Alpha (2024) [1080p].mkv"
EPISODE_PATH = "/mnt/media/tv/Gamma (2020)/Season 1/Gamma S01E01.mkv"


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
        self.sent: list[Any] = []
        self.completed: list[str] = ["movie-tmdb-100"]
        self.catalog = {
            "movie": [{"content_id": "movie-tmdb-100", "title": "Alpha", "year": 2024, "runtime": 100, "added_at": "2026-10-27T12:00:00Z"},
                      {"content_id": "movie-tmdb-101", "title": "Alpha copy", "year": 2024, "runtime": 100, "added_at": "2026-10-27T12:00:00Z"}],
            "series": [{"content_id": "series-tvdb-300", "title": "Gamma", "added_at": "2026-10-27T12:00:00Z"}],
            "episode": [{"content_id": "episode-tvdb-300-1-1", "series_id": "series-tvdb-300", "season_number": 1, "episode_number": 1,
                         "runtime": 45, "added_at": "2026-10-27T12:00:00Z"}],
        }
        self.paths = {"movie-tmdb-100": [MOVIE_PATH], "movie-tmdb-101": ["/other/place/Copy/Copy.mkv"], "episode-tvdb-300-1-1": [EPISODE_PATH]}
        self.detail_status = 200

    def __call__(self, session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        params = kwargs.get("params") or {}
        self.calls.append(f"{method} {path}")
        if path == "/catalog":
            return _page(self.catalog[params["type"]])
        if path.startswith("/catalog/items/"):
            cid = path.rsplit("/", 1)[1]
            if self.detail_status != 200:
                return ResponseStub(self.detail_status, {})
            return ResponseStub(200, {"content_id": cid, "versions": [{"file_path": p} for p in self.paths.get(cid, [])]})
        if path == "/progress":
            if params.get("status") == "completed":
                return _page([{"media_item_id": cid, "completed": True, "updated_at": "2026-10-27T18:00:00Z"} for cid in self.completed])
            return _page([])
        if method == "POST" and path == "/sync/progress":
            self.sent.append(kwargs["json"])
            for entry in kwargs["json"]["items"]:
                self.completed.append(entry["media_item_id"])
            return ResponseStub(200, {"items": [{"index": i, "media_item_id": e["media_item_id"], "status": "success"} for i, e in enumerate(kwargs["json"]["items"])]})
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


def _adapter(path_matching: bool = True) -> Any:
    from providers.sync._mod_SILO import SILOModule

    return SILOModule({"silo": dict(CREDS), "_cw_path_matching": path_matching})


def test_pair_toggle_allows_silo_with_other_media_servers() -> None:
    from cw_platform.path_matching import pair_enabled

    assert pair_enabled({"source": "SILO", "target": "PLEX", "path_matching": True})
    assert pair_enabled({"source": "JELLYFIN", "target": "SILO", "path_matching": True})
    assert not pair_enabled({"source": "SILO", "target": "TRAKT", "path_matching": True})


def test_history_index_carries_file_paths_only_when_enabled(server: FakeServer) -> None:
    assert "media_paths" not in _adapter(False).build_index("history")["tmdb:100"]
    assert not any(c.startswith("GET /catalog/items/") for c in server.calls)

    idx = _adapter(True).build_index("history")
    assert idx["tmdb:100"]["media_paths"] == [MOVIE_PATH]
    assert server.calls.count("GET /catalog/items/movie-tmdb-100") == 1
    _adapter(True).build_index("history")
    assert server.calls.count("GET /catalog/items/movie-tmdb-100") == 1


def test_failed_path_lookup_without_cache_fails_the_read(server: FakeServer) -> None:
    from providers.sync.silo import _common

    server.detail_status = 502
    with pytest.raises(_common.SiloSyncError, match="file_details_failed"):
        _adapter(True).build_index("history")


def test_write_resolves_by_path_when_ids_do_not_match(server: FakeServer) -> None:
    ad = _adapter(True)
    movie = {"type": "movie", "ids": {"imdb": "tt0999"}, "title": "Alpha", "media_paths": ["/data/films/Alpha (2024)/Alpha (2024) [1080p].mkv"],
             "watched_at": "2026-10-27T19:00:00Z"}
    episode = {"type": "episode", "show_ids": {"tmdb": "777"}, "season": 1, "episode": 1, "watched_at": "2026-10-27T19:00:00Z",
               "media_paths": ["/volume1/tv/Gamma (2020)/Season 1/Gamma S01E01.mkv"]}
    res = ad.add("history", [movie, episode])
    assert sorted(res["confirmed_keys"]) == ["imdb:tt0999", "tmdb:777#s01e01"]
    assert sorted(e["media_item_id"] for e in server.sent[0]["items"]) == ["episode-tvdb-300-1-1", "movie-tmdb-100"]

    plain = _adapter(False).add("history", [dict(movie, watched_at="2026-10-27T19:00:00Z")])
    assert plain["count"] == 0 and plain["unresolved_keys"] == ["imdb:tt0999"]


def test_conflicting_ids_and_ambiguous_paths_are_not_matched(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter(True)
    lib = _common.library(ad, feature="history")
    assert _common.resolve_item(ad, lib, {"type": "movie", "ids": {"tmdb": "555"}, "media_paths": [MOVIE_PATH]}, feature="history")[0] == ""
    assert _common.resolve_item(ad, lib, {"type": "movie", "ids": {"imdb": "tt5"}, "media_paths": [MOVIE_PATH]}, feature="history")[0] == "movie-tmdb-100"
    server.paths["movie-tmdb-101"] = [MOVIE_PATH]
    _common.forget_library(ad)
    _common.write_state(_common.FILES_STATE, _common.server_scope(ad), {})
    lib = _common.library(ad, feature="history")
    assert _common.resolve_item(ad, lib, {"type": "movie", "ids": {"imdb": "tt5"}, "media_paths": [MOVIE_PATH]}, feature="history")[0] == ""


def test_presence_uses_the_path_fallback(server: FakeServer) -> None:
    from providers.sync._mod_SILO import OPS

    item = {"type": "movie", "ids": {"imdb": "tt0999"}, "media_paths": ["/x/Alpha (2024)/Alpha (2024) [1080p].mkv"]}
    on = OPS.library_presence({"silo": dict(CREDS), "_cw_path_matching": True}, [item], feature="history")
    off = OPS.library_presence({"silo": dict(CREDS)}, [item], feature="history")
    assert on[0]["status"] == "present" and on[0]["item_id"] == "movie-tmdb-100"
    assert off[0]["status"] == "absent"


def test_progress_and_ratings_indexes_carry_file_paths(server: FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    real = server.__call__

    def extra(session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        params = kwargs.get("params") or {}
        if path == "/progress" and params.get("status") == "in_progress":
            return _page([{"media_item_id": "episode-tvdb-300-1-1", "completed": False, "position_seconds": 60.0, "duration_seconds": 2700}])
        if path == "/ratings":
            return _page([{"item_id": "movie-tmdb-100", "rating": 4}])
        return real(session, method, url, **kwargs)

    from providers.sync.silo import _common

    monkeypatch.setattr(_common, "request_with_auth", extra)
    ad = _adapter(True)
    assert ad.build_index("progress")["tvdb:300#s01e01"]["media_paths"] == [EPISODE_PATH]
    assert ad.build_index("ratings")["tmdb:100"]["media_paths"] == [MOVIE_PATH]


HOME_ONE = "/mnt/media/home/Lake 2019/Birthday.mkv"
HOME_TWO = "/mnt/media/home/Beach 2021/Birthday.mkv"
HOME_EPISODE = "/mnt/media/home/Family/Season 1/Family S01E01.mkv"


@pytest.fixture()
def local_server(server: FakeServer) -> FakeServer:
    stamp = "2026-10-27T12:00:00Z"
    server.catalog["movie"] += [{"content_id": cid, "title": "Birthday", "runtime": 10, "added_at": stamp} for cid in ("local-one", "local-two")]
    server.catalog["series"].append({"content_id": "local-show", "title": "Family", "added_at": stamp})
    server.catalog["episode"].append({"content_id": "local-ep", "series_id": "local-show", "series_title": "Family", "title": "One",
                                      "season_number": 1, "episode_number": 1, "runtime": 10, "added_at": stamp})
    server.paths.update({"local-one": [HOME_ONE], "local-two": [HOME_TWO], "local-ep": [HOME_EPISODE]})
    return server


def _plex_local(rk: str, path: str, **extra: Any) -> dict[str, Any]:
    return {"type": "movie", "title": "Birthday", "ids": {"plex": rk}, "media_paths": ["/data" + path.removeprefix("/mnt/media")],
            "watched": True, "watched_at": "2026-10-27T19:00:00Z", **extra}


def _plex_items() -> list[dict[str, Any]]:
    return [_plex_local("1", HOME_ONE), _plex_local("2", HOME_TWO), _plex_local("3", HOME_EPISODE, type="episode", season=1, episode=1, series_title="Family")]


LOCAL_KEYS = {"guid:silo:local-one", "guid:silo:local-two", "guid:silo:local-show#s01e01"}


def test_items_without_ids_are_written_by_path_and_read_back(local_server: FakeServer) -> None:
    res = _adapter(True).add("history", _plex_items())
    assert not res["unresolved_keys"]
    assert {e["media_item_id"] for batch in local_server.sent for e in batch["items"]} == {"local-one", "local-two", "local-ep"}

    idx = _adapter(True).build_index("history")
    assert set(idx) == LOCAL_KEYS | {"tmdb:100"}
    assert idx["guid:silo:local-one"]["media_paths"] == [HOME_ONE]
    assert set(_adapter(False).build_index("history")) == {"tmdb:100"}


def test_items_without_ids_need_a_usable_and_unique_path(local_server: FakeServer) -> None:
    from providers.sync.silo import _common

    local_server.paths["local-one"] = []
    local_server.paths["local-two"] = ["/Birthday.mkv"]
    local_server.completed += ["local-one", "local-two", "local-gone"]
    assert set(_adapter(True).build_index("history")) == {"tmdb:100"}

    _common.write_state(_common.FILES_STATE, _common.server_scope(_adapter(True)), {})
    local_server.paths["local-one"] = local_server.paths["local-two"] = [HOME_ONE]
    assert _adapter(True).add("history", [_plex_local("1", HOME_ONE)])["unresolved_keys"] == ["plex:1"]


def test_progress_and_ratings_include_items_without_ids(local_server: FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.silo import _common

    def extra(session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        if path == "/progress":
            return _page([{"media_item_id": cid, "completed": False, "position_seconds": 60.0, "duration_seconds": 600} for cid in ("local-one", "local-ep")])
        if path == "/ratings":
            return _page([{"item_id": "local-two", "rating": 8}, {"item_id": "local-show", "rating": 8}])
        return local_server(session, method, url, **kwargs)

    monkeypatch.setattr(_common, "request_with_auth", extra)
    assert set(_adapter(True).build_index("progress")) == {"guid:silo:local-one", "guid:silo:local-show#s01e01"}
    assert set(_adapter(True).build_index("ratings")) == {"guid:silo:local-two"}
    assert not _adapter(False).build_index("progress") and not _adapter(False).build_index("ratings")


class LocalSync:
    def __init__(self, server: FakeServer, monkeypatch: pytest.MonkeyPatch, base: Any, mode: str, silo_first: bool) -> None:
        from cw_platform.id_map import canonical_key
        from providers.sync._mod_SILO import OPS
        from test_orchestrator_dry_run_no_side_effects import FakeOps, _cfg, _install

        self.server = server
        self.plex = FakeOps("PLEX", {})
        self.removed: list[str] = []
        self.plex.features = lambda: {"history": True}
        self.plex.capabilities = lambda: {"features": {"history": True}, "index_semantics": "present"}
        self.plex.health = lambda *_a, **_kw: {"ok": True, "status": "ok", "features": {"history": True}}
        self.plex.remove = lambda cfg, items, **kw: self.removed.extend(canonical_key(i) for i in items) or {"ok": True, "count": 0}
        monkeypatch.setattr(type(OPS), "health", lambda *_a, **_kw: {"ok": True, "status": "ok", "features": {"history": True}})
        _install(monkeypatch, self.plex, self.plex, base / ".cw_state")
        monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"PLEX": self.plex, "SILO": OPS})
        self.cfg = _cfg(False)
        self.cfg["silo"] = dict(CREDS)
        self.cfg["sync"].update(enable_remove=True, include_observed_deletes=True, drop_guard=False)
        self.pair = self.cfg["pairs"][0]
        source, target = ("SILO", "PLEX") if silo_first else ("PLEX", "SILO")
        self.pair.update(source=source, target=target, mode=mode, path_matching=True, feature="history",
                         features={"history": {"enable": True, "add": True, "remove": True}})

    def seed(self, items: list[dict[str, Any]]) -> None:
        from cw_platform.id_map import canonical_key

        self.plex.index.update({canonical_key(i): i for i in items})

    def run(self) -> None:
        from cw_platform.orchestrator import Orchestrator

        assert not Orchestrator(self.cfg).run()["errors"]

    def sent(self) -> list[str]:
        return sorted(e["media_item_id"] for batch in self.server.sent for e in batch["items"])


@pytest.mark.parametrize("mode,silo_first", [("one-way", False), ("two-way", False), ("two-way", True)])
def test_plex_to_silo_writes_items_without_ids_once(local_server: FakeServer, config_base: Any, monkeypatch: pytest.MonkeyPatch,
                                                    mode: str, silo_first: bool) -> None:
    local_server.completed.clear()
    sync = LocalSync(local_server, monkeypatch, config_base, mode, silo_first)
    sync.seed(_plex_items())
    for _ in range(5):
        sync.run()
    assert sync.sent() == ["local-ep", "local-one", "local-two"]
    assert not sync.removed and not sync.plex.add_calls


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_silo_to_plex_sends_items_without_ids_and_real_unwatches(local_server: FakeServer, config_base: Any, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    local_server.completed[:] = ["local-one", "local-two", "local-ep"]
    sync = LocalSync(local_server, monkeypatch, config_base, mode, True)
    sync.run()
    sent = {str((i.get("show_ids") or i["ids"])["guid"]): i["media_paths"] for batch in sync.plex.add_calls for i in batch}
    assert sent == {"silo:local-one": [HOME_ONE], "silo:local-two": [HOME_TWO], "silo:local-show": [HOME_EPISODE]}

    sync.plex.index.clear()
    sync.seed(_plex_items())
    for _ in range(4):
        sync.run()
    assert not sync.removed and len(sync.plex.add_calls) == 1 and not local_server.sent
    local_server.completed.remove("local-one")
    sync.run()
    assert sync.removed == ["plex:1"]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
@pytest.mark.parametrize("silo_first", [False, True])
def test_switching_path_matching_off_and_on_removes_nothing(local_server: FakeServer, config_base: Any, monkeypatch: pytest.MonkeyPatch,
                                                            mode: str, silo_first: bool) -> None:
    local_server.completed[:] = ["local-one", "local-two", "local-ep"]
    sync = LocalSync(local_server, monkeypatch, config_base, mode, silo_first)
    sync.seed(_plex_items())
    for enabled in (True, True, False, False, True, True):
        sync.pair["path_matching"] = enabled
        sync.run()
    assert not sync.removed and not local_server.sent


@pytest.mark.parametrize("silo_first", [False, True])
def test_two_way_path_write_is_not_read_as_a_deletion(server: FakeServer, config_base: Any, monkeypatch: pytest.MonkeyPatch, silo_first: bool) -> None:
    server.completed.clear()
    sync = LocalSync(server, monkeypatch, config_base, "two-way", silo_first)
    sync.seed([_plex_local("1", MOVIE_PATH)])
    for _ in range(5):
        sync.run()
    assert sync.sent() == ["movie-tmdb-100"]
    assert not sync.removed and not sync.plex.add_calls
    server.completed.clear()
    sync.run()
    assert sync.removed == ["plex:1"]
