# tests/test_silo_cache_gates.py
# CrossWatch - Silo catalog and file caches refresh on run changes, unknown items and changed files, never by age
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest

from cw_platform.log_context import log_run_id

SERVER = "http://silo.local:8090"
CREDS = {"server_url": SERVER, "access_token": "a", "refresh_token": "r", "profile_id": "p-1", "user_id": "1"}
MOVIE_PATH = "/mnt/media/movies/Alpha (2024)/Alpha (2024).mkv"
OVERLAY = {"resolution": "1080p", "codec_video": "h264"}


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


def _catalog_reply(rows: list[dict[str, Any]], params: dict[str, Any], undated_first: bool = False) -> ResponseStub:
    if params.get("sort") == "-added_at":
        top = sorted(rows, key=lambda r: str(r.get("added_at") or ""), reverse=True)[:1]
        if undated_first:
            top = [{"content_id": "undated", "added_at": None}]
        return ResponseStub(200, {"items": top, "total": len(rows), "page": {"has_more": False}})
    return ResponseStub(200, {"items": rows, "page": {"has_more": False}})


class FakeServer:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.movies: list[dict[str, Any]] = [
            {"content_id": "movie-tmdb-100", "title": "Alpha", "year": 2024, "added_at": "2026-10-27T12:00:00Z", "overlay_summary": dict(OVERLAY)},
        ]
        self.admin_status = 200
        self.admin_left_out: set[str] = set()
        self.admin_without_paths: set[str] = set()
        self.admin_fail_after: int | None = None
        self.catalog_status = 200
        self.undated_first = False
        self.details: dict[str, Any] = {}

    def __call__(self, session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        params = kwargs.get("params") or {}
        self.calls.append((method, path, params))
        if path == "/catalog":
            if self.catalog_status != 200:
                return ResponseStub(self.catalog_status, {"type": "about:blank"})
            return _catalog_reply({"movie": self.movies, "series": [], "episode": []}[params["type"]], params, self.undated_first)
        if path == "/admin/catalog/items":
            done = self.count("/admin/catalog/items") - 1
            if self.admin_status != 200 or (self.admin_fail_after is not None and done >= self.admin_fail_after):
                return ResponseStub(self.admin_status if self.admin_status != 200 else 500, {"type": "about:blank"})
            return _page([{"content_id": cid, "versions": [] if cid in self.admin_without_paths else [{"file_path": MOVIE_PATH}]}
                          for cid in params["content_ids"] if cid not in self.admin_left_out])
        if path.startswith("/catalog/items/"):
            cid = path.rsplit("/", 1)[1]
            return ResponseStub(200, self.details.get(cid, {"content_id": cid, "versions": [{"file_path": MOVIE_PATH, "video_tracks": [{"width": 1920}]}]}))
        raise AssertionError(f"unexpected {method} {path}")

    def count(self, prefix: str) -> int:
        return sum(1 for _m, p, _q in self.calls if p.startswith(prefix))

    def reads(self) -> int:
        return sum(1 for _m, p, q in self.calls if p == "/catalog" and "sort" not in q)

    def checks(self) -> int:
        return sum(1 for _m, p, q in self.calls if p == "/catalog" and "sort" in q)


@pytest.fixture()
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> Iterator[FakeServer]:
    from providers.sync.silo import _common

    fake = FakeServer()
    monkeypatch.setattr(_common, "request_with_auth", fake)
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    _common._LIBRARIES.clear()
    yield fake
    _common._LIBRARIES.clear()


def _adapter(**extra: Any) -> Any:
    from providers.sync._mod_SILO import SILOModule

    return SILOModule({"silo": {**CREDS, **extra}})


def test_catalog_is_read_once_per_run(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    token = log_run_id.set("run-1")
    try:
        _common.library(ad, need=["movie-tmdb-555"])
        _common.library(ad, need=["movie-tmdb-777"])
        assert server.reads() == 3
    finally:
        log_run_id.reset(token)
    token = log_run_id.set("run-2")
    try:
        _common.library(ad)
        assert server.reads() == 6
    finally:
        log_run_id.reset(token)


def test_catalog_outside_runs_rereads_only_for_new_unknown_items(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    _common.library(ad)
    _common.library(ad, need=["movie-tmdb-100"])
    assert server.reads() == 3

    lib = _common.library(ad, need=["movie-tmdb-555"])
    assert server.reads() == 3 and server.checks() == 3 and lib.unknown == {"movie-tmdb-555"}
    _common.library(ad, need=["movie-tmdb-555", "movie-tmdb-100"])
    assert server.reads() == 3 and server.checks() == 3

    server.movies.append({"content_id": "movie-tmdb-777", "title": "New", "added_at": "2026-12-01T00:00:00Z"})
    lib = _common.library(ad, need=["movie-tmdb-777"])
    assert server.reads() == 6 and server.checks() == 4 and "movie-tmdb-777" in lib.movies and lib.unknown == {"movie-tmdb-555"}


def _movie(tmdb: str) -> dict[str, Any]:
    return {"type": "movie", "ids": {"tmdb": tmdb}}


def test_resolver_rereads_once_per_batch_outside_runs(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    _common.library(ad)
    server.movies.append({"content_id": "movie-tmdb-777", "title": "New", "added_at": "2026-12-01T00:00:00Z"})

    res = _common.FreshResolver(ad, "history")
    found = [res.resolve(_movie(t))[0] for t in ("900", "777", "901", "902")]
    assert found == ["", "movie-tmdb-777", "", ""]
    assert server.reads() == 6

    again = _common.FreshResolver(ad, "history")
    assert [again.resolve(_movie(t))[0] for t in ("900", "901", "902", "100")] == ["", "", "", "movie-tmdb-100"]
    assert server.reads() == 6


def test_new_sessions_and_watched_marks_recheck_a_remembered_miss(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    _common.library(ad, need=["movie-tmdb-777"])
    assert server.reads() == 3
    _common.library(ad, need=["movie-tmdb-777"])
    assert server.reads() == 3
    server.movies.append({"content_id": "movie-tmdb-777", "title": "New", "added_at": "2026-12-01T00:00:00Z"})
    lib = _common.library(ad, need=["movie-tmdb-777"], recheck=True)
    assert server.reads() == 6 and "movie-tmdb-777" in lib.movies and not lib.unknown

    checks = server.checks()
    _common.FreshResolver(ad, "scrobble").resolve(_movie("778"))
    _common.FreshResolver(ad, "scrobble").resolve(_movie("778"))
    assert server.reads() == 6 and server.checks() == checks + 6
    server.movies.append({"content_id": "movie-tmdb-778", "title": "Newer", "added_at": "2026-12-02T00:00:00Z"})
    assert _common.FreshResolver(ad, "history").resolve(_movie("778"))[0] == "movie-tmdb-778"
    assert server.reads() == 9


def test_resolver_skips_the_check_right_after_a_cold_read(server: FakeServer) -> None:
    from providers.sync.silo import _common

    res = _common.FreshResolver(_adapter(), "watchlist")
    assert res.resolve(_movie("900"))[0] == ""
    assert server.reads() == 3 and server.checks() == 0


def test_catalog_check_ignores_rows_without_an_added_date(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    lib = _common.library(ad)
    server.undated_first = True
    assert _common.catalog_moved(ad, lib) is False
    server.movies.append({"content_id": "movie-tmdb-902", "title": "Undated new"})
    assert _common.catalog_moved(ad, lib) is True


def test_resolver_never_rereads_inside_a_run(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    token = log_run_id.set("run-1")
    try:
        _common.library(ad)
        server.movies.append({"content_id": "movie-tmdb-777", "title": "New", "added_at": "2026-12-01T00:00:00Z"})
        res = _common.FreshResolver(ad, "history")
        assert res.resolve(_movie("777"))[0] == ""
        assert server.reads() == 3
    finally:
        log_run_id.reset(token)


def test_writes_and_presence_find_titles_added_after_the_last_read(server: FakeServer) -> None:
    from providers.sync.silo import _common
    from providers.sync.silo._presence import presence

    ad = _adapter()
    _common.library(ad)
    server.movies.append({"content_id": "movie-tmdb-777", "title": "New", "added_at": "2026-12-01T00:00:00Z"})

    out = presence(ad, [_movie("777"), _movie("900")], feature="history")
    assert [o["status"] for o in out] == ["present", "absent"]
    assert server.reads() == 6


def test_unknown_items_are_kept_across_rereads(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    _common.library(ad, need=["movie-tmdb-555"])
    _common.library(ad, need=["movie-tmdb-777"])
    assert server.reads() == 3 and server.checks() == 3
    for _ in range(3):
        _common.library(ad, need=["movie-tmdb-555"])
        _common.library(ad, need=["movie-tmdb-777"])
    assert server.reads() == 3 and server.checks() == 3


def test_file_details_adopt_overlay_then_refetch_only_when_files_change(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    scope = _common.server_scope(ad)
    _common.write_state(_common.FILES_STATE, scope, {"movie-tmdb-100": {"stamp": "2026-10-27T12:00:00Z", "at": 1, "media": {"resolution": "1080"}, "paths": [MOVIE_PATH]}})
    lib = _common.library(ad)
    rows = [("movie-tmdb-100", _common.file_stamp(lib, "movie-tmdb-100"))]

    out = _common.file_details(ad, rows, feature="collection", strict=True)
    assert out["movie-tmdb-100"]["media"] == {"resolution": "1080"} and server.count("/catalog/items/") == 0
    assert _common.read_state(_common.FILES_STATE, scope)["movie-tmdb-100"]["overlay"] == _common.overlay_of({"overlay_summary": OVERLAY})

    _common.file_details(ad, rows, feature="collection", strict=True)
    assert server.count("/catalog/items/") == 0

    server.movies[0]["overlay_summary"] = {"resolution": "2160p", "codec_video": "hevc"}
    _common.forget_library(ad)
    lib = _common.library(ad)
    _common.file_details(ad, [("movie-tmdb-100", _common.file_stamp(lib, "movie-tmdb-100"))], feature="collection", strict=True)
    assert server.count("/catalog/items/") == 1


def test_admin_paths_batch_only_missing_items(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter(role="admin")
    lib = _common.library(ad)

    assert _common.paths_for(ad, lib, ["movie-tmdb-100"], feature="history") == {"movie-tmdb-100": [MOVIE_PATH]}
    assert _common.paths_for(ad, lib, ["movie-tmdb-100"], feature="history") == {"movie-tmdb-100": [MOVIE_PATH]}
    admin = [q for _m, p, q in server.calls if p == "/admin/catalog/items"]
    assert len(admin) == 1 and admin[0]["content_ids"] == ["movie-tmdb-100"] and admin[0]["include_file_paths"] == "true"
    assert server.count("/catalog/items/") == 0


def test_admin_cached_paths_still_fetch_media_info(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter(role="admin")
    lib = _common.library(ad)
    _common.paths_for(ad, lib, ["movie-tmdb-100"], feature="history")

    out = _common.file_details(ad, [("movie-tmdb-100", _common.file_stamp(lib, "movie-tmdb-100"))], feature="collection", strict=True)
    assert out["movie-tmdb-100"]["paths"] == [MOVIE_PATH] and "media" in out["movie-tmdb-100"]
    assert server.count("/catalog/items/") == 1


def test_admin_paths_send_only_left_out_items_to_item_details(server: FakeServer) -> None:
    from providers.sync.silo import _common

    server.movies.append({"content_id": "movie-tmdb-200", "title": "Beta", "added_at": "2026-10-28T12:00:00Z"})
    server.admin_left_out = {"movie-tmdb-200"}
    ad = _adapter(role="admin")
    lib = _common.library(ad)
    both = ["movie-tmdb-100", "movie-tmdb-200"]

    assert _common.paths_for(ad, lib, both, feature="history") == {"movie-tmdb-100": [MOVIE_PATH], "movie-tmdb-200": [MOVIE_PATH]}
    assert server.count("/catalog/items/movie-tmdb-200") == 1 and server.count("/catalog/items/movie-tmdb-100") == 0
    _common.paths_for(ad, lib, both, feature="history")
    assert server.count("/admin/catalog/items") == 1 and server.count("/catalog/items/") == 1


def test_admin_paths_keep_good_batches_when_a_later_batch_fails(monkeypatch: pytest.MonkeyPatch, server: FakeServer) -> None:
    from providers.sync.silo import _common

    monkeypatch.setattr(_common, "ADMIN_ITEMS_BATCH", 1)
    server.movies.append({"content_id": "movie-tmdb-200", "title": "Beta", "added_at": "2026-10-28T12:00:00Z"})
    server.movies.append({"content_id": "movie-tmdb-300", "title": "Gamma", "added_at": "2026-10-29T12:00:00Z"})
    server.admin_fail_after = 1
    ad = _adapter(role="admin")
    lib = _common.library(ad)

    out = _common.paths_for(ad, lib, ["movie-tmdb-100", "movie-tmdb-200", "movie-tmdb-300"], feature="history")
    assert all(out[cid] == [MOVIE_PATH] for cid in ("movie-tmdb-100", "movie-tmdb-200", "movie-tmdb-300"))
    assert server.count("/admin/catalog/items") == 2
    assert server.count("/catalog/items/movie-tmdb-100") == 0
    assert server.count("/catalog/items/movie-tmdb-200") == 1 and server.count("/catalog/items/movie-tmdb-300") == 1


def test_items_without_ids_are_looked_up_once_per_catalog_read(server: FakeServer) -> None:
    from providers.sync.silo import _common

    server.movies.append({"content_id": "local-abc", "title": "Home Video", "added_at": "2026-10-28T12:00:00Z"})
    server.details["local-abc"] = {"content_id": "local-abc"}
    ad = _adapter()
    lib = _common.library(ad)
    _common.ensure_details(ad, lib, ["local-abc"], feature="history")
    _common.ensure_details(ad, lib, ["local-abc"], feature="history")
    assert server.count("/catalog/items/local-abc") == 1

    assert "local-abc" not in _common.read_state("details", _common.server_scope(ad))

    server.details["local-abc"] = {"content_id": "local-abc", "tmdb_id": 55}
    _common.forget_library(ad)
    lib = _common.library(ad)
    _common.ensure_details(ad, lib, ["local-abc"], feature="history")
    assert server.count("/catalog/items/local-abc") == 2 and lib.movies["local-abc"]["ids"]["tmdb"] == "55"


def test_admin_rows_without_paths_fall_back_to_item_details(server: FakeServer) -> None:
    from providers.sync.silo import _common

    server.admin_without_paths = {"movie-tmdb-100"}
    ad = _adapter(role="admin")
    lib = _common.library(ad)
    assert _common.paths_for(ad, lib, ["movie-tmdb-100"], feature="history") == {"movie-tmdb-100": [MOVIE_PATH]}
    assert server.count("/catalog/items/movie-tmdb-100") == 1


def test_broken_detail_reply_is_not_cached_as_empty(server: FakeServer) -> None:
    from providers.sync.silo import _common

    server.movies.append({"content_id": "movie-imdb-tt0000042", "title": "Old Match", "added_at": "2026-10-28T12:00:00Z"})
    server.details["movie-imdb-tt0000042"] = "<html>proxy error</html>"
    ad = _adapter()
    lib = _common.library(ad)
    _common.ensure_details(ad, lib, ["movie-imdb-tt0000042"], feature="history")
    assert "movie-imdb-tt0000042" not in _common.read_state("details", _common.server_scope(ad))
    server.details["movie-imdb-tt0000042"] = {"content_id": "movie-imdb-tt0000042", "tmdb_id": 42}
    _common.ensure_details(ad, lib, ["movie-imdb-tt0000042"], feature="history")
    assert lib.movies["movie-imdb-tt0000042"]["ids"]["tmdb"] == "42"


def test_cached_ids_follow_the_catalog_row(server: FakeServer) -> None:
    from providers.sync.silo import _common

    server.movies.append({"content_id": "movie-imdb-tt0000042", "title": "Old Match", "added_at": "2026-10-28T12:00:00Z"})
    server.details["movie-imdb-tt0000042"] = {"content_id": "movie-imdb-tt0000042", "tmdb_id": 41}
    ad = _adapter()
    lib = _common.library(ad)
    _common.ensure_details(ad, lib, ["movie-imdb-tt0000042"], feature="history")
    assert lib.movies["movie-imdb-tt0000042"]["ids"]["tmdb"] == "41"

    server.details["movie-imdb-tt0000042"] = {"content_id": "movie-imdb-tt0000042", "tmdb_id": 42}
    server.movies[-1]["added_at"] = "2026-12-01T00:00:00Z"
    _common.forget_library(ad)
    lib = _common.library(ad)
    assert "tmdb" not in lib.movies["movie-imdb-tt0000042"]["ids"]
    _common.ensure_details(ad, lib, ["movie-imdb-tt0000042"], feature="history")
    assert lib.movies["movie-imdb-tt0000042"]["ids"]["tmdb"] == "42"
    assert server.count("/catalog/items/movie-imdb-tt0000042") == 2


def test_failed_catalog_recheck_leaves_the_item_unresolved(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    _common.library(ad)
    server.catalog_status = 500
    res = _common.FreshResolver(ad, "watchlist")
    assert res.resolve(_movie("900"))[0] == ""
    assert res.resolve(_movie("100"))[0] == "movie-tmdb-100"


@pytest.mark.parametrize("role,status", [("admin", 403), ("user", 200)])
def test_paths_fall_back_to_item_details(server: FakeServer, role: str, status: int) -> None:
    from providers.sync.silo import _common

    server.admin_status = status
    ad = _adapter(role=role)
    lib = _common.library(ad)

    assert _common.paths_for(ad, lib, ["movie-tmdb-100"], feature="history") == {"movie-tmdb-100": [MOVIE_PATH]}
    assert server.count("/catalog/items/movie-tmdb-100") == 1
    assert server.count("/admin/catalog/items") == (1 if role == "admin" else 0)


def test_item_ids_cache_has_no_age_and_skips_empty_answers(server: FakeServer) -> None:
    from providers.sync.silo import _common

    ad = _adapter()
    scope = _common.server_scope(ad)
    _common.write_state("details", scope, {"local-old": {"ids": {"tmdb": "42"}, "at": 1}})
    server.details["local-new"] = {"content_id": "local-new"}

    assert _common.item_ids(ad, "local-old", feature="history") == {"tmdb": "42"}
    assert _common.item_ids(ad, "local-new", feature="history") == {}
    assert _common.item_ids(ad, "local-new", feature="history") == {}
    assert server.count("/catalog/items/local-old") == 0
    assert server.count("/catalog/items/local-new") == 2
    assert "local-new" not in _common.read_state("details", scope)
