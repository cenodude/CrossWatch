# tests/test_floppy_cache.py
# CrossWatch - Floppy change-gated library and title history cache and same-watch tests.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from copy import deepcopy
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import capture_mode
from providers.sync.floppy import _common, _history


class Reply:
    def __init__(self, status: int, payload: Any) -> None:
        self.status_code = status
        self.payload = payload
        self.headers = {"Content-Type": "application/json"}
        self.text = "{}" if payload is None else "x"

    def json(self) -> Any:
        return self.payload


class Server:
    def __init__(self) -> None:
        self.activity: str | None = "2026-12-01T00:00:00+00:00"
        self.rows: dict[str, list[dict[str, Any]]] = {
            "media/movie": [{"item_id": "movie/tmdb/1", "id": 7, "consumption_id": 10, "status": 3, "end_date": "2026-11-01T20:00:00Z",
                             "updated_at": "2026-11-01T20:00:01Z",
                             "item": {"source": "tmdb", "media_id": "1", "media_type": "movie", "title": "Movie", "ids": {"imdb": "tt1"},
                                      "watch_providers": {"nl": ["x"] * 50}, "synopsis": "long"}}],
            "media/episode": [],
            "media/tv": [{"item_id": "tv/tmdb/2", "id": 8, "consumption_id": 20, "updated_at": "2026-11-02T20:00:01Z",
                          "item": {"source": "tmdb", "media_id": "2", "media_type": "tv", "library_media_type": "tv"}}],
            "media/anime": [{"item_id": "tv/tmdb/2", "id": 9, "consumption_id": 21, "updated_at": "2026-11-03T20:00:01Z",
                             "item": {"source": "tmdb", "media_id": "2", "media_type": "tv", "library_media_type": "anime"}}],
            "media/tv/tmdb/2/history": [{"consumption_id": 20, "end_date": "2026-11-02T20:00:00Z"}],
            "media/movie/tmdb/1/history": [{"consumption_id": 10, "end_date": "2026-11-01T20:00:00Z", "status": 3}],
            "media/tv/tmdb/2/1/1/history": [{"consumption_id": 30, "end_date": "2026-11-02T20:00:00Z"}],
            "lists": [{"id": 1, "name": "Watchlist"}],
            "playback/progress": [],
        }
        self.calls: list[tuple[str, str]] = []
        self.hook = None

    def request(self, method: str, url: str, **kwargs: Any) -> Reply:
        path = url.split("/api/v1/", 1)[1].strip("/")
        self.calls.append((method, path))
        if self.hook:
            self.hook(method, path)
        if method == "GET" and path == "library/activity":
            return Reply(200, {"last_activity": self.activity}) if self.activity else Reply(404, {"detail": "not found"})
        if method != "GET":
            return Reply(200, {"ok": True})
        rows = self.rows.get(path)
        if rows is None:
            return Reply(404, {"detail": "not found"})
        params = kwargs.get("params") or {}
        start, size = int(params.get("offset", 0)), int(params.get("limit", 200))
        return Reply(200, {"pagination": {"total": len(rows)}, "results": deepcopy(rows[start:start + size])})

    def reads(self, path: str) -> int:
        return sum(1 for method, called in self.calls if method == "GET" and called == path)


def adapter(server: Server, token: str = "token") -> Any:
    client = SimpleNamespace(api_base="http://floppy.local/api/v1", api_token=token, timeout=5, verify_ssl=False, session=server)
    return SimpleNamespace(config={}, instance_id="default", client=client)


@pytest.fixture
def server() -> Server:
    return Server()


def test_unchanged_library_is_read_from_the_cache(server):
    first = _common.paged(adapter(server), "media/movie")
    server.calls.clear()
    second = _common.paged(adapter(server), "media/movie")
    assert server.calls == [("GET", "library/activity")]
    assert second == first
    assert second[0]["item"] == {"source": "tmdb", "media_id": "1", "media_type": "movie", "title": "Movie", "ids": {"imdb": "tt1"}}


def test_cache_files_sit_where_clear_cache_removes_them(server, tmp_path):
    _common.paged(adapter(server), "media/movie")
    _common.api_post(adapter(server), "lists/1/items/bulk", json={"item_ids": [7]})
    _common.paged(adapter(server), "media/movie")
    read_titles(server, "media/movie/tmdb/1/history")
    files = [p for p in (tmp_path / "floppy_state").rglob("*") if p.is_file()]
    assert files and all(p.parent == tmp_path / "floppy_state" and p.name.startswith("floppy.") for p in files)


def read_titles(server, *paths):
    reader = adapter(server)
    with _common.history_cache(reader):
        _common.paged(reader, "media/movie")
        return [_common.paged(reader, path) for path in paths]


def history_files(tmp_path):
    return sorted(p.name for p in (tmp_path / "floppy_state").glob("floppy.history.*.json"))


def test_one_activity_check_serves_every_cached_read(server):
    first = read_titles(server, "media/movie/tmdb/1/history")
    server.calls.clear()
    assert read_titles(server, "media/movie/tmdb/1/history") == first
    assert server.calls == [("GET", "library/activity")]


def test_all_title_history_shares_one_file(server, tmp_path):
    for n in range(2, 6):
        server.rows["media/movie"].append({"item_id": f"movie/tmdb/{n}", "consumption_id": n, "updated_at": f"2026-11-0{n}T00:00:00Z",
                                           "item": {"source": "tmdb", "media_id": str(n), "media_type": "movie"}})
        server.rows[f"media/movie/tmdb/{n}/history"] = [{"consumption_id": 100 + n}]
    read_titles(server, *(f"media/movie/tmdb/{n}/history" for n in range(1, 6)))
    assert len(history_files(tmp_path)) == 1
    assert [p.name for p in (tmp_path / "floppy_state").glob("*.json") if not p.name.startswith(("floppy.history.", "floppy.list."))] == []


def test_unchanged_titles_keep_their_history_after_other_changes(server):
    read_titles(server, "media/movie/tmdb/1/history")
    server.activity = "2026-12-02T00:00:00+00:00"
    server.calls.clear()
    read_titles(server, "media/movie/tmdb/1/history")
    assert server.reads("media/movie") == 1
    assert server.reads("media/movie/tmdb/1/history") == 0


def test_changed_title_reads_its_history_again(server):
    read_titles(server, "media/movie/tmdb/1/history")
    server.activity = "2026-12-02T00:00:00+00:00"
    server.rows["media/movie"][0]["updated_at"] = "2026-12-02T00:00:00Z"
    server.rows["media/movie/tmdb/1/history"].append({"consumption_id": 11, "end_date": "2026-12-01T20:00:00Z"})
    rows = read_titles(server, "media/movie/tmdb/1/history")[0]
    assert [row["consumption_id"] for row in rows] == [10, 11]
    assert server.reads("media/movie/tmdb/1/history") == 2


def test_removed_titles_leave_the_file(server, tmp_path):
    server.rows["media/movie"].append({"item_id": "movie/tmdb/3", "consumption_id": 3, "updated_at": "2026-11-03T00:00:00Z",
                                       "item": {"source": "tmdb", "media_id": "3", "media_type": "movie"}})
    server.rows["media/movie/tmdb/3/history"] = [{"consumption_id": 103}]
    read_titles(server, "media/movie/tmdb/1/history", "media/movie/tmdb/3/history")
    server.activity = "2026-12-02T00:00:00+00:00"
    server.rows["media/movie"].pop(0)
    read_titles(server, "media/movie/tmdb/3/history")
    stored = json.loads((tmp_path / "floppy_state" / history_files(tmp_path)[0]).read_text("utf-8"))
    assert list(stored["titles"]) == ['["media/movie/tmdb/3/history",[]]']


def test_status_change_without_a_new_updated_at_reads_again(server):
    read_titles(server, "media/movie/tmdb/1/history")
    server.activity = "2026-12-02T00:00:00+00:00"
    server.rows["media/movie"][0]["status"] = 2
    read_titles(server, "media/movie/tmdb/1/history")
    assert server.reads("media/movie/tmdb/1/history") == 2


def test_lookups_outside_a_read_skip_the_file(server, tmp_path, monkeypatch):
    read_titles(server, "media/movie/tmdb/1/history")
    monkeypatch.setattr(_common, "_history_load", lambda owner: pytest.fail("write lookup loaded the history file"))
    writer = adapter(server)
    _common.paged(writer, "media/movie")
    _common.paged(writer, "media/movie/tmdb/1/history")
    assert server.reads("media/movie/tmdb/1/history") == 2


def test_titles_without_a_change_marker_are_never_stored(server, tmp_path):
    del server.rows["media/movie"][0]["updated_at"]
    read_titles(server, "media/movie/tmdb/1/history")
    read_titles(server, "media/movie/tmdb/1/history")
    assert server.reads("media/movie/tmdb/1/history") == 2
    assert history_files(tmp_path) == []


def test_history_without_a_library_read_is_never_stored(server, tmp_path):
    reader = adapter(server)
    with _common.history_cache(reader):
        _common.paged(reader, "media/movie/tmdb/1/history")
    assert history_files(tmp_path) == []


def test_history_read_after_a_write_is_never_stored(server):
    reader = adapter(server)
    with _common.history_cache(reader):
        _common.paged(reader, "media/movie")
        _common.api_post(reader, "media/movie/tmdb/1/watch", json={"end_date": "2026-12-01T20:00:00Z"})
        _common.paged(reader, "media/movie/tmdb/1/history")
    read_titles(server, "media/movie/tmdb/1/history")
    assert server.reads("media/movie/tmdb/1/history") == 2


def test_a_write_during_a_history_read_is_never_stored(server):
    reader = adapter(server)
    def write(method, path):
        if path == "media/movie/tmdb/1/history":
            server.hook = None
            _common.library_written(reader)
    with _common.history_cache(reader):
        _common.paged(reader, "media/movie")
        server.hook = write
        _common.paged(reader, "media/movie/tmdb/1/history")
    read_titles(server, "media/movie/tmdb/1/history")
    assert server.reads("media/movie/tmdb/1/history") == 2


def test_broken_history_file_reads_again(server, tmp_path):
    read_titles(server, "media/movie/tmdb/1/history")
    (tmp_path / "floppy_state" / history_files(tmp_path)[0]).write_text("{broken", "utf-8")
    assert read_titles(server, "media/movie/tmdb/1/history")[0][0]["consumption_id"] == 10
    assert server.reads("media/movie/tmdb/1/history") == 2


def test_failed_history_save_still_returns_rows(server, tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("disk full")
    monkeypatch.setattr(_common.os, "replace", fail)
    assert read_titles(server, "media/movie/tmdb/1/history")[0][0]["consumption_id"] == 10
    assert history_files(tmp_path) == []
    assert not list((tmp_path / "floppy_state").glob("*.tmp"))


def test_own_writes_delete_list_files(server, tmp_path):
    _common.paged(adapter(server), "media/movie")
    assert list((tmp_path / "floppy_state").glob("floppy.list.*.json"))
    _common.api_post(adapter(server), "lists/1/items/bulk", json={"item_ids": [7]})
    assert not list((tmp_path / "floppy_state").glob("floppy.list.*.json"))


@pytest.mark.parametrize("path", ["media/movie", "media/episode", "media/movie/tmdb/1/history"])
def test_old_cache_files_are_removed_by_any_cached_read(server, tmp_path, path):
    state = tmp_path / "floppy_state"
    state.mkdir()
    for name in ("floppy.cache.abc.123.json", "floppy.cache.abc.stamp"):
        (state / name).write_text("{}", "utf-8")
    _common.paged(adapter(server), path)
    assert not list(state.glob("floppy.cache.*"))


def test_old_cache_files_are_checked_once_per_folder(server, tmp_path, monkeypatch):
    _common.paged(adapter(server), "media/movie")
    monkeypatch.setattr(_common, "_drop_files", lambda pattern: pytest.fail(f"scanned again for {pattern}"))
    _common.paged(adapter(server), "media/movie")


def test_library_change_reads_again(server):
    _common.paged(adapter(server), "media/movie")
    server.activity = "2026-12-02T00:00:00+00:00"
    server.rows["media/movie"][0]["status"] = 4
    assert _common.paged(adapter(server), "media/movie")[0]["status"] == 4
    assert server.reads("media/movie") == 2


def test_own_writes_drop_the_cache_even_without_a_new_stamp(server):
    _common.paged(adapter(server), "media/movie")
    writer = adapter(server)
    _common.api_post(writer, "lists/1/items/bulk", json={"item_ids": [7]})
    server.calls.clear()
    _common.paged(writer, "media/movie")
    assert server.calls == [("GET", "media/movie")]
    _common.paged(adapter(server), "media/movie")
    assert server.reads("media/movie") == 2


def test_failed_writes_still_drop_the_cache(server):
    _common.paged(adapter(server), "media/movie")
    def fail(method, path):
        if method == "PATCH":
            raise ConnectionError("lost")
    server.hook = fail
    with pytest.raises(ConnectionError):
        _common.api_patch(adapter(server), "media/movie/tmdb/1", json={"score": 5})
    server.hook = None
    _common.paged(adapter(server), "media/movie")
    assert server.reads("media/movie") == 2


def test_a_write_during_a_read_is_never_cached(server):
    reader = adapter(server)
    def write(method, path):
        if path == "media/movie":
            server.hook = None
            _common.library_written(reader)
    server.hook = write
    _common.paged(reader, "media/movie")
    _common.paged(adapter(server), "media/movie")
    assert server.reads("media/movie") == 2


def test_servers_without_activity_are_never_cached(server, tmp_path):
    server.activity = None
    _common.paged(adapter(server), "media/movie")
    _common.paged(adapter(server), "media/movie")
    assert server.reads("media/movie") == 2
    assert not list((tmp_path / "floppy_state").rglob("*.json"))


def test_capture_reads_skip_the_cache(server, tmp_path):
    with capture_mode.capture("FLOPPY"):
        _common.paged(adapter(server), "media/movie")
    assert not list((tmp_path / "floppy_state").rglob("*.json"))
    assert ("GET", "library/activity") not in server.calls


@pytest.mark.parametrize("path", ["lists", "playback/progress"])
def test_lists_and_playback_are_always_read(server, path):
    _common.paged(adapter(server), path)
    _common.paged(adapter(server), path)
    assert server.reads(path) == 2
    assert ("GET", "library/activity") not in server.calls


def test_each_account_has_its_own_cache(server):
    _common.paged(adapter(server, "one"), "media/movie")
    _common.paged(adapter(server, "two"), "media/movie")
    assert server.reads("media/movie") == 2


def test_history_reads_are_cached_per_query(server):
    for _ in range(2):
        reader = adapter(server)
        with _common.history_cache(reader):
            _common.paged(reader, "media/tv")
            _common.paged(reader, "media/anime")
            _common.paged(reader, "media/tv/tmdb/2/1/1/history", params={"library_media_type": "anime"})
            _common.paged(reader, "media/tv/tmdb/2/1/1/history")
    assert server.reads("media/tv/tmdb/2/1/1/history") == 2


def test_anime_bucket_history_follows_the_anime_row(server):
    def read():
        reader = adapter(server)
        with _common.history_cache(reader):
            _common.paged(reader, "media/tv")
            _common.paged(reader, "media/anime")
            _common.paged(reader, "media/tv/tmdb/2/1/1/history", params={"library_media_type": "anime"})
            _common.paged(reader, "media/tv/tmdb/2/1/1/history")
    read()
    server.activity = "2026-12-02T00:00:00+00:00"
    server.rows["media/anime"][0]["updated_at"] = "2026-12-02T00:00:00Z"
    server.calls.clear()
    read()
    assert server.calls.count(("GET", "media/tv/tmdb/2/1/1/history")) == 1


def test_broken_cache_files_read_again(server, tmp_path):
    _common.paged(adapter(server), "media/movie")
    for file in (tmp_path / "floppy_state").rglob("*.json"):
        file.write_text('{"schema": 1, "rows": [1]}', "utf-8")
    assert _common.paged(adapter(server), "media/movie")[0]["item_id"] == "movie/tmdb/1"
    assert server.reads("media/movie") == 2


def test_rewatch_history_comes_from_the_cache(server, monkeypatch):
    monkeypatch.setattr(_history, "_rewatches_enabled", lambda adapter: True)
    first = _history.build_index(adapter(server))
    server.calls.clear()
    assert _history.build_index(adapter(server)) == first
    assert server.calls == [("GET", "library/activity")]


def _play(watched_at, **ids):
    return {"type": "movie", "ids": ids or {"tmdb": "1"}, "watched_at": watched_at}


@pytest.fixture
def plays(monkeypatch):
    rows = {"movie:tmdb:1@1": {**_play("2026-11-01T20:00:00Z", tmdb="1", imdb="tt1")}}
    monkeypatch.setattr(_history, "build_index", lambda adapter: rows)
    return rows


def test_same_watch_skips_plays_inside_the_window(plays):
    near, far = _play("2026-11-02T06:00:00Z"), _play("2026-11-02T09:00:00Z")
    assert _history.same_watch_adds(None, [near, far], 12 * 3600) == ([far], [near])


def test_same_watch_matches_any_shared_id(plays):
    item = _play("2026-11-01T21:00:00Z", imdb="tt1")
    assert _history.same_watch_adds(None, [item], 12 * 3600) == ([], [item])


def test_same_watch_merges_duplicates_inside_one_batch(plays):
    plays.clear()
    first, second = _play("2026-11-05T20:00:00Z"), _play("2026-11-05T22:00:00Z")
    assert _history.same_watch_adds(None, [second, first], 12 * 3600) == ([first], [second])


def test_same_watch_only_applies_to_history():
    from providers.sync._mod_FLOPPY import OPS

    items = [_play("2026-11-01T20:00:00Z")]
    assert OPS.same_watch_adds({}, items, feature="ratings") == (items, [])
