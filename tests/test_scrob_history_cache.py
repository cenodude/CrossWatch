# tests/test_scrob_history_cache.py
# CrossWatch - Scrob history cache, same-watch hook, native watchlist and lookup memo.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.scrob import _common, _history, _watchlist

REAL_REQUEST = _common.scrob_request


def response(status: int, payload: Any) -> SimpleNamespace:
    return SimpleNamespace(status_code=status, text="{}" if payload is not None else "", json=lambda: payload)


def play(ident: int, watched_at: str, tmdb: int = 550) -> dict[str, Any]:
    return {"id": ident, "completed": True, "play_count": 1, "watched_at": watched_at, "user_id": 1,
            "media": {"id": tmdb + 1, "tmdb_id": tmdb, "type": "movie", "title": f"Movie {tmdb}", "overview": "long text", "user_rating": 7}}


class Server:
    def __init__(self, rows: list[dict[str, Any]], page_size: int = 2) -> None:
        self.rows = rows
        self.page_size = page_size
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.routes: dict[tuple[str, str], Any] = {}

    def __call__(self, adapter: Any, method: str, path: str, **kwargs: Any) -> SimpleNamespace:
        self.calls.append((method, path, kwargs))
        if (method, path) in self.routes:
            return self.routes[(method, path)]
        if method == "GET" and path == "history":
            page = kwargs["params"]["page"]
            start = (page - 1) * self.page_size
            return response(200, {"results": self.rows[start:start + self.page_size], "page": page,
                                  "total_results": len(self.rows), "total_pages": max(1, -(-len(self.rows) // self.page_size))})
        return response(200, {})

    def history_calls(self) -> int:
        return sum(1 for method, path, _ in self.calls if (method, path) == ("GET", "history"))


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    fake = Server([play(3, "2026-12-03T20:00:00", 552), play(2, "2026-12-02T20:00:00", 551), play(1, "2026-12-01T20:00:00")])
    for module in (_common, _history, _watchlist):
        monkeypatch.setattr(module, "scrob_request", fake)
    return fake


def adapter() -> SimpleNamespace:
    return SimpleNamespace(config={"scrob": {"server_url": "http://host:7330", "username": "u", "watchlist_name": "Watchlist"}},
                           instance_id="default")


def test_unchanged_history_is_served_from_cache_after_one_probe(server: Server) -> None:
    first = _history.build_index(adapter())
    assert server.history_calls() == 2
    server.calls.clear()
    assert _history.build_index(adapter()) == first
    assert server.history_calls() == 1


def test_cache_keeps_only_identity_and_watch_fields(server: Server) -> None:
    rows = _common.history_rows(adapter(), feature="history")
    assert "user_id" not in rows[0]
    assert set(rows[0]["media"]) == {"id", "tmdb_id", "type", "title"}


@pytest.mark.parametrize("change", ["new_play", "deleted_play", "same_count_new_top"])
def test_changed_history_is_read_again(server: Server, change: str) -> None:
    _history.build_index(adapter())
    if change == "new_play":
        server.rows.insert(0, play(4, "2026-12-04T20:00:00"))
    elif change == "deleted_play":
        server.rows.pop(1)
    else:
        server.rows[0] = play(5, "2026-12-05T20:00:00")
    server.calls.clear()
    index = _history.build_index(adapter())
    assert server.history_calls() > 1
    assert {row["_scrob_history_id"] for row in index.values()} == {str(row["id"]) for row in server.rows}


def test_own_history_writes_drop_the_cache_and_status_drops_keep_it(server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_common, "scrob_request_with_auth", lambda *a, **kw: response(200, {}))
    path = _common._history_path(_common._history_owner(adapter()))
    _history.build_index(adapter())
    assert path.exists()
    assert path.parent == _common.STATE_DIR and path.name.startswith("scrob.history.")
    REAL_REQUEST(adapter(), "POST", "history/drop/show", json={"show_id": 1})
    REAL_REQUEST(adapter(), "GET", "history", params={"page": 1})
    assert path.exists()
    REAL_REQUEST(adapter(), "POST", "history", json={})
    assert not path.exists()


def test_write_during_a_full_read_keeps_the_cache_empty(server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    real = _common.paged_get

    def racing(*args: Any, **kwargs: Any) -> Any:
        rows = real(*args, **kwargs)
        _common.history_written(adapter())
        return rows

    monkeypatch.setattr(_common, "paged_get", racing)
    assert len(_common.history_rows(adapter(), feature="history")) == 3
    assert not _common._history_path(_common._history_owner(adapter())).exists()


def test_broken_cache_rows_count_as_a_miss(server: Server) -> None:
    path = _common._history_path(_common._history_owner(adapter()))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"schema": 1, "owner": "%s", "count": 3, "rows": [1, 2, 3]}' % _common._history_owner(adapter()), "utf-8")
    assert len(_common.history_rows(adapter(), feature="history")) == 3


def test_instances_of_one_account_share_the_cache(server: Server) -> None:
    other = adapter()
    other.instance_id = "second"
    assert _common._history_owner(other) == _common._history_owner(adapter())


def test_failed_full_read_never_writes_a_cache(server: Server) -> None:
    server.routes[("GET", "history")] = response(503, {"detail": "down"})
    with pytest.raises(_common.ScrobError):
        _history.build_index(adapter())
    assert not _common._history_path(_common._history_owner(adapter())).exists()


def test_same_watch_skips_plays_within_the_window_only(server: Server) -> None:
    items = [{"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-12-01T23:00:00Z"},
             {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-12-03T23:00:00Z"},
             {"type": "movie", "ids": {"tmdb": "999"}, "watched_at": "2026-12-01T20:30:00Z"}]
    kept, merged = _history.same_watch_adds(adapter(), items, 12 * 3600)
    assert merged == [items[0]]
    assert kept == items[1:]


def test_same_watch_merges_duplicates_inside_one_batch(server: Server) -> None:
    items = [{"type": "episode", "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1, "watched_at": "2026-11-01T20:00:00Z"},
             {"type": "episode", "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1, "watched_at": "2026-11-01T22:00:00Z"}]
    kept, merged = _history.same_watch_adds(adapter(), items, 12 * 3600)
    assert kept == [items[0]] and merged == [items[1]]


def test_same_watch_matches_on_any_shared_id(server: Server) -> None:
    server.rows = [{"id": 9, "completed": True, "play_count": 1, "watched_at": "2026-11-01T20:00:00",
                    "media": {"id": 3, "tmdb_id": 63056, "type": "episode", "season_number": 1, "episode_number": 1,
                              "show_tmdb_id": 1399, "show_tvdb_id": 121361}}]
    item = {"type": "episode", "show_ids": {"tvdb": "121361"}, "season": 1, "episode": 1, "watched_at": "2026-11-01T22:00:00Z"}
    assert _history.same_watch_adds(adapter(), [item], 12 * 3600) == ([], [item])


def test_missing_watchlist_uses_the_native_scrob_watchlist(server: Server) -> None:
    server.routes[("GET", "lists")] = response(200, {"lists": []})
    server.routes[("GET", "lists/watchlist")] = response(200, {"id": 4, "name": "Watchlist", "is_watchlist": True, "items": []})
    server.routes[("POST", "lists/4/items")] = response(201, {"id": 1})
    result = _watchlist.add(adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert result["confirmed_keys"]
    assert ("POST", "lists") not in [(method, path) for method, path, _ in server.calls]


def test_old_server_without_native_watchlist_creates_a_plain_list(server: Server) -> None:
    server.routes[("GET", "lists")] = response(200, {"lists": []})
    server.routes[("GET", "lists/watchlist")] = response(400, {"detail": "bad request"})
    server.routes[("POST", "lists")] = response(201, {"id": 6, "name": "Watchlist"})
    server.routes[("POST", "lists/6/items")] = response(201, {"id": 1})
    assert _watchlist.add(adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])["confirmed_keys"]


def test_existing_plain_watchlist_is_kept(server: Server) -> None:
    server.routes[("GET", "lists")] = response(200, {"lists": [{"id": 3, "name": "Watchlist"}]})
    server.routes[("POST", "lists/3/items")] = response(201, {"id": 1})
    assert _watchlist.add(adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])["confirmed_keys"]
    assert all(path != "lists/watchlist" for _, path, _ in server.calls)


def test_broken_native_watchlist_fails_instead_of_creating_a_second_list(server: Server) -> None:
    server.routes[("GET", "lists")] = response(200, {"lists": []})
    server.routes[("GET", "lists/watchlist")] = response(500, {"detail": "boom"})
    result = _watchlist.add(adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert not result["confirmed_keys"]
    assert ("POST", "lists") not in [(method, path) for method, path, _ in server.calls]
