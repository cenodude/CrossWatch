# tests/test_flicklist_history_cache.py
# CrossWatch - FlickList history cache, Up Next read, batch bisect and same-watch hook.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from providers.sync.flicklist import _common, _history


class Resp:
    def __init__(self, payload: Any, status: int = 200, headers: dict[str, str] | None = None) -> None:
        self.status_code = status
        self._payload = payload
        self.text = json.dumps(payload)
        self.headers = dict(headers or {})

    def json(self) -> Any:
        return self._payload


def movie(tmdb: int, when: str) -> dict[str, Any]:
    return {"id": tmdb * 10, "type": "movie", "title": f"Movie {tmdb}", "year": 2020, "season_number": None,
            "episode_number": None, "episode_name": None, "watched_at": when, "ids": {"tmdb": tmdb}}


class Server:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.calls: list[tuple[str, str, Any]] = []
        self.bad: set[int] = set()

    def __call__(self, adapter: Any, method: str, url: str, **kwargs: Any) -> Resp:
        params = kwargs.get("params") or {}
        body = kwargs.get("json")
        self.calls.append((method, url.rsplit("/api/v3", 1)[-1], dict(params) if params else body))
        if url == _common.URL_HISTORY and method == "GET":
            limit = int(params.get("limit") or 50)
            page = int(params.get("page") or 1)
            rows = sorted(self.rows, key=lambda r: (r["watched_at"], r["id"]), reverse=True)
            part = rows[(page - 1) * limit: page * limit]
            pages = (len(rows) + limit - 1) // limit
            return Resp(part, headers={"X-FlickList-Item-Count": str(len(rows)), "X-FlickList-Page-Count": str(pages)})
        if url == _common.URL_HISTORY and method == "POST":
            items = body["items"]
            misses = [{"ids": {"tmdb": 99999}} for item in items if item["ids"].get("tmdb") in self.bad]
            return Resp({"added": len(items) - len(misses), "existing": 0, "restored": 0, "not_found": misses})
        if url == _common.URL_UP_NEXT:
            return Resp(self.rows)
        if url in (_common.URL_WATCHED_SHOWS, _common.URL_WATCHED_MOVIES):
            return Resp([])
        return Resp({}, status=404)


@pytest.fixture
def env(monkeypatch, tmp_path):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    for name in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        monkeypatch.delenv(name, raising=False)
    server = Server([movie(1, "2026-01-01T10:00:00.000Z"), movie(2, "2026-01-02T10:00:00.000Z")])
    monkeypatch.setattr(_history, "flicklist_request", server)
    monkeypatch.setattr(_common, "flicklist_request", server)
    adapter = SimpleNamespace(config={"flicklist": {"user_id": "7", "history_per_page": 500}}, instance_id="default")
    return SimpleNamespace(server=server, adapter=adapter, path=tmp_path)


def gets(server: Server) -> list[Any]:
    return [params for method, path, params in server.calls if method == "GET" and path == "/sync/history"]


def test_unchanged_history_is_served_from_the_cache_after_one_probe(env):
    first = _history.build_index(env.adapter)
    env.server.calls.clear()

    assert _history.build_index(env.adapter) == first
    assert gets(env.server) == [{"page": 1, "limit": 500}]


@pytest.mark.parametrize("change", ["add_old", "remove", "add_new", "swap_same_count"])
def test_a_changed_first_page_reads_everything_again(env, change):
    env.server.rows.append(movie(9, "2025-06-01T10:00:00.000Z"))
    _history.build_index(env.adapter)
    if change == "add_old":
        env.server.rows.append(movie(3, "2019-01-01T10:00:00.000Z"))
    elif change == "remove":
        env.server.rows.pop(0)
    elif change == "add_new":
        env.server.rows[1] = movie(4, "2026-01-02T10:00:00.000Z")
    else:
        env.server.rows.pop()
        env.server.rows.append(movie(5, "2024-01-01T10:00:00.000Z"))
    env.server.calls.clear()

    out = _history.build_index(env.adapter)

    assert gets(env.server) == [{"page": 1, "limit": 500}, {"page": 1, "limit": 500}]
    assert len(out) == len(env.server.rows)


def test_own_writes_drop_the_cache(env):
    _history.build_index(env.adapter)
    assert list(env.path.glob("flicklist_history.cache.*.json"))

    _history.add(env.adapter, [{"type": "movie", "ids": {"tmdb": 5}, "watched_at": "2026-02-01T10:00:00Z"}])

    assert not list(env.path.glob("flicklist_history.cache.*.json"))



def test_caches_from_the_older_row_builder_are_read_again(env):
    import json

    _history.build_index(env.adapter)
    path = next(env.path.glob("flicklist_history.cache.*.json"))
    data = json.loads(path.read_text(encoding="utf-8"))
    path.write_text(json.dumps({**data, "schema": 2, "items": {"stale": {"type": "movie"}}}), encoding="utf-8")

    out = _history.build_index(env.adapter)

    assert "stale" not in out and len(out) == 2
    assert json.loads(path.read_text(encoding="utf-8"))["schema"] == _history.CACHE_SCHEMA

def test_foreign_caches_are_ignored(env):
    _history.build_index(env.adapter)
    other = SimpleNamespace(config={"flicklist": {"user_id": "8"}}, instance_id="default")
    env.server.calls.clear()
    _history.build_index(other)
    assert len(gets(env.server)) == 1


def test_the_cache_belongs_to_the_account_not_the_pair(env, monkeypatch):
    monkeypatch.setenv("CW_PAIR_KEY", "pair-a")
    _history.build_index(env.adapter)
    monkeypatch.setenv("CW_PAIR_KEY", "pair-b")
    env.server.calls.clear()
    _history.build_index(env.adapter)
    assert len(gets(env.server)) == 1

    _history.add(env.adapter, [{"type": "movie", "ids": {"tmdb": 5}, "watched_at": "2026-02-01T10:00:00Z"}])
    monkeypatch.setenv("CW_PAIR_KEY", "pair-a")
    assert not list(env.path.glob("flicklist_history.cache.*.json"))


def test_up_next_is_read_once_and_a_full_list_only_warns(env, monkeypatch):
    warnings = []
    monkeypatch.setattr(_common, "_warn", lambda feature, event, **fields: warnings.append(event))
    env.server.rows = [{"title": f"Show {n}", "media_type": "tv", "ids": {"tmdb": n}, "dropped": n == 3} for n in range(1, 101)]

    tokens = _common.dropped_show_tokens(env.adapter)

    assert [params for _, path, params in env.server.calls] == [{"limit": 100}]
    assert "tmdb:3" in tokens and "tmdb:4" not in tokens
    assert warnings == ["dropped_list_capped"]


def test_an_unmatched_not_found_only_fails_its_own_item(env):
    env.server.bad = {4}
    items = [{"type": "movie", "ids": {"tmdb": n}, "watched_at": "2026-02-01T10:00:00Z"} for n in range(1, 9)]

    result = _history.add(env.adapter, items)

    assert sorted(result["confirmed_keys"]) == sorted(f"tmdb:{n}" for n in range(1, 9) if n != 4)
    assert result["unresolved_keys"] == ["tmdb:4"]
    posts = [body for method, path, body in env.server.calls if method == "POST"]
    assert len(posts[0]["items"]) == 8 and len(posts) == 7


def test_a_single_write_never_sends_plays_again_to_bisect(env):
    from providers.sync._mod_common import single_write
    env.server.bad = {4}
    items = [{"type": "movie", "ids": {"tmdb": n}, "watched_at": "2026-02-01T10:00:00Z"} for n in range(1, 9)]

    with single_write():
        result = _history.add(env.adapter, items)

    assert result["confirmed_keys"] == [] and len(result["unresolved_keys"]) == 8
    assert len([body for method, path, body in env.server.calls if method == "POST"]) == 1


def test_without_a_resend_an_unmatched_echo_still_fails_the_batch():
    sent = [("tmdb:1", {"ids": {"tmdb": 1}}), ("tmdb:2", {"ids": {"tmdb": 2}})]
    yes, misses, _, _ = _common.classify_write(sent, {"added": 1, "not_found": [{"ids": {"tmdb": 9}}]})
    assert yes == [] and misses == ["tmdb:1", "tmdb:2"]
    yes, misses, rows, _ = _common.classify_write(sent[:1], {"added": 0, "not_found": [{"ids": {"tmdb": 9}}]})
    assert (yes, misses, rows[0]["status"]) == ([], ["tmdb:1"], "not_found")


def test_same_watch_merges_plays_inside_the_window(env):
    env.server.rows.append({"id": 77, "type": "episode", "title": "Show", "year": 2020, "season_number": 1, "episode_number": 2,
                            "episode_name": "Two", "watched_at": "2026-01-05T20:00:00.000Z", "ids": {"tmdb": 1396}})
    items = [
        {"type": "movie", "ids": {"tmdb": "1", "imdb": "tt1"}, "watched_at": "2026-01-01T16:00:00Z"},
        {"type": "movie", "ids": {"tmdb": "1"}, "watched_at": "2026-01-03T10:00:00Z"},
        {"type": "movie", "ids": {"tmdb": "1"}, "watched_at": "2026-01-03T12:00:00Z"},
        {"type": "episode", "show_ids": {"tmdb": 1396}, "season": 1, "episode": 2, "watched_at": "2026-01-05T21:00:00Z"},
        {"type": "episode", "show_ids": {"tmdb": 1396}, "season": 1, "episode": 3, "watched_at": "2026-01-05T21:00:00Z"},
    ]

    kept, merged = _history.same_watch_adds(env.adapter, items, 12 * 3600)

    assert merged == [items[0], items[2], items[3]]
    assert kept == [items[1], items[4]]
    assert _history.same_watch_adds(env.adapter, items, 0) == (items, [])


def test_module_exposes_the_hook_for_history_only(monkeypatch):
    from providers.sync import _mod_FLICKLIST as mod

    monkeypatch.setattr(mod.feat_history, "same_watch_adds", lambda adapter, items, window: ([], list(items)))
    assert mod.__VERSION__ == "1.5"
    assert mod.OPS.same_watch_adds({}, [{"a": 1}], feature="watchlist") == ([{"a": 1}], [])
    assert mod.OPS.same_watch_adds({}, [{"a": 1}], feature="history") == ([], [{"a": 1}])


def bisect_items(count: int = 8) -> list[dict[str, Any]]:
    return [{"type": "movie", "ids": {"tmdb": n}, "watched_at": "2026-02-01T10:00:00Z"} for n in range(1, count + 1)]


def test_bisect_reports_its_resends(env, monkeypatch):
    logged = []
    monkeypatch.setattr(_history, "_info", lambda feature, event, **fields: logged.append((event, fields)))
    env.server.bad = {4}
    _history.add(env.adapter, bisect_items())
    done = [fields for event, fields in logged if event == "write_done"][0]
    assert done.get("resends") == 6 and done.get("splits") == 3


def test_bisect_stops_at_its_budget(env, monkeypatch):
    monkeypatch.setattr(_common, "BISECT_MAX_RESENDS", 2)
    env.server.bad = {4}

    result = _history.add(env.adapter, bisect_items())

    posts = [body for method, path, body in env.server.calls if method == "POST"]
    assert len(posts) == 3
    assert sorted(result["confirmed_keys"]) == ["tmdb:1", "tmdb:2"]
    assert sorted(result["unresolved_keys"]) == [f"tmdb:{n}" for n in range(3, 9)]


def test_bisect_stops_when_the_run_is_cancelled(env, monkeypatch):
    monkeypatch.setattr(_common, "cancel_requested", lambda: True)
    env.server.bad = {4}

    result = _history.add(env.adapter, bisect_items())

    assert len([1 for method, _, _ in env.server.calls if method == "POST"]) == 1
    assert result["confirmed_keys"] == [] and len(result["unresolved_keys"]) == 8


def test_a_failed_resend_keeps_earlier_batches_and_names_the_failure(env, monkeypatch):
    monkeypatch.setattr(_common, "BULK_MAX", 4)
    env.server.bad = {6}
    real = env.server.__call__
    posts = []

    def flaky(adapter, method, url, **kwargs):
        if method == "POST":
            posts.append(1)
            if len(posts) == 3:
                raise TimeoutError("read timeout")
        return real(adapter, method, url, **kwargs)

    monkeypatch.setattr(_common, "flicklist_request", flaky)
    monkeypatch.setattr(_history, "flicklist_request", flaky)

    result = _history.add(env.adapter, bisect_items())

    assert sorted(result["confirmed_keys"]) == [f"tmdb:{n}" for n in (1, 2, 3, 4, 7, 8)]
    failed = {row["key"]: row for row in result["unresolved"]}
    assert {key: (row["status"], row["error"]) for key, row in failed.items()} == {
        "tmdb:5": ("resend_failed", "error:TimeoutError"), "tmdb:6": ("resend_failed", "error:TimeoutError")}


def test_many_unmatched_echoes_fail_the_batch_without_resends(env):
    env.server.bad = {1, 2, 3, 4, 5}

    result = _history.add(env.adapter, bisect_items())

    assert len([1 for method, _, _ in env.server.calls if method == "POST"]) == 1
    assert result["confirmed_keys"] == [] and len(result["unresolved_keys"]) == 8


def test_a_stray_echo_on_an_applied_single_item_is_confirmed():
    sent = [("tmdb:1", {"ids": {"tmdb": 1}})]
    yes, misses, _, counters = _common.classify_write(sent, {"added": 0, "existing": 1, "not_found": [{"ids": {"tmdb": 9}}]})
    assert (yes, misses, counters["stray_not_found"]) == (["tmdb:1"], [], 1)
