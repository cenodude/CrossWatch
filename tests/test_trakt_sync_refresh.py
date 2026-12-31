# tests/test_trakt_sync_refresh.py
# CrossWatch - Trakt same-watch window, activity-gated reads, write sizes and status hints
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform.config_base import DEFAULT_CFG, apply_migration_overrides
from cw_platform.orchestrator._chunking import effective_chunk_size
from cw_platform.orchestrator._same_watch import REASON, split_same_watch
from cw_platform.reason_catalog import outcome_text
from providers.sync import _mod_TRAKT
from providers.sync.trakt import _collection, _common, _history, _progress, _watchlist

HOUR = 3600
WINDOW = 12 * HOUR


def movie(tmdb, watched_at, **ids):
    return {"type": "movie", "ids": {"tmdb": str(tmdb), **ids}, "watched_at": watched_at, "_cw_rewatch_sync": True}


def episode(show_ids, season, number, watched_at):
    return {"type": "episode", "show_ids": show_ids, "season": season, "episode": number, "ids": {},
            "watched_at": watched_at, "_cw_rewatch_sync": True}


@pytest.fixture
def trakt_history(monkeypatch):
    stored = {}
    monkeypatch.setattr(_history, "_load_cache_doc", lambda: {"items": stored})
    return stored


def test_plays_within_twelve_hours_of_a_trakt_play_are_the_same_watch(trakt_history):
    trakt_history["tmdb:1@1"] = movie(1, "2026-04-03T21:06:00.000Z", imdb="tt1")
    trakt_history["tmdb:5#s01e02@1"] = episode({"tmdb": "5", "imdb": "tt5"}, 1, 2, "2026-06-15T21:45:00.000Z")
    near = movie(1, "2026-04-03T21:03:00Z")
    later = movie(1, "2026-04-04T10:00:00Z")
    other_id = movie(9, "2026-04-03T21:00:00Z", imdb="tt1")
    same_episode = episode({"imdb": "tt5"}, 1, 2, "2026-06-15T21:58:00Z")
    next_episode = episode({"tmdb": "5"}, 1, 3, "2026-06-15T22:40:00Z")

    kept, merged = _history.same_watch_adds([near, later, other_id, same_episode, next_episode], WINDOW)

    assert merged == [near, other_id, same_episode]
    assert kept == [later, next_episode]


def test_two_new_plays_of_one_title_in_a_batch_keep_only_the_first(trakt_history):
    trakt_history["tmdb:2@1"] = movie(2, "2026-01-01T20:00:00Z")
    first, second = movie(3, "2026-02-01T20:00:00Z"), movie(3, "2026-02-01T23:00:00Z")

    kept, merged = _history.same_watch_adds([second, first], WINDOW)

    assert kept == [first]
    assert merged == [second]


def test_undated_plays_and_an_empty_trakt_history_pass_through(trakt_history):
    undated = movie(1, "unknown")
    assert _history.same_watch_adds([undated], WINDOW) == ([undated], [])
    trakt_history["tmdb:1@1"] = movie(1, "2026-01-01T20:00:00Z")
    assert _history.same_watch_adds([undated], WINDOW) == ([undated], [])


def test_trakt_ops_use_the_twelve_hour_window_for_history_only(trakt_history):
    trakt_history["tmdb:1@1"] = movie(1, "2026-01-01T20:00:00Z")
    play = movie(1, "2026-01-01T23:00:00Z")
    ops = _mod_TRAKT._TraktOPS()
    assert ops.same_watch_adds({}, [play], feature="history") == ([], [play])
    assert ops.same_watch_adds({}, [play], feature="watchlist") == ([play], [])


def test_pair_split_skips_plays_trakt_already_has_from_the_stored_index(tmp_path, monkeypatch):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "pair-trakt")
    _history._save_cache_doc({"tmdb:1151272@1775250360": movie(1151272, "2026-04-03T21:06:00.000Z")}, "2026-04-03T21:06:00.000Z")
    play, fresh = movie(1151272, "2026-04-03T21:03:00Z"), movie(42, "2026-04-03T21:03:00Z")
    info, events = [], []
    ctx = SimpleNamespace(state_store=SimpleNamespace(base_path=tmp_path, pair_scope="pair-trakt"),
                          emit=lambda event, **fields: events.append(event), emit_info=info.append)

    kept, skipped = split_same_watch(ctx, _mod_TRAKT.OPS, {}, "history", [play, fresh], event_mode=True,
                                     call=lambda fn, cfg: fn(cfg), provider="TRAKT", instance="default",
                                     prefilter=lambda ops, cfg, feature, items: list(items))

    assert kept == [fresh]
    assert skipped == [(play, REASON)]
    assert info == ["[i] History to TRAKT: 1 play not added, same watch within 12 hours of a play TRAKT already has"]
    assert "history:skipped" in events


def test_user_settings_ask_for_the_browsing_section(monkeypatch):
    seen = {}

    def request(session, method, url, **kwargs):
        seen.update(kwargs)
        return SimpleNamespace(status_code=200, text="{}", json=lambda: {"browsing": {"watch_only_once": True}})

    monkeypatch.setattr(_common, "request_with_retries", request)
    monkeypatch.setattr(_common, "_SETTINGS_MEMO", {})
    adapter = SimpleNamespace(client=SimpleNamespace(session=None), cfg=SimpleNamespace(timeout=1, max_retries=1), config={})
    monkeypatch.setattr(_common, "headers_for_adapter", lambda adapter: {"Authorization": "Bearer test"})

    assert _common.watch_only_once(adapter) is True
    assert seen["params"] == {"extended": "browsing"}


def test_last_activities_are_memoized_per_account(monkeypatch):
    calls = []

    def request(session, method, url, headers: Any = None, **kwargs):
        calls.append(headers["Authorization"])
        body = {"all": headers["Authorization"]}
        return SimpleNamespace(status_code=200, text="{}", json=lambda: body)

    monkeypatch.setattr(_common, "request_with_retries", request)
    monkeypatch.setattr(_common, "_ACT_MEMO", {})
    first = {"trakt-api-key": "app", "Authorization": "Bearer one"}
    second = {"trakt-api-key": "app", "Authorization": "Bearer two"}

    assert _common.fetch_last_activities(None, first) == {"all": "Bearer one"}
    assert _common.fetch_last_activities(None, second) == {"all": "Bearer two"}
    assert _common.fetch_last_activities(None, first) == {"all": "Bearer one"}
    assert calls == ["Bearer one", "Bearer two"]


@pytest.mark.parametrize("method,status,kept", [
    ("GET", 200, True),
    ("POST", 420, True),
    ("POST", 201, False),
    ("DELETE", 204, False),
])
def test_a_successful_write_forgets_the_memoized_activities(monkeypatch, method, status, kept):
    monkeypatch.setattr(_common, "_ACT_MEMO", {("app", "Bearer one"): (9e18, {"all": "old"})})
    response = SimpleNamespace(request=SimpleNamespace(method=method), status_code=status)

    _common.forget_activities_after_write(response)

    assert bool(_common._ACT_MEMO) is kept


def test_trakt_client_session_clears_activities_after_writes():
    client = _mod_TRAKT.TRAKTModule({"trakt": {"client_id": "app", "access_token": "token"}}, connect=False).client

    assert _common.forget_activities_after_write in client.session.hooks["response"]


@pytest.mark.parametrize("status,hint,title", [
    (420, "trakt_limit", "Trakt account limit reached"),
    (423, "trakt_account_locked", "Trakt account locked"),
    (426, "trakt_vip_required", "Trakt VIP required"),
    (500, "http:500", "Provider service error"),
])
def test_trakt_write_failures_get_specific_reasons(status, hint, title):
    assert _common.status_hint(status) == hint
    text = outcome_text(hint)
    assert text is not None and text[0] == title


def _adapter():
    return SimpleNamespace(config={"trakt": {}}, cfg=SimpleNamespace(timeout=1, max_retries=0),
                           client=SimpleNamespace(session=None))


def _activities(**sections):
    return {name: dict(fields) for name, fields in sections.items()}


def test_unchanged_watchlist_activity_reuses_the_shadow(monkeypatch):
    acts = _activities(watchlist={"updated_at": "w"}, movies={"watchlisted_at": "m"}, shows={"watchlisted_at": "s"},
                       seasons={"watchlisted_at": None}, episodes={"watchlisted_at": None})
    stamps = ["w", "m", "s", None, None]
    monkeypatch.setattr(_watchlist, "fetch_last_activities", lambda *a, **k: acts)
    monkeypatch.setattr(_watchlist, "update_watermarks_from_last_activities", lambda acts: {})
    monkeypatch.setattr(_watchlist, "headers_for_adapter", lambda adapter: {})
    monkeypatch.setattr(_watchlist, "_shadow_load", lambda: {"ts": 0, "items": {"tmdb:1": {"type": "movie"}}, "stamps": stamps, "dated": True})
    monkeypatch.setattr(_watchlist, "request_with_retries", lambda *a, **k: pytest.fail("watchlist was read again"))

    assert _watchlist.build_index(_adapter()) == {"tmdb:1": {"type": "movie"}}

    acts["movies"]["watchlisted_at"] = "moved"
    calls = []

    def request(*args, **kwargs):
        calls.append(kwargs["params"])
        return SimpleNamespace(status_code=200, headers={"X-Pagination-Page-Count": "1"}, json=lambda: [], text="[]")

    monkeypatch.setattr(_watchlist, "request_with_retries", request)
    saved = []
    monkeypatch.setattr(_watchlist, "_shadow_save", lambda etag, items, stamps=None: saved.append(stamps))
    _watchlist.build_index(_adapter())
    assert calls and saved == [["w", "moved", "s", None, None]]


def test_unchanged_collection_activity_reuses_the_shadow(monkeypatch):
    acts = _activities(movies={"collected_at": "m"}, episodes={"collected_at": "e"})
    monkeypatch.setattr(_collection, "fetch_last_activities", lambda *a, **k: acts)
    monkeypatch.setattr(_collection, "update_watermarks_from_last_activities", lambda acts: {})
    monkeypatch.setattr(_collection, "headers_for_adapter", lambda adapter: {})
    shadow = {"ts": 0, "items": {"tmdb:1": {"type": "movie"}}, "bucket_items": {"media": {"tmdb:1": {"type": "movie"}}},
              "etags": {}, "stamps": ["m", "e"]}
    monkeypatch.setattr(_collection, "_shadow_load", lambda: shadow)
    monkeypatch.setattr(_collection, "request_with_retries", lambda *a, **k: pytest.fail("collection was read again"))

    assert _collection.build_index(_adapter()) == {"tmdb:1": {"type": "movie"}}

    shadow["stamps"] = ["m", "older"]
    monkeypatch.setattr(_collection, "request_with_retries",
                        lambda *a, **k: SimpleNamespace(status_code=200, headers={}, json=lambda: [], text="[]"))
    saved = []
    monkeypatch.setattr(_collection, "_shadow_save", lambda etags, items, buckets, stamps=None: saved.append(stamps))
    _collection.build_index(_adapter())
    assert saved == [["m", "e"]]


def test_unchanged_playback_activity_reuses_the_progress_cache(monkeypatch):
    acts = _activities(movies={"paused_at": "m"}, episodes={"paused_at": "e"})
    files = {}
    monkeypatch.setattr(_progress, "fetch_last_activities", lambda *a, **k: acts)
    monkeypatch.setattr(_progress, "headers_for_adapter", lambda adapter: {})
    monkeypatch.setattr(_progress, "_write_json", lambda path, data: files.update({"doc": json.loads(json.dumps(data))}))
    monkeypatch.setattr(_progress, "_read_json", lambda path: files.get("doc", {}))
    pages = []

    def page(adapter, media_type, page, limit, *, pager):
        pages.append(media_type)
        if media_type == "movies":
            return [{"id": 5, "type": "movie", "progress": 25.0, "paused_at": "2026-01-01T20:00:00.000Z",
                     "movie": {"title": "Test", "year": 2020, "runtime": 100, "ids": {"tmdb": 5, "trakt": 5}}}], True
        return [], True

    monkeypatch.setattr(_progress, "_progress_page", page)
    adapter = SimpleNamespace(cfg=SimpleNamespace(timeout=1, max_retries=0, progress_per_page=250), client=SimpleNamespace(session=None))

    first = _progress.build_index(adapter)
    assert first and pages == ["movies", "episodes"]
    pages.clear()
    again = _progress.build_index(adapter)
    assert again == first and pages == []
    acts["episodes"]["paused_at"] = "moved"
    _progress.build_index(adapter)
    assert pages == ["movies", "episodes"]
    pages.clear()
    files["doc"]["ts"] -= 86400
    _progress.build_index(adapter)
    assert pages == ["movies", "episodes"]
    _progress._forget_index()
    assert files["doc"] == {}


def test_a_watchlist_write_forgets_the_shadow_activities(tmp_path, monkeypatch):
    path = tmp_path / "trakt_watchlist.shadow.json"
    path.write_text(json.dumps({"schema": 1, "ts": 123, "items": {"tmdb:1": {"type": "movie"}}, "stamps": ["w"]}), "utf-8")
    monkeypatch.setattr(_watchlist, "_shadow_path", lambda: path)
    monkeypatch.setattr(_watchlist, "_is_capture_mode", lambda: False)
    monkeypatch.setattr(_watchlist, "_pair_scope", lambda: "pair")

    _watchlist._shadow_forget_stamps()

    doc = json.loads(path.read_text("utf-8"))
    assert "stamps" not in doc and doc["ts"] == 123 and doc["items"] == {"tmdb:1": {"type": "movie"}}


def test_trakt_write_and_apply_sizes_are_not_settings():
    old = {"trakt": {"client_id": "test-client", "watchlist_batch_size": 100, "ratings_chunk_size": 100, "history_chunk_size": 100},
           "runtime": {"apply_chunk_size": 100, "apply_chunk_size_by_provider": {"SIMKL": 500}}}

    migrated, _ = apply_migration_overrides(old)

    for key in ("watchlist_batch_size", "ratings_chunk_size", "history_chunk_size", "collection_batch_size", "ratings_per_page", "history_per_page"):
        assert key not in DEFAULT_CFG["trakt"]
    assert migrated["trakt"]["client_id"] == "test-client"
    assert effective_chunk_size("TRAKT") == 500


def test_dropped_tagging_sends_500_shows_per_request(monkeypatch):
    sizes = []

    def post(url, json):
        sizes.append(len(json["shows"]))
        return SimpleNamespace(status_code=201, text="{}", json=lambda: {"added": {"shows": len(json["shows"])}, "not_found": {"shows": []}})

    adapter = SimpleNamespace(client=SimpleNamespace(post=post))
    _common.tag_dropped_shows(adapter, [{"ids": {"trakt": str(n)}} for n in range(1, 502)])
    assert sizes == [500, 1]


def test_moved_activity_without_new_plays_reads_the_full_history(tmp_path, monkeypatch):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "pair-trakt")
    kept = {"type": "movie", "ids": {"tmdb": "1"}, "watched_at": "2026-12-01T20:00:00.000Z"}
    gone = {"type": "movie", "ids": {"tmdb": "2"}, "watched_at": "2026-12-02T20:00:00.000Z"}
    _history._save_cache_doc(_history._index_rows([kept, gone]), "2026-12-02T20:00:00.000Z")
    calls = []

    def fetch(sess, headers, url, **kwargs):
        calls.append("delta" if kwargs.get("start_at") else "full")
        return [] if kwargs.get("start_at") or url != _history.URL_HIST_MOV else [dict(kept)]

    monkeypatch.setattr(_history, "headers_for_adapter", lambda adapter: {})
    monkeypatch.setattr(_history, "fetch_last_activities", lambda *args, **kwargs: {
        "movies": {"watched_at": "2026-12-14T00:43:13.000Z"}, "episodes": {"watched_at": "2026-12-01T00:00:00.000Z"}})
    monkeypatch.setattr(_history, "update_watermarks_from_last_activities", lambda acts: None)
    monkeypatch.setattr(_history, "_fetch_history", fetch)
    monkeypatch.setattr(_history, "_preflight_total", lambda sess, headers, url, **kwargs: 2 if url == _history.URL_HIST_MOV else 0)

    index = _history.build_index(SimpleNamespace(client=SimpleNamespace(session=None), cfg=SimpleNamespace(), config={}))

    assert list(index) == list(_history._index_rows([kept]))
    assert calls == ["delta", "delta", "full", "full"]


DELETED_TWO = {"deleted": {"movies": 1, "episodes": 1}, "not_found": {"ids": []}}


@pytest.mark.parametrize("body,reply,ids,unknown", [
    (b'{"ids": [5, 6]}', DELETED_TWO, {"5", "6"}, False),
    (b'{"ids": [5, 6]}', {"deleted": {"movies": 0, "episodes": 1}, "not_found": {"ids": [6]}}, {"5", "6"}, False),
    (b'{"ids": [5, 6]}', {"deleted": {"movies": 0, "episodes": 1}, "not_found": {"ids": []}}, set(), True),
    (b'{"ids": [5, 6]}', None, set(), True),
    (b'{"shows": [{"ids": {"trakt": 1}}]}', DELETED_TWO, set(), True),
    (b'{"ids": [5], "episodes": [{"ids": {"trakt": 2}}]}', DELETED_TWO, set(), True),
    (b'{"ids": ["5"]}', DELETED_TWO, set(), True),
    (None, DELETED_TWO, set(), True),
])
def test_a_history_removal_records_only_confirmed_play_ids(monkeypatch, body, reply, ids, unknown):
    monkeypatch.setattr(_common, "_REMOVED_PLAYS", {})
    monkeypatch.setattr(_common, "_HISTORY_REMOVED", [0.0])
    request = SimpleNamespace(method="POST", url="https://api.trakt.tv/sync/history/remove", body=body)

    _common.forget_activities_after_write(SimpleNamespace(request=request, status_code=200, json=lambda: reply))

    assert _common.removed_history_ids() == ids
    assert (_common.history_removed_at() > 0) is unknown


def test_a_failed_history_removal_records_nothing(monkeypatch):
    monkeypatch.setattr(_common, "_REMOVED_PLAYS", {})
    monkeypatch.setattr(_common, "_HISTORY_REMOVED", [0.0])
    request = SimpleNamespace(method="POST", url="https://api.trakt.tv/sync/history/remove", body=b'{"ids": [5]}')

    _common.forget_activities_after_write(SimpleNamespace(request=request, status_code=420))

    assert not _common.removed_history_ids() and _common.history_removed_at() == 0


@pytest.mark.parametrize("movie_total,expected", [(1, ["delta", "delta"]), (0, ["delta", "delta", "full", "full"]),
                                                  (None, ["delta", "delta", "full", "full"])])
def test_a_play_removed_by_id_is_trimmed_from_the_cached_history(tmp_path, monkeypatch, movie_total, expected):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "pair-trakt")
    monkeypatch.setattr(_common, "_REMOVED_PLAYS", {"22": None})
    kept = {"type": "movie", "ids": {"tmdb": "1"}, "watched_at": "2026-12-01T20:00:00.000Z", "_trakt_history_id": "11"}
    gone = {"type": "movie", "ids": {"tmdb": "2"}, "watched_at": "2026-12-02T20:00:00.000Z", "_trakt_history_id": "22"}
    _history._save_cache_doc(_history._index_rows([kept, gone]), "2026-12-02T20:00:00.000Z")
    calls = []

    def fetch(sess, headers, url, **kwargs):
        calls.append("delta" if kwargs.get("start_at") else "full")
        return [] if kwargs.get("start_at") or url != _history.URL_HIST_MOV or not movie_total else [dict(kept)]

    monkeypatch.setattr(_history, "headers_for_adapter", lambda adapter: {})
    monkeypatch.setattr(_history, "fetch_last_activities", lambda *args, **kwargs: {
        "movies": {"watched_at": "2026-12-14T00:43:13.000Z"}, "episodes": {"watched_at": "2026-12-01T00:00:00.000Z"}})
    monkeypatch.setattr(_history, "update_watermarks_from_last_activities", lambda acts: None)
    monkeypatch.setattr(_history, "_fetch_history", fetch)
    monkeypatch.setattr(_history, "_preflight_total", lambda sess, headers, url, **kwargs: movie_total if url == _history.URL_HIST_MOV else 0)

    index = _history.build_index(SimpleNamespace(client=SimpleNamespace(session=None), cfg=SimpleNamespace(), config={}))

    assert calls == expected
    assert list(index) == (list(_history._index_rows([kept])) if movie_total else [])
    assert list(_history._load_cache_doc()["items"]) == list(index)


def _trakt_pages(real, reported, cap=250):
    calls = []

    def get(page, limit):
        size = min(limit, cap)
        calls.append((page, size))
        rows = list(range(real))[(page - 1) * size:page * size]
        return SimpleNamespace(status_code=200, json=lambda: rows,
                               headers={"X-Pagination-Item-Count": str(reported), "X-Pagination-Limit": str(size)})
    return get, calls


@pytest.mark.parametrize("real,reported,cap", [(2005, 2011, 250), (500, 503, 250), (0, 3, 250), (505, 511, 100), (260, 240, 250)])
def test_the_real_history_count_comes_from_the_last_page_not_the_stale_header(real, reported, cap):
    get, calls = _trakt_pages(real, reported, cap)
    assert _common.real_total(get) == real
    assert len(calls) <= 5


def test_a_stale_cache_with_unchanged_activity_is_read_again_when_plays_were_removed(tmp_path, monkeypatch):
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "pair-trakt")
    stamp = "2026-12-14T00:43:13.000Z"
    kept = {"type": "movie", "ids": {"tmdb": "1"}, "watched_at": "2026-12-01T20:00:00.000Z"}
    gone = {"type": "movie", "ids": {"tmdb": "2"}, "watched_at": "2026-12-02T20:00:00.000Z"}
    _history._save_cache_doc(_history._index_rows([kept, gone]), stamp)
    movies, _ = _trakt_pages(1, 2)
    episodes, _ = _trakt_pages(0, 0)
    full = []

    def request(sess, method, url, *, params, **kwargs):
        return (movies if url == _history.URL_HIST_MOV else episodes)(params["page"], params["limit"])

    def fetch(sess, headers, url, **kwargs):
        full.append(url)
        return [dict(kept)] if url == _history.URL_HIST_MOV else []

    monkeypatch.setattr(_history, "headers_for_adapter", lambda adapter: {})
    monkeypatch.setattr(_history, "fetch_last_activities", lambda *args, **kwargs: {
        "movies": {"watched_at": stamp}, "episodes": {"watched_at": "2026-12-01T00:00:00.000Z"}})
    monkeypatch.setattr(_history, "update_watermarks_from_last_activities", lambda acts: None)
    monkeypatch.setattr(_history, "request_with_retries", request)
    monkeypatch.setattr(_history, "_fetch_history", fetch)
    adapter = SimpleNamespace(client=SimpleNamespace(session=None), cfg=SimpleNamespace(), config={})

    assert list(_history.build_index(adapter)) == list(_history._index_rows([kept]))
    assert full == [_history.URL_HIST_MOV, _history.URL_HIST_EPI]
    full.clear()
    assert list(_history.build_index(adapter)) == list(_history._index_rows([kept]))
    assert full == []

