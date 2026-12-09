# tests/test_movieparadise_writes.py
# CrossWatch - Movie Paradise batch writes, per-item answers, daily limits and list changes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import sys
from typing import Any, cast

import pytest

from cw_platform import movieparadise_http as mp_http

SHOW = {"type": "show", "title": "Andor", "year": 2022, "ids": {"mp": 812345, "tmdb": 83867, "imdb": "tt9253284", "tvdb": 393189}}
MOVIE = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"mp": 778, "tmdb": 329865, "imdb": "tt2543164", "tvdb": 219}}
EP_IDS = {"mp": 991, "tmdb": 1001, "imdb": None, "tvdb": 2002}


class _Resp:
    def __init__(self, payload: Any, status: int = 200, headers: dict[str, str] | None = None) -> None:
        self.payload = payload
        self.status_code = status
        self.headers = headers or {}

    def json(self) -> Any:
        return self.payload


def _state(**extra: Any) -> dict[str, Any]:
    base = {"library": None, "on_watchlist": False, "season_ratings": [], "episode_ratings": [],
            "watched": None, "history": [], "playback": []}
    base.update(extra)
    return base


def _feed_page() -> dict[str, Any]:
    movie_plays = [{"id": "p:1", "type": "movie", "kind": "first_watch", "watched_at": "2026-01-01T20:00:00Z"},
                   {"id": "p:2", "type": "movie", "kind": "rewatch", "watched_at": "2026-02-01T20:00:00Z"}]
    episode_plays = [{"id": "ea:5", "type": "episode", "kind": "first_watch", "watched_at": None, "structure_epoch": 3,
                      "numbering": "mp", "episode": {"season": 1, "number": 2, "ids": EP_IDS}}]
    lib = {"status": "watched", "favorite": False, "rating": None, "rated_at": None,
           "added_at": "2025-01-01T00:00:00Z", "updated_at": "2025-01-01T00:00:00Z"}
    items = [
        {"seq": 1, "entity": "title", "op": "upsert", "media_id": 778, "media": MOVIE, "state": _state(library=lib, history=movie_plays)},
        {"seq": 2, "entity": "title", "op": "upsert", "media_id": 812345, "media": SHOW, "state": _state(library={**lib, "status": "watching"}, history=episode_plays)},
        {"seq": 3, "entity": "list", "op": "upsert", "list_id": 77, "state": {"id": 77, "position": 1, "name": "Rainy", "description": None,
                                                                           "privacy": "private", "smart": False, "item_count": 1,
                                                                           "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"}},
        {"seq": 4, "entity": "list", "op": "upsert", "list_id": 78, "state": {"id": 78, "position": 2, "name": "Smart", "description": None,
                                                                           "privacy": "private", "smart": True, "item_count": 0,
                                                                           "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"}},
        {"seq": 5, "entity": "list_item", "op": "upsert", "list_id": 77, "media_id": 778, "media": MOVIE,
         "state": {"id": 1, "listed_at": "2026-01-01T00:00:00Z", "position": 1, "media": MOVIE}},
    ]
    return {"items": items, "next_cursor": "c1", "caught_up": True, "as_of": "2026-11-28T10:00:00Z"}


@pytest.fixture()
def api(monkeypatch: pytest.MonkeyPatch, tmp_path):
    from providers.sync.movieparadise import _common

    mp_http.reset()
    mp_http.record_capabilities("user:1", {"limits": {"tier": "premium"}})
    _common._RUN_FEEDS.clear()
    writes: list[dict[str, Any]] = []
    answers: list[Any] = []

    def fake_request(adapter: Any, method: str, path: str, **kwargs: Any) -> _Resp:
        if method == "GET" and path == "/v1/sync/changes":
            if kwargs.get("params", {}).get("cursor"):
                return _Resp({"items": [], "next_cursor": "c2", "caught_up": True, "as_of": "x"})
            return _Resp(_feed_page())
        writes.append({"method": method, "path": path, **kwargs})
        if not answers:
            raise AssertionError(f"unexpected write {method} {path}")
        nxt = answers.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        if callable(nxt):
            return cast(Any, nxt)(kwargs.get("json") or {})
        return nxt

    monkeypatch.setattr(_common, "request", fake_request)
    monkeypatch.setattr(_common, "feed_path", lambda adapter: tmp_path / "feed.json")
    monkeypatch.setattr(_common, "_pause", lambda seconds: None)
    yield writes, answers
    mp_http.reset()
    _common._RUN_FEEDS.clear()


def _module(**cfg: Any):
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule

    return MOVIEPARADISEModule({"movieparadise": {"access_token": "x", "user_id": "1"}, **cfg}, instance_id="default")


def _ok_all(body: dict[str, Any]) -> _Resp:
    return _Resp({"items": [{"index": i, "status": "ok"} for i in range(len(body["items"]))], "complete": True, "dry_run": False})


def test_watchlist_add_sends_typed_refs_with_an_idempotency_key(api) -> None:
    writes, answers = api
    answers.append(_ok_all)
    result = _module().add("watchlist", [
        {"type": "movie", "title": "Dune", "ids": {"tmdb": "693134", "imdb": "tt15239678"}},
        {"type": "show", "title": "Severance", "ids": {"tvdb": "371980"}},
        {"type": "movie", "title": "Native", "ids": {"tmdb": "1"}, "_movieparadise_media_id": 55},
    ])
    assert result["ok"] is True and result["count"] == 3
    body = writes[0]["json"]
    assert writes[0]["path"] == "/v1/sync/watchlist"
    assert [row["ref"] for row in body["items"]] == ["tmdb:movie:693134", "tvdb:371980", "mp:55"]
    assert writes[0]["headers"]["Idempotency-Key"].startswith("cw-")


def test_movie_tvdb_id_alone_is_not_sent(api) -> None:
    writes, _ = api
    result = _module().add("watchlist", [{"type": "movie", "title": "Only tvdb", "ids": {"tvdb": "219"}}])
    assert writes == []
    assert result["unresolved"][0]["reason"] == "missing_supported_id"


def test_per_item_answers_become_confirmed_or_readable_reasons(api) -> None:
    writes, answers = api
    answers.append(_Resp({"items": [
        {"index": 0, "status": "ok"},
        {"index": 1, "status": "conflict", "reason": "in_library"},
        {"index": 2, "status": "unresolved", "reason": "not_found"},
    ], "complete": True}))
    items = [{"type": "movie", "title": t, "ids": {"tmdb": str(i)}} for i, t in enumerate(("A", "B", "C"), 1)]
    result = _module().add("watchlist", items)
    assert result["count"] == 1
    reasons = {row["item"]["title"]: row["reason"] for row in result["unresolved"]}
    assert reasons == {"B": "movieparadise_in_library", "C": "not_found"}


def test_catalog_pending_retries_with_the_same_key(api) -> None:
    writes, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "unresolved", "reason": "catalog_pending"}], "complete": False},
                         headers={"Retry-After": "2"}))
    answers.append(_ok_all)
    result = _module().add("watchlist", [{"type": "movie", "title": "New", "ids": {"tmdb": "9"}}])
    assert result["count"] == 1
    assert writes[0]["headers"]["Idempotency-Key"] == writes[1]["headers"]["Idempotency-Key"]
    assert writes[0]["json"] == writes[1]["json"]


def test_daily_limit_marks_items_waiting_and_stops_later_batches(api) -> None:
    writes, answers = api
    first = {"items": [{"index": i, "status": "ok"} for i in range(60)]
             + [{"index": i, "status": "deferred", "reason": "quota_exceeded"} for i in range(60, 100)], "complete": False}
    answers.append(_Resp(first, headers={"Retry-After": "40000"}))
    items = [{"type": "movie", "title": f"M{i}", "ids": {"tmdb": str(1000 + i)}} for i in range(150)]
    result = _module().add("watchlist", items)
    assert len(writes) == 1
    assert result["count"] == 60
    assert {row["reason"] for row in result["unresolved"]} == {"movieparadise_waiting_daily_limit"}
    assert len(result["unresolved"]) == 90


def test_refused_write_keeps_the_plain_message(api) -> None:
    from providers.sync.movieparadise import _common

    writes, answers = api
    answers.append(_common.MovieParadiseSyncError("rate_limited", status=429, retry_after=40000, detail="write_items",
                                                  message="Movie Paradise daily write limit reached, resets at 00:00 UTC"))
    result = _module().add("watchlist", [{"type": "movie", "title": "X", "ids": {"tmdb": "5"}}])
    row = result["unresolved"][0]
    assert row["reason"] == "movieparadise_waiting_daily_limit"
    assert row["message"] == "Movie Paradise daily write limit reached, resets at 00:00 UTC"


def test_rating_payloads_use_episode_ids_and_season_numbering(api) -> None:
    writes, answers = api
    answers.append(_ok_all)
    _module().add("ratings", [
        {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}, "rating": 8.46},
        {"type": "season", "show_ids": {"tmdb": "125988"}, "ids": {"tmdb": "196076"}, "season": 1, "rating": 7.5},
        {"type": "episode", "show_ids": {"tmdb": "125988", "tvdb": "371980"}, "ids": {"tmdb": "4281661", "tvdb": "9655334"},
         "season": 1, "episode": 2, "rating": 9.1},
        {"type": "episode", "show_ids": {"tmdb": "125988"}, "ids": {}, "season": 1, "episode": 3, "rating": 6},
    ])
    rows = writes[0]["json"]["items"]
    assert rows[0] == {"type": "movie", "ref": "tmdb:movie:329865", "rating": 8.5}
    assert rows[1] == {"type": "season", "ref": "tmdb:show:125988", "season": 1, "numbering": "tmdb", "rating": 7.5}
    assert rows[2] == {"type": "episode", "ref": "tmdb:show:125988", "episode_ref": "tvdb:9655334", "rating": 9.1}
    assert rows[3] == {"type": "episode", "ref": "tmdb:show:125988", "episode": 3, "season": 1, "numbering": "tmdb", "rating": 6.0}


def test_history_add_sends_dates_and_leaves_unknown_dates_out(api) -> None:
    writes, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "ok", "play_id": "p:9"}, {"index": 1, "status": "already", "play_id": "p:1"}],
                          "complete": True}))
    result = _module().add("history", [
        {"type": "movie", "title": "Your Name", "ids": {"tmdb": "372058"}, "watched": True, "_cw_watched_state": True},
        {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}, "watched": True, "watched_at": "2026-01-01T20:00:00Z"},
    ])
    rows = writes[0]["json"]["items"]
    assert "watched_at" not in rows[0]
    assert rows[1]["watched_at"] == "2026-01-01T20:00:00Z"
    assert result["count"] == 2


def _merged_copy() -> dict[str, Any]:
    return {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}, "watched": True, "watched_at": "2026-01-01T20:05:00Z"}


def _merge_copy_into_first_play(api) -> None:
    _, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "already", "play_id": "p:1"}], "complete": True}))
    _module(_cw_history_rewatches=True).add("history", [_merged_copy()])


def test_history_copy_merged_into_a_nearby_play_is_present_on_the_next_plan(api) -> None:
    from cw_platform.history_events import history_sync_key
    from cw_platform.orchestrator._history_rewatches import history_event_diff

    _merge_copy_into_first_play(api)
    index = _module(_cw_history_rewatches=True).build_index("history")
    movies = {key: item for key, item in index.items() if item["type"] == "movie"}
    assert sorted(item["watched_at"] for item in movies.values()) == [
        "2026-01-01T20:00:00Z", "2026-01-01T20:05:00Z", "2026-02-01T20:00:00Z"]
    source = [{"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}, "watched": True, "watched_at": stamp}
              for stamp in ("2026-01-01T20:00:00Z", "2026-02-01T20:00:00Z")] + [_merged_copy()]
    tokens = lambda item: {f"tmdb:{(item.get('ids') or {}).get('tmdb')}"}
    adds, removes = history_event_diff({history_sync_key(item, event_mode=True): item for item in source}, movies, tokens)
    assert adds == [] and removes == []


def test_history_merged_copy_removal_keeps_the_real_play(api) -> None:
    writes, _ = api
    _merge_copy_into_first_play(api)
    module = _module(_cw_history_rewatches=True)
    alias = next(item for item in module.build_index("history").values() if item.get("watched_at") == "2026-01-01T20:05:00Z")
    result = module.remove("history", [alias])
    assert result["count"] == 1
    assert [w["path"] for w in writes] == ["/v1/sync/history"]
    stamps = [item["watched_at"] for item in _module(_cw_history_rewatches=True).build_index("history").values() if item["type"] == "movie"]
    assert sorted(stamps) == ["2026-01-01T20:00:00Z", "2026-02-01T20:00:00Z"]


def test_history_merged_copy_is_not_remembered_without_rewatches(api, tmp_path) -> None:
    _, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "already", "play_id": "p:1"}], "complete": True}))
    _module().add("history", [_merged_copy()])
    assert not (tmp_path / "feed.merged.json").exists()


def test_history_remove_takes_every_play_rewatches_first(api) -> None:
    writes, answers = api
    answers += [_ok_all, _ok_all]
    module = _module()
    index = module.build_index("history")
    movie = next(item for item in index.values() if item["type"] == "movie")
    episode = next(item for item in index.values() if item["type"] == "episode")
    result = module.remove("history", [movie, episode])
    assert [row["id"] for row in writes[0]["json"]["items"]] == ["p:2", "p:1", "ea:5"]
    assert writes[0]["path"] == "/v1/sync/history/remove"
    assert result["count"] == 2
    assert writes[1]["path"] == "/v1/sync/library/remove"
    assert writes[1]["json"]["items"] == [{"type": "movie", "ref": "mp:778"}, {"type": "show", "ref": "mp:812345"}]


def test_history_remove_keeps_titles_with_plays_or_own_data_left(api, monkeypatch: pytest.MonkeyPatch) -> None:
    writes, answers = api
    page = _feed_page()
    page["items"][0]["state"]["library"]["rating"] = 8
    monkeypatch.setattr(sys.modules[__name__], "_feed_page", lambda: copy.deepcopy(page))
    answers.append(_ok_all)
    module = _module(_cw_history_rewatches=True)
    index = module.build_index("history")
    first = next(item for item in index.values() if item.get("_movieparadise_play_id") == "p:1")
    module.remove("history", [first])
    module = _module()
    movie = next(item for item in module.build_index("history").values() if item["type"] == "movie")
    answers.append(_ok_all)
    module.remove("history", [movie])
    assert [w["path"] for w in writes] == ["/v1/sync/history/remove", "/v1/sync/history/remove"]


def test_history_remove_untracks_titles_movie_paradise_put_back_on_the_watchlist(api, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.movieparadise import _common

    writes, answers = api
    page = _feed_page()
    page["items"][1]["state"]["on_watchlist"] = True
    monkeypatch.setattr(sys.modules[__name__], "_feed_page", lambda: copy.deepcopy(page))
    fake = _common.request
    recomputed = {"seq": 9, "entity": "title", "op": "upsert", "media_id": 778, "media": MOVIE,
                  "state": _state(library={"status": "to_watch", "favorite": False, "rating": None}, on_watchlist=True)}

    def request(adapter: Any, method: str, path: str, **kwargs: Any) -> Any:
        if method == "GET" and kwargs.get("params", {}).get("cursor") and writes:
            return _Resp({"items": [recomputed], "next_cursor": "c3", "caught_up": True, "as_of": "x"})
        return fake(adapter, method, path, **kwargs)

    monkeypatch.setattr(_common, "request", request)
    answers += [_ok_all, _ok_all]
    module = _module()
    index = module.build_index("history")
    movie = next(item for item in index.values() if item["type"] == "movie")
    episode = next(item for item in index.values() if item["type"] == "episode")
    module.remove("history", [movie, episode])
    assert [w["path"] for w in writes] == ["/v1/sync/history/remove", "/v1/sync/library/remove"]
    assert writes[1]["json"]["items"] == [{"type": "movie", "ref": "mp:778"}]


def test_history_remove_in_rewatch_mode_takes_one_play(api) -> None:
    writes, answers = api
    answers.append(_ok_all)
    module = _module(_cw_history_rewatches=True)
    index = module.build_index("history")
    first = next(item for item in index.values() if item.get("_movieparadise_play_id") == "p:1")
    module.remove("history", [first])
    assert [row["id"] for row in writes[0]["json"]["items"]] == ["p:1"]


def test_history_remove_of_a_missing_play_is_already_done(api) -> None:
    writes, _ = api
    result = _module().remove("history", [{"type": "movie", "title": "Gone", "ids": {"tmdb": "1"}, "watched": True}])
    assert writes == [] and result["count"] == 1


def test_list_items_add_and_refuse_smart_lists(api) -> None:
    from cw_platform.playlists import PlaylistReadOnlyError
    from providers.sync._mod_MOVIEPARADISE import OPS

    writes, answers = api
    cfg = {"movieparadise": {"access_token": "x", "user_id": "1"}}
    answers.append(_ok_all)
    result = OPS.add_playlist_items(cfg, "77", [{"type": "show", "title": "Andor", "ids": {"tmdb": "83867"}}], instance="default")
    assert writes[0]["path"] == "/v1/sync/lists/77/items" and result["count"] == 1
    with pytest.raises(PlaylistReadOnlyError):
        OPS.add_playlist_items(cfg, "78", [{"type": "movie", "title": "X", "ids": {"tmdb": "5"}}], instance="default")


def test_list_create_and_rename(api) -> None:
    from providers.sync._mod_MOVIEPARADISE import OPS

    writes, answers = api
    cfg = {"movieparadise": {"access_token": "x", "user_id": "1"}}
    created = {"id": 90, "position": 3, "name": "New", "description": None, "privacy": "public", "smart": False, "item_count": 0,
               "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"}
    answers.append(_Resp({"items": [{"index": 0, "status": "ok", "list": created}], "complete": True}))
    answers.append(_ok_all)
    res = OPS.create_playlist(cfg, "New", privacy="public", items=[{"type": "movie", "ids": {"tmdb": "5"}}], instance="default")
    assert res.id == "90" and writes[0]["json"] == {"items": [{"name": "New", "privacy": "public", "ranked": False}]}
    assert writes[1]["path"] == "/v1/sync/lists/90/items"
    answers.append(_Resp({"items": [{"index": 0, "status": "ok", "list": {**created, "id": 77, "name": "Renamed"}}], "complete": True}))
    renamed = OPS.rename_playlist(cfg, "77", "Renamed", instance="default")
    assert writes[2]["method"] == "PATCH" and writes[2]["path"] == "/v1/sync/lists/77" and renamed.name == "Renamed"


def test_list_create_refusal_reads_plainly(api) -> None:
    from providers.sync._mod_MOVIEPARADISE import OPS

    _, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "conflict", "reason": "list_limit"}], "complete": True}))
    with pytest.raises(RuntimeError, match="nine lists"):
        OPS.create_playlist({"movieparadise": {"access_token": "x", "user_id": "1"}}, "Tenth", instance="default")


def _progress_page(**movie_state: Any) -> dict[str, Any]:
    page = _feed_page()
    page["items"][0]["state"].update(movie_state)
    return page


def test_resume_point_writes_position_and_pause_time(api, monkeypatch: pytest.MonkeyPatch) -> None:
    writes, answers = api
    page = _progress_page()
    monkeypatch.setattr(sys.modules[__name__], "_feed_page", lambda: copy.deepcopy(page))
    answers.append(_ok_all)
    result = _module().add("progress", [
        {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}, "progress_ms": 600000, "duration_ms": 6960000,
         "progress_at": "2026-11-30T10:00:00Z"},
        {"type": "episode", "show_ids": {"tmdb": "83867"}, "ids": {"tvdb": "2002"}, "season": 1, "episode": 2,
         "progress_percent": 50, "duration_ms": 3000000, "progress_at": "2026-11-30T11:00:00Z"},
    ])
    rows = writes[0]["json"]["items"]
    assert writes[0]["path"] == "/v1/sync/playback"
    assert rows[0] == {"type": "movie", "ref": "tmdb:movie:329865", "position_ms": 600000, "paused_at": "2026-11-30T10:00:00Z"}
    assert rows[1] == {"type": "episode", "ref": "tmdb:show:83867", "episode_ref": "tvdb:2002", "position_ms": 1500000,
                       "paused_at": "2026-11-30T11:00:00Z"}
    assert result["ok"] is True and result["count"] == 2


def test_resume_point_runtime_comes_from_the_catalog(api, monkeypatch: pytest.MonkeyPatch) -> None:
    writes, answers = api
    answers += [_Resp({"media": {"type": "movie", "runtime": 116}}), _ok_all]
    _module().add("progress", [{"type": "movie", "ids": {"tmdb": "1"}, "progress_percent": 25, "progress_at": "2026-11-30T10:00:00Z"}])
    assert writes[0]["method"] == "GET" and writes[0]["path"] == "/v1/titles/tmdb:movie:1"
    assert writes[1]["json"]["items"][0]["position_ms"] == 116 * 60000 // 4


def test_resume_points_skip_what_movie_paradise_would_refuse(api, monkeypatch: pytest.MonkeyPatch) -> None:
    writes, answers = api
    point = {"id": "pb:778", "type": "movie", "position_ms": 3000000, "duration_ms": 6960000, "progress": 43,
             "source": "plex", "event_at": "2026-11-30T12:00:00Z"}
    page = _progress_page(playback=[point])
    monkeypatch.setattr(sys.modules[__name__], "_feed_page", lambda: copy.deepcopy(page))
    base = {"type": "movie", "ids": {"tmdb": "329865"}, "duration_ms": 6960000}
    result = _module().add("progress", [
        {**base, "progress_ms": 1000000, "progress_at": "2026-11-30T09:00:00Z"},
        {**base, "progress_ms": 3000400, "progress_at": "2026-11-30T13:00:00Z"},
    ])
    assert writes == []
    assert [row["reason"] for row in result["results"]] == ["movieparadise_newer_position", "progress_unchanged"]
    assert result["skipped_keys"] == ["tmdb:329865"] and result["presence_confirmed_keys"] == []


def test_resume_point_before_the_last_play_is_skipped(api) -> None:
    writes, _ = api
    result = _module().add("progress", [{"type": "movie", "ids": {"tmdb": "329865"}, "progress_ms": 60000, "duration_ms": 6960000,
                                         "progress_at": "2026-02-01T21:00:00Z"}])
    assert writes == [] and result["results"][0]["reason"] == "movieparadise_finished"


def test_resume_point_refusals_are_skips_not_failures(api) -> None:
    writes, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "conflict", "reason": "cleared"},
                                    {"index": 1, "status": "invalid", "reason": "bad_field", "field": "paused_at"}], "complete": True}))
    result = _module().add("progress", [
        {"type": "movie", "ids": {"tmdb": "1"}, "progress_ms": 5, "duration_ms": 10, "progress_at": "2026-11-30T09:00:00Z"},
        {"type": "movie", "ids": {"tmdb": "2"}, "progress_ms": 5, "duration_ms": 10, "progress_at": "2026-11-30T09:00:00Z"},
    ])
    assert [row["reason"] for row in result["results"]] == ["movieparadise_cleared"]
    assert [row["reason"] for row in result["unresolved"]] == ["invalid_item"]
    assert result["skipped_keys"] == ["tmdb:1"] and result["unresolved_keys"] == ["tmdb:2"]
    again = _module().add("progress", [
        {"type": "movie", "ids": {"tmdb": "1"}, "progress_ms": 6, "duration_ms": 10, "progress_at": "2026-11-30T08:00:00Z"},
    ])
    assert len(writes) == 1 and again["results"][0]["reason"] == "movieparadise_cleared"
    answers.append(_ok_all)
    later = _module().add("progress", [
        {"type": "movie", "ids": {"tmdb": "1"}, "progress_ms": 6, "duration_ms": 10, "progress_at": "2026-11-30T10:00:00Z"},
    ])
    assert len(writes) == 2 and later["count"] == 1


def test_resume_point_removal_sends_the_read_position_and_pause_time(api, monkeypatch: pytest.MonkeyPatch) -> None:
    writes, answers = api
    point = {"id": "pb:778", "type": "movie", "position_ms": 3000000, "duration_ms": 6960000, "source": "plex",
             "event_at": "2026-11-30T12:00:00Z"}
    page = _progress_page(playback=[point])
    monkeypatch.setattr(sys.modules[__name__], "_feed_page", lambda: copy.deepcopy(page))
    answers.append(_ok_all)
    result = _module().remove("progress", [{"type": "movie", "ids": {"imdb": "tt2543164"}},
                                           {"type": "movie", "ids": {"tmdb": "1"}}])
    assert writes[0]["path"] == "/v1/sync/playback/remove"
    assert writes[0]["json"]["items"] == [{"type": "movie", "ref": "mp:778", "position_ms": 3000000, "paused_at": "2026-11-30T12:00:00Z"}]
    assert result["count"] == 2


def test_premium_refusal_reads_as_premium_required(api) -> None:
    from providers.sync.movieparadise._common import MovieParadiseSyncError

    _, answers = api
    answers.append(MovieParadiseSyncError("premium_required", status=403))
    result = _module().add("progress", [{"type": "movie", "ids": {"tmdb": "1"}, "progress_ms": 5, "duration_ms": 10,
                                         "progress_at": "2026-11-30T09:00:00Z"}])
    assert result["unresolved"][0]["reason"] == "movieparadise_premium_required"


def test_show_status_write_sends_the_read_status(api) -> None:
    from cw_platform.status_mapping import Status
    from providers.sync.movieparadise._status import StatusAdapter

    writes, answers = api
    answers.append(_Resp({"items": [{"index": 0, "status": "ok", "status_before": "none", "title_status": "paused"}], "complete": True}))
    adapter = StatusAdapter({"movieparadise": {"access_token": "x", "user_id": "1"}, "_cw_provider_instance": "default"})
    record = adapter.read()["show:812345"]
    adapter.write(record, Status.ON_HOLD)
    assert writes[0]["path"] == "/v1/sync/status"
    assert writes[0]["json"]["items"] == [{"type": "show", "ref": "mp:812345", "state_to": "paused", "if_current": {"status": "watching"}}]
    answers.append(_Resp({"items": [{"index": 0, "status": "conflict", "reason": "state_changed"}], "complete": True}))
    with pytest.raises(Exception) as exc:
        adapter.write(record, Status.DROPPED)
    assert getattr(exc.value, "reason", "") == "movieparadise_state_changed"
    assert adapter.blockers(adapter.read()["movie:778"], Status.DROPPED)


def test_dropped_tag_marks_tracked_shows_and_skips_the_rest(api) -> None:
    from cw_platform.modules_registry import load_sync_ops

    writes, answers = api
    answers.append(_ok_all)
    ops = load_sync_ops("MOVIEPARADISE")
    assert ops is not None
    result = ops.tag_dropped_shows({"movieparadise": {"access_token": "x", "user_id": "1"}, "_cw_provider_instance": "default"}, [
        {"type": "show", "ids": {"tvdb": "393189"}}, {"type": "show", "ids": {"tmdb": "83867"}}, {"type": "show", "ids": {"tmdb": "5"}},
    ])
    assert writes[0]["json"]["items"] == [{"type": "show", "ref": "mp:812345", "state_to": "dropped", "if_current": {"status": "watching"}}]
    assert result == {"attempted": 1, "confirmed": 1, "skipped": 0, "not_found": 1, "errors": 0}


def test_failed_library_cleanup_keeps_the_history_removal(api) -> None:
    from providers.sync.movieparadise._common import MovieParadiseSyncError

    writes, answers = api
    answers += [_ok_all, MovieParadiseSyncError("request_rejected", status=500)]
    module = _module()
    movie = next(item for item in module.build_index("history").values() if item["type"] == "movie")
    result = module.remove("history", [movie])
    assert result["ok"] is True and result["count"] == 1 and writes[1]["path"] == "/v1/sync/library/remove"


def test_skipped_percent_only_pause_does_not_look_up_the_runtime(api, monkeypatch: pytest.MonkeyPatch) -> None:
    writes, answers = api
    item = {"type": "movie", "ids": {"tmdb": "1"}, "progress_percent": 25, "progress_at": "2026-11-30T10:00:00Z"}
    answers += [_Resp({"media": {"runtime": 100}}), _Resp({"items": [{"index": 0, "status": "conflict", "reason": "cleared"}], "complete": True})]
    _module().add("progress", [item])
    again = _module().add("progress", [item])
    assert len(writes) == 2 and again["results"][0]["reason"] == "movieparadise_cleared"


def test_old_before_connect_refusals_are_sent_again(api) -> None:
    from providers.sync.movieparadise import _progress

    writes, answers = api
    item = {"type": "movie", "ids": {"tmdb": "1"}, "progress_percent": 25, "progress_at": "2026-11-30T10:00:00Z"}
    answers += [_Resp({"media": {"runtime": 100}}), _Resp({"items": [{"index": 0, "status": "ok"}], "complete": True})]
    adapter = _module()
    _progress._memory_path(adapter).write_text('{"tmdb:1": [1796000000.0, "before_connect"]}', encoding="utf-8")
    result = adapter.add("progress", [item])
    assert writes[-1]["path"] == "/v1/sync/playback" and result["ok"] is True and not result.get("skipped_keys")


def test_free_accounts_send_no_resume_points(api) -> None:
    from providers.sync.movieparadise._common import account_key

    writes, _ = api
    mp_http.record_capabilities(account_key(_module()), {"limits": {"tier": "free"}})
    result = _module().add("progress", [{"type": "movie", "ids": {"tmdb": "1"}, "progress_ms": 5, "duration_ms": 10,
                                         "progress_at": "2026-11-30T09:00:00Z"}])
    assert writes == [] and result["unresolved"][0]["reason"] == "movieparadise_premium_required"


def test_newest_of_two_points_for_one_title_is_kept(api, monkeypatch: pytest.MonkeyPatch) -> None:
    points = [{"id": "pb:1", "type": "movie", "position_ms": 1000, "duration_ms": 10000, "event_at": "2026-11-30T09:00:00Z"},
              {"id": "pb:2", "type": "movie", "position_ms": 6000, "duration_ms": 10000, "event_at": "2026-11-30T11:00:00Z"},
              {"id": "pb:3", "type": "movie", "position_ms": 3000, "duration_ms": 10000, "event_at": "2026-11-30T10:00:00Z"}]
    page = _progress_page(playback=points)
    monkeypatch.setattr(sys.modules[__name__], "_feed_page", lambda: copy.deepcopy(page))
    index = _module().build_index("progress")
    assert [item["_movieparadise_point_id"] for item in index.values() if item["type"] == "movie"] == ["pb:2"]


def test_unknown_tier_is_read_once_from_capabilities(api) -> None:
    writes, answers = api
    mp_http.reset()
    answers.append(_Resp({"limits": {"tier": "free"}}))
    item = {"type": "movie", "ids": {"tmdb": "1"}, "progress_ms": 5, "duration_ms": 10, "progress_at": "2026-11-30T09:00:00Z"}
    first, second = _module().add("progress", [item]), _module().add("progress", [item])
    assert [w["path"] for w in writes] == ["/v1/capabilities"]
    assert first["unresolved"][0]["reason"] == second["unresolved"][0]["reason"] == "movieparadise_premium_required"


def test_rate_limited_runtime_lookup_is_retried_later(api) -> None:
    from providers.sync.movieparadise._common import MovieParadiseSyncError

    _, answers = api
    answers.append(MovieParadiseSyncError("rate_limited", status=429, detail="minute"))
    result = _module().add("progress", [{"type": "movie", "ids": {"tmdb": "1"}, "progress_percent": 30, "progress_at": "2026-11-30T09:00:00Z"}])
    assert result["unresolved"][0]["reason"] == "movieparadise_retry_later"


def test_rewatch_pause_uses_the_real_runtime_for_finished(api) -> None:
    writes, answers = api
    answers += [_Resp({"media": {"runtime": 22}}), _ok_all]
    result = _module().add("progress", [{"type": "movie", "ids": {"tmdb": "329865"}, "progress_percent": 30, "progress_at": "2026-02-01T21:00:00Z"}])
    assert result["count"] == 1 and writes[1]["path"] == "/v1/sync/playback"
    early = _module().add("progress", [{"type": "movie", "ids": {"tmdb": "329865"}, "progress_percent": 30, "progress_at": "2026-02-01T19:00:00Z"}])
    assert len(writes) == 2 and early["results"][0]["reason"] == "movieparadise_finished"
