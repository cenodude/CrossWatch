# tests/test_movieparadise_writes.py
# CrossWatch - Movie Paradise batch writes, per-item answers, daily limits and list changes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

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


def test_history_remove_takes_every_play_rewatches_first(api) -> None:
    writes, answers = api
    answers.append(_ok_all)
    module = _module()
    index = module.build_index("history")
    movie = next(item for item in index.values() if item["type"] == "movie")
    episode = next(item for item in index.values() if item["type"] == "episode")
    result = module.remove("history", [movie, episode])
    assert [row["id"] for row in writes[0]["json"]["items"]] == ["p:2", "p:1", "ea:5"]
    assert writes[0]["path"] == "/v1/sync/history/remove"
    assert result["count"] == 2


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
