# tests/test_bingebase_sync.py
# CrossWatch - BingeBase activity gate, change feed, state file and feature indexes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from typing import Any

import pytest

from cw_platform.log_context import log_run_id
from providers.sync.bingebase import _common

CFG: dict[str, Any] = {"bingebase": {"access_token": "bb_at", "refresh_token": "bb_rt", "user_id": "42"}}
MOVIE = {"title": "Arrival", "year": 2016, "ids": {"bingebase": 5, "tmdb": 329865, "imdb": "tt2543164"}}
SHOW = {"title": "Andor", "year": 2022, "ids": {"bingebase": 9, "tmdb": 83867, "tvdb": 393189}}
PLAY = {"play_id": "p1", "type": "movie", "watched_at": "2026-01-01T20:00:00Z", "movie": MOVIE}
EPISODE_PLAY = {"play_id": "p2", "type": "episode", "watched_at": None, "show": SHOW,
                "episode": {"season": 1, "number": 2, "ids": {"tmdb": 1001}}}
RATING = {"type": "movie", "rating": 8, "rated_at": "2026-01-02T00:00:00Z", "movie": MOVIE}
PLANNED = {"status": "plan_to_watch", "status_at": "2026-01-03T00:00:00Z", "type": "show", "show": SHOW}
WATCHING = {"status": "watching", "status_at": "2026-01-04T00:00:00Z", "type": "movie", "movie": MOVIE}
LIST = {"id": "77", "name": "Rainy", "privacy": "private", "updated_at": "a", "item_count": 1}
LIST_ITEM = {"listed_at": "2026-01-05T00:00:00Z", "rank": 1, "type": "movie", "movie": MOVIE}


class Resp:
    def __init__(self, payload: Any = None, status: int = 200, headers: dict[str, str] | None = None) -> None:
        self.payload = payload if payload is not None else {}
        self.status_code = status
        self.headers = headers or {}

    def json(self) -> Any:
        return self.payload


def page(items: list[Any]) -> dict[str, Any]:
    return {"items": items, "next_cursor": None, "complete": True}


class Api:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.tokens = {name: "t1" for name in ("history", "ratings", "watchlist", "status", "lists", "playback")}
        self.cursor = "c0"
        self.full: dict[str, list[Any]] = {"/sync/history": [PLAY, EPISODE_PLAY], "/sync/ratings": [RATING],
                                           "/sync/status": [PLANNED, WATCHING], "/users/me/lists": [LIST],
                                           "/users/me/lists/77/items": [LIST_ITEM]}
        self.feed: list[Any] = []
        self.answers: list[Any] = []
        self.overrides: dict[str, list[Any]] = {}
        self.playback: Any = Resp(page([]), headers={"ETag": '"e1"'})
        self.plan = "pro"

    def paths(self, method: str | None = None) -> list[str]:
        return [call["path"] for call in self.calls if method is None or call["method"] == method]

    def writes(self) -> list[dict[str, Any]]:
        return [call for call in self.calls if call["method"] == "POST"]

    def __call__(self, session: Any, method: str, url: str, **kwargs: Any) -> Resp:
        path = url[len(_common.auth.API_BASE):]
        self.calls.append({"method": method, "path": path, **kwargs})
        queued = self.overrides.get(path)
        if queued:
            nxt = queued.pop(0)
            if isinstance(nxt, BaseException):
                raise nxt
            return nxt
        if method == "GET":
            if path == "/sync/last_activities":
                features = {k: {"token": v} for k, v in self.tokens.items() if k != "playback"}
                extra = {"playback": {"token": self.tokens["playback"]}} if self.tokens.get("playback") else {}
                return Resp({"cursor": self.cursor, "features": features, **extra})
            if path == "/sync/changes":
                nxt = self.feed.pop(0) if self.feed else {"items": [], "next_cursor": "c9", "caught_up": True,
                                                         "lag_seconds": 0, "paused_features": []}
                return nxt if isinstance(nxt, Resp) else Resp(nxt)
            if path == "/sync/playback":
                return self.playback
            if path == "/me":
                return Resp({"user": {"id": "42"}, "plan": {"tier": self.plan}})
            if path in self.full:
                return Resp(page(list(self.full[path])))
            raise AssertionError(f"unexpected GET {path}")
        if self.answers:
            nxt = self.answers.pop(0)
            if isinstance(nxt, BaseException):
                raise nxt
            return nxt(kwargs.get("json") or {}) if callable(nxt) else nxt
        items = (kwargs.get("json") or {}).get("items") or []
        return Resp({"results": [{"index": n, "status": "added"} for n in range(len(items))], "complete": True})


def feed(*items: Any, **extra: Any) -> dict[str, Any]:
    return {"items": list(items), "next_cursor": "c1", "caught_up": True, "lag_seconds": 0, "paused_features": [], **extra}


@pytest.fixture()
def api(monkeypatch: pytest.MonkeyPatch, tmp_path):
    fake = Api()
    _common._FEED_RUNS.clear()
    monkeypatch.setattr(_common.auth, "request_with_auth", fake)
    monkeypatch.setattr(_common, "CONFIG_BASE", lambda: tmp_path)
    monkeypatch.setattr(_common, "_pause", lambda seconds: None)
    yield fake
    _common._FEED_RUNS.clear()


def module(cfg: dict[str, Any] | None = None, instance: str = "default"):
    from providers.sync._mod_BINGEBASE import BINGEBASEModule

    return BINGEBASEModule(cfg or CFG, instance)


FULL_READ = ["/sync/last_activities", "/sync/history", "/sync/ratings", "/sync/status", "/users/me/lists",
             "/users/me/lists/77/items"]


def test_first_read_takes_one_full_read_then_only_the_activity_check(api) -> None:
    adapter = module()
    store = _common.feed_snapshot(adapter)

    assert api.paths() == FULL_READ
    assert set(store["rows"]["history"]) == {"p1", "p2"}
    assert store["list_items"]["77"]
    assert _common.feed_path(adapter).exists()

    api.calls.clear()
    _common.feed_snapshot(adapter)
    assert api.paths() == ["/sync/last_activities"]


def test_unchanged_state_is_not_written_again(api, monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    replaced: list[Any] = []
    monkeypatch.setattr(_common.os, "replace", lambda *args: replaced.append(args))

    _common.feed_snapshot(adapter)
    _common.feed_snapshot(adapter)
    assert replaced == []

    api.tokens["ratings"] = "t2"
    api.feed.append(feed({"feature": "ratings", "op": "upsert", "item": {**RATING, "rating": 9}}))
    _common.feed_snapshot(adapter)
    assert len(replaced) == 1


def test_same_run_reuses_the_caught_up_state_without_calls(api) -> None:
    adapter = module()
    token = log_run_id.set("run-1")
    try:
        _common.feed_snapshot(adapter)
        api.calls.clear()
        _common.feed_snapshot(module())
        assert api.calls == []
    finally:
        log_run_id.reset(token)


def test_changed_token_follows_the_feed_and_applies_entries(api) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    api.calls.clear()
    api.tokens.update(history="t2", status="t2")
    api.feed.append(feed(
        {"feature": "history", "op": "delete", "cause": "user", "item": {"play_id": "p1", "type": "movie"}},
        {"feature": "history", "op": "upsert", "item": {**PLAY, "play_id": "p3"}},
        {"feature": "status", "op": "delete", "cause": "catalog", "item": {"type": "show", "show": {"ids": {"bingebase": 9}}}},
        {"feature": "history", "op": "upsert", "item": {"type": "movie"}},
        {"feature": "something_new", "op": "upsert", "item": {}},
        "garbage",
    ))

    store = _common.feed_snapshot(adapter)

    assert api.paths() == ["/sync/last_activities", "/sync/changes"]
    assert set(store["rows"]["history"]) == {"p2", "p3"}
    assert store["rows"]["status"]["show:9"]["_catalog_deleted"] is True
    assert store["cursor"] == "c1" and store["tokens"]["history"] == "t2"


def test_reset_entry_reads_only_that_feature_again(api) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    api.calls.clear()
    api.tokens["ratings"] = "t2"
    api.full["/sync/ratings"] = []
    api.feed.append(feed({"feature": "ratings", "op": "reset"}))

    store = _common.feed_snapshot(adapter)

    assert api.paths() == ["/sync/last_activities", "/sync/changes", "/sync/ratings"]
    assert store["rows"]["ratings"] == {}


def test_expired_cursor_takes_a_fresh_full_read(api) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    api.calls.clear()
    api.tokens["history"] = "t2"
    api.overrides["/sync/changes"] = [Resp({"code": "cursor_expired"}, status=410)]

    store = _common.feed_snapshot(adapter)

    assert api.paths() == ["/sync/last_activities", "/sync/changes", *FULL_READ]
    assert store["tokens"]["history"] == "t2"


def test_unreadable_state_file_starts_over_with_a_full_read(api) -> None:
    adapter = module()
    path = _common.feed_path(adapter)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{not json", encoding="utf-8")

    _common.feed_snapshot(adapter)

    assert api.paths() == FULL_READ
    assert json.loads(path.read_text(encoding="utf-8"))["schema"] == _common.SCHEMA


def test_failed_page_is_never_stored_as_the_truth(api) -> None:
    adapter = module()
    api.overrides["/sync/status"] = [Resp({}, status=503)]

    with pytest.raises(_common.BingeBaseSyncError):
        _common.feed_snapshot(adapter)
    assert not _common.feed_path(adapter).exists()

    api.calls.clear()
    _common.feed_snapshot(adapter)
    assert api.paths() == FULL_READ


def test_incomplete_page_without_cursor_fails_the_read(api) -> None:
    api.overrides["/sync/history"] = [Resp({"items": [PLAY], "next_cursor": None, "complete": False})]

    with pytest.raises(_common.BingeBaseSyncError, match="could not read") as error:
        _common.feed_snapshot(module())
    assert error.value.reason == "incomplete_page"


def test_refused_request_keeps_the_code_in_a_readable_message(api) -> None:
    api.overrides["/sync/history"] = [Resp({"code": "validation_failed"}, status=422)]

    with pytest.raises(_common.BingeBaseSyncError, match=r"BingeBase refused the request \(validation_failed\)") as error:
        _common.feed_snapshot(module())
    assert error.value.reason == "validation_failed" and error.value.status_code == 422


def test_feed_still_publishing_keeps_the_old_tokens(api) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    api.tokens["history"] = "t2"
    api.feed.append(feed(lag_seconds=4))

    store = _common.feed_snapshot(adapter)
    assert store["tokens"]["history"] == "t1"

    api.calls.clear()
    _common.feed_snapshot(adapter)
    assert api.paths() == ["/sync/last_activities", "/sync/changes"]


def test_paused_feature_token_is_not_stored(api) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    api.tokens.update(history="t2", ratings="t2")
    api.feed.append(feed(paused_features=["ratings"], caught_up=True))

    store = _common.feed_snapshot(adapter)
    assert store["tokens"]["ratings"] != "t2"

    api.calls.clear()
    _common.feed_snapshot(adapter)
    assert api.paths() == ["/sync/last_activities", "/sync/changes"]


def test_list_change_reads_only_the_changed_list(api) -> None:
    adapter = module()
    _common.feed_snapshot(adapter)
    api.calls.clear()
    api.tokens["lists"] = "t2"
    api.full["/users/me/lists"] = [LIST, {"id": "78", "name": "New", "updated_at": "b", "item_count": 0}]
    api.full["/users/me/lists/78/items"] = []
    api.feed.append(feed({"feature": "lists", "op": "upsert", "item": {"list_id": "78", "type": "movie", "movie": MOVIE}}))

    store = _common.feed_snapshot(adapter)

    assert api.paths() == ["/sync/last_activities", "/sync/changes", "/users/me/lists", "/users/me/lists/78/items"]
    assert set(store["lists"]) == {"77", "78"}


def test_each_profile_keeps_its_own_state_file(api) -> None:
    cfg = {"bingebase": {**CFG["bingebase"], "instances": {"P01": {"access_token": "bb_p", "refresh_token": "r", "user_id": "7"}}}}

    assert _common.feed_path(module(cfg)) != _common.feed_path(module(cfg, "P01"))


def test_capture_run_writes_only_the_capture_file(api, monkeypatch: pytest.MonkeyPatch) -> None:
    adapter = module()
    monkeypatch.setattr(_common, "_capture_run", lambda: "capture:c1")

    _common.feed_snapshot(adapter)
    api.calls.clear()
    _common.feed_snapshot(adapter)

    assert api.calls == []
    assert not _common.feed_path(adapter).exists()
    assert _common._capture_path(adapter).exists()


def test_watchlist_is_the_planned_titles_only(api) -> None:
    index = module().build_index("watchlist")

    assert [item["title"] for item in index.values()] == ["Andor"]
    item = next(iter(index.values()))
    assert item["type"] == "show" and item["added_at"] == PLANNED["status_at"] and item["_bingebase_id"] == 9


def test_history_index_keeps_play_ids_and_unknown_dates(api) -> None:
    index = module().build_index("history")

    by_type = {item["type"]: item for item in index.values()}
    assert by_type["movie"]["_bingebase_play_id"] == "p1"
    assert by_type["movie"]["watched_at"] == PLAY["watched_at"]
    episode = by_type["episode"]
    assert episode["show_ids"]["tvdb"] == "393189" and episode["season"] == 1 and episode["episode"] == 2
    assert not episode.get("watched_at")


def test_history_rewatches_keep_every_play(api) -> None:
    api.full["/sync/history"] = [PLAY, {**PLAY, "play_id": "p9", "watched_at": "2026-03-01T20:00:00Z"}]

    plain = module().build_index("history")
    events = module({**CFG, "_cw_history_rewatches": True}).build_index("history")

    assert len(plain) == 1 and next(iter(plain.values()))["watched_at"] == "2026-03-01T20:00:00Z"
    assert len(events) == 2


def test_ratings_index(api) -> None:
    index = module().build_index("ratings")

    item = next(iter(index.values()))
    assert item["rating"] == 8 and item["rated_at"] == RATING["rated_at"] and item["type"] == "movie"


def test_health_leaves_progress_out_for_a_free_account(api) -> None:
    assert module().health()["features"]["progress"] is True

    api.plan = "free"
    health = module().health()

    assert health["ok"] is True
    assert health["features"]["progress"] is False
    assert health["features"]["history"] is True


def test_status_read_maps_every_status_and_skips_unidentified_rows(api, monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.status_mapping import Status
    from providers.sync.bingebase._status import StatusAdapter

    api.full["/sync/status"] = [PLANNED, WATCHING, {"status": "dropped", "type": "show", "show": {"title": "X", "ids": {"bingebase": 11}}}]
    adapter = StatusAdapter(CFG)
    skipped: list[str] = []
    monkeypatch.setattr(adapter, "skip_unidentified", lambda reason: skipped.append(reason))

    records = adapter.read()

    assert set(records) == {"show:9", "movie:5"}
    assert records["show:9"].observation.status is Status.PLANNED
    assert records["movie:5"].observation.status is Status.WATCHING
    assert skipped == ["bingebase_status_missing_identity"]


def test_manifest_and_status_capabilities() -> None:
    from cw_platform.status_mapping import Status
    from providers.sync._mod_BINGEBASE import OPS
    from providers.sync.bingebase._status import StatusAdapter

    assert OPS.features() == {"watchlist": True, "history": True, "ratings": True, "progress": True, "playlists": True}
    assert OPS.is_configured(CFG) is True
    assert OPS.is_configured({"bingebase": {"access_token": "bb_at"}}) is False
    assert StatusAdapter.capabilities["shows"].writable == frozenset({Status.ON_HOLD, Status.DROPPED})
    assert StatusAdapter.capabilities["movies"].writable == frozenset({Status.DROPPED})


def test_status_read_leaves_out_titles_removed_from_the_catalog(api) -> None:
    from providers.sync.bingebase._status import StatusAdapter

    adapter = module()
    _common.feed_snapshot(adapter)
    api.tokens["status"] = "t2"
    api.feed.append(feed({"feature": "status", "op": "delete", "cause": "catalog",
                          "item": {"type": "show", "show": {"ids": {"bingebase": 9}}}}))

    assert set(StatusAdapter(CFG).read()) == {"movie:5"}
    assert [row["title"] for row in module().build_index("watchlist").values()] == ["Andor"]


def test_watched_threshold_change_keeps_the_pair_state_scope() -> None:
    from cw_platform.pair_scope import pair_feature_scope

    def scope(percent: int) -> str:
        cfg = {"bingebase": {"access_token": "x", "username": "u", "watched_percent": percent}, "trakt": {}}
        return pair_feature_scope(cfg, {"id": "p", "source": "TRAKT", "target": "BINGEBASE"}, "history", 1)

    assert scope(90) == scope(95)
