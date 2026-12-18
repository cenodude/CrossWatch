# tests/test_movieparadise_sync.py
# CrossWatch - Movie Paradise rate limits, change feed copy and sync reads
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import threading
import time
from typing import Any

import pytest

from cw_platform import movieparadise_http as mp_http


class _Resp:
    def __init__(self, payload: Any, status: int = 200, headers: dict[str, str] | None = None) -> None:
        self.payload = payload
        self.status_code = status
        self.headers = headers or {}

    def json(self) -> Any:
        return self.payload


SHOW = {"type": "show", "title": "Andor", "year": 2022, "ids": {"mp": 812345, "tmdb": 83867, "imdb": "tt9253284", "tvdb": 393189}}
MOVIE = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"mp": 778, "tmdb": 329865, "imdb": "tt2543164", "tvdb": None}}
EP_IDS = {"mp": 991, "tmdb": 1001, "imdb": None, "tvdb": 2002}


def _library(**extra: Any) -> dict[str, Any]:
    return {"status": "watching", "favorite": False, "rating": None, "rated_at": None,
            "added_at": "2025-03-01T18:00:00Z", "updated_at": "2026-10-20T21:14:03Z", **extra}


def _title(media: dict[str, Any], **state: Any) -> dict[str, Any]:
    base = {"library": None, "on_watchlist": False, "season_ratings": [], "episode_ratings": [],
            "watched": None, "history": [], "playback": []}
    base.update(state)
    return {"seq": 1, "entity": "title", "op": "upsert", "media_id": media["ids"]["mp"], "media": media, "state": base}


FEED = [
    _title(MOVIE, library=_library(status="watched", rating=8.5, rated_at="2026-01-02T10:00:00Z"),
           history=[{"id": "p:1", "type": "movie", "kind": "first_watch", "watched_at": "2026-01-01T20:00:00Z"},
                    {"id": "p:2", "type": "movie", "kind": "rewatch", "watched_at": "2026-02-01T20:00:00Z"}]),
    _title(SHOW, library=_library(status="not_started"), on_watchlist=True,
           season_ratings=[{"structure_epoch": 3, "season": {"number": 1, "ids": {"mp": 55, "tmdb": 77, "imdb": None, "tvdb": 88}}, "rating": 7, "rated_at": None}],
           episode_ratings=[{"structure_epoch": 3, "episode": {"season": 1, "number": 2, "ids": EP_IDS}, "rating": 9.1, "rated_at": "2026-03-01T10:00:00Z"}],
           watched={"structure_epoch": 3, "numbering": "mp", "last_updated_at": "2026-03-01T10:00:00Z", "seasons": [
               {"number": 1, "episodes": [{"number": 2, "ids": EP_IDS, "plays": 1, "claimed": False, "last_watched_at": None},
                                          {"number": 3, "ids": {"mp": 992, "tmdb": 1003, "imdb": None, "tvdb": 2003}, "plays": 0, "claimed": True, "last_watched_at": None}]}]},
           history=[{"id": "ea:5", "type": "episode", "kind": "first_watch", "watched_at": None, "structure_epoch": 3,
                     "numbering": "mp", "episode": {"season": 1, "number": 2, "ids": EP_IDS}}]),
    {"seq": 3, "entity": "list", "op": "upsert", "list_id": 77, "state": {"id": 77, "position": 1, "name": "Rainy", "description": None,
                                                                        "privacy": "private", "smart": False, "item_count": 2,
                                                                        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-02T00:00:00Z"}},
    {"seq": 4, "entity": "list_item", "op": "upsert", "list_id": 77, "media_id": 812345, "media": SHOW,
     "state": {"id": 2, "listed_at": "2026-01-02T00:00:00Z", "position": 2, "media": SHOW}},
    {"seq": 5, "entity": "list_item", "op": "upsert", "list_id": 77, "media_id": 778, "media": MOVIE,
     "state": {"id": 1, "listed_at": "2026-01-01T00:00:00Z", "position": 1, "media": MOVIE}},
]


@pytest.fixture(autouse=True)
def _clean_state():
    from providers.sync.movieparadise import _common

    mp_http.reset()
    _common._FEED_RUNS.clear()
    yield
    mp_http.reset()
    _common._FEED_RUNS.clear()


@pytest.fixture()
def feed(monkeypatch: pytest.MonkeyPatch, tmp_path):
    from providers.sync.movieparadise import _common

    pages: list[Any] = []
    calls: list[dict[str, Any]] = []

    def fake_request(adapter: Any, method: str, path: str, **kwargs: Any) -> _Resp:
        calls.append({"method": method, "path": path, **kwargs})
        if not pages:
            raise AssertionError(f"unexpected request {path}")
        nxt = pages.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        return _Resp(nxt)

    monkeypatch.setattr(_common, "request", fake_request)
    monkeypatch.setattr(_common, "feed_path", lambda adapter: tmp_path / "feed.json")
    return pages, calls


@pytest.fixture()
def adapter():
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule

    return MOVIEPARADISEModule({"movieparadise": {"access_token": "mp_at_x", "user_id": "40391"}}, instance_id="default")


def _page(items: list[Any], cursor: str, caught_up: bool) -> dict[str, Any]:
    return {"items": items, "next_cursor": cursor, "caught_up": caught_up, "as_of": "2026-11-28T10:00:00Z"}


def test_account_key_follows_user_not_rotating_token() -> None:
    assert mp_http.account_key({"user_id": "40391", "access_token": "a"}) == mp_http.account_key({"user_id": "40391", "access_token": "b"})
    assert mp_http.account_key({}, "P01") == "instance:P01"


def test_minute_limit_waits_and_day_limit_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []
    monkeypatch.setattr(mp_http, "_sleep", lambda seconds, background: slept.append(seconds))
    mp_http.record_response("user:1", 429, {"Retry-After": "3", "X-RateLimit-Policy": "minute"})
    mp_http.before_request("user:1", background=True)
    assert slept and 2 <= slept[0] <= 3

    mp_http.record_response("user:1", 429, {"Retry-After": "40000", "X-RateLimit-Policy": "write_items"})
    with pytest.raises(mp_http.LimitReached) as exc:
        mp_http.before_request("user:1", background=True)
    assert exc.value.policy == "write_items"


def test_long_wait_in_foreground_is_refused_not_slept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mp_http, "_sleep", lambda *a: pytest.fail("should not sleep"))
    mp_http.record_response("user:1", 429, {"Retry-After": "900", "X-RateLimit-Policy": "platform"})
    with pytest.raises(mp_http.LimitReached) as exc:
        mp_http.before_request("user:1", background=False)
    assert exc.value.policy == "platform"


def test_quota_observations_are_kept_per_account() -> None:
    mp_http.record_response("user:1", 200, {"X-RateLimit-Limit": "120", "X-RateLimit-Remaining": "117", "X-RateLimit-Reset": "28",
                                            "X-Items-Remaining": "9900", "X-Items-Pool-Remaining": "100000", "X-Items-Pool-Hold": "trakt_sync"})
    quota = mp_http.quota("user:1")
    assert quota["minute_remaining"] == 117
    assert quota["items_remaining"] == 9900
    assert quota["items_pool_hold"] == "trakt_sync"
    assert mp_http.quota("user:2").get("minute_remaining") is None


def test_writes_take_one_slot_per_account() -> None:
    order: list[str] = []
    inside = threading.Event()
    release = threading.Event()

    def first() -> None:
        with mp_http.write_slot("user:1"):
            order.append("first")
            inside.set()
            release.wait(2)

    t = threading.Thread(target=first)
    t.start()
    inside.wait(2)

    def second() -> None:
        with mp_http.write_slot("user:1"):
            order.append("second")

    t2 = threading.Thread(target=second)
    t2.start()
    time.sleep(0.1)
    assert order == ["first"]
    release.set()
    t.join(2)
    t2.join(2)
    assert order == ["first", "second"]
    assert mp_http.is_write("POST", "https://platform.movieparadise.app/v1/sync/history")
    assert not mp_http.is_write("POST", "https://platform.movieparadise.app/v1/scrobble")


def test_feed_bootstrap_then_cursor_reads(feed, adapter) -> None:
    from providers.sync.movieparadise import _common

    pages, calls = feed
    pages += [_page(FEED[:2], "c1", False), _page(FEED[2:], "c2", True)]
    store = _common.feed_snapshot(adapter)
    assert len(store["titles"]) == 2 and store["cursor"] == "c2"
    assert "cursor" not in calls[0]["params"] and calls[1]["params"]["cursor"] == "c1"

    pages.append(_page([{"seq": 9, "entity": "title", "op": "delete", "media_id": 778, "state": None}], "c3", True))
    store = _common.feed_snapshot(adapter)
    assert calls[-1]["params"]["cursor"] == "c2"
    assert set(store["titles"]) == {"812345"}


def test_feed_resync_after_410(feed, adapter) -> None:
    from providers.sync.movieparadise import _common

    pages, calls = feed
    pages += [_page(FEED, "c1", True)]
    _common.feed_snapshot(adapter)
    pages += [_common.MovieParadiseSyncError("resync_required", status=410), _page(FEED[:1], "n1", True)]
    store = _common.feed_snapshot(adapter)
    assert set(store["titles"]) == {"778"}
    assert "cursor" not in calls[-1]["params"]


def test_failed_feed_read_keeps_previous_copy(feed, adapter) -> None:
    from providers.sync.movieparadise import _common

    pages, _ = feed
    pages += [_page(FEED, "c1", True)]
    _common.feed_snapshot(adapter)
    pages += [_page(FEED[:1], "c2", False), _common.MovieParadiseSyncError("unavailable", status=503)]
    with pytest.raises(_common.MovieParadiseSyncError):
        _common.feed_snapshot(adapter)
    pages += [_page([], "c1b", True)]
    store = _common.feed_snapshot(adapter)
    assert len(store["titles"]) == 2


def test_feed_waits_for_publication_then_continues(feed, adapter, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.movieparadise import _common

    pauses: list[float] = []
    monkeypatch.setattr(_common, "_pause", lambda seconds: pauses.append(seconds))
    pages, _ = feed
    pages += [_page(FEED, "c1", False), _page([], "c2", False), _page([], "c2", False), _page([], "c3", True)]
    store = _common.feed_snapshot(adapter)
    assert pauses == [1.0, 1.0]
    assert store["cursor"] == "c3" and len(store["titles"]) == 2


def test_feed_still_publishing_uses_what_is_there(feed, adapter, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.movieparadise import _common

    monkeypatch.setattr(_common, "_pause", lambda seconds: None)
    pages, calls = feed
    pages += [_page(FEED, "c1", False)] + [_page([], "c2", False)] * _common.FEED_PUBLISH_WAITS
    store = _common.feed_snapshot(adapter)
    assert store["cursor"] == "c2" and len(store["titles"]) == 2
    assert len(calls) == 1 + _common.FEED_PUBLISH_WAITS


def test_reads_from_one_feed_copy(feed, adapter) -> None:
    from cw_platform.log_context import log_run_id

    pages, calls = feed
    pages += [_page(FEED, "c1", True)]
    token = log_run_id.set("run-1")
    try:
        _check_reads(adapter)
    finally:
        log_run_id.reset(token)
    assert len(calls) == 1


def test_one_run_reads_the_feed_file_and_keeps_no_rows_in_memory(feed, adapter, tmp_path) -> None:
    from cw_platform.log_context import log_run_id
    from providers.sync.movieparadise import _common

    pages, calls = feed
    pages += [_page(FEED, "c1", True), _page([], "c2", True)]
    token = log_run_id.set("run-1")
    try:
        _common.feed_snapshot(adapter)
        assert all(isinstance(part, str) for marker in _common._FEED_RUNS.values() for part in marker)
        path = tmp_path / "feed.json"
        stored = json.loads(path.read_text(encoding="utf-8"))
        stored["titles"].pop(next(iter(stored["titles"])))
        path.write_text(json.dumps(stored), encoding="utf-8")
        assert len(_common.feed_snapshot(adapter)["titles"]) == 1

        stored["cursor"] = "old"
        path.write_text(json.dumps(stored), encoding="utf-8")
        _common.feed_snapshot(adapter)
    finally:
        log_run_id.reset(token)
    assert [call["params"].get("cursor") for call in calls] == [None, "old"]


def _check_reads(adapter) -> None:
    watchlist = adapter.build_index("watchlist")
    assert [item["title"] for item in watchlist.values()] == ["Andor"]

    ratings = adapter.build_index("ratings")
    by_type = {item["type"]: item for item in ratings.values()}
    assert by_type["movie"]["rating"] == 8.5
    assert by_type["season"]["season"] == 1 and by_type["season"]["rating"] == 7.0
    assert by_type["episode"]["episode"] == 2 and by_type["episode"]["ids"] == {"tmdb": "1001", "tvdb": "2002"}
    assert by_type["episode"]["show_ids"]["tmdb"] == "83867"

    history = adapter.build_index("history")
    movie = next(item for item in history.values() if item["type"] == "movie")
    assert movie["watched_at"] == "2026-02-01T20:00:00Z"
    episodes = sorted((item for item in history.values() if item["type"] == "episode"), key=lambda item: item["episode"])
    assert [item["episode"] for item in episodes] == [2, 3]
    assert all("watched_at" not in item for item in episodes)


def test_history_event_mode_keeps_every_play(feed) -> None:
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule

    pages, _ = feed
    pages += [_page(FEED, "c1", True)]
    module = MOVIEPARADISEModule({"movieparadise": {"access_token": "x", "user_id": "1"}, "_cw_history_rewatches": True}, instance_id="default")
    history = module.build_index("history")
    plays = sorted(str(item.get("_movieparadise_play_id")) for item in history.values() if item["type"] == "movie")
    assert plays == ["p:1", "p:2"]


def test_playlists_from_feed_copy(feed, adapter) -> None:
    from providers.sync._mod_MOVIEPARADISE import OPS

    pages, _ = feed
    pages += [_page(FEED, "c1", True), _page([], "c2", True)]
    cfg = adapter.config
    resources = OPS.list_playlist_resources(cfg, instance="default")
    assert [(r.id, r.name, r.kind) for r in resources] == [("77", "Rainy", "regular")]
    snapshot = OPS.get_playlist_snapshot(cfg, "77", instance="default")
    assert [item.item["title"] for item in snapshot.items] == ["Arrival", "Andor"]


def test_manifest_reads_and_writes() -> None:
    from providers.sync._mod_MOVIEPARADISE import OPS, get_manifest

    caps = OPS.capabilities()
    assert get_manifest()["bidirectional"] is True and "read_only" not in caps
    assert all(caps[feature]["write"] is True and caps[feature]["batch_size"] == 100 for feature in ("watchlist", "history", "ratings"))
    assert caps["history"]["rewatches"]["write"] is True
    assert caps["history"]["unknown_dates"]["write"] is True and caps["history"]["unknown_dates"]["rewatches"]["write"] is False
    assert caps["playlists"]["delete"] is False and caps["playlists"]["reorder"] is True
    assert get_manifest()["features"]["progress"] is True
    assert caps["progress"]["types"] == {"movies": True, "shows": False, "seasons": False, "episodes": True}


def _status_change(media: dict[str, Any], status: str | None, **state: Any) -> dict[str, Any]:
    library = _library(status=status) if status else None
    return _title(media, library=library, **state)


def test_status_adapter_maps_every_movie_paradise_status(feed) -> None:
    from cw_platform.status_mapping import ReadState, Status
    from providers.sync.movieparadise._status import StatusAdapter

    pages, _ = feed
    shows = {name: {**SHOW, "title": name, "ids": {**SHOW["ids"], "mp": mp, "tmdb": mp}}
             for name, mp in (("Watching", 1), ("A while", 2), ("Caught up", 3), ("Done", 4), ("Paused", 5), ("Dropped", 6), ("Planned", 7))}
    changes = [_status_change(shows["Watching"], "watching"), _status_change(shows["A while"], "been_a_while"),
               _status_change(shows["Caught up"], "up_to_date"), _status_change(shows["Done"], "finished"),
               _status_change(shows["Paused"], "paused"), _status_change(shows["Dropped"], "dropped"),
               _status_change(shows["Planned"], "not_started", on_watchlist=True),
               _status_change(MOVIE, "dropped"), _status_change({**MOVIE, "title": "Untracked", "ids": {**MOVIE["ids"], "mp": 9, "tmdb": 9}}, None)]
    pages += [_page(changes, "c1", True)]
    rows = StatusAdapter({"movieparadise": {"access_token": "x", "user_id": "1"}}).read()
    got = {row.item["title"]: (row.observation.state, row.observation.status) for row in rows.values()}
    assert got["Watching"] == (ReadState.PRESENT, Status.WATCHING)
    assert got["A while"] == (ReadState.PRESENT, Status.WATCHING)
    assert got["Caught up"][0] == ReadState.UNKNOWN
    assert got["Done"] == (ReadState.PRESENT, Status.COMPLETED)
    assert got["Paused"] == (ReadState.PRESENT, Status.ON_HOLD)
    assert got["Dropped"] == (ReadState.PRESENT, Status.DROPPED)
    assert got["Planned"] == (ReadState.PRESENT, Status.PLANNED)
    assert got["Arrival"] == (ReadState.PRESENT, Status.DROPPED)
    assert got["Untracked"][0] == ReadState.ABSENT
    assert rows["show:7"].observation.watchlisted is True


def test_status_adapter_writes_paused_and_dropped_for_shows_only() -> None:
    from providers.sync._status_mapping import provider_caps

    caps = provider_caps("MOVIEPARADISE")
    assert caps["media"]["shows"]["readable"] == ["watching", "on_hold", "dropped", "completed"]
    assert caps["media"]["movies"]["readable"] == ["watching", "dropped", "completed"]
    assert caps["media"]["shows"]["writable"] == ["on_hold", "dropped"]
    assert caps["media"]["movies"]["writable"] == []


@pytest.mark.parametrize(("policy", "wait", "expected"), [
    ("write_items", 40000, "Movie Paradise daily write limit reached, resets at 00:00 UTC"),
    ("platform", 3, "Movie Paradise is busy, try again in 3s"),
])
def test_limit_errors_read_as_plain_messages(monkeypatch: pytest.MonkeyPatch, adapter, policy: str, wait: int, expected: str) -> None:
    from providers.auth import _auth_MOVIEPARADISE as auth
    from providers.sync.movieparadise import _common

    def refused(*args: Any, **kwargs: Any) -> Any:
        raise mp_http.LimitReached(policy, wait)

    monkeypatch.setattr(auth, "request_with_auth", refused)
    with pytest.raises(_common.MovieParadiseSyncError) as exc:
        _common.request(adapter, "GET", "/v1/sync/changes")
    assert str(exc.value) == expected
    assert exc.value.reason == "rate_limited" and exc.value.detail == policy


def test_provider_429_names_the_held_pool(monkeypatch: pytest.MonkeyPatch, adapter) -> None:
    from providers.auth import _auth_MOVIEPARADISE as auth
    from providers.sync.movieparadise import _common

    key = _common.account_key(adapter)
    mp_http.record_response(key, 200, {"X-Items-Pool-Remaining": "100000", "X-Items-Pool-Hold": "trakt_sync"})
    answer = _Resp({"code": "quota_exceeded"}, 429, {"Retry-After": "36000", "X-RateLimit-Policy": "write_items"})
    monkeypatch.setattr(auth, "request_with_auth", lambda *a, **k: answer)
    with pytest.raises(_common.MovieParadiseSyncError) as exc:
        _common.request(adapter, "POST", "/v1/sync/history", json={"items": []})
    assert str(exc.value).startswith("Movie Paradise daily write limit reached, resets at 00:00 UTC")
    assert "Trakt sync" in str(exc.value)
    assert exc.value.retry_after == 36000


def test_unavailable_and_expired_access_read_as_plain_messages(monkeypatch: pytest.MonkeyPatch, adapter) -> None:
    from providers.auth import _auth_MOVIEPARADISE as auth
    from providers.sync.movieparadise import _common

    for answer, expected in ((_Resp({"code": "unavailable"}, 503, {"Retry-After": "5"}), "Movie Paradise is temporarily unavailable, try again later"),
                             (_Resp({"code": "invalid_token"}, 401), "Movie Paradise access expired or was revoked, connect again in Settings")):
        monkeypatch.setattr(auth, "request_with_auth", lambda *a, answer=answer, **k: answer)
        with pytest.raises(_common.MovieParadiseSyncError) as exc:
            _common.request(adapter, "GET", "/v1/me")
        assert str(exc.value) == expected


def test_capture_reads_the_feed_once_and_leaves_the_copy_alone(feed, tmp_path) -> None:
    from cw_platform import capture_mode
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule

    pages, calls = feed
    path = tmp_path / "feed.json"
    pages += [_page(FEED, "c1", True), _page([], "c2", True), _page([], "c3", True)]
    cfg = {"movieparadise": {"access_token": "x", "user_id": "1"}}
    MOVIEPARADISEModule(cfg, instance_id="default").build_index("watchlist")
    before = path.read_bytes()
    for feature in ("watchlist", "ratings", "history"):
        with capture_mode.capture("MOVIEPARADISE", "default", feature, "20261128T200000Z"):
            assert MOVIEPARADISEModule(cfg, instance_id="default").build_index(feature)
    assert len(calls) == 2
    assert path.read_bytes() == before
    with capture_mode.capture("MOVIEPARADISE", "default", "ratings", "20261128T210000Z"):
        MOVIEPARADISEModule(cfg, instance_id="default").build_index("ratings")
    assert len(calls) == 3


def test_capture_done_removes_capture_copies_and_keeps_the_feed(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    from providers.sync import _mod_MOVIEPARADISE
    from providers.sync.movieparadise import _common

    monkeypatch.setattr(_common, "CONFIG_BASE", lambda: tmp_path)
    folder = tmp_path / "state" / "movieparadise"
    folder.mkdir(parents=True)
    for name in ("aaaa.json", "aaaa.capture.json", "bbbb.capture.json"):
        (folder / name).write_text("{}", encoding="utf-8")

    _mod_MOVIEPARADISE.OPS.capture_done()

    assert sorted(path.name for path in folder.iterdir()) == ["aaaa.json"]


def test_cleanup_reads_the_current_state_every_time(feed) -> None:
    from cw_platform import capture_mode
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule

    pages, calls = feed
    pages += [_page(FEED, "c1", True), _page([], "c2", True)]
    cfg = {"movieparadise": {"access_token": "x", "user_id": "1"}}
    for _ in range(2):
        with capture_mode.capture("MOVIEPARADISE", "default", "ratings", "tools-clear"):
            MOVIEPARADISEModule(cfg, instance_id="default").build_index("ratings")
    assert len(calls) == 2 and calls[1]["params"]["cursor"] == "c1"


def test_capture_leaves_up_to_date_shows_out(feed) -> None:
    from services import capture_statuses

    pages, _ = feed
    shows = [{**SHOW, "title": name, "ids": {**SHOW["ids"], "mp": mp, "tmdb": mp}} for name, mp in (("Paused", 1), ("Caught up", 2))]
    pages += [_page([_status_change(shows[0], "paused"), _status_change(shows[1], "up_to_date")], "c1", True)]
    out = capture_statuses.capture_statuses({"movieparadise": {"access_token": "x", "user_id": "1"}}, "MOVIEPARADISE", "default")
    assert out is not None
    assert [row["item"]["title"] for row in out["items"]] == ["Paused"]


def test_full_restore_puts_history_before_ratings() -> None:
    from cw_platform.modules_registry import load_sync_ops
    from services import snapshots

    children = [{"feature": name} for name in ("watchlist", "ratings", "history")]
    order = lambda provider: [c["feature"] for c in sorted(children, key=lambda c: snapshots._restore_rank(load_sync_ops(provider), c))]
    assert order("MOVIEPARADISE") == ["watchlist", "history", "ratings"]
    assert order("TRAKT") == ["watchlist", "ratings", "history"]


def test_fix_matching_log_filter_and_analyzer_know_movie_paradise() -> None:
    from pathlib import Path as _Path
    from services import analyzer
    from services.interactive_sync_catalogs import search_catalogs

    cfg = {"tmdb": {"api_key": "k"}, "movieparadise": {"access_token": "x", "user_id": "1"}}
    assert search_catalogs(cfg, {"provider": "MOVIEPARADISE", "instance": "default"})["catalogs"] == [{"id": "tmdb", "label": "TMDb metadata"}]
    assert search_catalogs({**cfg, "movieparadise": {}}, {"provider": "MOVIEPARADISE", "instance": "default"})["catalogs"] == []
    assert analyzer._is_tracker_to_media_server("MOVIEPARADISE", ["PLEX"])
    assert '"MOVIEPARADISE-SINK"' in (_Path(__file__).parents[1] / "assets" / "helpers" / "details-log.js").read_text("utf-8")


def test_dropped_shows_are_read_for_ignore_and_tag_elsewhere(feed) -> None:
    from cw_platform.orchestrator._dropped import matches_dropped_show, reads_dropped, tags_dropped
    from cw_platform.modules_registry import load_sync_ops
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule
    from api.syncAPI import _DROPPED_SHOW_PROVIDERS

    pages, _ = feed
    dropped_movie = {**MOVIE, "ids": {**MOVIE["ids"], "mp": 779, "tmdb": 1}}
    pages += [_page([_title(SHOW, library=_library(status="dropped")), _title(dropped_movie, library=_library(status="dropped"))], "c1", True)]
    ops = load_sync_ops("MOVIEPARADISE")
    assert reads_dropped(ops) and tags_dropped(ops) and "movieparadise" in _DROPPED_SHOW_PROVIDERS
    tokens = MOVIEPARADISEModule({"movieparadise": {"access_token": "x", "user_id": "1"}}, instance_id="default").dropped_show_tokens()
    assert {"tmdb:83867", "tvdb:393189", "imdb:tt9253284"} <= tokens and "tmdb:1" not in tokens
    episode = {"type": "episode", "show_ids": {"tmdb": "83867"}, "ids": {"tmdb": "5"}, "season": 1, "episode": 1}
    assert matches_dropped_show(episode, tokens)
    assert not matches_dropped_show({"type": "episode", "show_ids": {"tmdb": "1"}, "ids": {}, "season": 1, "episode": 1}, tokens)


def test_dropped_shows_read_failure_drops_nothing(feed) -> None:
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule
    from providers.sync.movieparadise._common import MovieParadiseSyncError

    pages, _ = feed
    pages.append(MovieParadiseSyncError("unavailable", status=503))
    assert MOVIEPARADISEModule({"movieparadise": {"access_token": "x", "user_id": "1"}}, instance_id="default").dropped_show_tokens() == set()


def test_continue_watching_lists_and_changes_resume_points(feed, monkeypatch: pytest.MonkeyPatch) -> None:
    from services.playback_progress.adapters.movieparadise import MovieParadisePlaybackAdapter
    from services.playback_progress.service import PlaybackProgressService
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule

    pages, _ = feed
    points = [
        {"id": "pb:778", "type": "movie", "position_ms": 2784000, "duration_ms": 6960000, "progress": 40, "source": "plex", "event_at": "2026-11-28T22:13:58Z"},
    ]
    episode_points = [
        {"id": "pb:812345:991", "type": "episode", "structure_epoch": 3, "numbering": "mp", "episode": {"season": 1, "number": 2, "ids": EP_IDS},
         "position_ms": 600000, "duration_ms": None, "progress": None, "source": "api", "event_at": "2026-11-28T22:14:00Z"},
        {"id": "pb:812345:992", "type": "episode", "episode": {"season": 1, "number": 3, "ids": EP_IDS},
         "position_ms": 900000, "duration_ms": 3000000, "progress": 30, "source": "jellyfin", "event_at": "2026-11-28T22:15:00Z"},
        {"id": "pb:812345", "type": "show", "position_ms": 1, "duration_ms": 2, "progress": 50, "source": "api", "event_at": "2026-11-28T22:16:00Z"},
    ]
    from collections import OrderedDict
    from providers.sync.movieparadise import _progress

    monkeypatch.setattr(_progress, "_EPISODE_NAMES", OrderedDict())
    monkeypatch.setattr(_progress, "_EPISODE_NAMES_PAUSE", {"until": 0.0})
    pages += [_page([_title(MOVIE, playback=points), _title(SHOW, playback=episode_points)], "c1", True),
              {"items": [{"season": 1, "number": 2, "name": "That Would Be Me"}, {"season": 1, "number": 3, "name": "Reckoning"}]}]
    cfg = {"movieparadise": {"access_token": "x", "user_id": "1"}}
    mp_http.record_capabilities(_common_key(cfg), {"limits": {"tier": "premium"}})
    adapter = MovieParadisePlaybackAdapter()
    caps = adapter.capabilities(cfg, instance_id="default", instance_label="Default")
    assert caps.read and caps.mark_watched and caps.bulk_mark_watched
    assert caps.update_progress and caps.remove_progress and caps.bulk_remove_progress and caps.bulk_update_progress
    listed = adapter.list_progress(cfg, instance_id="default", instance_label="Default")
    assert listed.ok
    rows = {row.remote_id: row for row in listed.items}
    assert set(rows) == {"pb:778", "pb:812345:992"}
    movie, episode = rows["pb:778"], rows["pb:812345:992"]
    assert (movie.media_type, movie.progress_percent, movie.duration_seconds, movie.remaining_seconds, movie.source_app) == ("movie", 40.0, 6960, 4176, "plex")
    assert (episode.media_type, episode.season, episode.episode, episode.series_title) == ("episode", 1, 3, "Andor")
    assert (movie.episode_title, episode.episode_title) == ("", "Reckoning")
    assert [call["path"] for call in feed[1]][-1] == "/v1/titles/mp:812345/episodes"
    assert all(row.can_mark_watched and row.can_remove_progress and row.can_update_progress for row in rows.values())
    sent = []
    monkeypatch.setattr(MOVIEPARADISEModule, "add", lambda self, feature, items, dry_run=False: sent.append((feature, list(items)))
                        or {"ok": True, "count": 1, "confirmed_keys": ["k"]})
    monkeypatch.setattr(MOVIEPARADISEModule, "remove", lambda self, feature, items, dry_run=False: sent.append((feature, list(items)))
                        or {"ok": True, "count": 1, "confirmed_keys": ["k"]})
    done = adapter.mark_watched(cfg, movie.to_dict(), instance_id="default", instance_label="Default", watched_at="2026-11-29T10:00:00Z")
    assert done.ok and sent[0][0] == "history" and sent[0][1][0]["watched_at"] == "2026-11-29T10:00:00Z"
    assert adapter.update_progress(cfg, movie.to_dict(), 50, instance_id="default", instance_label="Default").ok
    assert sent[1][0] == "progress" and (sent[1][1][0]["progress_ms"], sent[1][1][0]["duration_ms"]) == (3480000, 6960000)
    assert adapter.remove_progress(cfg, movie.to_dict(), instance_id="default", instance_label="Default").ok
    monkeypatch.setattr(MOVIEPARADISEModule, "add", lambda self, feature, items, dry_run=False: {
        "ok": True, "count": 0, "confirmed_keys": [], "results": [{"status": "skipped", "reason": "movieparadise_newer_position"}]})
    refused = adapter.update_progress(cfg, movie.to_dict(), 70, instance_id="default", instance_label="Default")
    assert not refused.ok and refused.reason == "movieparadise_newer_position" and "Newer" not in refused.message
    assert sent[2][0] == "progress" and sent[2][1][0]["_movieparadise_paused_at"] == "2026-11-28T22:13:58Z"
    mp_http.record_capabilities(_common_key(cfg), {"limits": {"tier": "free"}})
    free = adapter.capabilities(cfg, instance_id="default", instance_label="Default")
    assert free.read and free.mark_watched and not (free.update_progress or free.remove_progress)
    assert "movieparadise" in PlaybackProgressService().adapters


def test_episode_names_are_cached_per_season_and_failures_leave_the_title_empty(feed, adapter, monkeypatch: pytest.MonkeyPatch) -> None:
    from collections import OrderedDict
    from providers.sync.movieparadise import _progress
    from providers.sync.movieparadise._common import MovieParadiseSyncError

    monkeypatch.setattr(_progress, "_EPISODE_NAMES", OrderedDict())
    monkeypatch.setattr(_progress, "_EPISODE_NAMES_PAUSE", {"until": 0.0})
    pages, calls = feed
    item = {"type": "episode", "show_ids": {"tmdb": 83867}, "season": 2, "episode": 5}
    pages.append(MovieParadiseSyncError("unavailable", status=503))
    assert _progress.episode_name(adapter, item) == ""
    assert _progress.episode_name(adapter, {**item, "episode": 6}) == ""
    assert _progress.episode_name(adapter, {**item, "season": 3}) == ""
    assert len(calls) == 1
    monkeypatch.setattr(_progress, "_EPISODE_NAMES", OrderedDict())
    monkeypatch.setattr(_progress, "_EPISODE_NAMES_PAUSE", {"until": 0.0})
    pages.append({"items": [{"season": 2, "number": 5, "name": "The Scraper"}]})
    assert _progress.episode_name(adapter, item) == "The Scraper"
    assert _progress.episode_name(adapter, {**item, "episode": 6}) == ""
    assert len(calls) == 2 and calls[-1]["params"] == {"season": 2}
    assert _progress.episode_name(adapter, {"type": "movie", "ids": {"tmdb": 1}}) == ""


def _common_key(cfg: dict[str, Any]) -> str:
    from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule
    from providers.sync.movieparadise._common import account_key

    return account_key(MOVIEPARADISEModule(cfg, instance_id="default"))


def test_empty_feed_page_waits_as_long_as_movie_paradise_asks(monkeypatch: pytest.MonkeyPatch, adapter, tmp_path) -> None:
    from providers.sync.movieparadise import _common

    answers = [_Resp(_page([], "c1", False), headers={"Retry-After": "2"}), _Resp(_page(FEED, "c2", True))]
    paused: list[float] = []
    monkeypatch.setattr(_common, "request", lambda *a, **k: answers.pop(0))
    monkeypatch.setattr(_common, "feed_path", lambda adapter: tmp_path / "feed.json")
    monkeypatch.setattr(_common, "_pause", paused.append)
    _common.feed_snapshot(adapter)
    assert paused == [2.0]
