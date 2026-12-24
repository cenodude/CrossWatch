# tests/test_bingebase_writes.py
# CrossWatch - BingeBase batch writes, per-item answers, limits, resume points, status and lists
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform import bingebase_http as bb_http
from test_bingebase_sync import CFG, LIST, MOVIE, Resp, api, module, page
from providers.sync.bingebase import _common

assert api

MOVIE_ITEM = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865", "imdb": "tt2543164"}}
SHOW_ITEM = {"type": "show", "title": "Andor", "year": 2022, "ids": {"tmdb": "83867", "tvdb": "393189"}}
EPISODE_ITEM = {"type": "episode", "title": "Andor - S01E02", "series_title": "Andor", "season": 1, "episode": 2,
                "ids": {"tmdb": "1001"}, "show_ids": {"tmdb": "83867", "tvdb": "393189"}, "watched_at": "2026-01-01T20:00:00Z"}


def answer(*rows: dict[str, Any], **extra: Any) -> Resp:
    return Resp({"results": [{"index": n, **row} for n, row in enumerate(rows)], "complete": True, **extra})


def bodies(api, path: str) -> list[dict[str, Any]]:
    return [call["json"] for call in api.writes() if call["path"] == path]


def test_watchlist_add_and_remove_payloads(api) -> None:
    adapter = module()

    added = adapter.add("watchlist", [MOVIE_ITEM, SHOW_ITEM])
    removed = adapter.remove("watchlist", [SHOW_ITEM])

    assert added["ok"] and added["count"] == 2
    assert removed["ok"] and removed["count"] == 1
    assert bodies(api, "/sync/watchlist") == [{"items": [{"type": "movie", "ids": {"tmdb": 329865, "imdb": "tt2543164"}},
                                                         {"type": "show", "ids": {"tmdb": 83867, "tvdb": 393189}}]}]
    assert bodies(api, "/sync/watchlist/remove") == [{"items": [{"type": "show", "ids": {"tmdb": 83867, "tvdb": 393189}}]}]
    assert all(call["headers"]["Idempotency-Key"].startswith("cw-") for call in api.writes())


def test_watchlist_add_of_a_title_with_another_status_is_already_watched(api) -> None:
    api.answers.append(answer({"status": "existing", "current_status": "completed"}, {"status": "existing", "current_status": "plan_to_watch"}))

    res = module().add("watchlist", [MOVIE_ITEM, SHOW_ITEM])

    assert res["count"] == 1
    assert [row["reason"] for row in res["unresolved"]] == ["bingebase_already_watched"]


def test_watchlist_remove_of_a_title_that_is_not_planned_is_confirmed(api) -> None:
    api.answers.append(answer({"status": "skipped", "reason": "has_status"}, {"status": "not_found"}))

    res = module().remove("watchlist", [MOVIE_ITEM, SHOW_ITEM])

    assert res["ok"] and res["count"] == 2


def test_items_without_supported_ids_never_reach_the_api(api) -> None:
    res = module().add("watchlist", [{"type": "movie", "title": "X", "ids": {"slug": "x"}}])

    assert res["ok"] is False
    assert res["unresolved"][0]["reason"] == "missing_supported_id"
    assert api.writes() == []


def test_history_add_sends_watched_at_and_episode_coordinates(api) -> None:
    unknown = {**MOVIE_ITEM, "watched_at": None, "_cw_unknown_watch": True}

    res = module().add("history", [EPISODE_ITEM, unknown])

    assert res["ok"] and res["count"] == 2
    items = bodies(api, "/sync/history")[0]["items"]
    assert items[0] == {"type": "episode", "show": {"ids": {"tmdb": 83867, "tvdb": 393189}}, "season": 1, "number": 2,
                        "ids": {"tmdb": 1001}, "watched_at": "2026-01-01T20:00:00Z"}
    assert "watched_at" in items[1] and items[1]["watched_at"] is None


def test_grouped_history_plays_name_the_bingebase_numbering(api) -> None:
    grouped = {"type": "episode", "series_title": "Monk", "season": 1, "episode": 2, "show_ids": {"tmdb": "1695", "tvdb": "78490"},
               "watched_at": "2026-12-05T20:00:00Z", "_cw_episode_group": "Monk pilot"}

    res = module().add("history", [grouped, EPISODE_ITEM])

    assert res["ok"] and res["count"] == 2
    items = bodies(api, "/sync/history")[0]["items"]
    assert items[0] == {"type": "episode", "show": {"ids": {"tmdb": 1695, "tvdb": 78490}}, "season": 1, "number": 2,
                        "numbering": "tvdb", "watched_at": "2026-12-05T20:00:00Z"}
    assert "numbering" not in items[1]


def test_history_add_goes_in_batches_of_250(api) -> None:
    items = [{**MOVIE_ITEM, "ids": {"tmdb": str(n)}, "watched_at": f"2026-01-01T{n % 24:02d}:00:00Z"} for n in range(1, 302)]

    res = module().add("history", items)

    assert res["count"] == 301
    assert [len(body["items"]) for body in bodies(api, "/sync/history")] == [250, 51]


def test_history_remove_without_rewatches_clears_every_play_of_the_title(api) -> None:
    module().remove("history", [{**MOVIE_ITEM, "watched_at": "2026-01-01T20:00:00Z", "_bingebase_play_id": "p1"}])

    assert bodies(api, "/sync/history/remove")[0]["items"] == [{"type": "movie", "ids": {"tmdb": 329865, "imdb": "tt2543164"}}]


def test_history_remove_with_rewatches_uses_the_play_id(api) -> None:
    api.answers.append(answer({"status": "removed"}, {"status": "not_found"}))

    res = module({**CFG, "_cw_history_rewatches": True}).remove(
        "history", [{**MOVIE_ITEM, "watched_at": "2026-01-01T20:00:00Z", "_bingebase_play_id": "p1"}, EPISODE_ITEM])

    assert res["ok"] and res["count"] == 2
    items = bodies(api, "/sync/history/remove")[0]["items"]
    assert items[0] == {"play_id": "p1"}
    assert items[1]["show"] == {"ids": {"tmdb": 83867, "tvdb": 393189}} and "watched_at" not in items[1]


def test_ratings_are_whole_numbers_and_bad_values_stay_local(api) -> None:
    res = module().add("ratings", [{**MOVIE_ITEM, "rating": 7.5, "rated_at": "2026-01-01T00:00:00Z"}, {**SHOW_ITEM, "rating": 0}])

    assert res["count"] == 1
    assert res["unresolved"][0]["reason"] == "missing_or_invalid_rating"
    assert bodies(api, "/sync/ratings")[0]["items"] == [{"type": "movie", "ids": {"tmdb": 329865, "imdb": "tt2543164"},
                                                         "rating": 8, "rated_at": "2026-01-01T00:00:00Z"}]


def test_deferred_items_are_retried_once(api) -> None:
    api.answers.extend([answer({"status": "deferred", "reason": "time_budget"}, {"status": "added"}),
                        answer({"status": "deferred", "reason": "conflict"})])

    res = module().add("watchlist", [MOVIE_ITEM, SHOW_ITEM])

    assert [len(body["items"]) for body in bodies(api, "/sync/watchlist")] == [2, 1]
    assert res["count"] == 1
    assert res["unresolved"][0]["reason"] == "bingebase_retry_later"


def test_rate_limit_stops_the_remaining_batches(api) -> None:
    items = [{**MOVIE_ITEM, "ids": {"tmdb": str(n)}} for n in range(1, 1002)]
    api.answers.append(bb_http.LimitReached(bb_http.DAY_POLICY, 3600))

    res = module().add("watchlist", items)

    assert len(api.writes()) == 1
    assert res["ok"] is False and res["count"] == 0
    assert {row["reason"] for row in res["unresolved"]} == {"bingebase_waiting_daily_limit"}
    assert len(res["unresolved"]) == 1001


def test_server_error_defers_instead_of_failing_hard(api) -> None:
    api.answers.append(Resp({}, status=503))

    res = module().add("ratings", [{**MOVIE_ITEM, "rating": 8}])

    assert res["unresolved"][0]["reason"] == "bingebase_retry_later"


def test_removal_limit_stops_later_batches(api) -> None:
    items = [{**MOVIE_ITEM, "ids": {"tmdb": str(n)}, "rating": 5} for n in range(1, 502)]
    api.answers.append(lambda body: answer(*[{"status": "deferred", "reason": "removal_limit"}] * len(body["items"]),
                                           removal_limit={"approval_url": "https://bingebase.com/settings/apps",
                                                          "allowed": 500, "remaining": 0}))

    res = module().remove("ratings", items)

    assert len(api.writes()) == 1
    assert len(res["unresolved"]) == 501
    assert {row["reason"] for row in res["unresolved"]} == {"bingebase_removal_limit"}


def test_dry_run_sends_nothing(api) -> None:
    res = module().add("history", [EPISODE_ITEM], dry_run=True)

    assert res["count"] == 1 and res.get("dry_run")
    assert api.writes() == []


def test_unknown_item_reason_keeps_the_raw_answer_as_message(api) -> None:
    api.answers.append(answer({"status": "invalid", "reason": "progress_required"}))

    res = module().add("watchlist", [MOVIE_ITEM])

    assert res["unresolved"][0]["reason"] == "bingebase_rejected"
    assert res["unresolved"][0]["message"] == "BingeBase answered invalid: progress_required"


def test_unknown_reason_maps_to_rejected_and_known_ones_to_their_code() -> None:
    assert _common.reason_code("not_aired") == "bingebase_not_aired"
    assert _common.reason_code("something_new") == "bingebase_rejected"
    assert _common.reason_code("not_in_catalog") == "media_not_found"


def test_writes_make_the_next_read_check_activity_again(api) -> None:
    from cw_platform.log_context import log_run_id

    token = log_run_id.set("run-w")
    try:
        adapter = module()
        _common.feed_snapshot(adapter)
        adapter.add("watchlist", [MOVIE_ITEM])
        api.calls.clear()
        _common.feed_snapshot(adapter)
        assert api.paths() == ["/sync/last_activities"]
    finally:
        log_run_id.reset(token)


def test_same_watch_adds_merge_plays_inside_the_window(api) -> None:
    from providers.sync._mod_BINGEBASE import OPS

    close = {**MOVIE_ITEM, "ids": {"tmdb": "329865"}, "watched_at": "2026-01-01T23:00:00Z"}
    far = {**MOVIE_ITEM, "ids": {"tmdb": "329865"}, "watched_at": "2026-01-03T20:00:00Z"}

    keep, merged = OPS.same_watch_adds(CFG, [close, far], feature="history")

    assert keep == [far] and merged == [close]
    assert OPS.same_watch_adds(CFG, [close], feature="ratings") == ([close], [])


def test_dropped_tokens_and_tagging(api) -> None:
    api.full["/sync/status"] = [{"status": "dropped", "type": "show", "show": {"title": "Andor", "ids": {"bingebase": 9, "tmdb": 83867}}},
                                {"status": "watching", "type": "show", "show": {"title": "Severance", "ids": {"bingebase": 12, "tmdb": 95396}}}]
    adapter = module()

    assert "tmdb:83867" in adapter.dropped_show_tokens()
    res = adapter.tag_dropped_shows([{"type": "show", "ids": {"tmdb": "95396"}}, {"type": "show", "ids": {"tmdb": "83867"}},
                                     {"type": "show", "ids": {"tmdb": "1"}}])

    assert res == {"attempted": 1, "confirmed": 1, "skipped": 1, "not_found": 1, "errors": 0}
    assert bodies(api, "/sync/status")[0]["items"] == [{"type": "show", "ids": {"tmdb": 95396, "bingebase": 12}, "status": "dropped"}]


def test_status_writes_send_the_native_status_in_one_batch(api) -> None:
    from cw_platform.status_mapping import Status
    from providers.sync.bingebase._status import StatusAdapter

    adapter = StatusAdapter(CFG)
    records = adapter.read()

    errors = adapter.write_many([(records["show:9"], Status.ON_HOLD), (records["movie:5"], Status.DROPPED),
                                 (records["movie:5"], Status.ON_HOLD)])

    assert errors[0] is None and errors[1] is None and errors[2] is not None
    assert bodies(api, "/sync/status") == [{"items": [
        {"type": "show", "ids": {"tmdb": 83867, "tvdb": 393189, "bingebase": 9}, "status": "on_hold"},
        {"type": "movie", "ids": {"tmdb": 329865, "imdb": "tt2543164", "bingebase": 5}, "status": "dropped"}]}]


def test_status_write_waits_on_the_daily_limit_without_failing_the_title(api) -> None:
    from cw_platform.status_mapping import Status
    from providers.sync._status_mapping import StatusWriteNotSent
    from providers.sync.bingebase._status import StatusAdapter

    adapter = StatusAdapter(CFG)
    records = adapter.read()
    api.answers.append(bb_http.LimitReached(bb_http.DAY_POLICY, 60))

    errors = adapter.write_many([(records["show:9"], Status.DROPPED)])

    assert isinstance(errors[0], StatusWriteNotSent)


POINT = {"playback_id": "pb1", "progress": 25.0, "position_seconds": 1500, "duration_seconds": 6000,
         "paused_at": "2026-02-01T00:00:00Z", "type": "movie", "movie": MOVIE}
PROGRESS_ITEM = {**MOVIE_ITEM, "progress_ms": 3_000_000, "duration_ms": 6_000_000, "progress_percent": 50.0,
                 "progress_at": "2026-02-02T00:00:00Z"}


def test_progress_index_reads_points_once_per_playback_token(api) -> None:
    api.playback = Resp(page([POINT]), headers={"ETag": '"e1"'})

    index = module().build_index("progress")
    item = next(iter(index.values()))
    assert item["progress_ms"] == 1_500_000 and item["duration_ms"] == 6_000_000 and item["_bingebase_playback_id"] == "pb1"

    api.calls.clear()
    module().build_index("progress")
    assert "/sync/playback" not in api.paths()

    api.tokens["playback"] = "t2"
    api.playback = Resp(None, status=304)
    api.calls.clear()
    assert len(module().build_index("progress")) == 1
    call = next(c for c in api.calls if c["path"] == "/sync/playback")
    assert call["headers"] == {"If-None-Match": '"e1"'}


def test_progress_add_sends_position_and_skips_unchanged_points(api) -> None:
    api.playback = Resp(page([POINT]))

    unchanged = module().add("progress", [{**PROGRESS_ITEM, "progress_ms": 1_500_400}])
    assert unchanged["results"][0]["reason"] == "progress_unchanged" and api.writes() == []

    api.answers.append(answer({"status": "skipped", "reason": "newer_position_stored"}))
    skipped = module().add("progress", [PROGRESS_ITEM])
    assert skipped["results"][0]["reason"] == "bingebase_newer_position_stored"
    assert bodies(api, "/sync/playback")[0]["items"] == [{"type": "movie", "ids": {"tmdb": 329865, "imdb": "tt2543164"},
                                                          "progress": 50.0, "position_seconds": 3000, "duration_seconds": 6000,
                                                          "paused_at": "2026-02-02T00:00:00Z"}]


def test_progress_write_clears_the_cached_token_without_extra_calls(api) -> None:
    adapter = module()
    adapter.add("progress", [PROGRESS_ITEM])
    calls = len(api.calls)

    store = _common._read_store(_common.feed_path(adapter))
    assert store["playback"]["token"] is None
    assert api.paths()[-1] == "/sync/playback"
    assert len(api.calls) == calls


def test_free_account_keeps_progress_local(api) -> None:
    api.playback = Resp({"code": "premium_required", "feature": "playback"}, status=403)
    api.plan = "free"

    res = module().add("progress", [PROGRESS_ITEM])

    assert res["unresolved"][0]["reason"] == "bingebase_pro_required"
    assert api.writes() == []


def test_upgrade_to_pro_is_seen_on_the_next_run(api) -> None:
    api.playback = Resp({"code": "premium_required", "feature": "playback"}, status=403)
    with pytest.raises(_common.BingeBaseSyncError, match="PRO"):
        module().build_index("progress")
    api.playback = Resp(page([POINT]))
    api.calls.clear()

    assert len(module().build_index("progress")) == 1
    assert api.paths() == ["/sync/last_activities", "/me", "/sync/playback"]


def test_missing_scope_asks_for_a_reconnect_instead_of_pro(api) -> None:
    api.playback = Resp({"code": "insufficient_scope"}, status=403)

    with pytest.raises(_common.BingeBaseSyncError, match="connect again"):
        module().build_index("progress")

    assert not (_common._read_store(_common.feed_path(module())).get("playback") or {}).get("pro_required")
    assert "/me" not in api.paths()


def test_progress_remove_uses_the_playback_id_and_treats_missing_as_done(api) -> None:
    api.playback = Resp(page([POINT]))
    api.answers.append(answer({"status": "removed"}))

    res = module().remove("progress", [PROGRESS_ITEM, {**SHOW_ITEM, "type": "movie", "ids": {"tmdb": "1"}}])

    assert res["ok"] and res["count"] == 2
    assert bodies(api, "/sync/playback/remove") == [{"items": [{"playback_id": "pb1"}]}]


def test_list_create_rename_add_and_reorder(api) -> None:
    from providers.sync._mod_BINGEBASE import OPS

    api.answers.append(answer({"status": "added", "list": {"id": "90", "name": "Night", "privacy": "private"}}))
    created = OPS.create_playlist(CFG, "Night")
    assert created.id == "90" and created.extra["privacy"] == "private"
    assert bodies(api, "/users/me/lists") == [{"items": [{"name": "Night", "privacy": "private"}]}]

    api.answers.append(answer({"status": "updated", "list": {**LIST, "name": "Storm"}}))
    assert OPS.rename_playlist(CFG, "77", "Storm").name == "Storm"
    assert bodies(api, "/users/me/lists/update") == [{"items": [{"id": "77", "name": "Storm"}]}]

    res = OPS.add_playlist_items(CFG, "77", [SHOW_ITEM])
    assert res["ok"] and bodies(api, "/users/me/lists/77/items")[0]["items"] == [{"type": "show", "ids": {"tmdb": 83867, "tvdb": 393189}}]

    resources = OPS.list_playlist_resources(CFG)
    snapshot = OPS.get_playlist_snapshot(CFG, "77")
    assert [r.id for r in resources] == ["77"] and len(snapshot.items) == 1


def test_system_list_name_is_refused_with_a_clear_message(api) -> None:
    from providers.sync._mod_BINGEBASE import OPS

    api.answers.append(answer({"status": "invalid", "reason": "system_list_name"}))

    with pytest.raises(RuntimeError, match="system lists"):
        OPS.create_playlist(CFG, "Watchlist")


def test_unknown_list_is_not_ours(api) -> None:
    from cw_platform.playlists import PlaylistUnavailableError
    from providers.sync._mod_BINGEBASE import OPS

    with pytest.raises(PlaylistUnavailableError):
        OPS.get_playlist_snapshot(CFG, "999")


def test_retry_of_a_fully_deferred_batch_gets_a_new_idempotency_key(api) -> None:
    api.answers.extend([answer({"status": "deferred", "reason": "time_budget"}), answer({"status": "added"})])

    res = module().add("watchlist", [MOVIE_ITEM])

    keys = [call["headers"]["Idempotency-Key"] for call in api.writes()]
    assert len(keys) == 2 and keys[0] != keys[1]
    assert res["count"] == 1


def test_failed_batch_still_makes_the_next_read_check_activity_again(api) -> None:
    from cw_platform.log_context import log_run_id

    token = log_run_id.set("run-f")
    try:
        adapter = module()
        _common.feed_snapshot(adapter)
        api.answers.append(Resp({"error": "bad_request"}, status=400))
        with pytest.raises(Exception):
            _common.post_items(adapter, "/sync/watchlist", [("k", {"type": "movie", "ids": {"tmdb": 1}})], "watchlist")
        api.calls.clear()
        _common.feed_snapshot(adapter)
        assert api.paths() == ["/sync/last_activities"]
    finally:
        log_run_id.reset(token)
