# tests/test_status_batch_writes.py
# CrossWatch - Batched native status writes and per-title failure mapping.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from contextlib import nullcontext
from copy import deepcopy
from types import SimpleNamespace

import pytest

from cw_platform.run_control import SyncCancelled
from cw_platform.status_mapping import Observation, ReadState, Status
from providers.sync._status_mapping import Record, StatusWriteNotSent, echo_failures, write_batches


def record(ident, media="shows", **raw):
    ids = {"trakt": ident, "tmdb": ident}
    return Record(f"{media}:{ident}", media, {"type": "show" if media == "shows" else "movie", "ids": ids, "title": f"Title {ident}"},
                  Observation(ReadState.PRESENT, Status.WATCHING, "watching", "token", False, False), raw)


def response(value):
    return SimpleNamespace(json=lambda: deepcopy(value), raise_for_status=lambda: None)


def test_batches_are_grouped_by_key_and_cut_to_size():
    sent = []
    entries = [(record(ident), Status.DROPPED if ident % 2 else Status.WATCHING) for ident in range(1, 8)]
    results = write_batches(entries, lambda item, desired: (desired, {"id": item.item["ids"]["trakt"]}),
                            lambda key, rows: sent.append((key, [row["id"] for row in rows])) or {}, size=2)
    assert results == [None] * 7
    assert sent == [(Status.DROPPED, [1, 3]), (Status.DROPPED, [5, 7]), (Status.WATCHING, [2, 4]), (Status.WATCHING, [6])]


def test_a_title_that_cannot_be_built_fails_alone():
    def row(item, desired):
        if item.item["ids"]["trakt"] == 2:
            raise RuntimeError("blocked")
        return "all", item.item["ids"]["trakt"]
    sent = []
    results = write_batches([(record(1), Status.DROPPED), (record(2), Status.DROPPED), (record(3), Status.DROPPED)], row,
                            lambda key, rows: sent.append(rows) or {}, size=10)
    assert [type(error).__name__ if error else None for error in results] == [None, "RuntimeError", None]
    assert sent == [[1, 3]]


def test_a_failed_call_fails_only_its_own_chunk():
    def send(key, rows):
        if rows == [1, 2]:
            raise RuntimeError("http_failed")
        return {}
    results = write_batches([(record(ident), Status.DROPPED) for ident in (1, 2, 3)], lambda item, desired: ("all", item.item["ids"]["trakt"]),
                            send, size=2)
    assert [bool(error) for error in results] == [True, True, False]


def test_a_cancel_inside_a_send_leaves_that_chunk_unsure_and_later_ones_unsent():
    calls = []
    def send(key, rows):
        calls.append(rows)
        raise SyncCancelled("sync cancelled")
    results = write_batches([(record(ident), Status.DROPPED) for ident in (1, 2, 3)], lambda item, desired: ("all", item.item["ids"]["trakt"]),
                            send, size=1)
    assert calls == [[1]]
    assert str(results[0]) == "status_write_interrupted" and not isinstance(results[0], SyncCancelled)
    assert all(isinstance(error, SyncCancelled) for error in results[1:])


def test_a_cancel_between_chunks_stops_the_next_send():
    from cw_platform.run_control import clear_cancel, request_cancel
    calls = []

    def send(key, rows):
        calls.append(rows)
        request_cancel()
        return {}

    clear_cancel()
    try:
        results = write_batches([(record(ident), Status.DROPPED) for ident in (1, 2, 3)], lambda item, desired: ("all", item.item["ids"]["trakt"]),
                                send, size=1)
    finally:
        clear_cancel()
    assert calls == [[1]]
    assert results[0] is None and all(isinstance(error, SyncCancelled) for error in results[1:])


def test_echoed_rows_fail_only_their_titles():
    error = RuntimeError("rejected")
    sent = [{"ids": {"tmdb": 1}}, {"ids": {"tmdb": 2}}, {"id": 7, "status": "dropped"}]
    assert echo_failures(sent, error, {"shows": []}, None, {}) == {}
    assert echo_failures(sent, error, {"shows": [{"ids": {"tmdb": 2, "imdb": "tt2"}}]}) == {1: error}
    assert echo_failures(sent, error, {"shows": [{"id": 7}]}) == {2: error}


@pytest.mark.parametrize("echo", [{"shows": [{"ids": {"tmdb": 9}}]}, ["temporarily unavailable"], 3, {"shows": [{"title": "x"}]}])
def test_failures_that_name_no_sent_title_leave_the_chunk_to_verification(echo):
    error = RuntimeError("rejected")
    sent = [{"ids": {"tmdb": 1}}, {"ids": {"tmdb": 2}}]
    assert echo_failures(sent, error, echo) == {}
    assert echo_failures(sent, error, echo, {"shows": [{"ids": {"tmdb": 2}}]}) == {1: error}
    assert echo_failures(sent[:1], error, echo) == {0: error}


def test_trakt_drops_and_restores_go_out_as_one_call_each(monkeypatch):
    from providers.sync.trakt import _status
    posts = []
    def post(url, **kwargs):
        posts.append((url.removeprefix(_status.BASE), deepcopy(kwargs)))
        if url.endswith("/remove"):
            return response({"deleted": {"shows": 1}, "not_found": {"shows": []}})
        return response({"added": {"shows": 1}, "not_found": {"shows": [{"ids": {"trakt": 3}}]}})
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: SimpleNamespace(client=SimpleNamespace(post=post)))
    monkeypatch.setattr(_status.StatusAdapter, "blockers", lambda self, item, desired: ())
    results = _status.StatusAdapter({}).write_many([(record(1), Status.DROPPED), (record(2), Status.WATCHING), (record(3), Status.DROPPED)])
    assert [str(error) if error else None for error in results] == [None, None, "trakt_status_write_rejected"]
    assert posts == [("/users/hidden/dropped", {"json": {"shows": [{"ids": {"trakt": 1}}, {"ids": {"trakt": 3}}]}, "max_retries": 1}),
                     ("/users/hidden/dropped/remove", {"json": {"shows": [{"ids": {"trakt": 2}}]}, "max_retries": 1})]


def test_wetrakr_sends_movies_and_shows_in_one_tracking_call(monkeypatch):
    from providers.sync.wetrakr import _status
    posts = []
    def request(adapter, method, path, **kwargs):
        posts.append((method, path, deepcopy(kwargs["json"])))
        return {"added": {"shows": 2}, "notFound": {"movies": [{"ids": {"tmdb": 3}}]}}
    monkeypatch.setattr(_status, "request", request)
    monkeypatch.setattr(_status, "body_of", lambda value: value)
    monkeypatch.setattr(_status, "write_lock", lambda adapter: nullcontext())
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: object())
    monkeypatch.setattr(_status.StatusAdapter, "blockers", lambda self, item, desired: ())
    results = _status.StatusAdapter({}).write_many([(record(1), Status.ON_HOLD), (record(2), Status.WATCHING), (record(3, "movies"), Status.DROPPED)])
    assert [str(error) if error else None for error in results] == [None, None, "status_write_rejected"]
    assert posts == [("POST", "/sync/tracking", {"shows": [{"ids": {"tmdb": 1}, "status": "hold"}, {"ids": {"tmdb": 2}, "status": "watching"}],
                                                 "movies": [{"ids": {"tmdb": 3}, "status": "dropped"}], "allow_rewatch": False})]


def test_wetrakr_status_writes_are_cut_at_500(monkeypatch):
    from providers.sync.wetrakr import _status
    sizes = []
    monkeypatch.setattr(_status, "request", lambda adapter, method, path, **kwargs: sizes.append(len(kwargs["json"]["shows"])) or {"added": {}})
    monkeypatch.setattr(_status, "body_of", lambda value: value)
    monkeypatch.setattr(_status, "write_lock", lambda adapter: nullcontext())
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: object())
    monkeypatch.setattr(_status.StatusAdapter, "blockers", lambda self, item, desired: ())
    assert _status.StatusAdapter({}).write_many([(record(ident), Status.DROPPED) for ident in range(1, 502)]) == [None] * 501
    assert sizes == [500, 1]


def test_simkl_sends_every_bucket_in_one_call(monkeypatch):
    from providers.sync.simkl import _history, _status
    posts, expired = [], []
    def post(url, **kwargs):
        posts.append(deepcopy(kwargs["json"]))
        return response({"added": {}, "not_found": {"anime": [{"ids": {"simkl": 2}}]}})
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: SimpleNamespace(client=SimpleNamespace(session=SimpleNamespace(post=post)), cfg=SimpleNamespace(timeout=5)))
    monkeypatch.setattr(_history, "_headers", lambda adapter, **kwargs: {})
    monkeypatch.setattr(_history, "_params", lambda headers: {})
    monkeypatch.setattr(_status, "expire_activity_gated_read", lambda headers, name: expired.append(name))
    results = _status.StatusAdapter({}).write_many([(record(1, bucket="shows"), Status.DROPPED), (record(2, bucket="anime"), Status.ON_HOLD),
                                                    (record(3, "movies", bucket="movies"), Status.DROPPED)])
    assert [str(error) if error else None for error in results] == [None, "simkl_status_write_not_found", None]
    assert posts == [{"shows": [{"ids": {"simkl": 1}, "to": "dropped"}], "anime": [{"ids": {"simkl": 2}, "to": "hold"}],
                      "movies": [{"ids": {"simkl": 3}, "to": "dropped"}]}]
    assert expired == [_status._GATED_READ]


def test_mdblist_groups_by_endpoint_and_cuts_shows_at_the_api_limit(monkeypatch):
    from providers.sync.mdblist import _status
    posts, dropped = [], []
    def post(url, **kwargs):
        path = url.removeprefix(_status.BASE)
        posts.append((path, len(kwargs["json"]["shows"]), kwargs["json"]["shows"][0]))
        return response({"removed": {"shows": 1}} if path.endswith("/remove") else {"updated": {"shows": 1}})
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: SimpleNamespace(client=SimpleNamespace(post=post)))
    monkeypatch.setattr(_status.StatusAdapter, "blockers", lambda self, item, desired: ())
    monkeypatch.setattr(_status, "account_state_file", lambda adapter, name: name)
    monkeypatch.setattr(_status, "drop_activity_cache", dropped.append)
    entries = [(record(ident), Status.DROPPED) for ident in range(1, _status.SHOW_BATCH_LIMIT + 2)]
    entries += [(record(900), Status.ON_HOLD), (record(901), Status.WATCHING)]
    assert _status.StatusAdapter({}).write_many(entries) == [None] * len(entries)
    assert posts == [("/sync/dropped", _status.SHOW_BATCH_LIMIT, {"ids": {"tmdb": 1}, "on_hold": False}),
                     ("/sync/dropped", 1, {"ids": {"tmdb": _status.SHOW_BATCH_LIMIT + 1}, "on_hold": False}),
                     ("/sync/onhold", 1, {"ids": {"tmdb": 900}}),
                     ("/sync/dropped/remove", 1, {"ids": {"tmdb": 901}})]
    assert len(dropped) == len(posts)


@pytest.mark.parametrize("module", ["trakt", "wetrakr", "mdblist"])
def test_blocked_titles_are_never_sent(monkeypatch, module):
    import importlib
    status = importlib.import_module(f"providers.sync.{module}._status")
    def fail(*args, **kwargs):
        pytest.fail("no write expected")
    monkeypatch.setattr(status.StatusAdapter, "adapter", lambda self: SimpleNamespace(client=SimpleNamespace(post=fail)))
    if module == "wetrakr":
        monkeypatch.setattr(status, "request", fail)
    monkeypatch.setattr(status.StatusAdapter, "blockers", lambda self, item, desired: ("blocked",))
    results = status.StatusAdapter({}).write_many([(record(1), Status.DROPPED)])
    assert len(results) == 1 and "transition_blocked" in str(results[0])


def kitsu_record(ident, entry):
    return Record(str(ident), "shows", {"type": "show", "ids": {"kitsu": ident}, "title": f"Title {ident}"},
                  Observation(ReadState.PRESENT, Status.WATCHING, "current", "token", False, False), {"entry": {"id": entry, "attributes": {}}})


def test_kitsu_groups_entries_by_status_and_fails_only_unconfirmed_ones(monkeypatch):
    from providers.sync.kitsu import _status
    calls = []
    def request(method, path, **kwargs):
        ids = kwargs["params"]["filter[id]"].split(",")
        status = kwargs["json"]["data"]["attributes"]["status"]
        calls.append((method, path, ids, status))
        return {"data": [{"id": ident, "attributes": {"status": status}} for ident in ids if ident != "52"]}
    monkeypatch.setattr(_status.StatusAdapter, "client", lambda self: SimpleNamespace(request=request))
    monkeypatch.setattr(_status.StatusAdapter, "blockers", lambda self, item, desired: ())
    entries = [(kitsu_record(1, 51), Status.DROPPED), (kitsu_record(2, 52), Status.DROPPED), (kitsu_record(3, 53), Status.WATCHING)]
    results = _status.StatusAdapter({}).write_many(entries)
    assert [str(error) if error else None for error in results] == [None, "kitsu_status_write_rejected", None]
    assert calls == [("PATCH", "/library-entries/_bulk", ["51", "52"], "dropped"), ("PATCH", "/library-entries/_bulk", ["53"], "current")]


def test_kitsu_status_writes_are_cut_at_100_entries(monkeypatch):
    from providers.sync.kitsu import _status
    sizes = []
    def request(method, path, **kwargs):
        ids = kwargs["params"]["filter[id]"].split(",")
        sizes.append(len(ids))
        return {"data": [{"id": ident, "attributes": {"status": "on_hold"}} for ident in ids]}
    monkeypatch.setattr(_status.StatusAdapter, "client", lambda self: SimpleNamespace(request=request))
    monkeypatch.setattr(_status.StatusAdapter, "blockers", lambda self, item, desired: ())
    entries = [(kitsu_record(ident, 1000 + ident), Status.ON_HOLD) for ident in range(1, 102)]
    assert _status.StatusAdapter({}).write_many(entries) == [None] * 101
    assert sizes == [100, 1]


def test_punchplay_sends_statuses_through_the_bulk_route_once(monkeypatch):
    from providers.sync.punchplay import _status
    calls = []
    def request(adapter, method, url, **kwargs):
        calls.append((method, url, deepcopy(kwargs["json"]), kwargs["max_retries"], kwargs["headers"]["Idempotency-Key"].startswith("cw-")))
        results = [{"index": 0, "status": "updated"}, {"index": 1, "status": "invalid", "error": "unknown title"}, {"index": 2, "status": "skipped"}]
        return SimpleNamespace(raise_for_status=lambda: None, text="{}", json=lambda: {"results": results})
    monkeypatch.setattr(_status, "punchplay_request", request)
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: object())
    movie = Record("movie:3", "movies", {"type": "movie", "ids": {"tmdb": "3"}}, Observation(ReadState.PRESENT, Status.WATCHING), {})
    results = _status.StatusAdapter({}).write_many([(record(1), Status.DROPPED), (record(2), Status.ON_HOLD), (movie, Status.COMPLETED)])
    assert [str(error) if error else None for error in results] == [None, "punchplay_status_write_rejected", None]
    assert calls == [("POST", _status.URL_BULK.format(resource="ratings"),
                      {"items": [{"kind": "show", "tmdb_id": 1, "show_status": "DROPPED"}, {"kind": "show", "tmdb_id": 2, "show_status": "ON_HOLD"},
                                 {"kind": "movie", "tmdb_id": 3, "show_status": "WATCHED"}]}, 1, True)]


def test_punchplay_titles_missing_from_the_answer_fail(monkeypatch):
    from providers.sync.punchplay import _status
    monkeypatch.setattr(_status, "punchplay_request", lambda adapter, method, url, **kwargs: SimpleNamespace(
        raise_for_status=lambda: None, text="{}", json=lambda: {"results": [{"index": 1, "status": "updated"}]}))
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: object())
    results = _status.StatusAdapter({}).write_many([(record(1), Status.DROPPED), (record(2), Status.DROPPED)])
    assert [str(error) if error else None for error in results] == ["punchplay_status_write_rejected", None]


def test_movieparadise_sends_every_show_in_one_write_and_fails_only_refused_ones(monkeypatch):
    from providers.sync.movieparadise import _status
    calls = []
    def post_items(adapter, path, rows, feature):
        calls.append((path, [payload["state_to"] for _, payload in rows], feature))
        return {key: ({"status": "conflict", "reason": "state_changed"} if key == "1" else {"status": "ok"}) for key, _ in rows}
    monkeypatch.setattr(_status, "post_items", post_items)
    monkeypatch.setattr(_status, "feed_lock", lambda adapter: nullcontext())
    monkeypatch.setattr(_status, "target_payload", lambda item, kinds: {"type": "show", "ref": f"tmdb:show:{item['ids']['tmdb']}"})
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: object())
    movie = Record("movie:4", "movies", {"type": "movie", "ids": {"tmdb": 4}}, Observation(ReadState.PRESENT, Status.WATCHING), {})
    entries = [(record(1, status="watching"), Status.DROPPED), (record(2, status="watching"), Status.ON_HOLD), (record(3), Status.DROPPED), (movie, Status.DROPPED)]
    results = _status.StatusAdapter({}).write_many(entries)
    assert [bool(error) for error in results] == [False, True, False, True]
    assert calls == [("/v1/sync/status", ["dropped", "paused", "dropped"], "status")]


def movieparadise_adapter(monkeypatch, post_items):
    from providers.sync.movieparadise import _status
    monkeypatch.setattr(_status, "post_items", post_items)
    monkeypatch.setattr(_status, "WRITE_BATCH_SIZE", 2)
    monkeypatch.setattr(_status, "feed_lock", lambda adapter: nullcontext())
    monkeypatch.setattr(_status, "target_payload", lambda item, kinds: {"type": "show", "ref": f"tmdb:show:{item['ids']['tmdb']}"})
    monkeypatch.setattr(_status.StatusAdapter, "adapter", lambda self: object())
    return _status.StatusAdapter({})


def test_movieparadise_a_failed_chunk_fails_only_its_own_titles(monkeypatch):
    from providers.sync.movieparadise._common import MovieParadiseSyncError
    calls = []
    def post_items(adapter, path, rows, feature):
        calls.append(len(rows))
        if len(calls) == 2:
            raise MovieParadiseSyncError("invalid_write_answer")
        return {key: {"status": "ok"} for key, _ in rows}
    results = movieparadise_adapter(monkeypatch, post_items).write_many([(record(n, status="watching"), Status.DROPPED) for n in range(1, 6)])
    assert [bool(error) for error in results] == [False, False, True, True, False]
    assert calls == [2, 2, 1]


def test_movieparadise_a_cancel_mid_post_keeps_that_chunk_pending(monkeypatch):
    def post_items(adapter, path, rows, feature):
        raise SyncCancelled("sync cancelled")
    results = movieparadise_adapter(monkeypatch, post_items).write_many([(record(n, status="watching"), Status.DROPPED) for n in range(1, 4)])
    assert [isinstance(error, SyncCancelled) for error in results] == [False, False, True]
    assert all(error is not None for error in results)


def test_movieparadise_a_daily_limit_stops_later_chunks(monkeypatch):
    calls = []
    def post_items(adapter, path, rows, feature):
        calls.append(len(rows))
        return {key: {"status": "deferred", "cw_reason": "movieparadise_waiting_daily_limit"} for key, _ in rows}
    results = movieparadise_adapter(monkeypatch, post_items).write_many([(record(n, status="watching"), Status.DROPPED) for n in range(1, 5)])
    assert all(isinstance(error, StatusWriteNotSent) for error in results)
    assert calls == [2]


def test_status_capabilities_say_which_providers_write_one_title_per_request():
    from providers.sync._status_mapping import ADAPTERS, provider_caps
    batch = {name for name in ADAPTERS if provider_caps(name).get("batch_writes")}
    assert batch == {"crosswatch", "simkl", "kitsu", "punchplay", "wetrakr", "trakt", "mdblist", "movieparadise", "bingebase", "floppy", "nuvio"}
    assert {name for name in ADAPTERS if provider_caps(name).get("batch_writes") is False} == {"anilist", "myanimelist", "publicmetadb", "scrob"}
