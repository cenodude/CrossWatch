# tests/test_mdblist_rate_limits.py
# CrossWatch - MDBList daily and 5-minute rate limit handling
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import manual_mode
from providers.scrobble.mdblist import sink
from providers.sync import _mod_common
from providers.sync.mdblist import _auth

URL = "https://api.mdblist.com/sync/watched"
SESSION: Any = object()


def cfg(key="k"):
    return {"mdblist": {"auth_method": "api_key", "api_key": key}}


def reply(status, body=None, **headers):
    data = body if body is not None else {}
    return SimpleNamespace(status_code=status, headers=dict(headers), text=json.dumps(data), json=lambda: data)


DAILY = {"error": "Daily API limit exceeded!"}
WINDOW = {"error": "API rate limit exceeded!"}


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    monkeypatch.setattr(_auth, "_DAILY_BLOCKS", {})
    monkeypatch.setattr(_auth, "record_quota", lambda *a, **k: None)
    monkeypatch.setattr(_auth, "_limit_log", lambda *a, **k: None)


@pytest.fixture
def server(monkeypatch):
    state = SimpleNamespace(replies=[], calls=[], sleeps=[])

    def request(session, method, url, **kwargs):
        state.calls.append(kwargs)
        return state.replies.pop(0)

    monkeypatch.setattr(_mod_common, "request_with_retries", request)
    monkeypatch.setattr(_mod_common, "_sleep_cancellable", state.sleeps.append)
    return state


def send(key="k", retries=3):
    return _auth.request_with_auth(SESSION, "POST", URL, cfg=cfg(key), max_retries=retries, json={})


def test_daily_limit_is_not_retried_and_blocks_the_account_until_reset(server):
    reset = int(time.time()) + 3600
    server.replies = [reply(429, DAILY, **{"Retry-After": "3600", "X-RateLimit-Reset": str(reset)})]

    first = send()
    second = send()

    assert first.status_code == 429 and len(server.calls) == 1 and server.sleeps == []
    assert second.status_code == 429 and second.json() == DAILY
    assert int(second.headers["X-RateLimit-Reset"]) == reset
    assert _auth.daily_limit_hit(second)


def test_daily_block_is_per_account(server):
    server.replies = [reply(429, DAILY, **{"Retry-After": "60"}), reply(200, {"ok": True})]

    send("a")

    assert send("b").status_code == 200
    assert len(server.calls) == 2


def test_daily_block_ends_at_reset(server):
    server.replies = [reply(429, DAILY, **{"X-RateLimit-Reset": str(int(time.time()) - 1)}), reply(200)]
    send()
    key = next(iter(_auth._DAILY_BLOCKS))
    _auth._DAILY_BLOCKS[key] = time.time() - 1

    assert send().status_code == 200


def test_window_limit_waits_retry_after_then_retries(server):
    server.replies = [reply(429, WINDOW, **{"Retry-After": "42"}), reply(200)]

    assert send().status_code == 200
    assert server.sleeps == [42.0]
    assert not _auth._DAILY_BLOCKS


def test_window_wait_is_capped_and_attempts_are_bounded(server):
    server.replies = [reply(429, WINDOW, **{"Retry-After": "900"}), reply(429, WINDOW)]

    assert send(retries=2).status_code == 429
    assert server.sleeps == [300.0]


def test_single_attempt_returns_window_limit_without_waiting(server):
    server.replies = [reply(429, WINDOW, **{"Retry-After": "30"})]

    assert send(retries=1).status_code == 429
    assert server.sleeps == []


def test_shared_retries_leave_429_to_the_rate_limit_handling(server):
    server.replies = [reply(200)]

    send()

    assert 429 not in server.calls[0]["retry_on"]


def test_429_without_error_text_is_daily_when_it_carries_a_reset_time():
    assert _auth.daily_limit_hit(SimpleNamespace(status_code=429, headers={"X-RateLimit-Reset": "2000000000"}))
    assert not _auth.daily_limit_hit(SimpleNamespace(status_code=429, headers={"Retry-After": "30"}))
    assert not _auth.daily_limit_hit(reply(429, WINDOW, **{"X-RateLimit-Reset": "2000000000"}))


def test_hub_and_editor_actions_do_not_wait_out_a_long_window(server):
    server.replies = [reply(429, WINDOW, **{"Retry-After": "120"})]

    with manual_mode.manual("mdblist", "default", "history"):
        assert send().status_code == 429
    assert server.sleeps == []


def test_hub_and_editor_actions_wait_a_short_window(server):
    server.replies = [reply(429, WINDOW, **{"Retry-After": "10"}), reply(200)]

    with manual_mode.manual("mdblist", "default", "history"):
        assert send().status_code == 200
    assert server.sleeps == [10.0]


def test_scrobble_sink_does_not_retry_a_daily_limit(monkeypatch):
    calls, sleeps = [], []
    target = sink.MDBListSink.__new__(sink.MDBListSink)
    monkeypatch.setattr(target, "_post", lambda *a: calls.append(a) or reply(429, DAILY, **{"Retry-After": "3600"}))
    monkeypatch.setattr(sink.time, "sleep", sleeps.append)

    result = target._send_http("/scrobble/stop", {}, "key", {"mdblist": {"max_retries": 3}})

    assert result == {"ok": False, "status": 429, "error": "daily_limit"}
    assert len(calls) == 1 and sleeps == []


def test_state_lookups_are_paced_as_reads_and_other_posts_as_writes(monkeypatch):
    from providers.sync._mod_MDBLIST import MDBLISTModule

    session = MDBLISTModule(cfg()).client.session
    buckets = []
    monkeypatch.setattr(session._rate_limiter, "wait", lambda bucket: buckets.append(bucket) or 0.0)
    monkeypatch.setattr(_mod_common.requests.Session, "request", lambda self, method, url, **kw: reply(200))

    session.request("POST", "https://api.mdblist.com/sync/state/movie/tmdb", json={"ids": [1]})
    session.request("POST", "https://api.mdblist.com/sync/watched", json={})
    session.request("GET", "https://api.mdblist.com/sync/watched")

    assert buckets == ["GET", "POST", "GET"]
