# tests/test_bingebase_http.py
# CrossWatch - BingeBase rate limits and daily quota per account, shared with sync processes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from typing import Any

import pytest

KEY = "user:30407"


@pytest.fixture()
def http(monkeypatch: pytest.MonkeyPatch):
    from cw_platform import bingebase_http, connection_status

    monkeypatch.setattr(connection_status, "worker_request", None)
    bingebase_http.reset()
    yield bingebase_http
    bingebase_http.reset()


def test_account_key_prefers_user_id_and_never_shows_tokens(http) -> None:
    assert http.account_key({"user_id": "30407", "access_token": "bbat"}) == KEY
    by_token = http.account_key({"refresh_token": "bbrt_secret"})
    assert by_token.startswith("token:") and "bbrt_secret" not in by_token
    assert http.account_key({}, "P01") == "instance:P01"


def test_headers_are_read_without_case(http) -> None:
    http.record_response(KEY, 200, {"X-Quota-Limit": "2000", "x-quota-remaining": "1880", "X-QUOTA-RESET": "60"})

    fields = http.status_fields(KEY)

    assert (fields["daily_remaining"], fields["daily_limit"]) == (1880, 2000)
    assert abs(fields["daily_resets_at"] - (time.time() + 60)) < 5


def test_answer_without_counters_keeps_the_last_observation(http) -> None:
    http.record_response(KEY, 200, {"x-quota-remaining": "100", "x-quota-reset": "600"})
    http.record_response(KEY, 401, {})
    http.record_response(KEY, 200, {"x-quota-remaining": "abc"})

    assert http.status_fields(KEY)["daily_remaining"] == 100


def test_older_request_does_not_overwrite_a_newer_one(http) -> None:
    now = time.time()
    http.record_response(KEY, 200, {"x-quota-remaining": "50", "x-quota-reset": "600"}, "", now)
    http.record_response(KEY, 200, {"x-quota-remaining": "60", "x-quota-reset": "600"}, "", now - 5)

    assert http.status_fields(KEY)["daily_remaining"] == 50


def test_zero_remaining_is_shown_and_blocks_the_day(http) -> None:
    http.record_response(KEY, 200, {"x-quota-remaining": "0", "x-quota-reset": "3600"})

    assert http.status_fields(KEY)["daily_remaining"] == 0
    with pytest.raises(http.LimitReached) as err:
        http.before_request(KEY)
    assert err.value.policy == "day"


def test_expired_observation_awaits_new_quota(http) -> None:
    http.record_response(KEY, 200, {"x-quota-remaining": "10", "x-quota-reset": "0"})
    time.sleep(0.01)

    assert http.status_fields(KEY) == {"daily_quota_expired": True}
    assert http.status_fields("user:other") == {}


def test_minute_limit_waits_in_background_and_refuses_long_waits_in_foreground(http, monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []
    monkeypatch.setattr(http, "_sleep", lambda seconds, background: slept.append(seconds))
    http.record_response(KEY, 429, {"retry-after": "30"}, "minute")

    http.before_request(KEY, background=True)
    assert slept and 25 < slept[0] <= 30
    with pytest.raises(http.LimitReached) as err:
        http.before_request(KEY)
    assert err.value.policy == "minute"


def test_daily_limit_answer_stops_until_reset(http) -> None:
    http.record_response(KEY, 429, {"retry-after": "40000"}, "day")

    assert http.status_fields(KEY)["daily_remaining"] == 0
    with pytest.raises(http.LimitReached) as err:
        http.before_request(KEY, background=True)
    assert err.value.policy == "day" and err.value.retry_after > 39000


def test_only_limits_unavailable_blocks_on_503(http) -> None:
    http.record_response(KEY, 503, {"retry-after": "10"}, "")
    assert http.current_waits(KEY) == {}

    http.record_response(KEY, 503, {"retry-after": "10"}, http.UNAVAILABLE_POLICY)
    assert set(http.current_waits(KEY)) == {"minute"}


def test_sync_process_forwards_answers_and_asks_for_waits(http, monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform import connection_status

    sent: list[tuple[Any, ...]] = []

    def worker(kind: str, *args: Any) -> Any:
        sent.append((kind, *args))
        return {"minute": 0.0} if kind == "bingebase_block" else True

    monkeypatch.setattr(connection_status, "worker_request", worker)
    monkeypatch.setattr(http, "_sleep", lambda seconds, background: None)

    http.record_response(KEY, 200, {"x-quota-remaining": "5", "authorization": "Bearer secret"}, "", 1.0)
    http.before_request(KEY, background=True)

    kind, key, code, headers, limit, started = sent[0]
    assert (kind, key, code, limit, started) == ("bingebase_quota", KEY, 200, "", 1.0)
    assert headers == {"X-Quota-Remaining": "5"}
    assert sent[1] == ("bingebase_block", KEY)


def test_supervisor_handles_bingebase_kinds(http) -> None:
    from services.sync_supervisor import Pacing

    pacing = Pacing()
    try:
        assert pacing.handle("bingebase_quota", [KEY, 429, {"Retry-After": "20"}, "minute", time.time()]) is True
        waits = pacing.handle("bingebase_block", [KEY])
    finally:
        pacing.close()

    assert set(waits) == {"minute"} and 15 < waits["minute"] <= 20
