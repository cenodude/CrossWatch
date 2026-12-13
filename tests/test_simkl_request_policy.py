# tests/test_simkl_request_policy.py
# CrossWatch - SIMKL request policy regression tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
import requests

from cw_platform import simkl_http as http
from cw_platform import connection_status
from providers.sync.simkl import _common


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    monkeypatch.setattr(connection_status, "_root", lambda: tmp_path / "connections")
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(_common, "_QUOTA_BLOCKS", {})
    monkeypatch.setattr(_common, "_QUOTA_SEEN", {})
    monkeypatch.setattr(_common, "_SETTINGS_MEMO", {})
    monkeypatch.setattr(_common, "_ACT_MEMO", {})
    monkeypatch.setattr(http, "_OUTCOMES", {})
    monkeypatch.setattr(http, "_USER_LOCKS", {})
    monkeypatch.setattr(http, "_USER_IDENTITIES", {})
    monkeypatch.setattr(http, "_NEXT_REQUEST", 0.0)
    monkeypatch.setattr(http, "_NEXT_POST", 0.0)
    clock = [100.0]
    monkeypatch.setattr(http, "time", SimpleNamespace(
        monotonic=lambda: clock[0], time=time.time,
        sleep=lambda delay: clock.__setitem__(0, clock[0] + delay),
    ))
    return clock


def response(status=200, body=None):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body or {}).encode()
    return result


def test_global_pacing_combines_users_methods_and_scrobbles(isolated):
    starts = []

    def send(url, **kwargs):
        starts.append(isolated[0])
        return response()

    for method, token in [("GET", "a"), ("GET", "b"), ("POST", "a"), ("GET", "b"), ("POST", "b"), ("POST", "a")]:
        http.paced_request(send, method, "https://api.simkl.com/scrobble/start", headers={"Authorization": f"Bearer {token}"})
    assert starts == [100.0, 100.5, 101.0, 101.5, 102.0, 103.0]


@pytest.mark.parametrize("method,gap", [("GET", 0.5), ("POST", 1.0)])
def test_slow_connection_cannot_compress_requests_into_a_burst(isolated, method, gap):
    isolated[0] = 100.2
    arrivals = []

    def send(url, **kwargs):
        if not arrivals:
            isolated[0] += 0.85
        arrivals.append(isolated[0])
        return response()

    for _ in range(3):
        http.paced_request(send, method, "https://api.simkl.com/sync/activities", headers={"Authorization": "Bearer token"})
    assert arrivals == pytest.approx([101.05, 101.05 + gap, 101.05 + 2 * gap])


@pytest.mark.parametrize("method,gap", [("GET", 0.5), ("POST", 1.0)])
def test_failed_requests_preserve_spacing(isolated, method, gap):
    starts = []

    def send(url, **kwargs):
        starts.append(isolated[0])
        if len(starts) == 1:
            isolated[0] += 0.85
            raise requests.Timeout("connection timed out")
        return response()

    with pytest.raises(requests.Timeout):
        http.paced_request(send, method, "https://api.simkl.com/sync/activities")
    http.paced_request(send, method, "https://api.simkl.com/sync/activities")
    assert starts == pytest.approx([100.0, 100.85 + gap])


@pytest.mark.parametrize("other_token,account_id", [("same-user", 123), ("another-token", 123), ("another-user", 456)])
def test_uncached_calls_are_sequential_across_profiles_and_users(other_token, account_id):
    for token, identity in (("same-user", 123), (other_token, account_id)):
        _common.account_settings_store(http.token_key(token), {"account": {"id": identity}})
    entered = threading.Event()
    release = threading.Event()
    second_started = threading.Event()

    def first():
        with http.request_gate("GET", "same-user"):
            entered.set()
            assert release.wait(3)

    def second():
        with http.request_gate("POST", other_token):
            second_started.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        one = pool.submit(first)
        assert entered.wait(3)
        two = pool.submit(second)
        try:
            assert not second_started.wait(0.05)
        finally:
            release.set()
        one.result(timeout=3)
        two.result(timeout=3)
    assert second_started.is_set()


def test_daily_quota_stops_other_request_paths_until_reset(monkeypatch):
    calls = []

    def send(url, **kwargs):
        calls.append(url)
        result = response(429, {"error": "user_limit_exceeded"})
        result.headers["Retry-After"] = "60"
        return result

    for method in ("GET", "POST"):
        with pytest.raises(_common.SIMKLQuotaError):
            http.paced_request(send, method, "https://api.simkl.com/sync/activities", headers={"Authorization": "Bearer a"})
    assert len(calls) == 1
    monkeypatch.setitem(_common._QUOTA_BLOCKS, http.token_key("a"), time.time() - 1)
    with pytest.raises(_common.SIMKLQuotaError):
        http.paced_request(send, "GET", "https://api.simkl.com/sync/activities", headers={"Authorization": "Bearer a"})
    assert len(calls) == 2


def test_status_and_user_info_never_poll_after_startup_verification(monkeypatch):
    from api import probesAPI as probes

    monkeypatch.setattr(probes, "_SIMKL_VERIFY_AFTER", 0.0)
    monkeypatch.setattr(probes, "_SIMKL_SETTINGS_CACHE", {})
    monkeypatch.setattr(probes, "_simkl_settings_get", lambda *a, **kw: pytest.fail("status polled SIMKL"))
    cfg = {"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2, "token_expires_at": int(time.time()) + 3600}}
    connection_status.update("simkl", cfg, checked_at=time.time())
    _common.account_settings_store(http.token_key("token"), {"account": {"type": "vip"}})
    path = _common._account_cache_path(http.token_key("token"))
    data = json.loads(path.read_text())
    data["ts"] = 1
    path.write_text(json.dumps(data))
    for _ in range(3):
        assert probes._probe_simkl_detail(cfg) == (True, "")
        assert probes.simkl_user_info(cfg)["vip"] is True
    http.record_outcome("token", 401)
    http._OUTCOMES.clear()
    assert probes._probe_simkl_detail(cfg)[0] is False
    http.record_outcome("token", 200)
    assert probes._probe_simkl_detail(cfg)[0] is True
    cfg["simkl"]["token_expires_at"] = 1
    assert probes._probe_simkl_detail(cfg)[0] is False


def test_explicit_refresh_only_fetches_settings_once(monkeypatch):
    from api import probesAPI as probes

    monkeypatch.setattr(probes, "_SIMKL_VERIFY_AFTER", 0.0)
    monkeypatch.setattr(probes, "_SIMKL_SETTINGS_CACHE", {})
    calls = []

    def settings(*args, **kwargs):
        calls.append(args)
        return 200, b'{"account":{"type":"pro"}}'

    monkeypatch.setattr(probes, "_simkl_settings_get", settings)
    cfg = {"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2}}
    assert probes._probe_simkl_detail(cfg, max_age_sec=0)[0] is True
    assert probes.simkl_user_info(cfg, max_age_sec=0)["account_type"] == "pro"
    assert len(calls) == 1


def test_reconnect_verifies_once_then_returns_to_local_status(monkeypatch):
    from api import probesAPI as probes

    monkeypatch.setattr(probes, "_SIMKL_VERIFY_AFTER", 0.0)
    monkeypatch.setattr(probes, "_SIMKL_SETTINGS_CACHE", {})
    calls = []

    def settings(*args, **kwargs):
        calls.append(args)
        return 200, b'{"account":{"type":"pro"}}'

    monkeypatch.setattr(probes, "_simkl_settings_get", settings)
    cfg = {"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2}}
    probes.invalidate_provider_caches("simkl")
    assert probes._probe_simkl_detail(cfg)[0] is True
    assert probes._probe_simkl_detail(cfg)[0] is True
    assert len(calls) == 1


def test_activities_cache_is_scoped_to_the_user():
    calls = []

    class Session:
        def get(self, url, **kwargs):
            token = kwargs["headers"]["Authorization"]
            calls.append(token)
            return response(200, {"user": token})

    for token in ("Bearer a", "Bearer b", "Bearer a"):
        data, _ = _common.fetch_activities(Session(), {"Authorization": token})
        assert data == {"user": token}
    assert calls == ["Bearer a", "Bearer b"]


def test_sync_retry_and_scrobble_share_the_same_limiter(monkeypatch, isolated):
    from providers.sync import _mod_SIMKL as sync
    from providers.scrobble.simkl import sink

    starts = []

    def send(adapter, request, **kwargs):
        starts.append((request.method, isolated[0]))
        result = response(401 if len(starts) == 1 else 200)
        result.request = request
        return result

    def post(url, **kwargs):
        starts.append(("POST", isolated[0]))
        return response(201)

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    monkeypatch.setattr(sync, "_recover_access_token", lambda *args: "new-token")
    monkeypatch.setattr(sink.requests, "post", post)
    client = sync.SIMKLClient(sync.SIMKLConfig("client", "token"), {"access_token": "token"})
    client.session._rate_limiter = None
    assert client._request("POST", "https://api.simkl.com/sync/history").status_code == 200
    sink._post("/scrobble/start", {}, {"simkl": {"client_id": "client", "access_token": "new-token"}})
    assert starts == [("POST", 100.0), ("POST", 101.0), ("POST", 102.0)]


def test_scrobble_daily_limit_does_not_enter_retry_loop(monkeypatch):
    from providers.scrobble.simkl import sink

    calls = []

    def post(url, **kwargs):
        calls.append(url)
        return response(429, {"error": "user_limit_exceeded"})

    monkeypatch.setattr(sink.requests, "post", post)
    cfg = {"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2}}
    result = sink.SimklSink()._send_http("/scrobble/start", {}, cfg)
    assert result["retryable"] is False
    assert result["status"] == 429
    assert len(calls) == 1


def test_sync_refreshes_the_persistent_account_cache(monkeypatch):
    from providers.sync import _mod_SIMKL as sync

    monkeypatch.setattr(sync, "supported_features", lambda: {"watchlist": True})
    calls = []

    def send(adapter, request, **kwargs):
        calls.append(request.url.split("?", 1)[0])
        result = response(200, {"account": {"type": "pro"}} if "/users/settings" in request.url else {})
        result.request = request
        return result

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    adapter = sync.SIMKLModule({"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2}})
    adapter.client.session._rate_limiter = None
    adapter.health()
    assert calls == ["https://api.simkl.com/sync/activities", "https://api.simkl.com/users/settings"]
    assert _common.account_settings_cached(http.token_key("token"), float("inf"))["account"]["type"] == "pro"


def test_unchanged_sync_uses_one_activity_call_with_warm_caches(monkeypatch):
    from providers.sync import _mod_SIMKL as sync
    from providers.sync.simkl import _progress, _watchlist

    stamp = "2026-01-01T00:00:00Z"
    calls = []
    monkeypatch.setattr(sync, "supported_features", lambda: {"watchlist": True, "progress": True})
    _common.account_settings_store(http.token_key("token"), {"account": {"type": "pro"}})

    def send(adapter, request, **kwargs):
        calls.append(request.url.split("?", 1)[0])
        result = response(200, {"settings": {"all": stamp}, "movies": {"playback": stamp}})
        result.request = request
        return result

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    monkeypatch.setattr(_watchlist, "_shadow_load", lambda: {
        "ts": "m:-/-/-|s:-/-/-|a:-/-/-", "items": {},
        "buckets_seen": {"movies": True, "shows": True, "anime": True},
    })
    monkeypatch.setattr(_watchlist, "_shadow_age_seconds", lambda: 3600)
    monkeypatch.setattr(_watchlist, "normalize_flat_watermarks", lambda: None)
    monkeypatch.setattr(_progress, "_shadow_load", lambda: ({}, time.time() - 3600))
    monkeypatch.setattr(_progress, "get_watermark", lambda _: stamp)
    adapter = sync.SIMKLModule({"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2}})
    adapter.client.session._rate_limiter = None
    adapter.health()
    assert _watchlist._build_index_live(adapter) == {}
    assert _progress.build_index(adapter) == {}
    assert adapter.client.activities()["movies"]["playback"] == stamp
    assert calls == ["https://api.simkl.com/sync/activities"]


@pytest.mark.parametrize("stamp", [None, "2026-01-01T00:00:00Z"])
def test_empty_ratings_snapshot_is_cached_until_activities_change(monkeypatch, tmp_path, stamp):
    from providers.sync.simkl import _ratings

    monkeypatch.setenv("CW_PAIR_KEY", "ratings-policy")
    monkeypatch.delenv("CW_CAPTURE_MODE", raising=False)
    activities = {kind: {"rated_at": stamp} for kind in ("movies", "tv_shows", "anime")}
    calls = []
    rows = []

    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            kind = url.split("/")[-2]
            return response(200, {kind: list(rows) if kind == "movies" else []})

    monkeypatch.setattr(_ratings, "_shadow_path", lambda: str(tmp_path / "ratings.json"))
    monkeypatch.setattr(_ratings, "_headers", lambda *a, **kw: {})
    monkeypatch.setattr(_ratings, "normalize_flat_watermarks", lambda: None)
    monkeypatch.setattr(_ratings, "get_watermark", lambda _: stamp)
    monkeypatch.setattr(_ratings, "update_watermark_if_new", lambda *a: None)
    monkeypatch.setattr(_ratings, "fetch_activities", lambda *a, **kw: (activities, {}))
    adapter = SimpleNamespace(client=SimpleNamespace(session=Session()), cfg=SimpleNamespace(timeout=5))

    assert _ratings.build_index(adapter) == {}
    assert len(calls) == 3
    assert _ratings.build_index(adapter) == {}
    assert len(calls) == 3

    activities["movies"]["rated_at"] = "2026-02-01T00:00:00Z"
    rows.append({"movie": {"title": "Example", "ids": {"simkl": 123}}, "user_rating": 8})
    assert len(_ratings.build_index(adapter)) == 1
    assert len(calls) == 6

    activities["movies"]["rated_at"] = "2026-03-01T00:00:00Z"
    rows.clear()
    assert _ratings.build_index(adapter) == {}
    assert _ratings.build_index(adapter) == {}
    assert len(calls) == 9


def test_changed_settings_refresh_even_with_warm_memory_cache():
    key = http.token_key("token")
    _common.account_settings_store(key, {"account": {"type": "free"}})
    path = _common._account_cache_path(key)
    data = json.loads(path.read_text())
    data["ts"] = 1
    path.write_text(json.dumps(data))
    _common._SETTINGS_MEMO[key] = (time.time(), {"account": {"type": "free"}})
    calls = []

    class Session:
        def get(self, url, **kwargs):
            calls.append(url)
            return response(200, {"account": {"type": "pro"}})

    result = _common.refresh_user_settings_from_activities(
        Session(), {"Authorization": "Bearer token"}, {"settings": {"all": "2026-01-01T00:00:00Z"}},
    )
    assert result["account"]["type"] == "pro"
    assert len(calls) == 1


def test_concurrent_settings_consumers_share_one_request():
    entered = threading.Event()
    release = threading.Event()
    calls = []

    def post(*args, **kwargs):
        calls.append(True)
        entered.set()
        assert release.wait(3)
        return response(200, {"account": {"type": "pro"}})

    session = SimpleNamespace(get=post)
    headers = {"Authorization": "Bearer token"}
    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(_common.fetch_user_settings, session, headers)
        assert entered.wait(3)
        second = pool.submit(_common.fetch_user_settings, session, headers)
        third = pool.submit(_common.refresh_user_settings_from_activities, session, headers, {})
        release.set()
        assert first.result(timeout=3) == second.result(timeout=3) == third.result(timeout=3)
    assert len(calls) == 1


def test_quota_headers_feed_the_status_fields_and_zero_on_daily_limit():
    def send(url, **kwargs):
        result = response(200)
        result.headers.update({"X-RateLimit-Limit": "1000", "X-RateLimit-Remaining": "321"})
        return result

    http.paced_request(send, "GET", "https://api.simkl.com/sync/activities", headers={"Authorization": "Bearer token"})
    fields = _common.latest_quota(_common.quota_account_key({"access_token": "token"}))
    assert fields["daily_remaining"] == 321
    assert fields["daily_limit"] == 1000
    assert fields["daily_resets_label"]
    _common.block_quota(http.token_key("token"), 60)
    assert _common.latest_quota(http.token_key("token"))["daily_remaining"] == 0


def test_expired_quota_waits_for_an_observation_then_recovers(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(_common, "time", SimpleNamespace(time=lambda: clock[0]))
    monkeypatch.setattr(_common, "_next_eastern_midnight", lambda seen: 2000 if seen < 2000 else 3000)
    key = _common.quota_account_key({"access_token": "token"})
    assert _common.latest_quota(key) == {}
    _common.record_quota(key, {"X-RateLimit-Remaining": "42"})
    assert _common.latest_quota(key)["daily_remaining"] == 42
    clock[0] = 2000
    assert _common.latest_quota(key) == {"daily_quota_expired": True}
    _common.record_quota(key, {"X-RateLimit-Remaining": "999"})
    assert _common.latest_quota(key)["daily_remaining"] == 999
    assert "daily_quota_expired" not in _common.latest_quota(key)


def test_end_of_sync_refresh_updates_warm_settings_and_quota(monkeypatch):
    from api import probesAPI as probes
    from providers.sync import _mod_SIMKL as simkl

    cfg = {"simkl": {"client_id": "client", "access_token": "token", "auth_version": 2}}
    key = http.token_key("token")
    _common.account_settings_store(key, {"account": {"type": "free"}})
    probes.STATUS_CACHE.update(ts=time.time(), data={"old": True})
    session = requests.Session()
    session.headers.update({"Authorization": "Bearer token", "simkl-api-key": "client"})
    calls = []

    def send(url, **kwargs):
        calls.append(url)
        result = response(200, {"account": {"type": "pro"}})
        result.headers.update({"X-RateLimit-Limit": "1000", "X-RateLimit-Remaining": "123"})
        return result

    monkeypatch.setattr(session, "get", lambda url, **kw: http.paced_request(send, "GET", url, **kw))
    adapter = SimpleNamespace(client=SimpleNamespace(session=session), cfg=SimpleNamespace(timeout=5))
    monkeypatch.setattr(simkl.OPS, "_adapter", lambda cfg: adapter)
    for _ in range(2):
        assert simkl.OPS.refresh_account(cfg) is True
        assert probes.simkl_user_info(cfg)["account_type"] == "pro"
        assert _common.latest_quota(key)["daily_remaining"] == 123
        assert probes.STATUS_CACHE["data"] is None
    assert calls == [_common.URL_USER_SETTINGS] * 2
    assert _common.fetch_user_settings(session, session.headers)["account"]["type"] == "pro"
    assert len(calls) == 2
    _common.block_quota(key, 60)
    assert simkl.OPS.refresh_account(cfg) is False
    assert len(calls) == 2


def test_empty_progress_snapshot_is_reused_until_playback_changes(monkeypatch):
    from providers.sync.simkl import _progress

    monkeypatch.setattr(_progress, "_activities_latest", lambda _: "2026-09-20T00:00:00Z")
    monkeypatch.setattr(_progress, "_shadow_load", lambda: ({}, time.time()))
    monkeypatch.setattr(_progress, "get_watermark", lambda _: "2026-09-20T00:00:00Z")
    monkeypatch.setattr(_progress, "_playback_rows", lambda _: pytest.fail("unchanged playback fetched"))
    assert _progress.build_index(object()) == {}


def test_default_scheduler_jitter_is_up_to_300_seconds(monkeypatch):
    from datetime import datetime, timedelta
    from services import scheduling

    monkeypatch.setattr(scheduling.random, "randint", lambda low, high: high)
    start = datetime(2026, 9, 20, 12)
    assert scheduling._apply_jitter(start, {}) == start + timedelta(seconds=300)
    assert scheduling._apply_jitter(start, {"jitter_seconds": 0}) == start


def _library_session(marker, fetches, library=None):
    def get(url, **kwargs):
        if url.endswith("/sync/activities"):
            return response(200, {"all": marker[0]})
        fetches.append(url)
        return response(200, library or {"shows": [{"status": "watching", "show": {"title": "Show", "ids": {"simkl": 1}}}]})

    return SimpleNamespace(get=get)


def test_library_reads_wait_for_an_activity_change():
    marker, fetches = ["2026-12-01T00:00:00Z"], []
    session = _library_session(marker, fetches)
    headers = {"Authorization": "Bearer token", "simkl-api-key": "client"}

    def read():
        return _common.activity_gated_read(session, headers, "probe", lambda since: session.get("https://api.simkl.com/sync/all-items").json())

    assert read() == read()
    assert len(fetches) == 1
    marker[0] = "2026-12-02T00:00:00Z"
    read()
    assert len(fetches) == 2
    _common.expire_activity_gated_read(headers, "probe")
    read()
    assert len(fetches) == 3


def test_library_reads_without_activities_or_token_always_fetch():
    fetches = []
    session = _library_session([""], fetches)
    for headers in ({"Authorization": "Bearer token"}, {}):
        _common.activity_gated_read(session, headers, "probe", lambda since: session.get("https://api.simkl.com/sync/all-items").json())
        _common.activity_gated_read(session, headers, "probe", lambda since: session.get("https://api.simkl.com/sync/all-items").json())
    assert len(fetches) == 4


def test_status_mapping_write_forces_a_fresh_read(monkeypatch):
    from providers.sync.simkl import _history
    from providers.sync.simkl._status import StatusAdapter
    from cw_platform.status_mapping import Status

    marker, fetches, posts = ["2026-12-01T00:00:00Z"], [], []
    session = _library_session(marker, fetches, {"movies": [], "shows": [{"status": "watching", "show": {"title": "Show", "ids": {"simkl": 1}}}], "anime": []})
    session.post = lambda url, **kwargs: posts.append(kwargs["json"]) or response(201, {"added": {"shows": [{"ids": {"simkl": 1}, "to": "dropped"}]}, "not_found": {"shows": []}})
    monkeypatch.setattr(StatusAdapter, "adapter", lambda self: SimpleNamespace(client=SimpleNamespace(session=session), cfg=SimpleNamespace(timeout=5)))
    monkeypatch.setattr(_history, "_headers", lambda *args, **kwargs: {"Authorization": "Bearer token", "simkl-api-key": "client"})
    adapter = StatusAdapter({})
    record = adapter.read()["shows:1"]
    adapter.read()
    assert len(fetches) == 1
    adapter.write(record, Status.DROPPED)
    assert posts == [{"shows": [{"ids": {"simkl": 1}, "to": "dropped"}]}]
    adapter.read()
    assert len(fetches) == 2


@pytest.mark.parametrize("error,attempts", [("RATE_LIMIT", 2), ("rate_limit", 1), ("empty_field", 1)])
def test_history_writes_retry_only_the_user_write_lock(monkeypatch, error, attempts):
    from providers.sync.simkl import _history

    replies = [response(400, {"error": error, "code": 400}), response(201, {"added": {}})]
    sent = []
    session = SimpleNamespace(post=lambda url, **kwargs: sent.append(url) or replies[len(sent) - 1])
    monkeypatch.setattr(_history.time, "sleep", lambda seconds: None)
    result = _history._post_write(session, _history.URL_ADD, json={})
    assert len(sent) == attempts
    assert result.status_code == (201 if attempts == 2 else 400)


def test_library_reads_drop_files_left_by_rotated_tokens(tmp_path):
    marker, fetches = ["2026-12-01T00:00:00Z"], []
    session = _library_session(marker, fetches)
    stale = tmp_path / "simkl.probe.oldtoken.json"
    recent = tmp_path / "simkl.probe.othertoken.json"
    other = tmp_path / "simkl.other.oldtoken.json"
    for path in (stale, recent, other):
        path.write_text("{}")
    old = time.time() - 15 * 86400
    for path in (stale, other):
        os.utime(path, (old, old))
    headers = {"Authorization": "Bearer token"}
    _common.activity_gated_read(session, headers, "probe", lambda since: session.get("https://api.simkl.com/sync/all-items").json())
    assert not stale.exists()
    assert recent.exists()
    assert other.exists()


def test_incomplete_status_reads_are_not_kept(monkeypatch):
    from providers.sync.simkl import _history
    from providers.sync.simkl._status import StatusAdapter

    marker, fetches = ["2026-12-01T00:00:00Z"], []
    session = _library_session(marker, fetches, {"error": "server_error"})
    monkeypatch.setattr(StatusAdapter, "adapter", lambda self: SimpleNamespace(client=SimpleNamespace(session=session), cfg=SimpleNamespace(timeout=5)))
    monkeypatch.setattr(_history, "_headers", lambda *args, **kwargs: {"Authorization": "Bearer token", "simkl-api-key": "client"})
    adapter = StatusAdapter({})
    for _ in range(2):
        with pytest.raises(RuntimeError, match="simkl_status_incomplete_read"):
            adapter.read()
    assert len(fetches) == 2


def test_library_cache_writes_use_their_own_temp_file(monkeypatch, tmp_path):
    marker, fetches = ["2026-12-01T00:00:00Z"], []
    session = _library_session(marker, fetches)
    headers = {"Authorization": "Bearer token"}
    replaced = []
    real_replace = os.replace
    monkeypatch.setattr(_common.os, "replace", lambda src, dst: replaced.append(src.name) or real_replace(src, dst))
    _common.activity_gated_read(session, headers, "probe", lambda since: session.get("https://api.simkl.com/sync/all-items").json())
    [name] = replaced
    assert name.endswith(f".{os.getpid()}.{threading.get_ident()}.tmp")

    def fail(src, dst):
        raise OSError("busy")

    marker[0] = "2026-12-02T00:00:00Z"
    monkeypatch.setattr(_common.os, "replace", fail)
    _common.activity_gated_read(session, headers, "probe", lambda since: session.get("https://api.simkl.com/sync/all-items").json())
    assert len(fetches) == 2
    assert not list(tmp_path.rglob("*.tmp"))


def _delta_reader(acts, full, deltas, calls):
    def get(url, **kwargs):
        if url.endswith("/sync/activities"):
            return response(200, acts)
        since = (kwargs.get("params") or {}).get("date_from")
        calls.append(since)
        return response(200, deltas.get(since, {}) if since else full)

    session = SimpleNamespace(get=get)
    headers = {"Authorization": "Bearer token"}

    def read():
        return _common.activity_gated_read(session, headers, "probe", lambda since: session.get(
            "https://api.simkl.com/sync/all-items", params={"date_from": since} if since else {}).json())

    return read, headers


def _movie_row(sid, status):
    return {"status": status, "movie": {"title": f"Movie {sid}", "ids": {"simkl": sid}}}


def _show_row(sid, status):
    return {"status": status, "show": {"title": f"Show {sid}", "ids": {"simkl": sid}}}


def test_library_reads_merge_only_what_changed_since_the_last_activity():
    acts = {"all": "2026-12-13T00:05:43Z", "movies": {"removed_from_list": "2026-12-01T00:00:00Z"}}
    full = {"movies": [_movie_row(1, "plantowatch")], "shows": [_show_row(10, "watching"), _show_row(11, "hold")], "anime": []}
    deltas = {
        "2026-12-13T00:04:43Z": {"movies": [_movie_row(2, "plantowatch")], "shows": [_show_row(10, "dropped")], "anime": [_show_row(11, "watching")]},
        "2026-12-13T00:09:06Z": {},
    }
    calls = []
    read, headers = _delta_reader(acts, full, deltas, calls)

    assert read() == full
    acts["all"] = "2026-12-13T00:10:06Z"
    merged = read()
    assert calls == [None, "2026-12-13T00:04:43Z"]
    assert merged == {"movies": [_movie_row(1, "plantowatch"), _movie_row(2, "plantowatch")],
                      "shows": [_show_row(10, "dropped")], "anime": [_show_row(11, "watching")]}
    assert read() == merged and len(calls) == 2

    _common.expire_activity_gated_read(headers, "probe")
    assert read() == merged
    assert calls[-1] == "2026-12-13T00:09:06Z"
    assert read() == merged and len(calls) == 3


def test_library_reads_start_over_after_a_removal_or_an_unmergeable_delta():
    acts = {"all": "2026-12-13T00:05:43Z", "movies": {"removed_from_list": "2026-12-01T00:00:00Z"}}
    full = {"movies": [_movie_row(1, "plantowatch")], "shows": [], "anime": []}
    calls = []
    read, _headers = _delta_reader(acts, full, {"2026-12-13T00:05:00Z": {"shows": [{"status": "watching", "show": {"title": "No id"}}]}}, calls)

    read()
    acts.update({"all": "2026-12-13T00:06:00Z", "movies": {"removed_from_list": "2026-12-13T00:06:00Z"}})
    read()
    assert calls == [None, None]
    acts["all"] = "2026-12-13T00:10:06Z"
    assert read() == full
    assert calls == [None, None, "2026-12-13T00:05:00Z", None]


def test_library_reads_recheck_a_marker_from_the_last_minute():
    from datetime import datetime, timedelta, timezone

    fresh = (datetime.now(timezone.utc) - timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    acts = {"all": fresh}
    calls = []
    read, _headers = _delta_reader(acts, {"shows": [_show_row(10, "hold")]}, {}, calls)

    assert read() == {"shows": [_show_row(10, "hold")]}
    assert read() == {"shows": [_show_row(10, "hold")]}
    assert calls[0] is None and len(calls) == 2 and calls[1] is not None

    acts["all"] = "2026-12-01T00:00:00Z"
    read()
    read()
    assert len(calls) == 3


def test_library_reads_start_over_after_a_rating_change():
    acts = {"all": "2026-12-13T00:05:43Z", "movies": {"removed_from_list": "2026-12-01T00:00:00Z", "rated_at": "2026-12-12T13:09:58Z"}}
    calls = []
    read, _headers = _delta_reader(acts, {"movies": [_movie_row(1, "completed")]}, {}, calls)

    read()
    acts.update({"all": "2026-12-13T00:21:49Z", "movies": {"removed_from_list": "2026-12-01T00:00:00Z", "rated_at": "2026-12-13T00:21:49Z"}})
    read()
    assert calls == [None, None]


def test_history_writes_wait_out_the_20_second_write_lock(monkeypatch):
    from providers.sync.simkl import _history

    sent, slept = [], []
    session = SimpleNamespace(post=lambda url, **kwargs: sent.append(url) or response(400, {"error": "RATE_LIMIT", "code": 400}))
    monkeypatch.setattr(_history.time, "sleep", slept.append)
    assert _history._post_write(session, _history.URL_ADD, json={}).status_code == 400
    assert len(sent) == 6
    assert sum(slept) == 20.0


def _split_session(replies):
    seen = []

    def get(url, **kwargs):
        path = url.split("/sync/all-items", 1)[1]
        seen.append(path)
        return replies(path)

    return SimpleNamespace(get=get), seen


_TOO_MANY = {"error": "max_items", "code": 400, "message": "Too many items: 25000"}


def test_all_items_reads_split_by_type_then_status_when_too_big():
    def replies(path):
        if path in ("", "/shows"):
            return response(400, _TOO_MANY)
        if path == "/movies":
            return response(200, {"movies": [_movie_row(1, "completed")]})
        if path == "/anime":
            return response(200, {})
        if path == "/shows/hold":
            return response(200, {"shows": [_show_row(11, "hold")]})
        if path == "/shows/watching":
            return response(200, {"shows": [_show_row(10, "watching")]})
        return response(200, {})

    session, seen = _split_session(replies)
    resp = _common.get_all_items(session, "https://api.simkl.com/sync/all-items", headers={}, params={"date_from": "x"}, timeout=5)
    assert resp.ok and resp.status_code == 200
    assert resp.json() == {"movies": [_movie_row(1, "completed")], "shows": [_show_row(10, "watching"), _show_row(11, "hold")]}
    assert seen == ["", "/movies", "/shows", "/shows/watching", "/shows/plantowatch", "/shows/hold", "/shows/completed", "/shows/dropped", "/anime"]


def test_all_items_reads_fail_safely_when_a_single_status_is_still_too_big():
    too_many_episodes = {"error": "max_items", "code": 400, "message": "Too many episodes: 400000"}

    def replies(path):
        return response(400, too_many_episodes) if path in ("", "/shows", "/shows/completed") else response(200, {})

    session, seen = _split_session(replies)
    resp = _common.get_all_items(session, "https://api.simkl.com/sync/all-items", headers={}, params={}, timeout=5)
    assert resp.status_code == 400 and resp.json() == too_many_episodes
    assert seen[-1] == "/shows/completed"


def test_all_items_reads_that_fit_are_left_alone():
    session, seen = _split_session(lambda path: response(200, {"movies": []}))
    resp = _common.get_all_items(session, "https://api.simkl.com/sync/all-items", headers={}, params={}, timeout=5)
    assert resp.json() == {"movies": []} and seen == [""]
