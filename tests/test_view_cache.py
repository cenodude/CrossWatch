# tests/test_view_cache.py
# CrossWatch - Background view snapshot lifecycle tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import json
import copy
import threading
from pathlib import Path
from typing import Any, Callable

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from services.view_cache import ViewCache


@pytest.fixture
def cache():
    service = ViewCache()
    yield service
    service.stop()


def _data(response):
    return json.loads(response.body)


def _idle(cache):
    cache.pool.submit(lambda: None).result(timeout=5)


def _expire_check(cache):
    with cache.lock:
        for entry in cache.entries.values():
            entry["checked"] = 0


def test_cold_requests_share_one_background_build(tmp_path, cache):
    started, release = threading.Event(), threading.Event()
    calls = []

    def build():
        calls.append(1)
        started.set()
        assert release.wait(5)
        return {"ok": True, "items": [{"key": "one"}], "total": 1}

    try:
        first = _data(cache.get(tmp_path, "alice", "collection", lambda: 1, build))
        assert first["_view"]["ready"] is False
        assert started.wait(5)
        second = _data(cache.get(tmp_path, "alice", "collection", lambda: 1, build))
        assert second["_view"]["refreshing"] is True
        assert "items" not in second
        assert len(calls) == 1
    finally:
        release.set()
    _idle(cache)
    ready = _data(cache.get(tmp_path, "alice", "collection", lambda: 1, build))
    assert ready["items"] == [{"key": "one"}]
    assert ready["_view"]["ready"] is True
    assert ready["_view"]["refreshing"] is False


def test_stale_response_does_not_wait_for_revision_or_build(tmp_path, cache):
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    _expire_check(cache)
    started, release = threading.Event(), threading.Event()

    def revision():
        started.set()
        assert release.wait(5)
        return 2

    try:
        response = _data(cache.get(tmp_path, "alice", "history", revision, lambda: {"items": ["new"]}))
        assert response["items"] == ["old"]
        assert response["_view"]["refreshing"]
        assert started.wait(5)
        assert _data(cache.get(tmp_path, "alice", "history", revision, lambda: {}))["items"] == ["old"]
    finally:
        release.set()
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {}))["items"] == ["new"]


def test_snapshots_survive_restart_and_unchanged_revision_skips_build(tmp_path, cache):
    cache.get(tmp_path, "alice", "ratings", lambda: 1, lambda: {"items": ["saved"]})
    _idle(cache)
    restarted = ViewCache()
    try:
        calls = []
        data = _data(restarted.get(tmp_path, "alice", "ratings", lambda: 1, lambda: calls.append(1)))
        assert data["items"] == ["saved"]
        _idle(restarted)
        assert not calls
        other = _data(restarted.get(tmp_path, "bob", "ratings", lambda: 1, lambda: {"items": []}))
        assert other["_view"]["ready"] is False
        assert "items" not in other
        _idle(restarted)
    finally:
        restarted.stop()


@pytest.mark.parametrize("result", [JSONResponse({"error": "unavailable"}, status_code=503), {"ok": False}, None])
def test_failed_rebuild_keeps_snapshot_and_can_retry(tmp_path, cache, result):
    cache.get(tmp_path, "alice", "watchlist", lambda: 1, lambda: {"items": ["saved"]})
    _idle(cache)
    _expire_check(cache)
    cache.get(tmp_path, "alice", "watchlist", lambda: 2, lambda: result)
    _idle(cache)
    failed = _data(cache.get(tmp_path, "alice", "watchlist", lambda: 2, lambda: {}))
    assert failed["items"] == ["saved"]
    assert failed["_view"]["error"] == "refresh_failed"
    assert not failed["_view"]["refreshing"]
    cache.get(tmp_path, "alice", "watchlist", lambda: 2, lambda: {"items": []}, retry=True)
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", "watchlist", lambda: 2, lambda: {}))["items"] == []


def test_invalidated_job_cannot_publish_and_disk_snapshot_is_removed(tmp_path, cache):
    cache.get(tmp_path, "alice", "collection", lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    _expire_check(cache)
    started, release = threading.Event(), threading.Event()

    def build():
        started.set()
        assert release.wait(5)
        return {"items": ["obsolete"]}

    try:
        cache.get(tmp_path, "alice", "collection", lambda: 2, build)
        assert started.wait(5)
        cache.invalidate(tmp_path)
        assert not list((tmp_path / ".cw_cache" / "views").glob("*.json"))
    finally:
        release.set()
    _idle(cache)
    assert not cache.entries
    assert not cache.pending
    assert not list((tmp_path / ".cw_cache" / "views").glob("*.json"))


def test_drop_removes_only_named_views_and_their_snapshots(tmp_path, cache):
    history, insights = ("/api/profile/history", {"page": 1}), ("/api/insights", {})
    cache.get(tmp_path, "alice", history, lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    cache.get(tmp_path, "alice", insights, lambda: 1, lambda: {"total": 5})
    _idle(cache)
    assert len(list((tmp_path / ".cw_cache" / "views").glob("*.json"))) == 2

    cache.drop({"/api/profile/history"})

    assert [entry["view"] for entry in cache.entries.values()] == ["/api/insights"]
    assert len(list((tmp_path / ".cw_cache" / "views").glob("*.json"))) == 1
    assert _data(cache.get(tmp_path, "alice", history, lambda: 1, lambda: {"items": ["new"]}))["_view"]["ready"] is False
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", history, lambda: 1, lambda: {}))["items"] == ["new"]
    assert _data(cache.get(tmp_path, "alice", insights, lambda: 1, lambda: {}))["total"] == 5


def test_dropped_view_cannot_publish_a_build_that_was_running(tmp_path, cache):
    query = ("/api/profile/history", {})
    started, release = threading.Event(), threading.Event()

    def build():
        started.set()
        assert release.wait(5)
        return {"items": ["before review"]}

    try:
        cache.get(tmp_path, "alice", query, lambda: 1, build)
        assert started.wait(5)
        cache.drop({"/api/profile/history"})
    finally:
        release.set()
    _idle(cache)
    assert not cache.entries and not cache.running
    assert not list((tmp_path / ".cw_cache" / "views").glob("*.json"))


def test_restored_snapshot_without_view_name_can_be_dropped(tmp_path, cache):
    query = ("/api/profile/ratings", {})
    cache.get(tmp_path, "alice", query, lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    path = next((tmp_path / ".cw_cache" / "views").glob("*.json"))
    saved = json.loads(path.read_text("utf-8"))
    saved.pop("view")
    saved.pop("arguments")
    path.write_text(json.dumps(saved), "utf-8")
    restored = ViewCache()
    try:
        assert _data(restored.get(tmp_path, "alice", query, lambda: 1, lambda: {"items": ["old"]}))["items"] == ["old"]
        restored.drop({"/api/profile/ratings"})
        assert not restored.entries and not path.exists()
    finally:
        restored.stop()


def test_drop_matches_arguments_and_skips_older_disk_only_snapshots(tmp_path, cache):
    synced, scrobble = ("/api/profile/history", {"source": "synced"}), ("/api/profile/history", {"source": "scrobble"})
    other = ("/api/profile/history", {"source": "scrobble", "page": 2})
    for query in (synced, scrobble, other):
        cache.get(tmp_path, "alice", query, lambda: 1, lambda: {"items": ["old"]})
        _idle(cache)
    cache.entries.pop(next(key for key, entry in cache.entries.items() if entry["arguments"] == other[1]))

    cache.drop({"/api/profile/history"}, lambda arguments: arguments.get("source") == "scrobble")

    assert [entry["arguments"] for entry in cache.entries.values()] == [{"source": "synced"}]
    assert len(list((tmp_path / ".cw_cache" / "views").glob("*.json"))) == 2
    assert _data(cache.get(tmp_path, "alice", other, lambda: 1, lambda: {"items": ["new"]}))["_view"]["ready"] is False
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", other, lambda: 1, lambda: {}))["items"] == ["new"]
    assert _data(cache.get(tmp_path, "alice", synced, lambda: 1, lambda: {}))["items"] == ["old"]


def test_changed_revision_during_build_keeps_result_and_checks_again(tmp_path, cache):
    revision = [1]

    def build():
        revision[0] = 2
        return {"items": ["first"]}

    cache.get(tmp_path, "alice", "history", lambda: revision[0], build)
    _idle(cache)
    assert not cache.failures
    saved = json.loads(next((tmp_path / ".cw_cache" / "views").glob("*.json")).read_text("utf-8"))
    assert json.loads(saved["body"])["items"] == ["first"]
    data = _data(cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {"items": ["second"]}))
    assert data["items"] == ["first"]
    assert data["_view"]["refreshing"]
    _idle(cache)
    data = _data(cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {}))
    assert data["items"] == ["second"]
    assert not data["_view"]["refreshing"]


def test_unchanged_stable_view_skips_rebuild_until_marked_stale(tmp_path, cache):
    calls = []
    build = lambda: calls.append(1) or {"items": [len(calls)]}
    cache.get(tmp_path, "alice", "history", lambda: 1, build, max_age=3600)
    _idle(cache)
    with cache.lock:
        next(iter(cache.entries.values()))["generated"] -= 900
    _expire_check(cache)
    assert _data(cache.get(tmp_path, "alice", "history", lambda: 1, build, max_age=3600))["items"] == [1]
    _idle(cache)
    assert len(calls) == 1
    cache.mark_stale()
    cache.get(tmp_path, "alice", "history", lambda: 1, build, max_age=3600)
    _idle(cache)
    assert len(calls) == 2
    assert _data(cache.get(tmp_path, "alice", "history", lambda: 1, build, max_age=3600))["items"] == [2]


def test_unchanged_view_rebuilds_after_default_age(tmp_path, cache):
    calls = []
    build = lambda: calls.append(1) or {"items": [len(calls)]}
    cache.get(tmp_path, "alice", "widgets", lambda: 1, build)
    _idle(cache)
    with cache.lock:
        next(iter(cache.entries.values()))["generated"] -= 900
    _expire_check(cache)
    cache.get(tmp_path, "alice", "widgets", lambda: 1, build)
    _idle(cache)
    assert len(calls) == 2


def _until(check, timeout=5.0):
    import time
    end = time.time() + timeout
    while time.time() < end:
        if check():
            return True
        time.sleep(0.02)
    return False


@pytest.fixture
def fast_watch(monkeypatch):
    from services import view_cache as module
    monkeypatch.setattr(module, "_WATCH_INTERVAL", 0.05)
    monkeypatch.setattr(module, "_WATCH_QUIET", 0.15)


def test_watched_view_rebuilds_in_background_once_changes_settle(tmp_path, cache, fast_watch):
    revision = [1]
    calls = []
    build = lambda: calls.append(revision[0]) or {"items": [revision[0]]}
    cache.get(tmp_path, "alice", "history", lambda: revision[0], build, reload=lambda: (tmp_path, "alice", lambda: revision[0]), watch=True)
    _idle(cache)
    revision[0] = 2
    assert _until(lambda: calls == [1, 2])
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", "history", lambda: revision[0], build))["items"] == [2]
    assert calls == [1, 2]


@pytest.fixture
def clock(monkeypatch):
    from types import SimpleNamespace
    from services import view_cache as module
    now = [1_000_000.0]
    monkeypatch.setattr(module, "time", SimpleNamespace(time=lambda: now[0]))
    monkeypatch.setattr(module, "_WATCH_INTERVAL", 3600)
    return now


def _watched(cache):
    with cache.lock:
        return next(iter(cache.watched.items()))


def test_watched_view_waits_while_data_keeps_changing(tmp_path, cache, clock):
    revision = [1]
    calls = []
    cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: calls.append(revision[0]) or {"items": []}, reload=lambda: (tmp_path, "alice", lambda: revision[0]), watch=True)
    _idle(cache)
    key, item = _watched(cache)
    for value in range(2, 8):
        revision[0] = value
        cache._check_watched(key, item)
        clock[0] += 30
    cache._check_watched(key, item)
    _idle(cache)
    assert calls == [1]
    clock[0] += 60
    cache._check_watched(key, item)
    _idle(cache)
    assert calls == [1, 7]


def test_watched_view_trusts_saved_snapshot_after_memory_eviction(tmp_path, cache, clock, monkeypatch):
    revision = [1]
    calls = []
    cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: calls.append(revision[0]) or {"items": []}, reload=lambda: (tmp_path, "alice", lambda: revision[0]), watch=True)
    _idle(cache)
    key, item = _watched(cache)
    reads = []
    real_read = Path.read_text
    monkeypatch.setattr(Path, "read_text", lambda self, *args, **kwargs: reads.append(self) or real_read(self, *args, **kwargs))
    for _ in range(3):
        with cache.lock:
            cache.entries.clear()
        cache._check_watched(key, item)
        clock[0] += 120
    _idle(cache)
    assert calls == [1]
    assert len(reads) == 1
    revision[0] = 2
    for _ in range(2):
        with cache.lock:
            cache.entries.clear()
        cache._check_watched(key, item)
        clock[0] += 120
    _idle(cache)
    assert calls == [1, 2]


def test_reload_rejects_managed_user_moved_to_another_profile(monkeypatch):
    from types import SimpleNamespace
    from api import appAuthAPI, view_cache
    from cw_platform import config_base

    profile = ["kids"]
    monkeypatch.setattr(config_base, "load_config", lambda: {})
    monkeypatch.setattr(appAuthAPI, "current_user", lambda cfg, token: {"is_admin": False, "profile_id": profile[0]} if token == "session" else None)
    request: Any = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": "kids"}), cookies={appAuthAPI.COOKIE_NAME: "session"}, headers={})
    assert not view_cache._identity_moved(request)
    profile[0] = "adults"
    assert view_cache._identity_moved(request)
    request.cookies = {}
    assert view_cache._identity_moved(request)
    admin: Any = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": True}), cookies={}, headers={})
    assert not view_cache._identity_moved(admin)


def test_watched_view_reloads_context_after_config_change(tmp_path, cache, fast_watch):
    from services.view_cache import ViewSuperseded
    calls = []

    def superseded():
        raise ViewSuperseded("view_scope_changed")

    current: list[Callable[[], Any]] = [superseded]
    revision = lambda: current[0]()
    reloads = []

    def reload():
        reloads.append(1)
        return tmp_path, "alice", lambda: 2

    current[0] = lambda: 1
    cache.get(tmp_path, "alice", "history", revision, lambda: calls.append(1) or {"items": ["fresh"]}, reload=reload, watch=True)
    _idle(cache)
    current[0] = superseded
    assert _until(lambda: len(reloads) >= 1 and len(calls) == 2)
    with cache.lock:
        assert len(cache.watched) == 1


@pytest.mark.parametrize("fresh", [None, "other scope"])
def test_watched_view_is_dropped_when_access_ends_or_scope_moves(tmp_path, cache, fast_watch, fresh):
    from services.view_cache import ViewSuperseded

    def superseded():
        raise ViewSuperseded("view_scope_changed")

    current = [lambda: 1]
    reload = lambda: None if fresh is None else (tmp_path, fresh, lambda: 1)
    cache.get(tmp_path, "alice", "history", lambda: current[0](), lambda: {"items": []}, reload=reload, watch=True)
    _idle(cache)
    current[0] = superseded
    assert _until(lambda: not cache.watched)


def test_watch_stops_with_cache(tmp_path, cache, fast_watch):
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": []}, reload=lambda: None, watch=True)
    watcher = cache.watcher
    assert watcher is not None
    cache.stop()
    watcher.join(timeout=5)
    assert not watcher.is_alive()


def test_hub_routes_opt_into_watch_and_stable_age(tmp_path, cache, monkeypatch):
    from api import view_cache

    seen = {}
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, "alice", lambda: 1, None))

    class Recorder:
        def get(self, base, scope, query, revision, build, **options):
            seen[query[0]] = options
            return JSONResponse({"ok": True})

    monkeypatch.setattr(view_cache, "CACHE", Recorder())
    monkeypatch.setattr(view_cache, "AIRING_CACHE", Recorder())
    app = FastAPI()
    for path in ("/api/profile/history", "/api/dashboard/widgets", "/api/profile/airing", "/api/tracker/items"):
        app.add_api_route(path, view_cache.background_view(_endpoint), methods=["GET"])
    client = TestClient(app)
    for path in ("/api/profile/history", "/api/dashboard/widgets", "/api/profile/airing", "/api/tracker/items"):
        client.get(path + "?background=1")
    assert seen["/api/profile/history"]["max_age"] == 6 * 60 * 60
    assert seen["/api/profile/history"]["reload"]()[:2] == (tmp_path, "alice")
    assert seen["/api/profile/history"]["watch"] is True
    assert seen["/api/dashboard/widgets"]["max_age"] is None and seen["/api/dashboard/widgets"]["watch"] is True
    assert seen["/api/profile/airing"]["watch"] is False and seen["/api/profile/airing"]["reload"] is not None
    assert seen["/api/profile/airing"]["max_age"] == 6 * 60 * 60
    assert seen["/api/tracker/items"]["watch"] is False and seen["/api/tracker/items"]["max_age"] is None


def test_config_digest_ignores_token_renewal_but_not_settings():
    from services.view_cache import config_digest

    base = {
        "punchplay": {"access_token": "a1", "refresh_token": "r1", "expires_at": 100, "_rotated_refresh_tokens": ["d0"]},
        "trakt": {"instances": {"two": {"access_token": "t1", "expires_at": 5}}},
        "app_auth": {"sessions": [{"id": "s1"}], "session": {"expires_at": 1}, "last_login_at": 1, "users": {"u": {"profile_id": "p"}},
                     "api_tokens": [{"id": "k", "last_used_at": 1}]},
        "sync": {"enabled": True},
    }
    renewed = copy.deepcopy(base)
    renewed["punchplay"].update(access_token="a2", refresh_token="r2", expires_at=200, _rotated_refresh_tokens=["d1", "d0"])
    renewed["trakt"]["instances"]["two"].update(access_token="t2", expires_at=9)
    renewed["app_auth"].update(sessions=[{"id": "s1"}, {"id": "s2"}], session={"expires_at": 2}, last_login_at=2,
                               api_tokens=[{"id": "k", "last_used_at": 2}])
    assert config_digest(renewed) == config_digest(base)

    disconnected = copy.deepcopy(base)
    disconnected["punchplay"].update(access_token="", refresh_token="")
    moved = copy.deepcopy(base)
    moved["app_auth"]["users"]["u"]["profile_id"] = "q"
    changed = copy.deepcopy(base)
    changed["sync"]["enabled"] = False
    assert len({config_digest(base), config_digest(disconnected), config_digest(moved), config_digest(changed)}) == 4


def test_config_file_digest_follows_content_not_token_writes(tmp_path, monkeypatch):
    from cw_platform import config_base
    from services import view_cache as service

    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(service, "_CONFIG_FILE_DIGEST", {})
    current = {"cfg": {"punchplay": {"access_token": "a1"}, "sync": {"enabled": True}}}
    monkeypatch.setattr(config_base, "load_config", lambda: copy.deepcopy(current["cfg"]))
    path = tmp_path / "config.json"
    path.write_text("one", "utf-8")
    first = service.config_file_digest(tmp_path)
    current["cfg"]["punchplay"]["access_token"] = "a2"
    path.write_text("two two", "utf-8")
    assert service.config_file_digest(tmp_path) == first
    current["cfg"]["sync"]["enabled"] = False
    path.write_text("three three", "utf-8")
    assert service.config_file_digest(tmp_path) != first
    assert service.config_file_digest(tmp_path / "missing") == ""


def _endpoint(request: Request):
    return {"ok": True}


def test_route_opt_in_keeps_sync_contract_and_checks_scope_on_every_read(tmp_path, cache, monkeypatch):
    from api import view_cache

    allowed = [True]
    scope = ["alice"]
    monkeypatch.setattr(view_cache, "CACHE", cache)
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, scope[0], lambda: 1, None) if allowed[0] else JSONResponse({"ok": False}, status_code=403))
    app = FastAPI()

    @app.get("/items")
    @view_cache.background_view
    def items(request: Request, page: int = 1):
        return {"ok": True, "items": [page]}

    client = TestClient(app)
    assert client.get("/items?page=3").json() == {"ok": True, "items": [3]}
    assert client.get("/items?page=3&background=1").json()["_view"]["ready"] is False
    _idle(cache)
    assert client.get("/items?page=3&background=1").json()["items"] == [3]
    assert client.get("/items?page=4&background=1").json()["_view"]["ready"] is False
    _idle(cache)
    third = client.get("/items?page=3&background=1").json()["_view"]
    fourth = client.get("/items?page=4&background=1").json()["_view"]
    assert third["revision"] == fourth["revision"]
    assert third["version"] != fourth["version"]
    allowed[0] = False
    assert client.get("/items?page=3&background=1").status_code == 403
    allowed[0] = True
    scope[0] = "bob"
    assert client.get("/items?page=3&background=1").json()["_view"]["ready"] is False
    _idle(cache)


def test_explicit_refresh_checks_revision_even_when_recently_checked(tmp_path, cache):
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    old = _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {"items": ["new"]}, retry=True))
    assert old["items"] == ["old"]
    assert old["_view"]["refreshing"]
    _idle(cache)
    new = _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {}))
    assert new["items"] == ["new"]
    assert new["_view"]["revision"] != old["_view"]["revision"]


def test_snapshot_persistence_does_not_block_memory_reads(tmp_path, cache, monkeypatch):
    started, release = threading.Event(), threading.Event()

    def persist(*args):
        started.set()
        assert release.wait(5)

    monkeypatch.setattr(cache, "_persist", persist)
    try:
        cache.get(tmp_path, "alice", "collection", lambda: 1, lambda: {"items": ["available"]})
        assert started.wait(5)
        assert _data(cache.get(tmp_path, "alice", "collection", lambda: 1, lambda: {}))["items"] == ["available"]
    finally:
        release.set()
    _idle(cache)


def test_corrupt_snapshot_is_rebuilt(tmp_path, cache):
    cache.get(tmp_path, "alice", "collection", lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    path = next((tmp_path / ".cw_cache" / "views").glob("*.json"))
    stored = json.loads(path.read_text("utf-8"))
    stored["body"] = "{invalid"
    path.write_text(json.dumps(stored), "utf-8")
    cache.entries.clear()
    assert not _data(cache.get(tmp_path, "alice", "collection", lambda: 1, lambda: {"items": ["recovered"]}))["_view"]["ready"]
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", "collection", lambda: 1, lambda: {}))["items"] == ["recovered"]


def test_routine_write_retains_all_snapshots_and_rebuilds_only_changed_data(tmp_path, cache):
    calls = []
    for user in ("alice", "bob"):
        cache.get(tmp_path, user, "history", lambda: 1, lambda user=user: calls.append(user) or {"items": [user]})
    _idle(cache)
    cache.mark_stale()
    assert len(list((tmp_path / ".cw_cache" / "views").glob("*.json"))) == 2
    started, release = threading.Event(), threading.Event()

    def build():
        started.set()
        assert release.wait(5)
        return {"items": ["updated"]}

    try:
        alice = _data(cache.get(tmp_path, "alice", "history", lambda: 2, build))
        assert alice["items"] == ["alice"]
        assert alice["_view"]["refreshing"]
        assert started.wait(5)
        bob = _data(cache.get(tmp_path, "bob", "history", lambda: 1, lambda: calls.append("unnecessary rebuild")))
        assert bob["items"] == ["bob"]
    finally:
        release.set()
    _idle(cache)
    assert calls == ["alice", "bob"]
    assert _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {}))["items"] == ["updated"]


def test_config_changes_keep_snapshots_but_access_changes_isolate_them(tmp_path, cache, monkeypatch):
    from api import profileAPI, view_cache, appAuthAPI
    from cw_platform import config_base
    from cw_platform.provider_instances import list_user_profiles

    cfg = {"plex": {}, "trakt": {}, "user_profiles": {"alice": {"instances": {"PLEX": ["default"]}}}}
    list_user_profiles(cfg)
    user = {"permissions": {"watchlist": True}}
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "load_config", lambda: copy.deepcopy(cfg))
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: (copy.deepcopy(cfg), {}, "alice", {}, user, "session"))
    monkeypatch.setattr(profileAPI, "collection_cache_fingerprint", lambda: 1)
    monkeypatch.setattr(appAuthAPI, "effective_request_profile_id", lambda *args: "alice")
    monkeypatch.setattr(view_cache, "CACHE", cache)
    app = FastAPI()

    @app.get("/api/profile/collection")
    @view_cache.background_view
    def collection(request: Request):
        return {"items": ["available"]}

    client = TestClient(app)
    url = "/api/profile/collection?background=1"
    assert not client.get(url).json()["_view"]["ready"]
    _idle(cache)
    cfg.update(ui={"theme": "flat-dark"}, app_auth={"sessions": [{"token_hash": "new session"}]})
    cfg["plex"]["access_token"] = "rotated"
    cache.mark_stale()
    assert client.get(url).json()["items"] == ["available"]
    _idle(cache)
    user["permissions"]["watchlist"] = False
    assert not client.get(url).json()["_view"]["ready"]
    _idle(cache)
    from cw_platform.provider_instances import upsert_user_profile
    upsert_user_profile(cfg, "alice", label="Alice", instances={"TRAKT": ["default"]})
    assert not client.get(url).json()["_view"]["ready"]
    _idle(cache)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("stage", ["queued", "running"])
def test_config_change_keeps_refresh_for_unchanged_scope_without_stopping_polling(tmp_path, cache, monkeypatch, warm, stage):
    from api import profileAPI, view_cache, appAuthAPI
    from cw_platform import config_base

    cfg = {"ui": {"theme": "original"}}
    revision = [1]
    blocking = [False]
    started, release = threading.Event(), threading.Event()
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "load_config", lambda: copy.deepcopy(cfg))
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: (copy.deepcopy(cfg), {}, profileAPI.ADMIN_USER_ID, {}, {}, "session"))
    monkeypatch.setattr(profileAPI, "collection_cache_fingerprint", lambda: revision[0])
    monkeypatch.setattr(appAuthAPI, "effective_request_profile_id", lambda *args: "")
    monkeypatch.setattr(view_cache, "CACHE", cache)
    app = FastAPI()

    def block():
        started.set()
        assert release.wait(5)
        return {"items": []}

    @app.get("/api/profile/collection")
    @view_cache.background_view
    def collection(request: Request):
        theme = cfg["ui"]["theme"]
        if blocking[0] and stage == "running":
            block()
        return {"items": [theme]}

    client = TestClient(app)
    url = "/api/profile/collection?background=1"
    if warm:
        client.get(url)
        _idle(cache)
    revision[0] = 2
    blocking[0] = True
    cache.mark_stale()
    try:
        if stage == "queued":
            cache.get(tmp_path, "blocker", "blocker", lambda: 1, block)
            assert started.wait(5)
        client.get(url)
        assert started.wait(5)
        cfg["ui"]["theme"] = "flat-dark"
    finally:
        release.set()
    _idle(cache)
    assert not cache.failures
    data = client.get(url).json()
    assert data["_view"]["error"] is None
    assert data["_view"]["ready"]
    if stage == "running":
        assert data["_view"]["refreshing"]
        assert data["items"] == ["original"]
    else:
        assert data["items"] == ["flat-dark"]
    _idle(cache)
    assert client.get(url).json()["items"] == ["flat-dark"]


@pytest.mark.parametrize("fresh", [None, "other scope"])
def test_config_change_discards_refresh_when_access_changes(tmp_path, cache, fresh):
    from services.view_cache import ViewSuperseded

    state = {"superseded": False}

    def revision():
        if state["superseded"]:
            raise ViewSuperseded("view_scope_changed")
        return 1

    def build():
        state["superseded"] = True
        return {"items": ["built for old access"]}

    reload = lambda: None if fresh is None else (tmp_path, fresh, lambda: 1)
    cache.get(tmp_path, "alice", "history", revision, build, reload=reload)
    _idle(cache)
    assert not cache.entries
    assert not cache.failures


def test_collection_background_api_scopes_snapshots_and_summary_skips_page_work(tmp_path, cache, monkeypatch):
    from api import profileAPI, view_cache, appAuthAPI
    from cw_platform import config_base
    from cw_platform.local_db import state
    from cw_platform.provider_instances import list_user_profiles

    cfg = {"plex": {}, "trakt": {}, "user_profiles": {"alice": {"label": "Alice", "instances": {"PLEX": ["default"]}}, "bob": {"label": "Bob", "instances": {"TRAKT": ["default"]}}}}
    list_user_profiles(cfg)
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "load_config", lambda: copy.deepcopy(cfg))
    monkeypatch.setattr(profileAPI, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: (copy.deepcopy(cfg), {}, request.headers["x-user"], {}, {}, request.headers["x-user"]))
    monkeypatch.setattr(profileAPI, "effective_user_profile_id", lambda cfg, token, requested: token)
    monkeypatch.setattr(appAuthAPI, "effective_request_profile_id", lambda cfg, request, requested: request.headers["x-user"])
    monkeypatch.setattr(view_cache, "CACHE", cache)
    monkeypatch.setattr("services.hub_accounts.set_up", lambda _cfg: {("PLEX", "default"), ("TRAKT", "default")})
    for provider, title in (("PLEX", "Alice's movie"), ("TRAKT", "Bob's movie")):
        state.save_feature_baseline(tmp_path, provider=provider, feature="collection", items={provider: {"type": "movie", "title": title, "ids": {"tmdb": "1" if provider == "PLEX" else "2"}}})
    app = FastAPI()
    app.include_router(profileAPI.router)
    client = TestClient(app)
    url = "/api/profile/collection?background=1"
    assert not client.get(url, headers={"x-user": "alice"}).json()["_view"]["ready"]
    _idle(cache)
    assert client.get(url, headers={"x-user": "alice"}).json()["items"][0]["title"] == "Alice's movie"
    assert not client.get(url, headers={"x-user": "bob"}).json()["_view"]["ready"]
    _idle(cache)
    assert client.get(url, headers={"x-user": "bob"}).json()["items"][0]["title"] == "Bob's movie"
    monkeypatch.setattr(profileAPI, "build_profile_collection_payload", lambda *args, **kwargs: pytest.fail("Summary must not prepare a page"))
    summary_url = url + "&summary_only=true"
    assert not client.get(summary_url, headers={"x-user": "alice"}).json()["_view"]["ready"]
    _idle(cache)
    summary = client.get(summary_url, headers={"x-user": "alice"}).json()
    assert summary["counts"]["all"] == summary["total"] == 1
    assert "items" not in summary


def test_collection_is_watched_but_rechecked_on_the_default_age(tmp_path, cache, monkeypatch):
    from api import view_cache

    seen = {}
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, "alice", lambda: 1, None))

    class Recorder:
        def get(self, base, scope, query, revision, build, **options):
            seen.update(options)
            return JSONResponse({"ok": True})

    monkeypatch.setattr(view_cache, "CACHE", Recorder())
    app = FastAPI()
    app.add_api_route("/api/profile/collection", view_cache.background_view(_endpoint), methods=["GET"])
    TestClient(app).get("/api/profile/collection?background=1&shelf=unwatched")
    assert seen["watch"] is True
    assert seen["max_age"] is None


def test_watched_view_is_dropped_when_session_ends_before_rebuild(tmp_path, cache, clock):
    revision = [1]
    calls = []
    signed_in = [True]
    reload = lambda: (tmp_path, "alice", lambda: revision[0]) if signed_in[0] else None
    cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: calls.append(revision[0]) or {"items": []}, reload=reload, watch=True)
    _idle(cache)
    key, item = _watched(cache)
    revision[0] = 2
    signed_in[0] = False
    cache._check_watched(key, item)
    clock[0] += 90
    cache._check_watched(key, item)
    _idle(cache)
    assert calls == [1]
    assert not cache.watched


@pytest.mark.parametrize("query,watched", [("", True), ("&page=1", True), ("&page=2", False), ("&search=dune", False)])
def test_only_base_hub_views_are_watched(tmp_path, cache, monkeypatch, query, watched):
    from api import view_cache

    seen = {}
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, "alice", lambda: 1, None))

    class Recorder:
        def get(self, base, scope, query, revision, build, **options):
            seen.update(options)
            return JSONResponse({"ok": True})

    monkeypatch.setattr(view_cache, "CACHE", Recorder())
    app = FastAPI()

    @app.get("/api/profile/history")
    @view_cache.background_view
    def history(request: Request, page: int = 1, search: str = ""):
        return {"ok": True}

    TestClient(app).get("/api/profile/history?background=1" + query)
    assert seen["watch"] is watched


def test_app_upgrade_rebuilds_unchanged_snapshot(tmp_path, cache, monkeypatch):
    from api import profileAPI, view_cache, appAuthAPI, versionAPI
    from cw_platform import config_base

    cfg = {"ui": {"theme": "flat-dark"}}
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "load_config", lambda: copy.deepcopy(cfg))
    monkeypatch.setattr(profileAPI, "_profile_context", lambda request: (copy.deepcopy(cfg), {}, profileAPI.ADMIN_USER_ID, {}, {}, "session"))
    monkeypatch.setattr(profileAPI, "history_cache_version", lambda cfg, kind, profile: "same data")
    monkeypatch.setattr(appAuthAPI, "effective_request_profile_id", lambda *args: "")
    monkeypatch.setattr(view_cache, "CACHE", cache)
    monkeypatch.setattr(versionAPI, "CURRENT_VERSION", "1.0.0")
    built = ["old shape"]
    app = FastAPI()

    @app.get("/api/profile/history")
    @view_cache.background_view
    def history(request: Request):
        return {"items": list(built)}

    client = TestClient(app)
    url = "/api/profile/history?background=1"
    client.get(url)
    _idle(cache)
    _expire_check(cache)
    built[0] = "new shape"
    monkeypatch.setattr(versionAPI, "CURRENT_VERSION", "1.1.0")
    client.get(url)
    _idle(cache)
    assert client.get(url).json()["items"] == ["new shape"]


def test_old_snapshot_is_still_shown_after_restart(tmp_path, cache):
    import time as clock_module
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["saved"]})
    _idle(cache)
    path = next((tmp_path / ".cw_cache" / "views").glob("*.json"))
    stored = json.loads(path.read_text("utf-8"))
    stored["generated"] = clock_module.time() - 90 * 24 * 60 * 60
    path.write_text(json.dumps(stored), "utf-8")
    restarted = ViewCache()
    try:
        data = _data(restarted.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["fresh"]}))
        assert data["items"] == ["saved"]
        assert data["_view"]["refreshing"]
        _idle(restarted)
        assert _data(restarted.get(tmp_path, "alice", "history", lambda: 1, lambda: {}))["items"] == ["fresh"]
    finally:
        restarted.stop()


def test_disk_snapshots_are_capped_by_count_and_size(tmp_path, cache, monkeypatch):
    from services import view_cache as module
    monkeypatch.setattr(module, "_MAX_FILES", 3)
    for user in ("a", "b", "c", "d", "e"):
        cache.get(tmp_path, user, "history", lambda: 1, lambda user=user: {"items": [user]})
        _idle(cache)
    assert len(list((tmp_path / ".cw_cache" / "views").glob("*.json"))) == 3
    monkeypatch.setattr(module, "_MAX_DISK", 1)
    cache.get(tmp_path, "f", "history", lambda: 1, lambda: {"items": ["f"]})
    _idle(cache)
    assert len(list((tmp_path / ".cw_cache" / "views").glob("*.json"))) == 1


def test_building_is_reported_only_for_real_rebuilds(tmp_path, cache):
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["saved"]})
    _idle(cache)
    _expire_check(cache)
    started, release = threading.Event(), threading.Event()

    def revision():
        started.set()
        assert release.wait(5)
        return 1

    try:
        cache.get(tmp_path, "alice", "history", revision, lambda: {"items": ["unused"]})
        assert started.wait(5)
        check = _data(cache.get(tmp_path, "alice", "history", revision, lambda: {}))
        assert check["_view"]["refreshing"] and not check["_view"]["building"]
    finally:
        release.set()
    _idle(cache)
    _expire_check(cache)
    building, release = threading.Event(), threading.Event()

    def build():
        building.set()
        assert release.wait(5)
        return {"items": ["new"]}

    try:
        cache.get(tmp_path, "alice", "history", lambda: 2, build)
        assert building.wait(5)
        busy = _data(cache.get(tmp_path, "alice", "history", lambda: 2, build))
        assert busy["_view"]["building"]
    finally:
        release.set()
    _idle(cache)
    with cache.lock:
        cache.entries[next(iter(cache.entries))]["checked"] = 1e18
    finished = _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {}))
    assert finished["items"] == ["new"]
    assert not finished["_view"]["building"]


def test_uncached_view_reports_building_only_while_queued(tmp_path, cache, monkeypatch):
    from services import view_cache as module
    first = _data(cache.get(tmp_path, "bob", "history", lambda: 1, lambda: {"items": []}))
    assert first["_view"]["building"]
    _idle(cache)
    monkeypatch.setattr(module, "_MAX_PENDING", 0)
    skipped = _data(cache.get(tmp_path, "carol", "history", lambda: 1, lambda: {"items": []}))
    assert not skipped["_view"]["ready"]
    assert not skipped["_view"]["building"]


def test_watcher_marks_queued_rebuild_as_building(tmp_path, cache, clock):
    revision = [1]
    release = threading.Event()
    cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {"items": [revision[0]]}, reload=lambda: (tmp_path, "alice", lambda: revision[0]), watch=True)
    _idle(cache)
    key, item = _watched(cache)
    cache.get(tmp_path, "blocker", "blocker", lambda: 1, lambda: release.wait(5) and {"items": []})
    try:
        revision[0] = 2
        cache._check_watched(key, item)
        clock[0] += 90
        cache._check_watched(key, item)
        with cache.lock:
            entry = cache.entries[key]
            entry["checked"] = clock[0]
        queued = _data(cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {}))
        assert queued["_view"]["building"]
    finally:
        release.set()
    _idle(cache)
    _idle(cache)


def test_sorting_and_missing_do_not_change_the_saved_default_view(tmp_path, cache, monkeypatch):
    from api import view_cache

    seen = []
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, "alice", lambda: 1, None))

    class Recorder:
        def get(self, base, scope, query, revision, build, **options):
            seen.append((query, options["watch"]))
            return JSONResponse({"ok": True})

    monkeypatch.setattr(view_cache, "CACHE", Recorder())
    app = FastAPI()

    @app.get("/api/profile/history")
    @view_cache.background_view
    def history(request: Request, source: str = "synced", missing: str = "", sort: str = "", page: int = 1):
        return {"ok": True}

    @app.get("/api/profile/ratings")
    @view_cache.background_view
    def ratings(request: Request, page: int = 1, include_keys: bool = False):
        return {"ok": True}

    client = TestClient(app)
    client.get("/api/profile/ratings?background=1")
    client.get("/api/profile/ratings?background=1&include_keys=true")
    assert seen == [(("/api/profile/ratings", {"page": 1}), True)]
    seen.clear()
    for query in ("", "&missing=&sort=", "&sort=title", "&missing=PLEX:default"):
        client.get("/api/profile/history?background=1" + query)
    assert seen[0] == seen[1] == (("/api/profile/history", {"source": "synced", "page": 1}), True)
    assert seen[2] == (("/api/profile/history", {"source": "synced", "page": 1, "sort": "title"}), False)
    assert seen[3] == (("/api/profile/history", {"source": "synced", "page": 1, "missing": "PLEX:default"}), False)


def test_a_quick_unchanged_check_needs_no_follow_up(tmp_path, cache):
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["saved"]})
    _idle(cache)
    _expire_check(cache)
    same = _data(cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["unused"]}))
    assert same["items"] == ["saved"] and not same["_view"]["refreshing"]
    _expire_check(cache)
    changed = _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {"items": ["new"]}))
    assert changed["items"] == ["saved"] and changed["_view"]["refreshing"]
    _idle(cache)
    assert _data(cache.get(tmp_path, "alice", "history", lambda: 2, lambda: {}))["items"] == ["new"]


def test_a_restart_shows_the_newest_build_even_when_data_moved_during_it(tmp_path, cache):
    revision = [1]
    cache.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {"items": ["old"]})
    _idle(cache)
    _expire_check(cache)

    def build():
        revision[0] = 3
        return {"items": ["newer"]}

    revision[0] = 2
    cache.get(tmp_path, "alice", "history", lambda: revision[0], build)
    _idle(cache)
    restarted = ViewCache()
    try:
        data = _data(restarted.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {"items": ["newest"]}))
        assert data["items"] == ["newer"]
        assert data["_view"]["refreshing"]
        _idle(restarted)
        assert _data(restarted.get(tmp_path, "alice", "history", lambda: revision[0], lambda: {}))["items"] == ["newest"]
    finally:
        restarted.stop()


def test_restored_copy_reports_building_while_its_rebuild_waits(tmp_path, cache):
    cache.get(tmp_path, "alice", "history", lambda: 1, lambda: {"items": ["saved"]})
    _idle(cache)
    restarted = ViewCache()
    started, release = threading.Event(), threading.Event()
    try:
        restarted.get(tmp_path, "blocker", "blocker", lambda: 1, lambda: started.set() or release.wait(5) and {"items": []})
        assert started.wait(5)
        queued =_data(restarted.get(tmp_path, "alice", "history", lambda: 2, lambda: {"items": ["fresh"]}))
        assert queued["items"] == ["saved"]
        assert queued["_view"]["refreshing"] and queued["_view"]["building"]
        release.set()
        _idle(restarted)
        done = _data(restarted.get(tmp_path, "alice", "history", lambda: 2, lambda: {}))
        assert done["items"] == ["fresh"]
        assert not done["_view"]["building"]
    finally:
        release.set()
        restarted.stop()


def test_open_pages_rebuild_before_background_and_latest_request_first(tmp_path, cache, clock):
    order = []
    revision = [1]
    cache.get(tmp_path, "alice", "watched", lambda: revision[0], lambda: order.append("watched") or {"items": []}, reload=lambda: (tmp_path, "alice", lambda: revision[0]), watch=True)
    _idle(cache)
    order.clear()
    key, item = _watched(cache)
    started, release = threading.Event(), threading.Event()
    cache.get(tmp_path, "blocker", "blocker", lambda: 1, lambda: started.set() or release.wait(5) and {"items": []})
    try:
        assert started.wait(5)
        revision[0] = 2
        cache._check_watched(key, item)
        clock[0] += 90
        cache._check_watched(key, item)
        cache.get(tmp_path, "alice", "first", lambda: 1, lambda: order.append("first") or {"items": []})
        clock[0] += 1
        cache.get(tmp_path, "alice", "second", lambda: 1, lambda: order.append("second") or {"items": []})
        clock[0] += 1
        cache.get(tmp_path, "alice", "first", lambda: 1, lambda: order.append("first") or {"items": []})
    finally:
        release.set()
    _idle(cache)
    assert order == ["first", "second", "watched"]


def test_known_version_skips_the_cached_body(tmp_path, cache):
    cache.get(tmp_path, "alice", "insights", lambda: 1, lambda: {"ok": True, "items": ["big"]})
    _idle(cache)
    full = _data(cache.get(tmp_path, "alice", "insights", lambda: 1, lambda: {}))
    version = full["_view"]["version"]

    same = _data(cache.get(tmp_path, "alice", "insights", lambda: 1, lambda: {}, known=version))
    assert same["not_modified"] is True and "items" not in same
    assert same["_view"]["ready"] is True and same["_view"]["version"] == version

    other = _data(cache.get(tmp_path, "alice", "insights", lambda: 1, lambda: {}, known="older"))
    assert other["items"] == ["big"] and "not_modified" not in other
    cold = _data(cache.get(tmp_path, "bob", "insights", lambda: 1, lambda: {"items": []}, known=version))
    assert cold["_view"]["ready"] is False and "not_modified" not in cold
    _idle(cache)


def test_changed_view_ignores_known_version(tmp_path, cache):
    cache.get(tmp_path, "alice", "insights", lambda: 1, lambda: {"items": ["old"]})
    _idle(cache)
    version = _data(cache.get(tmp_path, "alice", "insights", lambda: 1, lambda: {}))["_view"]["version"]
    _expire_check(cache)
    cache.get(tmp_path, "alice", "insights", lambda: 2, lambda: {"items": ["new"]}, known=version)
    _idle(cache)
    fresh = _data(cache.get(tmp_path, "alice", "insights", lambda: 2, lambda: {}, known=version))
    assert fresh["items"] == ["new"] and fresh["_view"]["version"] != version


def test_background_route_passes_view_version_outside_the_cache_key(tmp_path, cache, monkeypatch):
    from api import view_cache

    seen = []
    monkeypatch.setattr(view_cache, "_context", lambda request, arguments: (tmp_path, "alice", lambda: 1, None))

    class Recorder:
        def get(self, base, scope, query, revision, build, **options):
            seen.append((query, options["known"]))
            return JSONResponse({"ok": True})

    monkeypatch.setattr(view_cache, "CACHE", Recorder())
    app = FastAPI()
    app.add_api_route("/api/insights", view_cache.background_view(_endpoint), methods=["GET"])
    client = TestClient(app)
    client.get("/api/insights?background=1")
    client.get("/api/insights?background=1&view_version=abc")
    assert seen[0] == (seen[1][0], "") and seen[1][1] == "abc"
