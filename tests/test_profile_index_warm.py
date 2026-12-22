# tests/test_profile_index_warm.py
# CrossWatch - History indexes behind the media card are rebuilt in the background after stored data changes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import gc
import json
import time
from typing import Any

import pytest

from api import profileAPI
from cw_platform import change_signal
from services import profile_history


def _wait_idle() -> None:
    deadline = time.monotonic() + 10
    while profileAPI._INDEX_WARM_STATE["running"] and time.monotonic() < deadline:
        time.sleep(0.02)
    assert not profileAPI._INDEX_WARM_STATE["running"]


def _reset() -> None:
    with profileAPI._INDEX_WARM_LOCK:
        profileAPI._INDEX_WARM_REQUESTS.clear()
        profileAPI._INDEX_WARM_SAVED.clear()


@pytest.fixture
def warm(monkeypatch, tmp_path):
    calls: list[tuple[str, str, bool]] = []

    def index(_cfg: Any, profile_id: str, source: str, *, remember: bool = True, settle: bool = True) -> tuple[dict[str, Any], str]:
        assert settle is False
        calls.append((source, profile_id, remember))
        return {"rows": []}, "v1"

    def collection(_cfg: Any, profile_id: str, _key: tuple, *, settle: bool = True) -> dict[str, Any]:
        assert settle is False
        calls.append(("collection", profile_id, False))
        return {}

    monkeypatch.setattr(profileAPI, "_INDEX_WARM_DELAY_SECONDS", 0.0)
    monkeypatch.setattr(profileAPI, "_index_sync_running", lambda: False)
    monkeypatch.setattr(profileAPI, "_index_warm_path", lambda: tmp_path / "profile_index_warm.json")
    monkeypatch.setattr(profileAPI, "_profile_history_index", index)
    monkeypatch.setattr(profileAPI, "_collection_lookup", collection)
    monkeypatch.setattr(profileAPI, "collection_cache_fingerprint", lambda: ("fp",))
    monkeypatch.setattr(profileAPI, "load_config", lambda: {})
    monkeypatch.setitem(profileAPI._INDEX_WARM_STATE, "enabled", True)
    _reset()
    yield calls, tmp_path / "profile_index_warm.json"
    _wait_idle()
    _reset()


def test_a_store_change_rebuilds_the_indexes_used_recently(warm) -> None:
    calls, _path = warm
    profileAPI._remember_index("synced", "")
    profileAPI._remember_index("collection", "ann")

    profileAPI._on_store_change("state")
    _wait_idle()

    assert calls == [("collection", "ann", False), ("synced", "", False)]


def test_nothing_is_rebuilt_while_a_sync_runs(warm, monkeypatch) -> None:
    calls, _path = warm
    profileAPI._remember_index("synced", "")
    monkeypatch.setattr(profileAPI, "_index_sync_running", lambda: True)

    profileAPI._on_store_change("state")
    profileAPI.warm_profile_indexes()
    _wait_idle()

    assert calls == []


def test_nothing_is_rebuilt_when_disabled_or_unused(warm, monkeypatch) -> None:
    calls, _path = warm
    profileAPI._on_store_change("config")
    _wait_idle()
    assert calls == []

    profileAPI._remember_index("synced", "")
    monkeypatch.setitem(profileAPI._INDEX_WARM_STATE, "enabled", False)
    profileAPI._on_store_change("config")
    profileAPI.warm_profile_indexes()
    _wait_idle()
    assert calls == []


def test_changes_during_a_pass_run_one_more_pass(warm, monkeypatch) -> None:
    calls, _path = warm
    profileAPI._remember_index("synced", "")
    real_pass = profileAPI._warm_index_pass
    passes: list[int] = []

    def counted() -> bool:
        passes.append(1)
        if len(passes) == 1:
            profileAPI._on_store_change("tracker")
        return real_pass()

    monkeypatch.setattr(profileAPI, "_warm_index_pass", counted)
    profileAPI._on_store_change("state")
    _wait_idle()

    assert len(passes) == 2
    assert calls == [("synced", "", False), ("synced", "", False)]


def test_used_indexes_are_kept_across_a_restart(warm) -> None:
    _calls, path = warm
    profileAPI._remember_index("synced", "")
    profileAPI._remember_index("ratings", "ann")
    saved = json.loads(path.read_text("utf-8"))
    assert [row[:2] for row in saved] == [["synced", ""], ["ratings", "ann"]]

    stale = time.time() - profileAPI._INDEX_WARM_RETENTION_SECONDS - 5
    path.write_text(json.dumps(saved + [["watchlist", "bob", stale], ["bogus", "x", time.time()], ["synced", 7, time.time()], "junk"]), "utf-8")
    _reset()
    profileAPI._load_index_warm()

    assert list(profileAPI._INDEX_WARM_REQUESTS) == [("synced", ""), ("ratings", "ann")]


def test_remembering_writes_nothing_while_disabled(warm, monkeypatch) -> None:
    _calls, path = warm
    monkeypatch.setitem(profileAPI._INDEX_WARM_STATE, "enabled", False)
    profileAPI._remember_index("synced", "")
    assert not path.exists()
    assert ("synced", "") in profileAPI._INDEX_WARM_REQUESTS


def test_remembering_saves_at_most_once_an_hour_per_index(warm, monkeypatch) -> None:
    _calls, path = warm
    profileAPI._remember_index("synced", "")
    first = path.read_bytes()
    profileAPI._remember_index("synced", "")
    assert path.read_bytes() == first
    profileAPI._INDEX_WARM_SAVED[("synced", "")] -= profileAPI._INDEX_WARM_SAVE_SECONDS
    profileAPI._remember_index("synced", "")
    assert path.read_bytes() != first


def test_startup_loads_saved_indexes_and_warms_them(warm, monkeypatch) -> None:
    calls, path = warm
    path.write_text(json.dumps([["scrobble", "", time.time()]]), "utf-8")
    monkeypatch.setattr(profileAPI, "_INDEX_WARM_STARTUP_DELAY_SECONDS", 0.0)
    try:
        profileAPI.start_index_warm()
        deadline = time.monotonic() + 10
        while not calls and time.monotonic() < deadline:
            time.sleep(0.02)
        _wait_idle()
        assert calls == [("scrobble", "", False)]
        assert profile_history._GC_PAUSE["allowed"] is profileAPI._gc_pause_allowed
    finally:
        profileAPI.stop_index_warm()
    assert profileAPI._INDEX_WARM_STATE["enabled"] is False
    assert profile_history._GC_PAUSE["allowed"] is None


def test_store_writes_and_config_saves_notify_listeners(monkeypatch, tmp_path) -> None:
    from cw_platform import config_base
    from cw_platform.local_db import state

    seen: list[str] = []
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "_get_cipher", lambda *, create: None)
    change_signal.subscribe(seen.append)
    try:
        state._invalidate()
        cfg = config_base.load_config()
        cfg.setdefault("ui", {})["probe"] = "one"
        config_base.save_config(cfg)
        config_base.save_config(config_base.load_config())
    finally:
        change_signal.unsubscribe(seen.append)
    assert seen.count("state") == 1
    assert seen.count("config") == 1


def test_a_failing_listener_does_not_stop_the_others() -> None:
    seen: list[str] = []

    def broken(_kind: str) -> None:
        raise RuntimeError("boom")

    change_signal.subscribe(broken)
    change_signal.subscribe(seen.append)
    try:
        change_signal.notify("state")
    finally:
        change_signal.unsubscribe(broken)
        change_signal.unsubscribe(seen.append)
    assert seen == ["state"]


def test_a_newer_index_version_replaces_the_old_one() -> None:
    profile_history.clear_history_cache()
    try:
        old = profile_history.cached_history_index(("synced", "", "v1"), lambda: {"v": 1}, group=("synced", ""))
        other = profile_history.cached_history_index(("synced", "ann", "v1"), lambda: {"v": 1}, group=("synced", "ann"))
        new = profile_history.cached_history_index(("synced", "", "v2"), lambda: {"v": 2}, group=("synced", ""))
        with profile_history._CACHE_LOCK:
            kept = dict(profile_history._INDEX_CACHE)
    finally:
        profile_history.clear_history_cache()
    assert old is not new
    assert ("synced", "", "v1") not in kept
    assert kept[("synced", "", "v2")] is new
    assert kept[("synced", "ann", "v1")] is other



def test_a_build_requested_earlier_never_evicts_a_newer_stored_version() -> None:
    import threading

    profile_history.clear_history_cache()
    group = ("synced", "")
    newer = {"v": 2}
    done: list[dict[str, Any]] = []
    profile_history._BUILD_LOCK.acquire()
    try:
        worker = threading.Thread(target=lambda: done.append(
            profile_history.cached_history_index(("synced", "", "v1"), lambda: {"v": 1}, group=group)))
        worker.start()
        time.sleep(0.2)
        with profile_history._CACHE_LOCK:
            profile_history._INDEX_STORES["seq"] += 1
            profile_history._INDEX_GROUPS[("synced", "", "v2")] = (group, profile_history._INDEX_STORES["seq"])
            profile_history._INDEX_CACHE[("synced", "", "v2")] = newer
    finally:
        profile_history._BUILD_LOCK.release()
    worker.join(10)
    try:
        assert done == [{"v": 1}]
        with profile_history._CACHE_LOCK:
            assert profile_history._INDEX_CACHE[("synced", "", "v2")] is newer
            assert ("synced", "", "v1") in profile_history._INDEX_CACHE
        profile_history.cached_history_index(("synced", "", "v3"), lambda: {"v": 3}, group=group)
        with profile_history._CACHE_LOCK:
            assert list(profile_history._INDEX_CACHE) == [("synced", "", "v3")]
    finally:
        profile_history.clear_history_cache()

def test_garbage_collection_is_paused_only_during_a_build() -> None:
    profile_history.clear_history_cache()
    during: list[bool] = []

    def builder() -> dict[str, Any]:
        during.append(gc.isenabled())
        return {}

    def broken() -> dict[str, Any]:
        raise RuntimeError("boom")

    assert gc.isenabled()
    try:
        profile_history.cached_history_index(("synced", "", "gc"), builder)
        profile_history.cached_history_index(None, builder)
        with pytest.raises(RuntimeError):
            profile_history.cached_history_index(("synced", "", "gc-broken"), broken)
        assert gc.isenabled()
        gc.disable()
        profile_history.cached_history_index(None, builder)
        assert not gc.isenabled()
    finally:
        gc.enable()
        profile_history.clear_history_cache()
    assert during == [False, False, False]


def test_merge_reuses_row_aliases_without_changing_matches() -> None:
    from services import dashboard_widgets as dw

    def row(key: str, provider: str, epoch: int, ids: dict[str, Any], title: str = "Heat") -> dict[str, Any]:
        return {"id": key, "key": key, "type": "movie", "title": title, "year": 1995, "sort_epoch": epoch,
                "watched_at": epoch, "ids": ids, "sources": [{"provider": provider, "instance": "default"}]}

    alias_map = {"PLEX:default|imdb:tt0113277": "tmdb:949", "tmdb:949": "tmdb:949"}
    rows = dw._merge_history_rows(
        [row("tmdb:949", "TRAKT", 1700000000, {"tmdb": "949"})],
        [row("imdb:tt0113277", "PLEX", 1700000100, {"imdb": "tt0113277"}), row("tmdb:1", "SIMKL", 1600000000, {"tmdb": "1"}, "Other")],
        alias_map=alias_map,
    )
    assert len(rows) == 2
    merged = next(item for item in rows if item["title"] == "Heat")
    assert {source["provider"] for source in merged["sources"]} == {"TRAKT", "PLEX"}
    assert merged["ids"] == {"imdb": "tt0113277", "tmdb": "949"}


def test_deleting_a_profile_forgets_its_indexes(warm) -> None:
    _calls, path = warm
    profileAPI._remember_index("synced", "")
    profileAPI._remember_index("synced", "bob")
    profileAPI._remember_index("collection", "bob")
    profile_history.clear_history_cache()
    profile_history.cached_history_index(("synced", "bob", "v1"), lambda: {"v": 1}, group=("synced", "bob"))
    kept = profile_history.cached_history_index(("synced", "", "v1"), lambda: {"v": 1}, group=("synced", ""))
    profileAPI.clear_collection_indexes()
    state = {"providers": {"PLEX": {"collection": {"baseline": {"items": {"tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}}}}}}}
    bob = profileAPI._collection_index(state, {}, "bob", ("fp",))
    own = profileAPI._collection_index(state, {}, "", ("fp",))
    try:
        profileAPI.forget_profile_indexes("bob")
        profileAPI.forget_profile_indexes("")

        assert list(profileAPI._INDEX_WARM_REQUESTS) == [("synced", "")]
        assert [row[:2] for row in json.loads(path.read_text("utf-8"))] == [["synced", ""]]
        with profile_history._CACHE_LOCK:
            assert list(profile_history._INDEX_CACHE) == [("synced", "", "v1")]
            assert profile_history._INDEX_CACHE[("synced", "", "v1")] is kept
        assert ("bob", "fp") not in profileAPI._COLLECTION_INDEXES
        assert not bob.available()
        assert profileAPI._COLLECTION_INDEXES[("", "fp")] is own
        assert own.available()
    finally:
        profile_history.clear_history_cache()
        profileAPI.clear_collection_indexes()


def test_profile_delete_endpoint_forgets_the_profile(monkeypatch) -> None:
    import api.providerInstancesAPI as provider_api
    from tests.test_app_auth_api import _request

    profile = "abc-123"
    store: dict[str, Any] = {"user_profiles": {profile: {"label": "Bob", "instances": {}}}}
    forgotten: list[str] = []

    def update(mutator):
        result = mutator(store)
        return store, result

    monkeypatch.setattr(provider_api, "load_config", lambda: store)
    monkeypatch.setattr(provider_api, "update_config", update)
    monkeypatch.setattr(profileAPI, "forget_profile_indexes", forgotten.append)

    response = provider_api.api_user_profiles_delete("ABC-123", request=_request("/api/user-profiles"))
    again = provider_api.api_user_profiles_delete("ABC-123", request=_request("/api/user-profiles"))

    assert response["deleted"] is True
    assert again["deleted"] is False
    assert forgotten == [profile]


def test_garbage_collection_keeps_running_during_a_sync(monkeypatch) -> None:
    during: list[bool] = []
    running = {"sync": True}
    monkeypatch.setattr(profileAPI, "_index_sync_running", lambda: running["sync"])
    profile_history.set_gc_pause_guard(profileAPI._gc_pause_allowed)
    try:
        profile_history.cached_history_index(None, lambda: during.append(gc.isenabled()) or {})
        running["sync"] = False
        profile_history.cached_history_index(None, lambda: during.append(gc.isenabled()) or {})
        profile_history.set_gc_pause_guard(lambda: 1 / 0)
        profile_history.cached_history_index(None, lambda: during.append(gc.isenabled()) or {})
    finally:
        profile_history.set_gc_pause_guard(None)
        gc.enable()
    assert during == [True, False, True]
    assert gc.isenabled()
