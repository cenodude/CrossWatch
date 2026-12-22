# tests/test_hub_index_settle.py
# CrossWatch - Hub lists keep showing their last index while a newer one is built
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import pickle
import time
import zlib
from typing import Any

import pytest

from api import profileAPI
from services import profile_history
from services import profile_history_store as pstore
from services.view_cache import ViewCache, index_config_digest


class _AllSetUp(set):
    def __contains__(self, _item: object) -> bool:
        return True


def _rows(title: str) -> dict[str, Any]:
    return {"rows": [{"key": f"tmdb:{title}", "type": "movie", "title": title, "ids": {"tmdb": 1}}], "endpoints": []}


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setitem(pstore._EDITED, "at", 0.0)
    profile_history.clear_history_cache()
    profileAPI.clear_collection_indexes()
    yield
    profile_history.clear_history_cache()
    profileAPI.clear_collection_indexes()


def _build(title: str, calls: list[str]):
    def build() -> dict[str, Any]:
        calls.append(title)
        return _rows(title)
    return build


def test_a_changed_list_keeps_its_last_index_until_the_new_one_is_built() -> None:
    calls: list[str] = []
    group = ("synced", "")
    first = profile_history.cached_history_index(("synced", "", "v1"), _build("One", calls), group=group)
    refreshes: list[int] = []
    served = profile_history.cached_history_index(("synced", "", "v2"), _build("Two", calls), group=group, later=lambda: refreshes.append(1) or True)
    assert served is first and calls == ["One"] and refreshes == [1]
    assert not profile_history.is_current(served, ("synced", "", "v2"))
    assert not profile_history.index_ready(("synced", "", "v2"), group)
    fresh = profile_history.cached_history_index(("synced", "", "v2"), _build("Two", calls), group=group)
    assert calls == ["One", "Two"] and profile_history.is_current(fresh, ("synced", "", "v2"))
    assert profile_history.cached_history_index(("synced", "", "v2"), _build("Two", calls), group=group, later=lambda: True) is fresh


def test_no_refresh_or_an_edit_since_the_last_build_waits_for_fresh_rows() -> None:
    calls: list[str] = []
    group = ("ratings", "")
    profile_history.cached_history_index(("ratings", "", "v1"), _build("One", calls), group=group)
    profile_history.cached_history_index(("ratings", "", "v2"), _build("Two", calls), group=group, later=lambda: False)
    assert calls == ["One", "Two"]
    time.sleep(0.01)
    pstore.edited()
    profile_history.cached_history_index(("ratings", "", "v3"), _build("Three", calls), group=group, later=lambda: True)
    assert calls == ["One", "Two", "Three"]


def test_after_a_restart_the_saved_index_is_shown_while_the_new_one_builds() -> None:
    calls: list[str] = []
    group = ("watchlist", "")
    profile_history.cached_history_index(("watchlist", "", "v1"), _build("One", calls), group=group)
    with profile_history._CACHE_LOCK:
        profile_history._INDEX_CACHE.clear()
        profile_history._INDEX_GROUPS.clear()
    served = profile_history.cached_history_index(("watchlist", "", "v2"), _build("Two", calls), group=group, later=lambda: True)
    assert calls == ["One"]
    assert profile_history.rows_for_keys(served, ["tmdb:One"])[0]["title"] == "One"


def test_a_replaced_index_stays_readable_until_the_next_swap() -> None:
    calls: list[str] = []
    group = ("synced", "")
    profile_history.cached_history_index(("synced", "", "v1"), _build("One", calls), group=group)
    served = profile_history.cached_history_index(("synced", "", "v2"), _build("Two", calls), group=group, later=lambda: True)
    profile_history.cached_history_index(("synced", "", "v2"), _build("Two", calls), group=group)
    assert profile_history.rows_for_keys(served, ["tmdb:One"])[0]["title"] == "One"
    profile_history.cached_history_index(("synced", "", "v3"), _build("Three", calls), group=group)
    assert not served[profile_history._STORE_KEY].path.exists()


def _search_setup(monkeypatch) -> list[tuple[str, str]]:
    once: list[tuple[str, str]] = []
    monkeypatch.setattr(profileAPI, "_warm_once", lambda source, profile_id: once.append((source, profile_id)))
    monkeypatch.setattr(profileAPI, "_history_index_key", lambda _cfg, profile_id, wanted: ((wanted, profile_id, "v2"), "v2", ""))
    monkeypatch.setattr(profileAPI, "_remember_index", lambda *_args: pytest.fail("search must not keep lists warm"))
    return once


def test_search_never_builds_and_uses_the_last_saved_list(monkeypatch) -> None:
    once = _search_setup(monkeypatch)
    profile_history.cached_history_index(("ratings", "p", "v1"), _build("Old", []), group=("ratings", "p"))
    found = profileAPI._search_history_index({}, "p", "ratings")
    assert found is not None and profile_history.rows_for_keys(found, ["tmdb:Old"])[0]["title"] == "Old"
    assert once == [("ratings", "p")]
    assert profileAPI._search_history_index({}, "p", "watchlist") is None
    assert once == [("ratings", "p"), ("watchlist", "p")]
    current = profile_history.cached_history_index(("ratings", "p", "v2"), _build("New", []), group=("ratings", "p"))
    assert profileAPI._search_history_index({}, "p", "ratings") is current and len(once) == 2


def test_one_time_builds_run_once_and_stay_out_of_the_kept_lists(monkeypatch) -> None:
    from collections import OrderedDict

    built: list[tuple[str, str]] = []
    monkeypatch.setattr(profileAPI, "_INDEX_WARM_REQUESTS", OrderedDict())
    monkeypatch.setattr(profileAPI, "_INDEX_WARM_ONCE", set())
    monkeypatch.setattr(profileAPI, "_index_sync_running", lambda: False)
    monkeypatch.setattr(profileAPI, "load_config", lambda: {})
    monkeypatch.setattr(profileAPI, "warm_profile_indexes", lambda: None)
    monkeypatch.setattr(profileAPI, "_profile_history_index",
                        lambda _cfg, profile_id, source, **_kw: built.append((source, profile_id)) or ({}, ""))
    monkeypatch.setattr(profile_history, "prepare_title_lookup", lambda _index: None)
    monkeypatch.setitem(profileAPI._INDEX_WARM_STATE, "enabled", True)
    profileAPI._warm_once("ratings", "p")
    assert profileAPI._warm_index_pass() is True
    assert built == [("ratings", "p")] and not profileAPI._INDEX_WARM_ONCE and not profileAPI._INDEX_WARM_REQUESTS
    assert profileAPI._warm_index_pass() is True and built == [("ratings", "p")]


def _collection_state(title: str) -> dict[str, Any]:
    return {"providers": {"PLEX": {"collection": {"baseline": {"items": {"tmdb:1": {"type": "movie", "title": title, "ids": {"tmdb": "1"}}}}}}}}


def test_the_size_limit_never_removes_a_list_in_use(monkeypatch) -> None:
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: _AllSetUp())
    collection = profileAPI._collection_index(_collection_state("One"), {}, "", ("c", 1))
    first = profile_history.cached_history_index(("synced", "", "v1"), _build("One", []), group=("synced", ""))
    with profile_history._CACHE_LOCK:
        profile_history._INDEX_CACHE.clear()
        profile_history._INDEX_GROUPS.clear()
    previous = profile_history.previous_index(("synced", ""))
    monkeypatch.setattr(pstore, "BYTES_MAX", 1)
    ratings = profile_history.cached_history_index(("ratings", "", "v1"), _build("Rated", []), group=("ratings", ""))
    assert collection.available() and previous is not None and profile_history._usable(previous)
    assert profile_history._usable(ratings) and first[profile_history._STORE_KEY].path.exists()


def test_the_size_limit_removes_spare_lists_before_unused_ones(monkeypatch) -> None:
    group = ("synced", "")
    unused = profile_history.cached_history_index(("watchlist", "", "v1"), _build("Kept", []), group=("watchlist", ""))
    with profile_history._CACHE_LOCK:
        profile_history._INDEX_CACHE.clear()
        profile_history._INDEX_GROUPS.clear()
    time.sleep(0.01)
    first = profile_history.cached_history_index(("synced", "", "v1"), _build("One", []), group=group)
    current = profile_history.cached_history_index(("synced", "", "v2"), _build("Two", []), group=group)
    spare = first[profile_history._STORE_KEY].path
    assert spare in pstore._SPARES and spare.exists()
    paths = [unused[profile_history._STORE_KEY].path, current[profile_history._STORE_KEY].path]
    monkeypatch.setattr(pstore, "BYTES_MAX", sum(path.stat().st_size for path in paths))
    pstore.prune([])
    assert not spare.exists() and all(path.exists() for path in paths)


def test_clearing_hub_lists_keeps_the_collection_index(monkeypatch) -> None:
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: _AllSetUp())
    collection = profileAPI._collection_index(_collection_state("One"), {}, "", ("c", 1))
    history = profile_history.cached_history_index(("synced", "", "v1"), _build("One", []), group=("synced", ""))
    profile_history.clear_history_cache()
    assert collection.available() and not history[profile_history._STORE_KEY].path.exists()


def test_rows_saved_before_this_release_still_read() -> None:
    row = {"key": "tmdb:1", "title": "Old"}
    assert pstore.unpack(zlib.compress(pickle.dumps(row, protocol=pickle.HIGHEST_PROTOCOL), 1)) == row
    assert pstore.unpack(pstore.pack(row)) == row
    assert pstore.pack(row)[:1] == b"\x80"


def test_collection_keeps_its_last_index_until_the_new_one_is_built(monkeypatch) -> None:
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: _AllSetUp())
    monkeypatch.setitem(profileAPI._INDEX_WARM_STATE, "enabled", True)
    refreshes: list[tuple[str, str]] = []
    monkeypatch.setattr(profileAPI, "_remember_index", lambda source, profile_id: refreshes.append((source, profile_id)))
    monkeypatch.setattr(profileAPI, "warm_profile_indexes", lambda: None)

    def state(title: str) -> dict[str, Any]:
        return {"providers": {"PLEX": {"collection": {"baseline": {"items": {"tmdb:1": {"type": "movie", "title": title, "ids": {"tmdb": "1"}}}}}}}}

    first = profileAPI._collection_index(state("One"), {}, "", ("c", 1))
    served = profileAPI._collection_index(lambda: pytest.fail("must not build while settling"), {}, "", ("c", 2), settle=True)
    assert served is first and refreshes == [("collection", "")]
    fresh = profileAPI._collection_index(state("Two"), {}, "", ("c", 2))
    assert fresh.get("movie:1")[0]["title"] == "Two"
    assert served.get("movie:1")[0]["title"] == "One"
    time.sleep(0.01)
    pstore.edited()
    built = profileAPI._collection_index(state("Three"), {}, "", ("c", 3), settle=True)
    assert built.get("movie:1")[0]["title"] == "Three"
    assert not first.store.path.exists() and fresh.available()


def test_index_config_ignores_settings_that_never_change_hub_titles() -> None:
    base = {"trakt": {"access_token": "a", "expires_at": 1}, "ui": {"theme": "dark"}, "scheduling": {"enabled": False},
            "user_profiles": {"family": {"name": "Family", "instances": {"PLEX": ["default"]}}}}
    same = {**base, "trakt": {"access_token": "b", "expires_at": 2}, "ui": {"theme": "light"}, "runtime": {"debug": True},
            "user_profiles": {"family": {"name": "Kids", "instances": {"PLEX": ["default"]}}}}
    assert index_config_digest(same) == index_config_digest(base)
    assert index_config_digest({**base, "pairs": [{"id": "x"}]}) != index_config_digest(base)
    assert index_config_digest({**base, "trakt": {}}) != index_config_digest(base)


def test_index_config_follows_the_accounts_a_profile_uses() -> None:
    from cw_platform import provider_instances

    cfg: dict[str, Any] = {"plex": {"instances": {"a": {}, "b": {}}}, "user_profiles": {}}
    provider_instances.ensure_provider_instance_uids(cfg)
    first, second = (provider_instances.provider_instance_uid_for(cfg, "PLEX", name) for name in ("a", "b"))
    one = {**cfg, "user_profiles": {"family": {"label": "Family", "instance_uids": [first]}}}
    renamed = {**cfg, "user_profiles": {"family": {"label": "Kids", "instance_uids": [first]}}}
    moved = {**cfg, "user_profiles": {"family": {"label": "Family", "instance_uids": [second]}}}
    assert index_config_digest(renamed) == index_config_digest(one)
    assert index_config_digest(moved) != index_config_digest(one)


def test_a_page_built_from_an_older_index_keeps_polling_without_a_spinner(tmp_path) -> None:
    cache = ViewCache()
    settling = [True]
    built = []
    checks = []

    def build() -> dict[str, Any]:
        built.append(1)
        return {"ok": True, "items": [len(built)]}

    def revision() -> Any:
        checks.append(1)
        return ("v", settling[0])

    def view() -> dict[str, Any]:
        response = cache.get(tmp_path, "scope", ("/api/profile/history", {}), revision, build, settling=lambda raw: raw[1])
        return json.loads(response.body)["_view"]

    try:
        view()
        for _ in range(100):
            if built and not cache.pending:
                break
            time.sleep(0.02)
        polled = len(checks)
        metas = [view() for _ in range(5)]
        assert all(meta["refreshing"] is True and meta["building"] is False for meta in metas)
        assert len(checks) == polled
        settling[0] = False
        with cache.lock:
            cache.entries[next(iter(cache.entries))]["checked"] = 0.0
        view()
        for _ in range(100):
            if len(built) > 1 and not cache.pending:
                break
            time.sleep(0.02)
        assert len(built) == 2
        assert view()["refreshing"] is False
    finally:
        cache.stop()


def test_hub_views_read_settling_from_the_revision_they_already_computed() -> None:
    from api import view_cache as api_view_cache

    assert api_view_cache._settling(("config", ("format", "version", True), "1.0")) is True
    assert api_view_cache._settling(("config", ("format", "version", False), "1.0")) is False
    assert api_view_cache._settling(("config", "", "1.0")) is False


def test_finished_hub_actions_require_fresh_lists(monkeypatch) -> None:
    from services import action_jobs

    monkeypatch.setitem(pstore._EDITED, "at", 0.0)
    action_jobs._work("job-settle", lambda body: (200, {"ok": True}), {}, True)
    assert pstore._EDITED["at"] > 0


def test_an_edit_during_a_build_makes_that_build_too_old_to_show_later() -> None:
    calls: list[str] = []
    group = ("synced", "edit")

    def build_with_edit() -> dict[str, Any]:
        time.sleep(0.01)
        pstore.edited()
        return _rows("One")

    profile_history.cached_history_index(("synced", "edit", "v1"), build_with_edit, group=group)
    profile_history.cached_history_index(("synced", "edit", "v2"), _build("Two", calls), group=group, later=lambda: True)
    assert calls == ["Two"]


def test_a_saved_list_opens_while_another_list_is_building() -> None:
    profile_history.cached_history_index(("ratings", "", "v1"), _build("One", []), group=("ratings", ""))
    with profile_history._CACHE_LOCK:
        profile_history._INDEX_CACHE.clear()
        profile_history._INDEX_GROUPS.clear()
    with profile_history._BUILD_LOCK:
        opened = profile_history.cached_history_index(("ratings", "", "v1"), lambda: pytest.fail("must open the saved file"), group=("ratings", ""))
    assert profile_history.rows_for_keys(opened, ["tmdb:One"])[0]["title"] == "One"
