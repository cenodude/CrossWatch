# tests/test_dashboard_widgets_warm.py
# CrossWatch - Dashboard widgets are rebuilt in the background after syncs, scrobbles and stored data changes, with one config per build
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time
from types import SimpleNamespace
from typing import Any

import pytest

from services import activity, dashboard_widgets


@pytest.fixture
def api(monkeypatch, tmp_path):
    import cw_platform.config_base as config_base
    from api import dashboardAPI

    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(dashboard_widgets, "_tracker_feature_items", lambda _kind: {})
    monkeypatch.setattr(dashboardAPI, "_WARM_DELAY_SECONDS", 0.0)
    monkeypatch.setattr(dashboardAPI, "_sync_running", lambda: False)
    builds: list[dict[str, Any]] = []
    real = dashboardAPI.dashboard_widgets_payload

    def counted(*args, **kwargs):
        builds.append(dict(kwargs))
        return real(*args, **kwargs)

    monkeypatch.setattr(dashboardAPI, "dashboard_widgets_payload", counted)
    dashboardAPI.clear_dashboard_payload_cache()
    yield dashboardAPI, builds
    _wait_idle(dashboardAPI)
    dashboardAPI.clear_dashboard_payload_cache()


def _wait_idle(dashboardAPI) -> None:
    deadline = time.monotonic() + 10
    while dashboardAPI._WARM_STATE["running"] and time.monotonic() < deadline:
        time.sleep(0.02)
    assert not dashboardAPI._WARM_STATE["running"]


def _view(dashboardAPI):
    return dashboardAPI.dashboard_widgets(history_limit=8, ratings_limit=12, scrobble_limit=8, include="history", user_profile="")


def test_warm_rebuilds_a_viewed_dashboard_so_the_next_view_is_cached(api) -> None:
    dashboardAPI, builds = api
    _view(dashboardAPI)
    assert len(builds) == 1
    with dashboardAPI._PAYLOAD_CACHE_LOCK:
        dashboardAPI._PAYLOAD_CACHE.clear()

    dashboardAPI.warm_dashboard_widgets()
    _wait_idle(dashboardAPI)

    assert len(builds) == 2
    assert builds[-1]["history_limit"] == 8
    assert builds[-1]["include"] == {"history"}
    _view(dashboardAPI)
    assert len(builds) == 2


def test_warm_does_nothing_before_any_dashboard_view(api) -> None:
    dashboardAPI, builds = api
    dashboardAPI.warm_dashboard_widgets()

    assert dashboardAPI._WARM_STATE["running"] is False
    assert builds == []


def test_warm_skips_while_a_sync_is_running(api, monkeypatch) -> None:
    dashboardAPI, builds = api
    _view(dashboardAPI)
    with dashboardAPI._PAYLOAD_CACHE_LOCK:
        dashboardAPI._PAYLOAD_CACHE.clear()
    monkeypatch.setattr(dashboardAPI, "_sync_running", lambda: True)

    dashboardAPI.warm_dashboard_widgets()
    _wait_idle(dashboardAPI)

    assert len(builds) == 1


def test_warm_does_not_rebuild_an_unchanged_dashboard(api) -> None:
    dashboardAPI, builds = api
    _view(dashboardAPI)

    dashboardAPI.warm_dashboard_widgets()
    _wait_idle(dashboardAPI)

    assert len(builds) == 1


def test_warm_forgets_views_older_than_a_day(api, monkeypatch) -> None:
    dashboardAPI, builds = api
    _view(dashboardAPI)
    with dashboardAPI._WARM_LOCK:
        for key in dashboardAPI._WARM_REQUESTS:
            dashboardAPI._WARM_REQUESTS[key] = time.time() - dashboardAPI._WARM_RETENTION_SECONDS - 1
    with dashboardAPI._PAYLOAD_CACHE_LOCK:
        dashboardAPI._PAYLOAD_CACHE.clear()

    dashboardAPI.warm_dashboard_widgets()
    _wait_idle(dashboardAPI)

    assert len(builds) == 1
    assert not dashboardAPI._WARM_REQUESTS


def test_widgets_build_uses_the_request_config(api, monkeypatch) -> None:
    import cw_platform.config_base as config_base

    dashboardAPI, builds = api
    _view(dashboardAPI)

    assert builds[-1]["config"] is not None
    loads: list[int] = []
    monkeypatch.setattr(config_base, "load_config", lambda: loads.append(1) or {})
    token = dashboard_widgets._BUILD_CONFIG.set({"marker": 1})
    try:
        assert dashboard_widgets._config() == {"marker": 1}
    finally:
        dashboard_widgets._BUILD_CONFIG.reset(token)
    assert loads == []
    assert dashboard_widgets._config() == {}
    assert loads == [1]


def test_art_threads_see_the_build_config(monkeypatch) -> None:
    seen: list[tuple[str, Any]] = []
    lock = threading.Lock()

    def record(row, **_kwargs) -> None:
        with lock:
            seen.append((threading.current_thread().name, dashboard_widgets._config()))

    monkeypatch.setattr(dashboard_widgets, "_metadata_manager", lambda: None)
    monkeypatch.setattr(dashboard_widgets, "_resolve_show_art_ids", lambda row: None)
    monkeypatch.setattr(dashboard_widgets, "_resolve_episode_show_title", lambda row: None)
    monkeypatch.setattr(dashboard_widgets, "_resolve_missing_art", lambda row, **_kwargs: None)
    monkeypatch.setattr(dashboard_widgets, "_ensure_art_urls", record)
    config = {"marker": 2}
    rows = [{"type": "movie", "title": f"Movie {idx}"} for idx in range(4)]
    token = dashboard_widgets._BUILD_CONFIG.set(config)
    try:
        dashboard_widgets._resolve_missing_art_rows(rows, size="w300")
    finally:
        dashboard_widgets._BUILD_CONFIG.reset(token)

    assert len(seen) == 4
    assert all(value is config for _name, value in seen)
    assert any(name != threading.current_thread().name for name, _value in seen)


def test_scrobble_stop_warms_the_dashboard(monkeypatch, tmp_path) -> None:
    from api import dashboardAPI

    calls: list[int] = []
    monkeypatch.setattr(activity, "state_dir", lambda: tmp_path)
    monkeypatch.setattr(dashboardAPI, "warm_dashboard_widgets", lambda: calls.append(1))
    ev = SimpleNamespace(action="stop", media_type="movie", title="Heat", year=1995, ids={"tmdb": 949}, raw={}, progress=95, season=None, number=None, account="")

    activity.record_scrobble_event(ev, source="plex", target="trakt")
    activity.record_scrobble_event(SimpleNamespace(**{**vars(ev), "action": "start"}), source="plex", target="trakt")

    assert calls == [1]


def test_sync_end_warms_the_dashboard(monkeypatch) -> None:
    from api import dashboardAPI, syncAPI

    calls: list[int] = []
    monkeypatch.setattr(dashboardAPI, "warm_dashboard_widgets", lambda: calls.append(1))
    monkeypatch.setattr(syncAPI, "_run_pairs_thread", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(syncAPI, "clear_caches", lambda: None)
    monkeypatch.setattr(syncAPI, "release_memory", lambda: None)

    syncAPI._run_pairs_thread_entry("run-1")

    assert calls == [1]


def test_a_store_change_warms_a_viewed_dashboard_while_listening(api) -> None:
    from cw_platform import change_signal

    dashboardAPI, builds = api
    _view(dashboardAPI)
    with dashboardAPI._PAYLOAD_CACHE_LOCK:
        dashboardAPI._PAYLOAD_CACHE.clear()

    dashboardAPI.start_widgets_warm()
    try:
        change_signal.notify("config")
        _wait_idle(dashboardAPI)
    finally:
        dashboardAPI.stop_widgets_warm()

    assert len(builds) == 2
    assert dashboardAPI._WARM_STATE["listening"] is False


def test_store_changes_are_ignored_when_not_listening_or_during_a_sync(api, monkeypatch) -> None:
    from cw_platform import change_signal

    dashboardAPI, builds = api
    _view(dashboardAPI)
    with dashboardAPI._PAYLOAD_CACHE_LOCK:
        dashboardAPI._PAYLOAD_CACHE.clear()

    change_signal.notify("state")
    dashboardAPI._on_tracker_items_change()
    _wait_idle(dashboardAPI)
    assert len(builds) == 1

    dashboardAPI.start_widgets_warm()
    try:
        monkeypatch.setattr(dashboardAPI, "_sync_running", lambda: True)
        change_signal.notify("state")
        dashboardAPI._on_tracker_items_change()
        assert dashboardAPI._WARM_STATE["running"] is False
    finally:
        dashboardAPI.stop_widgets_warm()
    assert len(builds) == 1
