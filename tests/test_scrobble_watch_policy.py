# tests/test_scrobble_watch_policy.py
# CrossWatch - Tracker watched minimums declared by providers
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import pytest

from providers.scrobble._watched_gate import scrobble_watch_policy


@pytest.mark.parametrize("sink,minimum,recommended,provider_min", [
    ("trakt", 80, 90, 80),
    ("mdblist", 50, 90, None),
    ("flicklist", 90, 90, 90),
    ("movieparadise", 90, 90, 90),
    ("bingebase", 50, 90, None),
    ("simkl", 50, 90, None),
    ("wetrakr", 50, 90, None),
    ("punchplay", 0, 90, None),
    ("floppy", 0, 90, None),
    ("scrob", 0, 90, None),
])
def test_declared_tracker_minimums(sink, minimum, recommended, provider_min):
    assert scrobble_watch_policy(sink) == {"minimum": minimum, "recommended": recommended, "provider_min": provider_min}


@pytest.mark.parametrize("sink", ["anilist", "kitsu", "myanimelist", "crosswatch", "plex", "unknown", ""])
def test_trackers_without_a_minimum_declare_nothing(sink):
    assert scrobble_watch_policy(sink) == {"minimum": 0.0, "recommended": None, "provider_min": None}


def test_route_threshold_below_tracker_minimum_is_raised_on_save(monkeypatch):
    from api import scrobblerManagementAPI as api

    monkeypatch.setattr(api, "_require_source_profile", lambda *a, **k: None)
    monkeypatch.setattr(api, "_require_sink_profile", lambda *a, **k: None)
    low = api._validate_route({}, {"provider": "plex", "sink": "mdblist", "options": {"scrobble": {"watched_at": 40}}})
    high = api._validate_route({}, {"provider": "plex", "sink": "mdblist", "options": {"scrobble": {"watched_at": 95}}})
    free = api._validate_route({}, {"provider": "plex", "sink": "anilist", "options": {"scrobble": {"watched_at": 60}}})

    assert low["options"]["scrobble"]["watched_at"] == 50
    assert high["options"]["scrobble"]["watched_at"] == 95
    assert free["options"]["scrobble"]["watched_at"] == 60


def test_overview_lists_policies_for_route_sinks():
    from api.scrobblerManagementAPI import _watch_policy

    assert _watch_policy("mdblist") == {"minimum": 50, "recommended": 90, "follows": True}
    assert _watch_policy("simkl") == {"minimum": 50, "recommended": 90, "follows": True}
    assert _watch_policy("anilist") == {}
    assert _watch_policy("bingebase") == {"minimum": 50, "recommended": 90, "follows": True, "maximum": 95}


def test_route_threshold_above_tracker_maximum_is_lowered_on_save(monkeypatch):
    from api import scrobblerManagementAPI as api

    monkeypatch.setattr(api, "_require_source_profile", lambda *a, **k: None)
    monkeypatch.setattr(api, "_require_sink_profile", lambda *a, **k: None)
    capped = api._validate_route({}, {"provider": "plex", "sink": "bingebase", "options": {"scrobble": {"watched_at": 98}}})
    free = api._validate_route({}, {"provider": "plex", "sink": "mdblist", "options": {"scrobble": {"watched_at": 98}}})

    assert capped["options"]["scrobble"]["watched_at"] == 95
    assert free["options"]["scrobble"]["watched_at"] == 98
