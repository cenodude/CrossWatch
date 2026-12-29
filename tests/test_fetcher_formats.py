# tests/test_fetcher_formats.py
# CrossWatch - CrossWatch Fetcher history as other providers receive it
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time

import pytest
import requests

from cw_platform.config_base import load_config
from cw_platform.history_events import history_sync_key, minimal_history_item
from cw_platform.modules_registry import load_sync_ops
from services import fetcher

WATCHED = 1_788_041_460
HEAT = {"tmdb": "949", "imdb": "tt0113277"}
DARK = {"tmdb": "70523", "imdb": "tt5753856", "tvdb": "334824"}
PROVIDERS = {
    "SIMKL": {"client_id": "c", "access_token": "t"},
    "TRAKT": {"client_id": "c", "client_secret": "s", "access_token": "t", "expires_at": 4_102_444_800},
    "MDBLIST": {"api_key": "k"},
    "PUBLICMETADB": {"api_key": "k"},
    "FLICKLIST": {"access_token": "t", "api_key": "k"},
    "PUNCHPLAY": {"access_token": "t", "api_key": "k"},
}


def stored(kind, title, year, ids, season=None, episode=None, name=""):
    return {"kind": kind, "match_state": "certain", "match": json.dumps({"title": title, "year": year, "ids": ids}), "t_title": "Local title", "title": name,
            "m_state": "ok", "m_season": season, "m_episode": episode, "m_title": name, "watched_at": WATCHED}


FOUND = [fetcher.item_of(stored("movie", "Heat", 1995, HEAT)), fetcher.item_of(stored("episode", "Dark", 2017, DARK, 1, 2, "Lies"))]
USUAL = [{"type": "movie", "title": "Heat", "year": 1995, "ids": HEAT, "watched_at": fetcher.iso(WATCHED)},
         {"type": "episode", "title": "Lies", "series_title": "Dark", "year": 2017, "season": 1, "episode": 2, "ids": {}, "show_ids": DARK, "watched_at": fetcher.iso(WATCHED)}]


@pytest.mark.parametrize("events", [False, True])
def test_items_get_the_same_keys_and_fields_as_from_other_providers(events):
    keys = [history_sync_key(item, event_mode=events) for item in FOUND]
    assert keys == [history_sync_key(item, event_mode=events) for item in USUAL] and all(keys)
    shape = lambda items: [minimal_history_item(item, key, event_mode=events) for item, key in zip(items, keys)]
    assert shape(FOUND) == shape(USUAL)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_providers_write_these_items(config_base, monkeypatch, provider):
    calls = []

    def send(self, request, **options):
        body = request.body.decode() if isinstance(request.body, bytes) else request.body or ""
        calls.append((request.method, request.url.split("?")[0], body))
        answer = requests.Response()
        answer.status_code, answer.url, answer.request = 201 if request.method == "POST" else 200, request.url, request
        answer.headers["Content-Type"] = "application/json"
        answer._content = b"[]" if request.method == "GET" else json.dumps(
            {"added": {"movies": 1, "episodes": 1, "shows": 1}, "updated": {"movies": 1, "episodes": 1}, "not_found": {"movies": [], "shows": [], "seasons": [], "episodes": []}}).encode()
        return answer

    monkeypatch.setattr(requests.Session, "send", send)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)

    def written(items):
        calls.clear()
        cfg = load_config()
        cfg[provider.lower()] = {**(cfg.get(provider.lower()) or {}), **PROVIDERS[provider]}
        load_sync_ops(provider).add(cfg, [minimal_history_item(item, history_sync_key(item)) for item in items], feature="history")
        return "".join(body for method, _, body in calls if method != "GET")

    sent = written(FOUND)
    assert all(value in sent for value in ("949", "70523")) and "2026-08-29T" in sent
    assert sent == written(USUAL)
