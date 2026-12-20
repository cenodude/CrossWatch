# tests/test_insights_state_reads.py
# CrossWatch - Insights reads the state once per request
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections import OrderedDict
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import insightAPI, wallAPI
from cw_platform import config_base
from cw_platform.local_db import state as sqlite_state


def test_insights_reads_the_state_once_and_reuses_it(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("CROSSWATCH_DB", str(tmp_path / "crosswatch.sqlite3"))
    monkeypatch.setenv("CONFIG_BASE", str(tmp_path))
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(wallAPI, "CONFIG", tmp_path)
    monkeypatch.setattr(insightAPI, "CONFIG", tmp_path)
    sqlite_state.save_feature_baseline(
        tmp_path,
        provider="PLEX",
        feature="watchlist",
        items={
            "tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}},
            "tmdb:2": {"type": "show", "title": "Two", "ids": {"tmdb": "2"}},
        },
        last_sync_epoch=100,
    )
    monkeypatch.setattr(insightAPI, "_DERIVED_CACHE", OrderedDict())
    loads: list[list[str]] = []
    real = sqlite_state.load_state_features

    def spy(base_path, features, **kwargs):
        loads.append(sorted(features))
        return real(base_path, features, **kwargs)

    monkeypatch.setattr(sqlite_state, "load_state_features", spy)
    stats = SimpleNamespace(data={"samples": [], "events": []})
    cw = SimpleNamespace(STATS=stats, REPORT_DIR=None, CACHE_DIR=None,
                         _load_wall_snapshot=wallAPI._load_wall_snapshot, _append_log=lambda *a, **k: None)
    monkeypatch.setattr(insightAPI, "_env", lambda: (cw, lambda: {}, lambda _cfg: None, lambda *a, **k: None))
    app = FastAPI()
    insightAPI.register_insights(app)
    client = TestClient(app)
    url = "/api/insights?limit_samples=0&history=0&include_events=0"

    first = client.get(url).json()
    assert (first["watchtime"]["movies"], first["watchtime"]["shows"]) == (1, 1)
    assert len(loads) == 1

    second = client.get(url).json()
    assert second["watchtime"] == first["watchtime"]
    assert len(loads) == 1

    sqlite_state.save_feature_baseline(
        tmp_path,
        provider="PLEX",
        feature="watchlist",
        items={"tmdb:1": {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}},
        last_sync_epoch=200,
    )
    third = client.get(url).json()
    assert (third["watchtime"]["movies"], third["watchtime"]["shows"]) == (1, 0)
    assert len(loads) == 2
