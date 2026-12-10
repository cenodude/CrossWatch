# tests/test_analyzer_pair_activity.py
# CrossWatch - Analyzer pair activity reads the last run without loading pair state
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, cast

from cw_platform.local_db import state as database
from cw_platform.pair_scope import pair_feature_scope
from services import analyzer


def _cfg() -> dict[str, Any]:
    features = {feature: {} for feature in analyzer._ANALYZER_FEATURES}
    return {"pairs": [
        {"id": "p1", "source": "PLEX", "target": "TRAKT", "features": features},
        {"id": "p2", "source": "PLEX", "target": "SIMKL", "features": features},
        {"id": "p3", "source": "PLEX", "target": "MDBLIST", "features": features, "enabled": False},
        {"id": "p4", "source": "PLEX", "target": "TMDB", "features": features},
    ]}


def _seed(base, cfg, pair_id: str, feature: str) -> None:
    index, pair = next((i, p) for i, p in enumerate(cfg["pairs"], 1) if p["id"] == pair_id)
    item = {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}
    database.save_pair_blocks(base, pair_feature_scope(cfg, pair, feature, index),
                              {("PLEX", "default", feature): {"baseline": {"items": {"tmdb:1": item}}}})


def _old(pid: str) -> int:
    handles = analyzer._load_state_handles(pid, analyzer._ANALYZER_FEATURES)
    return max((int((h["state"].get("last_sync_epoch") or 0) * 1_000_000_000) for h in handles), default=0)


def test_pair_activity_matches_full_state_load(config_base, monkeypatch) -> None:
    cfg = _cfg()
    monkeypatch.setattr(analyzer, "CONFIG_DIR", config_base)
    monkeypatch.setattr(analyzer, "_cfg", lambda: cfg)
    _seed(config_base, cfg, "p1", "history")
    _seed(config_base, cfg, "p1", "watchlist")
    _seed(config_base, cfg, "p2", "ratings")
    _seed(config_base, cfg, "p3", "history")

    pairs = {row["id"]: row["last_run_ns"] for row in analyzer.api_pair_activity(cast(Any, None))["pairs"]}

    assert pairs == {pid: _old(pid) for pid in ("p1", "p2", "p3", "p4")}
    assert pairs["p1"] > 0 and pairs["p2"] > 0
    assert pairs["p3"] == 0 and pairs["p4"] == 0


def test_pair_state_updated_at_uses_newest_feature_row(config_base) -> None:
    item = {"type": "movie", "title": "One", "ids": {"tmdb": "1"}}
    database.save_pair_blocks(config_base, "scope", {("PLEX", "default", "history"): {"baseline": {"items": {"tmdb:1": item}}}})
    database.save_pair_blocks(config_base, "scope", {("TRAKT", "default", "history"): {"baseline": {"items": {"tmdb:1": item}}}})

    newest = database.pair_state_updated_at(config_base, "scope", ("history",))
    loaded = database.load_pair_state(config_base, "scope", {"history"})["last_sync_epoch"]

    conn = database.get_conn(config_base)
    assert conn is not None
    assert newest == max(int(r["updated_at"]) for r in conn.execute(
        "SELECT updated_at FROM pair_feature_state WHERE pair_scope='scope'").fetchall())
    assert int(newest / 1_000_000_000 * 1_000_000_000) == int(loaded * 1_000_000_000)
    assert database.pair_state_updated_at(config_base, "scope", ("ratings",)) == 0
    assert database.pair_state_updated_at(config_base, "other", ("history",)) == 0
    assert database.pair_state_updated_at(config_base, "scope", ()) == 0
