# tests/test_tracker_quick_add_changes.py
# CrossWatch - Quick add and account removals keep the Tracker change log and undo
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import threading
from typing import Any

import pytest

from api import manualAPI
from cw_platform import tracker_store
from cw_platform.modules_registry import load_sync_ops
from cw_platform.tracker_store import TrackerStore, record_changes

MOVIE = {"type": "movie", "tmdb": 238, "title": "The Godfather", "year": 1972}
SHOW = {"type": "show", "tmdb": 655, "title": "Star Trek", "year": 1987}
CW = {"provider": "CROSSWATCH", "instance": "default"}
OTHER = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": "2020-01-01T12:00:00Z"}


@pytest.fixture()
def setup(tmp_path, monkeypatch):
    root = tmp_path / "tracker"
    cfg = {"crosswatch": {"enabled": True, "root_dir": str(root)}}
    monkeypatch.delenv("CW_CROSSWATCH_PAIR_SCOPED", raising=False)
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda: cfg)
    target = {**CW, "label": "CrossWatch", "display": "CrossWatch", "history_enabled": True, "ratings_enabled": True, "watchlist_enabled": True, "collection_enabled": True,
              "ratings_types": {"show": True, "season": True, "episode": True}}
    monkeypatch.setattr(manualAPI, "_manual_history_targets", lambda *_args, **_kwargs: [target])
    monkeypatch.setattr(manualAPI, "request_user", lambda _request: None)
    monkeypatch.setattr(manualAPI, "build_provider_config_view", lambda *_args: cfg)
    monkeypatch.setattr(manualAPI, "_manual_external_ids", lambda _type, tmdb: {"tmdb": int(tmdb)})
    monkeypatch.setattr(manualAPI, "_title_targets", lambda _cfg, rows, _request, **_kwargs: rows)
    monkeypatch.setattr(manualAPI, "_remember_sent", lambda *_args, **_kwargs: None)
    return cfg, TrackerStore(root)


def quick_add(item: dict[str, Any], **extra: Any) -> dict[str, Any]:
    response = manualAPI.api_manual_watched(payload={"item": item, "providers": [CW], "date_mode": "custom", "watched_on": "2024-05-06", **extra})
    return json.loads(bytes(response.body))["results"][0]


def test_every_feature_is_logged_once_and_can_be_undone(setup) -> None:
    _cfg, store = setup
    result = quick_add(MOVIE, actions={"history": True, "rating": True, "watchlist": True, "collection": True}, rating=8)
    assert result["ok"] is True, result
    assert len(result["changes"]) == 4
    total, batches = store.change_log()
    assert total == 4
    assert {(row.feature, row.action, row.count) for row in batches} == {(feature, "add", 1) for feature in ("history", "ratings", "watchlist", "collection")}
    for batch in reversed(result["changes"]):
        store.undo(batch)
    assert all(store.read_current(feature)["items"] == {} for feature in ("history", "ratings", "watchlist", "collection"))


def test_a_rewatch_and_a_first_watch_share_one_undo(setup, monkeypatch) -> None:
    _cfg, store = setup
    episodes = [{"season": 1, "episode": 1}, {"season": 1, "episode": 2, "date_mode": "none"}]
    quick_add(SHOW, actions={"history": True}, episodes=episodes[:1])
    before = store.read_current("history")["items"]
    result = quick_add(SHOW, actions={"history": True}, watched_on="2024-06-01", episodes=episodes,
                       rewatch=[{"target": "CROSSWATCH:default", "episodes": [{"season": 1, "episode": 1}]}])
    assert len(result["changes"]) == 1
    assert len(store.read_current("history")["items"]) == 3
    _total, rows = store.change_log()
    assert rows[0].count == 2
    store.undo(result["changes"][0])
    plays = [(row["season"], row["episode"], row.get("watched_at")) for row in store.read_current("history")["items"].values()]
    assert plays == [(row["season"], row["episode"], row.get("watched_at")) for row in before.values()]


def test_a_changed_rating_is_restored_by_undo(setup) -> None:
    _cfg, store = setup
    quick_add(MOVIE, actions={"history": False, "rating": True}, rating=6)
    result = quick_add(MOVIE, actions={"history": False, "rating": True}, rating=9)
    assert [row["rating"] for row in store.read_current("ratings")["items"].values()] == [9]
    store.undo(result["changes"][0])
    assert [row["rating"] for row in store.read_current("ratings")["items"].values()] == [6]


def test_nothing_new_leaves_no_change(setup) -> None:
    _cfg, store = setup
    quick_add(MOVIE, actions={"history": False, "watchlist": True})
    result = quick_add(MOVIE, actions={"history": False, "watchlist": True})
    assert "changes" not in result
    assert store.change_count() == 1


def test_syncs_stay_out_of_the_change_log(setup) -> None:
    cfg, store = setup
    ops: Any = load_sync_ops("CROSSWATCH")
    ops.add(cfg, [OTHER], feature="history")
    assert store.change_count() == 0


def test_removals_made_from_crosswatch_are_logged_and_can_be_undone(setup) -> None:
    cfg, store = setup
    ops: Any = load_sync_ops("CROSSWATCH")
    ops.add(cfg, [OTHER], feature="history")
    with record_changes() as batches:
        ops.remove(cfg, [OTHER], feature="history")
    assert store.read_current("history")["items"] == {}
    _total, rows = store.change_log()
    assert rows[0].action == "delete"
    store.undo(next(iter(batches.values())))
    assert len(store.read_current("history")["items"]) == 1


def test_a_very_large_write_does_not_push_out_older_changes(setup, monkeypatch) -> None:
    cfg, store = setup
    monkeypatch.setattr(tracker_store, "RECORD_LIMIT", 1)
    ops: Any = load_sync_ops("CROSSWATCH")
    with record_changes() as batches:
        ops.add(cfg, [OTHER, {**OTHER, "title": "Ronin", "ids": {"tmdb": "8195"}}], feature="history")
    assert batches == {} and store.change_count() == 0
    assert len(store.read_current("history")["items"]) == 2


def test_accounts_of_different_providers_are_sent_at_the_same_time(setup, monkeypatch) -> None:
    meet = threading.Barrier(2, timeout=5)
    sent: list[tuple[str, int]] = []

    class Ops:
        def __init__(self, name: str) -> None:
            self.name = name

        def add(self, _cfg: Any, items: list[dict[str, Any]], *, feature: str) -> dict[str, Any]:
            meet.wait()
            items[0]["ids"][self.name] = 1
            sent.append((self.name, len(items[0]["ids"])))
            return {"ok": True, "count": len(items)}

    targets = [{"provider": name, "instance": "default", "history_enabled": True} for name in ("ALPHA", "BETA")]
    monkeypatch.setattr(manualAPI, "_manual_history_targets", lambda *_args, **_kwargs: targets)
    monkeypatch.setattr(manualAPI, "load_sync_ops", Ops)
    response = manualAPI.api_manual_watched(payload={"item": MOVIE, "providers": [{"provider": "ALPHA", "instance": "default"}, {"provider": "BETA", "instance": "default"}],
                                                     "actions": {"history": True}, "date_mode": "custom", "watched_on": "2024-05-06"})
    body = json.loads(bytes(response.body))
    assert body["ok"] is True, body
    assert [row["provider"] for row in body["results"]] == ["ALPHA", "BETA"]
    assert sorted(sent) == [("ALPHA", 2), ("BETA", 2)]
