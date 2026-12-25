# tests/test_stats_activity.py
# CrossWatch - Statistics card activity from the events archive and its change signal
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sys
from collections import OrderedDict
from types import SimpleNamespace

import pytest

from cw_platform.event_archive import stats
from cw_platform.event_archive.db import connect
from cw_platform.event_archive.recorder import RunRecorder
from cw_platform.id_map import canonical_key
from cw_platform.local_db.sync_reports import list_reports, revision, save_report
from cw_platform.orchestrator import _applier


def _movie(n: int) -> dict:
    return {"type": "movie", "title": f"Movie {n}", "year": 2000 + n, "ids": {"tmdb": str(1000 + n)}}


@pytest.fixture
def conn(monkeypatch):
    from cw_platform.event_archive import groups, recorder, scrobble_recorder, titles

    c = connect(":memory:")
    for module in (titles, groups, recorder, scrobble_recorder, stats):
        monkeypatch.setattr(module, "get_conn", lambda: c)
    monkeypatch.setattr(scrobble_recorder, "_SEEN", OrderedDict())
    monkeypatch.setattr(titles, "start_backfill", lambda: None)
    monkeypatch.setattr(stats, "_ACTIVITY_CACHE", OrderedDict())
    yield c
    c.close()


def _sync(conn, run_id: str, items: list[dict], *, feature: str = "history", op: str = "add") -> None:
    rec = RunRecorder(lambda *a, **kw: None, run_id=run_id, conn=conn)
    rec.emit("run:start", mode="one-way")
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature=feature)
    keys = [canonical_key(item) for item in items]
    _applier._emit_archive_successes(
        rec.emit, dst_name="TRAKT", cfg={}, feature=feature, op=op, items=items,
        res={"confirmed_keys": keys, "confirmed": len(keys)}, dry_run=False,
    )
    rec.emit("run:done", added=len(items))
    rec.close()


def test_activity_counts_titles_from_sync_writes(conn) -> None:
    _sync(conn, "run-1", [_movie(1), _movie(2)])

    activity = stats.title_activity()

    assert activity["available"] is True
    lane = activity["features"]["history"]
    assert lane["added"][-1] == 2
    assert (lane["week"], lane["month"]) == (2, 2)
    assert lane["last"] == [2, 0, 0]
    assert sorted(item[0] for item in lane["titles"][str(activity["days"] - 1)]["items"]) == ["Movie 1", "Movie 2"]


def _today(feature: str) -> dict:
    activity = stats.title_activity()
    return activity["features"][feature]["titles"][str(activity["days"] - 1)]


def test_activity_titles_carry_what_was_synced(conn) -> None:
    episode = {"type": "episode", "title": "Show", "series_title": "Show", "season": 1, "ids": {}, "show_ids": {"tmdb": "77"}}
    _sync(conn, "run-1", [{**_movie(1), "rating": 8}], feature="ratings")
    _sync(conn, "run-2", [_movie(2)], feature="watchlist", op="remove")
    _sync(conn, "run-3", [{**episode, "episode": 3}, _movie(3)])

    assert _today("ratings")["items"] == [["Movie 1", "movie", "1001", {"rating": "8"}]]
    assert _today("watchlist")["items"] == [["Movie 2", "movie", "1002", {"op": "remove"}]]
    history = _today("history")
    assert history["count"] == 2
    assert sorted(history["items"], key=len) == [["Movie 3", "movie", "1003"], ["Show", "tv", "77", {"season": 1, "episode": 3}]]

    _sync(conn, "run-4", [{**episode, "episode": 4}])
    assert ["Show", "tv", "77", {"episodes": 2}] in _today("history")["items"]


def test_connections_to_one_archive_share_the_cached_days(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(stats, "_ACTIVITY_CACHE", OrderedDict())
    path = tmp_path / "events.db"
    first, second = connect(path), connect(path)
    try:
        expected = stats.title_activity(conn=first)
        monkeypatch.setattr(stats, "_activity_days", lambda *a, **k: pytest.fail("rebuilt for another connection"))
        assert stats.title_activity(conn=second) == expected
    finally:
        first.close()
        second.close()


def test_revision_moves_only_when_a_sync_changes_the_archive(conn) -> None:
    before = stats.activity_revision()
    assert stats.activity_revision() == before

    _sync(conn, "run-1", [_movie(1)])
    after = stats.activity_revision()
    assert after != before
    assert stats.activity_revision() == after

    _sync(conn, "run-2", [])
    assert stats.activity_revision() != after


def test_report_revision_tracks_saved_reports(config_base) -> None:
    assert revision(config_base) == (0, 0, 0)
    save_report(config_base, {"run_id": "run-1", "finished_at": "2026-08-04T11:00:00Z"})
    first = revision(config_base)
    assert first[0] == 1 and first[1] > 0
    save_report(config_base, {"run_id": "run-2", "finished_at": "2026-08-05T11:00:00Z"})
    assert revision(config_base)[:2] == (2, first[1] + 86400)


@pytest.mark.parametrize("flags", [{}, {"purge_reports": True, "purge_insights": True}])
def test_reset_stats_clears_reports_without_touching_sync_state(config_base, monkeypatch, flags) -> None:
    from api import maintenanceAPI

    save_report(config_base, {"run_id": "run-1", "finished_at": "2026-08-04T11:00:00Z"})
    monkeypatch.setitem(sys.modules, "crosswatch", SimpleNamespace(LOG_BUFFERS={}))
    monkeypatch.setattr(
        maintenanceAPI, "_cw",
        lambda: (config_base / "cache", config_base, config_base / ".cw_state", lambda *a, **k: None),
    )
    cleared = []
    monkeypatch.setattr("cw_platform.orchestrator._state_store.StateStore.clear_state", lambda self: cleared.append(True))

    result = maintenanceAPI.reset_stats(**{"purge_state": False, "purge_reports": False, "purge_insights": False, **flags})

    assert result["ok"] is True
    assert result["dropped"] == {"state_file": False, "reports": True, "insights_files": 0, "insights_mem": True}
    assert result["summary"]["removed_items"] == 1
    assert list_reports(config_base) == []
    assert cleared == []
