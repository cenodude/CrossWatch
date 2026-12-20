# tests/test_statistics_incremental.py
# CrossWatch - Statistics follow the state database change stamps
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from cw_platform.local_db import state as sqlite_state
from cw_platform.local_db import statistics as sqlite_statistics
from cw_platform.local_db.db import close_conn, get_conn
from services.statistics import Stats


@pytest.fixture()
def base(tmp_path: Path, monkeypatch) -> Iterator[Path]:
    monkeypatch.setenv("CROSSWATCH_DB", str(tmp_path / "crosswatch.sqlite3"))
    close_conn()
    yield tmp_path
    close_conn()


def _movie(n: int, **extra: Any) -> dict[str, Any]:
    item = {"type": "movie", "title": f"Movie {n}", "year": 2000 + n, "ids": {"tmdb": str(n)}}
    item.update(extra)
    return item


def _save(base: Path, provider: str, feature: str, items: dict[str, Any]) -> None:
    sqlite_state.save_feature_baseline(base, provider=provider, feature=feature, items=items)


def _stats(base: Path, monkeypatch) -> tuple[Stats, list[str]]:
    stats = Stats(base / "statistics.json")
    calls: list[str] = []
    describe = stats._describe

    def spy(item, provider, member):
        calls.append(f"{provider}:{member}")
        return describe(item, provider, member)

    monkeypatch.setattr(stats, "_describe", spy)
    return stats, calls


def _events(stats: Stats, feature: str) -> list[tuple[str, str]]:
    return [(e["action"], e["key"]) for e in stats.data["events"] if e.get("feature") == feature]


def _keys(base: Path, feature: str) -> set[str]:
    conn = get_conn(base)
    assert conn is not None
    rows = conn.execute("SELECT item_key FROM statistics_current_items WHERE feature=?", (feature,)).fetchall()
    return {str(row[0]) for row in rows}


def _full_rebuild(base: Path, stats: Stats, feature: str) -> set[str]:
    conn = get_conn(base)
    assert conn is not None
    with conn:
        conn.execute("DELETE FROM statistics_meta WHERE key=?", (f"stats_stamps:{feature}",))
    stats.refresh({feature})
    return _keys(base, feature)


def test_a_refresh_without_state_changes_reads_no_items(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, calls = _stats(base, monkeypatch)

    stats.refresh()
    assert len(calls) == 2
    assert _events(stats, "watchlist") == []

    calls.clear()
    out = stats.refresh()
    assert calls == []
    assert out["now"] == 2


def test_only_the_changed_rows_are_read(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, calls = _stats(base, monkeypatch)
    stats.refresh()

    calls.clear()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2), "m3": _movie(3)})
    stats.refresh()

    assert calls == ["PLEX:m3"]
    assert _events(stats, "watchlist")[-1] == ("add", "tmdb:movie:3")
    assert _keys(base, "watchlist") == {"tmdb:movie:1", "tmdb:movie:2", "tmdb:movie:3"}


def test_a_removed_title_logs_one_remove(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, calls = _stats(base, monkeypatch)
    stats.refresh()

    calls.clear()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    out = stats.refresh()

    assert calls == []
    assert _events(stats, "watchlist") == [("remove", "tmdb:movie:2")]
    assert out["now"] == 1


def test_counters_come_from_the_sync_summary_only(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2), "m3": _movie(3)})
    stats.refresh()
    stats.record_summary(2, 0)

    overview = stats.overview()
    assert (overview["added"], overview["removed"], overview["new"], overview["del"]) == (2, 0, 2, 0)


def test_one_title_on_two_providers_is_one_item(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"p1": _movie(1)})
    _save(base, "TRAKT", "watchlist", {"t1": _movie(1, ids={"tmdb": "1", "imdb": "tt0001"})})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()

    overview = stats.overview()
    assert overview["now"] == 1
    assert overview["by_source"]["both"] == 1

    _save(base, "TRAKT", "watchlist", {})
    stats.refresh()

    assert _events(stats, "watchlist") == []
    assert stats.overview()["by_source"]["plex"] == 1


def test_a_watchlist_refresh_leaves_history_alone(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    _save(base, "PLEX", "history", {"h1": _movie(5), "h2": _movie(6)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()

    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats.refresh({"watchlist"})

    assert _events(stats, "history") == []
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2")]
    assert _keys(base, "history") == {"tmdb:movie:5", "tmdb:movie:6"}


def test_matches_a_full_rebuild_after_changes(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "history", {
        "a": _movie(1),
        "b": {"type": "movie", "title": "Imdb Only", "ids": {"imdb": "tt0099"}},
        "c": {"type": "movie", "title": "No Ids", "year": 1999},
        "d": {"type": "show", "title": "Show", "ids": {"tvdb": "77"}},
    })
    _save(base, "TRAKT", "history", {"x": _movie(1), "y": {"type": "movie", "title": "No Ids", "year": 1999}})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()

    _save(base, "PLEX", "history", {"a": _movie(1), "c": {"type": "movie", "title": "No Ids", "year": 1999}, "e": _movie(9)})
    stats.refresh()

    incremental = _keys(base, "history")
    assert incremental == _full_rebuild(base, stats, "history")


def test_the_first_build_replaces_old_rows_without_events(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    conn = get_conn(base)
    assert conn is not None
    with conn:
        conn.executemany(
            "INSERT INTO statistics_current_items(feature,item_key,src,title,media_type,updated_at) VALUES(?,?,?,?,?,0)",
            [("watchlist", "tmdb:movie:1", "plex", "Movie 1", "movie"), ("watchlist", "tmdb:movie:7", "plex", "Gone", "movie")],
        )
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()

    assert _events(stats, "watchlist") == []
    assert _keys(base, "watchlist") == {"tmdb:movie:1", "tmdb:movie:2"}


def test_broken_rows_are_rebuilt_from_the_state(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    conn = get_conn(base)
    assert conn is not None
    with conn:
        conn.execute("INSERT INTO statistics_alias_owners(feature,alias,item_key) VALUES('watchlist','tmdb:movie:3','ghost')")

    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2), "m3": _movie(3)})
    out = stats.refresh()
    assert out["now"] == 3
    assert _keys(base, "watchlist") == {"tmdb:movie:1", "tmdb:movie:2", "tmdb:movie:3"}

    assert _events(stats, "watchlist") == [("add", "tmdb:movie:3")]

    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2), "m3": _movie(3), "m4": _movie(4)})
    stats.refresh()
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:3"), ("add", "tmdb:movie:4")]


def _episode(show: int, season: int, episode: int, **ids: Any) -> dict[str, Any]:
    return {"type": "episode", "title": f"Episode {episode}", "season": season, "episode": episode,
            "series_title": f"Show {show}", "show_ids": {"tmdb": str(show)}, "ids": dict(ids)}


def test_episodes_and_movies_with_the_same_tmdb_number_stay_apart(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "history", {
        "m": _movie(500),
        "e1": _episode(10, 1, 1, tmdb="500"),
        "e2": _episode(10, 1, 2, tmdb="501"),
    })
    _save(base, "TRAKT", "history", {
        "a": _episode(10, 1, 1),
        "b": {**_episode(10, 1, 2, tmdb="10"), "show_ids": {"tmdb": "10"}},
    })
    stats, _ = _stats(base, monkeypatch)
    stats.refresh({"history"})

    assert _keys(base, "history") == {"tmdb:movie:500", "tmdb:tv:10#s01e01", "tmdb:tv:10#s01e02"}
    assert sorted(row["src"] for row in sqlite_statistics.current_items(base, "history")) == ["both", "both", "plex"]


def test_episodes_without_ids_do_not_merge_across_shows(base: Path, monkeypatch) -> None:
    def bare(show: str) -> dict[str, Any]:
        return {"type": "episode", "title": "Pilot", "year": 2020, "season": 1, "episode": 1, "series_title": show}

    _save(base, "PLEX", "history", {"a": bare("Show A"), "b": bare("Show B")})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh({"history"})

    assert _keys(base, "history") == {"title:show a#s01e01", "title:show b#s01e01"}


def test_reset_rebuilds_from_the_state(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, calls = _stats(base, monkeypatch)
    stats.refresh()
    stats.reset()

    calls.clear()
    stats.refresh()

    assert calls == ["PLEX:m1"]
    assert _events(stats, "watchlist") == []
    assert stats.refresh()["now"] == 1


def test_summaries_and_events_are_written_as_rows(base: Path, monkeypatch) -> None:
    stats, _ = _stats(base, monkeypatch)
    stats.record_summary(3, 1)
    stats.record_summary(2, 0)
    stats.record_feature_totals("playlists", added=2, src="TRAKT", run_id="r1")

    data = stats.data
    assert data["counters"] == {"added": 5, "removed": 1}
    assert data["last_run"]["added"] == 2
    assert [e["action"] for e in data["events"]] == ["add", "add"]
    assert data["feature_totals"][-1]["run_id"] == "r1"


def test_events_keep_only_the_newest_rows(base: Path) -> None:
    sqlite_statistics.record(base, events=[{"ts": i, "action": "add", "feature": "history", "key": f"k{i}"} for i in range(5003)])
    events = sqlite_statistics.load_statistics(base)["events"]
    assert len(events) == 5000
    assert events[0]["key"] == "k3"


def test_the_stats_endpoint_reads_the_count_without_loading_the_state(base: Path, monkeypatch) -> None:
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import insightAPI as insight_api

    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})

    cw = SimpleNamespace(STATS=stats)
    monkeypatch.setattr(insight_api, "_env", lambda: (cw, lambda: {}, lambda _cfg: None, lambda *a, **k: None))

    def no_state(_features):
        raise AssertionError("state loaded")

    monkeypatch.setattr(insight_api, "_load_state_features", no_state)
    app = FastAPI()
    insight_api.register_insights(app)
    client = TestClient(app)

    data = client.get("/api/stats").json()
    assert data["ok"] is True
    assert data["now"] == 2
    assert data["by_source"]["plex"] == 2
    assert len(stats.data["samples"]) == 1
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2")]

    client.get("/api/stats")
    assert len(stats.data["samples"]) == 1
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2")]


def _client(stats: Stats, monkeypatch):
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import insightAPI as insight_api

    cw = SimpleNamespace(STATS=stats)
    monkeypatch.setattr(insight_api, "_env", lambda: (cw, lambda: {}, lambda _cfg: None, lambda *a, **k: None))
    app = FastAPI()
    insight_api.register_insights(app)
    return TestClient(app)


def test_the_stats_endpoint_logs_no_removes_after_the_state_is_cleared(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    conn = get_conn(base)
    assert conn is not None
    with conn:
        conn.execute("DELETE FROM provider_feature_state WHERE feature='watchlist'")

    data = _client(stats, monkeypatch).get("/api/stats").json()
    assert data["now"] == 2
    assert _events(stats, "watchlist") == []

    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats.refresh()
    assert _events(stats, "watchlist") == []


def test_a_reset_rebuilds_the_counts_without_events(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    stats.reset()
    stats.refresh(sample=False)

    data = _client(stats, monkeypatch).get("/api/stats").json()
    assert data["now"] == 2
    assert data["by_source"]["plex"] == 2
    assert stats.data["events"] == []


def test_the_stats_endpoint_leaves_full_and_large_builds_to_the_sync(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, calls = _stats(base, monkeypatch)
    client = _client(stats, monkeypatch)
    client.get("/api/stats")
    assert calls == []

    stats.refresh()
    monkeypatch.setattr(sqlite_statistics, "_INCREMENTAL_LIMIT", 2)
    _save(base, "PLEX", "watchlist", {f"m{n}": _movie(n) for n in range(1, 6)})
    calls.clear()
    client.get("/api/stats")
    assert calls == []
    assert _events(stats, "watchlist") == []

    stats.refresh({"watchlist"})
    assert sorted(_events(stats, "watchlist")) == [("add", f"tmdb:movie:{n}") for n in range(2, 6)]


def test_two_shows_with_the_same_name_stay_apart(base: Path, monkeypatch) -> None:
    us = {**_episode(2316, 1, 1), "series_title": "The Office"}
    uk = {**_episode(2996, 1, 1), "series_title": "The Office"}
    _save(base, "PLEX", "history", {"us": us, "uk": uk})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh({"history"})
    assert _keys(base, "history") == {"tmdb:tv:2316#s01e01", "tmdb:tv:2996#s01e01"}

    _save(base, "PLEX", "history", {"us": us})
    stats.refresh({"history"})
    assert _events(stats, "history") == [("remove", "tmdb:tv:2996#s01e01")]


def test_a_title_that_no_longer_matches_is_split_off(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"a": _movie(1, ids={"imdb": "tt0000001"}, title="Alpha")})
    _save(base, "TRAKT", "watchlist", {"b": _movie(1, ids={"imdb": "tt0000001"}, title="Beta", year=1990)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh({"watchlist"})
    assert stats.refresh({"watchlist"})["now"] == 1

    _save(base, "PLEX", "watchlist", {"a": _movie(1, ids={"imdb": "tt0000002"}, title="Alpha")})
    incremental = stats.refresh({"watchlist"})["now"]
    keys = _keys(base, "watchlist")
    assert incremental == 2
    assert keys == _full_rebuild(base, stats, "watchlist")


def test_the_stats_endpoint_still_answers_when_the_refresh_fails(base: Path, monkeypatch) -> None:
    import sqlite3

    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()

    def locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(sqlite_statistics, "refresh_feature", locked)
    data = _client(stats, monkeypatch).get("/api/stats").json()
    assert data["now"] == 1
    assert data["by_source"]["plex"] == 1


def test_a_report_without_changes_is_read_once(base: Path, monkeypatch) -> None:
    from cw_platform.local_db import sync_reports

    report = {"run_id": "r1", "features": {"watchlist": {"added": 0, "removed": 0, "updated": 0}}}
    monkeypatch.setattr(sync_reports, "recent_feature_reports", lambda *a, **k: [report])
    writes: list[int] = []
    real = sqlite_statistics.record
    monkeypatch.setattr(sqlite_statistics, "record", lambda *a, **k: writes.append(1) or real(*a, **k))
    stats, _ = _stats(base, monkeypatch)
    stats.overview()
    stats.overview()
    stats.overview()
    assert len(writes) == 1
    assert stats.data["ingested_runs"] == ["r1"]


def test_a_watchlist_delete_counts_as_removed(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats.refresh({"watchlist"}, count_changes=True)

    overview = stats.overview()
    assert (overview["removed"], overview["del"], overview["now"]) == (1, 1, 1)


def test_a_full_rebuild_reads_the_items_before_it_writes(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "history", {"h1": _movie(5), "h2": _movie(6)})
    stats = Stats(base / "statistics.json")
    describe = stats._describe
    busy: list[bool] = []

    def spy(item, provider, member):
        conn = get_conn(base)
        assert conn is not None
        busy.append(conn.in_transaction)
        return describe(item, provider, member)

    monkeypatch.setattr(stats, "_describe", spy)
    stats.refresh({"history"})
    assert busy == [False, False]
    assert _keys(base, "history") == {"tmdb:movie:5", "tmdb:movie:6"}


def test_a_large_change_reads_before_it_writes_and_logs_each_title(base: Path, monkeypatch) -> None:
    monkeypatch.setattr(sqlite_statistics, "_INCREMENTAL_LIMIT", 2)
    _save(base, "TRAKT", "watchlist", {"t1": _movie(1, ids={"tmdb": "1", "imdb": "tt0000001"})})
    stats = Stats(base / "statistics.json")
    stats.refresh({"watchlist"})
    describe = stats._describe
    busy: list[bool] = []

    def spy(item, provider, member):
        conn = get_conn(base)
        assert conn is not None
        busy.append(conn.in_transaction)
        return describe(item, provider, member)

    monkeypatch.setattr(stats, "_describe", spy)
    _save(base, "PLEX", "watchlist", {
        "p1": _movie(1, ids={"imdb": "tt0000001"}),
        "p2": _movie(2), "p3": _movie(3), "p4": _movie(4),
    })
    out = stats.refresh({"watchlist"})

    assert busy and not any(busy)
    assert out["now"] == 4
    assert sorted(_events(stats, "watchlist")) == [("add", "tmdb:movie:2"), ("add", "tmdb:movie:3"), ("add", "tmdb:movie:4")]
    assert "tmdb:movie:1" in _keys(base, "watchlist")


def test_a_large_removal_logs_each_title_once(base: Path, monkeypatch) -> None:
    monkeypatch.setattr(sqlite_statistics, "_INCREMENTAL_LIMIT", 2)
    _save(base, "PLEX", "history", {f"h{n}": _movie(n) for n in range(1, 6)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh({"history"})

    _save(base, "PLEX", "history", {"h1": _movie(1)})
    stats.refresh({"history"})

    assert sorted(_events(stats, "history")) == [("remove", f"tmdb:movie:{n}") for n in range(2, 6)]
    assert _keys(base, "history") == {"tmdb:movie:1"}


def test_changes_are_kept_when_saving_the_events_fails(base: Path, monkeypatch) -> None:
    import sqlite3

    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    real = sqlite_statistics._write_rows

    def locked(conn, **kwargs):
        if kwargs.get("events"):
            raise sqlite3.OperationalError("database is locked")
        return real(conn, **kwargs)

    monkeypatch.setattr(sqlite_statistics, "_write_rows", locked)
    stats.refresh({"watchlist"})
    assert _events(stats, "watchlist") == []
    monkeypatch.setattr(sqlite_statistics, "_write_rows", real)

    stats.refresh({"watchlist"})
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2")]


def test_the_fallback_rebuild_still_logs_the_changes(base: Path, monkeypatch) -> None:
    import sqlite3

    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()

    def broken(*args, **kwargs):
        raise sqlite3.IntegrityError("broken member row")

    monkeypatch.setattr(sqlite_statistics, "_apply_changes", broken)
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m3": _movie(3)})
    stats.refresh({"watchlist"})
    assert sorted(_events(stats, "watchlist")) == [("add", "tmdb:movie:3"), ("remove", "tmdb:movie:2")]


def test_one_failing_feature_does_not_stop_the_others(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    _save(base, "PLEX", "history", {"h1": _movie(5)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    _save(base, "PLEX", "history", {"h1": _movie(5), "h2": _movie(6)})
    real = sqlite_statistics.refresh_feature

    def history_fails(base_path, feature, *args, **kwargs):
        if feature == "history":
            raise ValueError("odd item")
        return real(base_path, feature, *args, **kwargs)

    monkeypatch.setattr(sqlite_statistics, "refresh_feature", history_fails)
    out = stats.refresh()
    assert out["now"] == 2
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2")]
    monkeypatch.setattr(sqlite_statistics, "refresh_feature", real)
    stats.refresh()
    assert _events(stats, "history") == [("add", "tmdb:movie:6")]


def test_a_shared_alias_survives_when_its_first_title_leaves(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"a": {"type": "movie", "title": "A", "year": 2001, "ids": {"imdb": "tt0000009"}}})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "TRAKT", "watchlist", {"b": {"type": "movie", "title": "B", "year": 2002, "ids": {"tmdb": "2"}}})
    stats.refresh()
    _save(base, "TRAKT", "watchlist", {"b": {"type": "movie", "title": "B", "year": 2002, "ids": {"tmdb": "2", "imdb": "tt0000009"}}})
    stats.refresh()
    _save(base, "PLEX", "watchlist", {})
    stats.refresh()
    _save(base, "SIMKL", "watchlist", {"c": {"type": "movie", "title": "B", "year": 2002, "ids": {"imdb": "tt0000009"}}})
    out = stats.refresh()

    assert out["now"] == 1
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2"), ("remove", "tmdb:movie:2")]
    assert len(_full_rebuild(base, stats, "watchlist")) == 1


def test_a_clock_step_back_still_finds_the_new_rows(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    conn = get_conn(base)
    assert conn is not None
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    with conn:
        conn.execute("UPDATE baseline_items SET updated_at=1 WHERE item_key='m2'")
        conn.execute("UPDATE provider_feature_state SET updated_at=1 WHERE provider='PLEX' AND feature='watchlist'")

    out = stats.refresh({"watchlist"})
    assert out["now"] == 2
    assert _events(stats, "watchlist") == [("add", "tmdb:movie:2")]


def test_a_large_change_pairs_titles_before_it_takes_the_write_lock(base: Path, monkeypatch) -> None:
    monkeypatch.setattr(sqlite_statistics, "_INCREMENTAL_LIMIT", 2)
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {f"m{n}": _movie(n) for n in range(1, 6)})
    busy: list[bool] = []
    real = stats._pair_updates

    def spy(*args, **kwargs):
        conn = get_conn(base)
        assert conn is not None
        busy.append(conn.in_transaction)
        return real(*args, **kwargs)

    monkeypatch.setattr(stats, "_pair_updates", spy)
    stats.refresh({"watchlist"})
    assert busy == [False]
    assert len(_events(stats, "watchlist")) == 4


def test_the_stats_endpoint_does_not_wait_for_a_running_refresh(base: Path, monkeypatch) -> None:
    import threading
    import time as _time

    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    stats, calls = _stats(base, monkeypatch)
    stats.refresh()
    _save(base, "PLEX", "watchlist", {"m1": _movie(1), "m2": _movie(2)})
    calls.clear()
    held, done = threading.Event(), threading.Event()

    def busy_refresh() -> None:
        with stats.lock, sqlite_statistics._LOCK:
            held.set()
            done.wait(10)

    worker = threading.Thread(target=busy_refresh)
    worker.start()
    try:
        assert held.wait(5)
        started = _time.perf_counter()
        data = _client(stats, monkeypatch).get("/api/stats").json()
        assert _time.perf_counter() - started < 2
        assert data["now"] == 1
        assert calls == []
    finally:
        done.set()
        worker.join()



def test_an_added_id_merges_two_titles_like_a_full_rebuild(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"a": {"type": "movie", "title": "Le Film", "year": 2020, "ids": {"tmdb": "7"}}})
    _save(base, "TRAKT", "watchlist", {"b": {"type": "movie", "title": "The Movie", "year": 2020, "ids": {"imdb": "tt0000007"}}})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    assert stats.refresh()["now"] == 2

    _save(base, "PLEX", "watchlist", {"a": {"type": "movie", "title": "Le Film", "year": 2020, "ids": {"tmdb": "7", "imdb": "tt0000007"}}})
    assert stats.refresh({"watchlist"})["now"] == 1
    assert stats.overview()["by_source"]["both"] == 1
    assert len(_full_rebuild(base, stats, "watchlist")) == 1


def test_the_raw_statistics_list_the_current_titles(base: Path, monkeypatch) -> None:
    _save(base, "PLEX", "watchlist", {"m1": _movie(1)})
    _save(base, "PLEX", "history", {"h1": _movie(5)})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    raw = stats.raw()
    assert raw["current"]["tmdb:movie:1"]["providers"] == ["plex"]
    assert list(raw["current_by_feature"]["history"]) == ["tmdb:movie:5"]


def test_a_third_provider_joins_two_titles_and_no_rebuild_repeats(base: Path, monkeypatch) -> None:
    _save(base, "EMBY", "watchlist", {"e": {"type": "movie", "title": "Le Film", "year": 2020, "ids": {"tmdb": "7"}}})
    _save(base, "PLEX", "watchlist", {"p": {"type": "movie", "title": "The Movie", "year": 2020, "ids": {"imdb": "tt0000007"}}})
    stats, _ = _stats(base, monkeypatch)
    stats.refresh()
    assert stats.refresh()["now"] == 2

    _save(base, "TRAKT", "watchlist", {"t": {"type": "movie", "title": "The Movie", "year": 2020, "ids": {"tmdb": "7", "imdb": "tt0000007"}}})
    assert stats.refresh({"watchlist"})["now"] == 1
    assert len(_full_rebuild(base, stats, "watchlist")) == 1

    rebuilds: list[int] = []
    real = sqlite_statistics._Buckets.collect
    monkeypatch.setattr(sqlite_statistics._Buckets, "collect", lambda self, *a, **k: rebuilds.append(1) or real(self, *a, **k))
    _save(base, "PLEX", "watchlist", {"p": {"type": "movie", "title": "The Movie", "year": 2021, "ids": {"imdb": "tt0000007"}}})
    assert stats.refresh({"watchlist"})["now"] == 1
    assert rebuilds == []


def test_same_name_and_year_with_other_tmdb_ids_stay_apart(base: Path, monkeypatch) -> None:
    _save(base, "EMBY", "watchlist", {"e": {"type": "movie", "title": "Le Film", "year": 2020, "ids": {"tmdb": "7"}}})
    _save(base, "PLEX", "watchlist", {
        "p7": {"type": "movie", "title": "The Movie", "year": 2020, "ids": {"tmdb": "7"}},
        "p8": {"type": "movie", "title": "The Movie", "year": 2020, "ids": {"tmdb": "8"}},
    })
    stats, _ = _stats(base, monkeypatch)
    assert stats.refresh()["now"] == 2
    assert len(_full_rebuild(base, stats, "watchlist")) == 2

    _save(base, "TRAKT", "watchlist", {"t": {"type": "movie", "title": "The Movie", "year": 2020, "ids": {"tmdb": "9"}}})
    assert stats.refresh({"watchlist"})["now"] == 3
    _save(base, "SIMKL", "watchlist", {"s": {"type": "movie", "title": "The Movie", "year": 2020}})
    assert stats.refresh({"watchlist"})["now"] == 3


def _insights_client(stats: Stats, config_dir: Path, monkeypatch):
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import insightAPI as insight_api

    cw = SimpleNamespace(STATS=stats, REPORT_DIR=None, CACHE_DIR=None, _load_wall_snapshot=lambda: [], _append_log=lambda *a, **k: None)
    monkeypatch.setattr(insight_api, "_env", lambda: (cw, lambda: {}, lambda _cfg: None, lambda *a, **k: None))
    monkeypatch.setattr(insight_api, "_load_state_features", lambda _features: {})
    monkeypatch.setattr(insight_api, "CONFIG", config_dir)
    monkeypatch.setenv("CONFIG_BASE", str(config_dir))
    app = FastAPI()
    insight_api.register_insights(app)
    return TestClient(app)


class _NoFullLoad(Stats):
    @property
    def data(self) -> dict[str, Any]:
        raise AssertionError("full statistics loaded")


def test_insight_read_returns_only_the_requested_parts(base: Path) -> None:
    sqlite_statistics.record(
        base,
        samples=[{"ts": 100 + i, "count": i} for i in range(10)],
        events=[{"ts": i, "action": "add", "feature": "watchlist", "key": f"k{i}"} for i in range(3)],
    )
    full = sqlite_statistics.load_statistics(base)

    narrow = sqlite_statistics.load_insight_statistics(base, samples=4, http=False)
    assert narrow.get("samples") == full["samples"][-4:]
    assert narrow["events"] == full["events"]
    assert "http" not in narrow

    every = sqlite_statistics.load_insight_statistics(base, samples=100, http=True)
    assert every["samples"] == full["samples"]
    assert every["http"] == full["http"]
    assert sqlite_statistics.load_insight_statistics(base, samples=0, http=False).get("samples") is None


def test_insights_endpoint_does_not_load_all_statistics(base: Path, monkeypatch) -> None:
    import time

    now = int(time.time())
    sqlite_statistics.record(
        base,
        samples=[{"ts": now - 100 + i, "count": i} for i in range(10)],
        events=[{"ts": now - 60, "action": "remove", "feature": "watchlist", "key": f"k{i}"} for i in range(3)],
    )
    calls: list[dict[str, Any]] = []
    narrow = sqlite_statistics.load_insight_statistics

    def spy(base_path, **kwargs):
        calls.append(kwargs)
        return narrow(base_path, **kwargs)

    monkeypatch.setattr(sqlite_statistics, "load_insight_statistics", spy)
    client = _insights_client(_NoFullLoad(base / "statistics.json"), base, monkeypatch)

    data = client.get("/api/insights?limit_samples=3&history=0&include_events=0").json()
    assert [row["ts"] for row in data["series"]] == [now - 93, now - 92, now - 91]
    assert data["events"] == []
    assert (data["features"]["watchlist"]["week_removed"], data["features"]["watchlist"]["month_removed"]) == (3, 3)
    assert calls == [{"samples": 3, "http": True}]

    data = client.get("/api/insights?limit_samples=0&history=0&include_events=1").json()
    assert data["series"] == []
    assert sorted(e["key"] for e in data["events"]) == ["k0", "k1", "k2"]
    assert calls[-1] == {"samples": 0, "http": True}
