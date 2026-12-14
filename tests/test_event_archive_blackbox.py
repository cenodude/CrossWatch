from __future__ import annotations

from cw_platform.event_archive.db import connect
from cw_platform.event_archive.recorder import RunRecorder


def _emit_blackbox_run(
    conn,
    run_id: str,
    *,
    pair: str = "MDBLIST-SIMKL",
    dst: str = "SIMKL",
    item_key: str = "tmdb:123",
) -> None:
    recorder = RunRecorder(lambda *_a, **_k: None, run_id=run_id, conn=conn)
    recorder.emit("two:start", feature="watchlist", a="MDBLIST", b="SIMKL")
    recorder.emit(
        "debug",
        msg="blocked.counts",
        feature="watchlist",
        dst=dst,
        pair=pair,
        blocked_blackbox=1,
        blocked_total=1,
        blackbox_items=[
            {
                "key": item_key,
                "item": {
                    "title": "Already Blocked",
                    "year": 2024,
                    "type": "movie",
                    "ids": {"tmdb": 123},
                },
            }
        ],
    )
    recorder.close()


def test_blackbox_blocked_items_are_coalesced_across_runs() -> None:
    conn = connect(":memory:")

    _emit_blackbox_run(conn, "run-1")
    _emit_blackbox_run(conn, "run-2", pair="SIMKL-MDBLIST")

    item_rows = conn.execute(
        "SELECT COUNT(*) FROM events WHERE event_type='blackbox_blocked' AND item_key='tmdb:123'"
    ).fetchone()[0]
    aggregate_rows = conn.execute(
        "SELECT COUNT(*) FROM events WHERE event_type='blackbox_blocked' AND item_key IS NULL"
    ).fetchone()[0]

    assert item_rows == 1
    assert aggregate_rows == 2


def test_blackbox_blocked_items_are_scoped_by_pair_and_destination() -> None:
    conn = connect(":memory:")

    _emit_blackbox_run(conn, "run-1", pair="MDBLIST-SIMKL", dst="SIMKL")
    _emit_blackbox_run(conn, "run-2", pair="JELLYFIN-MDBLIST", dst="MDBLIST")

    item_rows = conn.execute(
        "SELECT COUNT(*) FROM events WHERE event_type='blackbox_blocked' AND item_key='tmdb:123'"
    ).fetchone()[0]

    assert item_rows == 2


def test_archive_item_events_log_a_short_line_and_keep_full_items(tmp_path) -> None:
    from cw_platform.event_archive import groups

    logged = []
    plays = [{"type": "episode", "series_title": "FROM", "season": 3, "episode": n, "title": f"S03E{n:02d}",
              "ids": {"tmdb": str(n)}, "watched_at": "2026-06-08T21:02:00Z"} for n in range(1, 6)]
    conn = connect(tmp_path / "events.db")
    try:
        recorder = RunRecorder(lambda event, **fields: logged.append((event, fields)), run_id="short-log", conn=conn)
        recorder.emit("feature:start", src="CROSSWATCH", dst="PUNCHPLAY", feature="history")
        recorder.emit("history:skipped", provider="PUNCHPLAY", destination_instance="default", feature="history",
                      op="add", reason="rewatch_window", count=5, items=plays)
        recorder.emit("archive:item_resolutions", provider="PUNCHPLAY", feature="history", pair="P", op="add",
                      items=[{"key": "tmdb:7", "item": {"title": "Sirat", "type": "movie"}}], total=1)
        recorder.close()
        groups.correlate(conn=conn)
        skipped = conn.execute("SELECT COUNT(*) FROM event_groups WHERE status = 'skipped'").fetchone()[0]
    finally:
        conn.close()
    fields = dict(logged)
    assert fields["history:skipped"]["items"] == 5
    assert fields["history:skipped"]["titles"] == ["FROM S03E01", "FROM S03E02", "FROM S03E03"]
    assert fields["archive:item_resolutions"]["items"] == 1 and fields["archive:item_resolutions"]["titles"] == ["Sirat"]
    assert len(plays) == 5 and skipped == 5
