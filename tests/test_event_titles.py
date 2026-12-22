# tests/test_event_titles.py
# CrossWatch - Events Titles view rows, capped success records and review state
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time

import pytest

from cw_platform.event_archive import titles
from cw_platform.event_archive.db import connect
from cw_platform.event_archive.groups import correlate
from cw_platform.event_archive.recorder import RunRecorder, make_event, record_events
from cw_platform.event_archive.retention import apply_retention
from cw_platform.orchestrator import _applier


def _movie(n: int) -> dict:
    return {"type": "movie", "title": f"Movie {n}", "year": 2000 + n % 20, "ids": {"tmdb": str(1000 + n), "imdb": f"tt{n:07d}"}}


def _episode() -> dict:
    return {"type": "episode", "series_title": "The Bear", "title": "Violet", "season": 3, "episode": 4,
            "ids": {"tvdb": "777"}, "show_ids": {"tmdb": "136315", "imdb": "tt14452776"}}


@pytest.fixture
def conn(monkeypatch):
    from cw_platform.event_archive import groups, recorder, scrobble_recorder

    from collections import OrderedDict

    c = connect(":memory:")
    for module in (titles, groups, recorder, scrobble_recorder):
        monkeypatch.setattr(module, "get_conn", lambda: c)
    monkeypatch.setattr(scrobble_recorder, "_SEEN", OrderedDict())
    monkeypatch.setattr(titles, "start_backfill", lambda: pytest.fail("backfill must not start"))
    yield c
    c.close()


def _write(recorder, items, *, dst="TRAKT", feature="history", op="add", dry_run=False, keys=None):
    from cw_platform.id_map import canonical_key

    confirmed = keys if keys is not None else [canonical_key(i) for i in items]
    _applier._emit_archive_successes(
        recorder.emit, dst_name=dst, cfg={}, feature=feature, op=op, items=items,
        res={"confirmed_keys": confirmed, "confirmed": len(confirmed)}, dry_run=dry_run,
    )


def test_successes_become_one_title_row_per_run(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    _write(rec, [_movie(1), _episode()], dst="TRAKT")
    _write(rec, [_movie(1), _episode()], dst="SIMKL")
    _write(rec, [_movie(2)], dst="MDBLIST", dry_run=True)
    rec.close()

    page = titles.list_titles(domain="sync", conn=conn)
    assert page["total"] == 2
    assert page["preparing"] is False
    rows = {r["title"]: r for r in page["items"]}
    assert set(rows) == {"Movie 1", "The Bear"}
    assert [(d["provider"], d["state"]) for d in rows["Movie 1"]["destinations"]] == [("SIMKL", "ok"), ("TRAKT", "ok")]
    assert rows["Movie 1"]["status"] == "completed"
    assert rows["Movie 1"]["kinds"] == ["history:add"]
    assert rows["Movie 1"]["source_provider"] == "PLEX"
    assert rows["The Bear"]["ids"] == {"tvdb": "777", "show_tmdb": "136315", "show_imdb": "tt14452776"}
    assert (rows["The Bear"]["season"], rows["The Bear"]["episode"]) == (3, 4)
    assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type='write_succeeded'").fetchone()[0] == 0


def test_history_event_keys_match_their_items(conn):
    from cw_platform.id_map import canonical_key

    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    item = _movie(3)
    _write(rec, [item], keys=[f"{canonical_key(item)}@1700000000"])
    rec.close()
    assert titles.list_titles(domain="sync", conn=conn)["total"] == 1


def test_run_titles_filter_both_pair_directions_and_instances_before_paging(conn):
    routes = [
        (("PLEX", "default"), ("TRAKT", "default")),
        (("TRAKT", "default"), ("PLEX", "default")),
        (("PLEX", "default"), ("SIMKL", "default")),
        (("PLEX", "other"), ("TRAKT", "default")),
        (("PLEX", "default"), ("TRAKT", "other")),
    ]
    for index, (source, destination) in enumerate(routes):
        titles.record_successes(conn, run_id="pair-run", source=source, destination=destination,
                                feature="watchlist", op="add", at=1700000000 + index,
                                items=[{"key": f"tmdb:{index}", "title": f"Title {index}"}])
    page = titles.list_titles(run_id="pair-run", pair="PLEX|default>TRAKT|default", limit=1, conn=conn)
    assert page["total"] == 2
    assert [item["title"] for item in page["items"]] == ["Title 1"]
    page = titles.list_titles(run_id="pair-run", pair="TRAKT|default>PLEX|default", offset=1, conn=conn)
    assert [item["title"] for item in page["items"]] == ["Title 0"]
    assert titles.list_titles(run_id="pair-run", pair="PLEX|default>TRAKT|other", conn=conn)["total"] == 1
    assert titles.list_titles(run_id="pair-run", pair="invalid", conn=conn)["total"] == 0


def test_success_records_are_capped_per_destination(conn):
    items = [_movie(n) for n in range(titles.SUCCESS_CAP + 40)]
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-big", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    _write(rec, items)
    rec.close()
    assert titles.list_titles(domain="sync", conn=conn)["total"] == titles.SUCCESS_CAP


def test_failure_merges_into_row_and_review_clears_attention(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    item = _movie(5)
    _write(rec, [item], dst="TRAKT")
    rec.emit("archive:item_failures", provider="MDBLIST", feature="history", op="add",
             items=[{"key": "tmdb:1005", "item": item, "reason": "http_429"}])
    rec.close()

    attention = titles.list_titles(domain="sync", attention=True, conn=conn)
    assert attention["total"] == 1
    row = attention["items"][0]
    assert row["status"] == "failed"
    assert {(d["provider"], d["state"]) for d in row["destinations"]} == {("MDBLIST", "fail"), ("TRAKT", "ok")}
    assert titles.list_titles(domain="sync", destination="mdblist", conn=conn)["total"] == 1
    assert titles.list_titles(domain="sync", outcome="failed", conn=conn)["total"] == 1
    assert titles.list_titles(domain="sync", what="ratings", conn=conn)["total"] == 0

    assert titles.acknowledge(row["id"], by="tester", conn=conn)["attention"] == 0
    assert titles.list_titles(domain="sync", attention=True, conn=conn)["total"] == 0
    assert titles.list_titles(domain="sync", review="reviewed", conn=conn)["total"] == 1
    assert titles.acknowledge(row["id"], undo=True, conn=conn)["attention"] == 1


def test_failed_destinations_carry_a_readable_reason(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="TRAKT", dst="MOVIEPARADISE", feature="history")
    item = _movie(6)
    _write(rec, [item], dst="TRAKT")
    rec.emit("archive:item_failures", provider="MOVIEPARADISE", feature="history", op="add",
             items=[{"key": "tmdb:1006", "item": item, "reason": "movieparadise_catalog_pending"}])
    rec.close()

    row = titles.list_titles(domain="sync", attention=True, conn=conn)["items"][0]
    failed = next(d for d in row["destinations"] if d["provider"] == "MOVIEPARADISE")
    assert failed["reason_label"] == "Title still being added to Movie Paradise"
    assert "still fetching this title" in failed["reason_message"]
    ok = next(d for d in row["destinations"] if d["provider"] == "TRAKT")
    assert "reason_label" not in ok and "reason_message" not in ok


def test_scrobble_activity_is_one_row_with_destination_outcomes(conn):
    from cw_platform.event_archive import scrobble_recorder

    now = int(time.time())
    for dst, event_type in (("TRAKT", "scrobble_completed"), ("SIMKL", "scrobble_failed")):
        scrobble_recorder.record(event_type=event_type, source_provider="PLEX", destination_provider=dst,
                                 ids={"imdb": "tt9", "tmdb": "5"}, media_type="movie", title="Heat", year=1995,
                                 progress=98, session_key="s1", created_at=now)
    page = titles.list_titles(domain="scrobble", conn=conn)
    assert page["total"] == 1
    row = page["items"][0]
    assert row["kinds"] == ["scrobble:watch"]
    assert row["ids"] == {"tmdb": "5", "imdb": "tt9"}
    assert {(d["provider"], d["state"]) for d in row["destinations"]} == {("SIMKL", "fail"), ("TRAKT", "ok")}


def test_profile_scope_hides_other_destinations(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    _write(rec, [_movie(7)], dst="TRAKT")
    _write(rec, [_movie(7)], dst="SIMKL")
    _write(rec, [_movie(8)], dst="SIMKL")
    rec.close()
    only_trakt = lambda row: row.get("destination_provider") in (None, "TRAKT")
    page = titles.list_titles(domain="sync", row_filter=only_trakt, conn=conn)
    assert page["total"] == 1
    assert [d["provider"] for d in page["items"][0]["destinations"]] == ["TRAKT"]


def test_old_events_are_backfilled_and_retention_drops_old_rows(conn):
    old = int(time.time()) - 400 * 86400
    record_events([make_event(hash_extra="x", event_type="write_failed", operation="add", feature="history",
                              run_id="old", source_provider="PLEX", destination_provider="TRAKT",
                              item_key="imdb:tt1", title="Old", created_at=old)], conn=conn)
    correlate(conn=conn)
    with conn:
        conn.execute("UPDATE events SET title_id=NULL")
        conn.execute("DELETE FROM event_titles")
        conn.execute("DELETE FROM local_meta WHERE key=?", (titles.TITLES_META,))
    assert titles.backfill_pending(conn)
    assert titles.backfill(conn) == 1
    assert not titles.backfill_pending(conn)
    assert conn.execute("SELECT COUNT(*) FROM event_titles").fetchone()[0] == 1

    titles.record_successes(conn, run_id="old-ok", feature="history", op="add", source=("PLEX", "default"),
                            destination=("SIMKL", "default"), items=[{"key": "imdb:tt2", "title": "Gone"}], at=old)
    with conn:
        conn.execute("UPDATE event_groups SET acknowledged_at=1")
    apply_retention(conn=conn)
    assert conn.execute("SELECT COUNT(*) FROM event_titles").fetchone()[0] == 0


def test_cover_lookup_rejects_unsafe_ids(monkeypatch):
    from fastapi.testclient import TestClient
    from fastapi import FastAPI
    from api import metaAPI

    calls = []
    monkeypatch.setattr(metaAPI, "load_config", lambda: {"tmdb": {"api_key": "k"}})
    monkeypatch.setattr(metaAPI, "_lookup_tmdb_id", lambda *a: calls.append(a) or 42)
    app = FastAPI()
    app.include_router(metaAPI.router)
    client = TestClient(app)
    assert client.get("/art/lookup/movie?imdb=../../etc").status_code == 404
    assert calls == []
    res = client.get("/art/lookup/show?imdb=tt0000001&size=w185", follow_redirects=False)
    assert res.status_code == 307
    assert res.headers["location"] == "/art/tmdb/tv/42?fallback=2&size=w185"


def test_scoped_review_only_touches_visible_destinations(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    item = _movie(9)
    for provider in ("MDBLIST", "SIMKL"):
        rec.emit("archive:item_failures", provider=provider, feature="history", op="add",
                 items=[{"key": "tmdb:1009", "item": item, "reason": "http_500"}])
    rec.close()
    row = titles.list_titles(domain="sync", conn=conn)["items"][0]
    visible = [d for d in row["destinations"] if d["provider"] == "MDBLIST"]
    titles.acknowledge(row["id"], by="user", destinations=visible, conn=conn)
    acked = dict(conn.execute("SELECT destination_provider, acknowledged_at IS NOT NULL FROM event_groups WHERE destination_provider IS NOT NULL").fetchall())
    assert acked == {"MDBLIST": 1, "SIMKL": 0}
    assert titles.list_titles(domain="sync", attention=True, conn=conn)["total"] == 1


def test_success_records_stay_out_of_the_sync_log():
    from api.syncAPI import _slim_sync_log_obj

    assert _slim_sync_log_obj({"event": "archive:item_successes", "items": [{"key": "tmdb:1"}] * 3}) == {}


def test_repeated_failures_need_attention_once(conn):
    item = _movie(11)
    for run in ("run-1", "run-2"):
        rec = RunRecorder(lambda *a, **kw: None, run_id=run, conn=conn)
        rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
        rec.emit("archive:item_failures", provider="TRAKT", feature="history", op="add",
                 items=[{"key": "tmdb:1011", "item": item, "reason": "not_found"}])
        rec.close()
        time.sleep(1.1)
    assert titles.list_titles(domain="sync", outcome="failed", conn=conn)["total"] == 2
    attention = titles.list_titles(domain="sync", attention=True, conn=conn)
    assert attention["total"] == 1
    assert attention["items"][0]["run_id"] == "run-2"


def _sync_events(conn, run, at, *types, dst="TRAKT"):
    rows = [make_event(event_type=kind, created_at=at, run_id=run, item_key="tmdb:1011",
                       feature="history", operation="add", source_provider="PLEX", destination_provider=dst)
            for kind in types]
    assert record_events(rows, conn=conn) == len(rows)
    assert correlate(conn=conn)["ok"]


def _track_title_updates(conn):
    conn.execute("CREATE TEMP TABLE updated_titles(run_id TEXT)")
    conn.execute("CREATE TEMP TRIGGER track_updates AFTER UPDATE ON event_titles "
                 "BEGIN INSERT INTO updated_titles VALUES (NEW.run_id); END")


def _updated_runs(conn):
    return {r[0] for r in conn.execute("SELECT run_id FROM updated_titles")}


@pytest.mark.parametrize("kind", ["write_failed", "write_skipped"])
def test_repeated_syncs_leave_older_titles_untouched(conn, kind):
    for i in range(1, 8):
        _sync_events(conn, f"run-{i}", 1000 + i, kind)
    _track_title_updates(conn)
    _sync_events(conn, "run-8", 1008, kind)
    failures = kind == "write_failed"
    assert _updated_runs(conn) == ({"run-7", "run-8"} if failures else {"run-8"})
    assert titles.list_titles(domain="sync", outcome="failed" if failures else "skipped", conn=conn)["total"] == 8
    attention = titles.list_titles(domain="sync", attention=True, conn=conn)
    assert [row["run_id"] for row in attention["items"]] == (["run-8"] if failures else [])


def test_latest_failure_ties_late_events_and_recovery(conn):
    for run in ("first", "second"):
        _sync_events(conn, run, 1002, "write_failed", "unresolved_recorded")
    _sync_events(conn, "late", 1001, "write_failed")
    assert {row["run_id"] for row in titles.list_titles(attention=True, conn=conn)["items"]} == {"first", "second"}
    _sync_events(conn, "recovered", 1003, "unresolved_cleared")
    assert titles.list_titles(attention=True, conn=conn)["total"] == 0
    assert titles.list_titles(outcome="failed", conn=conn)["total"] == 3


def test_tied_status_change_can_restore_attention(conn):
    _sync_events(conn, "first", 1001, "write_failed")
    _sync_events(conn, "resolved", 1001, "unresolved_cleared")
    assert titles.list_titles(attention=True, conn=conn)["total"] == 0
    _sync_events(conn, "again", 1001, "write_failed")
    assert titles.list_titles(attention=True, conn=conn)["total"] == 2


def test_review_and_undo_still_cover_all_previous_runs(conn):
    for i in range(3):
        _sync_events(conn, f"r{i}", 1000 + i, "write_failed", "unresolved_recorded")
    tid = titles.list_titles(attention=True, conn=conn)["items"][0]["id"]
    titles.acknowledge(tid, conn=conn)
    _sync_events(conn, "r3", 1003, "write_failed", "unresolved_recorded")
    assert titles.list_titles(review="reviewed", conn=conn)["total"] == 4
    titles.acknowledge(tid, undo=True, conn=conn)
    assert titles.list_titles(review="reviewed", conn=conn)["total"] == 0
    assert [row["run_id"] for row in titles.list_titles(attention=True, conn=conn)["items"]] == ["r3"]


def test_trimming_only_refreshes_titles_that_lost_events(conn, monkeypatch):
    from cw_platform.event_archive import retention

    monkeypatch.setattr(retention, "THREAD_EVENT_CAP", 3)
    for i in range(4):
        _sync_events(conn, f"r{i}", 1000 + i, "write_failed")
    _sync_events(conn, "r0", 1000, "write_skipped", dst="SIMKL")
    _track_title_updates(conn)
    assert apply_retention(conn=conn, now=1010)["trimmed_threads"] == 1
    assert _updated_runs(conn) == {"r0"}
    row = titles.list_titles(run_id="r0", conn=conn)["items"][0]
    assert row["status"] == "skipped"
    assert [d["provider"] for d in row["destinations"]] == ["SIMKL"]


def test_mark_all_reviewed_follows_filters_and_scope(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    for n, provider in ((21, "MDBLIST"), (22, "SIMKL"), (23, "MDBLIST")):
        rec.emit("archive:item_failures", provider=provider, feature="history", op="add",
                 items=[{"key": f"tmdb:{1000 + n}", "item": _movie(n), "reason": "http_500"}])
    rec.close()
    assert titles.list_titles(domain="sync", attention=True, conn=conn)["total"] == 3
    only_simkl = lambda row: row.get("destination_provider") in (None, "SIMKL")
    res = titles.acknowledge_matching(domain="sync", destination="mdblist", row_filter=only_simkl, by="user", conn=conn)
    assert res == {"ok": True, "titles": 0, "groups": 0, "group_ids": []}
    res = titles.acknowledge_matching(domain="sync", destination="mdblist", by="admin", conn=conn)
    assert res["titles"] == 2
    left = titles.list_titles(domain="sync", attention=True, conn=conn)
    assert [d["provider"] for d in left["items"][0]["destinations"]] == ["SIMKL"]
    assert left["total"] == 1


def test_cover_lookup_cache_uses_one_fixed_file(monkeypatch, tmp_path):
    from api import metaAPI

    calls = []
    monkeypatch.setattr(metaAPI, "_env", lambda: (None, tmp_path, lambda: {}))
    monkeypatch.setattr(metaAPI, "_LOOKUP_CACHE", None)
    monkeypatch.setattr(metaAPI, "_tmdb_get_json", lambda url, params, timeout: calls.append(url) or {"movie_results": [{"id": 77}]})
    assert metaAPI._lookup_tmdb_id("k", "movie", "imdb", "tt0000001") == 77
    assert metaAPI._lookup_tmdb_id("k", "movie", "imdb", "tt0000001") == 77
    assert len(calls) == 1
    assert [p.name for p in tmp_path.iterdir()] == ["tmdb_find.json"]
    monkeypatch.setattr(metaAPI, "_tmdb_get_json", lambda url, params, timeout: calls.append(url) or {"movie_results": []})
    assert metaAPI._lookup_tmdb_id("k", "movie", "imdb", "tt0000002") is None
    assert metaAPI._lookup_tmdb_id("k", "movie", "imdb", "tt0000002") is None
    assert len(calls) == 2


def test_episode_cover_lookup_uses_the_show_of_the_episode(monkeypatch, tmp_path):
    from api import metaAPI

    found = {"tv_results": [{"id": 5}], "tv_episode_results": [{"id": 900, "show_id": 88}]}
    monkeypatch.setattr(metaAPI, "_env", lambda: (None, tmp_path, lambda: {}))
    monkeypatch.setattr(metaAPI, "_LOOKUP_CACHE", None)
    monkeypatch.setattr(metaAPI, "_tmdb_get_json", lambda url, params, timeout: found)
    assert metaAPI._lookup_tmdb_id("k", "tv", "tvdb", "123", True) == 88
    assert metaAPI._lookup_tmdb_id("k", "tv", "tvdb", "123") == 5

def _at(hour: int, minute: int = 0, days: int = 0) -> int:
    t = time.localtime()
    return int(time.mktime((t.tm_year, t.tm_mon, t.tm_mday + days, hour, minute, 0, 0, 0, -1)))


def _watch(event_type, at, session, progress, dst="TRAKT"):
    from cw_platform.event_archive import scrobble_recorder

    scrobble_recorder.record(event_type=event_type, source_provider="PLEX", destination_provider=dst,
                             ids={"imdb": "tt38934465"}, media_type="episode", title="VisionQuest", season=1, episode=2,
                             progress=progress, session_key=session, created_at=at)


def test_watching_sessions_on_one_day_share_a_row(conn):
    for n, (hour, progress) in enumerate(((10, 32), (11, 51), (12, 14)), start=1):
        for dst in ("TRAKT", "SIMKL"):
            _watch("scrobble_started", _at(hour), f"s{n}", progress, dst)
    page = titles.list_titles(domain="scrobble", conn=conn)
    assert page["total"] == 1
    row = page["items"][0]
    assert (row["sessions"], row["progress"]) == (3, "14")
    detail = titles.get_title(row["id"], conn=conn)
    assert detail is not None
    assert [s["progress"] for s in detail["session_list"]] == [14, 51, 32]


def test_new_play_after_a_finished_one_gets_its_own_row(conn):
    _watch("scrobble_started", _at(9), "s1", 5)
    _watch("scrobble_completed", _at(10), "s1", 96)
    _watch("scrobble_started", _at(20), "s2", 3)
    page = titles.list_titles(domain="scrobble", conn=conn)
    assert page["total"] == 2
    assert [r["sessions"] for r in page["items"]] == [1, 1]


def test_session_past_midnight_stays_on_its_row(conn):
    _watch("scrobble_started", _at(23, 50, days=-1), "s1", 10)
    _watch("scrobble_completed", _at(0, 20), "s1", 95)
    assert titles.list_titles(domain="scrobble", conn=conn)["total"] == 1


def test_existing_watching_rows_are_regrouped_once(conn, monkeypatch):
    for n, hour in enumerate((10, 11), start=1):
        _watch("scrobble_started", _at(hour), f"s{n}", 20)
    assert titles.list_titles(domain="scrobble", conn=conn)["total"] == 1
    conn.execute("UPDATE local_meta SET value_int=1 WHERE key=?", (titles.TITLES_META,))
    conn.commit()
    started = []
    monkeypatch.setattr(titles, "start_backfill", lambda: started.append(1) or True)
    assert titles.ensure_ready(conn) is False
    assert started == [1]
    assert conn.execute("SELECT COUNT(*) FROM event_titles WHERE domain='scrobble'").fetchone()[0] == 0
    titles.backfill(conn)
    assert titles.list_titles(domain="scrobble", conn=conn)["total"] == 1
    assert titles.backfill_pending(conn) is False


def test_attention_count_ignores_the_quick_filter(conn):
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="history")
    _write(rec, [_movie(31)], dst="TRAKT", feature="collection")
    rec.emit("archive:item_failures", provider="SIMKL", feature="history", op="add",
             items=[{"key": "tmdb:1032", "item": _movie(32), "reason": "http_500"}])
    rec.close()
    page = titles.list_titles(domain="sync", what="collection", conn=conn)
    assert [r["title"] for r in page["items"]] == ["Movie 31"]
    assert page["attention_total"] == 1
    assert titles.list_titles(domain="sync", destination="trakt", conn=conn)["attention_total"] == 0


class _Dest:
    def __init__(self, reply):
        self.reply = reply

    def add(self, cfg, items, *, feature, dry_run=False):
        return self.reply(items)


@pytest.mark.parametrize("reply, rows", [
    (lambda items: {"ok": True, "confirmed_keys": [f"tmdb:{i['ids']['tmdb']}" for i in items]}, 3),
    (lambda items: {"ok": True, "count": len(items)}, 3),
    (lambda items: {"ok": True, "confirmed_keys": ["other:1", "other:2", "other:3"], "confirmed": len(items)}, 0),
    (lambda items: {"ok": True, "count": len(items) - 1}, 0),
    (lambda items: {"ok": True, "count": len(items), "unresolved": [{"item": items[0], "reason": "not_found"}]}, 0),
], ids=["keys", "count only", "unmatched keys", "partial count", "unresolved"])
def test_every_provider_reply_shape_reaches_titles(conn, monkeypatch, reply, rows):
    monkeypatch.setattr(_applier, "record_unresolved", lambda *a, **kw: {})
    monkeypatch.setattr(_applier._unresolved_mod, "clear_superseded_keys", lambda *a, **kw: None)
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-1", conn=conn)
    rec.emit("feature:start", src="PLEX", dst="TRAKT", feature="watchlist")
    _applier.apply_add(dst_ops=_Dest(reply), cfg={}, dst_name="TRAKT", feature="watchlist",
                       items=[_movie(n) for n in range(3)], dry_run=False, emit=rec.emit,
                       dbg=lambda *a, **kw: None, chunk_size=100, chunk_pause_ms=0)
    rec.close()
    ok = [r for r in titles.list_titles(domain="sync", conn=conn)["items"]
          if any(d["state"] == "ok" for d in r["destinations"])]
    assert len(ok) == rows


def test_rewatch_window_skips_show_the_window_they_used(conn):
    from cw_platform.event_archive import groups, scrobble_recorder

    now = int(time.time())
    scrobble_recorder.record(event_type="scrobble_skipped", source_provider="PLEX", destination_provider="CROSSWATCH",
                             ids={"tmdb": "949"}, media_type="movie", title="Heat", year=1995, progress=98,
                             session_key="s1", created_at=now, reason_code="rewatch_window", reason="rewatch_window:24",
                             status="skipped")
    rec = RunRecorder(lambda *a, **kw: None, run_id="run-w", conn=conn)
    rec.emit("feature:start", src="TRAKT", dst="CROSSWATCH", feature="history")
    rec.emit("history:skipped", provider="CROSSWATCH", destination_instance="default", feature="history", op="add",
             reason="rewatch_window", count=1, items=[{**_movie(9), "watched_at": "2026-03-01T21:00:00Z"}], rewatch_window_hours=1)
    rec.close()
    correlate(conn=conn)

    watched = titles.list_titles(domain="scrobble", conn=conn)["items"][0]
    dest = next(d for d in watched["destinations"] if d["provider"] == "CROSSWATCH")
    assert dest["reason_label"] == "Same watch within 24 hours"
    assert "within 24 hours of this one" in dest["reason_message"]
    synced = titles.list_titles(domain="sync", conn=conn)["items"][0]
    dest = next(d for d in synced["destinations"] if d["provider"] == "CROSSWATCH")
    assert dest["reason_label"] == "Same watch within 1 hour"

    rows = groups.list_groups(conn=conn, visibility="all")["items"]
    skipped = [row for row in rows if row.get("reason_code") == "rewatch_window"]
    assert skipped and all(row["reason_label"] in ("Same watch within 24 hours", "Same watch within 1 hour") for row in skipped)
    scrobble = next(row for row in skipped if row.get("domain") == "scrobble")
    assert "Same watch within 24 hours" in (scrobble.get("summary") or "")
