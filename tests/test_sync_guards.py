# tests/test_sync_guards.py
# CrossWatch - Sync guard reporting checks
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from typing import Any

import pytest

from cw_platform.event_archive.activity import Scope, _run_guards
from cw_platform.event_archive.db import connect
from cw_platform.event_archive.recorder import RunRecorder
from cw_platform.orchestrator._guards import GUARD_EVENT, GuardCollector, upsert_guard
from cw_platform.orchestrator._pairs_massdelete import maybe_block_mass_delete
from cw_platform.orchestrator.facade import Orchestrator
from services.analyzer_guards import last_run_guards
from services.interactive_sync_report import SyncReport
from services.run_summary import scoped_summary
from tests.test_orchestrator_oneway_watchlist import FakeOps

MOVIE = {"type": "movie", "title": "Street Fighter", "year": 2026, "ids": {"imdb": "tt01"}}
OTHER = {"type": "movie", "title": "Other", "year": 2020, "ids": {"imdb": "tt02"}}


def _collector() -> tuple[GuardCollector, list[tuple[str, dict[str, Any]]]]:
    seen: list[tuple[str, dict[str, Any]]] = []
    collector = GuardCollector(lambda event, **fields: seen.append((event, fields)))
    collector.emit("run:pair", pair_id="p1", src="WETRAKR", dst="TRAKT", src_instance="default", dst_instance="default", mode="one-way")
    collector.emit("run:feature", pair_id="p1", feature="watchlist")
    collector.emit("feature:start", src="WETRAKR", dst="TRAKT", feature="watchlist")
    return collector, seen


def test_mass_delete_guard_is_reported_with_route_and_titles() -> None:
    collector, seen = _collector()

    kept = maybe_block_mass_delete([MOVIE], 9, allow_mass_delete=False, suspect_ratio=0.10,
                                   emit=collector.emit, dbg=lambda *_a, **_k: None, dst_name="TRAKT", feature="watchlist")

    assert kept == []
    record = next(fields for event, fields in seen if event == GUARD_EVENT)
    assert record["guard"] == "mass_delete"
    assert (record["src"], record["dst"], record["provider"], record["feature"]) == ("WETRAKR", "TRAKT", "TRAKT", "watchlist")
    assert (record["count"], record["limit"], record["baseline"], record["pair_id"]) == (1, 0, 9, "p1")
    assert record["titles"] == ["Street Fighter (2026)"]
    assert collector.summary()["guarded"] == 1


def test_other_skipped_writes_are_not_guards() -> None:
    collector, seen = _collector()

    collector.emit("writes:skipped", feature="history", reason="group: missing episodes")
    collector.emit("writes:skipped", dst="TRAKT", feature="watchlist", reason="provider_down", op="remove", count=2)

    guards = [fields for event, fields in seen if event == GUARD_EVENT]
    assert [(g["guard"], g["provider"], g["count"]) for g in guards] == [("target_down", "TRAKT", 2)]


def test_recorder_stores_one_guard_event_with_titles() -> None:
    conn = connect(":memory:")
    recorder = RunRecorder(lambda *_a, **_k: None, run_id="run-1", conn=conn)
    collector = GuardCollector(recorder.emit)
    collector.emit("run:pair", pair_id="p1", src="WETRAKR", dst="TRAKT", src_instance="default", dst_instance="default", mode="one-way")
    collector.emit("feature:start", src="WETRAKR", dst="TRAKT", feature="watchlist")
    collector.emit("one:plan", src="WETRAKR", dst="TRAKT", feature="watchlist", adds=0, removes=0, updates=0)
    collector.emit("mass_delete:blocked", dst="TRAKT", feature="watchlist", attempted=1, baseline=9, threshold=0, titles=["Street Fighter (2026)"])
    recorder.close()

    rows = conn.execute("SELECT * FROM events WHERE event_type='guard_triggered'").fetchall()
    assert len(rows) == 1
    row = rows[0]
    assert (row["source_provider"], row["destination_provider"], row["reason_code"], row["severity"]) == ("WETRAKR", "TRAKT", "mass_delete", "warn")
    detail = json.loads(row["detail"])
    assert detail["titles"] == ["Street Fighter (2026)"] and detail["pair_id"] == "p1"

    guards = last_run_guards([{"id": "p1", "source": "WETRAKR", "target": "TRAKT"}], conn=conn)
    assert [(g["guard"], g["run_id"], g["count"]) for g in guards] == [("mass_delete", "run-1", 1)]
    assert last_run_guards([{"id": "p2", "source": "SIMKL", "target": "TRAKT"}], conn=conn) == []


def test_interactive_report_lists_guards_instead_of_a_generic_notice() -> None:
    report = SyncReport()
    report.event({"event": "mass_delete:blocked", "dst": "TRAKT", "feature": "watchlist", "attempted": 1})
    report.event({"event": GUARD_EVENT, "guard": "mass_delete", "provider": "TRAKT", "feature": "watchlist", "count": 1})

    assert report.notices == {}
    assert [g["guard"] for g in report.guards] == ["mass_delete"]


def test_one_way_run_returns_the_guard_it_triggered(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    src = FakeOps("WETRAKR", {"imdb:tt01": dict(MOVIE), "imdb:tt02": dict(OTHER)})
    dst = FakeOps("TRAKT", {"imdb:tt01": dict(MOVIE), "imdb:tt02": dict(OTHER)})
    monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: {"WETRAKR": src, "TRAKT": dst})
    monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda _cfg, _name: True)
    cfg = {
        "runtime": {"debug": False, "snapshot_ttl_sec": 0, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": True, "include_observed_deletes": True, "allow_mass_delete": False},
        "pairs": [{"id": "p1", "enabled": True, "source": "WETRAKR", "target": "TRAKT", "mode": "one-way", "feature": "watchlist",
                   "features": {"watchlist": {"enable": True, "add": True, "remove": True}}}],
    }
    lines: list[str] = []
    orch = Orchestrator(cfg, on_progress=lines.append)
    assert orch.run().get("guarded") == 0
    completed = [json.loads(line) for line in lines if '"feature:completed"' in line]
    assert [(e["pair_id"], e["feature"]) for e in completed] == [("p1", "watchlist")]
    lines.clear()

    src.index.pop("imdb:tt01")
    result = orch.run()

    assert dst.remove_calls == []
    assert any('"guard:triggered"' in line for line in lines)
    assert result["guarded"] == 1
    guard = result["guards"][0]
    assert (guard["guard"], guard["provider"], guard["feature"], guard["count"], guard["pair_id"]) == ("mass_delete", "TRAKT", "watchlist", 1, "p1")


def _start(collector: GuardCollector, pair_id: str, src: str, dst: str, feature: str, instance: str = "default") -> None:
    collector.emit("run:pair", pair_id=pair_id, src=src, dst=dst, src_instance=instance, dst_instance="default", mode="one-way")
    collector.emit("run:feature", pair_id=pair_id, feature=feature)
    if feature != "playlists":
        collector.emit("feature:start", src=src, dst=dst, feature=feature)
        collector.emit("one:plan", src=src, dst=dst, feature=feature, adds=0, removes=0, updates=0)


def _blocked(collector: GuardCollector, pair_id: str, title: str, *, src: str = "WETRAKR", dst: str = "TRAKT",
             feature: str = "watchlist", target: str | None = None, instance: str = "default") -> None:
    _start(collector, pair_id, src, dst, feature, instance)
    maybe_block_mass_delete([{"type": "movie", "title": title, "year": 2026}], 9, allow_mass_delete=False, suspect_ratio=0.10,
                            emit=collector.emit, dbg=lambda *_a, **_k: None, dst_name=dst, feature=feature, target=target)


def _clean(collector: GuardCollector, pair_id: str, *, src: str = "WETRAKR", dst: str = "TRAKT", feature: str = "watchlist") -> None:
    _start(collector, pair_id, src, dst, feature)
    collector.emit("feature:completed", pair_id=pair_id, src=src, dst=dst, feature=feature)


def _run(conn: Any, run_id: str, *steps: Any) -> None:
    recorder = RunRecorder(lambda *_a, **_k: None, run_id=run_id, conn=conn)
    collector = GuardCollector(recorder.emit)
    for step in steps:
        step(collector)
    recorder.close()


def test_pairs_with_the_same_endpoints_keep_separate_guards() -> None:
    collector, _seen = _collector()
    _blocked(collector, "p1", "First")
    _blocked(collector, "p2", "Second")

    assert [(g["pair_id"], g["count"], g["titles"]) for g in collector.records] == [("p1", 1, ["First (2026)"]), ("p2", 1, ["Second (2026)"])]


def test_repeated_guards_merge_the_same_way_everywhere() -> None:
    seen: list[tuple[str, dict[str, Any]]] = []
    collector = GuardCollector(lambda event, **fields: seen.append((event, fields)))
    _blocked(collector, "p1", "First", target="List A")
    _blocked(collector, "p1", "Second", target="List A")
    _blocked(collector, "p1", "Third", target="List B")

    emitted = [fields for event, fields in seen if event == GUARD_EVENT]
    plan: list[dict[str, Any]] = []
    for record in emitted:
        upsert_guard(plan, record)
    assert [(g["target"], g["count"], g["titles"]) for g in collector.records] == [
        ("List A", 2, ["First (2026)", "Second (2026)"]), ("List B", 1, ["Third (2026)"])]
    assert plan == collector.records


def test_same_provider_guard_keeps_the_affected_instance() -> None:
    conn = connect(":memory:")
    recorder = RunRecorder(lambda *_a, **_k: None, run_id="run-1", conn=conn)
    collector = GuardCollector(recorder.emit)
    collector.emit("run:pair", pair_id="p1", src="PLEX", dst="PLEX", src_instance="home", dst_instance="remote", mode="two-way")
    collector.emit("two:start", a="PLEX", b="PLEX", feature="history")
    collector.emit("snapshot:suspect", provider="PLEX", instance="home", feature="history", prev_count=50, cur_count=0)
    collector.emit("mass_delete:blocked", dst="PLEX", instance="home", feature="history", attempted=3, baseline=20, threshold=2)
    recorder.close()

    assert {(g["guard"], g["provider_instance"]) for g in collector.records} == {("drop_guard", "home"), ("mass_delete", "home")}
    rows = {row["reason_code"]: row for row in conn.execute("SELECT * FROM events WHERE event_type='guard_triggered'")}
    assert (rows["drop_guard"]["source_instance"], rows["drop_guard"]["destination_instance"]) == ("home", "remote")
    assert (rows["mass_delete"]["source_instance"], rows["mass_delete"]["destination_instance"]) == ("remote", "home")


def test_run_finished_event_does_not_carry_guard_titles() -> None:
    conn = connect(":memory:")
    recorder = RunRecorder(lambda *_a, **_k: None, run_id="run-1", conn=conn)
    collector = GuardCollector(recorder.emit)
    _blocked(collector, "p1", "Secret Title")
    collector.emit("run:done", pairs=1, guarded=len(collector.records))
    recorder.close()

    detail = conn.execute("SELECT detail FROM events WHERE event_type='sync_run_finished'").fetchone()["detail"]
    assert "Secret Title" not in detail and json.loads(detail)["guarded"] == 1
    assert conn.execute("SELECT pair_key FROM events WHERE event_type='guard_triggered'").fetchone()["pair_key"] == "TRAKT-WETRAKR"


def test_analyzer_shows_a_guard_until_the_same_pair_runs_cleanly() -> None:
    conn = connect(":memory:")
    pair = {"id": "p1", "source": "WETRAKR", "target": "TRAKT"}
    _run(conn, "run-1", lambda c: _blocked(c, "p1", "Kept"))
    _run(conn, "run-2", lambda c: _clean(c, "p2", feature="ratings"), lambda c: _clean(c, "p3"))
    for n in range(5):
        _run(conn, f"other-{n}", lambda c: _clean(c, "p2"))
    assert [(g["run_id"], g["titles"]) for g in last_run_guards([pair], conn=conn)] == [("run-1", ["Kept (2026)"])]

    _run(conn, "run-3", lambda c: _clean(c, "p1"))
    assert last_run_guards([pair], conn=conn) == []


def test_playlist_guard_clears_after_a_clean_playlist_run() -> None:
    conn = connect(":memory:")
    pair = {"id": "p1", "source": "WETRAKR", "target": "TRAKT"}
    _run(conn, "run-1", lambda c: _blocked(c, "p1", "Fav", feature="playlists", target="Favourites"))
    assert [(g["feature"], g["target"]) for g in last_run_guards([pair], conn=conn)] == [("playlists", "Favourites")]

    _run(conn, "run-2", lambda c: _clean(c, "p1", feature="playlists"))
    assert last_run_guards([pair], conn=conn) == []


def test_only_completed_features_clear_their_guard() -> None:
    conn = connect(":memory:")
    pair = {"id": "p1", "source": "WETRAKR", "target": "TRAKT"}
    _run(conn, "run-1", lambda c: _blocked(c, "p1", "Kept"))

    _run(conn, "run-2", lambda c: _start(c, "p1", "WETRAKR", "TRAKT", "watchlist"),
         lambda c: c.emit("feature:error", src="WETRAKR", dst="TRAKT", feature="watchlist", error="read failed"))
    assert len(last_run_guards([pair], conn=conn)) == 1

    _run(conn, "run-3", lambda c: _start(c, "p1", "WETRAKR", "TRAKT", "watchlist"),
         lambda c: c.emit("feature:unsupported", src="WETRAKR", dst="TRAKT", feature="watchlist"),
         lambda c: c.emit("feature:completed", pair_id="p1", src="WETRAKR", dst="TRAKT", feature="watchlist"))
    assert len(last_run_guards([pair], conn=conn)) == 1

    _run(conn, "run-4", lambda c: _start(c, "p1", "WETRAKR", "TRAKT", "watchlist"),
         lambda c: c.emit("feature:cancelled", src="WETRAKR", dst="TRAKT", feature="watchlist"),
         lambda c: c.emit("run:done", pairs=1, cancelled=True, guarded=0))
    assert len(last_run_guards([pair], conn=conn)) == 1

    _run(conn, "run-5", lambda c: _clean(c, "p1"), lambda c: c.emit("run:done", pairs=2, cancelled=True, guarded=0))
    assert last_run_guards([pair], conn=conn) == []


def test_guards_from_old_pair_endpoints_are_not_shown() -> None:
    conn = connect(":memory:")
    _run(conn, "run-1", lambda c: _blocked(c, "p1", "Alice Title", instance="alice"))
    moved = {"id": "p1", "source": "WETRAKR", "source_instance": "bob", "target": "TRAKT"}
    old = {"id": "p1", "source": "WETRAKR", "source_instance": "alice", "target": "TRAKT"}
    assert last_run_guards([moved], conn=conn) == []
    assert len(last_run_guards([old, dict(old)], conn=conn)) == 1

    guard = {"pair_id": "p1", "guard": "mass_delete", "src": "WETRAKR", "src_instance": "alice", "dst": "TRAKT", "dst_instance": "default"}
    out = scoped_summary({"guards": [guard]}, [moved], scope="__default__", global_progress=True, merge=lambda *_a, **_k: None)
    assert out["guards"] == [] and out["guarded"] == 0


def test_scoped_views_only_get_their_own_guards() -> None:
    guards = [{"pair_id": "alice", "guard": "mass_delete", "src": "WETRAKR", "dst": "TRAKT"},
              {"pair_id": "bob", "guard": "drop_guard", "src": "SIMKL", "dst": "TRAKT"}]
    out = scoped_summary({"guards": guards}, [{"id": "alice", "source": "WETRAKR", "target": "TRAKT"}], scope="__default__",
                         global_progress=True, merge=lambda *_a, **_k: None)
    assert out["guarded"] == 1 and out["guards"][0]["pair_id"] == "alice"

    conn = connect(":memory:")
    _run(conn, "run-1", lambda c: _clean(c, "alice"), lambda c: _blocked(c, "bob", "Bob Title", src="SIMKL"))
    alice = Scope(unrestricted=False, pair_ids=["alice"], scope_keys=["TRAKT:default|WETRAKR:default"])
    bob = Scope(unrestricted=False, pair_ids=["bob"], scope_keys=["SIMKL:default|TRAKT:default"])
    assert _run_guards(conn, ["run-1"], alice) == {}
    assert _run_guards(conn, ["run-1"], bob) == {"run-1": 1}
    assert _run_guards(conn, ["run-1"], Scope(unrestricted=True)) == {"run-1": 1}
