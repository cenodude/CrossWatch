# tests/test_event_run_routes.py
# CrossWatch - Sync run thread summaries name their pair routes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import pytest

from cw_platform.event_archive.groups import _summarize, run_route_endpoints


def _plan(src, dst, si="default", di="default", feature="watchlist"):
    return {"event_type": "plan_created", "feature": feature, "pair_key": "-".join(sorted((src, dst))),
            "source_provider": src, "source_instance": si, "destination_provider": dst, "destination_instance": di}


def _run(*plans, errors=0):
    return [{"event_type": "sync_run_started"}, *plans, {"event_type": "sync_run_finished", "detail": {"errors": errors}}]


def test_one_way_and_two_way_routes():
    events = _run(_plan("PLEX", "TRAKT"), _plan("SIMKL", "TRAKT"), _plan("TRAKT", "SIMKL"))
    assert _summarize("completed", events, "", "", "", "") == (
        "Sync run completed successfully, PLEX → TRAKT · SIMKL ⇄ TRAKT (Watchlist)"
    )


def test_instances_shown_when_not_default():
    events = _run(_plan("PLEX", "TRAKT", si="home"))
    assert _summarize("completed", events, "", "", "", "").endswith("PLEX home → TRAKT (Watchlist)")


def test_same_source_is_grouped():
    events = _run(*[_plan("PLEX", d) for d in ("MDBLIST", "SIMKL", "TRAKT")], _plan("EMBY", "TRAKT"))
    assert _summarize("completed", events, "", "", "", "").endswith("PLEX → MDBLIST, SIMKL, TRAKT · EMBY → TRAKT (Watchlist)")


def test_many_routes_are_capped():
    events = _run(*[_plan(p, "TRAKT") for p in ("PLEX", "EMBY", "JELLYFIN", "SIMKL", "MDBLIST")],
                  *[_plan("PLEX", d) for d in ("SIMKL", "MDBLIST", "ANILIST", "FLOPPY")])
    assert _summarize("completed", events, "", "", "", "").endswith(
        "PLEX → TRAKT, SIMKL, MDBLIST +2 more · EMBY → TRAKT · JELLYFIN → TRAKT +2 more (Watchlist)"
    )


def test_errors_keep_routes():
    events = _run(_plan("PLEX", "TRAKT"), errors=2)
    assert _summarize("failed", events, "", "", "", "") == "Sync run completed with errors, 2 errors, PLEX → TRAKT"


def test_sync_users_shown_by_name():
    carmen = {**_plan("PLEX", "SILO", si="default~176467484", di="default~62310e3f", feature="history"), "detail": {"sync_user": "Carmen"}}
    owner = {**_plan("PLEX", "SILO", si="default~1", di="default~4b5eadfa", feature="history"), "detail": {"sync_user": "Owner"}}
    assert _summarize("completed", _run(carmen, owner), "", "", "", "") == (
        "Sync run completed successfully, PLEX → SILO (Carmen, Owner) (History)"
    )


def test_recorder_tags_pair_events_with_sync_user():
    from cw_platform.event_archive.recorder import RunRecorder

    rec = RunRecorder(lambda *a, **k: None, run_id="r1")
    rec.emit("run:pair", src="PLEX", dst="SILO", sync_user="Carmen")
    rec.emit("feature:start", src="PLEX", dst="SILO", feature="history")
    rec.emit("one:plan", adds=1)
    rec.emit("run:pair", src="PLEX", dst="TRAKT")
    rec.emit("one:plan", adds=0)
    plans = [r for r in rec._buf if r["event_type"] == "plan_created"]
    assert '"sync_user": "Carmen"' in plans[0]["detail"]
    assert "sync_user" not in plans[1]["detail"]


def test_refresh_run_summaries_once(tmp_path):
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.groups import correlate, refresh_run_summaries
    from cw_platform.event_archive.recorder import make_event, record_events

    c = connect(tmp_path / "events.db")
    rows = [make_event(event_type="sync_run_started", run_id="r1", created_at=1),
            make_event(event_type="plan_created", run_id="r1", created_at=2, feature="watchlist", pair_key="PLEX-TRAKT",
                       source_provider="PLEX", destination_provider="TRAKT"),
            make_event(event_type="sync_run_finished", run_id="r1", created_at=3)]
    record_events(rows, conn=c)
    correlate(conn=c)
    with c:
        c.execute("UPDATE event_groups SET summary='old'")
    assert refresh_run_summaries(conn=c) == 1
    assert c.execute("SELECT summary FROM event_groups").fetchone()[0] == "Sync run completed successfully, PLEX → TRAKT (Watchlist)"
    with c:
        c.execute("UPDATE event_groups SET summary='old'")
    assert refresh_run_summaries(conn=c) == 0
    c.close()


def test_two_way_plan_records_both_directions_with_counts():
    from cw_platform.event_archive.recorder import RunRecorder

    rec = RunRecorder(lambda *a, **k: None, run_id="r1")
    rec.emit("two:start", a="SIMKL", b="TRAKT", feature="watchlist")
    rec.emit("two:plan", add_to_A=2, add_to_B=0, upd_to_A=0, upd_to_B=1, rem_from_A=0, rem_from_B=3)
    plans = [r for r in rec._buf if r["event_type"] == "plan_created"]
    assert [(p["source_provider"], p["destination_provider"]) for p in plans] == [("SIMKL", "TRAKT"), ("TRAKT", "SIMKL")]
    assert '"adds": 0' in plans[0]["detail"] and '"removes": 3' in plans[0]["detail"] and '"updates": 1' in plans[0]["detail"]
    assert '"adds": 2' in plans[1]["detail"]


def test_plan_only_thread_names_its_counts():
    plans = [{**_plan("SIMKL", "TRAKT"), "detail": {"adds": 0, "removes": 3, "updates": 1}},
             {**_plan("TRAKT", "SIMKL"), "detail": {"adds": 2, "removes": 0, "updates": 0}}]
    assert _summarize("completed", plans, "watchlist", "", "", "") == "SIMKL ⇄ TRAKT, Watchlist plan, 2 to add, 3 to remove, 1 to update"
    empty = [{**_plan("PLEX", "TRAKT"), "detail": {"adds": 0, "removes": 0, "updates": 0}}]
    assert _summarize("completed", empty, "watchlist", "TRAKT", "", "") == "PLEX → TRAKT, Watchlist aligned, no changes needed"


def test_quiet_runs_list_their_pairs(tmp_path):
    from cw_platform.event_archive.activity import Scope, day_runs
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.recorder import make_event, record_events, record_run_started

    c = connect(tmp_path / "events.db")
    record_run_started("r1", started_at=1000, conn=c)
    record_events([make_event(event_type="plan_created", run_id="r1", created_at=1001, feature="watchlist",
                              source_provider="PLEX", destination_provider="TRAKT", destination_instance="TRAKT-P01")], conn=c)
    run = day_runs(since=0, until=2000, conn=c)["runs"][0]
    assert run["pair_rows"] == []
    assert run["plans"] == [{"feature": "watchlist", "src_provider": "PLEX", "src_instance": "default",
                             "dst_provider": "TRAKT", "dst_instance": "trakt-p01"}]
    assert day_runs(since=0, until=2000, scope=Scope(unrestricted=False, pair_ids=["p1"]), conn=c)["runs"] == []
    c.close()


def test_a_last_run_names_the_features_that_finished(tmp_path):
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.recorder import RunRecorder
    from cw_platform.event_archive.run_scope import pair_last_runs

    c = connect(tmp_path / "events.db")

    def ran(run, *steps, cancelled=False, end_of_run="run:done"):
        rec = RunRecorder(lambda *a, **k: None, run_id=run, conn=c)
        for step in steps:
            if step == "pair":
                rec.emit("run:pair", pair_id="p1", src="TRAKT", dst="SIMKL")
            elif step == "skip":
                rec.emit("pair:skip", pair_id="p1", src="TRAKT", dst="SIMKL", reason="provider_down")
            else:
                feature, end = step.split(":")
                rec.emit("run:feature", pair_id="p1", feature=feature)
                if end == "unsupported":
                    rec.emit("feature:unsupported", feature=feature)
                rec.emit("feature:error" if end == "error" else "feature:completed", feature=feature)
        rec.emit(end_of_run, pairs=1, cancelled=cancelled)
        row = pair_last_runs(["p1"], conn=c)["p1"]
        return row["status"], row["done"]

    assert ran("r1", "pair", "watchlist:ok", "history:error") == ("failed", ("watchlist",))
    assert ran("r2", "pair", "watchlist:error", "history:ok") == ("failed", ("history",))
    assert ran("r3", "pair", "watchlist:ok", "pair", "watchlist:error") == ("failed", ())
    assert ran("r4", "pair", "watchlist:ok", "pair", "skip") == ("failed", ())
    assert ran("r5", "pair", "watchlist:ok", cancelled=True) == ("cancelled", ())
    assert ran("r6", "pair", "watchlist:unsupported", "history:ok") == ("ok", ("history",))
    assert ran("r7", "pair", "watchlist:ok", "history:error", end_of_run="run:failed") == ("failed", ())
    c.close()


def test_every_pair_that_ran_gets_a_last_run(tmp_path):
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.recorder import RunRecorder
    from cw_platform.event_archive.run_scope import pair_last_runs

    c = connect(tmp_path / "events.db")
    rec = RunRecorder(lambda *a, **k: None, run_id="r1", conn=c)
    rec.emit("run:start", mode="sync")
    rec.emit("run:pair", pair_id="p1", src="PLEX", dst="TRAKT")
    rec.emit("run:feature", pair_id="p1", feature="history")
    rec._bump_pair_stats(src="PLEX", dst="TRAKT", added=1200, removed=2)
    rec.emit("run:pair", pair_id="p2", src="PLEX", dst="SIMKL")
    rec.emit("run:pair", pair_id="p3", src="TRAKT", dst="SIMKL")
    rec.emit("feature:error", src="TRAKT", dst="SIMKL", feature="ratings", error="boom")
    rec.emit("pair:skip", pair_id="p5", src="PLEX", dst="EMBY", reason="same_provider_instance")
    rec.emit("run:pair", pair_id="p6", src="PLEX", dst="TRAKT")
    rec.emit("pair:skip", pair_id="p6", src="PLEX", dst="TRAKT", reason="provider_down")
    rec.emit("run:done", pairs=3)
    runs = pair_last_runs(["p1", "p2", "p3", "p4"], conn=c)
    assert runs["p1"]["added"] == 1200 and runs["p1"]["removed"] == 2 and runs["p1"]["status"] == "ok"
    assert runs["p2"]["added"] == 0 and runs["p2"]["status"] == "ok" and runs["p2"]["finished_at"] > 0
    assert runs["p3"]["status"] == "failed" and runs["p3"]["errors"] == 1
    assert "p4" not in runs and "p5" not in pair_last_runs(["p5"], conn=c)
    assert pair_last_runs(["p6"], conn=c)["p6"]["status"] == "failed"
    rec2 = RunRecorder(lambda *a, **k: None, run_id="r2", conn=c)
    rec2.emit("run:pair", pair_id="p2", src="PLEX", dst="SIMKL")
    rec2.emit("run:pair", pair_id="p1", src="PLEX", dst="TRAKT")
    rec2.emit("run:done", pairs=2, cancelled=True)
    runs = pair_last_runs(["p1", "p2", "p3"], conn=c)
    assert runs["p1"]["status"] == "cancelled" and runs["p1"]["added"] == 0
    assert runs["p2"]["status"] == "ok"
    assert runs["p3"]["status"] == "failed"
    c.close()


def test_route_endpoints_keep_providers_and_instances():
    routes = run_route_endpoints([_plan("PLEX", "TRAKT", si="home"), _plan("PLEX", "SIMKL", si="home"),
                                  _plan("SIMKL", "TRAKT", di="P01"), _plan("TRAKT", "SIMKL", si="P01")])
    assert routes == [
        {"source": {"provider": "PLEX", "instance": "home"},
         "destinations": [{"provider": "TRAKT", "instance": "default"}, {"provider": "SIMKL", "instance": "default"}],
         "more": 0, "both": False},
        {"source": {"provider": "SIMKL", "instance": "default"},
         "destinations": [{"provider": "TRAKT", "instance": "P01"}], "more": 0, "both": True},
    ]


def test_route_endpoints_count_hidden_destinations():
    routes = run_route_endpoints([_plan("CROSSWATCH", dst) for dst in ("PLEX", "TRAKT", "SIMKL", "EMBY")])
    assert len(routes[0]["destinations"]) == 3 and routes[0]["more"] == 1


def test_runs_keep_what_started_them(tmp_path):
    from cw_platform.event_archive.activity import Scope, day_runs
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.recorder import record_run_started
    from cw_platform.event_archive.run_scope import record_run_pairs

    c = connect(tmp_path / "events.db")
    record_run_started("r1", started_at=1000, trigger={"kind": "profile_schedule", "profile_id": "bob"}, conn=c)
    record_run_started("r1", started_at=1000, conn=c)
    record_run_started("r2", started_at=1100, trigger={"kind": "manual"}, conn=c)
    record_run_started("r3", started_at=1200, conn=c)
    runs = {run["run_id"]: run["trigger"] for run in day_runs(since=0, until=2000, conn=c)["runs"]}
    assert runs == {"r1": {"kind": "profile_schedule", "profile_id": "bob"}, "r2": {"kind": "manual"}, "r3": None}
    record_run_pairs("r1", [{"pair_id": "p1", "scope_key": "k1", "feature": "history", "pair_key": "PLEX-TRAKT",
                             "src_provider": "PLEX", "dst_provider": "TRAKT", "added": 1}], conn=c)
    scoped = day_runs(since=0, until=2000, scope=Scope(unrestricted=False, pair_ids={"p1"}, scope_keys={"k1"}), conn=c)["runs"]
    assert [run["trigger"] for run in scoped] == [{"kind": "profile_schedule", "profile_id": "bob"}]
    c.close()


@pytest.mark.parametrize("overrides,kwargs,expected", [
    ({"source": "scheduler", "scheduler_mode": "standard"}, {}, {"kind": "schedule"}),
    ({"source": "scheduler", "scheduler_mode": "profile", "profile_id": "bob"}, {}, {"kind": "profile_schedule", "profile_id": "bob"}),
    ({"source": "scheduler", "scheduler_mode": "advanced", "job_id": "j1"}, {}, {"kind": "advanced_job", "job_id": "j1"}),
    ({"source": "scheduler", "scheduler_mode": "advanced_workflow", "workflow_id": "w1", "workflow_step_id": "s1"}, {},
     {"kind": "workflow", "workflow_id": "w1", "workflow_step_id": "s1"}),
    ({"source": "scheduler_event", "scheduler_rule_id": "r1", "trigger_event": {"provider": "plex", "event": "stop", "title": "Show"}}, {},
     {"kind": "event_rule", "rule_id": "r1", "provider": "plex", "event": "stop", "title": "Show"}),
    ({"source": "tracker-import"}, {}, {"kind": "tracker_import"}),
    ({"pair_id": "p"}, {"interactive": object()}, {"kind": "interactive"}),
    ({"source": "scheduler"}, {}, {"kind": "manual"}),
    ({"pair_id": "p"}, {}, {"kind": "manual"}),
])
def test_run_trigger_comes_from_the_run_request(overrides, kwargs, expected):
    from api.syncAPI import _run_trigger

    assert _run_trigger(overrides, **kwargs) == expected


def test_run_triggers_are_named_from_config():
    from api.eventsAPI import _name_run_triggers

    profile = "22222222222242228222222222222222"
    cfg = {"user_profiles": {profile: {"label": "Bob", "instances": {}}},
           "scheduling": {"advanced": {"workflows": [{"id": "w1", "name": "Nightly"}]}}}
    runs = [{"trigger": {"kind": "profile_schedule", "profile_id": profile}}, {"trigger": {"kind": "workflow", "workflow_id": "w1"}},
            {"trigger": {"kind": "event_rule", "title": "Show"}}, {"trigger": {"kind": "advanced_job", "job_id": "j1"}}, {"trigger": None}]
    _name_run_triggers(cfg, runs)
    assert [(run["trigger"] or {}).get("name") for run in runs] == ["Bob", "Nightly", "Show", None, None]

