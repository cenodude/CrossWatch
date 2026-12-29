# tests/test_interactive_sync_report.py
# CrossWatch - Interactive Sync Completion Report Tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
import json

import pytest

from cw_platform.orchestrator._interactive import InteractivePlan
from services.interactive_sync import Session
from services.interactive_sync_report import COUNTERS, SyncReport
from test_interactive_sync import api_client, run
from test_interactive_sync_features import FEATURES, feature_item, feature_setup


@pytest.mark.parametrize("state", ["complete", "skipped"])
def test_status_summary_survives_session_and_report_without_creating_attention(state):
    session = Session(pair_id="p1", owner="local")
    summary = dict(pair_id="p1", state=state, src="TRAKT", dst="WETRAKR", matched=12, updated=0, unchanged=12)
    session.plan.status_mappings.append(summary)
    assert session.public()["status_mappings"] == [summary]
    collector = SyncReport()
    collector.event(dict(event="status_mapping:start", **{**summary, "state": "checking"}))
    collector.event(dict(event="status_mapping:skip" if state == "skipped" else "status_mapping:done", **summary))
    report = collector.finish(session, InteractivePlan(preview=False), {"ok": True})
    assert report["status_mappings"] == [summary]
    assert report["outcome"] == "success" and report["notices"] == []
    assert report["totals"]["updated"] == 0


@pytest.mark.parametrize("feature", FEATURES)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_report_uses_actual_selected_execution_results(config_base, monkeypatch, feature, mode):
    cfg, src, dst = feature_setup(config_base, monkeypatch, feature,
                                  [feature_item(feature, 1), feature_item(feature, 2)], [], mode)
    preview = InteractivePlan()
    collector = SyncReport()
    preview.on_result = collector.record
    run(cfg, preview)
    assert collector.features == []
    selected = {next(iter(preview.rows))}
    execution = InteractivePlan(preview=False, selected=selected, on_result=collector.record)
    result = run(cfg, execution)
    report = collector.finish(Session(pair_id="p1", owner="local"), execution, result)
    assert report["outcome"] == "success"
    assert report["requested"] == report["reached_execution"] == 1
    assert report["not_reached"] == 0
    assert report["totals"]["added"] == 1
    assert len(collector.features) == 1
    assert {k: collector.features[0][k] for k in COUNTERS} == report["totals"]
    assert sum(row["added"] for row in collector.features[0]["destinations"]) == 1
    assert len(dst.add_calls[0]) == 1


def test_two_way_results_preserve_direction_and_instances():
    collector = SyncReport()
    collector.record("ratings", "PLEX", "TRAKT", "home", "other", "two-way", dict(
        adds_to_A=3, adds_to_B=7, upd_to_A=2, upd_to_B=4, rem_from_A=1, rem_from_B=5,
        skipped=6, errors=2, unresolved=3, unresolved_to_A=1, unresolved_to_B=2,
        resA_add={"skipped": 2, "errors": 1}, resB_update={"skipped": 4, "errors": 1}))
    row = collector.features[0]
    assert (row["added"], row["updated"], row["removed"], row["skipped"], row["errors"]) == (10, 6, 6, 6, 2)
    assert row["destinations"][0] == dict(provider="PLEX", instance="home", added=3, updated=2, removed=1, skipped=2, errors=1, unresolved=1)
    assert row["destinations"][1] == dict(provider="TRAKT", instance="other", added=7, updated=4, removed=5, skipped=4, errors=1, unresolved=2)


def test_status_writes_join_the_history_row_of_their_destination():
    collector = SyncReport()
    collector.record("history", "CROSSWATCH", "MOVIEPARADISE", "default", "default", "one-way", {"added": 19, "removed": 6})
    collector.record("watchlist", "CROSSWATCH", "MOVIEPARADISE", "default", "default", "one-way", {})
    for _ in range(29):
        collector.record("history", "CROSSWATCH", "MOVIEPARADISE", "default", "default", "one-way", {"updated": 1})
    collector.record("history", "MOVIEPARADISE", "CROSSWATCH", "default", "default", "one-way", {"updated": 1})
    assert [row["feature"] for row in collector.features] == ["history", "watchlist"]
    row = collector.features[0]
    assert (row["added"], row["updated"], row["removed"]) == (19, 30, 6)
    assert [(dest["provider"], dest["updated"]) for dest in row["destinations"]] == [("MOVIEPARADISE", 29), ("CROSSWATCH", 1)]
    assert row["destinations"][0]["added"] == 19


def test_two_way_status_write_joins_the_matching_side():
    collector = SyncReport()
    collector.record("history", "PLEX", "TRAKT", "home", "other", "two-way", dict(adds_to_A=1, adds_to_B=2))
    collector.record("history", "TRAKT", "PLEX", "other", "home", "one-way", {"updated": 1})
    row = collector.features[0]
    assert len(collector.features) == 1 and row["updated"] == 1
    assert row["destinations"][0] == dict(provider="PLEX", instance="home", added=1, updated=1, removed=0, skipped=0, errors=0, unresolved=0, blocked=0)


def test_playlist_results_do_not_invent_destination_or_item_receipts():
    collector = SyncReport()
    collector.record("playlists", "PLEX", "TRAKT", "default", "other", "two-way",
                     dict(added=240, updated=2, removed=8, errors=1, unresolved=4))
    row = collector.features[0]
    assert row["added"] == 240
    assert row["updated"] == 2
    assert row["destinations"] == []


@pytest.mark.parametrize("result,outcome", [(None, "incomplete"), ({"ok": True, "cancelled": True}, "cancelled"),
                                            ({"ok": True, "errors": 2}, "attention"), ({"ok": False}, "incomplete")])
def test_interrupted_and_failed_runs_never_claim_success(result, outcome):
    collector = SyncReport()
    collector.record("history", "PLEX", "SIMKL", "default", "default", "one-way", {"added": 8})
    execution = InteractivePlan(preview=False, selected={"a", "b"}, seen={"a"})
    report = collector.finish(Session(pair_id="p1", owner="local"), execution, result)
    assert report["outcome"] == outcome
    assert report["not_reached"] == 1
    assert report["requested"] == 2
    if result is None:
        assert report["totals"]["added"] == 8
        assert report["incomplete_note"]


def test_notices_are_bounded_and_do_not_export_raw_provider_errors():
    collector = SyncReport()
    for n in range(500):
        collector.event(json.dumps(dict(event="feature:error", feature="history", dst=f"provider{n}",
                                        error="secret-token", traceback="secret-token")))
    collector.event(dict(event="pair:skip", feature="watchlist"))
    assert len(collector.notices) == 100
    assert collector.notice_overflow == 401
    assert "secret-token" not in json.dumps(list(collector.notices.values()))


def test_feature_error_notice_carries_safe_detail_only():
    from cw_platform.orchestrator._pairs import error_detail
    from providers.sync.wetrakr._common import WeTrakrSyncError

    def detail(exc):
        try:
            raise exc
        except Exception as caught:
            return error_detail(caught)

    rejected = detail(WeTrakrSyncError("request_rejected", status=404))
    assert rejected.startswith("WeTrakrSyncError · request_rejected · HTTP 404 · ")
    assert "test_interactive_sync_report.py:" in rejected
    assert detail(RuntimeError("Bearer secret-token")).startswith("RuntimeError · ")
    assert "secret-token" not in detail(RuntimeError("Bearer secret-token"))

    assert "request_rejected" not in detail(WeTrakrSyncError("request_rejected" + chr(10)))

    class Foreign(Exception):
        reason = "secret-token"
        status_code = 404

    Foreign.__module__ = "somelib.errors"
    assert detail(Foreign()).startswith("Foreign · tests/")

    class Hostile(WeTrakrSyncError):
        @property
        def reason(self):
            raise RuntimeError("boom")

        @reason.setter
        def reason(self, value):
            pass

    Hostile.__module__ = "providers.sync.fake"
    assert detail(Hostile("x")).startswith("Hostile · tests/")
    huge = WeTrakrSyncError("request_rejected")
    huge.status_code = 10 ** 5000
    assert "HTTP" not in detail(huge)

    def outside():
        code = compile("raise ValueError('x')", "C:/Users/alice/api/private/customer/module.py", "exec")
        try:
            exec(code, {})
        except Exception as caught:
            return error_detail(caught)

    assert outside() == "ValueError · module.py:1"

    collector = SyncReport()
    collector.event(dict(event="feature:error", feature="history", dst="WETRAKR", error="secret-token", detail=rejected))
    notice = next(iter(collector.notices.values()))
    assert notice["detail"] == rejected
    assert "secret-token" not in json.dumps(notice)


def test_report_is_session_scoped_and_survives_other_runs(config_base, monkeypatch):
    from api import syncAPI
    from services import interactive_sync as svc

    cfg, src, dst = feature_setup(config_base, monkeypatch, "watchlist", [feature_item("watchlist", 1)], [], "one-way")
    monkeypatch.setattr(syncAPI, "_env", lambda: (lambda: deepcopy(cfg), lambda *_: None))
    session = Session(pair_id="p1", owner="local")
    session.pair = dict(source="SRC", target="DST", mode="one-way")
    try:
        svc.refresh(session, cfg, {})
        assert session.public()["report"] is None
        svc.apply(session, cfg, session.store.selected_ids())
        report = deepcopy(session.public()["report"])
        assert report["outcome"] == "success"
        assert report["proposed"] == report["requested"] == report["totals"]["added"] == 1
        assert report["not_selected"] == 0
        run(cfg, InteractivePlan(preview=False))
        assert session.public()["report"] == report
    finally:
        session.close()


def test_fatal_execution_still_keeps_a_report(config_base, monkeypatch):
    from api import syncAPI
    from services import interactive_sync as svc

    cfg, src, dst = feature_setup(config_base, monkeypatch, "watchlist", [feature_item("watchlist", 1)], [], "one-way")
    session = Session(pair_id="p1", owner="local")
    def crash(*args, **kwargs):
        raise RuntimeError("interrupted")
    monkeypatch.setattr(syncAPI, "_run_pairs_thread", crash)
    try:
        svc.refresh(session, cfg, {})
        with pytest.raises(RuntimeError, match="interrupted"):
            svc.apply(session, cfg, session.store.selected_ids())
        assert session.report["outcome"] == "incomplete"
        assert session.report["totals"]["added"] == 0
        assert session.report["not_reached"] == 1
    finally:
        session.close()


@pytest.mark.parametrize("feature", FEATURES)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_report_keeps_engine_item_failure_details(config_base, monkeypatch, feature, mode):
    from api import syncAPI
    from services import interactive_sync as svc

    cfg, src, dst = feature_setup(config_base, monkeypatch, feature,
                                  [feature_item(feature, 1), feature_item(feature, 2)], [], mode)
    monkeypatch.setattr(syncAPI, "_env", lambda: (lambda: deepcopy(cfg), lambda *_: None))
    def unresolved(cfg, items, **kwargs):
        return dict(ok=True, count=0, unresolved=[dict(item=dict(item), hint="not_found") for item in items])
    monkeypatch.setattr(dst, "add", unresolved)
    session = Session(pair_id="p1", owner="local")
    session.pair = dict(source="SRC", target="DST", target_instance="other", mode=mode)
    try:
        svc.refresh(session, cfg, {})
        svc.apply(session, cfg, session.store.selected_ids())
        details = session.store.report_page()
        assert session.report["outcome"] == "attention"
        assert session.report["issue_count"] == details["total"] == 2
        assert all(row["feature"] == feature and row["provider"] == "DST" for row in details["items"])
        assert all(row["instance"] == "other" and row["reason"] == "not_found" for row in details["items"])
        assert all(row["item"]["title"] for row in details["items"])
        assert "issues" not in session.public()["report"]
    finally:
        session.close()


def test_report_pages_all_failures_and_replaces_log_samples():
    from services.interactive_sync_store import ReviewStore

    store = ReviewStore()
    collector = SyncReport(store)
    try:
        collector.event(dict(event="apply:unresolved", provider="PLEX", feature="history",
                             items=[dict(title="Sample", reason="not_found")], omitted=4999))
        collector.event(dict(event="archive:item_failures", provider="PLEX", feature="history", op="add",
                             items=[dict(key=f"tmdb:{n}", item=dict(title=f"Movie {n}", ids={"tmdb":n}, token="private"),
                                         reason="not_found", promoted=n == 4999) for n in range(5000)]))
        assert not collector.detail_omitted
        page = store.report_page(offset=4990, limit=10)
        assert page["total"] == 5000 and len(page["items"]) == 10
        assert page["items"][-1]["item"]["title"] == "Movie 4999"
        assert page["items"][-1]["result"] == "blocked"
        assert "private" not in json.dumps(page)
        assert store.report_page(q="Movie 4999")["total"] == 1
        assert store.report_page(result="blocked")["total"] == 1
        assert store.report_page(feature="ratings")["total"] == 0
        assert len(store.report_page(limit=5000)["items"]) == 200
    finally:
        store.close()


def test_update_and_remove_keep_available_reasons_and_omitted_counts():
    from services.interactive_sync_store import ReviewStore

    store = ReviewStore()
    collector = SyncReport(store)
    try:
        for operation in ("update", "remove"):
            collector.event(dict(event=f"apply:{operation}:start", dst="TRAKT", feature="ratings"))
            collector.event(dict(event="apply:unresolved", provider="TRAKT", feature="ratings",
                                 items=[dict(title="Movie", reason="http:429")], omitted=30))
        assert store.report_page()["total"] == 2
        assert {row["operation"] for row in store.report_page()["items"]} == {"update", "remove"}
        report = collector.finish(Session(pair_id="p1", owner="local"), InteractivePlan(preview=False), {"ok":True,"unresolved":62})
        assert report["issue_details_omitted"] == 60
    finally:
        store.close()


def test_report_issue_api_is_paged_and_session_scoped(api_client):
    client, session, api = api_client
    url = f"/api/interactive-sync/{session.id}/report-issues"
    assert client.get(url).status_code == 409
    collector = SyncReport(session.store)
    collector.event(dict(event="archive:item_failures", provider="DST", feature="history", op="add",
                         items=[dict(key=str(n), item=dict(title=f"Episode {n}"), reason="not_found") for n in range(5000)]))
    session.report = collector.finish(session, InteractivePlan(preview=False), {"ok":True,"unresolved":5000})
    session.status = "complete"
    response = client.get(url, params=dict(offset=4995,limit=5,feature="history",result="failed"))
    assert response.status_code == 200
    assert response.json()["total"] == 5000
    assert [row["item"]["title"] for row in response.json()["items"]] == [f"Episode {n}" for n in range(4995,5000)]
    assert len(response.content) < 4000
    assert client.get(url, params=dict(q="Episode 4999")).json()["total"] == 1
    assert client.get(url, params=dict(limit=201)).status_code == 422
    assert client.get(url, headers={"x-test-user":"bob"}).status_code == 404
    assert client.get(url.replace(session.id,"missing")).status_code == 404


@pytest.mark.parametrize("feature", FEATURES)
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_mapping_exclusions_are_informational_and_still_suppress_originals(config_base, monkeypatch, feature, mode):
    from api import editorAPI
    from cw_platform.id_map import canonical_key

    original, corrected = feature_item(feature, 1), feature_item(feature, 2)
    cfg, src, dst = feature_setup(config_base, monkeypatch, feature, [original], [], mode)
    monkeypatch.setattr(editorAPI, "_STATE_BASE", config_base)
    editorAPI._save_policy_manual(feature, "SRC", {canonical_key(corrected): corrected}, [canonical_key(original)])
    preview = InteractivePlan()
    run(cfg, preview)
    proposed = {rid: row["key"] for rid, row in preview.rows.items() if row["result"] != "ignored"}
    assert list(proposed.values()) == [canonical_key(corrected)]
    collector = SyncReport()
    execution = InteractivePlan(preview=False, selected=set(proposed), on_result=collector.record)
    result = run(cfg, execution)
    report = collector.finish(Session(pair_id="p1", owner="local"), execution, result)
    assert report["outcome"] == "success"
    assert report["manual_excluded"] == report["engine_blocked"] == result["blocked"] == 1
    assert report["totals"]["blocked"] == report["features"][0]["blocked"] == 0
    assert report["totals"]["added"] == 1
    assert report["features"][0]["manual_excluded"] == 1
    if mode == "one-way":
        assert report["features"][0]["destinations"][0]["blocked"] == 0
    assert [canonical_key(it) for batch in dst.add_calls for it in batch] == [canonical_key(corrected)]
    assert not src.add_calls


@pytest.mark.parametrize("result", [{"ok": True, "blocked": 13}, None])
def test_manual_exclusions_do_not_hide_other_protection_blocks(result):
    collector = SyncReport()
    collector.record("history", "SIMKL", "MDBLIST", "default", "other", "one-way",
                     {"updated": 7, "blocked": 13, "manual_excluded": 11})
    report = collector.finish(Session(pair_id="p1", owner="local"), InteractivePlan(preview=False), result)
    assert report["manual_excluded"] == 11
    assert report["engine_blocked"] == 13
    assert report["totals"]["blocked"] == report["features"][0]["blocked"] == 2
    assert report["outcome"] == ("attention" if result else "incomplete")


def test_report_without_exclusion_breakdown_keeps_all_blocks():
    collector = SyncReport()
    collector.record("history", "SIMKL", "MDBLIST", "default", "other", "one-way", {"blocked": 11})
    report = collector.finish(Session(pair_id="p1", owner="local"), InteractivePlan(preview=False), {"ok": True, "blocked": 11})
    assert report["totals"]["blocked"] == report["engine_blocked"] == 11
    assert report["manual_excluded"] == 0
    assert report["outcome"] == "attention"


def test_cloud_receipts_survive_report_without_becoming_issues():
    report = SyncReport()
    event = dict(event="apply:add:done", dst="PLEX", destination_instance="own", feature="history",
                 cloud_results=[dict(key="movie:tmdb:1", title="Example", outcome="dated")])
    report.event(event)
    report.event(event)
    result = report.finish(Session(pair_id="p1", owner="local"), InteractivePlan(), {"ok": True})
    assert result["cloud_results"] == [dict(key="movie:tmdb:1", title="Example", outcome="dated", provider="PLEX", instance="own")]
    assert result["outcome"] == "success"
    assert result["issue_count"] == 0


def test_discover_preview_notice_is_scoped_and_deduplicated():
    plan = InteractivePlan()
    cfg = {"plex": {"history": {"discover_fallback": True}}}
    plan.discover_notice("ratings", "PLEX", "own", cfg)
    plan.discover_notice("history", "TRAKT", "own", cfg)
    plan.discover_notice("history", "PLEX", "own", {})
    assert plan.notices == []
    plan.discover_notice("history", "PLEX", "own", cfg)
    plan.discover_notice("history", "PLEX", "own", cfg)
    assert len(plan.notices) == 1
    assert plan.notices[0]["reason"] == "Discover fallback enabled"
