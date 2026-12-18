# tests/test_same_watch_window.py
# CrossWatch - Sync pairs skip history plays the tracker already counts as the same watch
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cw_platform.orchestrator._pair_skips import load_pair_skips, record_pair_skips, skip_state, _rule, _rule_reason
from cw_platform.orchestrator._same_watch import REASON, same_watch_marks, split_same_watch
from cw_platform.reason_labels import friendly_reason
from providers.sync._mod_CROSSWATCH import OPS, CROSSWATCHModule

HEAT = {"type": "movie", "title": "Heat", "ids": {"tmdb": "949"}}
ARRIVAL = {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}}


@pytest.fixture(autouse=True)
def _default_config(monkeypatch):
    import cw_platform.config_base as config_base

    monkeypatch.setattr(config_base, "load_config", lambda: {})


def _cfg(tmp_path, rewatches=True):
    cfg = {"CrossWatch": {"connected": True, "enabled": True, "root_dir": str(tmp_path)}}
    return {**cfg, "_cw_history_rewatches": True} if rewatches else cfg


def _call(fn, cfg):
    return fn(cfg)


def _prefilter(ops, cfg, feature, items):
    return list(items)


class _Ctx:
    def __init__(self, base):
        self.state_store = SimpleNamespace(base_path=base, pair_scope="pair-1")
        self.events = []
        self.info = []

    def emit(self, event, **fields):
        self.events.append((event, fields))

    def emit_info(self, line):
        self.info.append(line)


def test_tracker_reports_plays_within_twelve_hours_of_a_stored_play(tmp_path):
    CROSSWATCHModule(_cfg(tmp_path)).add("history", [{**HEAT, "watched_at": "2026-03-01T20:00:00Z"}])
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    rewatch = {**HEAT, "watched_at": "2026-03-03T20:00:00Z"}
    kept, merged = OPS.same_watch_adds(_cfg(tmp_path), [later, rewatch], feature="history")
    assert kept == [rewatch]
    assert merged == [later]


def test_earliest_play_in_one_batch_wins(tmp_path):
    first = {**ARRIVAL, "watched_at": "2026-03-01T10:00:00Z"}
    second = {**ARRIVAL, "watched_at": "2026-03-01T11:00:00Z"}
    kept, merged = OPS.same_watch_adds(_cfg(tmp_path), [second, first], feature="history")
    assert kept == [first]
    assert merged == [second]


def test_no_window_without_rewatches_or_for_other_features(tmp_path):
    CROSSWATCHModule(_cfg(tmp_path)).add("history", [{**HEAT, "watched_at": "2026-03-01T20:00:00Z"}])
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    assert OPS.same_watch_adds(_cfg(tmp_path, rewatches=False), [later], feature="history") == ([later], [])
    assert OPS.same_watch_adds(_cfg(tmp_path), [later], feature="progress") == ([later], [])


def test_split_reports_once_in_events_and_every_run_in_the_log(tmp_path):
    CROSSWATCHModule(_cfg(tmp_path)).add("history", [{**HEAT, "watched_at": "2026-03-01T20:00:00Z"}])
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    ctx = _Ctx(tmp_path)
    kept, skipped = split_same_watch(ctx, OPS, _cfg(tmp_path), "history", [later], event_mode=True,
                                     call=_call, provider="CROSSWATCH", instance="default", prefilter=_prefilter)
    assert kept == [] and skipped == [(later, REASON)]
    assert [event for event, _ in ctx.events if event == "history:skipped"] == ["history:skipped"]
    assert "1 play not added" in ctx.info[0]

    record_pair_skips(ctx.state_store, "history", (("TRAKT", "default"), ("CROSSWATCH", "default")),
                      skipped={("CROSSWATCH", "default"): same_watch_marks(skipped)}, emit=ctx.emit)
    again = _Ctx(tmp_path)
    split_same_watch(again, OPS, _cfg(tmp_path), "history", [later], event_mode=True,
                     call=_call, provider="CROSSWATCH", instance="default", prefilter=_prefilter)
    assert not [event for event, _ in again.events if event == "history:skipped"]
    assert len(again.info) == 1


def test_one_tracker_read_covers_both_checks(tmp_path, monkeypatch):
    from providers.sync.crosswatch import _history

    CROSSWATCHModule(_cfg(tmp_path)).add("history", [{**HEAT, "watched_at": "2026-03-01T20:00:00Z"}])
    reads = []
    real = _history._load_state
    monkeypatch.setattr(_history, "_load_state", lambda adapter: reads.append(1) or real(adapter))
    used = []
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    kept, skipped = split_same_watch(_Ctx(tmp_path), OPS, _cfg(tmp_path), "history", [later], event_mode=True,
                                     call=_call, provider="CROSSWATCH", instance="default",
                                     prefilter=lambda *args: used.append(1) or args[3])
    assert (kept, skipped) == ([], [(later, REASON)])
    assert reads == [1] and not used


def test_split_needs_event_mode(tmp_path):
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    ctx = _Ctx(tmp_path)
    assert split_same_watch(ctx, OPS, _cfg(tmp_path), "history", [later], event_mode=False,
                            call=_call, provider="CROSSWATCH", instance="default",
                            prefilter=lambda *args: ["prefiltered"]) == (["prefiltered"], [])
    assert not ctx.events and not ctx.info


def test_analyzer_sees_the_named_reason(tmp_path):
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    endpoints = (("TRAKT", "default"), ("CROSSWATCH", "default"))
    named = _rule(skip_state(endpoints, skipped={("CROSSWATCH", "default"): same_watch_marks([(later, REASON)])}))
    assert _rule_reason(named, later, "CROSSWATCH") == REASON
    assert _rule_reason(named, {**HEAT, "watched_at": "2026-03-05T21:00:00Z"}, "CROSSWATCH") == ""
    other = _rule(skip_state(endpoints, skipped={("CROSSWATCH", "default"): {"tmdb:949": ("x", "zero_progress")}}))
    assert _rule_reason(other, HEAT, "CROSSWATCH") == "provider_skipped"

    ctx = _Ctx(tmp_path)
    record_pair_skips(ctx.state_store, "history", endpoints,
                      skipped={("CROSSWATCH", "default"): same_watch_marks([(later, REASON)])}, emit=ctx.emit)
    skips = load_pair_skips(tmp_path, [("pair-1", "history", [("TRAKT", "CROSSWATCH")])])
    assert skips.reason("history", "TRAKT", "CROSSWATCH", later) == REASON


def test_review_label_is_readable():
    assert friendly_reason(REASON) == "Same watch within 12 hours"


def _tracker_window(monkeypatch, hours):
    import cw_platform.config_base as config_base

    monkeypatch.setattr(config_base, "load_config", lambda: {"crosswatch": {"rewatch_window_hours": hours}})


def test_tracker_window_setting_is_read_and_checked():
    from providers.scrobble.routes import tracker_rewatch_window_hours

    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": 3}}) == 3
    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": 0}}) == 0
    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": "24"}}) == 24
    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": 0.5}}) == 1
    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": "0.1"}}) == 1
    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": 2.6}}) == 3
    assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": "0"}}) == 0
    for bad in (-1, "x", True, None, float("inf"), float("nan"), 10**400, -(10**400), "-1e-500", -0.0):
        assert tracker_rewatch_window_hours({"crosswatch": {"rewatch_window_hours": bad}}) == 12
    assert tracker_rewatch_window_hours({"crosswatch": {}}) == 12
    assert tracker_rewatch_window_hours({}) == 12


def test_tracker_window_follows_the_setting(tmp_path, monkeypatch):
    CROSSWATCHModule(_cfg(tmp_path)).add("history", [{**HEAT, "watched_at": "2026-03-01T20:00:00Z"}])
    later = {**HEAT, "watched_at": "2026-03-01T23:00:00Z"}

    _tracker_window(monkeypatch, 2)
    assert OPS.same_watch_adds(_cfg(tmp_path), [later], feature="history") == ([later], [])

    _tracker_window(monkeypatch, 0)
    assert OPS.same_watch_adds(_cfg(tmp_path), [later], feature="history") == ([later], [])

    _tracker_window(monkeypatch, 24)
    ctx = _Ctx(tmp_path)
    kept, skipped = split_same_watch(ctx, OPS, _cfg(tmp_path), "history", [later], event_mode=True,
                                     call=_call, provider="CROSSWATCH", instance="default", prefilter=_prefilter)
    assert kept == [] and skipped == [(later, REASON)]
    assert "within 24 hours" in ctx.info[0]


def test_review_rows_show_the_tracker_window(monkeypatch):
    from cw_platform.orchestrator._interactive import InteractivePlan

    _tracker_window(monkeypatch, 3)
    plan = InteractivePlan(preview=True)
    later = {**HEAT, "watched_at": "2026-03-01T21:00:00Z"}
    plan.excluded("history", "CROSSWATCH", "default", "add", [(later, REASON)], result="skipped", labelled=True)
    plan.excluded("history", "TRAKT", "default", "add", [(later, REASON)], result="skipped", labelled=True)
    tracker, trakt = plan.rows.values()
    assert tracker["reason_label"] == "Same watch within 3 hours"
    assert "within 3 hours of this one" in tracker["explanation"]
    assert trakt["reason_label"] == "Same watch within 12 hours"

    _tracker_window(monkeypatch, 1)
    plan = InteractivePlan(preview=True)
    plan.excluded("history", "CROSSWATCH", "default", "add", [(later, REASON)], result="skipped", labelled=True)
    assert next(iter(plan.rows.values()))["reason_label"] == "Same watch within 1 hour"


def test_one_hour_window_reads_as_singular_in_the_log(tmp_path, monkeypatch):
    CROSSWATCHModule(_cfg(tmp_path)).add("history", [{**HEAT, "watched_at": "2026-03-01T20:00:00Z"}])
    _tracker_window(monkeypatch, 1)
    ctx = _Ctx(tmp_path)
    split_same_watch(ctx, OPS, _cfg(tmp_path), "history", [{**HEAT, "watched_at": "2026-03-01T20:30:00Z"}], event_mode=True,
                     call=_call, provider="CROSSWATCH", instance="default", prefilter=_prefilter)
    assert "within 1 hour of a play" in ctx.info[0]
    skipped = [fields for event, fields in ctx.events if event == "history:skipped"]
    assert skipped and skipped[0]["rewatch_window_hours"] == 1


def test_window_hours_for_tracker_profiles_and_other_destinations():
    from cw_platform.orchestrator._same_watch import window_hours

    cfg = {"crosswatch": {"rewatch_window_hours": 3}}
    assert window_hours("CROSSWATCH", cfg) == 3
    assert window_hours("CROSSWATCH@CW-P01", cfg) == 3
    assert window_hours("crosswatch", cfg) == 3
    assert window_hours("TRAKT", cfg) == 12


def test_window_setting_keeps_the_pair_scope():
    from cw_platform.pair_scope import pair_feature_scope

    pair = {"id": "p1", "source": "TRAKT", "target": "CROSSWATCH", "target_instance": "CW-P01", "mode": "two-way"}
    base = {"trakt": {}, "crosswatch": {"connected": True, "instances": {"CW-P01": {"connected": True}}}}
    scopes = set()
    for tracker in ({}, {"rewatch_window_hours": 12}, {"rewatch_window_hours": 0}):
        cfg = {**base, "crosswatch": {**base["crosswatch"], **tracker}}
        for target in ("default", "CW-P01"):
            scopes.add((target, pair_feature_scope(cfg, {**pair, "target_instance": target}, "history")))
    assert len(scopes) == 2


def test_archived_skips_keep_the_window_they_used():
    from cw_platform.event_archive.db import connect
    from cw_platform.event_archive.query import _with_reason_labels
    from cw_platform.event_archive.recorder import RunRecorder

    conn = connect(":memory:")
    try:
        recorder = RunRecorder(lambda event, **fields: None, run_id="window", conn=conn)
        recorder.emit("feature:start", src="TRAKT", dst="CROSSWATCH", feature="history")
        recorder.emit("history:skipped", provider="CROSSWATCH", destination_instance="default", feature="history",
                      op="add", reason=REASON, count=1, items=[{**HEAT, "watched_at": "2026-03-01T21:00:00Z"}], rewatch_window_hours=24)
        recorder.close()
        row = dict(conn.execute("SELECT reason_code, reason, detail FROM events WHERE event_type = 'write_skipped'").fetchone())
    finally:
        conn.close()
    assert row["reason_code"] == REASON and row["reason"] == "rewatch_window:24"
    labelled = _with_reason_labels([row, {"reason_code": REASON}])
    assert labelled[0]["reason_label"] == "Same watch within 24 hours"
    assert "within 24 hours of this one" in labelled[0]["reason_message"]
    assert labelled[1]["reason_label"] == "Same watch within 12 hours"
    big = _with_reason_labels([{"reason_code": REASON, "reason": "rewatch_window:1000000"}])[0]
    assert big["reason_label"] == "Same watch within 1000000 hours"


def test_analyzer_drops_tracker_window_skips_when_the_window_is_off():
    from services.analyzer import _AnalysisContext

    class _Skips:
        def reason(self, feat, src, dst, item):
            return REASON

    def context(hours):
        return _AnalysisContext(state={}, cfg={"crosswatch": {"rewatch_window_hours": hours}}, pairs={}, aliases={},
                                history_exact={}, pair_libs={}, pair_types={}, pair_skips=cast(Any, _Skips()))

    assert context(0).skip_reason("TRAKT", "history", "CROSSWATCH@CW-P01", HEAT) == ""
    assert context(3).skip_reason("TRAKT", "history", "CROSSWATCH", HEAT) == REASON
    assert context(0).skip_reason("CROSSWATCH", "history", "TRAKT", HEAT) == REASON
