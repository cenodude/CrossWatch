# tests/test_same_watch_window.py
# CrossWatch - Sync pairs skip history plays the tracker already counts as the same watch
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from types import SimpleNamespace

from cw_platform.orchestrator._pair_skips import load_pair_skips, record_pair_skips, skip_state, _rule, _rule_reason
from cw_platform.orchestrator._same_watch import REASON, same_watch_marks, split_same_watch
from cw_platform.reason_labels import friendly_reason
from providers.sync._mod_CROSSWATCH import OPS, CROSSWATCHModule

HEAT = {"type": "movie", "title": "Heat", "ids": {"tmdb": "949"}}
ARRIVAL = {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}}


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
