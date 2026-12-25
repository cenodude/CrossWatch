# tests/test_completed_progress_interactive.py
# CrossWatch interactive sync keeps the finish dates of the preview until the review is applied
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import time

import pytest

from api import syncAPI
from cw_platform import interactive_reads
from cw_platform.local_db import state as local_state
from cw_platform.orchestrator import _completed_watches as completed
from cw_platform.orchestrator._interactive import InteractivePlan
from services import interactive_sync as svc
from test_interactive_sync import item, run
from test_interactive_sync_features import feature_setup

HOUR = 3600
NOW = int(time.time())


def iso(at):
    return datetime.fromtimestamp(at, timezone.utc).isoformat().replace("+00:00", "Z")


def resume(number, at, percent=30):
    return item(number, progress_percent=percent, progress_ms=6000 * percent, duration_ms=600000, progress_at=iso(at))


def finished(base, times, provider="DST"):
    local_state.save_feature_baseline(base, provider=provider, feature="history", items={
        f"imdb:tt{number:07}": item(number, watched_at=iso(at)) for number, at in times.items()})


@pytest.fixture
def review(config_base, monkeypatch):
    sessions = []

    def start(source, target, mode):
        cfg, src, dst = feature_setup(config_base, monkeypatch, "progress", source, target, mode)
        monkeypatch.setattr(syncAPI, "_env", lambda: (lambda: deepcopy(cfg), lambda *_: None))
        sessions.append(svc.Session(pair_id="p1", owner="local"))
        return sessions[-1], cfg, src, dst

    yield start
    for session in sessions:
        session.close()


def rows(session):
    return {row["key"]: row for row in session.plan.rows.values()}


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_preview_explains_the_skip_and_apply_keeps_the_choice(review, config_base, mode):
    session, cfg, _src, dst = review([resume(1, NOW - 48 * HOUR), resume(2, NOW - 2 * HOUR)], [], mode)
    finished(config_base, {1: NOW - 3 * HOUR})
    svc.refresh(session, cfg, {})
    shown = rows(session)
    old, current = shown["imdb:tt0000001"], shown["imdb:tt0000002"]
    assert (old["result"], old["selectable"], old["reason"], old["reason_label"]) == ("skipped", False, completed.REASON, "Already watched")
    assert current["selectable"] and current["operation"] == "add"

    finished(config_base, {1: NOW - 3 * HOUR, 2: NOW - 60})
    svc.recalculate(session, cfg, {})
    assert rows(session)["imdb:tt0000002"]["selectable"]
    svc.apply(session, cfg, {current["id"]})
    assert session.status == "complete", session.message
    assert session.summary["not_applied"] == 0 and session.summary["unresolved"] == 0
    assert [row["ids"]["imdb"] for call in dst.add_calls for row in call] == ["tt0000002"]


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_review_with_only_old_resumes_finishes_without_writes(review, config_base, mode):
    session, cfg, _src, dst = review([resume(1, NOW - 48 * HOUR)], [], mode)
    finished(config_base, {1: NOW - HOUR})
    svc.refresh(session, cfg, {})
    assert session.status in {"complete", "review"}, session.message
    assert "failed" not in (session.message or "").lower()
    assert not dst.add_calls


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_apply_survives_missing_stored_finish_dates(review, config_base, monkeypatch, mode):
    session, cfg, _src, dst = review([resume(2, NOW - 2 * HOUR)], [], mode)
    svc.refresh(session, cfg, {})
    chosen = set(session.plan.rows)
    finished(config_base, {2: NOW - 60})
    session.reads.db.execute("DELETE FROM inputs WHERE key LIKE '%completed_watches%'")
    session.reads.db.commit()
    monkeypatch.setattr(interactive_reads.ReviewReads, "put", lambda *a: None)
    monkeypatch.setattr(completed, "_find_completed", lambda *a: {})
    svc.apply(session, cfg, chosen)
    assert session.status == "complete", session.message
    assert len(dst.add_calls) == 1


@pytest.mark.parametrize("winner", ["SRC", "DST"])
def test_conflict_choice_survives_a_finish_during_the_review(review, config_base, monkeypatch, winner):
    first = resume(1, NOW - 48 * HOUR)
    session, cfg, src, dst = review([first], [first], "two-way")
    run(cfg, InteractivePlan(preview=False))
    removed: list = []
    monkeypatch.setattr(dst, "remove", lambda cfg, items, **kw: (removed.extend(items), {"ok": True, "count": len(items)})[1])
    src.index.clear()
    dst.index["imdb:tt0000001"] = resume(1, NOW - 4 * HOUR, 60)
    svc.refresh(session, cfg, {})
    [conflict] = session.plan.conflicts.values()
    svc.recalculate(session, cfg, {conflict["id"]: winner})
    chosen = {rid for rid, row in session.plan.rows.items() if row["selectable"]}
    finished(config_base, {1: NOW - 6 * HOUR}, "SRC")
    if winner == "DST":
        assert not chosen
        svc.recalculate(session, cfg, {conflict["id"]: winner})
    else:
        svc.apply(session, cfg, chosen)
        assert session.status == "complete", session.message
        assert session.summary["not_applied"] == 0
    assert [conflict["id"]] == list(session.plan.conflicts)
    assert len(removed) == (winner == "SRC")


def test_history_written_in_the_same_apply_does_not_drop_a_selected_resume(review, config_base, monkeypatch):
    session, cfg, _src, dst = review([resume(2, NOW - 2 * HOUR)], [], "two-way")
    svc.refresh(session, cfg, {})
    chosen = set(session.plan.rows)
    original = syncAPI._run_pairs_thread_entry

    def after_history(*args, **kwargs):
        finished(config_base, {2: NOW - 60})
        return original(*args, **kwargs)

    monkeypatch.setattr(syncAPI, "_run_pairs_thread_entry", after_history)
    svc.apply(session, cfg, chosen)
    assert session.status == "complete" and session.summary["not_applied"] == 0
    assert len(dst.add_calls) == 1


def test_choosing_the_older_position_in_a_conflict_is_applied(review, config_base):
    session, cfg, _src, dst = review([resume(1, NOW - 48 * HOUR, 60)], [resume(1, NOW - 2 * HOUR, 20)], "two-way")
    finished(config_base, {1: NOW - 24 * HOUR})
    svc.refresh(session, cfg, {})
    [conflict] = session.plan.conflicts.values()
    assert conflict["winner"] == "DST"
    svc.recalculate(session, cfg, {conflict["id"]: "SRC"})
    chosen = {rid for rid, row in session.plan.rows.items() if row["selectable"]}
    assert len(chosen) == 1
    svc.apply(session, cfg, chosen)
    assert session.status == "complete", session.message
    assert session.summary["not_applied"] == 0
    assert [row["progress_ms"] for call in dst.add_calls for row in call] == [360000]


def with_history(cfg, src, dst, plays, monkeypatch):
    progress = {"SRC": src.index, "DST": dst.index}
    history = {"SRC": {}, "DST": {f"imdb:tt{number:07}@{at}": item(number, watched_at=iso(at)) for number, at in plays}}
    for name, ops in (("SRC", src), ("DST", dst)):
        monkeypatch.setattr(ops, "features", lambda: {"history": True, "progress": True})
        monkeypatch.setattr(ops, "capabilities", lambda: {"features": {"history": True, "progress": True}, "index_semantics": "present"})
        monkeypatch.setattr(ops, "health", lambda *_a, **_k: {"ok": True, "status": "ok", "features": {"history": True, "progress": True}})
        monkeypatch.setattr(ops, "build_index", lambda cfg, *, feature, name=name: deepcopy((history if feature == "history" else progress)[name]))
    pair = cfg["pairs"][0]
    pair.pop("feature", None)
    pair["features"] = {"history": {"enable": True, "add": True, "remove": False, "mode": "all"}, **pair["features"]}
    return history


@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_a_finish_read_by_the_review_itself_is_used(review, config_base, monkeypatch, mode):
    session, cfg, src, dst = review([resume(1, NOW - 48 * HOUR), resume(2, NOW - 2 * HOUR)], [], mode)
    with_history(cfg, src, dst, [(1, NOW - 90 * HOUR), (1, NOW - HOUR), (2, NOW - 90 * HOUR)], monkeypatch)
    svc.refresh(session, cfg, {})

    def progress_rows():
        return {row["key"]: row for row in session.plan.rows.values() if row["feature"] == "progress"}

    assert (progress_rows()["imdb:tt0000001"]["selectable"], progress_rows()["imdb:tt0000001"]["reason"]) == (False, completed.REASON)
    svc.recalculate(session, cfg, {})
    old, current = progress_rows()["imdb:tt0000001"], progress_rows()["imdb:tt0000002"]
    assert (old["selectable"], old["reason"]) == (False, completed.REASON)
    assert current["selectable"]
    svc.apply(session, cfg, {current["id"]})
    assert session.status == "complete", session.message
    assert session.summary["not_applied"] == 0 and session.summary["unresolved"] == 0
    assert [row["ids"]["imdb"] for call in dst.add_calls for row in call] == ["tt0000002"]


def test_unreadable_review_history_keeps_the_resume_selectable(review, config_base, monkeypatch):
    session, cfg, src, dst = review([resume(1, NOW - 48 * HOUR)], [], "two-way")
    with_history(cfg, src, dst, [(1, NOW - HOUR)], monkeypatch)

    def broken(*_args):
        raise RuntimeError("cannot read")

    monkeypatch.setattr(completed, "retained_inventories", broken)
    svc.refresh(session, cfg, {})
    [row] = [row for row in session.plan.rows.values() if row["feature"] == "progress"]
    assert row["selectable"]


def test_history_of_another_pair_or_user_is_not_used(config_base):
    reads = interactive_reads.ReviewReads()
    try:
        with interactive_reads.use_review_reads(reads, collecting=True):
            for user, at in (("anna", NOW - HOUR), ("ben", NOW - 90 * HOUR)):
                interactive_reads.read_once(["inventory", "DST", "history", user], lambda at=at: {"x": item(1, watched_at=iso(at))},
                                            name=(user, "DST", "history"))
            row = resume(1, NOW - 48 * HOUR)
            for user, skipped in (("anna", 1), ("ben", 0)):
                found = completed._find_completed(config_base, [("DST", "default")], completed.item_tokens(row), {}, NOW, lambda *a, **k: None, [user])
                assert len(completed.split_completed([row], completed.CompletedWatches(found))[1]) == skipped
    finally:
        reads.close()


def test_each_pair_in_a_review_starts_without_the_history_of_the_previous_pair(review, config_base, monkeypatch):
    session, cfg, src, dst = review([resume(1, NOW - 48 * HOUR)], [], "one-way")
    with_history(cfg, src, dst, [(1, NOW - HOUR)], monkeypatch)
    from cw_platform.orchestrator import _pairs

    seen = []
    original = _pairs.run_one_way_feature

    def run_feature(ctx, *args, feature, **kwargs):
        seen.append((feature, len(ctx.interactive.history_scopes)))
        return original(ctx, *args, feature=feature, **kwargs)

    monkeypatch.setattr(_pairs, "run_one_way_feature", run_feature)
    monkeypatch.setattr(_pairs, "_pairs_for_run", lambda ctx, cfg: [cfg["pairs"][0], {**cfg["pairs"][0], "mode": "one-way"}])
    svc.refresh(session, cfg, {})
    assert len(seen) >= 4 and seen == [("history", 0), ("progress", 1)] * (len(seen) // 2)


def test_two_accounts_of_one_provider_use_the_history_of_the_review(config_base):
    from cw_platform.orchestrator._scope import provider_call

    reads = interactive_reads.ReviewReads()
    try:
        with interactive_reads.use_review_reads(reads, collecting=True):
            for instance, number in (("default", 1), ("SRC-P02", 2)):
                provider_call(lambda cfg, number=number: interactive_reads.read_once(
                    ["inventory", "SRC", "history"], lambda: {"x": item(number, watched_at=iso(NOW - HOUR))},
                    name=("scope", "SRC", "history")), {"_cw_provider_instance": instance})
            assert len(list(interactive_reads.retained_inventories("scope", "SRC", "history"))) == 2
    finally:
        reads.close()


def test_a_conflict_choice_does_not_reach_the_next_pair_or_user(review, config_base, monkeypatch):
    session, cfg, src, dst = review([resume(1, NOW - 48 * HOUR)], [], "one-way")
    finished(config_base, {1: NOW - HOUR})
    from cw_platform.orchestrator import _pairs

    seen = []
    original = _pairs.run_one_way_feature

    def run_feature(ctx, *args, feature, **kwargs):
        seen.append(dict(ctx.interactive.chosen))
        result = original(ctx, *args, feature=feature, **kwargs)
        ctx.interactive.chosen["progress"] = {"imdb:tt0000001"}
        return result

    monkeypatch.setattr(_pairs, "run_one_way_feature", run_feature)
    monkeypatch.setattr(_pairs, "_pairs_for_run", lambda ctx, cfg: [cfg["pairs"][0], cfg["pairs"][0]])
    svc.refresh(session, cfg, {})
    assert len(seen) >= 2 and not any(seen)
    assert not any(row["selectable"] for row in session.plan.rows.values())
