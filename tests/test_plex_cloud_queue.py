# /tests/test_plex_cloud_queue.py
# Plex cloud history queue, background worker and protected state regression tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
from types import SimpleNamespace as NS
from typing import Any, cast

import pytest

from cw_platform.orchestrator import _pairs_oneway as oneway
from cw_platform.orchestrator._applier import apply_add
from cw_platform.pair_scope import pair_feature_scope
from providers.sync._mod_PLEX import OPS, _split_keys
from providers.sync.plex import _cloud_history, _cloud_queue as queue_module, _common as common, _discover_history as cloud, _history as history
from services import plex_cloud_worker as worker_module
from tests.test_plex_discover_history import WATCHED, remote


def movie(number):
    return {"type": "movie", "title": f"Movie {number}", "ids": {"tmdb": str(number)}, "watched_at": common.iso_from_epoch(WATCHED + number)}


def config(**pair):
    return {"plex": {"account_token": "account-secret", "username": "owner"},
            "pairs": [{"id": "pair1", "source": "CROSSWATCH", "target": "PLEX", "mode": "two-way", "enabled": True,
                       "features": {"history": {"enable": True, "add": True}},
                       "providers": {"plex": {"history": {"discover_fallback": True}}}, **pair}]}


def scope_of(cfg):
    return pair_feature_scope(cfg, cfg["pairs"][0], "history", 1)


@pytest.fixture
def setup(remote, monkeypatch):
    cfg = config()
    clock = NS(now=float(cloud.time.time()))
    monkeypatch.setattr(cloud.time, "time", lambda: clock.now)
    adapter = NS(config={"_cw_pair_scope": scope_of(cfg), "_cw_provider_instance": "default",
                         "plex": {"account_token": "account-secret", "history": {"discover_fallback": True}}},
                 client=NS(user_username="owner", server=NS()))
    monkeypatch.setattr(history, "home_scope_enter", lambda _a: (False, False, None, None))
    monkeypatch.setattr(history, "home_scope_exit", lambda *_a: None)
    monkeypatch.setattr(history, "_get_history_catalog", lambda *_a, **_k: NS(
        by_rk={}, resolve=lambda *_x, **_y: (None, history.CLASS_NOT_IN_PLEX_CATALOG)))
    monkeypatch.setattr(history, "resolve_path", lambda *_a: (None, ""))
    monkeypatch.setattr(history, "_maybe_trace", lambda *_a, **_k: None)
    monkeypatch.setattr(history, "_shadow_add_batch", lambda *_a: None)
    monkeypatch.setattr(worker_module, "_STOP", NS(is_set=lambda: False))
    recorded = []
    monkeypatch.setattr(worker_module.Worker, "_record", lambda self, row, pair, instance: recorded.append(row["signature"]))
    monkeypatch.setattr(worker_module.Worker, "_changed", lambda *_a: None)
    return NS(cfg=cfg, adapter=adapter, clock=clock, recorded=recorded, remote=remote,
              queue=queue_module.CloudQueue(queue_module.queue_path(scope_of(cfg), "default")),
              worker=worker_module.Worker(lambda: cfg))


def outcomes_for(monkeypatch, outcomes):
    calls = []

    def add(self, item, epoch):
        self._account()
        calls.append(item["ids"]["tmdb"])
        value = outcomes(item, len(calls))
        if value == "plex_discover_rate_limited":
            self.blocked_until = cloud.time.time() + 61
        return value
    monkeypatch.setattr(cloud.Writer, "add", add)
    monkeypatch.setattr(cloud.Writer, "repair_pending", lambda self: {})
    return calls


def test_titles_after_the_limit_are_queued_not_unresolved(setup, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda _item, n: "dated" if n <= 6 else "plex_discover_rate_limited")
    count, unresolved = history.add(setup.adapter, [movie(n) for n in range(20)])
    meta = setup.adapter._plex_history_write_meta
    assert (count, unresolved, len(calls)) == (6, [], 7)
    assert list(meta["cloud_outcomes"].values()).count("queued") == 14
    assert setup.queue.count() == 14
    assert setup.queue.meta()["account"] == "account-uuid"
    assert "account-secret" not in setup.queue.path.read_bytes().decode("latin-1")


def test_backlog_sends_new_titles_straight_to_the_queue(setup, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    history.add(setup.adapter, [movie(1)])
    history.add(setup.adapter, [movie(1), movie(2)])
    assert calls == ["1"]
    assert setup.queue.count() == 2


def test_applier_counts_queued_titles_once(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda _item, n: "dated" if n <= 6 else "plex_discover_rate_limited")
    cleared, events = [], []
    monkeypatch.setattr("cw_platform.orchestrator._applier._unresolved_mod.clear_superseded_keys", lambda _d, _f, items, **_k: cleared.extend(items))

    def add(_cfg, items, *, feature, dry_run):
        count, unresolved = history.add(setup.adapter, items)
        meta = setup.adapter._plex_history_write_meta
        skipped = set(meta["skipped_keys"])
        return {"ok": True, "count": count, "unresolved": unresolved, **meta,
                "confirmed_keys": [key for key in _split_keys(items, unresolved)[2] if key not in skipped]}
    result = apply_add(dst_ops=NS(add=add), cfg={}, dst_name="PLEX", feature="history", items=[movie(n) for n in range(20)],
                       dry_run=False, emit=lambda name, **f: events.append((name, f)), dbg=lambda *_a, **_k: None, chunk_size=0, chunk_pause_ms=0)
    assert (result["confirmed"], result["skipped"], result["unresolved"]) == (6, 14, 0)
    assert len(cleared) == 20
    done = next(fields for name, fields in events if name == "apply:add:done")
    assert sum(row["outcome"] == "queued" for row in done["cloud_results"]) == 14


def test_calls_without_a_pair_never_queue(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    del setup.adapter.config["_cw_pair_scope"]
    _count, unresolved = history.add(setup.adapter, [movie(1)])
    assert unresolved[0]["reason"] == "plex_discover_rate_limited"
    assert not queue_module.stored()


def test_failed_queue_save_reports_the_limit(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    monkeypatch.setattr(queue_module.CloudQueue, "put", lambda *_a, **_k: (_ for _ in ()).throw(sqlite3.OperationalError("disk full")))
    _count, unresolved = history.add(setup.adapter, [movie(1)])
    assert unresolved[0]["reason"] == "plex_discover_rate_limited"


def fill(setup, *numbers):
    setup.queue.put([(cloud._signature(movie(n)), movie(n), WATCHED + n) for n in numbers],
                    meta={"scope": scope_of(setup.cfg), "instance": "default", "account": "account-uuid"}, run_id="run-1")


def test_worker_writes_six_per_window_until_done(setup, monkeypatch):
    fill(setup, *range(1, 16))
    stamps = []

    def outcome(_item, _n):
        recent = [t for t in stamps if t > setup.clock.now - 61]
        if len(recent) >= 6:
            return "plex_discover_rate_limited"
        stamps.append(setup.clock.now)
        return "dated"
    outcomes_for(monkeypatch, outcome)
    start = setup.clock.now
    for _ in range(100):
        if not setup.queue.count():
            break
        setup.clock.now += max(0.0, setup.worker.run_once())
    assert setup.queue.count() == 0
    assert len(setup.recorded) == 15
    assert 122 <= setup.clock.now - start <= 200


def test_worker_restores_the_original_date_through_the_writer(setup):
    item = {"type": "movie", "title": "Example", "ids": {"tmdb": "123"}, "watched_at": common.iso_from_epoch(WATCHED)}
    setup.queue.put([(cloud._signature(item), item, WATCHED)],
                    meta={"scope": scope_of(setup.cfg), "instance": "default", "account": "account-uuid"}, run_id="run-1")
    setup.worker.run_once()
    edits = [kw["json"] for _m, url, kw in setup.remote.calls if url == cloud.COMMUNITY and kw["json"]["query"].startswith("mutation")]
    assert (setup.remote.marks, setup.remote.edits, setup.queue.count()) == (1, 1, 0)
    assert edits[0]["variables"]["input"]["date"] == common.iso_from_epoch(WATCHED)


@pytest.mark.parametrize("change", [{"providers": {"plex": {"history": {"discover_fallback": False}}}}, None])
def test_worker_drops_the_queue_when_option_or_pair_is_gone(setup, monkeypatch, change):
    calls = outcomes_for(monkeypatch, lambda *_a: "dated")
    fill(setup, 1)
    if change is None:
        setup.cfg["pairs"].clear()
    else:
        setup.cfg["pairs"][0].update(change)
    setup.worker.run_once()
    assert not calls and not queue_module.stored()


def test_worker_holds_a_disabled_pair(setup, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda *_a: "dated")
    fill(setup, 1)
    setup.cfg["pairs"][0]["enabled"] = False
    setup.worker.run_once()
    assert not calls and setup.queue.count() == 1


def test_worker_drops_the_queue_of_another_account(setup, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda *_a: "dated")
    fill(setup, 1)
    monkeypatch.setattr(cloud.Writer, "_account", lambda self: "someone-else")
    setup.worker.run_once()
    assert not calls and not queue_module.stored()


def test_worker_keeps_titles_when_the_login_is_refused(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_account_token_required")
    fill(setup, 1)
    monkeypatch.setattr(worker_module.Worker, "_login_works", lambda *_a: False)
    setup.worker.run_once()
    assert setup.queue.count() == 1
    assert setup.queue.next()["attempts"] == 0
    assert setup.worker.waits["account-uuid"] >= setup.clock.now + 800


def test_unmatched_title_is_reported_by_the_next_sync(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_not_found")
    fill(setup, 1)
    setup.worker.run_once()
    assert setup.queue.count() == 0
    fill(setup, 2)
    _count, unresolved = history.add(setup.adapter, [movie(1)])
    assert unresolved[0]["reason"] == "plex_discover_not_found"


def test_pending_date_does_not_hold_up_other_titles(setup, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda item, _n: "plex_discover_date_pending" if item["ids"]["tmdb"] == "1" else "dated")
    fill(setup, 1, 2, 3)
    setup.worker.run_once()
    assert calls == ["1", "2", "3"]
    assert setup.queue.count() == 1
    assert setup.worker.waits["account-uuid"] > setup.clock.now


def test_repeated_failure_leaves_the_queue(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_watch_state_unavailable")
    fill(setup, 1)
    for _ in range(worker_module.MAX_ATTEMPTS):
        setup.worker.run_once()
        setup.clock.now += 120
    assert setup.queue.count() == 0


def test_worker_ignores_a_cancelled_sync(setup, monkeypatch):
    from cw_platform import run_control

    fill(setup, 1)
    monkeypatch.setattr(cloud.Writer, "_resolve", lambda self, _item: self.cancel() or None)
    monkeypatch.delenv("CW_RUN_ID", raising=False)
    run_control.request_cancel("other-run")
    try:
        setup.worker.run_once()
    finally:
        run_control.clear_cancel()
        run_control.clear_queue_stop()
    assert setup.queue.count() == 0


def test_unreadable_queue_is_replaced(setup, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    setup.queue.path.write_bytes(b"not a database" * 100)
    history.add(setup.adapter, [movie(1)])
    assert setup.queue.count() == 1


def test_planner_hides_queued_titles_unless_the_server_has_them(setup, monkeypatch):
    fill(setup, 1, 2)
    setup.adapter.library_presence = lambda _f, items: [{"status": "present" if item["ids"]["tmdb"] == "2" else "absent"} for item in items]
    monkeypatch.setattr(OPS, "_adapter", lambda _cfg: setup.adapter)
    kept = OPS.filter_cached_adds({}, [movie(1), movie(2), movie(3)], feature="history")
    assert [item["ids"]["tmdb"] for item in kept] == ["2", "3"]
    assert setup.queue.count() == 2


def test_server_write_takes_the_title_out_of_the_queue(setup, monkeypatch):
    fill(setup, 1, 2)
    monkeypatch.setattr(history, "_get_history_catalog", lambda *_a, **_k: NS(
        by_rk={"9": {"watched": True}},
        resolve=lambda item, **_k: ("9", history.CLASS_IN_CATALOG_WATCHED) if item["ids"]["tmdb"] == "1" else (None, history.CLASS_NOT_IN_PLEX_CATALOG)))
    history.add(setup.adapter, [movie(1), movie(2)])
    assert setup.queue.signatures() == {cloud._signature(movie(2))}


def test_corrected_date_replaces_the_queued_date(setup, monkeypatch):
    fill(setup, 1, 2)
    corrected = {**movie(1), "watched_at": common.iso_from_epoch(1_400_000_000)}
    oneway.settle_queued_adds(OPS, setup.adapter.config, "history", [corrected, movie(2)], complete=True, dbg=lambda *_a, **_k: None)
    row = setup.queue.next()
    assert (row["epoch"], common.as_epoch(row["item"]["watched_at"])) == (1_400_000_000, 1_400_000_000)
    assert row["item"]["_cw_queue_key"] == common.canonical_key(movie(1))
    setup.queue.finish(row["signature"])
    assert setup.queue.next()["epoch"] == WATCHED + 2


def test_second_play_of_a_title_does_not_change_the_queued_date(setup, monkeypatch):
    fill(setup, 1)
    earlier = {**movie(1), "watched_at": common.iso_from_epoch(1_400_000_000)}
    oneway.settle_queued_adds(OPS, setup.adapter.config, "history", [earlier, movie(1)], complete=True, dbg=lambda *_a, **_k: None)
    assert setup.queue.next()["epoch"] == WATCHED + 1


def cloud_plays(monkeypatch, *nodes):
    monkeypatch.setattr(cloud.Writer, "_gql", lambda *_a: {"user": {"watchHistory": {"nodes": [
        {"id": ident, "date": common.iso_from_epoch(at), "metadataItem": {"id": "catalog"}} for ident, at in nodes],
        "pageInfo": {"hasNextPage": False}}}})
    monkeypatch.setattr(cloud.Writer, "_metadata", lambda *_a, **_k: {"Metadata": [
        {"ratingKey": "catalog", "type": "movie", "title": "Example", "Guid": [{"id": "tmdb://123"}]}]})


def test_cloud_read_leaves_out_only_the_play_without_its_date(setup, monkeypatch):
    now = int(setup.clock.now)
    cloud.journal_path("account-uuid").write_text(json.dumps(
        {"pending": {"catalog": {"epoch": WATCHED, "started": now, "before": ["just-before"]}}}), "utf-8")
    cloud_plays(monkeypatch, ("fresh", now + 1), ("just-before", now - 2), ("old", WATCHED))
    items, _unmatched = _cloud_history.read(setup.adapter)
    assert [item["_plex_cloud_activity_id"] for item in items] == ["just-before", "old"]


def test_cloud_read_stops_on_an_unreadable_journal(setup, monkeypatch):
    cloud.journal_path("account-uuid").write_text("broken", "utf-8")
    cloud_plays(monkeypatch, ("old", WATCHED))
    with pytest.raises(cloud.CloudError, match="plex_discover_journal_unreadable"):
        _cloud_history.read(setup.adapter)


def test_title_refused_by_plex_does_not_hold_up_other_titles(setup, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda item, _n: "plex_discover_account_token_required" if item["ids"]["tmdb"] == "1" else "dated")
    fill(setup, 1, 2)
    for _ in range(worker_module.MAX_ATTEMPTS + 1):
        setup.worker.run_once()
        setup.clock.now += 61
    assert calls == ["1", "2"] + ["1"] * (worker_module.MAX_ATTEMPTS - 1)
    assert setup.queue.count() == 0
    assert setup.recorded == [cloud._signature(movie(2))]


def test_cancel_reports_a_locked_queue(setup, monkeypatch):
    from api import syncAPI

    fill(setup, 1)
    monkeypatch.setattr(queue_module.CloudQueue, "count", lambda _self: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")))
    with pytest.raises(sqlite3.OperationalError):
        worker_module.cancel(setup.cfg, "pair1")
    assert syncAPI.sqlite3 is sqlite3


@pytest.mark.parametrize("complete,left", [(True, 1), (False, 2)])
def test_titles_no_longer_planned_leave_the_queue_only_on_a_complete_run(setup, monkeypatch, complete, left):
    fill(setup, 1, 2)
    oneway.settle_queued_adds(OPS, setup.adapter.config, "history", [movie(1)], complete=complete, dbg=lambda *_a, **_k: None)
    assert setup.queue.count() == left


def test_empty_plan_clears_the_queue(setup, monkeypatch):
    fill(setup, 1)
    oneway.settle_queued_adds(OPS, setup.adapter.config, "history", [], complete=True, dbg=lambda *_a, **_k: None)
    assert setup.queue.count() == 0


def test_status_and_cancel(setup):
    fill(setup, *range(13))
    assert worker_module.status(setup.cfg) == {"pair1": {"count": 13, "seconds": 183}}
    assert worker_module.cancel(setup.cfg, "other") == 0
    assert worker_module.cancel(setup.cfg, "pair1") == 13
    assert worker_module.status(setup.cfg) == {}


def test_removing_the_pair_removes_its_queue(setup, tmp_path):
    from services.pair_state import clear_pair_state

    fill(setup, 1)
    clear_pair_state(tmp_path / "config", common._state_dir(), [scope_of(setup.cfg)])
    assert not queue_module.stored()


def test_clear_cache_keeps_the_journal_and_the_queue(tmp_path, monkeypatch):
    from api import maintenanceAPI

    kept = {"plex_discover_history.abc.json", "plex_discover_history.abc.lock", "plex_cloud_queue.cw2_x.sqlite3"}
    for name in kept | {"plex_other.json"}:
        (tmp_path / name).write_text(json.dumps({"pending": {"key": {}}}), "utf-8")
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (None, tmp_path / "config", tmp_path, None))
    assert kept.isdisjoint(row["name"] for row in maintenanceAPI._scan_provider_cache()["files"])
    maintenanceAPI._clear_cw_state_files()
    assert {path.name for path in tmp_path.iterdir() if path.is_file()} == kept


def test_empty_queue_does_not_load_the_config(setup):
    fill(setup, 1)
    setup.queue.finish(cloud._signature(movie(1)))
    setup.worker.load_config = lambda: pytest.fail("config loaded")
    assert setup.worker.run_once() == worker_module.IDLE


@pytest.fixture
def editor(setup, monkeypatch):
    from api import editorAPI

    setup.adapter.config = {}

    def adapter(view):
        setup.adapter.config = view
        return setup.adapter

    def add(view, items, *, feature, dry_run=False):
        count, unresolved = history.add(adapter(view), items)
        meta = setup.adapter._plex_history_write_meta
        skipped = set(meta["skipped_keys"])
        return {"ok": True, "count": count, "unresolved": unresolved, **meta,
                "confirmed_keys": [key for key in _split_keys(items, unresolved)[2] if key not in skipped]}
    ops = NS(add=add, capabilities=OPS.capabilities, features=OPS.features)
    monkeypatch.setattr(editorAPI, "load_config", lambda: setup.cfg)
    monkeypatch.setattr(editorAPI, "load_sync_ops", lambda _p: ops)
    monkeypatch.setattr(editorAPI, "_editor_send_targets", lambda _cfg, _f: [
        {"provider": name, "instance": "default", "history_enabled": True} for name in ("PLEX", "TRAKT")])
    monkeypatch.setattr("services.editor_removal.forget_live_reads", lambda *_a: None)
    merged = []
    monkeypatch.setattr(editorAPI, "_merge_sent_items_into_state", lambda _p, _i, _f, items, **_k: merged.extend(items))
    return NS(api=editorAPI, merged=merged,
              queue=queue_module.CloudQueue(queue_module.queue_path(queue_module.MANUAL, "default")),
              send=lambda *numbers, fallback=True: editorAPI.api_editor_send(
                  {"kind": "history", "providers": [{"provider": "PLEX", "instance": "default"}], "plex_discover_fallback": fallback,
                   "items": [movie(n) for n in numbers]}, cast(Any, None)))


def test_editor_send_queues_the_rest(setup, editor, monkeypatch):
    outcomes_for(monkeypatch, lambda _item, n: "dated" if n <= 6 else "plex_discover_rate_limited")
    data = editor.send(*range(1, 21))
    row = data["results"][0]
    assert (data["ok"], data["confirmed"], data["queued"], data["skipped"], data["unresolved"]) == (True, 6, 14, 0, 0)
    assert "issues" not in row
    assert len(row["result"]["cloud_results"]) == 6
    assert row["result"]["queue_seconds"] == 183
    assert not editor.merged
    assert editor.queue.meta()["scope"] == queue_module.MANUAL
    assert editor.queue.count() == 14 and setup.queue.count() == 0


def test_copy_adds_up_queued_titles(setup, editor, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    monkeypatch.setattr(editor.api, "COPY_BATCH", 3)
    monkeypatch.setattr(editor.api, "api_editor_send_missing", lambda *_a: {"results": [{"ok": True, "missing": list(range(8)), "present": 0}]})
    data = editor.api.api_editor_send_copy({"kind": "history", "plex_discover_fallback": True, "accounts": [
        {"provider": "PLEX", "instance": "default", "items": [movie(n) for n in range(1, 9)]}]}, None)
    result = data["results"][0]["result"]
    assert (data["ok"], result["queued"], result["skipped"], result["queue_seconds"]) == (True, 8, 0, 122)


def test_editor_send_without_the_fallback_never_queues(setup, editor, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    data = editor.send(1, 2, fallback=False)
    assert not calls and data["unresolved"] == 2 and not queue_module.stored()


def test_worker_writes_an_editor_queue_and_records_failures(setup, editor, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    editor.send(1, 2)
    setup.cfg["pairs"].clear()
    setup.clock.now += 120
    failures = []
    monkeypatch.setattr(worker_module.Worker, "_record_failure", lambda _s, row, outcome, instance: failures.append((row["item"]["title"], outcome, instance)))
    outcomes_for(monkeypatch, lambda item, _n: "dated" if item["ids"]["tmdb"] == "1" else "plex_discover_not_found")
    setup.worker.run_once()
    assert setup.recorded == [cloud._signature(movie(1))]
    assert failures == [("Movie 2", "plex_discover_not_found", "default")]
    assert editor.queue.count() == 0


def test_failed_editor_title_is_an_event(setup, tmp_path, monkeypatch):
    from cw_platform.event_archive import recorder

    rows = []
    monkeypatch.setattr(recorder, "record_events", lambda events, **_k: rows.extend(events))
    item = {"type": "episode", "series_title": "Example", "title": "Pilot", "season": 1, "episode": 2, "ids": {"tmdb": "5"}, "_cw_queue_key": "tmdb:9#s01e02"}
    setup.worker._record_failure({"item": item}, "plex_discover_not_found", "default")
    assert [(r["event_type"], r["title"], r["season"], r["episode"], r["destination_provider"], r["reason_code"]) for r in rows] == [
        ("write_failed", "Example", 1, 2, "PLEX", "plex_discover_not_found")]
    setup.worker._record_failure({"item": item}, "plex_discover_not_found", "default")
    assert rows[0]["event_hash"] != rows[1]["event_hash"]


def test_sending_a_queued_title_again_uses_the_new_date(setup, editor, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    editor.send(1, 2)
    monkeypatch.setitem(globals(), "WATCHED", 1_400_000_000)
    editor.send(1)
    assert editor.queue.count() == 2
    assert editor.queue.next()["epoch"] == 1_400_000_001


def test_queue_of_a_removed_plex_profile_is_dropped(setup, editor, monkeypatch):
    calls = outcomes_for(monkeypatch, lambda *_a: "dated")
    queue_module.CloudQueue(queue_module.queue_path(queue_module.MANUAL, "PLEX-P01")).put(
        [(cloud._signature(movie(1)), movie(1), WATCHED)], meta={"scope": queue_module.MANUAL, "instance": "PLEX-P01", "account": "account-uuid"})
    setup.worker.run_once()
    assert not calls and not queue_module.stored()


def test_editor_queue_status_cancel_and_shared_time(setup, editor, monkeypatch):
    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    fill(setup, *range(30, 36))
    editor.send(1, 2)
    rows = {row["provider"]: row for row in editor.api.api_editor_send_providers("history", None)["providers"]}
    assert rows["PLEX"]["cloud_queue"] == {"count": 2, "seconds": 122}
    assert "cloud_queue" not in rows["TRAKT"]
    assert worker_module.status(setup.cfg) == {"pair1": {"count": 6, "seconds": 122}}
    assert editor.api.api_editor_cancel_cloud_queue("default", None) == {"ok": True, "removed": 2}
    assert editor.queue.count() == 0 and setup.queue.count() == 6


def test_editor_queue_cancel_checks_access_and_locks(setup, editor, monkeypatch):
    from fastapi import HTTPException

    outcomes_for(monkeypatch, lambda *_a: "plex_discover_rate_limited")
    editor.send(1)
    monkeypatch.setattr(queue_module.CloudQueue, "count", lambda _self: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")))
    assert editor.api.api_editor_cancel_cloud_queue("default", None)["ok"] is False
    monkeypatch.setattr(editor.api, "_filter_targets_for_request", lambda *_a: [])
    with pytest.raises(HTTPException):
        editor.api.api_editor_cancel_cloud_queue("default", None)


def test_deferred_cloud_titles_are_not_remembered_as_sent(setup, editor):
    keys = ["tmdb:1", "tmdb:2"]
    result = {"confirmed": 1, "confirmed_keys": keys[:1], "skipped_keys": keys[1:], "deferred_keys": keys[1:],
              "cloud_outcomes": {keys[1]: "queued"}}
    assert editor.api._items_confirmed_by_send("history", [movie(1), movie(2)], result) == [movie(1)]


def test_titles_deferred_by_another_provider_stay_remembered(setup, editor):
    keys = ["tmdb:1", "tmdb:2"]
    result = {"confirmed": 1, "confirmed_keys": keys[:1], "accepted_keys": keys, "skipped_keys": keys[1:], "deferred_keys": keys[1:]}
    assert editor.api._items_confirmed_by_send("history", [movie(1), movie(2)], result) == [movie(1), movie(2)]


@pytest.mark.parametrize("enabled", [True, False])
def test_settling_never_connects_to_the_server(setup, monkeypatch, enabled):
    fill(setup, 1)
    monkeypatch.setattr(OPS, "_adapter", lambda _cfg: pytest.fail("connected to Plex"))
    cfg = {**setup.adapter.config, "plex": {"history": {"discover_fallback": enabled}}}
    assert OPS.settle_queued_adds(cfg, [], feature="history") == int(enabled)
