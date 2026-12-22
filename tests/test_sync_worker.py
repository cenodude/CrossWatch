# tests/test_sync_worker.py
# CrossWatch - Sync subprocess lifecycle and shared provider coordination
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import subprocess
import sys
import threading
import time

import pytest

from cw_platform import run_control, simkl_http, trakt_http
from cw_platform.local_db.operation_lock import exclusive_operation, operation_busy
from services import sync_supervisor as supervisor
from services.sync_execution import process_enabled
from test_orchestrator_dry_run_no_side_effects import _cfg


@pytest.fixture
def job(config_base, monkeypatch):
    monkeypatch.delenv("CW_SYNC_EXECUTION", raising=False)
    monkeypatch.delenv("CROSSWATCH_DB", raising=False)
    run_control.clear_cancel()
    supervisor.startup()
    yield dict(run_id="worker-test", config={"pairs": []}, scope=None, dry_run=True, pair_scope_ids=[],
               write_state_json=False, review=None, trigger={"kind": "manual"})
    run_control.clear_cancel()
    run_control.clear_queue_stop()
    supervisor.startup()


def test_process_mode_and_explicit_rollback(job, monkeypatch):
    assert process_enabled({})
    assert not process_enabled({"runtime": {"sync_execution": "thread"}})
    monkeypatch.setenv("CW_SYNC_EXECUTION", "thread")
    assert not process_enabled({"runtime": {"sync_execution": "process"}})


@pytest.fixture
def summary_api(config_base, monkeypatch):
    from api import syncAPI

    monkeypatch.setattr(syncAPI, "SUMMARY", {"run_id": "test", "running": True, "timeline": {}})
    monkeypatch.setattr(syncAPI, "_PROVIDER_COUNTS_CACHE", {"data": None, "ts": 0.0})
    monkeypatch.setattr(syncAPI, "_env", lambda: (lambda: {"pairs": []}, None))
    monkeypatch.setattr(syncAPI, "_rt", lambda: ({"SYNC": []}, {}, None, None, None, None, None, str))
    return syncAPI


def _read_summary(api):
    return json.loads(bytes(api.api_run_summary().body))


def test_summary_polls_preserve_all_feature_progress_without_recounting(summary_api, config_base, monkeypatch):
    from cw_platform.orchestrator._state_store import StateStore
    from services.run_summary import FEATURES

    api = summary_api
    store = StateStore(config_base)
    calls = []
    count = StateStore.provider_feature_counts

    def tracked(self, feature, **kwargs):
        calls.append(feature)
        return count(self, feature, **kwargs)

    monkeypatch.setattr(StateStore, "provider_feature_counts", tracked)
    store.save_feature_baseline(provider="PLEX", feature="watchlist", items={"movie:1": {"title": "One"}})
    api._seed_summary_provider_counts("pre")
    for i, feature in enumerate(FEATURES, 1):
        store.save_feature_baseline(provider="PLEX", feature=feature,
                                    items={"movie:1": {"title": "One"}, "movie:2": {"title": "Two"}})
        api.SUMMARY.setdefault("features", {})[feature] = {"added": i}
        snap = _read_summary(api)
        assert snap["provider_counts"]["PLEX"] == 1
        assert snap["features"][feature]["added"] == i
    assert calls == ["watchlist"]
    api._parse_sync_line("[SYNC] exit code: 0")
    for _ in range(3):
        snap = _read_summary(api)
        assert snap["provider_counts"]["PLEX"] == snap["provider_counts_post"]["PLEX"] == 2
        assert snap["provider_counts_pre"]["PLEX"] == 1
    assert calls == ["watchlist", "watchlist"]


def test_summary_reuses_watchlist_counts_for_history_and_ratings(summary_api, config_base, monkeypatch):
    from api.dashboardAPI import _feature_library_totals
    from cw_platform.orchestrator._state_store import StateStore

    api = summary_api
    store = StateStore(config_base)
    store.save_feature_baseline(provider="PLEX", feature="watchlist", items={"movie:1": {"title": "One"}})
    api._seed_summary_provider_counts("pre")
    monkeypatch.setattr(api, "_provider_counts_from_db", lambda: pytest.fail("Unchanged watchlist recounted"))
    for feature, n in (("history", 4), ("ratings", 3)):
        store.save_feature_baseline(provider="PLEX", feature=feature,
                                    items={f"movie:{i}": {"title": str(i)} for i in range(n)})
    api._parse_sync_line("[SYNC] exit code: 0")
    assert _read_summary(api)["provider_counts"]["PLEX"] == 1
    assert _feature_library_totals(config_base, {"history", "ratings"}, {}) == {"history": 4, "ratings": 3}


def test_summary_skips_global_count_for_managed_profiles(summary_api, monkeypatch):
    api = summary_api
    api.SUMMARY["running"] = False
    monkeypatch.setattr(api, "_request_user", lambda _: {"id": "alice", "is_admin": False})
    monkeypatch.setattr(api, "_provider_counts_from_db", lambda: pytest.fail("Unscoped count requested"))
    assert _read_summary(api)["provider_counts"] == {}


def test_summary_refresh_after_external_edit_is_nonblocking_and_shared(summary_api, config_base, monkeypatch):
    from cw_platform.orchestrator._state_store import StateStore

    api = summary_api
    store = StateStore(config_base)
    store.save_feature_baseline(provider="PLEX", feature="watchlist", items={"movie:1": {"title": "One"}})
    api._seed_summary_provider_counts("post")
    api.SUMMARY["running"] = False
    store.save_feature_baseline(provider="PLEX", feature="watchlist", items={})
    started, release = threading.Event(), threading.Event()
    reads = []
    original = api._provider_counts_from_db

    def paused():
        reads.append(1)
        started.set()
        release.wait(5)
        return original()

    monkeypatch.setattr(api, "_provider_counts_from_db", paused)
    try:
        assert _read_summary(api)["provider_counts"]["PLEX"] == 1
        assert started.wait(2)
        for _ in range(4):
            assert _read_summary(api)["provider_counts"]["PLEX"] == 1
    finally:
        release.set()
    assert api._PROVIDER_COUNTS_LOCK.acquire(timeout=5)
    api._PROVIDER_COUNTS_LOCK.release()
    assert _read_summary(api)["provider_counts"]["PLEX"] == 0
    assert reads == [1]


def test_summary_failed_read_does_not_replace_counts_or_mark_them_current(summary_api, monkeypatch):
    api = summary_api
    revision = [1]
    monkeypatch.setattr(api, "_watchlist_revision", lambda: tuple(revision))
    values = iter([{"PLEX": 5}, None, {}])
    monkeypatch.setattr(api, "_provider_counts_from_db", lambda: next(values))
    api._seed_summary_provider_counts("pre")
    with monkeypatch.context() as patch:
        patch.setattr(api, "_watchlist_revision", lambda: None)
        patch.setattr(api, "_provider_counts_from_db", lambda: {})
        api._seed_summary_provider_counts("post")
        assert api.SUMMARY["provider_counts_post"]["PLEX"] == 5
        assert api._PROVIDER_COUNTS_CACHE["revision"] == (1,)
    revision[0] = 2
    api._seed_summary_provider_counts("post")
    assert api.SUMMARY["provider_counts_post"]["PLEX"] == 5
    assert api._PROVIDER_COUNTS_CACHE["revision"] == (1,)
    api._seed_summary_provider_counts("post")
    assert api.SUMMARY["provider_counts_post"]["PLEX"] == 0
    assert api._PROVIDER_COUNTS_CACHE["revision"] == (2,)


def test_sync_execution_config_default_and_external_edits(job, config_base):
    from cw_platform import config_base as config

    path = config_base / "config.json"
    path.write_text(json.dumps({"runtime": {"snapshot_ttl_sec": 60}}), encoding="utf-8")
    config.save_config(config.load_config())
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["runtime"]["sync_execution"] == "process"
    assert saved["runtime"]["snapshot_ttl_sec"] == 60
    assert process_enabled(config.load_config())

    saved["runtime"]["sync_execution"] = "thread"
    path.write_text(json.dumps(saved), encoding="utf-8")
    assert not process_enabled(config.load_config())
    config.save_config(config.load_config())
    assert json.loads(path.read_text(encoding="utf-8"))["runtime"]["sync_execution"] == "thread"

    saved["runtime"]["sync_execution"] = "process"
    path.write_text(json.dumps(saved), encoding="utf-8")
    assert process_enabled(config.load_config())


def test_worker_streams_and_exits(job):
    events = []
    result = supervisor.supervise(job, events.append, lambda *_: None)
    assert result["ok"] and not result["cancelled"]
    assert any('"run:done"' in event for event in events)
    assert not operation_busy(kind="sync")


def test_second_worker_cannot_start(job):
    with exclusive_operation(kind="sync"):
        with pytest.raises(RuntimeError, match="database_operation_busy"):
            supervisor.supervise(job, pytest.fail, lambda *_: None)


@pytest.mark.parametrize("finished", [False, True])
def test_external_sync_is_busy_but_cannot_be_cancelled_locally(job, monkeypatch, finished):
    from api import syncAPI

    running = {}
    if finished:
        thread = threading.Thread(target=lambda: None)
        thread.start()
        thread.join()
        running["SYNC"] = thread
    runtime = ({}, running, threading.Lock(), None, None, None, None, None, lambda *_: None)
    monkeypatch.setattr(syncAPI, "_rt", lambda: runtime)
    monkeypatch.setattr(syncAPI, "SUMMARY", {"run_id": "previous"})
    with exclusive_operation(kind="sync"):
        assert syncAPI._is_sync_running()
        result = syncAPI.api_cancel_sync()
        assert result["running"] and not result["ok"]
        assert not run_control.cancel_requested("previous")
        assert syncAPI.SUMMARY == {"run_id": "previous"}


def test_cancel_while_waiting_for_maintenance(job):
    def cancel():
        deadline = time.monotonic() + 15
        while not operation_busy(kind="sync") and time.monotonic() < deadline:
            time.sleep(0.05)
        run_control.request_cancel(job["run_id"])

    with exclusive_operation():
        thread = threading.Thread(target=cancel, daemon=True)
        thread.start()
        with pytest.raises(run_control.SyncCancelled):
            supervisor.supervise(job, lambda _: None, lambda *_: None)
        thread.join(1)
    assert not operation_busy(kind="sync")


def test_parent_pipe_loss_cancels_worker(job):
    with exclusive_operation():
        with supervisor._launch() as proc:
            assert proc.stdin is not None and proc.stdout is not None
            proc.stdin.write(json.dumps(job).encode() + b"\n")
            proc.stdin.flush()
            assert json.loads(proc.stdout.readline())[1] == "ready"
            proc.stdin.close()
            proc.wait(timeout=25)
    assert not operation_busy(kind="sync")


def test_missing_worker_pipe_closes_remaining_stream(job, monkeypatch):
    with subprocess.Popen([sys.executable, "-c", "pass"], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as proc:
        monkeypatch.setattr(supervisor, "_launch", lambda: proc)
        with pytest.raises(RuntimeError, match="communication pipes unavailable"):
            supervisor.supervise(job, pytest.fail, pytest.fail)
        assert proc.stdin is not None and proc.stdin.closed
        assert proc.poll() is not None


@pytest.mark.parametrize("kind", ["review", "feature", "review_state"])
def test_noninteractive_worker_rejects_review_messages(job, monkeypatch, kind):
    script = """
import json, os, sys
job = json.loads(sys.stdin.readline())
print(json.dumps([job["run_id"], "ready", [os.getpid()]]), flush=True)
sys.stdin.readline()
print(json.dumps([job["run_id"], sys.argv[1], []]), flush=True)
"""
    def launch():
        return subprocess.Popen([sys.executable, "-c", script, kind], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    monkeypatch.setattr(supervisor, "_launch", launch)
    with pytest.raises(RuntimeError, match=f"Unexpected sync worker {kind.replace('_', ' ')}"):
        supervisor.supervise(job, pytest.fail, pytest.fail)


def test_abnormal_exit_is_not_replayed(job, monkeypatch):
    launched = []

    def crash():
        launched.append(True)
        script = "import sys, os, json; j=json.loads(sys.stdin.readline()); print(json.dumps([j['run_id'],'ready',[os.getpid()]]),flush=True); sys.stdin.readline(); sys.exit(7)"
        return subprocess.Popen([sys.executable, "-c", script],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    from cw_platform.event_archive.recorder import record_run_started, get_conn

    record_run_started(job["run_id"])
    monkeypatch.setattr(supervisor, "_launch", crash)
    with pytest.raises(RuntimeError, match="interrupted"):
        supervisor.supervise(job, pytest.fail, lambda *_: None)
    assert launched == [True]
    conn = get_conn()
    assert conn is not None
    row = conn.execute("SELECT status FROM sync_runs WHERE run_id=?", (job["run_id"],)).fetchone()
    assert row is not None and row[0] == "failed"


@pytest.mark.parametrize("stage", ["read", "write"])
def test_worker_memory_failure_is_fatal_and_never_replays_writes(job, monkeypatch, config_base, stage):
    from cw_platform.event_archive.recorder import get_conn

    script = """
import os, sys, pytest
from pathlib import Path
sys.path.insert(0, "tests")
from test_interactive_sync import item, setup_ops
from cw_platform.sync_worker import main
root = Path(os.environ["CONFIG_BASE"])
src, dst = setup_ops(root, pytest.MonkeyPatch(), [item(1), item(2)])
def fail_read(*args, **kwargs):
    raise MemoryError()
def fail_write(cfg, items, **kwargs):
    with (root / "accepted.txt").open("a") as out:
        print(items[0]["title"], file=out)
    raise MemoryError()
if sys.argv[1] == "read":
    src.build_index = fail_read
dst.add = fail_write
sys.exit(main())
"""
    def launch():
        return subprocess.Popen([sys.executable, "-c", script, stage], cwd=supervisor._ROOT,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    events = []
    cfg = _cfg(False)
    cfg["pairs"].append({**cfg["pairs"][0], "id": "p2"})
    job.update(config=cfg, dry_run=False, pair_scope_ids=["p1", "p2"], write_state_json=True)
    monkeypatch.setattr(supervisor, "_launch", launch)
    with pytest.raises(MemoryError, match="Sync ran out of memory"):
        supervisor.supervise(job, events.append, lambda *_: None)
    path = config_base / "accepted.txt"
    if stage == "read":
        assert not path.exists()
    else:
        assert len(path.read_text().splitlines()) == 1
    assert any('"run:failed"' in event for event in events)
    assert not any('"run:done"' in event or 'apply:add:retry' in event for event in events)
    conn = get_conn()
    assert conn is not None
    row = conn.execute("SELECT status, errors FROM sync_runs WHERE run_id=?", (job["run_id"],)).fetchone()
    assert row is not None and tuple(row) == ("failed", 1)
    assert not operation_busy(kind="sync")


def test_worker_and_watcher_share_trakt_reservations(job, monkeypatch):
    pacing = supervisor.Pacing()
    monkeypatch.setenv("CW_TRAKT_PACING", "1")
    trakt_http.reset()
    try:
        assert pacing.handle("trakt", ["user:example", "POST", True]) == 0
        assert trakt_http.reserve_request("user:example", "POST", False) > 0
        pacing.handle("trakt_block", ["user:example", "GET", 30])
        assert trakt_http.reserve_request("user:example", "GET", False) > 20
    finally:
        trakt_http.reset()


def test_simkl_gate_released_on_worker_loss(job, monkeypatch):
    pacing = supervisor.Pacing()
    monkeypatch.setattr(simkl_http, "_NEXT_REQUEST", 0)
    monkeypatch.setattr(simkl_http, "_NEXT_POST", 0)
    try:
        assert pacing.handle("simkl", ["POST", ""]) == 0
        assert simkl_http._PACE_LOCK.locked()
    finally:
        pacing.simkl.close()
    assert not simkl_http._PACE_LOCK.locked()
    assert simkl_http._NEXT_POST > time.monotonic()


def test_interactive_worker_retains_review_and_applies_only_selection(job, monkeypatch, config_base):
    from api import syncAPI
    from services import interactive_sync as svc

    script = """
import sys, os, pytest, json
from pathlib import Path
sys.path.insert(0, "tests")
from test_interactive_sync import item, setup_ops
from cw_platform.sync_worker import main
root = Path(os.environ["CONFIG_BASE"])
src, dst = setup_ops(root, pytest.MonkeyPatch(), [item(1), item(2)])
from providers.sync import _log
build_index = src.build_index
def logged(*args, **kwargs):
    _log.worker_log("SYNC", "worker preview message")
    return build_index(*args, **kwargs)
src.build_index = logged
code = main()
assert "crosswatch" not in sys.modules
if dst.add_calls:
    (root / "written.json").write_text(json.dumps(dst.add_calls))
sys.exit(code)
"""
    def launch():
        return subprocess.Popen([sys.executable, "-c", script], cwd=supervisor._ROOT,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    monkeypatch.setattr(supervisor, "_launch", launch)
    cfg = _cfg(False)
    monkeypatch.setattr(syncAPI, "_env", lambda: (lambda: cfg, lambda *_: pytest.fail("unexpected save")))
    session = svc.Session(pair_id="p1", owner="local")
    try:
        logs = []
        with monkeypatch.context() as patch:
            patch.setattr(syncAPI, "_rt", lambda: (None,) * 8 + (lambda *args: logs.append(args),))
            svc.refresh(session, cfg, {})
        assert session.status == "review"
        assert ("SYNC", "worker preview message") in logs
        assert not (config_base / "written.json").exists()
        selected = {key for key, row in session.plan.rows.items() if row["item"]["title"] == "Movie 1"}
        assert len(selected) == 1
        svc.apply(session, cfg, selected)
        assert session.status == "complete", session.message
        assert session.report is not None
        assert session.report["outcome"] == "success"
        calls = json.loads((config_base / "written.json").read_text())
        assert [[row["title"] for row in call] for call in calls] == [["Movie 1"]]
    finally:
        session.close()

def _replace_worker_execution(monkeypatch, body):
    script = """
import sys, time
from types import SimpleNamespace
from cw_platform.sync_worker import main
from cw_platform.run_control import SyncCancelled
from services import sync_execution
""" + body + """
sync_execution.execute = execute
sys.exit(main())
"""
    def launch():
        return subprocess.Popen([sys.executable, "-c", script], cwd=supervisor._ROOT,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    monkeypatch.setattr(supervisor, "_launch", launch)


@pytest.mark.parametrize("failure", [run_control.SyncCancelled, RuntimeError, MemoryError])
def test_interrupted_apply_reports_partial_work(job, monkeypatch, failure):
    from cw_platform.interactive_reads import ReviewReads
    from cw_platform.orchestrator._interactive import InteractivePlan
    from services.interactive_sync import Session
    from services.interactive_sync_report import SyncReport
    from services.sync_execution import review_request

    _replace_worker_execution(monkeypatch, """
def execute(job, progress, plan, stats, log):
    plan.seen.add("one")
    plan.completed_features.add("history")
    plan.failed_features.add("ratings")
    plan.guards.append({"id": "guard"})
    plan.status_mappings.append({"id": "mapping"})
    plan.notices.append({"message": "partial"})
    raise """ + failure.__name__ + "()\n")
    reads = ReviewReads()
    try:
        plan = InteractivePlan(preview=False, selected={"one", "two"}, reads=reads)
        job["review"] = review_request(plan)
        with pytest.raises(failure):
            supervisor.supervise(job, lambda *_: None, lambda *_: None, plan)
        session = Session(pair_id="p1", owner="user")
        result = {"cancelled": True} if failure is run_control.SyncCancelled else None
        report = SyncReport().finish(session, plan, result)
        assert report["requested"] == 2
        assert report["reached_execution"] == 1
        assert report["not_reached"] == 1
        assert plan.completed_features == {"history"}
        assert plan.failed_features == {"ratings"}
        assert plan.guards == [{"id": "guard"}]
        assert plan.status_mappings == [{"id": "mapping"}]
        assert plan.notices == [{"message": "partial"}]
    finally:
        reads.close()


def test_terminal_worker_message_ends_output():
    from io import BytesIO
    from cw_platform.sync_worker import Channel

    out = BytesIO()
    channel = Channel(BytesIO(), out, "run")
    channel.send("result", [{}, None])
    channel.send("log", ["SYNC", "late"])
    with pytest.raises(run_control.SyncCancelled):
        channel.request("trakt")
    assert json.loads(out.getvalue()) == ["run", "result", [{}, None]]


def test_late_worker_log_does_not_change_success(job, monkeypatch):
    script = """
import json, os, sys
job = json.loads(sys.stdin.readline())
def send(kind, value):
    print(json.dumps([job["run_id"], kind, value]), flush=True)
send("ready", [os.getpid()])
sys.stdin.readline()
send("result", [{"ok": True}, None])
send("log", ["SYNC", "late"])
"""
    def launch():
        return subprocess.Popen([sys.executable, "-c", script], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    monkeypatch.setattr(supervisor, "_launch", launch)
    assert supervisor.supervise(job, pytest.fail, pytest.fail) == {"ok": True}


def test_worker_stuck_after_result_is_reaped(job, monkeypatch):
    script = """
import json, os, sys, time
job = json.loads(sys.stdin.readline())
print(json.dumps([job["run_id"], "ready", [os.getpid()]]), flush=True)
sys.stdin.readline()
print(json.dumps([job["run_id"], "result", [{"ok": True}, None]]), flush=True)
time.sleep(5)
"""
    proc = subprocess.Popen([sys.executable, "-c", script], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    monkeypatch.setattr(supervisor, "_launch", lambda: proc)
    monkeypatch.setattr(supervisor, "_EXIT_TIMEOUT", 0.2, raising=False)
    finished = []
    monkeypatch.setattr(supervisor, "_finish_interrupted", lambda *args: finished.append(args))
    try:
        assert supervisor.supervise(job, pytest.fail, pytest.fail) == {"ok": True}
        assert proc.poll() is not None
        assert finished == []
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def test_quota_visible_in_server_and_blocks_next_worker(job, monkeypatch):
    from providers.auth import _auth_WETRAKR as we
    from providers.sync.mdblist import _auth as mdb
    from providers.sync.simkl import _common as simkl
    from providers.sync.wetrakr import _common as limits

    for module in (mdb, simkl, we):
        monkeypatch.setattr(module, "_QUOTA_SEEN", {})
    monkeypatch.setattr(mdb, "_DAILY_BLOCKS", {})
    monkeypatch.setattr(limits, "_STATES", {})
    _replace_worker_execution(monkeypatch, """
def execute(job, progress, plan, stats, log):
    from providers.auth import _auth_WETRAKR as we
    from providers.sync.mdblist import _auth as mdb
    from providers.sync.simkl import _common as simkl
    from providers.sync.wetrakr import _common as limits
    block = {"api_key": "test-key"}
    key = mdb._quota_key(block)
    if job["run_id"] == "second":
        return {"mdb": mdb.daily_blocked_until(key), "we": limits.blocked_until("test", "GET")}
    mdb.record_quota(block, {"x-ratelimit-remaining": "0"}, started_at=time.time())
    mdb._block_daily(key, SimpleNamespace(headers={"retry-after": "120"}))
    we.record_quota({"access_token": "test"}, {"x-quota-remaining": "4"}, started_at=time.time())
    limits.blocked_until("test", "DAILY", time.time() + 120)
    simkl.record_quota("test", {"x-ratelimit-remaining": "7"})
    return {}
""")
    supervisor.supervise(job, lambda *_: None, lambda *_: None)
    assert mdb.latest_quota({"api_key": "test-key"})["daily_remaining"] == 0
    assert we.latest_quota({"access_token": "test"})["daily_remaining"] == 4
    assert simkl.latest_quota("test")["daily_remaining"] == 7
    job["run_id"] = "second"
    blocks = supervisor.supervise(job, lambda *_: None, lambda *_: None)
    assert blocks["mdb"] > time.time()
    assert blocks["we"] > time.time()


def test_worker_logs_and_progress_keep_their_pair(job, monkeypatch):
    from cw_platform.log_context import log_pair_id

    _replace_worker_execution(monkeypatch, """
def execute(job, progress, plan, stats, log):
    from cw_platform.log_context import log_pair_id
    token = log_pair_id.set("pair-a")
    log("SYNC", "pair line")
    progress("pair progress")
    log_pair_id.reset(token)
    log("SYNC", "run line")
    return {}
""")
    seen = []
    supervisor.supervise(job, lambda line: seen.append(("progress", line, log_pair_id.get())),
                         lambda tag, line: seen.append((tag, line, log_pair_id.get())))
    ours = [entry for entry in seen if entry[1] in {"pair line", "pair progress", "run line"}]
    assert ours == [("SYNC", "pair line", "pair-a"), ("progress", "pair progress", "pair-a"), ("SYNC", "run line", "")]
    assert log_pair_id.get() == ""


def test_movieparadise_limits_and_write_slot_shared_with_server(job, monkeypatch):
    from cw_platform import movieparadise_http as mp

    mp.reset()
    lock = mp._account("user:1").write_lock
    held, release = threading.Event(), threading.Event()

    def hold():
        with lock:
            held.set()
            release.wait(10)

    holder = threading.Thread(target=hold, daemon=True)
    holder.start()
    assert held.wait(5)
    timer = threading.Timer(1.0, release.set)
    attempts = []
    original = supervisor.Pacing.handle

    def handle(self, kind, args):
        result = original(self, kind, args)
        if kind == "movieparadise_write" and args[1]:
            attempts.append(result)
            if len(attempts) == 1:
                timer.start()
        return result

    monkeypatch.setattr(supervisor.Pacing, "handle", handle)
    _replace_worker_execution(monkeypatch, """
def execute(job, progress, plan, stats, log):
    from cw_platform import movieparadise_http as mp
    if job["run_id"] == "second":
        try:
            mp.before_request("user:1", background=True)
        except mp.LimitReached as exc:
            return {"policy": exc.policy}
        return {"policy": None}
    started = time.monotonic()
    with mp.write_slot("user:1"):
        waited = time.monotonic() - started
    mp.record_response("user:1", 429, {"Retry-After": "120", "X-RateLimit-Policy": "write_items"})
    mp.record_capabilities("user:1", {"limits": {"write_items_per_day": 500}})
    return {"waited": waited}
""")
    try:
        result = supervisor.supervise(job, lambda *_: None, lambda *_: None)
        assert attempts[0] is False and attempts[-1] is True
        assert result["waited"] >= 0.8
        assert "write_items" in mp.current_waits("user:1")
        assert mp.quota("user:1")["limits"]["write_items_per_day"] == 500
        free = []
        probe = threading.Thread(target=lambda: free.append(lock.acquire(blocking=False) and (lock.release() or True)))
        probe.start()
        probe.join(5)
        assert free == [True]
        job["run_id"] = "second"
        assert supervisor.supervise(job, lambda *_: None, lambda *_: None) == {"policy": "write_items"}
    finally:
        release.set()
        timer.cancel()
        holder.join(5)
        mp.reset()


def test_worker_preserves_edits_and_reconnected_accounts(job, monkeypatch):
    from copy import deepcopy
    from cw_platform import config_base

    cfg = config_base.load_config()
    cfg["plex"].update(account_token="before", server_url="old")
    config_base.save_config(cfg)
    snapshot = config_base.load_config()
    new = deepcopy(snapshot)
    new["plex"].update(account_token="after", server_url="new")
    new["sync"]["dry_run"] = True
    config_base.save_config(new)
    monkeypatch.setattr(config_base, "_SYNC_CONFIG", snapshot)
    stale = deepcopy(snapshot)
    stale["plex"]["server_url"] = "stale"
    stale["pairs"] = [{"id": "temporary"}]
    config_base.save_config(stale)
    fresh = config_base.load_config()
    assert fresh["plex"]["server_url"] == "new"
    assert fresh["plex"]["account_token"] == "after"
    assert fresh["sync"]["dry_run"] is True
    assert fresh["pairs"] == new["pairs"]


def test_worker_persists_repeated_playlist_and_metadata_saves(job, monkeypatch):
    from copy import deepcopy
    from types import SimpleNamespace
    from cw_platform import config_base
    from services import playlists

    cfg = config_base.load_config()
    cfg["playlists"] = {"endpoints": [
        {"id": "a", "provider": "TRAKT", "playlist_id": "1", "name": "old", "missing": True},
        {"id": "b", "provider": "TRAKT", "playlist_id": "2", "name": "other"},
    ], "mappings": [], "rulesets": []}
    config_base.save_config(cfg)
    worker = config_base.load_config()
    monkeypatch.setattr(config_base, "_SYNC_CONFIG", deepcopy(worker))

    def edit(current):
        current["sync"]["dry_run"] = True
        endpoints = current["playlists"]["endpoints"]
        endpoints[0]["name"] = "renamed"
        endpoints[1]["playlist_id"] = "replacement"
        endpoints.reverse()

    config_base.update_config(edit)
    snapshot = SimpleNamespace(items=[1])
    monkeypatch.setattr(playlists, "_resource_meta", lambda *_: {})
    monkeypatch.setattr(playlists, "_endpoint_snapshot", lambda *_: (snapshot, False))
    monkeypatch.setattr(playlists, "_write_items_cache", lambda *_: None)
    for count in (1, 2):
        worker["metadata"]["locale"] = f"locale-{count}"
        worker["plex"]["server_url"] = f"http://server-{count}"
        snapshot.items = list(range(count))
        playlists.refresh_mapping_endpoints(worker, {"source_endpoint": "a"})
        playlists.refresh_mapping_endpoints(worker, {"source_endpoint": "b"})
        saved = config_base.load_config()
        other, first = saved["playlists"]["endpoints"]
        assert first["name"] == "renamed"
        assert first["item_count"] == count
        assert first["last_synced"] > 0
        assert "missing" not in first
        assert other["playlist_id"] == "replacement" and "last_synced" not in other
        assert saved["metadata"]["locale"] == f"locale-{count}"
        assert saved["plex"]["server_url"] == f"http://server-{count}"
        assert saved["sync"]["dry_run"] is True


@pytest.mark.parametrize("provider,method", [
    ("plex", "delete"), ("plex", "post"), ("emby", "delete"), ("emby", "post"),
    ("jellyfin", "delete"), ("jellyfin", "post"),
])
def test_webhook_retries_with_rotated_trakt_token(job, monkeypatch, provider, method):
    from importlib import import_module
    from types import SimpleNamespace
    from cw_platform import config_base
    from providers.auth import _auth_TRAKT

    webhook = import_module("providers.webhooks." + provider)
    cfg = config_base.load_config()
    cfg["trakt"].update(client_id="cid", client_secret="secret", auth_method="app",
                        access_token="old", refresh_token="oldrt", expires_at=int(time.time()) + 600)
    config_base.save_config(cfg)
    stale = config_base.load_config()
    stale["auth"] = {"trakt": {"access_token": "old"}}
    config_base.update_config(lambda current: current["sync"].update(dry_run=True))
    tokens, requests = [], []

    def refresh(*args, **kwargs):
        requests.append(kwargs["json"]["refresh_token"])
        return SimpleNamespace(status_code=200, json=lambda: dict(
            access_token="fresh", refresh_token="rotated", expires_in=86400))

    def request(*args, **kwargs):
        tokens.append(kwargs["headers"]["Authorization"])
        return SimpleNamespace(status_code=401 if tokens[-1] == "Bearer old" else 200,
                               request=SimpleNamespace(headers=kwargs["headers"]))

    monkeypatch.setattr(_auth_TRAKT.requests, "post", refresh)
    monkeypatch.setattr(webhook, "trakt_paced_request", request)
    via_sink = provider == "plex" and method == "post"
    if via_sink:
        from providers.scrobble.trakt import sink

        monkeypatch.setattr(sink, "_TOKEN_OVERRIDE", {})
        monkeypatch.setattr(sink, "trakt_paced_request", request)
    for _ in range(2):
        if method == "post":
            response = webhook._post_trakt("/test", {}, stale)
        else:
            response = webhook._del_trakt("/test", stale)
        assert response.status_code == 200
    expected = ["Bearer old", "Bearer fresh"]
    assert tokens == expected + (["Bearer fresh"] if via_sink else expected)
    assert requests == ["oldrt"]
    saved = config_base.load_config()
    assert saved["trakt"]["access_token"] == "fresh"
    assert saved["trakt"]["refresh_token"] == "rotated"
    assert saved["sync"]["dry_run"] is True


def test_progress_rechecks_playback_between_batches(job, monkeypatch):
    from cw_platform.orchestrator import _applier, _playing_now
    from cw_platform.id_map import canonical_key

    items = [dict(type="movie", ids={"tmdb": str(i)}) for i in (1, 2)]
    writes = []
    def write(batch):
        writes.extend(batch)
        return dict(ok=True, confirmed_keys=[canonical_key(row) for row in batch])

    monkeypatch.setattr(_playing_now, "playing_tokens", lambda: _playing_now.item_tokens(items[1]) if writes else set())
    result = _applier._apply_chunked("apply:update", dst="TEST", feature="progress", items=items, call=write,
                                     emit=lambda *_a, **_k: None, dbg=lambda *_a, **_k: None, chunk_size=1, chunk_pause_ms=0)
    assert writes == items[:1]
    assert result["confirmed"] == 1
    assert result["deferred_keys"] == [canonical_key(items[1])]
    assert result["skipped"] == 1
    result = _applier._apply_chunked("apply:add", dst="TEST", feature="progress", items=items,
                                     call=lambda rows: {"count": len(rows)}, emit=lambda *_a, **_k: None,
                                     dbg=lambda *_a, **_k: None, chunk_size=0, chunk_pause_ms=0)
    assert (result["confirmed"], result["skipped"], result["unresolved"]) == (1, 1, 0)


def test_progress_deferred_at_apply_keeps_prior_failure(job, monkeypatch):
    from cw_platform.orchestrator import _applier, _playing_now, _unresolved
    from cw_platform.id_map import canonical_key
    from types import SimpleNamespace

    item = {"type": "movie", "ids": {"tmdb": "111", "imdb": "tt0000111"}}
    alias = next(iter(_unresolved._alias_keys(item)))
    failures = {alias: {"reason": "apply:add:failed"}}
    monkeypatch.setattr(_playing_now, "playing_tokens", lambda: _playing_now.item_tokens(item))
    monkeypatch.setattr(_unresolved, "load_unresolved_map", lambda *a, **kw: failures)
    monkeypatch.setattr(_unresolved, "_read_json", lambda *a: {})
    monkeypatch.setattr(_unresolved, "clear_unresolved", lambda dst, feature, keys, **kw:
                        [failures.pop(k, None) for k in keys])
    result = _applier.apply_add(dst_ops=SimpleNamespace(add=pytest.fail), cfg={}, dst_name="TEST",
                                feature="progress", items=[item], dry_run=False, emit=lambda *a, **kw: None,
                                dbg=lambda *a, **kw: None, chunk_size=1, chunk_pause_ms=0)
    assert result["deferred_keys"] == [canonical_key(item)]
    assert alias in failures


def test_stats_passive_refresh_does_not_wait_for_worker(job, config_base):
    from services.statistics import Stats

    with exclusive_operation(config_base, kind="statistics"):
        assert Stats(config_base).refresh({"watchlist"}, passive=True) == {}


def test_shutdown_stops_new_work(job, monkeypatch):
    supervisor.shutdown(None)
    monkeypatch.setattr(supervisor, "_launch", lambda: pytest.fail("worker launched during shutdown"))
    with pytest.raises(run_control.SyncCancelled):
        supervisor.supervise(job, pytest.fail, lambda *_: None)

def test_worker_releases_parent_caches_without_changing_provider_files(monkeypatch, config_base):
    from cw_platform import memory_release
    from cw_platform.anime_mapping import history_coords
    from providers.sync.plex import _common as plex
    from providers.sync.punchplay import _common as punch

    monkeypatch.setattr(punch, "_state_dir", lambda: config_base)
    written = config_base / "punchplay" / "written.test.json"
    written.parent.mkdir(exist_ok=True)
    written.write_text("worker")
    memo = config_base / "plex.json"
    memo.write_text("worker")
    monkeypatch.setattr(plex, "_FBGUID_MEMO_PATH", memo)
    monkeypatch.setattr(plex, "_FBGUID_MEMO_DIRTY", True)
    monkeypatch.setattr(plex, "_FBGUID_MEMO", {"stale": {"imdb": "tt1"}})
    monkeypatch.setattr(history_coords, "_ALIAS_CACHE", {"key": "old", "rows": [1]})

    memory_release.clear_caches(after_worker=True)

    assert history_coords._ALIAS_CACHE["rows"] is None
    assert not plex._FBGUID_MEMO
    assert memo.read_text() == "worker"
    assert written.read_text() == "worker"


def test_api_keeps_one_run_and_cancels_the_matching_worker(job, monkeypatch, config_base):
    from api import syncAPI
    from types import SimpleNamespace
    from services import log_archive

    script = """
import time,os
from cw_platform import sync_worker
from cw_platform.run_control import raise_if_cancelled
def work(job, channel):
    assert channel.request("trakt", "user:worker", "GET", True) == 0
    assert channel.request("trakt_block", "user:worker", "GET", 30)
    channel.send("log", ["SYNC", "worker active"])
    channel.send("progress", '{"event":"run:pair","i":1,"n":1}')
    while True:
        raise_if_cancelled()
        time.sleep(0.01)
sync_worker.run=work
raise SystemExit(sync_worker.main())
"""
    started = threading.Event()
    lines = {"SYNC": []}
    def append(tag, line):
        lines.setdefault(tag, []).append(line)
        if line == "worker active":
            started.set()

    def launch():
        return subprocess.Popen([sys.executable, "-c", script], cwd=supervisor._ROOT,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    cfg = _cfg(False)
    running = {}
    runtime = SimpleNamespace(LOG_BUFFERS=lines, RUNNING_PROCS=running, SYNC_PROC_LOCK=threading.Lock(),
                              STATS=None, REPORT_DIR=config_base / "sync_reports", strip_ansi=str,
                              _append_log=append, minimal=dict, canonical_key=str)
    monkeypatch.setitem(sys.modules, "crosswatch", runtime)
    monkeypatch.setattr(syncAPI, "_env", lambda: (lambda: cfg, lambda *_: None))
    monkeypatch.setattr(log_archive, "archive", lambda: SimpleNamespace(start=lambda *_: None))
    monkeypatch.setattr(supervisor, "_launch", launch)
    monkeypatch.setattr(syncAPI, "SUMMARY", {})
    released = []
    monkeypatch.setattr(syncAPI, "release_memory", lambda: released.append(True))
    trakt_http.reset()
    run = syncAPI.api_run_sync({"pair_id": "p1"})
    thread = running["SYNC"]
    try:
        assert started.wait(15)
        assert trakt_http.reserve_request("user:worker", "GET", False) > 0
        assert syncAPI._is_sync_running()
        assert syncAPI.api_run_sync({"pair_id": "p1"})["ok"] is False
        assert syncAPI.api_cancel_sync()["run_id"] == run["run_id"]
    finally:
        if thread.is_alive():
            run_control.request_cancel(run["run_id"])
        thread.join(15)
        trakt_http.reset()
    assert not thread.is_alive()
    assert syncAPI._summary_snapshot()["cancelled"] is True
    assert not syncAPI._is_sync_running()
    assert released == [True]


def test_refresh_does_not_replace_other_provider_or_settings(job):
    from cw_platform import config_base

    cfg = config_base.load_config()
    cfg["trakt"].update(access_token="old", refresh_token="initial")
    config_base.save_config(cfg)
    with config_base.provider_refresh("trakt"):
        cfg = config_base.load_config()
        cfg["trakt"].update(access_token="new", refresh_token="rotated")
        config_base.update_config(lambda current: current["sync"].update(dry_run=True))
        config_base.save_config(cfg)
    latest = config_base.load_config()
    assert latest["sync"]["dry_run"] is True
    assert latest["trakt"]["access_token"] == "new"
    assert latest["trakt"]["refresh_token"] == "rotated"
