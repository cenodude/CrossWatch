# tests/test_scheduler_persistence.py
# CrossWatch - Scheduler last-run history across restarts.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import Any

import pytest

from cw_platform.local_db import close_conn, get_conn
from services import scheduling


@pytest.fixture
def scheduler_config(config_base, monkeypatch):
    monkeypatch.setenv("CROSSWATCH_DB", str(config_base / "scheduler.sqlite3"))
    now = datetime(2026, 3, 15, 8, 5)
    monkeypatch.setattr(scheduling, "_now_ts", lambda: int(now.timestamp()))
    monkeypatch.setattr(scheduling, "_as_now_in_tz", lambda _tz=None: now)
    yield {"pairs": [{"id": "pair", "enabled": True}], "scheduling": {
        "enabled": True, "mode": "hourly", "jitter_seconds": 0, "advanced": {"enabled": True},
    }}
    close_conn()


def scheduler(cfg, ok=True, **kwargs):
    return scheduling.SyncScheduler(lambda: cfg, lambda _cfg: None, lambda _payload=None: ok, **kwargs)


@pytest.mark.parametrize("ok", [True, False])
@pytest.mark.parametrize("kind", ["standard", "trigger", "jobs", "workflows", "capture_jobs", "backup_jobs"])
def test_last_run_survives_restart(scheduler_config, kind, ok):
    cfg = scheduler_config
    jobs = {
        "jobs": {"id": "job", "pair_id": "pair", "at": "08:00"},
        "workflows": {"id": "workflow", "mode": "daily_time", "daily_time": "08:00", "steps": [{"id": "step", "pair_id": "pair"}]},
        "capture_jobs": {"id": "capture", "provider": "TRAKT", "feature": "history", "at": "08:00"},
        "backup_jobs": {"id": "backup", "at": "08:00"},
    }
    if kind in jobs:
        cfg["scheduling"]["advanced"][kind] = [jobs[kind]]
    worker = scheduler(cfg, ok)
    if kind == "standard":
        worker._std_run_due()
    elif kind == "trigger":
        worker.trigger_payload()
    else:
        worker._adv_run_due(cfg["scheduling"], None)
    before = worker.status()
    assert before["last_run_at"] == scheduling._now_ts()
    assert before["last_run_ok"] is ok
    worker._set_busy(True)
    close_conn()
    restored = scheduler(cfg).status()
    assert {key: restored[key] for key in ("last_run_at", "last_run_ok", "last_error")} == {
        key: before[key] for key in ("last_run_at", "last_run_ok", "last_error")
    }
    assert restored["running"] is False and restored["busy"] is False
    assert restored["next_run_at"] == 0


@pytest.mark.parametrize("ok", [True, False])
def test_profile_and_main_history_survive_restart_independently(scheduler_config, monkeypatch, ok):
    cfg = scheduler_config
    profile = "22222222222242228222222222222222"
    worker = scheduler(cfg)
    worker._std_run_due()
    main_at = worker.status()["last_run_at"]
    cfg["user_profiles"] = {profile: {"label": "Family", "instances": {}}}
    cfg["pairs"][0]["profile_id"] = profile
    cfg["scheduling"]["profiles"] = {profile: {"enabled": True, "mode": "hourly"}}
    monkeypatch.setattr(scheduling, "_now_ts", lambda: main_at + 120)
    monkeypatch.setattr(scheduling, "compute_next_run", lambda now, _sch: now - timedelta(minutes=1))
    worker = scheduler(cfg, ok)
    assert worker._profiles_tick(cfg["scheduling"], None)
    close_conn()
    restored = scheduler(cfg).status()
    assert restored["last_run_at"] == main_at and restored["last_run_ok"] is True
    assert restored["profiles"][profile]["last_run_at"] == main_at + 120
    assert restored["profiles"][profile]["last_run_ok"] is ok


def test_busy_trigger_does_not_overwrite_last_run(scheduler_config, monkeypatch):
    worker = scheduler(scheduler_config)
    worker.trigger_payload()
    recorded = worker.status()["last_run_at"]
    monkeypatch.setattr(scheduling, "_now_ts", lambda: recorded + 120)
    assert not scheduler(scheduler_config, is_sync_running_fn=lambda: True).trigger_payload()
    assert scheduler(scheduler_config).status()["last_run_at"] == recorded


@pytest.mark.parametrize("saved", ["not json", "[]", '{"": {"last_run_at": "invalid", "last_run_ok": true}}'])
def test_invalid_saved_history_keeps_empty_state(scheduler_config, saved):
    conn = get_conn()
    assert conn is not None
    with conn:
        conn.execute("INSERT INTO local_meta(key,value_text,value_type,updated_at) VALUES('scheduler_last_runs',?,'text',0)", (saved,))
    status = scheduler(scheduler_config).status()
    assert status["last_run_at"] == 0 and status["last_run_ok"] is None


def test_storage_failure_does_not_fail_scheduled_run(scheduler_config, monkeypatch):
    worker = scheduler(scheduler_config)
    def unavailable():
        raise OSError("database unavailable")
    monkeypatch.setattr(scheduling, "get_conn", unavailable)
    assert worker.trigger_payload()
    assert worker.status()["last_run_ok"] is True


@pytest.mark.parametrize("ok", [True, False])
def test_item_runs_are_kept_per_scheduled_item(scheduler_config, ok):
    cfg = scheduler_config
    cfg["scheduling"]["advanced"].update({
        "jobs": [{"id": "job", "pair_id": "pair", "at": "08:00"}],
        "workflows": [{"id": "workflow", "mode": "daily_time", "daily_time": "08:00", "steps": [{"id": "step", "pair_id": "pair"}]}],
        "capture_jobs": [{"id": "capture", "provider": "TRAKT", "feature": "history", "at": "08:00"}],
        "backup_jobs": [{"id": "backup", "at": "08:00"}],
    })
    payloads = []
    worker = scheduling.SyncScheduler(lambda: cfg, lambda _cfg: None, lambda payload=None: payloads.append(payload) or ok)
    worker._adv_run_due(cfg["scheduling"], None)
    items = worker.status()["items"]
    status = "ok" if ok else "failed"
    assert items["capture:capture"]["status"] == items["backup:backup"]["status"] == status
    assert items["capture:capture"]["at"] == scheduling._now_ts()
    assert "duration_sec" in items["capture:capture"] and "duration_sec" in items["backup:backup"]
    sync_keys = {"job:job", "step:workflow:step", "workflow:workflow"}
    if ok:
        assert not sync_keys & set(items)
    else:
        assert {key: items[key]["status"] for key in sync_keys} == dict.fromkeys(sync_keys, "failed")
    assert next(p for p in payloads if p.get("scheduler_mode") == "advanced_workflow")["workflow_started_at"] > 0
    close_conn()
    assert scheduler(cfg).status()["items"] == items


def test_workflow_total_adds_up_steps_of_the_same_run(scheduler_config):
    base = {"source": "scheduler", "scheduler_mode": "advanced_workflow", "workflow_id": "wf", "workflow_started_at": time.time() - 30}
    scheduling.record_scheduler_item_run({**base, "workflow_step_id": "a"}, status="ok", duration_sec=12, counts={"added": 2})
    scheduling.record_scheduler_item_run({**base, "workflow_step_id": "b"}, status="failed", duration_sec=5, counts={"removed": 1})
    scheduling.record_scheduler_item_run({**base, "workflow_step_id": "c"}, status="ok", duration_sec=5, counts={"updated": 4})
    runs = scheduling.scheduler_item_runs()
    assert runs["step:wf:a"] == {"at": scheduling._now_ts(), "status": "ok", "added": 2, "removed": 0, "updated": 0, "duration_sec": 12.0}
    whole = runs["workflow:wf"]
    assert (whole["status"], whole["added"], whole["removed"], whole["updated"]) == ("failed", 2, 1, 4)
    assert 30 <= whole["duration_sec"] < 60
    scheduling.record_scheduler_item_run({**base, "workflow_started_at": time.time(), "workflow_step_id": "a"}, status="ok", counts={"added": 1})
    whole = scheduling.scheduler_item_runs()["workflow:wf"]
    assert (whole["status"], whole["added"], whole["removed"], whole["updated"]) == ("ok", 1, 0, 0)


@pytest.mark.parametrize("busy,status", [(True, "skipped"), (False, "failed")])
def test_start_lost_to_another_sync_is_kept_as_skipped(scheduler_config, busy, status):
    cfg = scheduler_config
    cfg["scheduling"]["advanced"]["jobs"] = [{"id": "job", "pair_id": "pair", "at": "08:00"}]
    started = []
    worker = scheduling.SyncScheduler(
        lambda: cfg, lambda _cfg: None, lambda _payload=None: bool(started.append(1)),
        is_sync_running_fn=lambda: busy and bool(started),
    )
    worker._adv_run_due(cfg["scheduling"], None)
    assert worker.status()["items"]["job:job"]["status"] == status


@pytest.mark.parametrize("context", [
    {"source": "ui", "scheduler_mode": "advanced", "job_id": "job"},
    {"source": "scheduler", "scheduler_mode": "standard"},
    {"source": "scheduler", "scheduler_mode": "advanced"},
])
def test_item_runs_skip_runs_without_a_scheduled_item(scheduler_config, context):
    scheduling.record_scheduler_item_run(context, status="ok")
    assert scheduling.scheduler_item_runs() == {}


def test_job_lost_to_another_sync_runs_on_next_pass(scheduler_config):
    cfg = scheduler_config
    cfg["scheduling"]["advanced"]["jobs"] = [{"id": "job", "pair_id": "pair", "at": "08:00"}]
    calls = []
    busy = {"on": False}

    def run(_payload=None):
        calls.append(1)
        if len(calls) == 1:
            busy["on"] = True
            return False
        return True

    worker = scheduling.SyncScheduler(lambda: cfg, lambda _cfg: None, run, is_sync_running_fn=lambda: busy["on"])
    worker._adv_run_due(cfg["scheduling"], None)
    assert worker.status()["last_run_ok"] is None
    busy["on"] = False
    assert worker._adv_run_due(cfg["scheduling"], None) is True
    assert worker._adv_run_due(cfg["scheduling"], None) is False
    assert len(calls) == 2
    assert worker.status()["last_run_ok"] is True


def test_workflow_step_lost_to_another_sync_resumes_at_that_step(scheduler_config):
    cfg = scheduler_config
    cfg["scheduling"]["advanced"]["workflows"] = [{
        "id": "wf", "mode": "daily_time", "daily_time": "08:00",
        "steps": [{"id": "one", "pair_id": "pair"}, {"id": "two", "pair_id": "pair"}],
    }]
    calls = []
    busy = {"on": False}

    def run(payload: Any = None):
        calls.append((payload["workflow_step_id"], payload["workflow_started_at"]))
        if len(calls) == 2:
            busy["on"] = True
            return False
        return True

    worker = scheduling.SyncScheduler(lambda: cfg, lambda _cfg: None, run, is_sync_running_fn=lambda: busy["on"])
    worker._adv_run_due(cfg["scheduling"], None)
    busy["on"] = False
    worker._adv_run_due(cfg["scheduling"], None)
    assert worker._adv_run_due(cfg["scheduling"], None) is False
    assert [step for step, _ in calls] == ["one", "two", "two"]
    assert len({started for _, started in calls}) == 1


def test_standard_run_time_survives_restart(scheduler_config):
    worker = scheduler(scheduler_config)
    worker._std_last_at = scheduling._now_ts() - 600
    worker._save_last_runs()
    close_conn()
    assert scheduler(scheduler_config)._std_last_at == scheduling._now_ts() - 600


TASKS = {
    "jobs": {"id": "job", "pair_id": "pair", "at": "08:00"},
    "workflows": {"id": "workflow", "mode": "daily_time", "daily_time": "08:00", "steps": [{"id": "step", "pair_id": "pair"}]},
    "capture_jobs": {"id": "capture", "provider": "TRAKT", "instance": "TRAKT-P01", "feature": "history", "at": "08:00"},
    "backup_jobs": {"id": "backup", "at": "08:00"},
}


def failed_worker(cfg, kind):
    cfg["scheduling"]["advanced"][kind] = [dict(TASKS[kind])]
    worker = scheduler(cfg, False)
    worker._adv_run_due(cfg["scheduling"], None)
    assert worker.status()["last_run_ok"] is False
    return worker


def cleared(status):
    return status["last_run_ok"] is None and status["last_error"] == "" and status["last_run_at"] > 0


@pytest.mark.parametrize("change", ["removed", "paused"])
@pytest.mark.parametrize("kind", sorted(TASKS))
def test_failure_is_forgotten_with_its_task(scheduler_config, kind, change):
    cfg = scheduler_config
    worker = failed_worker(cfg, kind)
    cfg["scheduling"]["advanced"][kind] = [] if change == "removed" else [{**TASKS[kind], "active": False}]
    assert cleared(worker.status())
    assert cleared(scheduler(cfg).status())


@pytest.mark.parametrize(("kind", "changes"), [("jobs", {"pair_id": "other"}), ("capture_jobs", {"instance": "default"}), ("backup_jobs", {"scope": "full"})])
def test_failure_is_forgotten_when_the_task_does_something_else(scheduler_config, kind, changes):
    cfg = scheduler_config
    worker = failed_worker(cfg, kind)
    cfg["scheduling"]["advanced"][kind] = [{**TASKS[kind], "at": "09:00"}]
    assert worker.status()["last_run_ok"] is False
    cfg["scheduling"]["advanced"][kind] = [{**TASKS[kind], **changes}]
    assert cleared(worker.status())


def test_removing_another_task_keeps_the_failure(scheduler_config):
    cfg = scheduler_config
    worker = failed_worker(cfg, "capture_jobs")
    other = {**TASKS["capture_jobs"], "id": "other"}
    cfg["scheduling"]["advanced"]["capture_jobs"] = [dict(TASKS["capture_jobs"]), other]
    assert worker.status()["last_error"] == "advanced capture job failed"
    cfg["scheduling"]["advanced"]["capture_jobs"] = [other]
    assert cleared(worker.status())


def test_standard_failure_is_forgotten_when_the_plan_is_off(scheduler_config):
    cfg = scheduler_config
    worker = scheduler(cfg, False)
    worker._std_run_due()
    assert worker.status()["last_run_ok"] is False
    cfg["scheduling"]["enabled"] = False
    assert cleared(worker.status())


@pytest.mark.parametrize("history", [True, False])
def test_failure_saved_by_an_older_version_is_forgotten(scheduler_config, history):
    import json

    cfg = scheduler_config
    now = scheduling._now_ts()
    conn = get_conn()
    saved = {"scheduler_last_runs": {"": {"last_run_at": now, "last_run_ok": False, "last_error": "advanced capture job failed"}}}
    if history:
        saved["scheduler_item_runs"] = {"capture:capture": {"at": now - 1, "status": "failed"}}
    assert conn is not None
    with conn:
        for key, value in saved.items():
            conn.execute("INSERT INTO local_meta(key,value_text,value_type,updated_at) VALUES(?,?,'text',0)", (key, json.dumps(value)))
    other = {**TASKS["capture_jobs"], "id": "other"}
    cfg["scheduling"]["advanced"]["capture_jobs"] = [dict(TASKS["capture_jobs"]), other]
    assert scheduler(cfg).status()["last_run_ok"] is False
    cfg["scheduling"]["advanced"]["capture_jobs"] = [other]
    assert cleared(scheduler(cfg).status()) is history
    cfg["scheduling"]["advanced"]["capture_jobs"] = []
    assert cleared(scheduler(cfg).status())
