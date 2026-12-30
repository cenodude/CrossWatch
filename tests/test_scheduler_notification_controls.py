# tests/test_scheduler_notification_controls.py
# CrossWatch - Choosing which scheduled sync messages are sent
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import sys
import threading
import types
from typing import Any

import pytest

import services.scheduler_webhooks as webhooks

pytestmark = pytest.mark.usefixtures("config_base")

STANDARD = {"source": "scheduler", "scheduler_mode": "standard", "run_id": "run-1"}
CRASHED = {"exit_code": 1}
WITH_ERRORS = {"exit_code": 0, "errors": 1}
WITH_UNRESOLVED = {"exit_code": 0, "unresolved": 1}
QUIET = {"exit_code": 0}
CHANGED = {"exit_code": 0, "added_last": 2}


class Response:
    status_code = 200

    def raise_for_status(self) -> None:
        return None


@pytest.fixture
def posts(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    sent: list[dict[str, Any]] = []

    def post(url: str, **kwargs: Any) -> Response:
        sent.append({"url": url, **kwargs["json"]})
        return Response()

    monkeypatch.setattr(webhooks, "scheduler_webhook_url_allowed", lambda _url: True)
    monkeypatch.setattr(webhooks.requests, "post", post)
    return sent


def cfg(**hooks: Any) -> dict[str, Any]:
    return {"scheduling": {"webhooks": {"enabled": True, "url": "https://monitor.example/all", **hooks}}}


def finish(config: dict[str, Any], summary: dict[str, Any], context: dict[str, Any] | None = None) -> bool:
    event = webhooks.resolve_completion_event(config, summary)
    return webhooks.notify_scheduler_webhook(config, event, context or STANDARD, summary)


def events(posts: list[dict[str, Any]]) -> list[str]:
    return [post["event"] for post in posts]


@pytest.mark.parametrize("source", ["service", "config"])
def test_existing_settings_keep_every_message(source: str) -> None:
    from cw_platform.config_base import _normalize_scheduler_webhooks

    normalize = webhooks.normalize_scheduler_webhooks if source == "service" else _normalize_scheduler_webhooks
    hooks = normalize({"enabled": True})
    assert (hooks["notify_start"], hooks["notify_success"], hooks["notify_failure"]) == (True, True, True)
    assert (hooks["success_only_changes"], hooks["failure_once"]) == (False, False)
    changed = normalize({"notify_start": False, "notify_success": "false", "notify_failure": 0, "success_only_changes": True, "failure_once": "on"})
    assert (changed["notify_start"], changed["notify_success"], changed["notify_failure"]) == (False, False, False)
    assert (changed["success_only_changes"], changed["failure_once"]) == (True, True)


def test_defaults_send_every_result(posts: list[dict[str, Any]]) -> None:
    config = cfg()
    webhooks.notify_scheduler_webhook(config, "start", STANDARD, {})
    for summary in (QUIET, CRASHED, CRASHED, WITH_ERRORS):
        finish(config, summary)
    assert events(posts) == ["start", "success", "failure", "failure", "success"]


@pytest.mark.parametrize(("option", "expected"), [
    ("notify_start", ["success", "failure"]),
    ("notify_success", ["start", "failure"]),
    ("notify_failure", ["start", "success"]),
])
def test_each_message_can_be_turned_off(posts: list[dict[str, Any]], option: str, expected: list[str]) -> None:
    config = cfg(**{option: False})
    webhooks.notify_scheduler_webhook(config, "start", STANDARD, {})
    finish(config, CHANGED)
    finish(config, CRASHED)
    assert events(posts) == expected


@pytest.mark.parametrize(("summary", "sent"), [
    (QUIET, False),
    ({"exit_code": 0, "skipped": 4, "blocked": 2}, False),
    (CHANGED, True),
    ({"exit_code": 0, "removed_last": 1}, True),
    ({"exit_code": 0, "features": {"history": {"updated": 1}}}, True),
    ({"exit_code": 0, "added_last": 0, "run_totals": {"added": 3}}, True),
])
def test_success_only_when_something_changed(posts: list[dict[str, Any]], summary: dict[str, Any], sent: bool) -> None:
    assert finish(cfg(success_only_changes=True), summary) is sent
    assert events(posts) == (["success"] if sent else [])


@pytest.mark.parametrize("hooks", [{"notify_success": False}, {"success_only_changes": True}, {"failure_once": True}])
def test_runs_with_errors_are_reported_when_success_is_limited(posts: list[dict[str, Any]], hooks: dict[str, Any]) -> None:
    finish(cfg(**hooks), WITH_ERRORS)
    assert events(posts) == ["failure"]


def test_changes_are_still_reported_when_failure_messages_are_off(posts: list[dict[str, Any]]) -> None:
    finish(cfg(success_only_changes=True, notify_failure=False), {**CHANGED, "errors": 1})
    assert events(posts) == ["success"]


@pytest.mark.parametrize("summary", [WITH_UNRESOLVED, WITH_ERRORS])
def test_unresolved_alert_never_hides_success_when_failure_messages_are_off(posts: list[dict[str, Any]], summary: dict[str, Any]) -> None:
    finish(cfg(alert_on_unresolved=True, notify_failure=False), summary)
    assert events(posts) == ["success"]


def test_repeated_failures_send_one_message_and_one_recovery(posts: list[dict[str, Any]]) -> None:
    config = cfg(failure_once=True, notify_success=False)
    for summary in (CRASHED, CRASHED, WITH_ERRORS, QUIET, QUIET, CRASHED):
        finish(config, summary)
    assert events(posts) == ["failure", "success", "failure"]
    assert posts[1]["recovered"] is True
    assert "recovered" not in posts[0]


def test_recovery_is_sent_without_changes(posts: list[dict[str, Any]]) -> None:
    config = cfg(failure_once=True, success_only_changes=True)
    for summary in (CRASHED, QUIET, QUIET):
        finish(config, summary)
    assert events(posts) == ["failure", "success"]


def test_worse_failure_is_reported_after_a_lasting_unresolved_item(posts: list[dict[str, Any]]) -> None:
    config = cfg(failure_once=True, alert_on_unresolved=True, notify_success=False)
    for summary in (WITH_UNRESOLVED, WITH_UNRESOLVED, WITH_ERRORS, WITH_ERRORS, CRASHED, WITH_UNRESOLVED, WITH_ERRORS):
        finish(config, summary)
    assert [(post["summary"] if "summary" in post else post["exit_code"]) for post in posts] == [
        {"unresolved": 1}, {"errors": 1}, 1, {"errors": 1},
    ]


def test_repeated_failures_are_kept_per_scheduled_item(posts: list[dict[str, Any]]) -> None:
    config = cfg(failure_once=True, notify_success=False)
    contexts = [
        STANDARD,
        {"source": "scheduler", "scheduler_mode": "advanced", "job_id": "a"},
        {"source": "scheduler", "scheduler_mode": "advanced", "job_id": "b"},
        {"source": "scheduler", "scheduler_mode": "advanced_workflow", "workflow_id": "w", "workflow_step_id": "a"},
        {"source": "scheduler", "scheduler_mode": "advanced_workflow", "workflow_id": "w", "workflow_step_id": "b"},
    ]
    for _ in range(2):
        for context in contexts:
            finish(config, CRASHED, context)
    assert events(posts) == ["failure"] * 5
    finish(config, QUIET, contexts[1])
    finish(config, CRASHED, contexts[2])
    assert events(posts) == ["failure"] * 5 + ["success"]


def test_repeated_failures_survive_a_restart(posts: list[dict[str, Any]]) -> None:
    from cw_platform.local_db.db import close_conn

    config = cfg(failure_once=True)
    finish(config, CRASHED)
    close_conn()
    finish(config, CRASHED)
    assert events(posts) == ["failure"]


def test_undelivered_messages_are_tried_again(posts: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> None:
    config = cfg(failure_once=True, notify_success=False)
    delivers = webhooks.requests.post

    def offline(*_args: Any, **_kwargs: Any) -> Response:
        raise ConnectionError("offline")

    for summary in (CRASHED, QUIET):
        monkeypatch.setattr(webhooks.requests, "post", offline)
        assert finish(config, summary) is False
        monkeypatch.setattr(webhooks.requests, "post", delivers)
        assert finish(config, summary) is True
    assert events(posts) == ["failure", "success"]


@pytest.mark.parametrize("off", [{"enabled": False}, {"failure_once": False}, {"notify_failure": False}])
def test_old_failure_does_not_hide_a_new_one_after_settings_change(posts: list[dict[str, Any]], off: dict[str, Any]) -> None:
    config = cfg(failure_once=True)
    finish(config, CRASHED)
    finish(cfg(**{"failure_once": True, **off}), QUIET)
    posts.clear()
    finish(config, CRASHED)
    assert events(posts) == ["failure"]


@pytest.mark.parametrize("change", ["stop", "refresh"])
def test_schedule_that_was_off_reports_its_next_failure(posts: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, change: str) -> None:
    from services.scheduling import SyncScheduler

    config = cfg(failure_once=True)
    jobs = [{"id": name, "pair_id": "p", "at": "10:00", "active": True} for name in ("a", "b")]
    config["scheduling"].update(enabled=True, mode="hourly", advanced={"enabled": True, "jobs": jobs})
    contexts = [STANDARD, *({"source": "scheduler", "scheduler_mode": "advanced", "job_id": name} for name in ("a", "b"))]
    scheduler = SyncScheduler(lambda: config, lambda _cfg: None, lambda _payload=None: True)
    monkeypatch.setattr(scheduler, "start", lambda: None)
    for context in contexts:
        finish(config, CRASHED, context)
    posts.clear()

    config["scheduling"]["enabled"] = jobs[0]["active"] = False
    getattr(scheduler, change)()
    config["scheduling"]["enabled"] = jobs[0]["active"] = True
    getattr(scheduler, change)()
    assert [finish(config, CRASHED, context) for context in contexts] == [True, True, False]


def test_failure_without_a_success_destination_can_fail_again(posts: list[dict[str, Any]]) -> None:
    config = cfg(url="", failure_url="https://monitor.example/fail", failure_once=True)
    for summary in (CRASHED, QUIET, CRASHED):
        finish(config, summary)
    assert events(posts) == ["failure", "failure"]


def test_cancelled_run_does_not_hide_a_real_failure(posts: list[dict[str, Any]]) -> None:
    config = cfg(failure_once=True, notify_success=False)
    for summary in ({"exit_code": 0, "cancelled": True}, WITH_ERRORS, WITH_ERRORS):
        finish(config, summary)
    assert events(posts) == ["failure", "failure"]


@pytest.mark.parametrize("fmt", ["pushover", "ntfy", "notifiarr"])
def test_recovery_text_says_the_sync_works_again(fmt: str) -> None:
    payload = webhooks.build_payload("success", STANDARD, QUIET, fmt, recovered=True)
    title = payload["discord"]["text"]["title"] if fmt == "notifiarr" else payload["title"]
    assert title == "CrossWatch scheduled sync works again"


def run_sync(monkeypatch: pytest.MonkeyPatch, tmp_path: Any, run_pairs: Any) -> list[tuple[str, dict[str, Any]]]:
    import api.syncAPI as sync

    monkeypatch.setitem(sys.modules, "crosswatch", types.SimpleNamespace(
        LOG_BUFFERS={"SYNC": []},
        RUNNING_PROCS={"SYNC": object()},
        SYNC_PROC_LOCK=threading.Lock(),
        REPORT_DIR=tmp_path,
        strip_ansi=str,
        _append_log=lambda *_args: None,
        minimal=lambda value: value,
        canonical_key=str,
    ))
    config = {"pairs": [{"id": "p", "enabled": True, "source": "PLEX", "target": "TRAKT"}], **cfg()}
    monkeypatch.setattr(sync, "_env", lambda: (lambda: config, lambda _cfg: None))
    monkeypatch.setattr(sync, "_load_state", lambda: None)
    monkeypatch.setattr(sync, "_counts_from_state", lambda _state: None)
    monkeypatch.setattr(sync, "_provider_count_defaults", lambda: {})
    orchestrator = types.SimpleNamespace(
        Orchestrator=lambda config: types.SimpleNamespace(config=config, run_pairs=run_pairs), __file__="fake-orchestrator.py",
    )
    real_import = sync.importlib.import_module
    monkeypatch.setattr(sync.importlib, "import_module", lambda name: orchestrator if name == "cw_platform.orchestrator" else real_import(name))
    calls: list[tuple[str, dict[str, Any]]] = []

    def notify(_cfg: Any, event: str, _context: Any, summary: Any = None, **_kwargs: Any) -> bool:
        calls.append((event, dict(summary or {})))
        return False

    monkeypatch.setattr(sync, "notify_scheduler_webhook", notify)
    try:
        sync._run_pairs_thread("run-1", dict(STANDARD))
    except SystemExit:
        pass
    return calls


def test_run_that_stops_early_is_reported_without_a_start_message(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    def stop(**_kwargs: Any) -> dict[str, int]:
        raise SystemExit

    assert [event for event, _ in run_sync(monkeypatch, tmp_path, stop)] == ["start", "failure"]


def test_finished_run_passes_its_own_totals(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    calls = run_sync(monkeypatch, tmp_path, lambda **_kwargs: {"added": 0, "removed": 0, "updated": 3, "errors": 0})
    assert [event for event, _ in calls] == ["start", "success"]
    assert calls[1][1]["run_totals"] == {"added": 0, "removed": 0, "updated": 3}
