# tests/test_scheduler_event_rules.py
# CrossWatch - Event rule runs that wait for a busy sync
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform.local_db import close_conn
from services import scheduling


@pytest.fixture(autouse=True)
def _isolated_scheduler_db(tmp_path, monkeypatch):
    monkeypatch.setenv("CROSSWATCH_DB", str(tmp_path / "scheduler.sqlite3"))
    yield
    close_conn()


def _rule(rule_id: str, pair_id: str) -> dict[str, Any]:
    return {"id": rule_id, "source": "watcher", "event": "stop", "filters": {"route_id": "route"}, "action": {"pair_id": pair_id}}


def _cfg(*rules: dict[str, Any]) -> dict[str, Any]:
    return {
        "pairs": [{"id": "pair", "enabled": True}, {"id": "other", "enabled": True}],
        "scheduling": {"enabled": False, "advanced": {"enabled": True, "event_rules": list(rules or [_rule("rule", "pair")])}},
    }


EVENT = {"source": "watcher", "event": "stop", "route_id": "route", "provider": "plex", "title": "Show"}


class Harness:
    def __init__(self, cfg: dict[str, Any]) -> None:
        self.cfg = cfg
        self.busy = False
        self.reject = 0
        self.runs: list[dict[str, Any]] = []
        self.worker = scheduling.SyncScheduler(lambda: self.cfg, lambda _cfg: None, self.run, is_sync_running_fn=lambda: self.busy)

    def run(self, payload: dict[str, Any] | None = None) -> bool:
        if self.reject:
            self.reject -= 1
            self.busy = True
            return False
        self.runs.append(dict(payload or {}))
        return True

    def drain(self) -> bool:
        return self.worker._run_pending_event(self.cfg["scheduling"])


def test_event_while_sync_is_busy_runs_when_it_finishes() -> None:
    h = Harness(_cfg())
    h.busy = True
    result = h.worker.handle_event(EVENT)
    assert (result["triggered"], result["queued"], result["skipped"]) == (0, 1, [])
    assert h.drain() is False
    assert h.runs == []
    h.busy = False
    assert h.drain() is True
    assert [run["pair_id"] for run in h.runs] == ["pair"]
    assert h.runs[0]["scheduler_rule_id"] == "rule"
    assert h.drain() is False
    assert h.worker.status()["last_run_ok"] is True


def test_event_start_lost_to_another_sync_is_queued() -> None:
    h = Harness(_cfg())
    h.reject = 1
    result = h.worker.handle_event(EVENT)
    assert (result["triggered"], result["queued"]) == (0, 1)
    assert h.worker.status()["last_run_ok"] is None
    h.busy = False
    assert h.drain() is True
    assert len(h.runs) == 1


def test_queued_events_keep_one_run_per_pair_with_the_latest_event() -> None:
    h = Harness(_cfg())
    h.busy = True
    h.worker.handle_event(EVENT)
    h.worker.handle_event({**EVENT, "title": "Later"})
    h.busy = False
    assert h.drain() is True
    assert h.drain() is False
    assert [run["trigger_event"]["title"] for run in h.runs] == ["Later"]


def test_second_rule_for_a_pair_already_started_is_not_queued() -> None:
    h = Harness(_cfg(_rule("first", "pair"), _rule("second", "pair"), _rule("third", "other")))
    original = h.run

    def run(payload: dict[str, Any] | None = None) -> bool:
        started = original(payload)
        h.busy = True
        return started

    h.worker.run_sync_fn = run
    result = h.worker.handle_event(EVENT)
    assert result["triggered"] == 1
    assert result["queued"] == 1
    assert result["skipped"] == [{"rule_id": "second", "reason": "busy"}]
    h.busy = False
    assert h.drain() is True
    assert [run["scheduler_rule_id"] for run in h.runs] == ["first", "third"]


def test_queued_run_is_dropped_when_its_rule_changes() -> None:
    h = Harness(_cfg())
    h.busy = True
    h.worker.handle_event(EVENT)
    h.cfg["scheduling"]["advanced"]["event_rules"] = [_rule("rule", "other")]
    h.busy = False
    assert h.drain() is True
    assert h.runs == []
    assert h.drain() is False


def test_other_guardrails_still_skip_instead_of_queueing() -> None:
    rule = {**_rule("rule", "pair"), "guardrails": {"cooldown_minutes": 30}}
    h = Harness(_cfg(rule))
    assert h.worker.handle_event(EVENT)["triggered"] == 1
    h.busy = True
    result = h.worker.handle_event({**EVENT, "title": "Next"})
    assert result["skipped"] == [{"rule_id": "rule", "reason": "cooldown"}]
    assert result["queued"] == 0
