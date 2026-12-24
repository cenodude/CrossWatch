# tests/test_action_jobs.py
# CrossWatch - Background editor, Quick add and list actions report progress per account and reach the bell
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException
from fastapi.responses import JSONResponse

from api import editorAPI
from services import action_jobs, editor_removal
from services.notification_center import action_job_item


def request(user: str = "u1") -> Any:
    return SimpleNamespace(state=SimpleNamespace(cw_user={"id": user}))


def finished(req: Any, job_id: str, *, follow: bool = False) -> dict[str, Any]:
    deadline = time.time() + 5
    while time.time() < deadline:
        job = action_jobs.get(req, job_id, follow=follow)
        assert job is not None
        if job["state"] != "running":
            return job
        time.sleep(0.01)
    raise AssertionError("job did not finish")


@pytest.fixture(autouse=True)
def clean_jobs() -> Any:
    action_jobs.reset()
    yield
    action_jobs.reset()


def test_a_request_without_background_runs_as_before() -> None:
    assert action_jobs.start(request(), {"kind": "history"}, lambda body: {"ok": True}) is None


def test_each_account_reports_while_the_run_goes_on() -> None:
    gate = threading.Event()
    seen: list[str] = []

    def run(body: dict[str, Any]) -> dict[str, Any]:
        assert "background" not in body

        def one(identity: tuple[str, str]) -> dict[str, Any]:
            if identity[0] == "SIMKL":
                gate.wait(5)
            return {"provider": identity[0], "instance": identity[1], "ok": identity[0] != "SIMKL"}

        rows = editor_removal._by_account([("TRAKT", "default"), ("SIMKL", "default")], one)
        return {"ok": False, "results": rows}

    req = request()
    meta = {"op": "remove", "feature": "history", "count": 2, "accounts": [{"provider": "trakt"}, {"provider": "SIMKL", "instance": "default"}]}
    started = action_jobs.start(req, {"background": meta}, run)
    assert started is not None
    job_id = started["job"]["id"]
    deadline = time.time() + 5
    while time.time() < deadline:
        states = {acc["key"]: acc["state"] for acc in action_jobs.get(req, job_id)["accounts"]}
        if states["TRAKT:default"] == "done":
            seen.append(states["SIMKL:default"])
            break
        time.sleep(0.01)
    gate.set()
    job = finished(req, job_id)
    assert seen == ["running"]
    assert {acc["key"]: acc["state"] for acc in job["accounts"]} == {"TRAKT:default": "done", "SIMKL:default": "issues"}
    assert job["state"] == "done" and job["result"]["ok"] is False


def test_a_nested_account_run_does_not_finish_the_account_early() -> None:
    gate = threading.Event()

    def run(body: dict[str, Any]) -> dict[str, Any]:
        def outer(identity: tuple[str, str]) -> dict[str, Any]:
            editor_removal._by_account([identity], lambda inner: {"ok": True})
            gate.wait(5)
            return {"provider": identity[0], "instance": identity[1], "ok": True}

        return {"ok": True, "results": editor_removal._by_account([("TRAKT", "default")], outer)}

    req = request()
    job_id = action_jobs.start(req, {"background": {"op": "copy", "accounts": [{"provider": "TRAKT"}]}}, run)["job"]["id"]
    time.sleep(0.1)
    assert action_jobs.get(req, job_id)["accounts"][0]["state"] == "running"
    gate.set()
    assert finished(req, job_id)["accounts"][0]["state"] == "done"


def test_an_http_error_fails_the_job_with_its_message() -> None:
    def run(body: dict[str, Any]) -> Any:
        raise HTTPException(409, "The removal targets changed. Check the selection again.")

    req = request()
    job = finished(req, action_jobs.start(req, {"background": {"op": "remove", "accounts": [{"provider": "TRAKT"}]}}, run)["job"]["id"])
    assert (job["state"], job["status"], job["accounts"][0]["state"]) == ("failed", 409, "failed")
    item = action_job_item(action_jobs.for_bell("u1", now=time.time() + action_jobs.FOLLOW_SECONDS)[0])
    assert item["detail"] == "The removal targets changed. Check the selection again."


def test_a_json_response_keeps_its_status_and_body() -> None:
    req = request()
    run = lambda body: JSONResponse({"ok": False, "error": "missing_tmdb_id"}, status_code=400)
    job = finished(req, action_jobs.start(req, {"background": {"op": "quick"}}, run)["job"]["id"])
    assert (job["status"], job["result"], job["error"]) == (400, {"ok": False, "error": "missing_tmdb_id"}, "missing_tmdb_id")


def test_another_user_cannot_read_the_job() -> None:
    req = request("u1")
    job_id = action_jobs.start(req, {"background": {"op": "add"}}, lambda body: {"ok": True})["job"]["id"]
    finished(req, job_id)
    assert action_jobs.get(request("u2"), job_id) is None
    assert action_jobs.for_bell("u2") == []


def test_the_bell_skips_a_job_the_open_window_saw_finish() -> None:
    req = request()
    watched = action_jobs.start(req, {"background": {"op": "add", "feature": "history", "count": 3}}, lambda body: {"ok": True})["job"]["id"]
    finished(req, watched, follow=True)
    away = action_jobs.start(req, {"background": {"op": "remove", "feature": "history", "count": 2}}, lambda body: {"ok": True})["job"]["id"]
    finished(req, away)
    assert action_jobs.for_bell("u1") == []
    assert [job["id"] for job in action_jobs.for_bell("u1", now=time.time() + action_jobs.FOLLOW_SECONDS)] == [away]


def test_a_finished_job_waits_a_moment_while_the_window_still_follows_it() -> None:
    req = request()
    gate = threading.Event()
    job_id = action_jobs.start(req, {"background": {"op": "add"}}, lambda body: gate.wait(5) and {"ok": True})["job"]["id"]
    action_jobs.get(req, job_id, follow=True)
    gate.set()
    while action_jobs.get(req, job_id)["state"] == "running":
        time.sleep(0.01)
    assert action_jobs.for_bell("u1") == []
    assert [job["id"] for job in action_jobs.for_bell("u1", now=time.time() + action_jobs.FOLLOW_SECONDS)] == [job_id]


def test_a_running_job_reaches_the_bell_only_once_the_window_is_closed() -> None:
    req = request()
    gate = threading.Event()
    job_id = action_jobs.start(req, {"background": {"op": "remove"}}, lambda body: gate.wait(5) and {"ok": True})["job"]["id"]
    try:
        action_jobs.get(req, job_id, follow=True)
        assert action_jobs.for_bell("u1") == []
        action_jobs.get(req, job_id, away=True)
        assert [job["state"] for job in action_jobs.for_bell("u1")] == ["running"]
    finally:
        gate.set()


def test_the_start_request_is_marked_and_the_end_is_audited(monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.event_archive import audit

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(audit, "record_audit", lambda action, **kwargs: calls.append({"action": action, **kwargs}))
    req = SimpleNamespace(state=SimpleNamespace(cw_user={"id": "u1", "username": "pazzie"}), url=SimpleNamespace(path="/api/editor/send"))
    job_id = action_jobs.start(req, {"background": {"op": "remove"}}, lambda body: JSONResponse({"ok": False}, status_code=409), audit="editor")["job"]["id"]
    finished(req, job_id)
    assert req.state.cw_background_job == job_id
    assert [(call["status"], call["target_type"], call["target_id"], call["fields"]["status_code"], call["message"]) for call in calls] == [
        ("failed", "editor", "/api/editor/send", 409, "pazzie used editor")]


def test_closing_the_window_after_a_last_check_still_brings_the_result_to_the_bell() -> None:
    req = request()
    job_id = action_jobs.start(req, {"background": {"op": "remove"}}, lambda body: {"ok": True})["job"]["id"]
    finished(req, job_id, follow=True)
    assert action_jobs.for_bell("u1", now=time.time() + action_jobs.FOLLOW_SECONDS) == []
    action_jobs.get(req, job_id, away=True)
    assert [job["id"] for job in action_jobs.for_bell("u1")] == [job_id]


def test_only_the_newest_finished_jobs_are_kept_per_user() -> None:
    req = request()
    ids = []
    for _ in range(action_jobs.KEEP_PER_USER + 3):
        ids.append(action_jobs.start(req, {"background": {"op": "add"}}, lambda body: {"ok": True})["job"]["id"])
        finished(req, ids[-1])
    kept = [job_id for job_id in ids if action_jobs.get(req, job_id) is not None]
    assert kept == ids[-action_jobs.KEEP_PER_USER:]


def test_bell_text_for_running_and_finished_jobs() -> None:
    accounts = [{"provider": "TRAKT", "label": "Trakt", "state": "done"}, {"provider": "SIMKL", "label": "SIMKL", "state": "running", "done": 100, "total": 250}]
    running = action_job_item({"id": "a", "op": "copy", "feature": "history", "count": 5, "state": "running", "accounts": accounts, "href": "/hub#history"})
    assert running["title"] == "Copy 5 History rows - running"
    assert running["detail"] == "1 of 2 accounts done. SIMKL: 100 of 250 sent. You can leave this page."
    assert running["quiet"] and running["active"] and running["href"] == "/hub#history"
    done = action_job_item({"id": "a", "op": "remove", "feature": "history", "count": 1, "state": "done", "result_ok": True,
                            "accounts": [{"label": "Trakt", "state": "done"}, {"label": "SIMKL", "state": "done"}, {"label": "MDBList", "state": "done"}]})
    assert (done["title"], done["detail"]) == ("Remove 1 History row - completed", "Done on Trakt, SIMKL and MDBList.")
    issues = action_job_item({"id": "a", "op": "list_add", "title": "Heat", "list": "Crime", "state": "done", "result_ok": False,
                              "accounts": [{"label": "Trakt", "state": "issues"}]})
    assert (issues["title"], issues["detail"]) == ("Add Heat to Crime - needs attention", "Not done on Trakt. Open it to check.")
    assert done["revision"] != running["revision"]


def test_a_foreign_link_is_not_kept() -> None:
    req = request()
    started = action_jobs.start(req, {"background": {"op": "add", "href": "//evil.example/x"}}, lambda body: {"ok": True})
    assert started["job"]["href"] == "/"


def test_copy_sends_missing_rows_in_batches_and_reports_what_was_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    items = [{"type": "movie", "title": f"M{n}", "ids": {"tmdb": str(n)}} for n in range(250)]
    batches: list[int] = []

    def missing(payload: dict[str, Any], request: Any) -> dict[str, Any]:
        return {"results": [{"ok": True, "missing": list(range(1, 250)), "present": 1}]}

    def send(payload: dict[str, Any], request: Any) -> dict[str, Any]:
        batches.append(len(payload["items"]))
        return {"results": [{"ok": True, "result": {"confirmed": len(payload["items"])}}]}

    monkeypatch.setattr(editorAPI, "api_editor_send_missing", missing)
    monkeypatch.setattr(editorAPI, "api_editor_send", send)
    out = editorAPI.api_editor_send_copy({"kind": "history", "accounts": [{"provider": "trakt", "items": items, "reviewed": 2, "left_out": 1},
                                                                           {"provider": "SIMKL", "error": "live_check_failed"}]}, request())
    trakt, simkl = out["results"]
    assert batches == [100, 100, 49]
    assert trakt["sent"] == list(range(1, 250)) and trakt["result"]["confirmed"] == 249 and trakt["result"]["already_present"] == 3
    assert trakt["left_out"] == 1 and trakt["ok"] is True
    assert simkl == {"provider": "SIMKL", "instance": "default", "ok": False, "error": "live_check_failed"}
    assert out["ok"] is False


def test_copy_stops_an_account_after_two_failed_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    items = [{"type": "movie", "title": f"M{n}"} for n in range(350)]
    monkeypatch.setattr(editorAPI, "api_editor_send_missing", lambda payload, request: {"results": [{"ok": True, "missing": list(range(350)), "present": 0}]})
    monkeypatch.setattr(editorAPI, "api_editor_send", lambda payload, request: {"results": [{"ok": False, "error": "send_failed"}]})
    row = editorAPI.api_editor_send_copy({"kind": "history", "accounts": [{"provider": "TRAKT", "items": items}]}, request())["results"][0]
    assert (row["ok"], row["unconfirmed"], row["unsent"], len(row["sent"])) == (False, 200, 150, 200)


def test_a_removal_reports_each_phase_and_batch_per_account(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(editorAPI, "_emit_editor_operation", lambda event, **data: None)
    seen: list[tuple[str, int, int]] = []
    req = request()
    holder: dict[str, str] = {}

    def snap() -> None:
        acc = next(acc for acc in action_jobs.get(req, holder["id"])["accounts"] if acc["key"] == "TRAKT:home")
        seen.append((acc["phase"], acc["done"], acc["total"]))

    def run(body: dict[str, Any]) -> dict[str, Any]:
        def one(identity: tuple[str, str]) -> dict[str, Any]:
            while "id" not in holder:
                time.sleep(0.01)
            action_jobs.account_step(identity, phase="check")
            snap()
            editor_removal._emit("apply:remove:start", dst="TRAKT", instance="home", feature="history", count=250)
            snap()
            editor_removal._emit("apply:remove:progress", dst="TRAKT", instance="home", feature="history", done=100, total=250)
            snap()
            editor_removal._emit("apply:remove:done", dst="TRAKT", instance="home", feature="history", count=250)
            snap()
            return {"provider": identity[0], "instance": identity[1], "ok": True}

        return {"ok": True, "results": editor_removal._by_account([("TRAKT", "home")], one)}

    started = action_jobs.start(req, {"background": {"op": "remove", "feature": "history", "count": 250, "accounts": [{"provider": "TRAKT", "instance": "home"}]}}, run)
    assert started is not None
    holder["id"] = started["job"]["id"]
    job = finished(req, holder["id"])
    assert seen == [("check", 0, 0), ("remove", 0, 250), ("remove", 100, 250), ("confirm", 100, 250)]
    assert job["accounts"][0]["state"] == "done"


def test_removal_events_outside_a_job_change_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(editorAPI, "_emit_editor_operation", lambda event, **data: None)
    editor_removal._emit("apply:remove:progress", dst="TRAKT", instance="default", feature="history", done=1, total=2)
    action_jobs.account_step(("TRAKT", "default"), phase="check")
