from __future__ import annotations

import sys
import threading
import types
import json
import time
from typing import Any, cast

import pytest

from cw_platform import run_control
from cw_platform.orchestrator import _applier, _snapshots


@pytest.fixture(autouse=True)
def _clear_cancel():
    run_control.clear_cancel()
    run_control.clear_queue_stop()
    yield
    run_control.clear_cancel()
    run_control.clear_queue_stop()


def test_cancel_requested_targets_only_the_named_run(monkeypatch) -> None:
    monkeypatch.delenv("CW_RUN_ID", raising=False)
    run_control.request_cancel("123")

    assert run_control.cancel_requested("123") is True
    assert run_control.cancel_requested("456") is False

    monkeypatch.setenv("CW_RUN_ID", "456")
    assert run_control.cancel_requested() is False
    monkeypatch.setenv("CW_RUN_ID", "123")
    assert run_control.cancel_requested() is True


def test_cancel_without_run_id_matches_any_run(monkeypatch) -> None:
    monkeypatch.setenv("CW_RUN_ID", "999")
    run_control.request_cancel()

    assert run_control.cancel_requested() is True
    assert run_control.cancel_requested("anything") is True

    run_control.clear_cancel()
    assert run_control.cancel_requested() is False


def test_apply_chunked_stops_after_current_chunk() -> None:
    items = [{"n": i} for i in range(10)]
    seen: list[int] = []

    def call(chunk):
        seen.append(len(chunk))
        if len(seen) == 2:
            run_control.request_cancel()
        return {"ok": True, "count": len(chunk)}

    res = _applier._apply_chunked(
        "add",
        dst="TRAKT",
        feature="watchlist",
        items=items,
        call=call,
        emit=lambda *a, **k: None,
        dbg=lambda *a, **k: None,
        chunk_size=2,
        chunk_pause_ms=0,
    )

    assert seen == [2, 2]
    assert res["cancelled"] is True
    assert res["attempted"] == 4


def test_apply_chunked_preserves_counts_when_cancel_raises_mid_batch() -> None:
    calls = 0
    events: list[str] = []

    def call(chunk):
        nonlocal calls
        calls += 1
        if calls == 2:
            run_control.request_cancel()
            raise run_control.SyncCancelled("stop")
        return {"ok": True, "count": len(chunk)}

    res = _applier._apply_chunked(
        "add",
        dst="TRAKT",
        feature="watchlist",
        items=[{"n": i} for i in range(5)],
        call=call,
        emit=lambda event, **_k: events.append(event),
        dbg=lambda *a, **k: None,
        chunk_size=2,
        chunk_pause_ms=0,
    )

    assert calls == 2
    assert res["cancelled"] is True
    assert res["attempted"] == 2
    assert res["confirmed"] == 2
    assert "add:cancelled" in events


def test_apply_chunked_single_shot_returns_cancelled_when_call_raises() -> None:
    def call(_items):
        run_control.request_cancel()
        raise run_control.SyncCancelled("stop")

    res = _applier._apply_chunked(
        "add",
        dst="TRAKT",
        feature="watchlist",
        items=[{"n": 1}],
        call=call,
        emit=lambda *a, **k: None,
        dbg=lambda *a, **k: None,
        chunk_size=0,
        chunk_pause_ms=0,
    )

    assert res["cancelled"] is True
    assert res["attempted"] == 0


def test_retry_does_not_retry_sync_cancelled() -> None:
    calls = 0

    def call():
        nonlocal calls
        calls += 1
        raise run_control.SyncCancelled("stop")

    with pytest.raises(run_control.SyncCancelled):
        _applier._retry(call, attempts=3, base_sleep=0)

    assert calls == 1


def test_apply_chunked_skips_pause_after_cancel(monkeypatch) -> None:
    slept: list[float] = []

    monkeypatch.setattr(time, "sleep", lambda seconds: slept.append(float(seconds)))

    def call(chunk):
        run_control.request_cancel()
        return {"ok": True, "count": len(chunk)}

    res = _applier._apply_chunked(
        "add",
        dst="TRAKT",
        feature="watchlist",
        items=[{"n": 1}, {"n": 2}],
        call=call,
        emit=lambda *a, **k: None,
        dbg=lambda *a, **k: None,
        chunk_size=1,
        chunk_pause_ms=100,
    )

    assert slept == []
    assert res["cancelled"] is True
    assert res["attempted"] == 1


def test_apply_chunked_completes_when_not_cancelled() -> None:
    items = [{"n": i} for i in range(6)]
    calls = 0

    def call(chunk):
        nonlocal calls
        calls += 1
        return {"ok": True, "count": len(chunk)}

    res = _applier._apply_chunked(
        "add",
        dst="TRAKT",
        feature="watchlist",
        items=items,
        call=call,
        emit=lambda *a, **k: None,
        dbg=lambda *a, **k: None,
        chunk_size=2,
        chunk_pause_ms=0,
    )

    assert calls == 3
    assert "cancelled" not in res
    assert res["attempted"] == 6


def test_snapshot_build_aborts_instead_of_returning_a_partial_set() -> None:
    touched: list[str] = []

    class Ops:
        def __init__(self, name: str) -> None:
            self._name = name

        def features(self):
            touched.append(self._name)
            return {"watchlist": True}

        def build_index(self, config, feature):
            touched.append(f"{self._name}:index")
            return {"imdb:tt1": {"type": "movie", "ids": {"imdb": "tt1"}}}

    providers = {"PLEX": Ops("PLEX"), "TRAKT": Ops("TRAKT")}
    run_control.request_cancel()

    with pytest.raises(run_control.SyncCancelled):
        _snapshots.build_snapshots_for_feature(
            feature="watchlist",
            config={"plex": {}, "trakt": {}},
            providers=cast(Any, providers),
            snap_cache={},
            snap_ttl_sec=0,
            dbg=lambda *a, **k: None,
            emit_info=lambda *a, **k: None,
        )

    assert touched == []


def _run_thread_harness(monkeypatch, tmp_path, run_result: dict[str, Any]) -> tuple[Any, list[str], dict[str, list[str]]]:
    import api.syncAPI as sync

    log_buffers: dict[str, list[str]] = {"SYNC": []}

    def append_log(kind: str, message: str) -> None:
        log_buffers.setdefault(kind, []).append(str(message))

    monkeypatch.setitem(sys.modules, "crosswatch", types.SimpleNamespace(
        LOG_BUFFERS=log_buffers,
        RUNNING_PROCS={"SYNC": types.SimpleNamespace(is_alive=lambda: True)},
        SYNC_PROC_LOCK=threading.Lock(),
        REPORT_DIR=tmp_path,
        strip_ansi=lambda value: str(value),
        _append_log=append_log,
        minimal=lambda value: value,
        canonical_key=lambda value: str(value),
    ))

    cfg = {
        "pairs": [{"id": "plex-trakt", "enabled": True, "source": "PLEX", "target": "TRAKT"}],
        "scheduling": {"webhooks": {"enabled": True, "base_url": "https://hc-ping.com/abc123"}},
    }
    monkeypatch.setattr(sync, "_env", lambda: (lambda: cfg, lambda _cfg: None))
    monkeypatch.setattr(sync, "_load_state", lambda: None)
    monkeypatch.setattr(sync, "_counts_from_state", lambda _s: None)
    monkeypatch.setattr(sync, "_provider_count_defaults", lambda: {})

    class FakeOrchestrator:
        def __init__(self, config: dict[str, Any]) -> None:
            self.config = config

        def run_pairs(self, **kwargs: Any) -> dict[str, Any]:
            progress = kwargs.get("progress")
            for event in run_result.get("_progress_events") or []:
                if callable(progress):
                    progress(json.dumps(event) if isinstance(event, dict) else str(event))
            result = dict(run_result)
            result.pop("_progress_events", None)
            return result

    monkeypatch.setattr(
        sync.importlib,
        "import_module",
        lambda name: types.SimpleNamespace(Orchestrator=FakeOrchestrator, __file__="fake.py")
        if name == "cw_platform.orchestrator"
        else __import__(name),
    )

    events: list[str] = []
    monkeypatch.setattr(
        sync,
        "notify_scheduler_webhook",
        lambda _cfg, event, _ctx, _snap=None, **_kw: (events.append(event), True)[1],
    )
    return sync, events, log_buffers


def test_cancelled_run_marks_summary_and_reports_failure(monkeypatch, tmp_path) -> None:
    sync, events, log = _run_thread_harness(monkeypatch, tmp_path, {"added": 1, "cancelled": True})

    sync._run_pairs_thread("run-cancel-1", {"source": "scheduler", "scheduler_mode": "standard"})
    snap = sync._summary_snapshot()

    assert snap["cancelled"] is True
    assert snap["exit_code"] == 0
    assert events == ["start", "failure"]
    assert any("Sync cancelled" in line for line in log["SYNC"])
    assert any("Cancelled. Total added: 1" in line for line in log["SYNC"])
    assert run_control.cancel_state()["run_id"] is None


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, []),
        ({"source": "scheduler", "scheduler_mode": "standard"}, ["https://hc-ping.com/abc123/fail"]),
    ],
    ids=["manual", "scheduled"],
)
def test_cancelled_run_only_alerts_for_scheduled_syncs(monkeypatch, tmp_path, overrides, expected) -> None:
    from services import scheduler_webhooks

    sync, _events, _log = _run_thread_harness(monkeypatch, tmp_path, {"added": 1, "cancelled": True})
    monkeypatch.setattr(sync, "notify_scheduler_webhook", scheduler_webhooks.notify_scheduler_webhook)

    posted: list[str] = []

    def fake_post(url, **_kwargs):
        posted.append(str(url))
        return types.SimpleNamespace(raise_for_status=lambda: None)

    monkeypatch.setattr(scheduler_webhooks.requests, "post", fake_post)

    sync._run_pairs_thread("run-cancel-2", overrides)

    assert sync._summary_snapshot()["cancelled"] is True
    assert [url for url in posted if url.endswith("/fail")] == expected


def test_resolve_completion_event_treats_cancelled_as_failure() -> None:
    from services.scheduler_webhooks import resolve_completion_event

    assert resolve_completion_event({}, {"exit_code": 0, "cancelled": True}) == "failure"
    assert resolve_completion_event({}, {"exit_code": 0, "cancelled": False}) == "success"


def test_normal_run_is_not_marked_cancelled(monkeypatch, tmp_path) -> None:
    sync, events, log = _run_thread_harness(monkeypatch, tmp_path, {"added": 1, "cancelled": False})

    sync._run_pairs_thread("run-ok-1", {"source": "scheduler", "scheduler_mode": "standard"})

    assert sync._summary_snapshot()["cancelled"] is False
    assert events == ["start", "success"]
    assert any("Done. Total added: 1" in line for line in log["SYNC"])


def test_saved_run_keeps_feature_settings_from_start(monkeypatch, tmp_path) -> None:
    from services import log_archive

    sync, _events, _log = _run_thread_harness(monkeypatch, tmp_path, {"added": 1})
    cfg = sync._env()[0]()
    cfg["pairs"][0]["features"] = {"watchlist": {"enable": True}, "history": {"enable": False}}
    store = log_archive.LogArchive(tmp_path / "features.db")
    monkeypatch.setattr(log_archive, "archive", lambda: store)
    try:
        sync._run_pairs_thread("run-features", {"pair_id": "plex-trakt"})
        cfg["pairs"][0]["features"]["watchlist"]["enable"] = False
        saved = store.sessions("sync", run_id="run-features")
        assert len(saved) == 1
        assert json.loads(saved[0]["pairs"])[0]["features"] == {
            "watchlist": {"enable": True}, "history": {"enable": False},
        }
    finally:
        store.close()


def test_final_unresolved_summary_uses_deduped_orchestrator_count(monkeypatch, tmp_path) -> None:
    item = {
        "type": "episode",
        "series_title": "Pray, Obey, Kill",
        "season": 1,
        "episode": 1,
        "ids": {"imdb": "tt13848098"},
        "show_ids": {"imdb": "tt13848098"},
    }
    raw_unresolved = [
        {"feature": "history", "provider": "SIMKL", "item": item, "reason": "simkl_not_found:shows"},
        {"feature": "history", "provider": "SIMKL", "item": item, "reason": "simkl_not_found:episodes"},
    ]
    sync, _events, log = _run_thread_harness(
        monkeypatch,
        tmp_path,
        {
            "added": 0,
            "unresolved": 1,
            "cancelled": False,
            "_progress_events": [
                {"event": "apply:unresolved", "provider": "SIMKL", "feature": "history", "items": raw_unresolved},
                {"event": "apply:add:done", "dst": "SIMKL", "feature": "history", "unresolved": 2, "added": 0},
            ],
        },
    )

    sync._run_pairs_thread("run-unresolved-1", {"source": "scheduler", "scheduler_mode": "standard"})

    assert any("Total unresolved: 1" in line for line in log["SYNC"])
    assert not any("Total unresolved: 2" in line for line in log["SYNC"])
    unresolved_lines = [line for line in log["SYNC"] if "Pray, Obey, Kill - S01E01" in line]
    assert unresolved_lines == [
        "[i] Pray, Obey, Kill - S01E01 | SIMKL could not find this episode with the normal history payload. [simkl_not_found:episodes]"
    ]


def test_cancel_endpoint_requires_a_running_sync(monkeypatch, tmp_path) -> None:
    sync, _events, _log = _run_thread_harness(monkeypatch, tmp_path, {})

    monkeypatch.setattr(sync, "_is_sync_running", lambda: False)
    assert sync.api_cancel_sync() == {"ok": False, "error": "No sync running", "running": False}
    assert run_control.cancel_state()["run_id"] is None

    monkeypatch.setattr(sync, "_is_sync_running", lambda: True)
    sync._summary_set("run_id", "run-77")
    result = sync.api_cancel_sync()

    assert result["ok"] is True
    assert result["run_id"] == "run-77"
    assert run_control.cancel_requested("run-77") is True
    assert sync.api_cancel_status()["cancel_requested"] is True


@pytest.mark.parametrize("kind", ["jobs", "workflows"])
@pytest.mark.parametrize("stale", [False, True])
def test_scheduler_queues_guard_on_cancel(monkeypatch, kind, stale) -> None:
    from datetime import datetime, timedelta
    from services import scheduling

    now = datetime(2026, 3, 15, 8)
    monkeypatch.setattr(scheduling, "_as_now_in_tz", lambda _tz=None: now)
    monkeypatch.setattr(scheduling, "_now_ts", lambda: int(now.timestamp()))
    monkeypatch.setattr(run_control, "time", types.SimpleNamespace(time=lambda: now.timestamp()))
    advanced: dict[str, Any] = {"enabled": True}
    if kind == "jobs":
        advanced["jobs"] = [{"id": p, "pair_id": p, "at": "08:00"} for p in "abc"]
    else:
        advanced["workflows"] = [{"id": "chain", "mode": "daily_time", "daily_time": "08:00",
                                  "steps": [{"id": p, "pair_id": p} for p in "abc"]}]
    sch = {"advanced": advanced}
    runs = []
    if stale:
        now -= timedelta(hours=1)
        run_control.request_cancel()
        run_control.clear_cancel()
        now += timedelta(hours=1)

    def run(payload):
        runs.append(payload["pair_id"])
        if not stale:
            run_control.request_cancel()
        return True

    worker = scheduling.SyncScheduler(lambda: {"scheduling": sch}, lambda _: None, run)
    assert worker._adv_run_due(sch, None) is stale
    expected = ["a", "b", "c"] if stale else ["a"]
    assert runs == expected
    worker._adv_run_due(sch, None)
    assert runs == expected
    assert not run_control.queue_stopped()


def test_queue_stop_timestamp_survives_run_cleanup_and_is_consumed_once(monkeypatch):
    monkeypatch.setattr(run_control, "time", types.SimpleNamespace(time=lambda: 123.5))
    run_control.request_cancel("run-1")
    run_control.clear_cancel()
    assert run_control.cancel_state()["requested_at"] is None
    assert run_control.consume_queue_stop_requested_at() == 123.5
    assert run_control.consume_queue_stop_requested_at() is None
    assert not run_control.queue_stopped()


def test_manual_run_clears_a_stale_queue_stop(monkeypatch, tmp_path) -> None:
    sync, _events, _log = _run_thread_harness(monkeypatch, tmp_path, {"added": 0, "cancelled": False})
    run_control.request_cancel("old-run")
    assert run_control.queue_stopped() is True

    sync.clear_queue_stop()

    assert run_control.queue_stopped() is False


def test_request_with_retries_exits_during_retry_sleep(monkeypatch) -> None:
    from providers.sync import _mod_common

    class Session:
        calls = 0

        def request(self, *_args, **_kwargs):
            self.calls += 1
            return types.SimpleNamespace(status_code=503, headers={}, text="")

    session = Session()
    slept: list[float] = []

    def fake_sleep(seconds: float) -> None:
        slept.append(float(seconds))
        run_control.request_cancel()

    monkeypatch.setattr(_mod_common.time, "sleep", fake_sleep)

    with pytest.raises(run_control.SyncCancelled):
        _mod_common.request_with_retries(cast(Any, session), "GET", "https://example.test", max_retries=3)

    assert session.calls == 1
    assert slept == [0.25]
