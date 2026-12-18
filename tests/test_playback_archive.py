# tests/test_playback_archive.py
# CrossWatch - Playback lifecycle storage and delivery regression tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from dataclasses import replace

import pytest

from cw_platform.event_archive import playback_recorder, recorder, scrobble_recorder
from cw_platform.event_archive.db import connect
from cw_platform.event_archive.groups import correlate, list_groups
from providers.scrobble.scrobble import Dispatcher, ScrobbleAction, ScrobbleEvent
from providers.webhooks.dispatch import _event


@pytest.fixture
def archive(monkeypatch, tmp_path):
    c = connect(tmp_path / "events.db")
    for module in (playback_recorder, recorder, scrobble_recorder):
        monkeypatch.setattr(module, "get_conn", lambda: c)
    monkeypatch.setattr(scrobble_recorder, "_SEEN", scrobble_recorder.OrderedDict())
    clock = [1000]
    monkeypatch.setattr(playback_recorder.time, "time", lambda: clock[0])
    cfg = {"scrobble": {"watch": {"route_provider": "jellyfin", "route_sink": "trakt"}}}
    yield c, cfg, clock
    c.close()


def event(action: ScrobbleAction = "start", **changes):
    return replace(ScrobbleEvent(action, "movie", {"imdb": "tt0298203"}, "8 Mile", 2002,
                                None, None, 2, "alice", "server", "session", {}), **changes)


def detail(c):
    return json.loads(c.execute("SELECT detail FROM events WHERE event_type='scrobble_playback'").fetchone()[0])


def test_pause_resume_stop_share_one_record_and_survive_refresh(archive):
    c, cfg, clock = archive
    steps: list[tuple[ScrobbleAction, str]] = [("start", "running"), ("pause", "paused"), ("start", "running"), ("stop", "stopped")]
    for action, status in steps:
        playback_recorder.record_playback(event(action), cfg)
        correlate(conn=c)
        assert list_groups(domain="scrobble", conn=c)["items"][0]["status"] == status
        clock[0] += 10
    assert c.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
    assert [x[1] for x in detail(c)["playback"]] == ["start", "pause", "resume", "stop"]
    correlate(conn=c, reset=True)
    group = list_groups(domain="scrobble", status="stopped", conn=c)["items"][0]
    assert group["first_event_at"] == 1000
    assert group["last_event_at"] == 1030


def test_repeated_pauses_do_not_write_and_noisy_sessions_are_bounded(archive):
    c, cfg, clock = archive
    playback_recorder.record_playback(event(), cfg)
    playback_recorder.record_playback(event("pause"), cfg)
    writes = c.total_changes
    for i in range(100):
        clock[0] += 1
        playback_recorder.record_playback(event("pause", progress=i), cfg)
    assert c.total_changes == writes
    for i in range(200):
        playback_recorder.record_playback(event("start" if i % 2 == 0 else "pause"), cfg)
    playback_recorder.record_playback(event("stop"), cfg)
    d = detail(c)
    assert len(d["playback"]) == 51
    assert d["playback"][0][1] == "start"
    assert d["playback"][-1][1] == "stop"
    assert d["omitted"] == 152
    assert c.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


def test_delivery_failure_does_not_replace_stopped_state(archive):
    c, cfg, clock = archive
    playback_recorder.record_playback(event("stop"), cfg)
    playback_recorder.record_playback(event("stop"), cfg, delivery="failed", reason="503")
    correlate(conn=c)
    assert list_groups(domain="scrobble", conn=c)["items"][0]["status"] == "stopped"
    assert detail(c)["delivery"]["status"] == "failed"
    assert list_groups(domain="scrobble", status="failed", conn=c)["total"] == 1
    playback_recorder.record_playback(event("stop"), cfg, delivery="succeeded")
    assert detail(c)["delivery"]["status"] == "succeeded"
    assert len(detail(c)["playback"]) == 1


def test_confirmed_completion_is_not_downgraded_by_stop(archive):
    c, cfg, clock = archive
    playback_recorder.record_playback(event(), cfg)
    scrobble_recorder.record_watch(event("stop", progress=95), action="stop", source_provider="jellyfin", destination_provider="trakt")
    clock[0] += 10
    playback_recorder.record_playback(event("stop", progress=95), cfg)
    correlate(conn=c)
    assert list_groups(domain="scrobble", conn=c)["items"][0]["status"] == "completed"
    assert c.execute("SELECT COUNT(*) FROM event_groups").fetchone()[0] == 1


@pytest.mark.parametrize("watched,expected", [(False, 0), (True, 1)])
def test_stop_below_watched_threshold_is_not_recorded_as_completed(archive, monkeypatch, watched, expected):
    c, cfg, clock = archive
    calls = _stale_calls(monkeypatch)
    scrobble_recorder.record_watch(event("stop", progress=12), action="stop", source_provider="plex", destination_provider="scrob", watched=watched)
    assert c.execute("SELECT COUNT(*) FROM events WHERE event_type='scrobble_completed'").fetchone()[0] == expected
    assert calls == [("plex", "default"), ("scrob", "default")]


def test_dispatch_records_original_stop_even_if_sink_deduplicates_pause(archive):
    c, cfg, clock = archive
    sent = []
    class Sink:
        def send(self, event, cfg=None):
            sent.append(event.action)
    dispatcher = Dispatcher([Sink()], cfg_provider=lambda: cfg)
    dispatcher.dispatch(event("pause"))
    dispatcher.dispatch(event("pause", raw={"_cw_playback_action": "stop"}))
    assert sent == ["pause"]
    assert detail(c)["state"] == "stopped"


@pytest.mark.parametrize("raw", [{"event": "media.stop"}, {"NotificationType": "PlaybackStop"}, {"Event": "playback.stopped"}])
def test_webhook_preserves_source_stop_when_dispatching_pause(raw):
    ev = _event(provider="jellyfin", path="pause", media_type="movie", ids={"imdb": "tt0298203"},
                title="8 Mile", year=2002, season=None, episode=None, progress=2, account="alice",
                server_uuid=None, session_key="session", raw=raw)
    assert ev.action == "pause"
    assert ev.raw["_cw_playback_action"] == "stop"


def test_filtered_route_does_not_record_playback(archive):
    c, cfg, clock = archive
    cfg["scrobble"]["watch"]["route_enabled"] = False
    Dispatcher([], cfg_provider=lambda: cfg).dispatch(event())
    assert c.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0


def test_late_pause_does_not_reopen_stopped_session(archive):
    c, cfg, clock = archive
    playback_recorder.record_playback(event("stop"), cfg)
    clock[0] += 1
    playback_recorder.record_playback(event("pause"), cfg)
    assert detail(c)["state"] == "stopped"
    assert len(detail(c)["playback"]) == 1


def test_enriched_destination_ids_keep_the_source_thread(archive):
    c, cfg, clock = archive
    source = playback_recorder.prepare_playback(event())
    playback_recorder.record_playback(source, cfg)
    mapped = replace(source, ids={"tmdb": "111"}, title="Mapped title")
    playback_recorder.record_playback(mapped, cfg, delivery="succeeded")
    scrobble_recorder.record_watch(mapped, action="stop", source_provider="jellyfin", destination_provider="trakt")
    correlate(conn=c)
    assert c.execute("SELECT COUNT(*) FROM event_groups").fetchone()[0] == 1
    assert list_groups(domain="scrobble", conn=c)["items"][0]["status"] == "completed"
    assert detail(c)["delivery"]["status"] == "succeeded"


def _skipping_sink(reason):
    class Sink:
        def send(self, event, cfg=None):
            return {"ok": True, "skipped": True, "reason": reason}
    return Sink()


def test_watched_stop_skipped_by_sink_is_reported_as_skipped_with_reason(archive):
    c, cfg, clock = archive
    dispatcher = Dispatcher([_skipping_sink("not_mapped")], cfg_provider=lambda: cfg)
    dispatcher.dispatch(event())
    clock[0] += 10
    dispatcher.dispatch(event("stop", progress=94))
    correlate(conn=c)
    group = list_groups(domain="scrobble", conn=c)["items"][0]
    assert group["status"] == "skipped"
    assert group["summary"] == "Skipped 8 Mile → TRAKT, 94%: No anime mapping for this target"
    assert group["reason_code"] == "not_mapped"
    assert detail(c)["delivery"]["status"] == "skipped"
    assert list_groups(domain="scrobble", status="skipped", conn=c)["total"] == 1


def test_stop_below_watched_threshold_stays_stopped_incomplete(archive):
    c, cfg, clock = archive
    dispatcher = Dispatcher([_skipping_sink("not_watched")], cfg_provider=lambda: cfg)
    dispatcher.dispatch(event())
    clock[0] += 10
    dispatcher.dispatch(event("stop", progress=40))
    correlate(conn=c)
    group = list_groups(domain="scrobble", conn=c)["items"][0]
    assert group["status"] == "stopped"
    assert group["summary"].startswith("Stopped before completion")


@pytest.mark.parametrize("reason", ["completion_held", "episode_group_completion_only", "debounced", "progress_step", "duplicate"])
def test_other_stop_skips_stay_stopped_incomplete(archive, reason):
    c, cfg, clock = archive
    dispatcher = Dispatcher([_skipping_sink(reason)], cfg_provider=lambda: cfg)
    dispatcher.dispatch(event())
    clock[0] += 10
    dispatcher.dispatch(event("pause", progress=85, raw={"_cw_playback_action": "stop"}))
    correlate(conn=c)
    assert list_groups(domain="scrobble", conn=c)["items"][0]["status"] == "stopped"
    assert "delivery" not in detail(c)


@pytest.mark.parametrize("outcome", ["succeeded", "failed"])
def test_skipped_stop_does_not_replace_an_earlier_delivery_outcome(archive, outcome):
    c, cfg, clock = archive
    playback_recorder.record_playback(event("stop", progress=94), cfg)
    playback_recorder.record_playback(event("stop", progress=94), cfg, delivery=outcome, reason="503")
    clock[0] += 1
    playback_recorder.record_playback(event("stop", progress=94), cfg, delivery="skipped", reason="not_mapped")
    assert detail(c)["delivery"]["status"] == outcome


def test_confirmed_completion_outranks_a_skipped_delivery(archive):
    c, cfg, clock = archive
    dispatcher = Dispatcher([_skipping_sink("not_mapped")], cfg_provider=lambda: cfg)
    dispatcher.dispatch(event())
    scrobble_recorder.record_watch(event("stop", progress=95), action="stop", source_provider="jellyfin", destination_provider="trakt")
    clock[0] += 10
    dispatcher.dispatch(event("stop", progress=95))
    correlate(conn=c)
    assert list_groups(domain="scrobble", conn=c)["items"][0]["status"] == "completed"


def _stale_calls(monkeypatch):
    from types import SimpleNamespace
    import services.playback_progress

    calls = []
    monkeypatch.setattr(services.playback_progress, "get_service", lambda: SimpleNamespace(mark_stale=lambda *args: calls.append(args)))
    return calls


@pytest.mark.parametrize("action,expected", [("stop", True), ("pause", True), ("start", False)])
def test_paused_or_stopped_playback_marks_only_route_instances_stale(archive, monkeypatch, action, expected):
    c, cfg, clock = archive
    calls = _stale_calls(monkeypatch)
    cfg["scrobble"]["watch"]["route_sink_instance"] = "family"
    playback_recorder.mark_progress_stale(event(action), cfg)
    assert calls == ([("jellyfin", "default"), ("trakt", "family")] if expected else [])


def test_delivery_status_alone_does_not_mark_progress_stale(archive, monkeypatch):
    c, cfg, clock = archive
    calls = _stale_calls(monkeypatch)
    playback_recorder.record_playback(event("stop"), cfg, delivery="succeeded")
    assert calls == []


@pytest.mark.parametrize("sink,result,expected", [
    ("movieparadise", {"ok": True}, [("jellyfin", "default"), ("movieparadise", "default")]),
    ("movieparadise", {"ok": True, "skipped": True, "reason": "debounced"}, []),
    ("movieparadise", {"ok": False, "error": "offline", "retryable": False}, []),
    ("anilist", {"ok": True}, [("jellyfin", "default")]),
])
def test_dispatcher_marks_continue_watching_stale_after_a_delivered_pause(archive, monkeypatch, sink, result, expected):
    c, cfg, clock = archive
    calls = _stale_calls(monkeypatch)
    cfg["scrobble"]["watch"]["route_sink"] = sink

    class Sink:
        def send(self, event, cfg=None):
            return dict(result)

    Dispatcher([Sink()], cfg_provider=lambda: cfg).dispatch(event("pause"))
    assert calls == expected


def test_webhook_marks_continue_watching_stale_only_for_delivered_sinks(archive, monkeypatch):
    from types import SimpleNamespace
    from providers.webhooks import dispatch

    calls = _stale_calls(monkeypatch)
    cfg = {"plex": {"server_url": "http://plex", "pms_token": "token"}, "scrobble": {"webhook": {"sinks": ["crosswatch", "plex"]}}}
    monkeypatch.setattr(dispatch, "_make_sink", lambda name, *a: SimpleNamespace(send=lambda *a, **kw: {"ok": name == "crosswatch", "error": "offline"}))
    dispatch.dispatch_scrobble("jellyfin", "/scrobble/stop", media_type="movie", ids={"tmdb": "42"}, progress=40, cfg=cfg)
    assert calls == [("jellyfin", "default"), ("crosswatch", "default")]


def test_completed_watch_marks_crosswatch_route_stale(archive, monkeypatch):
    from types import SimpleNamespace
    import services.playback_progress

    calls = []
    monkeypatch.setattr(services.playback_progress, "get_service", lambda: SimpleNamespace(mark_stale=lambda *args: calls.append(args)))
    scrobble_recorder.record_watch(event("stop"), action="stop", source_provider="plex", source_instance="home", destination_provider="crosswatch", destination_instance="family")
    assert calls == [("plex", "home"), ("crosswatch", "family")]
