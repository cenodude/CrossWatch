# tests/test_bingebase_scrobble.py
# CrossWatch - BingeBase v1 scrobble delivery, sessions, watched threshold and outcomes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from providers.scrobble.bingebase import sink
from providers.scrobble.scrobble import ScrobbleEvent

CFG: dict[str, Any] = {
    "bingebase": {"access_token": "bb_at", "refresh_token": "bb_rt", "watched_percent": 90},
    "scrobble": {"trakt": {"watched_at": 90}},
}


class _Resp:
    def __init__(self, status: int = 200, payload: Any = None, headers: dict[str, str] | None = None) -> None:
        self.status_code = status
        self.payload = payload if payload is not None else {"status": "updated", "action": "start"}
        self.headers = headers or {}

    def json(self) -> Any:
        return self.payload


def event(**changes: Any) -> ScrobbleEvent:
    return ScrobbleEvent(**{**dict(action="start", media_type="movie", ids={"tmdb": "550", "imdb": "tt0137523"},
                                  title="Fight Club", year=1999, season=None, number=None, progress=10, account="tester",
                                  server_uuid="server", session_key="session", raw={}), **changes})


EPISODE: dict[str, Any] = dict(media_type="episode", title="Severance", season=1, number=2,
                               ids={"tmdb": "5978363", "tmdb_show": "95396", "tvdb_show": "371980"})
ADDED = {"status": "added", "action": "scrobble", "play_id": 77}


@pytest.fixture()
def live(monkeypatch: pytest.MonkeyPatch):
    calls: list[dict[str, Any]] = []
    answers: list[Any] = []
    archived: list[dict[str, Any]] = []
    completed: list[dict[str, Any]] = []
    removed: list[Any] = []
    thresholds: list[dict[str, Any]] = []

    def fake(session: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append({"method": method, "url": url, **kwargs})
        nxt = answers.pop(0) if answers else _Resp()
        if isinstance(nxt, BaseException):
            raise nxt
        return nxt

    monkeypatch.setattr(sink.auth, "request_with_auth", fake)
    monkeypatch.setattr(sink.auth, "set_watched_percent", lambda cfg, **kw: thresholds.append(kw) or True)
    monkeypatch.setattr(sink, "record_watch", lambda *a, **kw: archived.append(kw))
    monkeypatch.setattr(sink, "record_scrobble_event", lambda *a, **kw: completed.append(kw))
    monkeypatch.setattr(sink, "remove_across_providers_by_ids", lambda *a, **kw: removed.append((a, kw)))

    yield SimpleNamespace(calls=calls, answers=answers, archived=archived, completed=completed, removed=removed,
                          thresholds=thresholds, sink=sink.BingeBaseSink(lambda: CFG))


def paths(live) -> list[str]:
    return [call["url"].rsplit("/v1", 1)[-1] for call in live.calls]


def bodies(live) -> list[dict[str, Any]]:
    return [call["json"] for call in live.calls]


def test_sink_is_registered_for_webhook_watcher_and_rating_destinations() -> None:
    from providers.scrobble.routes import ROUTE_RATING_SINKS, ROUTE_SINKS
    from providers.scrobble.watch_manager import _make_sink
    from providers.webhooks.config import sink_configured, webhook_sinks
    from providers.webhooks.dispatch import _make_sink as make_webhook_sink

    assert {"bingebase"} <= ROUTE_SINKS & ROUTE_RATING_SINKS
    assert sink_configured(CFG, "bingebase", "default") is True
    assert sink_configured({"bingebase": {"webhook_url": "https://bingebase.com/x"}}, "bingebase", "default") is False
    assert isinstance(_make_sink("bingebase", lambda: dict(CFG), "default"), sink.BingeBaseSink)
    assert isinstance(make_webhook_sink("bingebase", "default", lambda: dict(CFG)), sink.BingeBaseSink)
    assert "bingebase" in webhook_sinks({**CFG, "scrobble": {"webhook": {"sinks": ["bingebase"]}}}, "plex", "default")


def test_media_payload_sends_ids_and_show_coordinates_never_a_lone_episode_id() -> None:
    assert sink.media_payload(event()) == {"type": "movie", "ids": {"tmdb": 550, "imdb": "tt0137523"}}
    assert sink.media_payload(event(**EPISODE)) == {
        "type": "episode", "show": {"ids": {"tmdb": 95396, "tvdb": 371980}}, "season": 1, "number": 2, "ids": {"tmdb": 5978363}}
    same_as_show = event(**{**EPISODE, "ids": {"tmdb": "95396", "tmdb_show": "95396"}})
    assert "ids" not in sink.media_payload(same_as_show)


def test_grouped_scrobble_names_the_bingebase_numbering() -> None:
    grouped = event(**{**EPISODE, "ids": {"tmdb_show": "1695", "tvdb_show": "78490"}, "raw": {"_cw_episode_group": "pilot"}})

    assert sink.media_payload(grouped) == {"type": "episode", "show": {"ids": {"tmdb": 1695, "tvdb": 78490}}, "season": 1,
                                           "number": 2, "numbering": "tvdb"}
    assert "numbering" not in sink.media_payload(event(**EPISODE))


def test_episode_without_show_ids_fails_without_a_request(live) -> None:
    res = live.sink.send(event(**{**EPISODE, "ids": {"tmdb": "5978363"}}))

    assert res["ok"] is False and res["retryable"] is False
    assert live.calls == []
    assert live.archived[-1]["status"] == "fail"


def test_start_posts_session_progress_and_duration(live) -> None:
    res = live.sink.send(event(progress=12.3456, duration_ms=8_340_000))

    assert res == {"ok": True, "action": "start"}
    assert paths(live) == ["/scrobble/start"]
    body = bodies(live)[0]
    assert body["session_id"].startswith("cw-")
    assert body["progress"] == 12.3
    assert body["duration_seconds"] == 8340
    assert body["type"] == "movie" and body["ids"] == {"tmdb": 550, "imdb": "tt0137523"}


def test_watched_threshold_follows_the_global_setting_and_is_clamped(live) -> None:
    live.sink.send(event())

    assert live.thresholds == [{"instance_id": "default", "percent": 90}]
    assert sink.auth.watched_percent_for({"scrobble": {"trakt": {"watched_at": 30}}}) == 50
    assert sink.auth.watched_percent_for({"scrobble": {"trakt": {"watched_at": 99}}}) == 95
    assert sink.auth.watched_percent_for({}) == sink.auth.DEFAULT_WATCHED_PERCENT


def test_threshold_is_sent_once_per_playback_even_when_refused(live, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sink.auth, "set_watched_percent", lambda cfg, **kw: live.thresholds.append(kw) and False)
    live.answers.extend([_Resp(), _Resp(payload={"status": "updated", "action": "pause"}), _Resp(payload=ADDED), _Resp()])

    live.sink.send(event(progress=10))
    live.sink.send(event(action="pause", progress=50))
    live.sink.send(event(action="stop", progress=95))
    assert len(live.thresholds) == 1

    live.sink.send(event(progress=1))
    assert len(live.thresholds) == 2


def test_one_session_id_per_play_and_new_one_after_stop(live) -> None:
    live.answers.extend([_Resp(), _Resp(payload={"status": "updated", "action": "pause"}), _Resp(payload=ADDED), _Resp()])

    live.sink.send(event(progress=10))
    live.sink.send(event(action="pause", progress=50))
    live.sink.send(event(action="stop", progress=95))
    live.sink.send(event(progress=1))

    ids = [body["session_id"] for body in bodies(live)]
    assert ids[0] == ids[1] == ids[2] and ids[3] != ids[0]


def test_completed_stop_records_the_play_once(live) -> None:
    live.answers.append(_Resp(payload=ADDED))

    assert live.sink.send(event(action="stop", progress=97)) == {"ok": True, "action": "scrobble", "completed": True}
    assert live.sink.send(event(action="stop", progress=98)) == {"ok": True, "log_status": "skipped", "reason": "session_completed"}

    assert paths(live) == ["/scrobble/stop"]
    assert len(live.completed) == 1
    assert live.completed[0]["target"] == "bingebase" and live.completed[0]["progress"] == 97.0
    assert live.archived[-1]["status"] == "ok"


def test_stop_below_the_threshold_is_sent_as_pause_and_not_recorded(live) -> None:
    for progress in (60, 70, 80):
        live.sink.send(event(action="stop", progress=progress))

    assert paths(live) == ["/scrobble/pause"] * 3
    assert live.completed == []


def test_stop_answered_as_pause_keeps_a_resume_point_only(live) -> None:
    live.answers.append(_Resp(payload={"status": "updated", "action": "pause"}))

    assert live.sink.send(event(action="stop", progress=92)) == {"ok": True, "action": "pause"}
    assert live.completed == []


def test_jump_to_the_end_is_kept_as_a_pause(live) -> None:
    live.sink.send(event(progress=20))
    live.sink.send(event(action="stop", progress=99))

    assert paths(live) == ["/scrobble/start", "/scrobble/pause"]
    assert bodies(live)[1]["progress"] == 20


def test_play_within_the_rewatch_window_is_skipped(live) -> None:
    live.answers.append(_Resp(payload={"status": "existing", "reason": "recent_play", "action": "scrobble"}))

    res = live.sink.send(event(action="stop", progress=96))

    assert res["log_status"] == "skipped" and res["reason"] == "rewatch_window"
    assert live.completed == []
    assert live.archived[-1]["reason"] == "rewatch_window"


def test_refused_media_is_a_permanent_failure(live) -> None:
    live.answers.append(_Resp(payload={"status": "not_found", "reason": "ids_not_found"}))

    res = live.sink.send(event(action="stop", progress=96))

    assert res == {"ok": False, "error": "ids_not_found", "retryable": False}
    assert live.archived[-1]["status"] == "fail"


def test_skipped_start_is_logged_as_skipped(live) -> None:
    live.answers.append(_Resp(payload={"status": "skipped", "reason": "already_ended"}))

    assert live.sink.send(event(progress=40)) == {"ok": True, "log_status": "skipped", "reason": "already_ended"}


@pytest.mark.parametrize(("status", "retryable"), [(500, True), (503, True), (404, False)])
def test_http_failures_report_retryable(live, status: int, retryable: bool) -> None:
    live.answers.append(_Resp(status, {"code": "boom"}))

    res = live.sink.send(event(action="stop", progress=96))

    assert res["ok"] is False and res["retryable"] is retryable
    assert live.completed == []


def test_start_progress_step_and_pause_debounce_save_requests(live) -> None:
    live.sink.send(event(progress=10))
    assert live.sink.send(event(progress=20))["reason"] == "progress_step"
    live.sink.send(event(action="pause", progress=40))
    assert live.sink.send(event(action="pause", progress=40))["reason"] == "debounced"
    assert live.sink.send(event(progress=99.5))["reason"] == "start_suppressed"

    assert paths(live) == ["/scrobble/start", "/scrobble/pause"]


@pytest.mark.parametrize("block", [{}, {"access_token": "bb_at"}, {"access_token": "bb_at", "refresh_token": "bb_rt", "auth_error": "reconnect_required"}])
def test_unconnected_account_sends_nothing(live, block: dict[str, Any]) -> None:
    res = sink.BingeBaseSink(lambda: {"bingebase": block}).send(event())

    assert res == {"ok": True, "log_status": "skipped", "reason": "not_configured"}
    assert live.calls == []


def test_auto_remove_runs_after_a_recorded_play_when_enabled(live) -> None:
    cfg = {**CFG, "scrobble": {**CFG["scrobble"], "delete_plex": True, "delete_plex_types": ["movie"]}}
    live.answers.append(_Resp(payload=ADDED))

    sink.BingeBaseSink(lambda: cfg).send(event(action="stop", progress=97))

    assert len(live.removed) == 1
    assert live.removed[0][1]["scope"] == "bingebase:default"


def test_profile_sink_uses_its_own_account(live) -> None:
    cfg = {**CFG, "bingebase": {**CFG["bingebase"], "instances": {"P01": {"access_token": "bb_p01", "refresh_token": "bb_rt", "watched_percent": 90}}}}

    sink.BingeBaseSink(lambda: cfg, "P01").send(event())

    assert live.calls[0]["instance_id"] == "P01"
    assert live.thresholds == [{"instance_id": "P01", "percent": 90}]


def test_set_watched_percent_posts_only_when_it_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_BINGEBASE as auth

    calls: list[dict[str, Any]] = []
    saved: list[dict[str, Any]] = []
    stored = {"bingebase": {"access_token": "bb_at", "watched_percent": 90}}
    monkeypatch.setattr(auth, "request_with_auth", lambda session, method, url, **kw: calls.append({"url": url, **kw}) or _Resp(200, {}))
    monkeypatch.setattr(auth, "_load_full_cfg", lambda: stored)
    monkeypatch.setattr(auth, "_save_full_cfg", lambda cfg: saved.append(cfg))

    assert auth.set_watched_percent({"bingebase": {"access_token": "bb_at", "watched_percent": 90}}, percent=90) is True
    assert calls == []

    assert auth.set_watched_percent({"bingebase": {"access_token": "bb_at", "watched_percent": 90}}, percent=80) is True
    assert [c["url"] for c in calls] == [auth.CONNECTION_URL]
    assert calls[0]["json"] == {"watched_percent": 80}
    assert stored["bingebase"]["watched_percent"] == 80 and saved


def test_set_watched_percent_refused_keeps_the_stored_value(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_BINGEBASE as auth

    stored = {"bingebase": {"access_token": "bb_at", "watched_percent": 90}}
    monkeypatch.setattr(auth, "request_with_auth", lambda session, method, url, **kw: _Resp(422, {}))
    monkeypatch.setattr(auth, "_load_full_cfg", lambda: stored)
    monkeypatch.setattr(auth, "_save_full_cfg", lambda cfg: pytest.fail("saved"))

    assert auth.set_watched_percent(dict(stored), percent=70) is False
    assert stored["bingebase"]["watched_percent"] == 90


def test_episode_ids_from_kodi_style_keys_are_sent_as_the_episode_ids() -> None:
    kodi = event(**{**EPISODE, "ids": {"tmdb_episode": "5978363", "tvdb_episode": "8000", "tmdb_show": "95396", "tvdb_show": "371980"}})
    assert sink.media_payload(kodi)["ids"] == {"tmdb": 5978363, "tvdb": 8000}


def test_threshold_is_checked_again_before_the_stop(live) -> None:
    live.answers.extend([_Resp(), _Resp(payload=ADDED)])

    live.sink.send(event(progress=10))
    live.sink.send(event(action="stop", progress=95))

    assert len(live.thresholds) == 2


def test_threshold_saved_after_a_save_error_still_counts_as_set(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_BINGEBASE as auth

    def broken(cfg: Any) -> None:
        raise OSError("disk full")

    cfg = {"bingebase": {"access_token": "bb_at", "watched_percent": 90}}
    monkeypatch.setattr(auth, "request_with_auth", lambda session, method, url, **kw: _Resp(200, {}))
    monkeypatch.setattr(auth, "_load_full_cfg", lambda: {"bingebase": {"access_token": "bb_at", "watched_percent": 90}})
    monkeypatch.setattr(auth, "_save_full_cfg", broken)

    assert auth.set_watched_percent(cfg, percent=80) is True
    assert cfg["bingebase"]["watched_percent"] == 80
