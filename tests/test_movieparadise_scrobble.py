# tests/test_movieparadise_scrobble.py
# CrossWatch - Movie Paradise scrobble delivery, sessions, completion gate, profiles and Plex ratings
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from test_movieparadise_writes import _ok_all, api
from cw_platform import movieparadise_http as mp_http
from cw_platform.local_db import db as local_db
from providers.scrobble import _play_window
from providers.scrobble.movieparadise import sink
from providers.scrobble.scrobble import ScrobbleEvent

CFG = {"movieparadise": {"access_token": "mp_at", "user_id": "40391", "instances": {"P01": {"access_token": "mp_p01", "user_id": "7"}}}}


class _Resp:
    def __init__(self, status: int = 202, payload: Any = None, headers: dict[str, str] | None = None) -> None:
        self.status_code = status
        self.payload = payload if payload is not None else {}
        self.headers = headers if headers is not None else {"X-MP-Event-Processed": "true"}

    def json(self) -> Any:
        return self.payload


def event(**changes: Any) -> ScrobbleEvent:
    return ScrobbleEvent(**{**dict(action="start", media_type="movie", ids={"tmdb": "329865"}, title="Arrival", year=2016,
                                  season=None, number=None, progress=10, account="tester", server_uuid="server",
                                  session_key="session", raw={}), **changes})


EPISODE: dict[str, Any] = dict(media_type="episode", ids={"tmdb_show": "125988", "tvdb_show": "371980"}, title="Severance", season=1, number=2)


@pytest.fixture()
def live(monkeypatch: pytest.MonkeyPatch, tmp_path):
    mp_http.reset()
    calls: list[dict[str, Any]] = []
    answers: list[Any] = []
    archived: list[dict[str, Any]] = []
    completed: list[dict[str, Any]] = []
    removed: list[Any] = []

    def fake(session: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append({"method": method, "url": url, **kwargs})
        nxt = answers.pop(0) if answers else _Resp()
        if isinstance(nxt, BaseException):
            raise nxt
        return nxt

    monkeypatch.setattr(_play_window, "get_conn", lambda base=None: local_db.get_conn(tmp_path))
    monkeypatch.setattr(sink.auth, "request_with_auth", fake)
    monkeypatch.setattr(sink.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(sink, "record_watch", lambda *a, **kw: archived.append(kw))
    monkeypatch.setattr(sink, "record_scrobble_event", lambda *a, **kw: completed.append(kw))
    monkeypatch.setattr(sink, "remove_across_providers_by_ids", lambda *a, **kw: removed.append((a, kw)))

    yield SimpleNamespace(calls=calls, answers=answers, archived=archived, completed=completed, removed=removed,
                          sink=sink.MovieParadiseSink(lambda: CFG))
    mp_http.reset()


def bodies(live) -> list[dict[str, Any]]:
    return [call["json"] for call in live.calls]


def test_media_payload_uses_ids_numbers_or_episode_refs() -> None:
    assert sink.media_payload(event()) == {"movie": {"ids": {"tmdb": 329865}}}
    assert sink.media_payload(event(ids={"imdb": "tt2543164"})) == {"movie": {"ids": {"imdb": "tt2543164"}}}
    assert sink.media_payload(event(**EPISODE)) == {"show": {"ids": {"tmdb": 125988}}, "episode": {"season": 1, "number": 2}}
    with_episode_id = event(**{**EPISODE, "ids": {**EPISODE["ids"], "tvdb": "9655334"}})
    assert sink.media_payload(with_episode_id) == {"target": {"showRef": "tmdb:show:125988", "episodeRef": "tvdb:9655334"}}
    unknown_show_tvdb = event(**{**EPISODE, "ids": {"tmdb_show": "125988", "tvdb": "371980"}})
    assert "show" in sink.media_payload(unknown_show_tvdb)
    same_as_show = event(**{**EPISODE, "ids": {**EPISODE["ids"], "tvdb": "371980"}})
    assert "show" in sink.media_payload(same_as_show)
    for bad in (event(ids={"tvdb": "219"}), event(media_type="episode", ids={"tmdb": "4281661"}, season=1, number=2),
                event(media_type="show")):
        with pytest.raises(ValueError):
            sink.media_payload(bad)


@pytest.mark.parametrize("episode", [False, True])
def test_play_pause_resume_and_completed_stop_share_one_session(live, episode) -> None:
    ev = event(**(EPISODE if episode else {}))
    for action, progress in (("start", 10), ("start", 40), ("pause", 45), ("start", 46), ("stop", 95)):
        assert live.sink.send(replace(ev, action=action, progress=progress))["ok"]
    sent = bodies(live)
    assert [b["action"] for b in sent] == ["start", "progress", "pause", "resume", "stop"]
    assert len({b["sessionId"] for b in sent}) == 1 and len({b["playerId"] for b in sent}) == 1
    assert sent[-1]["completed"] is True and all("completed" not in b for b in sent[:-1])
    assert all(call["headers"]["Idempotency-Key"].startswith("cw-") for call in live.calls)
    assert len({call["headers"]["Idempotency-Key"] for call in live.calls}) == len(live.calls)
    assert len(live.completed) == 1 and live.completed[0]["target"] == "movieparadise"
    assert [row["action"] for row in live.archived] == ["start", "stop"]
    assert live.sink.send(replace(ev, action="stop", progress=95))["reason"] == "session_completed"
    assert live.sink.send(replace(ev, action="start", progress=0))["ok"]
    assert bodies(live)[-1]["action"] == "start" and bodies(live)[-1]["sessionId"] != sent[0]["sessionId"]


@pytest.mark.parametrize("progress,watched_at,action", [(40, 90, "stop"), (85, 90, "stop"), (89, 95, "stop"), (92, 95, "pause"), (95, 96, "pause")])
def test_stop_below_the_watched_threshold_keeps_the_resume_point(live, progress, watched_at, action) -> None:
    cfg = {**CFG, "scrobble": {"trakt": {"watched_at": watched_at}}}
    assert live.sink.send(event(progress=30), cfg)["ok"]
    result = live.sink.send(event(action="stop", progress=progress), cfg)
    assert result["action"] == action and result["completed"] is False
    assert bodies(live)[-1]["action"] == action and "completed" not in bodies(live)[-1]
    assert not live.completed and not live.removed
    assert [row["action"] for row in live.archived] == ["start"]


def test_plain_stop_ends_the_session(live) -> None:
    assert live.sink.send(event(progress=30))["ok"]
    assert live.sink.send(event(action="stop", progress=40))["action"] == "stop"
    first = bodies(live)[-1]["sessionId"]
    sent = len(bodies(live))
    assert live.sink.send(event(action="stop", progress=41))["reason"] == "already_stopped"
    assert len(bodies(live)) == sent
    assert live.sink.send(event(progress=40))["ok"]
    assert bodies(live)[-1]["action"] == "start" and bodies(live)[-1]["sessionId"] != first


def test_jump_to_the_end_is_not_a_watch_unless_the_source_says_so(live) -> None:
    assert live.sink.send(event(progress=10))["ok"]
    result = live.sink.send(event(action="stop", progress=100))
    assert result["action"] == "stop" and result["completed"] is False
    assert bodies(live)[-1]["progress"] == 10 and "completed" not in bodies(live)[-1]
    result = live.sink.send(event(action="stop", progress=100, raw={"_cw_preserve_stop": True}))
    assert result["action"] == "stop" and result["completed"] is True
    assert len(live.completed) == 1


def test_progress_step_seek_debounce_and_start_suppression(live) -> None:
    assert live.sink.send(event())["ok"]
    skipped = live.sink.send(event(progress=11))
    assert skipped["reason"] == "progress_step" and skipped["previous_progress"] == 10
    assert live.sink.send(event(progress=12, raw={"_cw_seek": True}))["action"] == "progress"
    assert live.sink.send(event(action="pause", progress=12))["ok"]
    assert live.sink.send(event(action="pause", progress=12))["reason"] == "debounced"
    assert live.sink.send(event(session_key="other", progress=99.5))["reason"] == "start_suppressed"
    assert len(live.calls) == 3


def test_position_is_sent_or_worked_out_from_the_duration(live) -> None:
    assert live.sink.send(event(progress=50, position_ms=3_600_000, duration_ms=7_200_000))["ok"]
    body = bodies(live)[-1]
    assert body["positionMs"] == 3_600_000 and body["durationMs"] == 7_200_000 and "progress" not in body
    assert live.sink.send(event(session_key="b", progress=50, position_ms=100, duration_ms=7_200_000))["ok"]
    body = bodies(live)[-1]
    assert body["positionMs"] == 3_600_000 and body["durationMs"] == 7_200_000
    for number, raw in enumerate(({"Metadata": {"duration": 7_200_000}}, {"RunTimeTicks": 72_000_000_000},
                                  {"Item": {"RunTimeTicks": 72_000_000_000}})):
        assert live.sink.send(event(session_key=f"hook{number}", progress=25, raw=raw))["ok"]
        assert bodies(live)[-1]["positionMs"] == 1_800_000 and bodies(live)[-1]["durationMs"] == 7_200_000
    assert live.sink.send(event(session_key="none", progress=25))["ok"]
    assert bodies(live)[-1]["progress"] == 25 and "positionMs" not in bodies(live)[-1]


def test_premium_required_is_remembered_for_an_hour(live) -> None:
    live.answers.append(_Resp(403, {"code": "premium_required"}))
    assert live.sink.send(event())["error"] == "premium_required"
    assert live.sink.send(event(session_key="other")) == {"ok": True, "skipped": True, "reason": "premium_required", "retryable": False}
    assert len(live.calls) == 1
    assert live.archived[-1]["reason"] == "premium_required"
    for account in live.sink._premium_refused:
        live.sink._premium_refused[account] -= sink.PREMIUM_CACHE_S + 1
    assert live.sink.send(event(session_key="later"))["ok"]


def test_completed_stop_waits_until_the_event_is_processed_with_the_same_key(live) -> None:
    assert live.sink.send(event(progress=50))["ok"]
    live.answers.extend([_Resp(headers={}), _Resp(headers={"X-MP-Event-Processed": "false"}), _Resp()])
    result = live.sink.send(event(action="stop", progress=96))
    assert result["ok"] and result["processed"] is True
    keys = [call["headers"]["Idempotency-Key"] for call in live.calls[1:]]
    assert len(keys) == 3 and len(set(keys)) == 1
    assert len(live.completed) == 1


@pytest.mark.parametrize(("status", "reason", "window"), [("already", "already_recorded", True), ("not_recorded", "too_short", False)])
def test_stop_movie_paradise_did_not_record_is_logged_as_skipped(live, status, reason, window) -> None:
    assert live.sink.send(event(progress=50))["ok"]
    headers = {"X-MP-Event-Processed": "true", "X-MP-Watch-Status": status}
    if status == "not_recorded":
        headers["X-MP-Watch-Reason"] = "too_short"
    live.answers.append(_Resp(headers=headers))
    cleaned: list[Any] = []
    live.sink._auto_remove = lambda *args: cleaned.append(args)
    result = live.sink.send(event(action="stop", progress=96))
    assert result["ok"] and result["log_status"] == "skipped" and result["reason"] == reason
    assert bool(cleaned) is window
    assert live.completed == [] and live.archived[-1]["status"] == "skipped" and live.archived[-1]["reason"] == reason
    assert _play_window.recent_play(live.sink.name, mp_http.account_key(CFG["movieparadise"]), _play_window.play_tokens(event())) is window


def test_pause_is_not_retried_when_still_processing(live) -> None:
    live.answers.append(_Resp(headers={}))
    result = live.sink.send(event(action="pause", progress=40))
    assert result["ok"] and result["processed"] is False and len(live.calls) == 1


@pytest.mark.parametrize("action,status,code,retryable", [
    ("start", 503, "unavailable", True), ("stop", 503, "unavailable", True), ("start", 429, "rate_limited", True), ("start", 400, "invalid_request", False),
    ("stop", 429, "rate_limited", True), ("stop", 422, "unresolved", False),
])
def test_refusals_do_not_record_a_watch_and_control_retry(live, action, status, code, retryable) -> None:
    live.answers.append(_Resp(status, {"code": code}, {"Retry-After": "30"}))
    result = live.sink.send(event(action=action, progress=95 if action == "stop" else 10))
    assert result == {"ok": False, "error": code, "retryable": retryable, "retry_after": 30.0}
    assert not live.completed and not live.removed
    assert live.archived[-1]["status"] == "fail"


def test_failed_completed_stop_is_retried_as_the_same_event(live) -> None:
    import requests

    live.answers.extend([_Resp(503, {"code": "unavailable"}), requests.ConnectionError("down"), _Resp()])
    ev = event(action="stop", progress=95)
    for expected in ("unavailable", "request_failed"):
        failed = live.sink.send(ev)
        assert failed["error"] == expected and failed["retryable"] is True
    assert not live.completed
    assert live.sink.send(replace(ev, progress=99))["ok"]
    assert len({call["headers"]["Idempotency-Key"] for call in live.calls}) == 1
    assert bodies(live)[0] == bodies(live)[1] == bodies(live)[2]
    assert len(live.completed) == 1
    assert live.sink.send(ev)["reason"] == "session_completed"


def test_refused_completed_stop_does_not_pin_the_old_event(live) -> None:
    live.answers.extend([_Resp(422, {"code": "invalid_timing"}), _Resp()])
    ev = event(action="stop", progress=95)
    assert live.sink.send(ev)["retryable"] is False
    assert live.sink.send(ev)["ok"]
    assert len({call["headers"]["Idempotency-Key"] for call in live.calls}) == 2


def test_dispatcher_retries_a_completed_stop(live) -> None:
    from providers.scrobble.scrobble import Dispatcher

    live.answers.append(_Resp(429, {"code": "rate_limited"}, {"Retry-After": "30"}))
    dispatcher = Dispatcher([live.sink], cfg_provider=lambda: CFG)
    dispatcher.dispatch(event(action="stop", progress=95, raw={"_cw_preserve_stop": True}))
    assert dispatcher._pending and not live.completed
    for key in dispatcher._retry_after:
        dispatcher._retry_after[key] = (0, 1)
    dispatcher.retry_pending()
    assert not dispatcher._pending and len(live.completed) == 1
    assert len({call["headers"]["Idempotency-Key"] for call in live.calls}) == 1


def test_limiter_wait_is_retryable(live, monkeypatch) -> None:
    def limited(*a: Any, **kw: Any) -> Any:
        raise mp_http.LimitReached("minute", 12.0)

    monkeypatch.setattr(sink.auth, "request_with_auth", limited)
    result = live.sink.send(event())
    assert result == {"ok": False, "error": "rate_limited", "retryable": True, "retry_after": 12.0}


def test_id_enrichment_keeps_one_session(live) -> None:
    ev = event(action="stop", progress=95, ids={"tmdb": "329865", "imdb": "tt2543164"})
    assert live.sink.send(ev)["ok"]
    assert live.sink.send(replace(ev, ids={"imdb": "tt2543164"}))["skipped"]
    assert len(live.calls) == 1


@pytest.mark.parametrize("field,value", [("session_key", "new"), ("account", "other"), ("server_uuid", "other")])
def test_sessions_accounts_and_servers_stay_separate(live, field, value) -> None:
    ev = event(action="start", progress=10)
    assert live.sink.send(ev)["ok"]
    assert live.sink.send(replace(ev, **{field: value}))["ok"]
    assert len({body["sessionId"] for body in bodies(live)}) == 2


@pytest.mark.parametrize("episode", [False, True])
@pytest.mark.parametrize("field,value", [("session_key", "new"), ("account", "other"), ("server_uuid", "other")])
def test_second_play_within_twelve_hours_is_not_recorded(live, episode, field, value) -> None:
    ev = event(**(EPISODE if episode else {}), duration_ms=7_200_000)
    assert live.sink.send(replace(ev, action="stop", progress=95))["completed"] is True
    again = replace(ev, **{field: value})
    for action, progress in (("start", 1), ("pause", 50), ("stop", 95)):
        result = live.sink.send(replace(again, action=action, progress=progress))
        assert result["ok"]
    assert result == {"ok": True, "log_status": "skipped", "reason": "rewatch_window", "rewatch_window_hours": 12}
    repeat = bodies(live)[1:]
    assert [(b["action"], b["progress"]) for b in repeat] == [("start", 1), ("pause", 50), ("stop", 0)]
    assert all("positionMs" not in b and "completed" not in b for b in repeat)
    assert len({b["sessionId"] for b in repeat}) == 1
    assert len(live.completed) == 1
    assert live.archived[-1]["status"] == "skipped" and live.archived[-1]["reason"] == "rewatch_window"


def test_restart_webhook_and_other_profile_of_the_account_share_the_window(live) -> None:
    assert live.sink.send(event(action="stop", progress=95))["ok"]
    for repeat in (sink.MovieParadiseSink(lambda: CFG), sink.MovieParadiseSink(lambda: CFG)):
        assert repeat.send(event(session_key="later", action="stop", progress=95))["reason"] == "rewatch_window"
    assert len(live.calls) == 1
    assert sink.MovieParadiseSink(lambda: CFG, "P01").send(event(action="stop", progress=95))["completed"] is True


def test_play_counts_again_after_twelve_hours(live, monkeypatch) -> None:
    ev = event(action="stop", progress=95)
    assert live.sink.send(ev)["ok"]
    real = sink.time.time
    for hours, counted in ((11.9, False), (12.1, True)):
        monkeypatch.setattr(_play_window, "time", SimpleNamespace(time=lambda: real() + hours * 3600, time_ns=sink.time.time_ns))
        result = live.sink.send(replace(ev, session_key=f"after{hours}"))
        assert (result.get("completed") is True) is counted
    assert len(live.completed) == 2


def test_failed_play_does_not_start_the_window(live) -> None:
    live.answers.append(_Resp(422, {"code": "invalid_timing"}))
    assert not live.sink.send(event(action="stop", progress=95))["ok"]
    assert live.sink.send(event(session_key="new", action="stop", progress=95))["completed"] is True


def test_tail_of_a_finished_play_does_not_show_as_playing(live) -> None:
    assert live.sink.send(event(action="stop", progress=95))["ok"]
    assert live.sink.send(event(session_key="tail", progress=96))["reason"] == "play_just_finished"
    assert len(live.calls) == 1


def test_next_episode_is_never_taken_for_the_finished_one(live) -> None:
    ids = {**EPISODE["ids"], "tvdb": "371980", "tmdb": "125988"}
    for number in (1, 2, 3):
        ev = event(**{**EPISODE, "ids": ids, "number": number}, action="stop", progress=95)
        assert live.sink.send(ev)["completed"] is True
    assert len(live.completed) == 3


def test_watcher_and_webhook_finishing_together_record_one_play(live) -> None:
    import threading

    sinks = [sink.MovieParadiseSink(lambda: CFG) for _ in range(6)]
    results: list[dict[str, Any]] = []
    barrier = threading.Barrier(len(sinks))

    def finish(number: int) -> None:
        barrier.wait()
        results.append(sinks[number].send(event(session_key=str(number), action="stop", progress=95)))

    threads = [threading.Thread(target=finish, args=(number,)) for number in range(len(sinks))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sum(result.get("completed") is True for result in results) == 1
    assert len(live.calls) == 1


def test_unavailable_database_still_records_the_play(live, monkeypatch) -> None:
    monkeypatch.setattr(_play_window, "get_conn", lambda base=None: None)
    assert live.sink.send(event(action="stop", progress=95))["completed"] is True


def test_auto_remove_only_after_a_completed_stop(live) -> None:
    cfg = {**CFG, "scrobble": {"delete_plex": True, "delete_plex_types": ["movies"]}}
    assert live.sink.send(event(action="stop", progress=40), cfg)["ok"]
    assert not live.removed
    assert live.sink.send(event(action="stop", progress=95), cfg)["ok"]
    assert len(live.removed) == 1 and live.removed[0][1]["scope"] == "movieparadise:default"


def test_logs_match_other_sinks_and_mask_the_account(live, monkeypatch) -> None:
    logs: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(sink, "load_config", lambda: {"runtime": {"debug": False}})
    monkeypatch.setattr(sink, "BASE_LOG", lambda msg, **kw: logs.append((msg, kw)))
    assert live.sink.send(event(**EPISODE, progress=31))["ok"]
    assert logs == [("scrobble start user='te***' p=31.0% media='Severance S01E02'", {"level": "INFO", "module": "MOVIEPARADISE-SINK"})]


def test_profiles_factories_routes_and_credentials(live) -> None:
    from providers.scrobble.routes import ROUTE_RATING_SINKS, ROUTE_SINKS
    from providers.scrobble.route_ratings import EPISODE_SINKS, OPS_SINKS
    from providers.scrobble.plex.ratings_sync import OPS_RATING_SINKS
    from providers.scrobble.watch_manager import _make_sink
    from providers.webhooks import config, dispatch

    assert "movieparadise" in ROUTE_SINKS & ROUTE_RATING_SINKS
    assert "movieparadise" in set(OPS_SINKS) & EPISODE_SINKS & set(OPS_RATING_SINKS)
    cfg = {"movieparadise": {"access_token": "", "instances": {"P01": {"access_token": "token"}}}}
    assert config.sink_configured(cfg, "movieparadise", "P01")
    assert not config.sink_configured(cfg, "movieparadise", "default")
    for created in (_make_sink("movieparadise", lambda: cfg, "P01"), dispatch._make_sink("movieparadise", "P01", lambda: cfg)):
        assert isinstance(created, sink.MovieParadiseSink) and created.instance_id == "P01"
    assert sink.MovieParadiseSink(lambda: cfg, "missing").send(event())["error"] == "not_configured"


def test_profile_sink_uses_its_own_token(live) -> None:
    assert sink.MovieParadiseSink(lambda: CFG, "P01").send(event())["ok"]
    assert live.calls[-1]["instance_id"] == "P01"


@pytest.mark.parametrize("kind", ["movie", "show", "episode"])
def test_plex_rating_add_and_remove_go_through_the_batch_writes(api, kind) -> None:
    from providers.scrobble.plex.ratings_sync import dispatch_ops_ratings

    writes, answers = api
    md = {"title": "Title", "parentIndex": 1, "index": 2}
    ids = {"tmdb": 329865 if kind == "movie" else 125988}
    cfg = {"movieparadise": {"access_token": "x", "user_id": "1"}}
    for rating in (8, 0):
        answers.append(_ok_all)
        result = dispatch_ops_ratings(kind, md, ids, rating, cfg, enabled=["movieparadise"], instance_for=lambda _: "default",
                                      show_ids={"tmdb": 125988}, episode_ids={"tmdb": 4281661})
        assert result["movieparadise"]["ok"], result
    rows = [w["json"]["items"][0] for w in writes]
    assert rows[0]["type"] == kind and rows[0]["rating"] == 8
    assert "rating" not in rows[1] or rows[1]["rating"] in (None, 0)


@pytest.mark.parametrize("watcher", [False, True])
@pytest.mark.parametrize("kind", ["movie", "show", "episode"])
def test_plex_rating_entrypoints_reach_the_selected_profile(api, monkeypatch, watcher, kind) -> None:
    from providers.scrobble.plex import watch
    from providers.webhooks import plex

    writes, answers = api
    monkeypatch.setattr(plex, "_save_config", lambda cfg: None)
    plex._LAST_RATING_BY_ACC.clear()
    watch._LAST_RATING_BY_ACC.clear()
    cfg = {"movieparadise": {"instances": {"P01": {"access_token": "x", "user_id": "1"}}},
           "scrobble": {"enabled": True, "sources": {"watcher": True, "webhook": True},
                        "watch": {"plex_movieparadise_ratings": True, "route_sink_instance": "P01"},
                        "webhook": {"sinks": ["movieparadise"], "sink_instances": {"movieparadise": "P01"}, "plex_movieparadise_ratings": True}}}
    own = {"movie": 329865, "show": 125988, "episode": 4281661}[kind]
    md = {"type": kind, "title": "Test", "ratingKey": "test", "Guid": [{"id": f"tmdb://{own}"}]}
    if kind == "episode":
        md.update(parentIndex=1, index=2, grandparentGuid="tmdb://125988", grandparentTitle="Test show")
    for rating in (6, 9, 0):
        answers.append(_ok_all)
        payload = {"event": "media.rate", "Account": {"title": "tester"}, "Metadata": {**md, "userRating": rating}}
        result = watch.process_rating_webhook(payload, {}, cfg_override=cfg) if watcher else plex.process_webhook(payload, {}, cfg=cfg)
        assert result.get("movieparadise", {}).get("ok"), result
    rows = [w["json"]["items"][0] for w in writes]
    assert [row["type"] for row in rows] == [kind] * 3
    assert [row.get("rating") for row in rows[:2]] == [6, 9]
    assert all(row["ref"] == ("tmdb:movie:329865" if kind == "movie" else "tmdb:show:125988") for row in rows)
