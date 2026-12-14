# tests/test_scrobble_play_window.py
# CrossWatch - Finished plays of one title within the rewatch window are sent once per destination account
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from providers.scrobble import _play_window
from providers.scrobble.scrobble import ScrobbleEvent

SKIPPED = {"ok": True, "log_status": "skipped", "reason": "rewatch_window", "rewatch_window_hours": 12}


class _Resp:
    def __init__(self, status_code: int = 200, payload: Any = None) -> None:
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.text = json.dumps(self._payload)
        self.headers: dict[str, str] = {}

    def json(self) -> Any:
        return self._payload


def _event(action: str, progress: float, session: str, **over: Any) -> ScrobbleEvent:
    return ScrobbleEvent(
        action=action,  # type: ignore[arg-type]
        media_type=over.pop("media_type", "movie"),
        ids=over.pop("ids", {"tmdb": "550", "imdb": "tt0137523"}),
        title="Fight Club",
        year=1999,
        season=over.pop("season", None),
        number=over.pop("number", None),
        progress=progress,
        account="viewer",
        server_uuid="srv-1",
        session_key=session,
        raw={},
        position_ms=over.pop("position_ms", 5_700_000),
        duration_ms=over.pop("duration_ms", 6_000_000),
    )


def _after_window(monkeypatch: pytest.MonkeyPatch) -> None:
    real = _play_window.time.time
    monkeypatch.setattr(_play_window, "time", SimpleNamespace(time=lambda: real() + 12 * 3600 + 1, time_ns=_play_window.time.time_ns))


def _trakt(monkeypatch: pytest.MonkeyPatch, instance: str = "default", statuses: list[int] | None = None):
    from providers.scrobble.trakt import sink as trakt_sink

    sent: list[str] = []
    replies = list(statuses or [])
    monkeypatch.setattr(trakt_sink, "_TOKEN_OVERRIDE", {})
    for name in ("record_watch", "record_playback", "record_scrobble_event", "_auto_remove_across"):
        monkeypatch.setattr(trakt_sink, name, lambda *a, **k: None)
    target = trakt_sink.TraktSink(instance_id=instance)

    def send_http(path: str, body: dict[str, Any], cfg: dict[str, Any]) -> dict[str, Any]:
        sent.append(path)
        status = replies.pop(0) if replies else 201
        return {"ok": status < 400, "status": status, "resp": {"action": path.rsplit("/", 1)[-1]}}

    monkeypatch.setattr(target, "_send_http", send_http)
    monkeypatch.setattr(target, "_enqueue", target._deliver)
    return target, sent


TRAKT_CFG = {"trakt": {"client_id": "cid", "access_token": "tok", "instances": {"T2": {"access_token": "t2"}}}}


def test_trakt_second_finished_play_inside_the_window_is_not_sent(monkeypatch):
    target, sent = _trakt(monkeypatch)

    target.send(_event("stop", 99, "s1"), dict(TRAKT_CFG))
    result = target.send(_event("stop", 99, "s2"), dict(TRAKT_CFG))

    assert result == SKIPPED
    assert sent == ["/scrobble/stop"]


def test_trakt_playback_inside_the_window_still_goes_out(monkeypatch):
    target, sent = _trakt(monkeypatch)

    target.send(_event("stop", 99, "s1"), dict(TRAKT_CFG))
    target.send(_event("start", 5, "s2"), dict(TRAKT_CFG))
    target.send(_event("pause", 40, "s2"), dict(TRAKT_CFG))

    assert sent == ["/scrobble/stop", "/scrobble/start", "/scrobble/stop"]


def test_trakt_failed_play_does_not_open_the_window(monkeypatch):
    target, sent = _trakt(monkeypatch, statuses=[422])

    target.send(_event("stop", 99, "s1"), dict(TRAKT_CFG))
    target.send(_event("stop", 99, "s2"), dict(TRAKT_CFG))

    assert sent == ["/scrobble/stop", "/scrobble/stop"]


def test_trakt_play_after_the_window_is_sent(monkeypatch):
    target, sent = _trakt(monkeypatch)

    target.send(_event("stop", 99, "s1"), dict(TRAKT_CFG))
    _after_window(monkeypatch)
    target.send(_event("stop", 99, "s2"), dict(TRAKT_CFG))

    assert sent == ["/scrobble/stop", "/scrobble/stop"]


def test_trakt_window_is_kept_per_account(monkeypatch):
    first, first_sent = _trakt(monkeypatch)
    second, second_sent = _trakt(monkeypatch, instance="T2")

    first.send(_event("stop", 99, "s1"), dict(TRAKT_CFG))
    second.send(_event("stop", 99, "s1"), dict(TRAKT_CFG))

    assert first_sent == ["/scrobble/stop"]
    assert second_sent == ["/scrobble/stop"]


def test_trakt_other_episode_of_the_show_is_not_blocked(monkeypatch):
    target, sent = _trakt(monkeypatch)
    episode = {"media_type": "episode", "season": 1}

    target.send(_event("stop", 99, "s1", ids={"tmdb_show": "1399", "tmdb": "63056"}, number=1, **episode), dict(TRAKT_CFG))
    target.send(_event("stop", 99, "s2", ids={"tmdb_show": "1399", "tmdb": "63057"}, number=2, **episode), dict(TRAKT_CFG))

    assert sent == ["/scrobble/stop", "/scrobble/stop"]


def test_trakt_episodes_without_a_number_are_not_blocked(monkeypatch):
    target, sent = _trakt(monkeypatch)
    episode = {"media_type": "episode", "season": 1}

    target.send(_event("stop", 99, "s1", ids={"tmdb_show": "1399", "tmdb": "63056"}, **episode), dict(TRAKT_CFG))
    target.send(_event("stop", 99, "s2", ids={"tmdb_show": "1399", "tmdb": "63057"}, **episode), dict(TRAKT_CFG))

    assert sent == ["/scrobble/stop", "/scrobble/stop"]


@pytest.fixture()
def scrob(monkeypatch: pytest.MonkeyPatch):
    from providers.scrobble.scrob import sink as scrob_sink

    posts: list[dict[str, Any]] = []
    archived: list[dict[str, Any]] = []
    monkeypatch.setattr(scrob_sink, "webhook_post", lambda adapter, path, payload: posts.append(payload) or _Resp(200, {"status": "ok"}))
    monkeypatch.setattr(scrob_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(scrob_sink, "record_watch", lambda *a, **k: archived.append(k))
    monkeypatch.setattr(scrob_sink, "_auto_remove_across", lambda *a, **k: None)
    scrob_sink._SESSIONS.clear()
    yield scrob_sink.ScrobSink(cfg_provider=lambda: {"scrob": {"server_url": "http://host:7330", "api_key": "KEY"}}), posts, archived
    scrob_sink._SESSIONS.clear()


def test_scrob_second_finished_play_inside_the_window_is_not_sent(scrob):
    target, posts, archived = scrob

    target.send(_event("start", 5, "s1"))
    target.send(_event("stop", 97, "s1"))
    target.send(_event("start", 5, "s2"))
    result = target.send(_event("stop", 98, "s2"))

    assert result == SKIPPED
    assert [p.get("event") or p.get("method") for p in posts] == ["playback_started", "Player.OnStop", "playback_started"]
    assert (archived[-1]["status"], archived[-1]["reason"]) == ("skipped", "rewatch_window")


def test_scrob_unfinished_stop_inside_the_window_still_goes_out(scrob):
    target, posts, _ = scrob

    target.send(_event("stop", 97, "s1"))
    target.send(_event("stop", 40, "s2"))

    assert [p["params"]["data"]["end"] for p in posts] == [True, False]


def test_scrob_pause_at_the_end_without_a_session_is_not_sent(scrob):
    target, posts, _ = scrob

    assert target.send(_event("pause", 99, "s1"))["reason"] == "completion_held"
    assert posts == []


def test_scrob_pause_without_a_session_below_the_end_still_goes_out(scrob):
    target, posts, _ = scrob

    target.send(_event("pause", 40, "s1"))
    target.send(_event("start", 5, "s2"))
    target.send(_event("pause", 99, "s2"))

    assert [p.get("event") or p.get("method") for p in posts] == ["Player.OnStop", "playback_started", "playback_paused"]
    assert posts[0]["params"]["data"]["end"] is False


@pytest.fixture()
def punchplay(monkeypatch: pytest.MonkeyPatch):
    from providers.scrobble.punchplay import sink as pp_sink

    calls: list[str] = []
    monkeypatch.setattr(pp_sink, "punchplay_request", lambda adapter, method, url, **kw: calls.append(url.rsplit("/", 1)[-1]) or _Resp(200, {}))
    monkeypatch.setattr(pp_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(pp_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(pp_sink, "_auto_remove_across", lambda *a, **k: None)
    pp_sink._SESSIONS.clear()
    yield pp_sink.PunchPlaySink(cfg_provider=lambda: {"punchplay": {"access_token": "at"}}), calls
    pp_sink._SESSIONS.clear()


def test_punchplay_second_finished_play_inside_the_window_is_not_sent(punchplay):
    target, calls = punchplay

    target.send(_event("start", 5, "s1"))
    target.send(_event("stop", 97, "s1"))
    target.send(_event("start", 90, "s2"))

    assert target.send(_event("stop", 98, "s2")) == SKIPPED
    assert calls == ["start", "stop", "start"]


def test_punchplay_play_after_the_window_is_sent(punchplay, monkeypatch):
    target, calls = punchplay

    target.send(_event("stop", 97, "s1"))
    _after_window(monkeypatch)
    target.send(_event("stop", 98, "s2"))

    assert calls == ["stop", "stop"]


def test_punchplay_pause_at_the_end_without_a_session_is_not_sent(punchplay):
    target, calls = punchplay

    assert target.send(_event("pause", 99, "s1"))["reason"] == "completion_held"
    assert calls == []


def test_punchplay_pause_without_a_session_below_the_end_still_goes_out(punchplay):
    target, calls = punchplay

    target.send(_event("pause", 40, "s1"))
    target.send(_event("start", 5, "s2"))
    target.send(_event("pause", 99, "s2"))

    assert calls == ["stop", "start", "pause"]


@pytest.fixture()
def flicklist(monkeypatch: pytest.MonkeyPatch):
    from providers.scrobble.flicklist import sink as fl_sink

    calls: list[str] = []
    monkeypatch.setattr(fl_sink, "flicklist_request", lambda adapter, method, url, **kw: calls.append(url.rsplit("/", 1)[-1]) or _Resp(204, {}))
    monkeypatch.setattr(fl_sink, "record_scrobble_event", lambda *a, **k: None)
    monkeypatch.setattr(fl_sink, "record_watch", lambda *a, **k: None)
    monkeypatch.setattr(fl_sink, "_auto_remove_across", lambda *a, **k: None)
    return fl_sink.FlickListSink(cfg_provider=lambda: {"flicklist": {"api_key": "fs_live_test"}}), calls


def test_flicklist_second_finished_play_inside_the_window_is_not_sent(flicklist):
    target, calls = flicklist

    target.send(_event("stop", 97, "s1"))

    assert target.send(_event("stop", 98, "s2")) == SKIPPED
    assert calls == ["stop"]


def test_flicklist_failed_play_does_not_open_the_window(flicklist, monkeypatch):
    from providers.scrobble.flicklist import sink as fl_sink

    target, calls = flicklist
    replies = [503]
    monkeypatch.setattr(fl_sink, "flicklist_request", lambda adapter, method, url, **kw: calls.append(url.rsplit("/", 1)[-1]) or _Resp(replies.pop(0) if replies else 204, {}))

    target.send(_event("stop", 97, "s1"))
    target.send(_event("stop", 98, "s2"))

    assert calls == ["stop", "stop"]
