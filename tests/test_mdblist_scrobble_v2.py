# tests/test_mdblist_scrobble_v2.py
# CrossWatch - MDBList scrobbles use v2, name the app and accept a recent watch as done
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from providers.scrobble.mdblist import sink

CFG = {"mdblist": {"api_key": "key"}, "scrobble": {"mdblist": {"watched_at": 90}}}
SKIP = {"action": "skip", "progress": 96, "watched_at": "2026-12-20T10:00:00Z", "expires_at": "2026-12-21T10:00:00Z"}


def reply(status: int, payload: Any) -> Any:
    return SimpleNamespace(status_code=status, headers={}, text=json.dumps(payload), json=lambda: payload)


def event(**kw: Any) -> Any:
    base = {
        "action": "stop", "media_type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "title": "Fight Club",
        "year": 1999, "season": None, "number": None, "progress": 96.0, "account": "viewer", "server_uuid": "srv-1",
        "session_key": "sess-1", "raw": {},
    }
    base.update(kw)
    return SimpleNamespace(**base)


@pytest.fixture
def target(monkeypatch):
    calls: list[tuple[str, dict[str, Any]]] = []
    notes: list[dict[str, Any]] = []
    replies: list[Any] = []
    scrobbles: list[Any] = []
    out = sink.MDBListSink()
    monkeypatch.setattr(out, "_post", lambda path, body, api_key, cfg: calls.append((path, body)) or replies.pop(0))
    monkeypatch.setattr(sink, "record_watch", lambda *a, **kw: notes.append(kw))
    monkeypatch.setattr(sink, "record_scrobble_event", lambda *a, **kw: scrobbles.append(a))
    monkeypatch.setattr(sink, "_auto_remove_across", lambda *a, **kw: None)
    return out, calls, notes, replies, scrobbles


def test_every_scrobble_call_names_crosswatch_on_v2(target):
    out, calls, _, replies, scrobbles = target
    replies.extend([reply(201, {"action": "start"}), reply(200, {"action": "pause"}), reply(200, {"action": "scrobble"})])

    for action, progress in (("start", 10.0), ("pause", 40.0), ("stop", 96.0)):
        out.send(event(action=action, progress=progress), CFG)

    assert [path for path, _ in calls] == ["/v2/scrobble/start", "/v2/scrobble/pause", "/v2/scrobble/stop"]
    assert {body["app_name"] for _, body in calls} == {"CrossWatch"}
    assert len(scrobbles) == 1


def test_recent_watch_is_done_without_trying_other_ids(target):
    out, calls, notes, replies, scrobbles = target
    out._best[out._ckey(event())] = {"skeleton": {"movie": {"ids": {"imdb": "tt0137523"}}}, "ids_desc": "imdb:tt0137523"}
    replies.append(reply(409, SKIP))

    result = out.send(event(), CFG)

    assert result == {"ok": True, "skipped": True, "reason": "duplicate", "retryable": False}
    assert len(calls) == 1 and scrobbles == []
    assert notes[-1]["status"] == "skipped" and notes[-1]["reason"] == "duplicate"
    assert out.send(event(), CFG) == {"ok": True, "log_status": "skipped", "reason": "session_completed"}
    assert len(calls) == 1


def test_a_recorded_stop_is_not_sent_again_with_other_ids(target):
    out, calls, _, replies, scrobbles = target
    out._best[out._ckey(event())] = {"skeleton": {"movie": {"ids": {"imdb": "tt0137523"}}}, "ids_desc": "imdb:tt0137523"}
    replies.extend([reply(200, {"action": "scrobble"}), reply(409, SKIP)])

    assert out.send(event(), CFG) is None
    assert len(calls) == 1 and len(scrobbles) == 1


@pytest.mark.parametrize("payload", [{"error": "conflict"}, {"action": "scrobble"}, "busy"])
def test_other_conflicts_stay_failures(monkeypatch, payload):
    out = sink.MDBListSink()
    monkeypatch.setattr(out, "_post", lambda *a: reply(409, payload))

    result = out._send_http("/v2/scrobble/stop", {}, "key", CFG)

    assert result["ok"] is False and result["status"] == 409
