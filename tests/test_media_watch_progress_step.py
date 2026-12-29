# tests/test_media_watch_progress_step.py
# CrossWatch - Emby and Jellyfin watchers send playing updates only per progress step.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest
import requests

from providers.scrobble.emby import watch as emby_watch
from providers.scrobble.jellyfin import watch as jellyfin_watch
from providers.scrobble.scrobble import Dispatcher, ScrobbleEvent

RUNTIME = 60_000_000_000


@pytest.fixture(autouse=True)
def _isolated_registry(config_base):
    return config_base


class FakeDispatcher:
    def __init__(self) -> None:
        self.events: list[ScrobbleEvent] = []

    def accepts(self, ev: ScrobbleEvent) -> bool:
        return True

    def accepts_user(self, ev: ScrobbleEvent) -> bool:
        return True

    def wants_manual_marks(self) -> bool:
        return False

    def dispatch(self, ev: ScrobbleEvent) -> bool:
        self.events.append(ev)
        return True


def _session(pct: int, paused: bool = False) -> dict[str, Any]:
    return {
        "Id": "sess-1",
        "UserId": "u1",
        "UserName": "anna",
        "NowPlayingItem": {"Id": "item-1", "Type": "Movie", "Name": "Heat", "ProductionYear": 1995,
                           "ProviderIds": {"Imdb": "tt0113277", "Tmdb": "949"}, "RunTimeTicks": RUNTIME},
        "PlayState": {"PositionTicks": RUNTIME * pct // 100, "IsPaused": paused},
    }


@pytest.mark.parametrize("module,cls,name", [(emby_watch, "EmbyWatchService", "emby"), (jellyfin_watch, "JellyfinWatchService", "jellyfin")])
@pytest.mark.parametrize("configured,expected", [(15, [10, 26, 42]), (1, [10, 26, 42]), (50, [10])])
def test_playing_updates_follow_the_progress_step(monkeypatch, module, cls, name, configured, expected) -> None:
    monkeypatch.setattr(module, "_server_id", lambda *a, **k: "server")
    monkeypatch.setattr(module, "_cw_update", lambda *a, **k: None)
    monkeypatch.setattr(module, "_cw_update_payload", lambda *a, **k: None)
    cfg = {name: {"server": "http://media.local", "access_token": "token"},
           "scrobble": {"watch": {}, "trakt": {"progress_step": configured}}}
    dispatcher = FakeDispatcher()
    service = getattr(module, cls)(dispatcher=dispatcher, cfg_provider=lambda: cfg, quiet_startup=True)
    service._log = lambda msg, level="INFO": None
    monkeypatch.setattr(service, "_is_seek_jump", lambda *a, **k: (False, 0, 0.0))
    monkeypatch.setattr(service, "_note_mark_session", lambda *a, **k: None, raising=False)
    sessions: list[dict[str, Any]] = []
    monkeypatch.setattr(service, "_current_sessions", lambda _cfg: list(sessions))
    for pct in (10, 20, 26, 35, 42, 50):
        sessions[:] = [_session(pct)]
        service._tick()
    assert [(e.action, round(e.progress)) for e in dispatcher.events] == [("start", p) for p in expected]


@pytest.mark.parametrize("module,cls,name", [(emby_watch, "EmbyWatchService", "emby"), (jellyfin_watch, "JellyfinWatchService", "jellyfin")])
def test_playback_continues_during_manual_mark_permission_backoff(monkeypatch, module, cls, name) -> None:
    monkeypatch.setattr(module, "_server_id", lambda *a, **k: "server")
    monkeypatch.setattr(module, "_cw_update", lambda *a, **k: None)
    monkeypatch.setattr(module, "_cw_update_payload", lambda *a, **k: None)
    cfg = {name: {"server": "http://media.local", "access_token": "token"},
           "scrobble": {"watch": {}, "trakt": {"progress_step": 15}}}
    dispatcher = FakeDispatcher()
    monkeypatch.setattr(dispatcher, "wants_manual_marks", lambda: True)
    service = getattr(module, cls)(dispatcher=dispatcher, cfg_provider=lambda: cfg, quiet_startup=True)
    service._log = lambda msg, level="INFO": None
    monkeypatch.setattr(service, "_is_seek_jump", lambda *a, **k: (False, 0, 0.0))
    sessions: list[dict[str, Any]] = []
    paths: list[str] = []
    clock = {"now": 1_793_000_000.0}
    monkeypatch.setattr(module.time, "time", lambda: clock["now"])
    monkeypatch.setattr(service, "_current_sessions", lambda _cfg: list(sessions))

    def restricted(path: str, _cfg: dict[str, Any]) -> Any:
        paths.append(path)
        user = {"Id": "u1", "Name": "anna", "Policy": {"IsAdministrator": False}}
        if path == "/Users/Me":
            return user
        if path == "/Users":
            return [user]
        assert path.startswith("/Users/u1/Items?")
        response = requests.Response()
        response.status_code = 403
        raise requests.HTTPError(response=response)

    monkeypatch.setattr(service, "_mark_get", restricted)
    for pct in (10, 30, 50):
        sessions[:] = [_session(pct)]
        service._tick()
        clock["now"] += 30

    assert [(ev.action, round(ev.progress)) for ev in dispatcher.events] == [("start", 10), ("start", 30), ("start", 50)]
    assert sum(path.startswith("/Users/u1/Items?") for path in paths) == 1


class RecordingSink:
    def __init__(self) -> None:
        self.sent: list[tuple[str, int, str | None]] = []

    def send(self, ev: ScrobbleEvent, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
        self.sent.append((ev.action, round(ev.progress), ev.title))
        return {"ok": True}


def _item(pct: int, item_id: str, title: str, tmdb: str, show: str | None = None) -> dict[str, Any]:
    sess = _session(pct)
    sess["NowPlayingItem"] = {"Id": item_id, "Type": "Movie", "Name": title, "ProductionYear": 1995,
                              "ProviderIds": {"Tmdb": tmdb}, "RunTimeTicks": RUNTIME}
    if show:
        sess["NowPlayingItem"].update({"Type": "Episode", "SeriesName": show, "ParentIndexNumber": 1, "IndexNumber": 1})
    return sess


HEAT = ("item-1", "Heat", "949")
ALIEN = ("item-2", "Alien", "348")
PILOT_A = ("item-3", "Pilot", "1001", "Show A")
PILOT_B = ("item-4", "Pilot", "1002", "Show B")


@pytest.mark.parametrize("module,cls,name", [(emby_watch, "EmbyWatchService", "emby"), (jellyfin_watch, "JellyfinWatchService", "jellyfin")])
@pytest.mark.parametrize("plays,expected", [
    ([(1, HEAT), None, None, (1, HEAT)], [("start", 1, "Heat"), ("stop", 1, "Heat"), ("start", 1, "Heat")]),
    ([(98, HEAT), None, None, (98, ALIEN), None, None],
     [("start", 98, "Heat"), ("stop", 98, "Heat"), ("start", 98, "Alien"), ("stop", 98, "Alien")]),
    ([(98, HEAT), (98, ALIEN), None, None],
     [("start", 98, "Heat"), ("stop", 98, "Heat"), ("start", 98, "Alien"), ("stop", 98, "Alien")]),
    ([(98, PILOT_A), None, None, (98, PILOT_B), None, None],
     [("start", 98, "Show A"), ("stop", 98, "Show A"), ("start", 98, "Show B"), ("stop", 98, "Show B")]),
    ([(98, HEAT), None, None, (98, HEAT), None, None],
     [("start", 98, "Heat"), ("stop", 98, "Heat"), ("start", 98, "Heat"), ("stop", 98, "Heat")]),
], ids=["resume", "next-movie", "direct-switch", "same-episode-number", "rewatch"])
def test_stops_for_missing_sessions_share_the_state_of_their_start(monkeypatch, module, cls, name, plays, expected) -> None:
    monkeypatch.setattr(module, "_server_id", lambda *a, **k: "server")
    monkeypatch.setattr(module, "_cw_update", lambda *a, **k: None)
    monkeypatch.setattr(module, "_cw_update_payload", lambda *a, **k: None)
    monkeypatch.setattr(module, "_enrich_episode_ids", lambda item, sess, ids, *a, **k: ids)
    clock = {"now": 1_793_000_000.0}
    monkeypatch.setattr(module.time, "time", lambda: clock["now"])
    cfg = {name: {"server": "http://media.local", "access_token": "token"}, "scrobble": {"watch": {}, "trakt": {}}}
    sink = RecordingSink()
    service = getattr(module, cls)(dispatcher=Dispatcher([sink], cfg_provider=lambda: cfg), cfg_provider=lambda: cfg, quiet_startup=True)
    service._log = lambda msg, level="INFO": None
    monkeypatch.setattr(service, "_poll_manual_marks", lambda *a, **k: None)
    sessions: list[dict[str, Any]] = []
    monkeypatch.setattr(service, "_current_sessions", lambda _cfg: list(sessions))
    for play in plays:
        sessions[:] = [_item(play[0], *play[1])] if play else []
        service._tick()
        clock["now"] += 20
    assert sink.sent == expected
