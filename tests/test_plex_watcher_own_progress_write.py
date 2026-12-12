# tests/test_plex_watcher_own_progress_write.py
# CrossWatch - Plex watcher ignores resume points CrossWatch wrote to Plex
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform.played_writes import note_write
from tests.test_plex_watcher_vanished_session import _psn, _service

DURATION = 6_000_000


@pytest.fixture(autouse=True)
def no_cloud_user_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.plex import watch

    monkeypatch.setattr(watch, "fetch_cloud_home_users", lambda *args, **kwargs: [])
    monkeypatch.setattr(watch, "fetch_cloud_account_users", lambda *args, **kwargs: [])


def _stops(sink: Any) -> list[Any]:
    return [event for event in sink.events if event.action == "stop" or (event.raw or {}).get("_cw_playback_action") == "stop"]


def test_stop_from_own_progress_write_is_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    service, sink, clock, _plex = _service(monkeypatch)
    note_write("plex", "server-1", "71001")
    clock[0] += 20
    service._handle_alert(_psn("3", "stopped", int(DURATION * 0.43), rating_key="71001"))
    assert sink.events == []


def test_stop_without_own_write_still_dispatches(monkeypatch: pytest.MonkeyPatch) -> None:
    service, sink, clock, _plex = _service(monkeypatch)
    note_write("plex", "server-1", "71002")
    service._handle_alert(_psn("4", "stopped", int(DURATION * 0.43), rating_key="71003"))
    assert len(_stops(sink)) == 1


def test_stop_after_old_own_write_still_dispatches(monkeypatch: pytest.MonkeyPatch) -> None:
    service, sink, clock, _plex = _service(monkeypatch)
    note_write("plex", "server-1", "71004")
    clock[0] += 600
    service._handle_alert(_psn("5", "stopped", int(DURATION * 0.43), rating_key="71004"))
    assert len(_stops(sink)) == 1


def test_real_playback_of_written_item_still_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    service, sink, clock, _plex = _service(monkeypatch)
    note_write("plex", "server-1", "71005")
    service._handle_alert(_psn("6", "playing", int(DURATION * 0.40), rating_key="71005"))
    clock[0] += 30
    service._handle_alert(_psn("6", "stopped", int(DURATION * 0.43), rating_key="71005"))
    assert [event.action for event in sink.events][0] == "start"
    assert len(_stops(sink)) == 1


def test_timeline_progress_notes_write_before_posting(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.plex import _progress

    order: list[str] = []
    monkeypatch.setattr(_progress, "note_write", lambda provider, scope, item: order.append(f"note:{provider}:{scope}:{item}"))
    srv = SimpleNamespace(
        machineIdentifier="server-1",
        _session=SimpleNamespace(post=lambda *a, **k: None),
        query=lambda path, **kwargs: order.append(f"post:{path}"),
    )
    _progress._timeline_progress(SimpleNamespace(cfg=SimpleNamespace(client_id="cid")), srv, "71006", 1000, DURATION)
    assert order == ["note:plex:server-1:71006", "post:/:/timeline"]
