# tests/test_tautulli_history_plex_lookup.py
# CrossWatch - Tautulli history plays of removed Plex items resolve through Plex or are dropped
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
import requests

from cw_platform import capture_mode
from providers.sync.plex import _recovery as plex_recovery
from providers.sync.tautulli import _common as tautulli_common
from providers.sync.tautulli import _history as history


WATCHED_AT = 1704067200


def _movie(**over: Any) -> dict[str, Any]:
    row = {
        "media_type": "movie",
        "title": "Removed movie",
        "year": 2020,
        "rating_key": "500",
        "guid": "plex://movie/aaa111",
        "date": WATCHED_AT,
        "watched_status": 1,
    }
    row.update(over)
    return row


def _episode(**over: Any) -> dict[str, Any]:
    row = {
        "media_type": "episode",
        "title": "Removed episode",
        "rating_key": "600",
        "grandparent_rating_key": "601",
        "grandparent_title": "Removed show",
        "guid": "plex://episode/bbb222",
        "parent_media_index": 1,
        "media_index": 3,
        "date": WATCHED_AT,
        "watched_status": 1,
    }
    row.update(over)
    return row


def _adapter(rows: list[dict[str, Any]], *, token: str = "tok", connected: bool = True) -> SimpleNamespace:
    calls: list[tuple[str, dict[str, Any]]] = []

    def call(cmd: str, **params: Any) -> Any:
        calls.append((cmd, params))
        if cmd == "get_history":
            if params.get("start", 0):
                return {"data": [], "recordsFiltered": len(rows)}
            return {"data": list(rows), "recordsFiltered": len(rows)}
        if cmd == "server_status":
            return {"connected": connected}
        return None

    cfg: dict[str, Any] = {"tautulli": {"history": {}}}
    if token:
        cfg["plex"] = {"account_token": token}
    return SimpleNamespace(client=SimpleNamespace(call=call), cfg=cfg, calls=calls)


@pytest.fixture
def lookups(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    seen: list[tuple[str, str]] = []
    found = {
        ("movie", "plex://movie/aaa111"): {"tmdb": "11"},
        ("episode", "plex://episode/bbb222"): {"tvdb": "22"},
    }

    def resolver(token: str):
        assert token == "tok"

        def resolve(kind: str, guid: str) -> dict[str, str]:
            seen.append((kind, guid))
            return dict(found.get((kind, guid), {}))

        return resolve

    monkeypatch.setattr(plex_recovery, "guid_resolver", resolver)
    return seen


@pytest.fixture
def scoped(tmp_path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(tautulli_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "TAUTULLI-CROSSWATCH")
    return tmp_path / "tautulli_dead_keys.TAUTULLI-CROSSWATCH.json"


def _metadata_calls(adapter: SimpleNamespace) -> list[str]:
    return [p["rating_key"] for cmd, p in adapter.calls if cmd == "get_metadata"]


def test_removed_items_resolve_through_plex(lookups):
    out = history.build_index(_adapter([_movie(), _episode()]))

    by_type = {item["type"]: item for item in out.values()}
    assert by_type["movie"]["ids"]["tmdb"] == "11"
    assert by_type["episode"]["show_ids"]["tvdb"] == "22"
    assert by_type["episode"]["ids"] == {"plex": "600", "guid": "plex://episode/bbb222"}
    assert lookups == [("movie", "plex://movie/aaa111"), ("episode", "plex://episode/bbb222")]


def test_plays_without_ids_are_dropped(lookups):
    rows = [_movie(guid="plex://movie/unknown"), _episode(guid="", grandparent_guid="")]
    assert history.build_index(_adapter(rows)) == {}


def test_without_plex_account_nothing_is_looked_up(lookups):
    assert history.build_index(_adapter([_movie()], token="")) == {}
    assert lookups == []


def test_rejected_plex_token_stops_lookups(monkeypatch: pytest.MonkeyPatch):
    tried: list[str] = []

    def resolver(token: str):
        tried.append(token)
        raise PermissionError("Plex rejected the account token.")

    monkeypatch.setattr(plex_recovery, "guid_resolver", resolver)
    assert history.build_index(_adapter([_movie(), _movie(rating_key="501", guid="plex://movie/ccc")])) == {}
    assert tried == ["tok"]


def test_plex_lookup_transport_error_fails_the_read(monkeypatch: pytest.MonkeyPatch):
    def resolver(token: str):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(plex_recovery, "guid_resolver", resolver)
    with pytest.raises(RuntimeError, match="tautulli_history_plex_lookup_failed"):
        history.build_index(_adapter([_movie()]))


def test_live_tv_is_skipped(lookups):
    rows = [_movie(live=1), _movie(rating_key="502", guid="tv.plex.xmltv://abc")]
    assert history.build_index(_adapter(rows)) == {}
    assert lookups == []


def test_dead_keys_are_confirmed_on_a_second_run_then_skipped(lookups, scoped):
    first = _adapter([_movie(), _episode()])
    history.build_index(first)
    assert _metadata_calls(first) == ["500", "600", "601"]
    assert json.loads(scoped.read_text("utf-8")) == {"version": 1, "keys": [], "pending": ["500", "600", "601"]}

    second = _adapter([_movie(), _episode()])
    history.build_index(second)
    assert _metadata_calls(second) == ["500", "600", "601"]
    assert json.loads(scoped.read_text("utf-8")) == {"version": 1, "keys": ["500", "600", "601"], "pending": []}

    third = _adapter([_movie(), _episode()])
    out = history.build_index(third)
    assert [cmd for cmd, _ in third.calls] == ["get_history"]
    assert len(out) == 2


def test_key_missing_during_a_plex_restart_is_never_marked_dead(lookups, scoped):
    history.build_index(_adapter([_movie()]))
    assert json.loads(scoped.read_text("utf-8"))["pending"] == ["500"]

    back = _adapter([_movie()])
    real = back.client.call
    back.client.call = lambda cmd, **p: {"guids": ["tmdb://11"]} if cmd == "get_metadata" else real(cmd, **p)
    history.build_index(back)
    assert json.loads(scoped.read_text("utf-8")) == {"version": 1, "keys": [], "pending": []}


def test_dead_keys_are_not_saved_while_plex_is_disconnected(lookups, scoped):
    history.build_index(_adapter([_movie()], connected=False))
    assert not scoped.exists()


def test_pending_key_is_not_confirmed_while_plex_is_disconnected(lookups, scoped):
    scoped.write_text(json.dumps({"version": 1, "keys": [], "pending": ["500"]}), "utf-8")
    history.build_index(_adapter([_movie()], connected=False))
    assert json.loads(scoped.read_text("utf-8")) == {"version": 1, "keys": [], "pending": ["500"]}


def test_dead_keys_no_longer_in_history_are_pruned(lookups, scoped):
    scoped.write_text(json.dumps({"version": 1, "keys": ["500", "999"]}), "utf-8")
    adapter = _adapter([_movie()])
    history.build_index(adapter)
    assert _metadata_calls(adapter) == []
    assert json.loads(scoped.read_text("utf-8")) == {"version": 1, "keys": ["500"], "pending": []}


def test_unreadable_dead_keys_file_reads_as_empty(lookups, scoped):
    scoped.write_text("{not json", "utf-8")
    adapter = _adapter([_movie()])
    assert len(history.build_index(adapter)) == 1
    assert _metadata_calls(adapter) == ["500"]


def test_without_pair_scope_no_state_is_written(lookups, tmp_path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(tautulli_common, "STATE_DIR", tmp_path)
    for key in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        monkeypatch.delenv(key, raising=False)
    adapter = _adapter([_movie()])
    history.build_index(adapter)
    assert list(tmp_path.iterdir()) == []
    assert "server_status" not in [cmd for cmd, _ in adapter.calls]


def test_capture_keeps_plex_lookups_in_capture_mode(monkeypatch: pytest.MonkeyPatch, scoped):
    active: list[bool] = []

    def resolver(token: str):
        def resolve(kind: str, guid: str) -> dict[str, str]:
            active.append(capture_mode.active("PLEX"))
            return {"tmdb": "11"}

        return resolve

    monkeypatch.setattr(plex_recovery, "guid_resolver", resolver)
    with capture_mode.capture("TAUTULLI", feature="history"):
        out = history.build_index(_adapter([_movie()]))
    assert len(out) == 1
    assert active == [True]
    assert not scoped.exists()


def test_plex_lookups_outside_capture_are_not_in_capture_mode(monkeypatch: pytest.MonkeyPatch):
    active: list[bool] = []

    def resolver(token: str):
        def resolve(kind: str, guid: str) -> dict[str, str]:
            active.append(capture_mode.active("PLEX"))
            return {"tmdb": "11"}

        return resolve

    monkeypatch.setattr(plex_recovery, "guid_resolver", resolver)
    history.build_index(_adapter([_movie()]))
    assert active == [False]


def test_plex_token_from_another_plex_connection_is_used(lookups):
    adapter = _adapter([_movie()], token="")
    adapter.cfg["plex"] = {"account_token": "", "instances": {"second": {"account_token": "tok"}}}

    out = history.build_index(adapter)

    assert [item["ids"]["tmdb"] for item in out.values()] == ["11"]


def test_missing_plex_account_is_logged_once(lookups, monkeypatch: pytest.MonkeyPatch):
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(history, "_log", lambda msg, **fields: events.append((msg, fields)))

    history.build_index(_adapter([_movie(), _movie(rating_key="501", guid="plex://movie/ccc")], token=""))

    assert [fields.get("reason") for msg, fields in events if msg == "plex_lookup_off"] == ["no_plex_account"]


def test_episode_without_numbers_is_skipped_before_any_lookup(lookups):
    adapter = _adapter([_episode(parent_media_index=None, media_index=None)])

    assert history.build_index(adapter) == {}
    assert _metadata_calls(adapter) == []
    assert lookups == []


@pytest.mark.parametrize(("season", "episode"), [(0, 3), ("0", "3"), (1, 0)])
def test_specials_and_episode_zero_are_kept(lookups, season, episode):
    row = _episode(guid="plex://episode/bbb222", parent_media_index=season, media_index=episode)

    out = history.build_index(_adapter([row]))

    assert [(item["season"], item["episode"]) for item in out.values()] == [(int(season), int(episode))]
