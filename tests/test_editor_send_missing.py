# tests/test_editor_send_missing.py
# CrossWatch - Bulk copy checks each account once, from saved state when there is one, and reports what is missing
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest
from fastapi import HTTPException

from api import editorAPI
from services import editor_removal

ARRIVAL = {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}}
DUNE = {"type": "movie", "title": "Dune", "ids": {"tmdb": "438631"}}


@pytest.fixture()
def checks(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
    calls: list[tuple[str, int]] = []
    held = {"SIMKL": {"329865"}, "TRAKT": {"329865", "438631"}}
    monkeypatch.setattr(editorAPI, "load_config", lambda: {})
    monkeypatch.setattr(editorAPI, "_editor_send_targets", lambda *_: [{"provider": "SIMKL", "instance": "default"}, {"provider": "TRAKT", "instance": "default"}])
    monkeypatch.setattr(editorAPI, "_filter_targets_for_request", lambda _cfg, _request, targets: targets)

    def present(_cfg: Any, _feature: str, provider: str, _instance: str, items: list[dict[str, Any]]) -> list[bool]:
        calls.append((provider, len(items)))
        if provider == "PLEX":
            raise RuntimeError("timeout")
        return [item["ids"]["tmdb"] in held[provider] for item in items]

    monkeypatch.setattr(editor_removal, "present_on_account", present)
    return calls


def _check(providers: list[dict[str, Any]], items: list[Any] | None = None) -> dict[str, Any]:
    payload = {"kind": "watchlist", "items": items if items is not None else [dict(ARRIVAL), {"bad": True}, dict(DUNE)], "providers": providers}
    return editorAPI.api_editor_send_missing(payload, request=cast(Any, None))


def test_each_account_is_read_once_and_reports_the_missing_positions(checks: list[tuple[str, int]]) -> None:
    result = _check([{"provider": "SIMKL"}, {"provider": "TRAKT"}])
    assert checks == [("SIMKL", 2), ("TRAKT", 2)]
    assert result["results"] == [
        {"provider": "SIMKL", "instance": "default", "ok": True, "missing": [2], "present": 1},
        {"provider": "TRAKT", "instance": "default", "ok": True, "missing": [], "present": 2},
    ]
    assert result["ok"] is True and result["checked"] == 2


def test_accounts_outside_the_allowed_targets_are_never_read(monkeypatch: pytest.MonkeyPatch, checks: list[tuple[str, int]]) -> None:
    monkeypatch.setattr(editorAPI, "_editor_send_targets", lambda *_: [{"provider": "SIMKL", "instance": "default"}, {"provider": "PLEX", "instance": "default"}])
    result = _check([{"provider": "TRAKT"}, {"provider": "PLEX"}])
    assert checks == [("PLEX", 2)]
    assert result["results"] == [
        {"provider": "TRAKT", "instance": "default", "ok": False, "error": "provider_not_allowed"},
        {"provider": "PLEX", "instance": "default", "ok": False, "error": "live_check_failed"},
    ]
    assert result["ok"] is False


def test_checks_are_bounded(checks: list[tuple[str, int]]) -> None:
    with pytest.raises(HTTPException):
        _check([{"provider": "SIMKL"}], [dict(ARRIVAL)] * (editorAPI.SEND_MISSING_MAX + 1))
    with pytest.raises(HTTPException):
        _check([])
    assert checks == []


def test_presence_is_read_live_from_the_account_and_ignores_server_local_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[str] = []

    def build_index(_config: Any, *, feature: str) -> dict[str, Any]:
        reads.append(feature)
        return {"tmdb:329865": {"type": "movie", "title": "Arrival", "ids": {"tmdb": "329865"}}, "plex:77": {"type": "movie", "title": "Other", "ids": {"plex": "77"}}}

    monkeypatch.setattr(editor_removal, "load_sync_ops", lambda _: SimpleNamespace(build_index=build_index))
    monkeypatch.setattr(editor_removal, "build_provider_config_view", lambda *_: {})
    editor_removal.forget_live_reads("ONLYMISSINGTEST", "default", "watchlist")
    flags = editor_removal.present_on_account({}, "watchlist", "ONLYMISSINGTEST", "default", [dict(ARRIVAL), dict(DUNE), {"type": "movie", "title": "Other", "ids": {"plex": "77"}}])
    assert flags == [True, False, False]
    assert reads == ["watchlist"]


def test_send_names_each_row_that_was_not_added() -> None:
    found = {"type": "episode", "title": "Monster", "season": 1, "episode": 1, "ids": {"tmdb": "1"}, "show_ids": {"tmdb": "9"}, "watched_at": "2025-10-03T10:00:00Z"}
    lost = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "2"}, "watched_at": "2025-10-03T10:00:00Z"}
    done = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "3"}, "watched_at": "2025-10-03T10:00:00Z"}
    key = lambda item: sorted(editorAPI._send_item_keys("history", item))[0]
    result = {"skipped_keys": [key(found)], "unresolved_keys": [key(lost)], "failure_details": {key(lost): {"reason": "provider_unresolved", "hint": "not_found"}}}
    issues = editorAPI._send_issues("history", [found, lost, done], result, [({"type": "movie", "title": "Undated"}, "unknown_watch_date_unsupported")])
    assert [(row["title"], row["status"], row["reason"]) for row in issues] == [("Undated", "excluded", "unknown_watch_date_unsupported"), ("Monster", "skipped", ""), ("Arrival", "unresolved", "not_found")]
    assert editorAPI._send_issues("history", [found], {}, []) == []


def test_presence_comes_from_the_saved_account_state_without_reading_the_provider(monkeypatch: pytest.MonkeyPatch, config_base: Any) -> None:
    from cw_platform.local_db import state as database

    reads: list[str] = []
    monkeypatch.setattr(editorAPI, "_STATE_BASE", config_base)
    monkeypatch.setattr(editor_removal, "load_sync_ops", lambda _: SimpleNamespace(build_index=lambda *_a, **_k: reads.append("live") or {}))
    monkeypatch.setattr(editor_removal, "build_provider_config_view", lambda *_: {})
    database.save_feature_baseline(config_base, provider="SAVEDCHECK", feature="history", items={
        "tmdb:329865@1700000000": {**ARRIVAL, "watched_at": "2023-11-14T22:13:20Z"},
    })
    flags, records = editor_removal.presence_and_records({}, "history", "SAVEDCHECK", "default", [dict(ARRIVAL), dict(DUNE)])
    assert flags == [True, False]
    assert reads == []
    assert list(records) == ["tmdb:329865"]
    assert editor_removal.present_on_account({}, "history", "SAVEDCHECK", "second", [dict(ARRIVAL)]) == [False]
    assert reads == ["live"]
