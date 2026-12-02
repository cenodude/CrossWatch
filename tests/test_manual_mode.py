# tests/test_manual_mode.py
# CrossWatch - Only Quick add, the Hub and the Editor switch manual mode on
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
from typing import Any

import pytest

from api import editorAPI, manualAPI
from cw_platform import capture_mode, manual_mode
from services import editor_removal


def test_manual_mode_belongs_to_one_account_and_one_action() -> None:
    assert not manual_mode.active("TRAKT")
    with manual_mode.manual("trakt", "P01", "history"):
        assert manual_mode.active("TRAKT") and not manual_mode.active("SIMKL")
        assert manual_mode.current() == manual_mode.ManualScope("TRAKT", "P01", "history")
        seen: list[bool] = []
        other = threading.Thread(target=lambda: seen.append(manual_mode.active("TRAKT")))
        other.start()
        other.join()
        assert seen == [False]
    assert not manual_mode.active("TRAKT")


def test_captures_and_syncs_do_not_switch_it_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CW_PAIR_KEY", "pair")
    with capture_mode.capture("TRAKT"):
        assert not manual_mode.active("TRAKT")


class Ops:
    def __init__(self) -> None:
        self.seen: list[Any] = []

    def capabilities(self) -> dict[str, Any]:
        return {"history": {}, "ratings": {}, "watchlist": {}}

    def features(self) -> dict[str, bool]:
        return {"history": True, "ratings": True, "watchlist": True}

    def add(self, _cfg: Any, items: list[dict[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        self.seen.append(manual_mode.current())
        return {"ok": True, "count": len(items)}


def test_quick_add_switches_it_on(monkeypatch: pytest.MonkeyPatch) -> None:
    ops = Ops()
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda _provider: ops)
    monkeypatch.setattr(manualAPI, "_manual_history_targets", lambda *_a, **_k: [])
    monkeypatch.setattr(manualAPI, "_title_targets", lambda *_a, **_k: [{"provider": "TRAKT", "instance": "P01", "history_enabled": True, "watchlist_enabled": True}])
    monkeypatch.setattr(manualAPI, "_manual_external_ids", lambda *_a: {"tmdb": 550})
    monkeypatch.setattr(manualAPI, "_remember_sent", lambda *_a, **_k: None)
    monkeypatch.setattr(manualAPI, "request_user", lambda _request: None)
    monkeypatch.setattr(manualAPI, "build_provider_config_view", lambda *_a: {})
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda: {})
    manualAPI.api_manual_watched({"request_id": "r-manual-mode", "item": {"type": "movie", "tmdb": 550, "title": "Fight Club"}, "date_mode": "today",
                                  "providers": [{"provider": "TRAKT", "instance": "P01"}], "actions": {"history": True, "watchlist": True}}, None)
    assert [(scope.provider, scope.instance, scope.feature) for scope in ops.seen] == [("TRAKT", "P01", "history"), ("TRAKT", "P01", "watchlist")]
    assert manual_mode.current() is None


def test_editor_removal_switches_it_on(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(editor_removal, "load_sync_ops", lambda _provider: Ops())
    monkeypatch.setattr(editor_removal, "_can_remove", lambda *_a, **_k: True)
    monkeypatch.setattr(editor_removal, "_prune_local", lambda *_a: None)
    monkeypatch.setattr(editor_removal, "apply_remove", lambda **_k: seen.append(manual_mode.current()) or {"ok": True, "confirmed": 1, "confirmed_keys": ["tmdb:550"]})
    item = {"type": "movie", "ids": {"tmdb": "550"}}
    editor_removal._remove_direct_target({}, "ratings", ("PUBLICMETADB", "P01"), [("tmdb:550", item)])
    assert [(scope.provider, scope.instance, scope.feature) for scope in seen] == [("PUBLICMETADB", "P01", "ratings")]
    assert manual_mode.current() is None


def test_only_manual_actions_open_the_gate() -> None:
    from pathlib import Path

    root = Path(editorAPI.__file__).resolve().parents[1]
    openers = {path.relative_to(root).as_posix() for folder in ("api", "services", "cw_platform", "providers")
               for path in (root / folder).rglob("*.py") if "tests" not in path.parts and "manual_mode.manual(" in path.read_text("utf-8")}
    assert openers == {"api/editorAPI.py", "api/manualAPI.py", "services/editor_removal.py"}
