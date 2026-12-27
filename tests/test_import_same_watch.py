# tests/test_import_same_watch.py
# CrossWatch - Import same-watch tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from cw_platform.modules_registry import load_sync_ops
from cw_platform.provider_instances import build_provider_config_view
from providers.scrobble import routes
from services import importer


def _tracker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, hours: int = 12) -> dict[str, Any]:
    monkeypatch.setattr(routes, "tracker_rewatch_window_seconds", lambda cfg=None: hours * 3600)
    cfg = {"crosswatch": {"connected": True, "enabled": True, "root_dir": str(tmp_path / "cw")}}
    view = dict(build_provider_config_view(cfg, "CROSSWATCH", "default"))
    view["_cw_history_rewatches"] = True
    ops = load_sync_ops("CROSSWATCH")
    assert ops is not None
    ops.add(view, [{"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"},
                    "watched_at": "2026-01-01T20:00:00Z"}], feature="history")
    return cfg


def _row(title: str, tmdb: str, watched_at: str) -> dict[str, Any]:
    return {"feature": "history", "item": {"type": "movie", "title": title, "year": 1995, "ids": {"tmdb": tmdb},
                                           "watched_at": watched_at}}


def _shape(cfg: dict[str, Any]) -> dict[str, dict[str, Any]]:
    rows = importer._shape_rows([
        _row("Heat", "949", "2026-01-01T20:07:00Z"),
        _row("Heat", "949", "2026-01-04T20:00:00Z"),
        _row("Ronin", "8195", "2026-01-02T20:00:00Z"),
        _row("Ronin", "8195", "2026-01-02T20:03:00Z"),
    ], cfg, "default", "trakt")
    return {f"{row['title']}@{row['item']['watched_at']}": row for row in rows}


def test_only_plays_near_a_tracker_play_are_same_watch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _shape(_tracker(tmp_path, monkeypatch))

    near = rows["Heat@2026-01-01T20:07:00Z"]
    assert (near["status"], near["reason"], near["default_included"], near["importable"]) == ("same_watch", "same_watch", False, True)
    assert rows["Heat@2026-01-04T20:00:00Z"]["status"] == "ready"
    assert rows["Ronin@2026-01-02T20:00:00Z"]["status"] == "ready"
    assert rows["Ronin@2026-01-02T20:03:00Z"]["status"] == "ready"
    assert importer._summary(rows.values())["by_status"]["same_watch"] == 1


def test_rewatch_window_off_keeps_exact_matching(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = _shape(_tracker(tmp_path, monkeypatch, hours=0))

    assert {row["status"] for row in rows.values()} == {"ready"}


def test_same_watch_rows_import_only_when_existing_rows_are_included(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _tracker(tmp_path, monkeypatch)
    monkeypatch.setattr(importer, "load_config", lambda: cfg)
    rows = [dict(row, id=str(i)) for i, row in enumerate(_shape(cfg).values())]
    importer._PREVIEWS.clear()
    importer._PREVIEWS["same0001"] = {"created_at": importer.time.time(), "owner": "local", "rows": rows}
    try:
        first = importer.api_import_commit(importer.ImportCommitRequest(import_id="same0001"))
        assert first["applied"] == 3
        stored = importer._existing_keys(cfg, "default")["history"]
        assert sorted(item["watched_at"] for item in stored.values()) == [
            "2026-01-01T20:00:00Z", "2026-01-02T20:00:00Z", "2026-01-02T20:03:00Z", "2026-01-04T20:00:00Z"]

        opted = importer.api_import_commit(importer.ImportCommitRequest(
            import_id="same0001", status="same_watch", include_existing=True))
        assert opted["applied"] == 1
        stored = importer._existing_keys(cfg, "default")["history"]
        assert len(stored) == 5
    finally:
        importer._PREVIEWS.clear()


def test_disconnected_tracker_is_not_checked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _tracker(tmp_path, monkeypatch)
    cfg["crosswatch"]["connected"] = False

    assert {row["status"] for row in _shape(cfg).values()} == {"ready"}
