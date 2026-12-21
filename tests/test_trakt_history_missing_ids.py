# tests/test_trakt_history_missing_ids.py
# CrossWatch - Trakt history adds without usable ids stay unresolved per item
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace

from cw_platform.id_map import canonical_key
from cw_platform.orchestrator import _applier
from providers.sync.trakt import _history as trakt_history


def _plex_only_episode(rating_key: int) -> dict:
    return {
        "type": "episode",
        "ids": {"plex": str(rating_key)},
        "series_title": "Removed Show",
        "season": 1,
        "episode": rating_key % 10 + 1,
        "watched_at": "2026-01-02T03:04:05Z",
    }


def _plex_only_movie(rating_key: int) -> dict:
    return {"type": "movie", "ids": {"plex": str(rating_key)}, "title": "Removed Movie", "watched_at": "2026-01-02T03:04:05Z"}


def test_missing_ids_rows_keep_their_own_source_key() -> None:
    items = [_plex_only_episode(48595), _plex_only_episode(48596), _plex_only_movie(49269), _plex_only_movie(49272)]

    body, unresolved, *_ = trakt_history._batch_add(SimpleNamespace(config={}), items)

    assert not body.get("movies") and not body.get("shows") and not body.get("episodes")
    assert [row["hint"] for row in unresolved] == ["episode scope or ids missing"] * 2 + ["missing ids"] * 2
    assert [row["key"] for row in unresolved] == [canonical_key(it) for it in items]


def test_empty_payload_reports_every_missing_ids_item(monkeypatch) -> None:
    items = [_plex_only_episode(rk) for rk in range(48590, 48600)] + [_plex_only_movie(49269)]
    monkeypatch.setattr(trakt_history, "headers_for_adapter", lambda adapter: {})
    monkeypatch.setattr(trakt_history, "_apply_simkl_resolution", lambda adapter, rows: (list(rows), []))
    adapter = SimpleNamespace(config={}, client=SimpleNamespace(session=None))

    result = trakt_history.add(adapter, items)

    assert result["count"] == 0
    assert sorted(result["unresolved_keys"]) == sorted(canonical_key(it) for it in items)
    assert len(result["unresolved"]) == len(items)

    counted = _applier._normalize(result, items, "apply:add", dst="TRAKT", feature="history", emit=lambda *a, **k: None, persist=False)

    assert counted["unresolved"] == len(items)
    assert counted["skipped"] == 0
    assert counted["skipped_inferred"] == 0
