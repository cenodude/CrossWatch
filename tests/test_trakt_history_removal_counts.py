# tests/test_trakt_history_removal_counts.py
# CrossWatch - Trakt removals of a title with more plays than CrossWatch knows
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform import manual_mode
from providers.sync.trakt import _history


@pytest.mark.parametrize("manual,titles,deleted,confirmed", [
    (True, 1, 1, True), (True, 1, 3, True), (True, 1, 0, False), (True, 2, 1, False),
    (False, 1, 1, True), (False, 1, 3, False), (False, 2, 5, False), (False, 2, 2, True),
])
def test_a_title_removal_is_confirmed_when_trakt_deletes_every_play(monkeypatch: pytest.MonkeyPatch, manual: bool, titles: int, deleted: int, confirmed: bool) -> None:
    items = [{"type": "movie", "ids": {"tmdb": str(550 + n)}} for n in range(titles)]
    monkeypatch.setattr(_history, "_batch_remove", lambda _adapter, part: (
        {"movies": [{"ids": {"tmdb": 550 + n}} for n in range(titles)]}, [], [f"tmdb:{550 + n}" for n in range(titles)], list(part), {}))
    monkeypatch.setattr(_history, "request_with_retries", lambda *a, **kw: SimpleNamespace(
        status_code=200, text="", json=lambda: {"deleted": {"movies": deleted, "episodes": 0}, "not_found": {"movies": []}}))
    monkeypatch.setattr(_history, "_cache_remove_source_items", lambda *a, **kw: None)
    monkeypatch.setattr(_history, "_cache_remove_event_keys", lambda *a, **kw: None)
    unresolved: list[dict[str, Any]] = []
    keys: list[str] = []

    with manual_mode.manual("TRAKT" if manual else "SIMKL"):
        _history._remove_by_coordinates(SimpleNamespace(), items, sess=None, headers={}, timeout=10, retries=1, chunk_size=100,
                                        unresolved=unresolved, confirmed_keys=keys)

    assert bool(keys) is confirmed
    assert bool(unresolved) is not confirmed
