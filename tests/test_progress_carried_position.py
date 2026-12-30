# tests/test_progress_carried_position.py
# CrossWatch - A new resume point is never mixed with the position of the previous sync.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from cw_platform.orchestrator import _pairs_oneway as oneway
from cw_platform.orchestrator import _pairs_twoway as twoway
from cw_platform.orchestrator._planner import diff_progress

KEY = "tmdb:550"
MOVIE = {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}}
SAVED = {**MOVIE, "progress_ms": 2_700_000, "progress_percent": 50.0, "duration_ms": 5_400_000, "progress_at": "2026-12-01T20:00:00Z"}
NEWER = "2026-12-02T20:00:00Z"

both = pytest.mark.parametrize("pairs", [oneway, twoway])


def filled(pairs: Any, row: dict[str, Any], feature: str = "progress") -> dict[str, Any]:
    return pairs._enrich_index_payload({KEY: {**MOVIE, **row}}, {KEY: SAVED}, feature)[KEY]


@both
def test_a_new_percentage_is_planned_after_a_position_was_saved(pairs: Any) -> None:
    source = filled(pairs, {"progress_percent": 70.0, "progress_at": NEWER})
    assert "progress_ms" not in source
    assert (source["progress_percent"], source["duration_ms"]) == (70.0, 5_400_000)
    planned = diff_progress({KEY: source}, {KEY: SAVED})[0]
    assert [(i["progress_percent"], i.get("progress_ms")) for i in planned] == [(70.0, None)]


@both
def test_a_new_position_drops_the_old_percentage(pairs: Any) -> None:
    row = filled(pairs, {"progress_ms": 3_780_000, "progress_at": NEWER})
    assert (row["progress_ms"], row.get("progress_percent")) == (3_780_000, None)


@both
def test_a_row_without_any_position_keeps_the_saved_one(pairs: Any) -> None:
    row = filled(pairs, {})
    assert (row["progress_ms"], row["progress_percent"]) == (2_700_000, 50.0)


@both
def test_other_features_keep_every_saved_field(pairs: Any) -> None:
    assert filled(pairs, {"progress_percent": 70.0}, "history")["progress_ms"] == 2_700_000
