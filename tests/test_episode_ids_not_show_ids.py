# tests/test_episode_ids_not_show_ids.py
# CrossWatch - Tautulli and Plex title matches keep show IDs out of episode IDs
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace as NS
from typing import Any

import pytest

from providers.sync.plex import _common as common
from providers.sync.tautulli import _common as tautulli_common
from providers.sync.tautulli import _history as tautulli


def _tautulli(rows: list[dict[str, Any]], metadata: dict[str, dict[str, Any]]) -> NS:
    def call(cmd: str, **params: Any) -> Any:
        if cmd == "get_history":
            return {"data": [] if params.get("start", 0) else list(rows), "recordsFiltered": len(rows)}
        if cmd == "get_metadata":
            return metadata.get(str(params.get("rating_key")))
        if cmd == "server_status":
            return {"connected": True}
        return None

    return NS(client=NS(call=call), cfg={"tautulli": {"history": {}}})


@pytest.fixture
def scoped(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tautulli_common, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_KEY", "TAUTULLI-CROSSWATCH")


def _episode_row(**over: Any) -> dict[str, Any]:
    row = {"media_type": "episode", "title": "Pilot", "rating_key": "600", "grandparent_rating_key": "601",
           "grandparent_title": "Show", "guid": "plex://episode/bbb222", "parent_media_index": 1,
           "media_index": 3, "date": 1704067200, "watched_status": 1}
    row.update(over)
    return row


def test_tautulli_episode_keeps_its_own_ids(scoped):
    meta = {"600": {"media_type": "episode", "rating_key": "600", "grandparent_rating_key": "601",
                    "guid": "plex://episode/bbb222", "parent_guid": "plex://season/sss",
                    "grandparent_guid": "plex://show/ccc333",
                    "guids": ["imdb://tt0000002", "tmdb://2", "tvdb://2"], "parent_guids": ["tvdb://9"],
                    "grandparent_guids": ["imdb://tt0000001", "tmdb://1", "tvdb://1"]}}
    out = tautulli.build_index(_tautulli([_episode_row()], meta))

    assert list(out) == ["tmdb:1#s01e03"]
    item = out["tmdb:1#s01e03"]
    assert item["ids"] == {"plex": "600", "guid": "plex://episode/bbb222",
                           "imdb": "tt0000002", "tmdb": "2", "tvdb": "2"}
    assert {k: item["show_ids"][k] for k in ("imdb", "tmdb", "tvdb")} == {"imdb": "tt0000001", "tmdb": "1", "tvdb": "1"}


def test_tautulli_legacy_agent_episode_guid_stays_a_show_id(scoped):
    row = _episode_row(guid="com.plexapp.agents.thetvdb://75805/1/3?lang=en")
    out = tautulli.build_index(_tautulli([row], {}))

    item = next(iter(out.values()))
    assert item["show_ids"]["tvdb"] == "75805"
    assert item["ids"] == {"plex": "600"}


@pytest.fixture
def plex(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    searches: list[Any] = []
    monkeypatch.setattr(common, "hydrate_external_ids", lambda *a: {})
    monkeypatch.setattr(common, "_hydrate_show_ids_from_episode_rk", lambda *a: {})
    monkeypatch.setattr(common, "plex_context", lambda: {"baseurl": "http://plex", "token": "token", "account_token": "token"})

    def discover(*a: Any, **kw: Any) -> dict[str, Any]:
        searches.append(a)
        return {"type": "show", "title": "Stargate Universe", "ratingKey": "discover-show",
                "guid": "plex://show/ddd444", "Guid": [{"id": "tmdb://5148"}, {"id": "tvdb://83237"}]}

    monkeypatch.setattr(common, "_discover_search_title", discover)
    return searches


def _plex_row() -> NS:
    return NS(type="episode", ratingKey="700", grandparentRatingKey="701", title="Air", parentIndex=1, index=1,
              grandparentTitle="Stargate Universe", grandparentGuid="", viewedAt=1664057618, accountID=17)


def test_plex_show_title_match_fills_only_show_ids(plex):
    item = common.minimal_from_history_row(_plex_row(), allow_discover=True, memo={})

    assert plex
    assert item["show_ids"]["tmdb"] == "5148"
    assert item["show_ids"]["tvdb"] == "83237"
    assert item["show_ids"].get("plex") != "discover-show"
    assert not {"tmdb", "tvdb", "imdb"} & set(item["ids"])
    assert not str(item["ids"].get("guid") or "").startswith("plex://show/")


def test_plex_memo_with_show_ids_in_episode_ids_is_cleaned(plex):
    memo: dict[str, Any] = {}
    row = _plex_row()
    common.minimal_from_history_row(row, allow_discover=True, memo=memo)
    key = next(iter(memo))
    memo[key]["ids"].update(guid="plex://show/ddd444", tmdb="5148", tvdb="83237")

    item = common.minimal_from_history_row(row, allow_discover=True, memo=memo)

    assert not {"tmdb", "tvdb", "guid"} & set(item["ids"])
    assert item["show_ids"]["tmdb"] == "5148"
