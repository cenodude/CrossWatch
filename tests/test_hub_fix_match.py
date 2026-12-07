# tests/test_hub_fix_match.py
# CrossWatch - Fix the match of a Hub title on one account
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from typing import Any

import pytest
from fastapi import HTTPException

from api import editorAPI
from services import hub_fix_match

FIRST = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "1"}, "watched_at": "2026-01-02T20:00:00Z"}
SECOND = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "1"}, "watched_at": "2026-03-04T20:00:00Z"}
OTHER = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}, "watched_at": "2026-02-01T20:00:00Z"}
ITEMS = {"tmdb:1@2026-01-02T20:00:00Z": FIRST, "tmdb:1@2026-03-04T20:00:00Z": SECOND, "tmdb:949@2026-02-01T20:00:00Z": OTHER}
HUB_ROW = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "1"}}


@pytest.fixture()
def saved(monkeypatch):
    calls = []
    monkeypatch.setattr(hub_fix_match, "_provider_items", lambda *_args: dict(ITEMS))
    monkeypatch.setattr(editorAPI, "_require_instance_scope", lambda *_args: None)
    monkeypatch.setattr(editorAPI, "_save_policy_manual_batch", lambda edits, **kwargs: calls.append((edits, kwargs)))
    return calls


def test_locate_returns_the_newest_record_of_the_title(saved):
    found = hub_fix_match.locate({}, None, "PLEX", "default", "history", HUB_ROW)
    assert (found["key"], found["count"]) == ("tmdb:1@2026-03-04T20:00:00Z", 2)
    with pytest.raises(HTTPException) as missing:
        hub_fix_match.locate({}, None, "PLEX", "default", "history", {"type": "movie", "title": "Dune", "ids": {"tmdb": "438631"}})
    assert missing.value.status_code == 404


def test_save_fixes_every_play_for_every_sync(saved):
    corrected = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}}
    assert hub_fix_match.save({}, None, "PLEX", "default", "history", HUB_ROW, corrected) == {"ok": True, "count": 2, "applied": True}
    (edits, kwargs), = saved
    (feature, provider, adds, blocks, instance), = edits
    assert (feature, provider, instance, kwargs["pair_id"]) == ("history", "PLEX", "default", "")
    assert list(adds) == ["tmdb:329865"]
    assert adds["tmdb:329865"]["ids"] == {"tmdb": "329865"} and adds["tmdb:329865"]["watched_at"] == "2026-03-04T20:00:00Z"
    assert sorted(blocks) == ["tmdb:1@2026-01-02T20:00:00Z", "tmdb:1@2026-03-04T20:00:00Z"]
    records = kwargs["mappings"][("history", "PLEX", "default")]
    assert {record["original_key"] for record in records.values()} == {"tmdb:1@2026-03-04T20:00:00Z"}
    assert all(record["origin"] == "hub" for record in records.values())


def test_unknown_features_are_refused(saved):
    with pytest.raises(HTTPException):
        hub_fix_match.locate({}, None, "PLEX", "default", "progress", HUB_ROW)


def test_event_plays_keep_one_correction_per_play(saved, monkeypatch):
    events = {"tmdb:1@1767384000": FIRST, "tmdb:1@1772654400": SECOND}
    monkeypatch.setattr(hub_fix_match, "_provider_items", lambda *_args: dict(events))
    corrected = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}}
    result = hub_fix_match.save({}, None, "PLEX", "default", "history", HUB_ROW, corrected)
    assert isinstance(result, dict) and result["count"] == 2
    (edits, _kwargs), = saved
    adds = edits[0][2]
    assert len(adds) == 2 and all("@" in key for key in adds)


def test_crosswatch_records_are_fixed_in_the_tracker_database(tmp_path, monkeypatch):
    from api import trackerAPI
    from cw_platform.tracker_store import TrackerStore

    root = tmp_path / ".cw_provider"
    TrackerStore(root).write_state("history", {"tmdb:1@2026-01-02T20:00:00Z": FIRST, "tmdb:1@2026-03-04T20:00:00Z": SECOND, "tmdb:949@2026-02-01T20:00:00Z": OTHER})
    monkeypatch.setattr(trackerAPI, "load_config", lambda: {"crosswatch": {"root_dir": str(root)}})
    monkeypatch.setattr(trackerAPI, "_sync_running", lambda: False)
    monkeypatch.setattr(editorAPI, "_require_instance_scope", lambda *_args: None)
    found = hub_fix_match.locate({}, None, "CROSSWATCH", "default", "history", HUB_ROW)
    assert found["count"] == 2
    corrected = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}}
    result = hub_fix_match.save({}, None, "CROSSWATCH", "default", "history", HUB_ROW, corrected)
    assert isinstance(result, dict) and result["ok"] is True and result["count"] == 2
    state = TrackerStore(root).read_state("history")
    assert state is not None
    items = state.raw["items"]
    assert sorted(str((item.get("ids") or {}).get("tmdb")) for item in items.values()) == ["329865", "329865", "949"]


def test_hub_fix_searches_the_own_catalog_of_the_account(monkeypatch):
    from services import editor_mapping, interactive_sync_catalogs

    cfg = {"simkl": {"access_token": "t", "client_id": "c"}, "tmdb": {"api_key": "k"}}
    monkeypatch.setattr(editorAPI, "load_config", lambda: cfg)
    monkeypatch.setattr(editorAPI, "_require_instance_scope", lambda *_args: None)
    monkeypatch.setattr(editor_mapping, "request_user", lambda _request: None)
    monkeypatch.setattr(editor_mapping, "require_mapping_pair", lambda *_args: None)
    monkeypatch.setattr(interactive_sync_catalogs, "provider_block", lambda config, provider, _instance: dict(config.get(provider.lower()) or {}))
    def ask(provider: str) -> Any:
        return editor_mapping.handle_mapping(editor_mapping.MappingRequest(provider=provider, feature="history", key="k", original=HUB_ROW, action="catalogs"), None)
    assert [row["id"] for row in ask("SIMKL")["catalogs"]] == ["destination", "tmdb"]
    assert [row["id"] for row in ask("CROSSWATCH")["catalogs"]] == ["tmdb"]


def test_a_fix_can_be_saved_for_one_sync_pair_only(saved, monkeypatch):
    from services import editor_mapping

    pairs = [{"id": "p1", "source": "TRAKT", "target": "PLEX", "features": {"history": {}}}, {"id": "p2", "source": "TRAKT", "target": "SIMKL", "features": {"history": {}}}]
    cfg = {"pairs": pairs}
    monkeypatch.setattr(editor_mapping, "request_user", lambda _request: None)
    monkeypatch.setattr(editor_mapping, "user_can_access_pair", lambda *_args: True)
    found = hub_fix_match.locate(cfg, None, "PLEX", "default", "history", HUB_ROW)
    assert [(pair["id"], pair["source"]["provider"], pair["target"]["provider"]) for pair in found["pairs"]] == [("p1", "TRAKT", "PLEX")]
    corrected = {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}}
    hub_fix_match.save(cfg, None, "PLEX", "default", "history", HUB_ROW, corrected, "p1")
    assert saved[-1][1]["pair_id"] == "p1"
    with pytest.raises(HTTPException):
        hub_fix_match.save(cfg, None, "PLEX", "default", "history", HUB_ROW, corrected, "p2")


def test_a_fix_for_missing_titles_is_saved_in_one_go_on_each_sync_that_sends_to_the_account(saved, monkeypatch):
    from services import editor_mapping

    pairs = [{"id": "p1", "source": "TRAKT", "target": "SIMKL", "features": {"history": {}}},
             {"id": "p2", "source": "TRAKT", "target": "PLEX", "features": {"history": {}}},
             {"id": "p3", "source": "SIMKL", "target": "MDBLIST", "features": {"history": {}}},
             {"id": "p4", "source": "CROSSWATCH", "target": "SIMKL", "features": {"history": {}}}]
    monkeypatch.setattr(editor_mapping, "request_user", lambda _request: None)
    monkeypatch.setattr(editor_mapping, "user_can_access_pair", lambda *_args: True)
    heat = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}
    changes = [(HUB_ROW, {"type": "movie", "title": "Arrival", "year": 2016, "ids": {"tmdb": "329865"}}),
               (heat, {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "950"}}),
               (heat, {"type": "movie", "title": "Heat", "ids": {"bogus": "1"}})]
    result = hub_fix_match.save_for_target({"pairs": pairs}, None, "SIMKL", "default", "history", changes)
    assert result["pairs"] == ["TRAKT → SIMKL"]
    (edits, kwargs), = saved
    assert (edits[0][1], kwargs["pair_id"]) == ("TRAKT", "p1")
    assert sorted(edits[0][2]) == ["tmdb:329865", "tmdb:950"]
