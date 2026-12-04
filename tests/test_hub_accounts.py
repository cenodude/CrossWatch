# tests/test_hub_accounts.py
# CrossWatch - Accounts each Hub tab includes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from services import hub_accounts

STATE = {"providers": {
    "SIMKL": {"history": {"baseline": {"items": {"tmdb:1": {}}}}},
    "PLEX": {"history": {"baseline": {"items": {"tmdb:2": {}}}}, "instances": {"default~bob": {"history": {"baseline": {"items": {"tmdb:3": {}}}}}}},
    "TRAKT": {"ratings": {"baseline": {"items": {"tmdb:4": {}}}}},
}}


def test_nothing_excluded_keeps_the_scope_as_it_is():
    assert hub_accounts.scope({}, {}, "history", STATE) == {}
    assert hub_accounts.scope({}, {"PLEX": ["default"]}, "history", STATE) == {"PLEX": ["default"]}


def test_excluded_accounts_leave_the_scope_and_sync_users_stay():
    cfg = {"hub": {"excluded": {"history": ["SIMKL:default"]}}}
    scoped = hub_accounts.scope(cfg, {}, "history", STATE)
    assert "SIMKL" not in scoped and {"default", "default~bob"} <= set(scoped["PLEX"])
    assert hub_accounts.scope(cfg, {"SIMKL": ["default"]}, "history", STATE) == {"__NONE__": ["__NONE__"]}
    assert hub_accounts.scope(cfg, {}, "ratings", STATE) == {}


def test_accounts_list_only_holders_of_the_list_and_save_keeps_other_profiles():
    cfg = {"hub": {"excluded": {"history": ["SIMKL:default", "EMBY:other"]}}}
    rows = hub_accounts.accounts(cfg, {"SIMKL": ["default"], "PLEX": ["default"]}, "history", STATE)
    assert [(row["provider"], row["instance"], row["included"]) for row in rows] == [("PLEX", "default", True), ("SIMKL", "default", False)]
    hub_accounts.save(cfg, {"SIMKL": ["default"], "PLEX": ["default"]}, "history", [("SIMKL", "default"), ("PLEX", "default")], ["PLEX:default", "TRAKT:default"])
    assert cfg["hub"]["excluded"]["history"] == ["EMBY:other", "PLEX:default"]
    hub_accounts.save(cfg, None, "history", [("PLEX", "default"), ("EMBY", "other")], [])
    assert "history" not in cfg["hub"]["excluded"]
