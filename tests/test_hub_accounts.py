# tests/test_hub_accounts.py
# CrossWatch - Accounts each Hub tab includes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import pytest

from services import hub_accounts

STATE = {"providers": {
    "SIMKL": {"history": {"baseline": {"items": {"tmdb:1": {}}}}},
    "PLEX": {"history": {"baseline": {"items": {"tmdb:2": {}}}}, "instances": {"default~bob": {"history": {"baseline": {"items": {"tmdb:3": {}}}}}}},
    "TRAKT": {"ratings": {"baseline": {"items": {"tmdb:4": {}}}}},
}}
READY = {("SIMKL", "default"), ("PLEX", "default"), ("PLEX", "default~bob"), ("TRAKT", "default")}


@pytest.fixture(autouse=True)
def ready(monkeypatch):
    monkeypatch.setattr(hub_accounts, "set_up", lambda _cfg: set(READY))


def test_nothing_excluded_keeps_every_account_that_is_set_up():
    assert hub_accounts.scope({}, {}, "history") == {"PLEX": ["default", "default~bob"], "SIMKL": ["default"], "TRAKT": ["default"]}
    assert hub_accounts.scope({}, {"PLEX": ["default"]}, "history") == {"PLEX": ["default"]}


def test_excluded_accounts_leave_the_scope_and_sync_users_stay():
    cfg = {"hub": {"excluded": {"history": ["SIMKL:default"]}}}
    scoped = hub_accounts.scope(cfg, {}, "history")
    assert "SIMKL" not in scoped and {"default", "default~bob"} <= set(scoped["PLEX"])
    assert hub_accounts.scope(cfg, {"SIMKL": ["default"]}, "history") == {"__NONE__": ["__NONE__"]}
    assert "SIMKL" in hub_accounts.scope(cfg, {}, "ratings")


def test_accounts_that_are_no_longer_set_up_leave_the_hub():
    READY.discard(("SIMKL", "default"))
    try:
        assert "SIMKL" not in hub_accounts.scope({}, {}, "history")
        assert hub_accounts.scope({}, {"SIMKL": ["default"]}, "history") == {"__NONE__": ["__NONE__"]}
        assert [row["provider"] for row in hub_accounts.accounts({}, None, "history", STATE)] == ["PLEX", "PLEX"]
        assert "SIMKL:default" not in hub_accounts.signature({}, "history")
    finally:
        READY.add(("SIMKL", "default"))


def test_accounts_list_only_holders_of_the_list_and_save_keeps_other_profiles():
    cfg = {"hub": {"excluded": {"history": ["SIMKL:default", "EMBY:other"]}}}
    rows = hub_accounts.accounts(cfg, {"SIMKL": ["default"], "PLEX": ["default"]}, "history", STATE)
    assert [(row["provider"], row["instance"], row["included"]) for row in rows] == [("PLEX", "default", True), ("SIMKL", "default", False)]
    hub_accounts.save(cfg, {"SIMKL": ["default"], "PLEX": ["default"]}, "history", [("SIMKL", "default"), ("PLEX", "default")], ["PLEX:default", "TRAKT:default"])
    assert cfg["hub"]["excluded"]["history"] == ["EMBY:other", "PLEX:default"]
    hub_accounts.save(cfg, None, "history", [("PLEX", "default"), ("EMBY", "other")], [])
    assert "history" not in cfg["hub"]["excluded"]
