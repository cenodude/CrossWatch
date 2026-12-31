# tests/test_mdblist_removed_plays.py
# CrossWatch - Removed MDBList plays stay gone when MDBList moves no activity stamp
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
from types import SimpleNamespace

import pytest

from api import maintenanceAPI
from cw_platform import capture_mode, manual_mode
from cw_platform.provider_instances import build_pair_config_view, build_provider_config_view
from providers.sync._mod_MDBLIST import OPS
from providers.sync.mdblist import _auth, _common, _history as history, _status
from tests.test_mdblist_status_mapping import server

ACTS = {"watched_at": "2026-01-01T00:00:00Z", "journal_at": "2026-01-01T00:00:00Z", "server_time": "2026-01-02T00:00:00Z"}
KEPT = {"play_id": 1, "watched_at": "2025-12-01T00:00:00.000Z", "movie": {"title": "Kept", "ids": {"tmdb": 70667}}}
LEFTOVER = {"play_id": 2, "watched_at": "2025-12-30T12:01:29.000Z", "movie": {"title": "Leftover", "ids": {"tmdb": 346648}}}


@pytest.fixture(autouse=True)
def clock(tmp_path, monkeypatch):
    now = [1_800_000_000.0]
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(_common.time, "time", lambda: now[0])
    monkeypatch.delenv("CW_PAIR_KEY", raising=False)
    return now


@pytest.fixture
def remote(monkeypatch):
    state = SimpleNamespace(plays=[KEPT, LEFTOVER], served=None, reads=0, fail=False, during_read=None)

    def request(adapter, method, url, **kwargs):
        if method == "GET":
            state.reads += 1
            rows = list(state.plays if state.served is None else state.served)
            if state.during_read:
                state.during_read()
            body = {"movies": rows, "episodes": [], "pagination": {"has_more": False}}
        elif state.fail:
            return SimpleNamespace(status_code=500, text="{}", json=lambda: {})
        elif url == history.URL_CLEAR_HISTORY:
            gone = kwargs["json"]["id"]
            state.plays = [row for row in state.plays if row["movie"]["ids"]["tmdb"] != gone]
            body = {"removed_count": 1}
        else:
            ids = kwargs["json"]["play_ids"]
            state.plays = [row for row in state.plays if row["play_id"] not in ids]
            body = {"removed": ids}
        return SimpleNamespace(status_code=200, text=json.dumps(body), json=lambda: body)

    monkeypatch.setattr(history, "mdblist_request", request)
    return state


def account(key="acct"):
    return SimpleNamespace(config={"_cw_history_rewatches": True, "mdblist": {"api_key": key}}, instance_id="default",
                           cfg=SimpleNamespace(timeout=1, max_retries=0),
                           client=SimpleNamespace(session=object(), last_activities=lambda: dict(ACTS)))


def sync_read(monkeypatch, pair, adapter=None):
    with monkeypatch.context() as patch:
        patch.setenv("CW_PAIR_KEY", pair)
        return {row["title"] for row in history.build_index(adapter or account()).values()}


def leftover(adapter):
    return [row for row in history.build_index(adapter).values() if row["title"] == "Leftover"]


def hub(run):
    with capture_mode.capture("MDBLIST", "default", "history", "tools-clear"):
        return run(account(), leftover(account()))


@pytest.mark.parametrize("run", [history.remove, history.clear_titles])
def test_a_hub_removal_reaches_the_next_sync_of_every_pair(monkeypatch, remote, run):
    for pair in ("CW2_A", "CW2_B"):
        assert sync_read(monkeypatch, pair) == {"Kept", "Leftover"}
    hub(run)
    for pair in ("CW2_A", "CW2_B"):
        assert sync_read(monkeypatch, pair) == {"Kept"}


def test_a_sync_removal_reaches_the_other_pair(monkeypatch, remote):
    sync_read(monkeypatch, "CW2_B")
    with monkeypatch.context() as patch:
        patch.setenv("CW_PAIR_KEY", "CW2_A")
        history.remove(account(), leftover(account()))
    assert sync_read(monkeypatch, "CW2_B") == {"Kept"}


def test_another_account_keeps_its_saved_plays(monkeypatch, remote):
    other = account("other")
    other.instance_id = "second"
    sync_read(monkeypatch, "CW2_A", other)
    hub(history.remove)
    reads = remote.reads
    sync_read(monkeypatch, "CW2_A", other)
    assert remote.reads == reads


PROFILES = {"_cw_history_rewatches": True, "mdblist": {
    "auth_method": "device_code", "access_token": "DEFAULT", "refresh_token": "DEFAULT-REFRESH", "expires_at": 9_999_999_999,
    "instances": {"MDBLIST-P01": {"access_token": "P01", "refresh_token": "P01-REFRESH", "expires_at": 9_999_999_999}},
}}


def profile_adapter():
    adapter = OPS._adapter(build_provider_config_view(PROFILES, "MDBLIST", "MDBLIST-P01"))
    adapter.client.last_activities = lambda: dict(ACTS)
    return adapter


@pytest.mark.parametrize("scope", [
    lambda: capture_mode.capture("MDBLIST", "MDBLIST-P01", "history", "tools-clear"),
    lambda: manual_mode.manual("MDBLIST", "MDBLIST-P01", "history"),
])
def test_a_hub_removal_on_a_named_profile_reaches_its_next_sync(monkeypatch, remote, scope):
    def synced():
        with monkeypatch.context() as patch:
            for name, value in {"CW_PAIR_SRC": "TRAKT", "CW_PAIR_DST": "MDBLIST", "CW_PAIR_DST_INSTANCE": "MDBLIST-P01"}.items():
                patch.setenv(name, value)
            adapter = OPS._adapter(build_pair_config_view(PROFILES, "TRAKT", "default", "MDBLIST", "MDBLIST-P01"))
            adapter.client.last_activities = lambda: dict(ACTS)
            return sync_read(monkeypatch, "CW2_A", adapter)

    stale = list(remote.plays)
    assert synced() == {"Kept", "Leftover"}
    with scope():
        adapter = profile_adapter()
        history.remove(adapter, leftover(adapter))
    remote.served = stale
    assert synced() == {"Kept", "Leftover"}
    remote.served = None
    assert synced() == {"Kept"}


@pytest.mark.parametrize("scope", [
    lambda: capture_mode.capture("MDBLIST", "MDBLIST-P01", "history", "tools-clear"),
    lambda: manual_mode.manual("MDBLIST", "MDBLIST-P01", "history"),
])
def test_a_named_profile_renews_and_uses_its_own_login(monkeypatch, scope):
    saved = json.loads(json.dumps(PROFILES))
    saved["mdblist"]["instances"]["MDBLIST-P01"]["expires_at"] = 1
    renewed = []

    def renew(url, data=None, **kwargs):
        renewed.append(data["refresh_token"])
        body = {"access_token": "NEW", "refresh_token": "NEW-REFRESH", "expires_in": 9999}
        return SimpleNamespace(status_code=200, text=json.dumps(body), json=lambda: body)

    monkeypatch.setattr(_auth, "_load_full_cfg", lambda: saved)
    monkeypatch.setattr(_auth, "_save_full_cfg", lambda cfg: None)
    monkeypatch.setattr(_auth, "app_client_id", lambda: "client")
    monkeypatch.setattr(_auth.requests, "post", renew)
    sent = []

    def request(session, method, url, **kwargs):
        sent.append(kwargs["headers"]["Authorization"])
        return SimpleNamespace(status_code=200, text="{}", headers={}, json=lambda: {})

    monkeypatch.setattr("providers.sync._mod_common.request_with_retries", request)
    with scope():
        adapter = OPS._adapter(build_provider_config_view(saved, "MDBLIST", "MDBLIST-P01"))
        adapter.client.post("https://api.mdblist.com/sync/watched/plays/remove", json={"play_ids": [1]})
    assert renewed == ["P01-REFRESH"]
    assert sent == ["Bearer NEW"]
    assert saved["mdblist"]["access_token"] == "DEFAULT"
    assert saved["mdblist"]["instances"]["MDBLIST-P01"]["access_token"] == "NEW"


def test_the_scope_of_another_provider_does_not_pick_the_profile(monkeypatch):
    with capture_mode.capture("TRAKT", "TRAKT-P01", "history"), manual_mode.manual("TRAKT", "TRAKT-P01", "history"):
        assert OPS._adapter(PROFILES).instance_id == "default"


def test_clear_cache_keeps_the_removal_mark(monkeypatch, remote, tmp_path):
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (None, None, tmp_path))
    monkeypatch.setattr(maintenanceAPI, "_provider_cache_extra_files", lambda: [])
    hub(history.remove)
    sync_read(monkeypatch, "CW2_A")
    maintenanceAPI._clear_cw_state_files()
    assert [path.name for path in tmp_path.iterdir()] == ["mdblist.plays_removed.default.json"]


def test_an_old_answer_after_a_removal_is_not_kept(monkeypatch, remote, clock):
    stale = list(remote.plays)
    hub(history.remove)
    remote.served = stale
    clock[0] += 600
    assert sync_read(monkeypatch, "CW2_A") == {"Kept", "Leftover"}
    remote.served = None
    assert sync_read(monkeypatch, "CW2_A") == {"Kept"}


def test_a_read_that_started_before_the_removal_is_not_kept(monkeypatch, remote, clock):
    def removed_meanwhile():
        remote.during_read = None
        remote.plays = [KEPT]
        _common.forget_plays(account())
        clock[0] += 5000

    remote.during_read = removed_meanwhile
    assert sync_read(monkeypatch, "CW2_A") == {"Kept", "Leftover"}
    assert sync_read(monkeypatch, "CW2_A") == {"Kept"}


def test_plays_are_saved_again_once_the_removal_settled(monkeypatch, remote, clock):
    hub(history.remove)
    clock[0] += _common.PLAYS_SETTLE_SECONDS
    sync_read(monkeypatch, "CW2_A")
    reads = remote.reads
    assert sync_read(monkeypatch, "CW2_A") == {"Kept"}
    assert remote.reads == reads


def test_saved_plays_from_before_the_update_are_read_again(monkeypatch, remote, tmp_path):
    sync_read(monkeypatch, "CW2_A")
    path = next(tmp_path.glob("mdblist_history.events.*.CW2_A.json"))
    path.write_text(json.dumps({**json.loads(path.read_text("utf-8")), "version": 1}), "utf-8")
    remote.plays = [KEPT]
    assert sync_read(monkeypatch, "CW2_A") == {"Kept"}


def test_a_damaged_removal_mark_does_not_switch_the_saved_plays_off(monkeypatch, remote, tmp_path, clock):
    hub(history.remove)
    mark = next(tmp_path.glob("mdblist.plays_removed.*.json"))
    mark.write_text("{", "utf-8")
    os.utime(mark, (clock[0], clock[0]))
    sync_read(monkeypatch, "CW2_A")
    reads = remote.reads
    assert sync_read(monkeypatch, "CW2_A") == {"Kept"}
    assert remote.reads == reads + 1
    clock[0] += _common.PLAYS_SETTLE_SECONDS
    sync_read(monkeypatch, "CW2_A")
    reads = remote.reads
    sync_read(monkeypatch, "CW2_A")
    assert remote.reads == reads


def test_saved_plays_that_cannot_be_deleted_are_not_used(monkeypatch, remote):
    for pair in ("CW2_A", "CW2_B"):
        sync_read(monkeypatch, pair)
    real = _common.Path.unlink

    def locked(path, missing_ok=False):
        if path.name.startswith("mdblist_history.events."):
            raise PermissionError("in use")
        return real(path, missing_ok=missing_ok)

    with monkeypatch.context() as patch:
        patch.setattr(_common.Path, "unlink", locked)
        hub(history.remove)
    for pair in ("CW2_A", "CW2_B"):
        assert sync_read(monkeypatch, pair) == {"Kept"}


def test_a_renewed_login_still_knows_about_the_removal(monkeypatch, remote, clock):
    stale = list(remote.plays)
    hub(history.remove)
    remote.served = stale
    clock[0] += 60
    renewed = account("renewed")
    assert sync_read(monkeypatch, "CW2_A", renewed) == {"Kept", "Leftover"}
    remote.served = None
    assert sync_read(monkeypatch, "CW2_A", renewed) == {"Kept"}


def test_a_removal_goes_on_when_the_mark_cannot_be_saved(monkeypatch, remote):
    sync_read(monkeypatch, "CW2_A")

    def refuse(*args):
        raise PermissionError("read only")

    with monkeypatch.context() as patch:
        patch.setattr(_common.os, "replace", refuse)
        hub(history.remove)
    assert sync_read(monkeypatch, "CW2_A") == {"Kept"}


def test_an_empty_removal_keeps_the_saved_plays(monkeypatch, remote):
    sync_read(monkeypatch, "CW2_A")
    reads = remote.reads
    history.remove(account(), [])
    sync_read(monkeypatch, "CW2_A")
    assert remote.reads == reads


def test_a_history_removal_drops_the_status_lists(server):
    adapter = server.adapter.adapter()
    server.adapter.read()
    path = _common.account_state_file(adapter, "mdblist_status.lists")
    stamps = _common.activity_stamps(ACTS, _status.LIST_STAMPS)
    _common.save_activity_cache(path, ACTS, stamps, {"plays": []}, read_at=0.0)
    assert path.exists()
    with capture_mode.capture("MDBLIST", "default", "history", "tools-clear"):
        _common.forget_plays(adapter)
    assert not path.exists()
