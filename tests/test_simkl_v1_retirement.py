# /tests/test_simkl_v1_retirement.py
# CrossWatch - SIMKL V1 logins are retired and must reconnect through SIMKL AUTH V2
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy

import pytest

from cw_platform import connection_status
from cw_platform import simkl_http as http
from providers.auth import _auth_SIMKL as simkl
from providers.sync.simkl import _common

RETIRED = next(iter(simkl.RETIRED_PIN_CLIENT_IDS))


@pytest.fixture
def store(monkeypatch, tmp_path):
    state = {"cfg": {}, "saves": 0}

    def save(cfg):
        state["cfg"] = copy.deepcopy(cfg)
        state["saves"] += 1

    monkeypatch.setattr(simkl, "load_config", lambda: copy.deepcopy(state["cfg"]))
    monkeypatch.setattr(simkl, "save_config", save)
    monkeypatch.setattr(connection_status, "_root", lambda: tmp_path / "connections")
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(http, "_OUTCOMES", {})
    return state


def test_every_v1_login_is_retired():
    assert simkl.retired_login({"access_token": "v1", "auth_method": "pin", "auth_version": 1})
    assert simkl.retired_login({"access_token": "v1", "client_id": RETIRED})
    assert simkl.retired_login({"access_token": "v1", "auth_method": "oauth", "client_id": "own-app"})
    assert not simkl.retired_login({"access_token": "simkl_at_x", "auth_method": "pin", "auth_version": 2})
    assert not simkl.retired_login({})


def test_refresh_marks_a_retired_login_once(store):
    store["cfg"] = {"simkl": {"access_token": "v1", "client_id": RETIRED, "auth_method": "pin", "auth_version": 1}}
    assert simkl.PROVIDER.refresh(None, instance_id="default")["status"] == "reconnect_required"
    assert store["cfg"]["simkl"]["auth_error"] == "reconnect_required" and store["saves"] == 1
    assert simkl.PROVIDER.refresh(None, instance_id="default")["status"] == "reconnect_required"
    assert store["saves"] == 1
    assert simkl.refresh_all() == {}


def test_own_oauth_v1_logins_are_retired_too(store):
    store["cfg"] = {"simkl": {"access_token": "v1", "client_id": "own-app", "client_secret": "s", "auth_method": "oauth", "auth_version": 1}}
    assert simkl.refresh_all() == {"default": "reconnect_required"}
    assert store["cfg"]["simkl"]["auth_error"] == "reconnect_required"
    assert store["cfg"]["simkl"]["client_id"] == "own-app"


def test_the_refresh_worker_flags_retired_instances(store):
    v1 = {"access_token": "v1", "client_id": RETIRED, "auth_method": "pin"}
    store["cfg"] = {"simkl": {"instances": {"old": dict(v1)}}}
    assert simkl.refresh_all() == {"old": "reconnect_required"}
    assert store["cfg"]["simkl"]["instances"]["old"]["auth_error"] == "reconnect_required"


def test_pin_start_always_uses_the_device_flow(store, monkeypatch):
    sent = []

    def post(url, data):
        sent.append((url, data))
        return 200, {"device_code": "dc", "user_code": "ABCD", "verification_uri": "https://simkl.com/pin", "interval": 5, "expires_in": 600}

    monkeypatch.setattr(simkl, "_post_form", post)
    cfg = {"simkl": {}}
    result = simkl.PROVIDER.pin_start(cfg)
    assert result["ok"] and result["user_code"] == "ABCD"
    assert sent[0][0] == simkl.OAUTH2_DEVICE and sent[0][1]["client_id"] == simkl.app_device_client_id()
    assert cfg["simkl"]["_pending_pin"]["device_code"] == "dc"


def test_a_pending_v1_pin_is_dropped(store):
    cfg = {"simkl": {"_pending_pin": {"user_code": "OLD1", "expires_at": 0}}}
    assert simkl.PROVIDER.pin_poll(cfg) == {"ok": False, "status": "expired"}
    assert "_pending_pin" not in cfg["simkl"]
    assert simkl.PROVIDER.pin_poll(cfg) == {"ok": False, "status": "no_pin"}


def test_disconnect_still_strips_the_retired_client_id():
    assert RETIRED in simkl.baked_client_ids()
    assert simkl.app_device_client_id() in simkl.baked_client_ids()


def test_probe_reports_the_retired_login_without_calling_simkl(store, monkeypatch):
    from api import probesAPI as probes

    monkeypatch.setattr(probes, "_SIMKL_SETTINGS_CACHE", {})
    monkeypatch.setattr(probes, "_simkl_settings_post", lambda *a, **kw: pytest.fail("probe called SIMKL"))
    cfg = {"simkl": {"access_token": "v1", "client_id": RETIRED, "auth_method": "pin", "auth_version": 1}}
    ok, reason = probes._probe_simkl_detail(cfg, max_age_sec=0)
    assert ok is False and "reconnect SIMKL" in reason


def test_oauth_reconnect_clears_the_retired_flag(store, monkeypatch):
    monkeypatch.setattr(simkl, "_post_form", lambda url, data: (200, {"access_token": "simkl_at_new", "refresh_token": "r", "expires_in": 604800}))
    cfg = {"simkl": {"access_token": "v1", "client_id": "own-v2-app", "client_secret": "s", "auth_method": "oauth", "auth_error": "reconnect_required"}}
    simkl.PROVIDER.finish(cfg, code="c", redirect_uri="http://localhost/callback", code_verifier="v")
    assert "auth_error" not in cfg["simkl"] and cfg["simkl"]["auth_version"] == 2
