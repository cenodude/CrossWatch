# tests/test_bingebase_auth.py
# CrossWatch - BingeBase v1 device code login, token refresh, reconnect and connection window
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import requests

from tests.i18n_source import english_source

ROOT = Path(__file__).resolve().parents[1]


@dataclass
class ResponseStub:
    status_code: int = 200
    payload: Any = None
    text: str = "{}"
    headers: dict[str, str] = field(default_factory=dict)

    def json(self) -> Any:
        if self.payload is None:
            raise ValueError("no json")
        return self.payload


class FakePost:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url: str, **kwargs: Any) -> ResponseStub:
        self.calls.append({"url": url, **kwargs})
        if not self.responses:
            raise AssertionError(f"unexpected post {url}")
        nxt = self.responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        return nxt


@pytest.fixture()
def bb(monkeypatch: pytest.MonkeyPatch):
    import providers.auth._auth_BINGEBASE as mod
    from cw_platform import bingebase_http

    store: dict[str, Any] = {"cfg": {"bingebase": {}}}
    monkeypatch.setattr(mod, "_load_full_cfg", lambda: store["cfg"])
    monkeypatch.setattr(mod, "_save_full_cfg", lambda cfg: store.__setitem__("cfg", cfg))
    monkeypatch.setattr(mod, "fetch_identity", lambda token, **_: {
        "user": {"id": "30407", "username": "pascal"},
        "plan": {"tier": "pro"},
        "token": {"scopes": ["read", "write", "scrobble"]},
        "connection": {"watched_percent": 80},
    })
    monkeypatch.delenv(mod.CLIENT_ID_ENV, raising=False)
    mod._LAST_POLL.clear()
    bingebase_http.reset()
    yield mod, store
    mod._LAST_POLL.clear()
    bingebase_http.reset()


def _pending(store: dict[str, Any], **extra: Any) -> None:
    store["cfg"]["bingebase"]["_pending_device"] = {
        "device_code": "raw-device-code",
        "user_code": "WDJB7M",
        "interval": 5,
        "expires_at": int(time.time()) + 600,
        **extra,
    }


def _connected(store: dict[str, Any], *, expires_in: int = 86400) -> None:
    store["cfg"]["bingebase"].update(
        {"access_token": "bbat_old", "refresh_token": "bbrt_old", "user_id": "30407", "expires_at": int(time.time()) + expires_in}
    )


def test_manifest_is_device_code_without_credential_fields(bb) -> None:
    mod, _ = bb
    manifest = mod.PROVIDER.manifest()

    assert manifest.flow == "device_code"
    assert manifest.fields == []
    assert mod.API_BASE == "https://api.bingebase.com/v1"


def test_client_id_env_override(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, _ = bb
    assert mod.app_client_id() == mod.DEFAULT_CLIENT_ID
    monkeypatch.setenv(mod.CLIENT_ID_ENV, "bb_custom")
    assert mod.app_client_id() == "bb_custom"


def test_device_start_posts_json_client_scope_and_device_name(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    post = FakePost([ResponseStub(200, {
        "device_code": "raw-device-code",
        "user_code": "WDJB7M",
        "verification_uri": "https://bingebase.com/activate",
        "verification_uri_complete": "https://bingebase.com/activate?code=WDJB7M",
        "expires_in": 900,
        "interval": 5,
    })])
    monkeypatch.setattr(mod.requests, "post", post)

    res = mod.start_device_code(store["cfg"], instance_id="default")

    assert res["ok"] is True
    assert post.calls[0]["url"] == mod.DEVICE_CODE_URL
    assert post.calls[0]["json"] == {"client_id": mod.DEFAULT_CLIENT_ID, "scope": "read write scrobble", "device_name": "CrossWatch"}
    assert "device_code" not in res
    assert res["verification_uri_complete"].endswith("code=WDJB7M")
    assert store["cfg"]["bingebase"]["_pending_device"]["device_code"] == "raw-device-code"


def test_device_start_rate_limited_reports_retry_after(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(429, {"error": "slow_down"}, headers={"retry-after": "30"})]))

    res = mod.start_device_code(store["cfg"], instance_id="default")

    assert res == {"ok": False, "error": "rate_limited", "retry_after": 30, "rate_limit_source": "provider", "instance": "default"}


def test_poll_pending_keeps_pending(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _pending(store)
    post = FakePost([ResponseStub(400, {"error": "authorization_pending"})])
    monkeypatch.setattr(mod.requests, "post", post)

    res = mod.poll_device_code(store["cfg"], instance_id="default")

    assert res["status"] == "authorization_pending"
    assert post.calls[0]["json"] == {"grant_type": mod.DEVICE_GRANT, "device_code": "raw-device-code", "client_id": mod.DEFAULT_CLIENT_ID}
    assert "_pending_device" in store["cfg"]["bingebase"]


def test_poll_slow_down_adds_five_seconds(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _pending(store)
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(400, {"error": "slow_down"})]))

    res = mod.poll_device_code(store["cfg"], instance_id="default")

    assert res["status"] == "slow_down"
    assert store["cfg"]["bingebase"]["_pending_device"]["interval"] == 10


def test_poll_inside_interval_does_not_reach_provider(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _pending(store)
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(400, {"error": "authorization_pending"})]))
    mod.poll_device_code(store["cfg"], instance_id="default")
    monkeypatch.setattr(mod.requests, "post", FakePost([]))

    assert mod.poll_device_code(store["cfg"], instance_id="default")["status"] == "authorization_pending"


@pytest.mark.parametrize("error", ["expired_token", "access_denied", "invalid_grant"])
def test_poll_terminal_errors_clear_pending(bb, monkeypatch: pytest.MonkeyPatch, error: str) -> None:
    mod, store = bb
    _pending(store)
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(400, {"error": error})]))

    assert mod.poll_device_code(store["cfg"], instance_id="default")["status"] == error
    assert "_pending_device" not in store["cfg"]["bingebase"]


def test_poll_success_stores_tokens_identity_and_threshold(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _pending(store)
    store["cfg"]["bingebase"].update({"access_token": "old-kodi-token", "auth_error": "reconnect_required"})
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(200, {
        "access_token": "bbat_1",
        "refresh_token": "bbrt_1",
        "token_type": "Bearer",
        "expires_in": 86400,
        "scope": "read write scrobble",
    })]))
    connection: list[dict[str, Any]] = []
    monkeypatch.setattr(mod, "request_with_auth", lambda session, method, url, **kw: connection.append({"url": url, **kw}) or ResponseStub(200, {}))

    res = mod.poll_device_code(store["cfg"], instance_id="default")

    block = store["cfg"]["bingebase"]
    assert res["ok"] is True and res["status"] == "authorized"
    assert (block["access_token"], block["refresh_token"]) == ("bbat_1", "bbrt_1")
    assert block["expires_at"] >= int(time.time()) + 86000
    assert (block["username"], block["user_id"], block["watched_percent"]) == ("pascal", "30407", 90)
    assert [(c["url"], c["json"]) for c in connection] == [(mod.CONNECTION_URL, {"watched_percent": 90})]
    assert "_pending_device" not in block and "auth_error" not in block
    assert mod.status_for_block(block)["connected"] is True


def test_poll_success_keeps_a_matching_threshold_without_a_call(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _pending(store)
    store["cfg"]["scrobble"] = {"trakt": {"watched_at": 80}}
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(200, {"access_token": "bbat_1", "refresh_token": "bbrt_1",
                                                                           "expires_in": 86400})]))
    monkeypatch.setattr(mod, "request_with_auth", lambda *a, **k: pytest.fail("threshold already matches"))

    assert mod.poll_device_code(store["cfg"], instance_id="default")["status"] == "authorized"
    assert store["cfg"]["bingebase"]["watched_percent"] == 80


def test_poll_without_refresh_token_is_not_a_connection(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _pending(store)
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(200, {"access_token": "bbat_1", "expires_in": 86400})]))

    assert mod.poll_device_code(store["cfg"], instance_id="default")["status"] == "no_access_token"
    assert not mod.is_configured(store["cfg"]["bingebase"])


def test_fresh_token_is_not_refreshed(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _connected(store)
    monkeypatch.setattr(mod.requests, "post", FakePost([]))

    assert mod.refresh_token(store["cfg"], instance_id="default")["status"] == "fresh"


def test_refresh_rotates_both_tokens(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _connected(store, expires_in=30)
    post = FakePost([ResponseStub(200, {"access_token": "bbat_new", "refresh_token": "bbrt_new", "expires_in": 86400})])
    monkeypatch.setattr(mod.requests, "post", post)

    res = mod.refresh_token(store["cfg"], instance_id="default")

    assert res["ok"] is True
    assert post.calls[0]["url"] == mod.TOKEN_URL
    assert post.calls[0]["json"] == {"grant_type": "refresh_token", "refresh_token": "bbrt_old", "client_id": mod.DEFAULT_CLIENT_ID}
    block = store["cfg"]["bingebase"]
    assert (block["access_token"], block["refresh_token"]) == ("bbat_new", "bbrt_new")


def test_refresh_invalid_grant_flags_reconnect(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _connected(store, expires_in=30)
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(400, {"error": "invalid_grant"})]))

    res = mod.refresh_token(store["cfg"], instance_id="default")

    assert res["reconnect_required"] is True
    assert mod.needs_reconnect(store["cfg"]["bingebase"])
    monkeypatch.setattr(mod.requests, "post", FakePost([]))
    assert mod.refresh_token(store["cfg"], instance_id="default")["status"] == "reconnect_required"


def test_refresh_invalid_grant_after_other_process_rotated_is_fresh(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _connected(store, expires_in=30)

    def rotated_elsewhere(url: str, **kwargs: Any) -> ResponseStub:
        store["cfg"] = {"bingebase": {**store["cfg"]["bingebase"], "access_token": "bbat_other", "refresh_token": "bbrt_other"}}
        return ResponseStub(400, {"error": "invalid_grant"})

    monkeypatch.setattr(mod.requests, "post", rotated_elsewhere)

    res = mod.refresh_token(store["cfg"], instance_id="default")

    assert res["ok"] is True and res["status"] == "fresh"
    assert not mod.needs_reconnect(store["cfg"]["bingebase"])


@pytest.mark.parametrize("answer", [
    ResponseStub(503, {"error": "server_error"}),
    requests.ReadTimeout("lost"),
    requests.ConnectionError("down"),
])
def test_refresh_failures_keep_the_connection_for_a_replay(bb, monkeypatch: pytest.MonkeyPatch, answer: Any) -> None:
    mod, store = bb
    _connected(store, expires_in=30)
    monkeypatch.setattr(mod.requests, "post", FakePost([answer]))

    res = mod.refresh_token(store["cfg"], instance_id="default")

    assert res["ok"] is False
    assert not mod.needs_reconnect(store["cfg"]["bingebase"])
    assert store["cfg"]["bingebase"]["refresh_token"] == "bbrt_old"


def test_refresh_is_single_flight(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _connected(store, expires_in=30)
    gate = threading.Event()
    calls: list[dict[str, Any]] = []

    def slow_post(url: str, **kwargs: Any) -> ResponseStub:
        calls.append(kwargs)
        gate.wait(2)
        return ResponseStub(200, {"access_token": "bbat_new", "refresh_token": "bbrt_new", "expires_in": 86400})

    monkeypatch.setattr(mod.requests, "post", slow_post)
    results: list[dict[str, Any]] = []
    threads = [threading.Thread(target=lambda: results.append(mod.refresh_token(store["cfg"], instance_id="default"))) for _ in range(3)]
    for t in threads:
        t.start()
    time.sleep(0.1)
    gate.set()
    for t in threads:
        t.join(5)

    assert len(calls) == 1
    assert all(r["ok"] for r in results)


def test_old_kodi_token_needs_reconnect_and_makes_no_call(bb) -> None:
    mod, _ = bb
    old = {"access_token": "kodi-token"}

    assert mod.needs_reconnect(old)
    assert mod.status_for_block(old)["connected"] is False
    assert mod.status_for_block(old)["reconnect_required"] is True
    with pytest.raises(mod.BingeBaseAuthError, match="reconnect_required"):
        mod.prepare_auth({"bingebase": old})


def test_config_normalizer_drops_webhook_fields_and_flags_old_tokens() -> None:
    from cw_platform.config_base import _normalize_bingebase

    cfg = {"bingebase": {
        "access_token": "kodi-token", "webhook_url": "https://bingebase.com/webhooks/kodi/kodi-token", "api_key": "k", "timeout": 20,
        "instances": {"P01": {"access_token": "bbat", "refresh_token": "bbrt", "webhook_url": "x"}, "P02": {"webhook_url": "y"}},
    }}

    _normalize_bingebase(cfg)

    base = cfg["bingebase"]
    assert not {"webhook_url", "api_key", "timeout"} & set(base)
    assert base["auth_error"] == "reconnect_required"
    assert base["instances"]["P01"] == {"access_token": "bbat", "refresh_token": "bbrt"}
    assert base["instances"]["P02"] == {}


def test_status_route_reports_reconnect_for_old_token(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api.authenticationAPI import register_auth

    cfg: dict[str, Any] = {"bingebase": {"access_token": "kodi-token"}}
    saved: list[Any] = []
    monkeypatch.setattr("api.authenticationAPI.load_config", lambda: cfg)
    monkeypatch.setattr("api.authenticationAPI.save_config", lambda next_cfg, **_: saved.append(next_cfg))
    app = FastAPI()
    register_auth(app)

    data = TestClient(app).get("/api/bingebase/status").json()

    assert data["connected"] is False
    assert data["reconnect_required"] is True
    assert "webhook_configured" not in data
    assert saved == []


def test_status_reports_pending_only_with_a_user_code(bb) -> None:
    mod, _ = bb
    assert "pending" not in mod.status_for_block({"_pending_device": {"user_code": ""}})
    status = mod.status_for_block({"_pending_device": {"user_code": "WDJB7M", "device_code": "secret", "expires_at": 1}})
    assert status["pending"]["user_code"] == "WDJB7M"
    assert "device_code" not in status["pending"]


def test_disconnect_clears_tokens_and_revokes(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    _connected(store)
    store["cfg"]["bingebase"]["watched_percent"] = 90
    revoked: list[Any] = []
    monkeypatch.setattr(mod, "cleanup_remote", lambda fn, remote: revoked.append(remote))

    mod.PROVIDER.disconnect(store["cfg"], instance_id="default")

    block = store["cfg"]["bingebase"]
    assert block["access_token"] == "" and block["refresh_token"] == "" and block["watched_percent"] == 0
    assert revoked and revoked[0]["bingebase"]["refresh_token"] == "bbrt_old"


def test_disconnect_of_old_kodi_token_does_not_revoke(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    store["cfg"]["bingebase"].update({"access_token": "kodi-token", "auth_error": "reconnect_required"})
    revoked: list[Any] = []
    monkeypatch.setattr(mod, "cleanup_remote", lambda fn, remote: revoked.append(remote))

    mod.PROVIDER.disconnect(store["cfg"], instance_id="default")

    assert revoked == []
    assert not mod.needs_reconnect(store["cfg"]["bingebase"])


def test_revoke_posts_refresh_token_json(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, _ = bb
    post = FakePost([ResponseStub(200, {"revoked": True})])
    monkeypatch.setattr(mod.requests, "post", post)

    assert mod.revoke_token({"bingebase": {"refresh_token": "bbrt_old"}})["ok"] is True
    assert post.calls[0]["url"] == mod.REVOKE_URL
    assert post.calls[0]["json"] == {"token": "bbrt_old", "client_id": mod.DEFAULT_CLIENT_ID}


class _Session:
    def __init__(self, responses: list[ResponseStub]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> ResponseStub:
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.responses.pop(0)


def _cfg() -> dict[str, Any]:
    return {"bingebase": {"access_token": "bbat_old", "refresh_token": "bbrt_old", "user_id": "30407", "expires_at": int(time.time()) + 86400}}


def test_request_records_quota_from_every_answer(bb) -> None:
    mod, _ = bb
    from cw_platform import bingebase_http

    session = _Session([ResponseStub(200, {}, headers={"x-quota-limit": "20000", "x-quota-remaining": "19990", "x-quota-reset": "600"})])

    res = mod.request_with_auth(session, "GET", mod.ME_URL, cfg=_cfg())

    assert res.status_code == 200
    assert session.calls[0]["headers"]["Authorization"] == "Bearer bbat_old"
    fields = bingebase_http.status_fields("user:30407")
    assert (fields["daily_remaining"], fields["daily_limit"]) == (19990, 20000)


def test_request_retries_minute_limit_but_stops_on_daily_limit(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, _ = bb
    from cw_platform import bingebase_http

    monkeypatch.setattr(bingebase_http, "_sleep", lambda seconds, background: None)
    minute = ResponseStub(429, {"code": "rate_limited", "limit": "minute"}, headers={"retry-after": "1"})
    session = _Session([minute, ResponseStub(200, {})])
    assert mod.request_with_auth(session, "GET", mod.ME_URL, cfg=_cfg()).status_code == 200
    assert len(session.calls) == 2

    bingebase_http.reset()
    day = ResponseStub(429, {"code": "daily_limit_exceeded", "limit": "day"}, headers={"retry-after": "40000"})
    session = _Session([day])
    assert mod.request_with_auth(session, "GET", mod.ME_URL, cfg=_cfg()).status_code == 429
    assert len(session.calls) == 1
    with pytest.raises(bingebase_http.LimitReached):
        mod.request_with_auth(_Session([]), "GET", mod.ME_URL, cfg=_cfg())


def test_request_does_not_wait_on_a_plain_outage(bb) -> None:
    mod, _ = bb
    from cw_platform import bingebase_http

    session = _Session([ResponseStub(503, {"code": "server_error"}, headers={"retry-after": "30"})])

    assert mod.request_with_auth(session, "GET", mod.ME_URL, cfg=_cfg()).status_code == 503
    assert len(session.calls) == 1
    assert bingebase_http.current_waits("user:30407") == {}


def test_request_refreshes_once_on_401(bb, monkeypatch: pytest.MonkeyPatch) -> None:
    mod, store = bb
    store["cfg"] = _cfg()
    monkeypatch.setattr(mod.requests, "post", FakePost([ResponseStub(200, {"access_token": "bbat_new", "refresh_token": "bbrt_new", "expires_in": 86400})]))
    session = _Session([ResponseStub(401, {"code": "token_expired"}), ResponseStub(200, {})])

    res = mod.request_with_auth(session, "GET", mod.ME_URL, cfg=store["cfg"])

    assert res.status_code == 200
    assert session.calls[1]["headers"]["Authorization"] == "Bearer bbat_new"


def test_default_config_and_redaction() -> None:
    from cw_platform.config_base import DEFAULT_CFG, redact_config

    block = DEFAULT_CFG["bingebase"]
    assert not {"webhook_url", "api_key", "timeout", "_pending_device"} & set(block)
    assert {"refresh_token", "expires_at", "watched_percent"} <= set(block)
    redacted = redact_config({"bingebase": {
        "access_token": "bbat_x",
        "refresh_token": "bbrt_x",
        "username": "pascal",
        "_pending_device": {"device_code": "d"},
    }})["bingebase"]
    assert redacted["access_token"] != "bbat_x"
    assert redacted["refresh_token"] != "bbrt_x"
    assert redacted["_pending_device"] != {"device_code": "d"}
    assert redacted["username"] == "pascal"


def test_sink_credential_is_the_access_token() -> None:
    from providers.webhooks.config import sink_configured

    assert sink_configured({"bingebase": {"access_token": "bbat"}}, "bingebase", "default") is True
    assert sink_configured({"bingebase": {"webhook_url": "https://bingebase.com/webhooks/kodi/x"}}, "bingebase", "default") is False


def test_bingebase_runtime_registry_and_frontend_metadata() -> None:
    from cw_platform.modules_registry import PROVIDER_CONNECTION_FIELDS
    from providers.auth import runtime

    meta = (ROOT / "assets" / "helpers" / "provider-meta.js").read_text(encoding="utf-8")
    core = (ROOT / "assets" / "helpers" / "core.js").read_text(encoding="utf-8")
    loader = (ROOT / "assets" / "auth" / "auth_loader.js").read_text(encoding="utf-8")
    ui = (ROOT / "assets" / "helpers" / "providers-ui.js").read_text(encoding="utf-8")

    assert runtime.is_configured("bingebase", {"access_token": "at"}) is True
    assert PROVIDER_CONNECTION_FIELDS["bingebase"] == (("access_token",),)
    assert 'BINGEBASE: { key: "BINGEBASE"' in meta
    assert '{ key: "BINGEBASE", paths: [["bingebase"], ["auth", "bingebase"]], keys: ["access_token"] }' in core
    assert 'if (p === "bingebase") return hasConfiguredValue(b.access_token) && b.auth_error !== "reconnect_required";' in ui
    assert "auth.bingebase.js" in loader


def test_bingebase_is_not_rendered_as_sync_statistics_provider() -> None:
    meta = (ROOT / "assets" / "helpers" / "provider-meta.js").read_text(encoding="utf-8")
    insights = (ROOT / "assets" / "js" / "insights.js").read_text(encoding="utf-8")

    assert "function syncSurfaceProvider(v){ return get(v)?.syncSurface !== false; }" in meta
    assert "const providerOnSyncSurface = v =>" in insights
    assert ".filter(k => providerOnSyncSurface(k))" in insights


def test_bingebase_connection_window_has_no_webhook_fields() -> None:
    from providers.auth import _auth_BINGEBASE as auth

    html = auth.html()
    ui = english_source((ROOT / "assets" / "helpers" / "providers-ui.js").read_text(encoding="utf-8"))
    bb_ui = ui.split("BINGEBASE:", 1)[1].split("FLICKLIST:", 1)[0]

    assert 'id="bingebase_device_panel"' in html and '<div class="bb-actions">' in html
    for gone in ("bingebase_realtime_panel", "bingebase_webhook_url", "bingebase_api_key", "only provides scrobble"):
        assert gone not in html
    assert "CrossWatch ships its own BingeBase app id" in html
    assert 'order: ["#bingebase_device_panel", ".bb-actions"]' in bb_ui
    assert "allowSaveWithoutConnection" not in bb_ui
    assert "CrossWatch confirms BingeBase access" in bb_ui
    assert "webhook" not in bb_ui.lower()


def test_bingebase_connect_script_has_no_webhook_staging() -> None:
    auth_js = (ROOT / "assets" / "auth" / "auth.bingebase.js").read_text(encoding="utf-8")

    for gone in ("settings-collect", "collectRealtime", "revealDeviceWebhook", "webhook_url", "api_key"):
        assert gone not in auth_js
    assert "d.reconnect_required" in auth_js
    assert "d.verification_uri_complete || d.verification_uri" in auth_js


def test_bingebase_device_code_uses_forwarding_page() -> None:
    auth_js = (ROOT / "assets" / "auth" / "auth.bingebase.js").read_text(encoding="utf-8")

    assert "function writeForwardingPage" in auth_js
    assert 'Shared.openWaitWindow("BingeBase"' in auth_js
    assert 'Shared.showWaitCode(win, { key: "BINGEBASE"' in auth_js
    assert "document.write" not in auth_js
    assert "window.open(VERIFY_URL" not in auth_js
