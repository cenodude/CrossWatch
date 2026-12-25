# CrossWatch test scripts
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from tests.i18n_source import english_source


ROOT = Path(__file__).resolve().parents[1]


@dataclass
class ResponseStub:
    status_code: int = 200
    payload: Any = None
    text: str = "{}"

    def json(self) -> Any:
        return self.payload if self.payload is not None else {}


def test_stremio_login_posts_official_payload_and_returns_auth_key() -> None:
    from providers.auth import _auth_STREMIO as stremio

    calls: list[dict[str, Any]] = []

    class SessionStub:
        def post(self, url: str, **kwargs: Any) -> ResponseStub:
            calls.append({"url": url, **kwargs})
            return ResponseStub(payload={"result": {"authKey": "auth-123", "user": {"id": "u1"}}})

    result = stremio.login("user@example.com", "secret", session=SessionStub())  # type: ignore[arg-type]

    assert result["auth_key"] == "auth-123"
    assert calls[0]["url"] == "https://api.strem.io/api/login"
    assert calls[0]["json"] == {
        "type": "Login",
        "email": "user@example.com",
        "password": "secret",
        "facebook": False,
    }


def test_stremio_connect_stores_only_auth_key_and_preserves_instances(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    monkeypatch.setattr(stremio, "login", lambda email, password: {"auth_key": "auth-456", "user": {"email": email}})
    cfg: dict[str, Any] = {
        "stremio": {
            "auth_key": "old",
            "email": "old@example.com",
            "password": "old-password",
            "instances": {"kid": {"auth_key": "kid-key"}},
        }
    }

    result = stremio.StremioAuth().connect(cfg, email="user@example.com", password="secret")

    assert result["ok"] is True
    assert cfg["stremio"]["auth_key"] == "auth-456"
    assert cfg["stremio"]["instances"]["kid"]["auth_key"] == "kid-key"
    assert "email" not in cfg["stremio"]
    assert "password" not in cfg["stremio"]


def test_stremio_invalid_credentials_reason() -> None:
    from providers.auth import _auth_STREMIO as stremio

    class SessionStub:
        def post(self, *_args: Any, **_kwargs: Any) -> ResponseStub:
            return ResponseStub(status_code=401, payload={"error": "Unauthorized"})

    with pytest.raises(stremio.StremioAuthError) as exc:
        stremio.login("user@example.com", "bad", session=SessionStub())  # type: ignore[arg-type]

    assert exc.value.reason == "invalid_credentials"


def test_stremio_api_error_keeps_non_auth_reason() -> None:
    from providers.auth import _auth_STREMIO as stremio

    class SessionStub:
        def post(self, *_args: Any, **_kwargs: Any) -> ResponseStub:
            return ResponseStub(payload={"error": "method not found"})

    with pytest.raises(stremio.StremioAuthError) as exc:
        stremio._post_api("datastoreMeta", {"authKey": "key"}, session=SessionStub())  # type: ignore[arg-type]

    assert exc.value.reason == "request_failed"
    assert exc.value.endpoint == "datastoreMeta"
    assert exc.value.status_code == 200


def test_stremio_auth_key_is_redacted_and_normalized() -> None:
    from cw_platform.config_base import _normalize_stremio, redact_config

    cfg: dict[str, Any] = {
        "stremio": {
            "authKey": "secret-key",
            "email": "drop@example.com",
            "instances": {"alt": {"authKey": "alt-secret", "password": "drop"}},
        }
    }

    _normalize_stremio(cfg)

    assert cfg["stremio"]["auth_key"] == "secret-key"
    assert "authKey" not in cfg["stremio"]
    assert "email" not in cfg["stremio"]
    alt = cfg["stremio"]["instances"]["alt"]
    assert alt["auth_key"] == "alt-secret"
    assert "authKey" not in alt
    assert "password" not in alt
    redacted = redact_config(cfg)
    assert redacted["stremio"]["auth_key"] not in {"secret-key", ""}
    assert redacted["stremio"]["instances"]["alt"]["auth_key"] not in {"alt-secret", ""}


def test_stremio_auth_key_value_unwraps_encrypted_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    monkeypatch.setattr(stremio, "_decrypt_secret", lambda value: "plain-key" if value == "enc:v1:test" else value)

    assert stremio.auth_key_value({"auth_key": "enc:v1:test"}) == "plain-key"


def test_stremio_auth_discovery_and_sync_registration() -> None:
    from cw_platform.modules_registry import MODULES
    from providers.auth.registry import auth_providers_html

    assert MODULES["AUTH"]["_auth_STREMIO"] == "providers.auth._auth_STREMIO"
    assert MODULES["SYNC"]["_mod_STREMIO"] == "providers.sync._mod_STREMIO"

    html = auth_providers_html()
    clients = html.index('id="sec-auth-clients"')
    assert html.index('id="sec-stremio"') > clients


def test_stremio_probe_key_is_profile_scoped() -> None:
    from api.probesAPI import _probe_key

    key = _probe_key("stremio", {"stremio": {"auth_key": "secret-key"}})

    assert key.startswith("stremio|auth:")
    assert key.endswith("|profile:default")


def test_stremio_ui_branding_and_local_logo() -> None:
    meta = (ROOT / "assets" / "helpers" / "provider-meta.js").read_text(encoding="utf-8")
    providers_css = (ROOT / "assets" / "css" / "providers.css").read_text(encoding="utf-8")
    loader = (ROOT / "assets" / "auth" / "auth_loader.js").read_text(encoding="utf-8")
    ui = english_source((ROOT / "assets" / "helpers" / "providers-ui.js").read_text(encoding="utf-8"))
    auth_ui = (ROOT / "assets" / "auth" / "auth.stremio.js").read_text(encoding="utf-8")
    logo = ROOT / "assets" / "img" / "STREMIO.png"

    assert 'STREMIO: { key: "STREMIO"' in meta
    assert 'logoFile: "STREMIO.png"' in meta
    assert ".prov-card.brand-stremio" in providers_css
    assert "/assets/img/STREMIO.png" in providers_css
    assert "--stremio-rgb:114,44,254" in providers_css
    assert 'stremio: "/assets/auth/auth.stremio.js"' in loader
    assert '{ id: "sec-auth-clients", title: "Media clients", keys: ["NUVIO", "KODI", "STREMIO"] }' in ui
    assert 'provider: "stremio", logo: "STREMIO"' in ui
    assert "password" in auth_ui
    assert "settings-collect" in auth_ui
    assert "/api/stremio/status?verify=1" in auth_ui
    assert logo.exists()
    assert logo.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


def test_stremio_invalid_credentials_returns_handled_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    from api.authenticationAPI import register_auth
    from providers.auth import _auth_STREMIO as stremio

    cfg: dict[str, Any] = {"stremio": {"auth_key": ""}}
    monkeypatch.setattr("api.authenticationAPI.load_config", lambda: cfg)
    monkeypatch.setattr("api.authenticationAPI.save_config", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(stremio, "login", lambda *_args, **_kwargs: (_ for _ in ()).throw(stremio.StremioAuthError("bad", reason="invalid_credentials")))

    app = FastAPI()
    register_auth(app)
    res = TestClient(app).post("/api/stremio/connect", json={"email": "user@example.com", "password": "bad"})

    assert res.status_code == 200
    assert res.json()["ok"] is False
    assert res.json()["reason"] == "invalid_credentials"


def test_stremio_connect_validates_returned_auth_key(monkeypatch: pytest.MonkeyPatch) -> None:
    import api.authenticationAPI as auth_api
    from api.authenticationAPI import register_auth
    from providers.auth import _auth_STREMIO as stremio

    saved: list[dict[str, Any]] = []
    cfg: dict[str, Any] = {"stremio": {"auth_key": ""}}

    class BadClient:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def validate(self) -> bool:
            raise stremio.StremioAuthError("bad", reason="invalid_credentials")

    monkeypatch.setattr("api.authenticationAPI.load_config", lambda: cfg)
    monkeypatch.setattr("api.authenticationAPI.save_config", lambda next_cfg, **_kwargs: saved.append(dict(next_cfg)))
    monkeypatch.setattr(stremio, "login", lambda *_args, **_kwargs: {"auth_key": "dead-key", "user": {}})
    monkeypatch.setattr(auth_api, "StremioClient", BadClient)

    app = FastAPI()
    register_auth(app)
    res = TestClient(app).post("/api/stremio/connect", json={"email": "user@example.com", "password": "secret"})

    assert res.status_code == 200
    assert res.json()["ok"] is False
    assert res.json()["reason"] == "invalid_credentials"
    assert saved == []


class LinkService:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, block: dict[str, Any]) -> None:
        from providers.auth import _auth_STREMIO as stremio

        self.cfg: dict[str, Any] = {"stremio": block}
        self.calls: list[dict[str, Any]] = []
        self.read: Any = ResponseStub(payload={"error": {"code": 101, "message": "Invalid or expired token"}})
        self.validated: list[str] = []
        self.valid: Exception | None = None
        self.now = 1_000
        service = self

        def get(url: str, **kwargs: Any) -> ResponseStub:
            service.calls.append({"url": url, **kwargs})
            if url.endswith("/create"):
                return ResponseStub(payload={"result": {"success": True, "code": "AB12", "link": "https://link.stremio.com/AB12"}})
            answer = service.read() if callable(service.read) else service.read
            if isinstance(answer, Exception):
                raise answer
            return answer

        def validate(client: Any) -> bool:
            service.validated.append(client.auth_key())
            if service.valid:
                raise service.valid
            return True

        def update_config(mutator: Any) -> tuple[dict[str, Any], Any]:
            return service.cfg, mutator(service.cfg)

        monkeypatch.setattr(stremio.requests, "get", get)
        monkeypatch.setattr(stremio.StremioClient, "validate", validate)
        monkeypatch.setattr(stremio, "load_config", lambda: service.cfg)
        monkeypatch.setattr(stremio, "update_config", update_config)
        monkeypatch.setattr(stremio.time, "time", lambda: service.now)

    def approve(self, key: str = "link-key") -> None:
        self.read = ResponseStub(payload={"result": {"authKey": key}})


def test_stremio_device_start_keeps_the_current_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(monkeypatch, {"auth_key": "old-key", "ratings": {"liked_min": 5.0, "loved_min": 9.0}})

    started = stremio.start_device_code()

    assert started["ok"] is True
    assert started["user_code"] == "AB12"
    assert started["verification_uri"] == "https://link.stremio.com/AB12"
    assert started["expires_in"] == 300
    assert link.calls[0]["params"] == {"type": "Create"}
    assert link.cfg["stremio"]["auth_key"] == "old-key"
    assert stremio.poll_device_code()["status"] == "authorization_pending"
    status = stremio.status_for_block(link.cfg["stremio"])
    assert status["connected"] is True
    assert status["pending"]["user_code"] == "AB12"


def test_stremio_device_approval_replaces_only_the_login(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(
        monkeypatch,
        {"auth_key": "old-key", "ratings": {"liked_min": 5.0, "loved_min": 9.0}, "instances": {"kid": {"auth_key": "kid-key"}}},
    )
    stremio.start_device_code()
    link.approve()

    result = stremio.poll_device_code()

    assert result == {"ok": True, "status": "authorized", "instance": "default"}
    assert link.calls[-1]["params"] == {"type": "Read", "code": "AB12"}
    assert link.validated == ["link-key"]
    assert link.cfg["stremio"] == {
        "auth_key": "link-key",
        "auth_method": "device_code",
        "ratings": {"liked_min": 5.0, "loved_min": 9.0},
        "instances": {"kid": {"auth_key": "kid-key"}},
    }
    assert stremio.poll_device_code()["status"] == "no_device_code"


def test_stremio_device_login_is_stored_on_the_chosen_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(monkeypatch, {"auth_key": "main-key", "instances": {"kid": {"auth_key": ""}}})
    stremio.start_device_code(instance_id="kid")
    link.approve("kid-key")

    assert stremio.poll_device_code(instance_id="kid")["ok"] is True
    assert link.cfg["stremio"]["auth_key"] == "main-key"
    assert "_pending_device" not in link.cfg["stremio"]
    assert link.cfg["stremio"]["instances"]["kid"]["auth_key"] == "kid-key"


def test_stremio_device_code_expires_by_our_own_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(monkeypatch, {"auth_key": "old-key"})
    stremio.start_device_code()
    link.now += 300

    assert "pending" not in stremio.status_for_block(link.cfg["stremio"])
    assert stremio.poll_device_code()["status"] == "expired_token"
    assert len(link.calls) == 1
    assert link.cfg["stremio"] == {"auth_key": "old-key"}


def test_stremio_device_poll_survives_network_trouble(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(monkeypatch, {"auth_key": ""})
    stremio.start_device_code()

    link.read = stremio.requests.ConnectionError("offline")
    assert stremio.poll_device_code()["status"] == "network_error"
    link.read = ResponseStub(status_code=503)
    assert stremio.poll_device_code()["status"] == "network_error"
    link.approve()
    link.valid = stremio.StremioAuthError("down", reason="service_unavailable")
    assert stremio.poll_device_code()["status"] == "network_error"
    link.valid = None
    assert stremio.poll_device_code()["ok"] is True


def test_stremio_device_poll_rejects_a_dead_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(monkeypatch, {"auth_key": "old-key"})
    stremio.start_device_code()
    link.approve("dead-key")
    link.valid = stremio.StremioAuthError("bad", reason="invalid_credentials")

    assert stremio.poll_device_code()["status"] == "access_denied"
    assert link.cfg["stremio"] == {"auth_key": "old-key"}


def test_stremio_cancel_during_approval_does_not_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    link = LinkService(monkeypatch, {"auth_key": "old-key"})
    stremio.start_device_code()

    def cancel_then_approve() -> ResponseStub:
        assert stremio.cancel_device_code()["cancelled"] is True
        return ResponseStub(payload={"result": {"authKey": "late-key"}})

    link.read = cancel_then_approve

    assert stremio.poll_device_code()["status"] == "no_device_code"
    assert link.cfg["stremio"] == {"auth_key": "old-key"}


def test_stremio_auth_method_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.auth import _auth_STREMIO as stremio

    assert stremio.active_method({}) == "device_code"
    assert stremio.active_method({"auth_key": "existing"}) == "credentials"
    monkeypatch.setattr(stremio, "login", lambda *_args: {"auth_key": "new", "user": {}})
    cfg: dict[str, Any] = {"stremio": {"auth_key": "old", "auth_method": "device_code", "ratings": {"liked_min": 5.0}}}
    stremio.StremioAuth().connect(cfg, email="user@example.com", password="secret")
    assert cfg["stremio"] == {"auth_key": "new", "auth_method": "credentials", "ratings": {"liked_min": 5.0}}
    stremio.clear_auth(cfg["stremio"])
    assert cfg["stremio"] == {"auth_key": "", "ratings": {"liked_min": 5.0}}


def test_stremio_pending_login_survives_normalization_and_is_redacted() -> None:
    from cw_platform.config_base import _normalize_stremio, redact_config

    pending = {"user_code": "AB12", "verification_uri": "https://link.stremio.com/AB12", "expires_at": 1_300}
    cfg: dict[str, Any] = {"stremio": {"auth_key": "key", "auth_method": "device_code", "_pending_device": pending}}

    _normalize_stremio(cfg)

    assert cfg["stremio"]["auth_method"] == "device_code"
    assert cfg["stremio"]["_pending_device"] == pending
    assert "AB12" not in str(redact_config(cfg))


def test_stremio_device_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    from api.authenticationAPI import register_auth

    link = LinkService(monkeypatch, {"auth_key": ""})
    monkeypatch.setattr("api.authenticationAPI.load_config", lambda: link.cfg)
    app = FastAPI()
    register_auth(app)
    client = TestClient(app)

    assert client.post("/api/stremio/device/start").json()["user_code"] == "AB12"
    assert client.post("/api/stremio/device/poll").json()["status"] == "authorization_pending"
    assert client.get("/api/stremio/status").json()["pending"]["user_code"] == "AB12"
    assert client.post("/api/stremio/device/cancel").json()["cancelled"] is True
    client.post("/api/stremio/device/start")
    link.approve()
    assert client.post("/api/stremio/device/poll").json()["ok"] is True
    status = client.get("/api/stremio/status").json()
    assert status["connected"] is True
    assert status["auth_method"] == "device_code"


def test_stremio_auth_form_offers_both_methods() -> None:
    from providers.auth import _auth_STREMIO as stremio

    html = stremio.html()
    for marker in ('data-method="device_code"', 'data-method="credentials"', 'id="stremio_device_start"', 'id="stremio_email"', 'id="stremio_password"', 'id="stremio_connect"', 'id="stremio_disconnect"'):
        assert html.count(marker) == 1
    assert 'data-sub="scrobble"' in html
