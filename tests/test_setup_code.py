# tests/test_setup_code.py
# CrossWatch - First administrator setup code and password strengthening tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import pytest

from api import appAuthAPI as auth
from cw_platform import setup_code
from tests.test_app_auth_api import _auth_cfg, _json_body, _request

PATH = "/api/app-auth/credentials"


@pytest.fixture(autouse=True)
def clean_state():
    setup_code.clear()
    auth._LOGIN_FAILS.clear()
    yield
    setup_code.clear()
    auth._LOGIN_FAILS.clear()


@pytest.fixture
def fresh(monkeypatch):
    cfg = _auth_cfg(enabled=False)
    cfg["app_auth"]["username"] = ""
    cfg["app_auth"]["password"] = {"scheme": "pbkdf2_sha256", "iterations": 260_000, "salt": "", "hash": ""}
    monkeypatch.setattr(auth, "load_config", lambda: cfg)
    monkeypatch.setattr(auth, "save_config", lambda *_args, **_kwargs: None)
    return cfg


def _post(code=None, *, client=("10.0.0.9", 1)):
    payload = {"enabled": True, "username": "admin", "password": "secrett1"}
    if code is not None:
        payload["setup_code"] = code
    return auth.api_set_credentials(_request(PATH, client=client), payload)


def test_code_is_shown_once_and_accepts_loose_typing(capsys) -> None:
    code = setup_code.ready()
    assert setup_code.ready() == code
    assert capsys.readouterr().out.count(code) == 1
    assert setup_code.matches(f" {code.lower().replace('-', ' ')} ")
    assert not setup_code.matches("")
    setup_code.clear()
    assert not setup_code.matches(code)


@pytest.mark.parametrize("value, reason", [(None, "setup_code_required"), ("  ", "setup_code_required"), ("WRONG-CODE", "setup_code_invalid")])
def test_first_administrator_needs_the_code(fresh, value, reason) -> None:
    resp = _post(value)
    assert resp.status_code == 403
    assert _json_body(resp)["code"] == reason
    assert setup_code.ready() not in bytes(resp.body).decode()
    assert fresh["app_auth"]["username"] == ""
    assert fresh["app_auth"]["password"]["hash"] == ""


def test_the_right_code_works_once(fresh) -> None:
    code = setup_code.ready()
    assert _post(code).status_code == 200
    assert fresh["app_auth"]["username"] == "admin"
    assert fresh["app_auth"]["password"]["iterations"] == auth.PASSWORD_ITERATIONS
    assert not setup_code.matches(code)


def test_a_failed_save_keeps_the_code(fresh) -> None:
    code = setup_code.ready()
    resp = auth.api_set_credentials(_request(PATH), {"enabled": True, "username": "admin", "password": "short", "setup_code": code})
    assert resp.status_code == 400
    assert setup_code.matches(code)


def test_guessing_is_locked_out(fresh) -> None:
    code = setup_code.ready()
    for _ in range(3):
        _post("WRONG-CODE")
    resp = _post(code)
    assert resp.status_code == 429
    assert _json_body(resp)["code"] == "rate_limited"
    assert fresh["app_auth"]["username"] == ""


def test_login_reset_needs_the_code(monkeypatch) -> None:
    cfg = _auth_cfg()
    cfg["app_auth"]["reset_required"] = True
    monkeypatch.setattr(auth, "load_config", lambda: cfg)
    monkeypatch.setattr(auth, "save_config", lambda *_args, **_kwargs: None)
    assert _post().status_code == 403
    assert cfg["app_auth"]["reset_required"] is True
    assert _post(setup_code.ready()).status_code == 200


def test_status_never_returns_the_code(fresh) -> None:
    resp = auth.api_status(_request("/api/app-auth/status", method="GET"))
    assert _json_body(resp)["setup_required"] is True
    assert setup_code.ready() not in bytes(resp.body).decode()


def test_sign_in_strengthens_an_older_password_once(monkeypatch) -> None:
    cfg = _auth_cfg()
    uid = "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"
    cfg["app_auth"]["users"] = {uid: {"username": "sam", "enabled": True, "profile_id": "p1", "password": auth._password_hash("secrett3", iterations=260_000)}}
    monkeypatch.setattr(auth, "load_config", lambda: cfg)
    monkeypatch.setattr(auth, "save_config", lambda *_args, **_kwargs: None)

    wrong = auth.api_login(_request("/api/app-auth/login"), {"username": "admin", "password": "wrong"})
    assert wrong.status_code == 401
    assert cfg["app_auth"]["password"]["iterations"] == 260_000

    for name, password, record in (("admin", "secrett1", cfg["app_auth"]), ("sam", "secrett3", cfg["app_auth"]["users"][uid])):
        assert auth.api_login(_request("/api/app-auth/login"), {"username": name, "password": password}).status_code == 200
        assert record["password"]["iterations"] == auth.PASSWORD_ITERATIONS
        kept = dict(record["password"])
        assert auth.api_login(_request("/api/app-auth/login"), {"username": name, "password": password}).status_code == 200
        assert record["password"] == kept


UID = "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"


def _login_race(monkeypatch, name, password, change):
    import copy

    first = _auth_cfg()
    first["app_auth"]["users"] = {UID: {"username": "sam", "enabled": True, "profile_id": "p1", "password": auth._password_hash("secrett3", iterations=1_000)}}
    monkeypatch.setattr(auth, "PASSWORD_ITERATIONS", 1_000)
    latest = copy.deepcopy(first)
    change(latest["app_auth"])
    checks = []
    real = auth._password_matches
    monkeypatch.setattr(auth, "_password_matches", lambda *args: checks.append(1) or real(*args))
    monkeypatch.setattr(auth, "load_config", lambda: first)
    monkeypatch.setattr(auth, "_update_config", lambda mutator: (latest, mutator(latest)))
    resp = auth.api_login(_request("/api/app-auth/login"), {"username": name, "password": password})
    return resp.status_code, len(checks)


@pytest.mark.parametrize("name, password", [("admin", "secrett1"), ("sam", "secrett3")])
def test_sign_in_checks_the_password_once(monkeypatch, name, password) -> None:
    assert _login_race(monkeypatch, name, password, lambda a: None) == (200, 1)


@pytest.mark.parametrize("name, password, change", [
    ("admin", "secrett1", lambda a: a.update(password=auth._password_hash("changed-1", iterations=1_000))),
    ("admin", "secrett1", lambda a: a.update(username="owner")),
    ("sam", "secrett3", lambda a: a["users"][UID].update(password=auth._password_hash("changed-1", iterations=1_000))),
    ("sam", "secrett3", lambda a: a["users"][UID].update(enabled=False)),
    ("sam", "secrett3", lambda a: a["users"][UID].update(username="other")),
    ("sam", "secrett3", lambda a: a["users"].pop(UID)),
])
def test_a_change_during_sign_in_still_refuses(monkeypatch, name, password, change) -> None:
    assert _login_race(monkeypatch, name, password, change)[0] == 401


def test_a_password_strengthened_by_another_sign_in_still_works(monkeypatch) -> None:
    change = lambda a: a.update(password=auth._password_hash("secrett1", iterations=2_000))
    assert _login_race(monkeypatch, "admin", "secrett1", change) == (200, 2)
