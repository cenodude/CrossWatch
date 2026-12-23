# tests/test_bingebase_probes.py
# CrossWatch - BingeBase connection check, account info and quota status fields
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time
from typing import Any

import pytest

ME = {
    "user": {"id": "30407", "username": "pascal"},
    "plan": {"tier": "pro"},
    "token": {"scopes": ["read", "write", "scrobble"]},
    "connection": {"watched_percent": 80},
}


def _configured(**override: Any) -> dict[str, Any]:
    block = {
        "access_token": "bbat_secret",
        "refresh_token": "bbrt_secret",
        "expires_at": int(time.time()) + 86400,
        "username": "pascal",
        "user_id": "30407",
    }
    block.update(override)
    return {"bingebase": block}


@pytest.fixture()
def probes(monkeypatch: pytest.MonkeyPatch):
    from api import probesAPI
    from cw_platform import bingebase_http

    calls: list[str] = []
    answer: dict[str, Any] = {"code": 200, "body": json.dumps(ME), "error": ""}

    class _Answer:
        def __init__(self, code: int, text: str) -> None:
            self.status_code, self.text = code, text

    def fake_request(provider: str, session: Any, method: str, url: str, **_: Any) -> _Answer:
        calls.append(url)
        if answer["error"]:
            raise RuntimeError(answer["error"])
        return _Answer(answer["code"], answer["body"])

    from providers.auth import runtime

    monkeypatch.setattr(runtime, "request_with_auth", fake_request)
    monkeypatch.setattr(probesAPI.connection_status, "read", lambda *a, **k: {})
    monkeypatch.setattr(probesAPI.connection_status, "update", lambda *a, **k: None)
    probesAPI.invalidate_provider_caches("bingebase")
    bingebase_http.reset()
    yield probesAPI, calls, answer
    probesAPI._set_http_error("")
    bingebase_http.reset()


def test_bingebase_probe_key_redacts_tokens(probes) -> None:
    mod, _, _ = probes
    key = mod._probe_key("bingebase", _configured())

    assert "bbat_secret" not in key and "bbrt_secret" not in key
    assert key.startswith("bingebase|")
    assert mod._probe_key("bingebase", {"bingebase": {}}) == "bingebase|unconfigured"


def test_bingebase_configured_detection_needs_a_token(probes) -> None:
    mod, _, _ = probes

    assert mod._prov_configured(_configured(), "BINGEBASE", "default") is True
    assert mod._prov_configured({"bingebase": {"webhook_url": "https://bingebase.com/webhooks/kodi/x"}}, "BINGEBASE", "default") is False


def test_status_check_reads_me_once_for_connection_and_account(probes) -> None:
    mod, calls, _ = probes
    from providers.auth import _auth_BINGEBASE as auth

    assert mod._probe_bingebase_detail(_configured(), max_age_sec=0) == (True, "")
    assert calls == [auth.ME_URL]


def test_detail_probe_without_token_or_with_old_token_makes_no_call(probes) -> None:
    mod, calls, _ = probes

    assert mod._probe_bingebase_detail({"bingebase": {}}, max_age_sec=0) == (False, "BingeBase: missing authentication")
    old = {"bingebase": {"access_token": "kodi-token"}}
    assert mod._probe_bingebase_detail(old, max_age_sec=0) == (False, "BingeBase: reconnect required")
    assert calls == []


def test_detail_probe_401_asks_for_reconnect(probes) -> None:
    mod, _, answer = probes
    answer.update(code=401, body="{}")

    assert mod._probe_bingebase_detail(_configured(), max_age_sec=0) == (False, "BingeBase: reconnect required")


@pytest.mark.parametrize("code,error", [(429, ""), (200, "bingebase_day_limit"), (200, "bingebase_minute_limit")])
def test_rate_limit_keeps_the_connection(probes, code: int, error: str) -> None:
    mod, _, answer = probes
    answer.update(code=code, body="{}", error=error)

    assert mod._probe_bingebase_detail(_configured(), max_age_sec=0) == (True, "")
    info = mod.bingebase_user_info(_configured(), max_age_sec=0)
    assert info == {"username": "pascal", "user_id": "30407"}


def test_network_error_is_not_a_connection(probes) -> None:
    mod, _, answer = probes
    answer.update(error="ConnectionError")

    ok, reason = mod._probe_bingebase_detail(_configured(), max_age_sec=0)

    assert ok is False and "network error" in reason


def test_user_info_reports_plan_and_never_tokens(probes) -> None:
    mod, _, _ = probes

    info = mod.bingebase_user_info(_configured(), max_age_sec=0)

    assert info == {"username": "pascal", "user_id": "30407", "scopes": ["read", "write", "scrobble"], "plan": "pro", "vip": True}
    assert "secret" not in repr(info)


def test_user_info_free_plan_is_not_vip(probes) -> None:
    mod, _, answer = probes
    answer["body"] = json.dumps({**ME, "plan": {"tier": "free"}})

    info = mod.bingebase_user_info(_configured(), max_age_sec=0)

    assert info["plan"] == "free" and info["vip"] is False


def test_quota_fields_come_from_recorded_answers(probes) -> None:
    mod, calls, _ = probes
    from cw_platform import bingebase_http

    assert mod._bingebase_quota(_configured()) == {}
    bingebase_http.record_response("user:30407", 200, {"x-quota-limit": "2000", "x-quota-remaining": "1880", "x-quota-reset": "600"})

    fields = mod._bingebase_quota(_configured())

    assert (fields["daily_remaining"], fields["daily_limit"]) == (1880, 2000)
    assert fields["daily_resets_at"] > time.time()
    assert mod._bingebase_quota({"bingebase": {}}) == {}
    assert calls == []


def test_bingebase_is_registered_as_a_probe_provider(probes) -> None:
    mod, _, _ = probes

    assert "bingebase" in mod.PROVIDERS
    assert mod.PROBE_CFG_KEY["BINGEBASE"] == "bingebase"
    assert mod.DETAIL_PROBES["BINGEBASE"] is mod._probe_bingebase_detail
    assert mod.USERINFO_FNS["BINGEBASE"] is mod.bingebase_user_info


def test_status_shows_pro_crown_and_daily_quota() -> None:
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    core = (root / "assets" / "helpers" / "core.js").read_text(encoding="utf-8")
    status = (root / "assets" / "js" / "main-status.js").read_text(encoding="utf-8")

    assert 'providerKey === "BINGEBASE" && (info?.vip || info?.plan === "pro")' in core
    bb_tip = core.split('if (providerKey === "BINGEBASE" && info', 1)[1].split("if (providerKey", 1)[0]
    assert "META.dailyQuotaDetails" in bb_tip
    bb_case = status.split('case "BINGEBASE": {', 1)[1].split("case ", 1)[0]
    assert 'plan === "pro"' in bb_case and "meta.dailyQuotaDetails" in bb_case
