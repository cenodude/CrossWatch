# /tests/test_share_token_redaction.py
# Share link tokens never reach logs, request errors or playlist run results
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import json
from types import SimpleNamespace

import pytest
import requests

import _logging
from cw_platform.orchestrator import _pairs_playlists
from providers.sync import _log as sync_log
from providers.sync import _mod_common

TOKEN = "0123456789abcdef0123456789abcdef"
APIKEY = "apikeyvalue987"
URL = f"https://api.mdblist.com/lists/share/{TOKEN}/items?apikey={APIKEY}&cursor=c"


@pytest.mark.parametrize(
    "text",
    [
        URL,
        f"share:{TOKEN}",
        f"target playlist not found: share:{TOKEN}",
        f"{{'playlist_id': 'share:{TOKEN}'}}",
        f"list_id=share:{TOKEN}, status=404",
        f"\x1b[94mshare:{TOKEN}\x1b[0m",
        f"id=SHARE:{TOKEN}",
        f"GET /lists/share/{TOKEN} (ConnectionError: Max retries exceeded with url: /lists/share/{TOKEN}?apikey=k)",
    ],
)
def test_redact_share_tokens(text):
    out = _logging.redact_share_tokens(text)
    assert TOKEN not in out and "share" in out.lower()


def test_redact_leaves_other_text_alone():
    for text in ["share: 5 items", "Shared by link", "/lists/user/37673", "sharepoint:x", "Share:Retreat (2024)", "smb://nas/fileshare:Movies", "list_id=share"]:
        assert _logging.redact_share_tokens(text) == text


def test_redact_keeps_surrounding_text_and_colors():
    assert _logging.redact_share_tokens(f"\x1b[94mshare:{TOKEN}\x1b[0m:done next") == "\x1b[94mshare:****\x1b[0m:done next"
    assert _logging.redact_share_tokens(f'"target \\"share:{TOKEN}\\" missing"') == '"target \\"share:****\\" missing"'


def test_central_log_redaction_covers_share_tokens():
    assert TOKEN not in _logging._redact_log_text(URL)
    assert TOKEN not in str(_logging._redact_log_value({"playlist_id": f"share:{TOKEN}", "error": URL}))


@pytest.mark.parametrize("fmt", ["kv", "json"])
def test_provider_log_lines_are_redacted(monkeypatch, capsys, fmt):
    monkeypatch.setenv("CW_LOG_FORMAT", fmt)
    monkeypatch.setenv("CW_LOG_LEVEL", "info")
    seen = []
    monkeypatch.setattr(sync_log, "_append_ui_log", lambda provider, line: seen.append(line))
    sync_log.log("MDBLIST", "http", "warn", "http_retry", url=URL, list_id=f"share:{TOKEN}")
    sync_log.log("MDBLIST", "playlists", "warn", "lookup_failed", error=f'target "share:{TOKEN}" missing')
    out = capsys.readouterr().out
    assert out and TOKEN not in out
    assert seen and all(TOKEN not in line for line in seen)
    if fmt == "json":
        rows = [json.loads(line) for line in out.splitlines() if line.strip()]
        assert rows[-1]["error"] == 'target "share:****" missing'


def test_request_error_text_is_redacted(monkeypatch):
    class Session:
        def request(self, method, url, **kwargs):
            raise requests.ConnectionError(f"Max retries exceeded with url: {url.split('mdblist.com', 1)[1]}")

    monkeypatch.setattr(_mod_common, "_http_log", lambda *a, **k: None)
    with pytest.raises(requests.RequestException) as err:
        _mod_common.request_with_retries(Session(), "GET", URL, max_retries=1)
    assert TOKEN not in str(err.value) and APIKEY not in str(err.value)


def test_playlist_run_failure_is_redacted(monkeypatch):
    stored, emitted = [], []
    mapping = {"id": "map1"}
    monkeypatch.setattr(_pairs_playlists, "resolve_pair_mappings", lambda cfg, pair: [mapping])

    def fail(*args, **kwargs):
        raise RuntimeError(f"request failed after retries: GET /lists/share/{TOKEN}/items?apikey={APIKEY}&cursor=c")

    monkeypatch.setattr(_pairs_playlists, "run_mapping", fail)
    monkeypatch.setattr(_pairs_playlists, "store_result", lambda m, result: stored.append(result))
    ctx = SimpleNamespace(providers={}, dry_run=False, emit=lambda event, **fields: emitted.append((event, fields)))
    totals = _pairs_playlists.run_playlist_mappings(ctx, "MDBLIST", "TRAKT", fcfg={}, full_cfg={}, pair={})
    assert totals["errors"] == 1
    assert stored and TOKEN not in stored[0]["error"] and APIKEY not in stored[0]["error"]
    errors = [fields for event, fields in emitted if event == "playlist:mapping:error"]
    assert errors and TOKEN not in errors[0]["error"] and APIKEY not in errors[0]["error"]


def test_ui_log_buffer_and_support_bundle_redact_share_tokens():
    import crosswatch
    from services import support

    line = f"[MDBLIST:http] WARN http_retry url={URL} list_id=share:{TOKEN}"
    assert TOKEN not in crosswatch._redact_secrets_in_text(line)
    assert TOKEN not in support._clean_log_line(line)
