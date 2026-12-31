# CrossWatch test scripts
from __future__ import annotations

import json
from typing import Any

import pytest


class _Resp:
    def __init__(self, status_code: int = 200, payload: Any = None, headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = json.dumps(payload) if payload is not None else ""
        self.headers = headers or {}

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeHTTP:
    def __init__(self, responses: list[_Resp] | None = None) -> None:
        self.responses = list(responses or [])
        self.calls: list[dict[str, Any]] = []

    def __call__(self, adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        self.calls.append({"method": method, "url": url, **kwargs})
        if not self.responses:
            return _Resp(200, {"items": [], "hasMore": False})
        return self.responses.pop(0)


def _patch(monkeypatch: pytest.MonkeyPatch, module: Any, http: FakeHTTP) -> None:
    from providers.sync.punchplay import _common

    monkeypatch.setattr(_common, "punchplay_request", http)
    monkeypatch.setattr(module, "punchplay_request", http, raising=False)


class Adapter:
    def __init__(self) -> None:
        self.config: dict[str, Any] = {"punchplay": {"access_token": "at"}}
        self.instance_id = "default"
        self.session = None


# --- registration -------------------------------------------------------------

def test_module_is_registered_and_discoverable() -> None:
    from cw_platform.modules_registry import MODULES, load_sync_ops, sync_provider_names, sync_provider_supports_feature

    assert MODULES["SYNC"]["_mod_PUNCHPLAY"] == "providers.sync._mod_PUNCHPLAY"
    assert "PUNCHPLAY" in sync_provider_names()

    ops = load_sync_ops("PUNCHPLAY")
    assert ops is not None
    assert ops.name() == "PUNCHPLAY"
    assert ops.label() == "PunchPlay"
    assert dict(ops.features()) == {
        "watchlist": True, "ratings": True, "history": True, "progress": True, "playlists": True, "collection": True,
    }
    assert sync_provider_supports_feature("PUNCHPLAY", "history") is True
    assert sync_provider_supports_feature("PUNCHPLAY", "playlists") is True


def test_manifest_matches_validated_contract() -> None:
    from providers.sync._mod_PUNCHPLAY import get_manifest

    man = get_manifest()
    caps = man["capabilities"]

    assert man["name"] == "PUNCHPLAY"
    from providers.sync._mod_PUNCHPLAY import __VERSION__

    assert man["version"] == __VERSION__
    assert man["experimental"] is True
    assert man["bidirectional"] is True

    for feature in ("watchlist", "ratings", "history", "progress", "collection"):
        assert caps[feature]["observed_deletes"] is True, feature

    assert caps["ratings"]["scale"] == "1-10"
    assert caps["history"]["rewatch"] is True
    assert caps["history"]["event_history"] is True
    assert caps["history"]["rewatches"] == {"read": True, "write": True, "account_gate": False}
    assert caps["history"]["requires_watched_at"] is True
    for feature in ("watchlist", "ratings", "history"):
        assert caps[feature]["batch_size"] == 100
        assert caps[feature]["accepted_ids"] == ["tmdb", "imdb", "tvdb", "mal"]
    assert caps["collection"]["types"] == {"movies": True, "shows": True, "seasons": True, "episodes": False}
    assert caps["collection"]["default_format"] == "digital"


def test_ui_feature_flags_match_the_sync_manifest() -> None:
    import re
    from pathlib import Path

    from providers.sync._mod_PUNCHPLAY import get_manifest

    root = Path(__file__).resolve().parents[1]
    meta = (root / "assets" / "helpers" / "provider-meta.js").read_text(encoding="utf-8")
    line = next(ln for ln in meta.splitlines() if "PUNCHPLAY: { key:" in ln)

    features = get_manifest()["features"]
    for name, enabled in features.items():
        found = re.search(rf"\b{name}: (true|false)\b", line)
        assert found, f"provider-meta.js does not declare {name} for PUNCHPLAY"
        assert (found.group(1) == "true") is bool(enabled), (
            f"provider-meta.js {name}={found.group(1)} disagrees with manifest {name}={enabled}"
        )


def test_ops_is_configured_tracks_access_token() -> None:
    from providers.sync._mod_PUNCHPLAY import OPS

    assert OPS.is_configured({"punchplay": {"access_token": "at"}}) is True
    assert OPS.is_configured({"punchplay": {}}) is False
    assert OPS.is_configured({}) is False


# --- bulk write contract ------------------------------------------------------

def test_bulk_write_sends_required_idempotency_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 550}], "inserted": 1})])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [{"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}}])

    call = http.calls[0]
    assert call["method"] == "POST"
    assert call["url"].endswith("/sync/watchlist")
    key = call["headers"]["Idempotency-Key"]
    assert 8 <= len(key) <= 200
    assert res["confirmed_keys"] == ["tmdb:550"]


def test_bulk_batches_at_one_hundred_items(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": []}), _Resp(200, {"results": []})])
    _patch(monkeypatch, wl, http)

    items = [{"type": "movie", "title": f"M{i}", "ids": {"tmdb": str(1000 + i)}} for i in range(150)]
    wl.add(Adapter(), items)

    assert len(http.calls) == 2
    assert len(http.calls[0]["json"]["items"]) == 100
    assert len(http.calls[1]["json"]["items"]) == 50


def test_deferred_is_not_treated_as_unresolved(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": [
        {"index": 0, "status": "deferred", "reason": "unmatched", "client_item_id": "a"},
        {"index": 1, "status": "invalid", "error": "bad id"},
        {"index": 2, "status": "inserted", "resolved_tmdb_id": 550},
    ]})])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [
        {"type": "movie", "title": "A", "ids": {"imdb": "tt0000001"}},
        {"type": "movie", "title": "B", "ids": {"imdb": "tt0000002"}},
        {"type": "movie", "title": "C", "ids": {"tmdb": "550"}},
    ])

    assert res["deferred_keys"] == ["imdb:tt0000001"]
    assert res["unresolved_keys"] == ["imdb:tt0000002"]
    assert res["confirmed_keys"] == ["tmdb:550"]


def test_skipped_is_not_counted_as_confirmed(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": [
        {"index": 0, "status": "skipped", "resolved_tmdb_id": 550},
    ], "skipped": 1})])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [{"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}}])

    assert res["confirmed_keys"] == []
    assert res["skipped_keys"] == ["tmdb:550"]
    assert res["accepted_keys"] == ["tmdb:550"]


def test_module_result_treats_deferred_as_skipped_success(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync._mod_PUNCHPLAY import OPS
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": [
        {"index": 0, "status": "deferred", "reason": "unmatched", "client_item_id": "a"},
    ], "deferred": 1})])
    _patch(monkeypatch, wl, http)

    res = OPS.add({"punchplay": {"access_token": "at"}}, [
        {"type": "movie", "title": "A", "ids": {"imdb": "tt0000001"}},
    ], feature="watchlist")

    assert res["count"] == 0
    assert res["confirmed_keys"] == []
    assert res["deferred_keys"] == ["imdb:tt0000001"]
    assert res["skipped_keys"] == ["imdb:tt0000001"]
    assert res["accepted_keys"] == ["imdb:tt0000001"]
    assert res["unresolved_keys"] == []


def test_http_failure_marks_batch_unresolved(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(500, {"error": "server_error"})])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [{"type": "movie", "title": "A", "ids": {"tmdb": "550"}}])

    assert res["ok"] is False
    assert res["confirmed_keys"] == []
    assert res["unresolved_keys"] == ["tmdb:550"]


def test_history_conflict_retries_only_rejected_item_with_tmdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([
        _Resp(200, {"results": [
            {"index": 0, "status": "inserted"},
            {"index": 1, "status": "invalid", "reason": "not_found"},
            {"index": 2, "status": "invalid", "reason": "id_conflict"},
            {"index": 3, "status": "deferred", "reason": "unmatched"},
        ]}),
        _Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 113988}]}),
    ])
    _patch(monkeypatch, hi, http)
    items = [{
        "type": "episode", "show_ids": {"tmdb": "113988", "imdb": "tt13207736", "tvdb": "123", "mal": "456"},
        "ids": {"tmdb": str(700 + i)}, "season": 1, "episode": i + 1,
        "series_title": "DAHMER", "title": f"Episode {i + 1}", "watched_at": "2026-01-01T20:00:00Z",
    } for i in range(4)]

    res = hi.add(Adapter(), items)

    assert len(http.calls) == 2
    original = http.calls[0]["json"]["items"][2]
    expected = {k: v for k, v in original.items() if k not in ("imdb_id", "tvdb_id", "mal_id")}
    assert http.calls[1]["json"] == {"items": [expected]}
    assert original["imdb_id"] == "tt13207736"
    assert items[2]["show_ids"]["imdb"] == "tt13207736"
    assert http.calls[0]["headers"]["Idempotency-Key"] != http.calls[1]["headers"]["Idempotency-Key"]
    assert res["confirmed_keys"] == ["tmdb:113988#s01e01", "tmdb:113988#s01e03"]
    assert res["unresolved_keys"] == ["tmdb:113988#s01e02"]
    assert res["unresolved"][0]["reason"] == "not_found"
    assert res["deferred_keys"] == ["tmdb:113988#s01e04"]
    assert res["resolved_tmdb"] == {"tmdb:113988#s01e03": 113988}
    assert res["status_counts"] == {"inserted": 2, "invalid": 1, "deferred": 1}


@pytest.mark.parametrize("resource", ["history", "ratings", "watchlist"])
def test_resolver_unavailable_retries_unchanged_with_new_idempotency_key(monkeypatch: pytest.MonkeyPatch, resource: str) -> None:
    from providers.sync.punchplay import _common

    sleeps = []
    monkeypatch.setattr(_common.time, "sleep", sleeps.append)
    http = FakeHTTP([
        _Resp(200, {"results": [{"index": 0, "status": "deferred", "reason": "resolver_unavailable"}]}),
        _Resp(200, {"results": [{"index": 0, "status": "inserted"}]}),
    ])
    _patch(monkeypatch, _common, http)
    entries = [{"key": "tmdb:550", "payload": {"tmdb_id": 550, "imdb_id": "tt0137523", "kind": "movie"}}]

    res = _common.bulk_write(Adapter(), resource, entries, None, feature=resource)

    assert len(http.calls) == 2
    assert http.calls[0]["json"] == http.calls[1]["json"]
    assert http.calls[0]["headers"]["Idempotency-Key"] != http.calls[1]["headers"]["Idempotency-Key"]
    assert sleeps == [1.0]
    assert res["confirmed_keys"] == ["tmdb:550"]
    assert res["unresolved_keys"] == res["deferred_keys"] == []
    assert res["status_counts"] == {"inserted": 1}


@pytest.mark.parametrize("status,reason", [("invalid", "id_conflict"), ("deferred", "resolver_unavailable")])
def test_bulk_recovery_is_bounded_and_preserves_final_failure(monkeypatch: pytest.MonkeyPatch, status: str, reason: str) -> None:
    from providers.sync._mod_PUNCHPLAY import OPS
    from providers.sync.punchplay import _common, _watchlist as wl

    monkeypatch.setattr(_common.time, "sleep", lambda *_a: None)
    response = {"results": [{"index": 0, "status": status, "reason": reason, "error": "lookup failed"}]}
    http = FakeHTTP([_Resp(200, response), _Resp(200, response)])
    _patch(monkeypatch, wl, http)

    res = OPS.add({"punchplay": {"access_token": "at"}}, [
        {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}},
    ], feature="watchlist")

    assert len(http.calls) == 2
    assert res["count"] == 0
    assert res["confirmed_keys"] == []
    assert res["unresolved_keys"] == ["tmdb:550"]
    assert res["unresolved"] == [{
        "key": "tmdb:550", "status": status, "reason": reason, "error": "lookup failed",
        "item": {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}},
    }]
    assert not res.get("accepted_keys")
    assert not res.get("skipped_keys")
    assert not res.get("deferred_keys")


@pytest.mark.parametrize("ids", [{"tmdb": "550"}, {"imdb": "tt0137523", "tvdb": "123"}])
def test_id_conflict_without_tmdb_fallback_remains_unresolved(monkeypatch: pytest.MonkeyPatch, ids: dict[str, str]) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "invalid", "reason": "id_conflict"}]})])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [{"type": "movie", "ids": ids}])

    assert len(http.calls) == 1
    assert res["confirmed_keys"] == []
    assert len(res["unresolved_keys"]) == 1
    assert res["unresolved"][0]["reason"] == "id_conflict"


@pytest.mark.parametrize("response,expected_status", [
    (_Resp(503, {"error": "service_unavailable"}), "http:503"),
    (_Resp(200, {"results": []}), "missing_result"),
    (_Resp(200, {"results": [{"index": 0, "status": "invalid", "reason": "not_found"}]}), "invalid"),
])
def test_conflict_retry_failure_does_not_lose_original_key(monkeypatch: pytest.MonkeyPatch, response: _Resp, expected_status: str) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([
        _Resp(200, {"results": [
            {"index": 0, "status": "inserted"},
            {"index": 1, "status": "invalid", "reason": "id_conflict"},
        ]}),
        response,
    ])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [
        {"type": "movie", "ids": {"tmdb": "551"}},
        {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}},
    ])

    assert len(http.calls) == 2
    assert res["confirmed_keys"] == ["tmdb:551"]
    assert res["accepted_keys"] == ["tmdb:551"]
    assert res["unresolved_keys"] == ["tmdb:550"]
    assert res["unresolved"][0]["status"] == expected_status
    assert res["ok"] is (response.status_code == 200)


def test_request_in_progress_retries_same_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _common, _watchlist as wl

    monkeypatch.setattr(_common.time, "sleep", lambda *_a: None)
    http = FakeHTTP([
        _Resp(409, {"error": "request_in_progress"}),
        _Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 550}]}),
    ])
    _patch(monkeypatch, wl, http)

    res = wl.add(Adapter(), [{"type": "movie", "title": "A", "ids": {"tmdb": "550"}}])

    assert len(http.calls) == 2
    assert http.calls[0]["headers"]["Idempotency-Key"] == http.calls[1]["headers"]["Idempotency-Key"]
    assert res["confirmed_keys"] == ["tmdb:550"]


def test_bulk_recovery_keeps_separate_plays_with_the_same_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _common

    monkeypatch.setattr(_common.time, "sleep", lambda *_a: None)
    http = FakeHTTP([
        _Resp(200, {"results": [
            {"index": 0, "status": "inserted"},
            {"index": 1, "status": "invalid", "reason": "id_conflict"},
            {"index": 2, "status": "deferred", "reason": "resolver_unavailable"},
        ]}),
        _Resp(200, {"results": [
            {"index": 1, "status": "inserted"},
            {"index": 0, "status": "skipped"},
        ]}),
    ])
    _patch(monkeypatch, _common, http)
    entries = [{"key": "tmdb:550", "payload": {
        "tmdb_id": 550, "imdb_id": "tt0137523", "kind": "movie",
        "watched_at": f"2026-01-0{i + 1}T20:00:00Z", "client_item_id": f"play-{i}",
    }} for i in range(3)]

    res = _common.bulk_write(Adapter(), "history", entries, None, feature="history")

    assert len(http.calls) == 2
    retried = http.calls[1]["json"]["items"]
    assert [item["client_item_id"] for item in retried] == ["play-1", "play-2"]
    assert "imdb_id" not in retried[0]
    assert retried[1] == entries[2]["payload"]
    assert res["confirmed_keys"] == ["tmdb:550", "tmdb:550"]
    assert res["skipped_keys"] == ["tmdb:550"]
    assert res["unresolved_keys"] == res["deferred_keys"] == []
    assert res["status_counts"] == {"inserted": 2, "skipped": 1}


@pytest.mark.parametrize("exception_name", ["Timeout", "ConnectionError"])
@pytest.mark.parametrize("status,reason", [("invalid", "id_conflict"), ("deferred", "resolver_unavailable")])
def test_recovery_transport_failure_keeps_confirmed_items(config_base, monkeypatch, exception_name, status, reason):
    from unittest.mock import Mock

    import requests
    from cw_platform.orchestrator import _unresolved
    from cw_platform.orchestrator._applier import apply_add
    from providers.sync._mod_PUNCHPLAY import OPS
    from providers.sync.punchplay import _common

    monkeypatch.setattr(_unresolved, "STATE_DIR", config_base)
    monkeypatch.setattr(_common.time, "sleep", lambda *_a: None)
    request = Mock(side_effect=[
        _Resp(200, {"results": [
            {"index": 0, "status": "inserted"},
            {"index": 1, "status": status, "reason": reason},
        ]}),
        getattr(requests, exception_name)("transport failed"),
    ])
    monkeypatch.setattr(_common, "punchplay_request", request)
    items = [
        {"type": "movie", "ids": {"tmdb": "551"}},
        {"type": "movie", "ids": {"tmdb": "550", "imdb": "tt0137523"}},
    ]

    result = apply_add(
        dst_ops=OPS, cfg={"punchplay": {"access_token": "at"}}, dst_name="PUNCHPLAY", feature="watchlist",
        items=items, dry_run=False, emit=lambda *a, **kw: None, dbg=lambda *a, **kw: None,
        chunk_size=100, chunk_pause_ms=0,
    )

    assert request.call_count == 2
    assert result["ok"] is False
    assert result["confirmed"] == 1
    assert result["confirmed_keys"] == ["tmdb:551"]
    assert result["accepted_keys"] == ["tmdb:551"]
    assert result["unresolved"] == 1
    assert result["unresolved_keys"] == ["tmdb:550"]
    assert result["skipped"] == 0
    saved = _unresolved.load_unresolved_map("PUNCHPLAY", "watchlist", cross_features=False)
    assert set(saved) == {"tmdb:550"}
    assert _unresolved.load_unresolved_items("PUNCHPLAY")[0]["item"]["ids"] == items[1]["ids"]
    assert saved["tmdb:550"]["reason"] == f"write_failed:{exception_name}"


@pytest.mark.parametrize("mixed", [False, True])
@pytest.mark.parametrize("feature", ["history", "ratings", "watchlist"])
@pytest.mark.parametrize("status,reason", [("invalid", "id_conflict"), ("deferred", "resolver_unavailable")])
def test_exhausted_recovery_preserves_analyzer_reason(config_base, monkeypatch, mixed, feature, status, reason):
    import services.analyzer as analyzer
    from cw_platform.id_map import canonical_key
    from cw_platform.orchestrator import _unresolved
    from cw_platform.orchestrator._applier import _normalize
    from providers.sync._mod_PUNCHPLAY import OPS
    from providers.sync.punchplay import _common

    monkeypatch.setattr(_unresolved, "STATE_DIR", config_base)
    monkeypatch.setattr(_common.time, "sleep", lambda *_a: None)
    monkeypatch.setattr(analyzer, "_cfg", lambda: {})
    monkeypatch.setattr(analyzer, "_read_cw_state", lambda *_a: {
        path.name: json.loads(path.read_text()) for path in config_base.glob("*.json")
    })
    failed = {"type": "movie", "title": "Failed item", "ids": {"tmdb": "550", "imdb": "tt0137523"}, "rating": 8}
    if feature == "history":
        failed = {
            "type": "episode", "title": "Failed episode", "series_title": "DAHMER",
            "ids": {"tmdb": "700"}, "show_ids": {"tmdb": "113988", "imdb": "tt13207736"},
            "season": 1, "episode": 1, "watched_at": "2026-01-01T20:00:00Z",
        }
    items = ([{"type": "movie", "ids": {"tmdb": "551"}, "rating": 9, "watched_at": "2026-01-01T20:00:00Z"}] if mixed else []) + [failed]
    initial = ([{"index": 0, "status": "inserted"}] if mixed else []) + [{"index": int(mixed), "status": status, "reason": reason}]
    http = FakeHTTP([
        _Resp(200, {"results": initial}),
        _Resp(200, {"results": [{"index": 0, "status": status, "reason": reason}]}),
    ])
    _patch(monkeypatch, _common, http)

    raw = OPS.add({"punchplay": {"access_token": "at"}}, items, feature=feature)
    result = _normalize(raw, items, "apply:add", dst="PUNCHPLAY", feature=feature, emit=lambda *a, **kw: None)

    key = canonical_key(failed)
    assert len(http.calls) == 2
    assert raw["unresolved"][0]["item"] == failed
    assert result["confirmed"] == int(mixed)
    assert result["unresolved"] == 1
    assert result["failure_details"][key]["reason"] == reason
    saved = _unresolved.load_unresolved_map("PUNCHPLAY", feature, cross_features=False)
    assert set(saved) == {key}
    assert saved[key]["reason"] == reason
    records = analyzer._unresolved_records(None)
    assert records
    assert {row["key"] for row in records} == {key}
    assert {row["reason"] for row in records} == {reason}
    assert all(row["provider"] == "PUNCHPLAY" and row["feature"] == feature for row in records)


def test_indeterminate_retries_with_a_new_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([
        _Resp(409, {"error": "idempotency_indeterminate"}),
        _Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 550}]}),
    ])
    _patch(monkeypatch, wl, http)

    wl.add(Adapter(), [{"type": "movie", "title": "A", "ids": {"tmdb": "550"}}])

    assert http.calls[0]["headers"]["Idempotency-Key"] != http.calls[1]["headers"]["Idempotency-Key"]


def test_separate_bulk_writes_use_new_idempotency_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    item = {"type": "movie", "title": "A", "ids": {"tmdb": "550"}}

    first = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 550}]})])
    _patch(monkeypatch, wl, first)
    wl.add(Adapter(), [dict(item)])

    second = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 550}]})])
    _patch(monkeypatch, wl, second)
    wl.add(Adapter(), [dict(item)])

    assert first.calls[0]["headers"]["Idempotency-Key"] != second.calls[0]["headers"]["Idempotency-Key"]


# --- watchlist ----------------------------------------------------------------

def test_watchlist_remove_sets_remove_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "removed", "resolved_tmdb_id": 550}]})])
    _patch(monkeypatch, wl, http)

    wl.remove(Adapter(), [{"type": "movie", "title": "A", "ids": {"tmdb": "550"}}])

    assert http.calls[0]["json"]["items"][0]["remove"] is True


def test_watchlist_skips_externally_managed_lists(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 1, "isWatchlist": True, "externalSource": "trakt", "name": "Mirrored"},
        {"id": 2, "isWatchlist": True, "externalSource": None, "name": "Watchlist"},
        {"id": 3, "isWatchlist": False, "externalSource": None, "name": "Other"},
    ], "nextCursor": None})])
    _patch(monkeypatch, wl, http)

    found = wl.watchlist_ids(Adapter())

    assert [f["id"] for f in found] == [2]


def test_watchlist_index_parses_tmdb_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([
        _Resp(200, {"items": [{"id": 2, "isWatchlist": True, "externalSource": None}], "nextCursor": None}),
        _Resp(200, {"id": 2, "isWatchlist": True, "items": [
            {"id": 1, "tmdbId": 550, "type": "movie", "isAnime": False, "title": "Fight Club",
             "posterPath": None, "addedAt": "2026-01-01T00:00:00.000Z", "runtime": 139,
             "popularity": 1.0, "releaseDate": "1999-10-15T00:00:00.000Z", "watched": False},
        ]}),
        _Resp(200, {"items": [], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, wl, http)

    idx = wl.build_index(Adapter())

    assert idx == {"tmdb:550": {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "year": 1999, "added_at": "2026-01-01T00:00:00.000Z"}}
    assert http.calls[1]["url"].endswith("/lists/2")
    assert not http.calls[1]["url"].endswith("/lists/2/items")
    assert http.calls[2]["params"]["resource"] == "list_item"


def test_watchlist_index_uses_dynamic_items_endpoint_only_for_dynamic_lists(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([
        _Resp(200, {"items": [{"id": 7, "isWatchlist": True, "externalSource": None, "isDynamicList": True}], "nextCursor": None}),
        _Resp(200, {"items": [
            {"id": 1, "tmdbId": 551, "type": "movie", "title": "Dynamic Movie", "releaseDate": "2000-01-01T00:00:00.000Z"},
        ], "nextOffset": None, "total": 1}),
        _Resp(200, {"items": [], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, wl, http)

    idx = wl.build_index(Adapter())

    assert idx == {"tmdb:551": {"type": "movie", "ids": {"tmdb": "551"}, "title": "Dynamic Movie", "year": 2000}}
    assert http.calls[1]["url"].endswith("/lists/7/items")


def test_watchlist_index_merges_sync_snapshot_list_items(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([
        _Resp(200, {"items": [{"id": 2, "isWatchlist": True, "externalSource": None}], "nextCursor": None}),
        _Resp(200, {"id": 2, "isWatchlist": True, "items": []}),
        _Resp(200, {"items": [
            {"listId": 2, "tmdb_id": 550, "kind": "movie", "title": "Fight Club", "year": 1999},
            {"listId": 9, "tmdb_id": 551, "kind": "movie", "title": "Other List", "year": 2000},
        ], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, wl, http)

    idx = wl.build_index(Adapter())

    assert idx == {"tmdb:550": {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "year": 1999}}
    assert http.calls[2]["method"] == "GET"
    assert http.calls[2]["url"].endswith("/me/sync/snapshot")
    assert http.calls[2]["params"]["resource"] == "list_item"


def test_watchlist_snapshot_rows_keep_the_year_from_the_list(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _watchlist as wl

    http = FakeHTTP([
        _Resp(200, {"items": [{"id": 2, "isWatchlist": True, "externalSource": None}], "nextCursor": None}),
        _Resp(200, {"id": 2, "isWatchlist": True, "items": [
            {"id": 1, "tmdbId": 841, "type": "movie", "title": "Dune", "releaseDate": "1984-12-14T00:00:00.000Z"},
            {"id": 2, "tmdbId": 438631, "type": "movie", "title": "Dune", "releaseDate": "2021-09-15T00:00:00.000Z"},
        ]}),
        _Resp(200, {"items": [
            {"id": 1, "listId": 2, "tmdbId": 841, "kind": "movie", "title": "Dune", "addedAt": "2026-12-01T00:00:00.000Z"},
            {"id": 2, "listId": 2, "tmdbId": 438631, "kind": "movie", "title": "Dune", "addedAt": "2026-12-01T00:00:00.000Z"},
            {"id": 3, "listId": 2, "tmdbId": 550, "kind": "movie", "title": "Fight Club", "addedAt": "2026-12-01T00:00:00.000Z"},
        ], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, wl, http)

    idx = wl.build_index(Adapter())

    assert idx == {
        "tmdb:841": {"type": "movie", "ids": {"tmdb": "841"}, "title": "Dune", "year": 1984},
        "tmdb:438631": {"type": "movie", "ids": {"tmdb": "438631"}, "title": "Dune", "year": 2021},
        "tmdb:550": {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club"},
    }


# --- collection ---------------------------------------------------------------

def test_collection_index_reads_paged_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _collection as co

    http = FakeHTTP([
        _Resp(200, {"items": [
            {"id": 11, "kind": "movie", "sourceId": 550, "title": "Fight Club", "year": 1999, "format": "bluray"},
            {"id": 12, "kind": "show", "sourceId": 1399, "title": "Game of Thrones", "year": 2011, "season": 1, "format": "digital"},
        ], "nextCursor": "next"}),
        _Resp(200, {"items": [
            {"id": 13, "kind": "show", "sourceId": 1402, "title": "The Walking Dead", "year": 2010},
        ], "nextCursor": None}),
    ])
    _patch(monkeypatch, co, http)

    idx = co.build_index(Adapter())

    assert idx["tmdb:550"]["_punchplay_collection_id"] == "11"
    assert idx["tmdb:550"]["format"] == "bluray"
    assert idx["tmdb:1399#season:1"]["type"] == "season"
    assert idx["tmdb:1399#season:1"]["show_ids"] == {"tmdb": "1399"}
    assert idx["tmdb:1402#show"]["type"] == "show"
    assert http.calls[0]["params"] == {"limit": 200}
    assert http.calls[1]["params"] == {"limit": 200, "cursor": "next"}


def test_collection_index_reads_tmdb_id_for_tvdb_sourced_anime(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _collection as co

    def row(entry_id: int, season: int, **extra: Any) -> dict[str, Any]:
        return {"id": entry_id, "tmdbId": 19849, "type": "anime", "kind": "show", "isAnime": True, "mediaSource": "tvdb",
                "sourceId": 78960, "season": season, "title": "Blood+", "format": "digital", **extra}

    http = FakeHTTP([_Resp(200, {"items": [
        row(30607, 0),
        row(30609, 3),
        {"id": 30700, "kind": "show", "mediaSource": "tvdb", "sourceId": 78960, "season": 0, "title": "No tmdb"},
    ], "nextCursor": None})])
    _patch(monkeypatch, co, http)

    idx = co.build_index(Adapter())

    assert set(idx) == {"tmdb:19849#show", "tmdb:19849#season:3", "tvdb:78960"}
    assert idx["tmdb:19849#show"]["ids"] == {"tmdb": "19849", "tvdb": "78960"}
    assert idx["tmdb:19849#season:3"]["show_ids"] == {"tmdb": "19849", "tvdb": "78960"}
    assert idx["tmdb:19849#show"]["_punchplay_collection_id"] == "30607"


def test_collection_add_defaults_to_digital(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _collection as co

    http = FakeHTTP([_Resp(200, {"id": 99})])
    _patch(monkeypatch, co, http)

    res = co.add(Adapter(), [{"type": "movie", "title": "Fight Club", "year": 1999, "ids": {"tmdb": "550"}}])

    assert res["confirmed_keys"] == ["tmdb:550"]
    assert http.calls[0]["method"] == "POST"
    assert http.calls[0]["url"].endswith("/collection")
    assert http.calls[0]["json"] == {"kind": "movie", "sourceId": 550, "format": "digital", "title": "Fight Club", "year": 1999}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("bluray", "bluray"),
        ("Blu-ray", "bluray"),
        ("BD", "bluray"),
        ("4k_bluray", "4k_bluray"),
        ("4K Ultra HD Blu-ray", "4k_bluray"),
        ("UHD", "4k_bluray"),
        ("hd_dvd", "hd_dvd"),
        ("hddvd", "hd_dvd"),
        ("HD-DVD", "hd_dvd"),
        ("DVD", "dvd"),
        ("Digital", "digital"),
        ("vhs", "digital"),
        ("", "digital"),
    ],
)
def test_collection_format_normalizes_source_values(raw: str, expected: str) -> None:
    from providers.sync.punchplay import _collection as co

    assert co._format_value(Adapter(), {"format": raw}) == expected


def test_collection_add_sends_normalized_source_format(monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.id_map import minimal
    from providers.sync.punchplay import _collection as co

    http = FakeHTTP([_Resp(200, {"id": 99})])
    _patch(monkeypatch, co, http)

    planned = minimal({"type": "movie", "title": "Fight Club", "year": 1999, "ids": {"tmdb": "550"}, "format": "Blu-ray", "_floppy_collection_id": "3"})
    co.add(Adapter(), [planned])

    assert http.calls[0]["json"]["format"] == "bluray"


def test_collection_format_folds_bluray_with_4k_resolution() -> None:
    from providers.sync.punchplay import _collection as co

    assert co._format_value(Adapter(), {"format": "bluray", "media_info": {"resolution": "uhd_4k"}}) == "4k_bluray"
    assert co._format_value(Adapter(), {"format": "bluray", "media_info": {"resolution": "hd_1080p"}}) == "bluray"


def test_collection_add_supports_season_and_rejects_episode(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _collection as co

    http = FakeHTTP([_Resp(200, {"id": 99})])
    _patch(monkeypatch, co, http)

    res = co.add(Adapter(), [
        {"type": "season", "series_title": "Example", "show_ids": {"tmdb": "100"}, "season": 2},
        {"type": "episode", "show_ids": {"tmdb": "100"}, "season": 2, "episode": 4},
    ])

    assert res["confirmed_keys"] == ["tmdb:100#season:2"]
    assert res["unresolved_keys"] == ["tmdb:100#s02e04"]
    assert http.calls[0]["json"]["kind"] == "show"
    assert http.calls[0]["json"]["sourceId"] == 100
    assert http.calls[0]["json"]["season"] == 2


def test_collection_remove_uses_existing_collection_id(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _collection as co

    http = FakeHTTP([_Resp(204)])
    _patch(monkeypatch, co, http)

    res = co.remove(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}, "_punchplay_collection_id": "77"}])

    assert res["confirmed_keys"] == ["tmdb:550"]
    assert http.calls[0]["method"] == "DELETE"
    assert http.calls[0]["url"].endswith("/collection/77")


# --- ratings ------------------------------------------------------------------

def test_ratings_index_prefers_sync_snapshot_interaction(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _ratings as rt

    http = FakeHTTP([_Resp(200, {"items": [
        {"tmdbId": 550, "kind": "movie", "title": "Fight Club", "year": 1999, "rating": 8},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, rt, http)

    idx = rt.build_index(Adapter())

    assert idx == {"tmdb:550": {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "year": 1999, "rating": 8}}
    assert len(http.calls) == 1
    assert http.calls[0]["method"] == "GET"
    assert http.calls[0]["url"].endswith("/me/sync/snapshot")
    assert http.calls[0]["params"]["resource"] == "interaction"


def test_ratings_index_falls_back_to_user_ratings_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _ratings as rt

    http = FakeHTTP([
        _Resp(200, {"items": [], "hasMore": False, "nextAfter": None}),
        _Resp(200, {"items": [
            {"tmdbId": 551, "kind": "movie", "title": "Fallback Movie", "year": 2000, "rating": 7},
        ], "total": 1, "page": 1, "pageSize": 1, "hasMore": False}),
    ])
    _patch(monkeypatch, rt, http)

    idx = rt.build_index(Adapter())

    assert idx == {"tmdb:551": {"type": "movie", "ids": {"tmdb": "551"}, "title": "Fallback Movie", "year": 2000, "rating": 7}}
    assert http.calls[0]["url"].endswith("/me/sync/snapshot")
    assert http.calls[1]["method"] == "GET"
    assert http.calls[1]["url"].endswith("/me/ratings")


def test_ratings_round_to_integer_scale(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _ratings as rt

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "updated", "resolved_tmdb_id": 550}]})])
    _patch(monkeypatch, rt, http)

    rt.add(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}, "rating": 7.6}])

    sent = http.calls[0]["json"]["items"][0]
    assert sent["rating"] == 8
    assert isinstance(sent["rating"], int)


def test_ratings_remove_clears_with_null(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _ratings as rt

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "updated", "resolved_tmdb_id": 550}]})])
    _patch(monkeypatch, rt, http)

    rt.remove(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}, "rating": 8}])

    assert http.calls[0]["json"]["items"][0]["rating"] is None


def test_ratings_episode_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _ratings as rt

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "updated", "resolved_tmdb_id": 1399}]})])
    _patch(monkeypatch, rt, http)

    rt.add(Adapter(), [{"type": "episode", "ids": {"tmdb": "1399"}, "season": 1, "episode": 2, "rating": 9}])

    sent = http.calls[0]["json"]["items"][0]
    assert sent["scope"] == "episode"
    assert sent["season"] == 1 and sent["episode"] == 2


# --- history ------------------------------------------------------------------

def test_history_index_prefers_sync_snapshot_history(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 7, "kind": "movie", "tmdb_id": 550, "title": "Fight Club", "year": 1999, "watched_at": "2026-01-01T20:00:00.000Z"},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)

    idx = hi.build_index(Adapter())

    assert "tmdb:550" in idx
    assert http.calls[0]["method"] == "GET"
    assert http.calls[0]["url"].endswith("/me/sync/snapshot")
    assert http.calls[0]["params"]["resource"] == "history"
    assert http.calls[0]["params"]["limit"] == 500
    assert http.calls[0]["params"]["after"] == 0


def test_history_snapshot_pages_independently_of_legacy_history_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    rows = [
        {"id": i, "kind": "movie", "tmdb_id": i, "watched_at": "2026-01-01T20:00:00Z"}
        for i in range(1, 502)
    ]
    http = FakeHTTP([
        _Resp(200, {"items": rows[:500], "hasMore": True, "nextAfter": 500}),
        _Resp(200, {"items": rows[500:], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, hi, http)
    adapter = Adapter()

    idx = hi.build_index(adapter)

    assert len(idx) == 501
    assert "tmdb:501" in idx
    assert [call["params"] for call in http.calls] == [
        {"resource": "history", "after": 0, "limit": 500},
        {"resource": "history", "after": 500, "limit": 500},
    ]
    assert all(call["url"].endswith("/me/sync/snapshot") for call in http.calls)


def test_history_fallback_keeps_its_own_page_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([
        _Resp(200, {"items": [], "hasMore": False}),
        _Resp(200, {"items": [
            {"id": 1, "kind": "movie", "tmdb_id": 550, "watched_at": "2026-01-01T20:00:00Z"},
        ], "nextCursor": "next"}),
        _Resp(200, {"items": [
            {"id": 2, "kind": "movie", "tmdb_id": 551, "watched_at": "2026-01-02T20:00:00Z"},
        ], "nextCursor": None}),
    ])
    _patch(monkeypatch, hi, http)
    adapter = Adapter()
    adapter.config["punchplay"]["history_per_page"] = 50

    idx = hi.build_index(adapter)

    assert set(idx) == {"tmdb:550", "tmdb:551"}
    assert http.calls[0]["params"]["limit"] == 500
    assert [call["params"] for call in http.calls[1:]] == [
        {"limit": 100}, {"limit": 100, "cursor": "next"},
    ]
    assert all(call["url"].endswith("/me/history") for call in http.calls[1:])


def test_history_index_reads_episode_from_sync_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 49, "kind": "episode", "tmdb_id": 46260, "season": 1, "episode": 49,
         "title": "Naruto", "episode_title": "Lee's Hidden Strength", "watched_at": "2026-01-01T20:00:00.000Z"},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)

    idx = hi.build_index(Adapter())

    assert idx["tmdb:46260#s01e49"]["show_ids"] == {"tmdb": "46260"}
    assert idx["tmdb:46260#s01e49"]["season"] == 1
    assert idx["tmdb:46260#s01e49"]["episode"] == 49


def _renumbered_row(client_item_id: Any, **extra: Any) -> dict[str, Any]:
    return {"id": 13295519, "type": "episode", "mediaSource": "tvdb", "sourceId": 78960, "showTmdbId": 19849,
            "title": "Blood+", "season": 2, "episode": 1, "watchedAt": "2020-01-01T10:00:00.000Z",
            "clientItemId": client_item_id, **extra}


@pytest.mark.parametrize(
    ("client_item_id", "expected"),
    [
        ("cw:history:tmdb:19849#s01e14:2020-01-01T10:00:00.000Z", "tmdb:19849#s01e14"),
        ("cw:history:imdb:tt0482855#s01e14:2020-01-01T10:00:00.000Z", "tmdb:19849#s01e14"),
        ("cw:history:tmdb:19849#s01e14@1577872800:2020-01-01T10:00:00.000Z", "tmdb:19849#s01e14"),
        ("cw:history:tmdb:999#s01e14:2020-01-01T10:00:00.000Z", "tmdb:19849#s02e01"),
        ("cw:history:tmdb:19849:2020-01-01T10:00:00.000Z", "tmdb:19849#s02e01"),
        ("cw:0f3a9c", "tmdb:19849#s02e01"),
        ("other-app:tmdb:19849#s01e14", "tmdb:19849#s02e01"),
        (None, "tmdb:19849#s02e01"),
    ],
    ids=["written_key", "written_imdb_key", "written_event_key", "other_show", "no_episode", "hashed", "foreign_client", "missing"],
)
def test_history_index_restores_the_numbering_crosswatch_wrote(monkeypatch: pytest.MonkeyPatch, client_item_id: Any, expected: str) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [_renumbered_row(client_item_id)], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)

    idx = hi.build_index(Adapter())

    assert list(idx) == [expected]
    assert idx[expected]["show_ids"] == {"tmdb": "19849"}
    assert idx[expected]["_punchplay_history_ids"] == ["13295519"]


def test_history_written_play_reads_back_under_the_same_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    item = {"type": "episode", "show_ids": {"tmdb": "19849"}, "ids": {}, "season": 1, "episode": 14,
            "series_title": "Blood+", "watched_at": "2020-01-01T10:00:00Z"}
    write = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "inserted", "id": 13295519, "resolved_tmdb_id": 19849,
                                               "stored": {"season": 2, "episode": 1, "media_source": "tvdb", "source_id": 78960}}]})])
    _patch(monkeypatch, hi, write)
    res = hi.add(Adapter(), [item])
    sent = write.calls[0]["json"]["items"][0]

    read = FakeHTTP([_Resp(200, {"items": [_renumbered_row(sent["client_item_id"])], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, read)

    assert list(hi.build_index(Adapter())) == res["confirmed_keys"] == ["tmdb:19849#s01e14"]


@pytest.mark.parametrize("endpoint", ["snapshot", "history"])
@pytest.mark.parametrize(
    ("source", "client_id", "expected"),
    [
        ({"sourceSeason": 1, "sourceEpisode": 14}, None, "s01e14"),
        ({"sourceSeason": 1, "sourceEpisode": 14}, "other-app:play", "s01e14"),
        ({"sourceSeason": 1, "sourceEpisode": 14}, "cw:history:tmdb:19849#s02e01:2020-01-01T10:00:00Z", "s01e14"),
        ({"sourceSeason": 0, "sourceEpisode": 2}, None, "s00e02"),
        ({"sourceSeason": None, "sourceEpisode": 14}, None, "s02e01"),
        ({"sourceSeason": 1}, None, "s02e01"),
        ({"sourceSeason": -1, "sourceEpisode": 14}, None, "s02e01"),
        ({"sourceSeason": 1, "sourceEpisode": 0}, None, "s02e01"),
        ({"sourceSeason": True, "sourceEpisode": 14}, None, "s02e01"),
        ({"sourceSeason": "invalid", "sourceEpisode": 14}, "cw:history:tmdb:19849#s01e14:2020-01-01T10:00:00Z", "s01e14"),
    ],
)
def test_history_reads_source_coordinates(
    monkeypatch: pytest.MonkeyPatch, endpoint: str, source: dict[str, Any], client_id: str | None, expected: str,
) -> None:
    from providers.sync.punchplay import _history as hi

    responses = [_Resp(200, {"items": [_renumbered_row(client_id, **source)], "hasMore": False, "nextCursor": None})]
    if endpoint == "history":
        responses.insert(0, _Resp(200, {"items": [], "hasMore": False}))
    http = FakeHTTP(responses)
    _patch(monkeypatch, hi, http)

    idx = hi.build_index(Adapter())

    assert list(idx) == [f"tmdb:19849#{expected}"]
    assert idx[f"tmdb:19849#{expected}"]["_punchplay_history_ids"] == ["13295519"]


@pytest.mark.parametrize("event_mode", [False, True])
def test_history_source_coordinates_preserve_plays_and_delete_ids(monkeypatch: pytest.MonkeyPatch, event_mode: bool) -> None:
    from providers.sync.punchplay import _history as hi

    rows = [
        _renumbered_row(None, sourceSeason=1, sourceEpisode=14),
        {"id": 13295520, "data": _renumbered_row(None, id=13295520, sourceSeason=1, sourceEpisode=14,
                                                 watchedAt="2020-02-01T10:00:00.000Z")},
    ]
    http = FakeHTTP([_Resp(200, {"items": rows, "hasMore": False}), _Resp(204), _Resp(204)])
    _patch(monkeypatch, hi, http)
    adapter = Adapter()
    adapter.config["_cw_history_rewatches"] = event_mode

    idx = hi.build_index(adapter)

    assert len(idx) == (2 if event_mode else 1)
    assert all(key.startswith("tmdb:19849#s01e14") for key in idx)
    assert sorted(hid for item in idx.values() for hid in item["_punchplay_history_ids"]) == ["13295519", "13295520"]
    result = hi.remove(adapter, idx.values())
    assert result["ok"] is True
    assert {call["url"].rsplit("/", 1)[-1] for call in http.calls if call["method"] == "DELETE"} == {"13295519", "13295520"}


def test_history_client_item_id_is_per_play(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"results": [
        {"index": 0, "status": "inserted", "resolved_tmdb_id": 550},
        {"index": 1, "status": "inserted", "resolved_tmdb_id": 550},
    ]})])
    _patch(monkeypatch, hi, http)

    hi.add(Adapter(), [
        {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-01-01T20:00:00Z"},
        {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-06-01T20:00:00Z"},
    ])

    sent = http.calls[0]["json"]["items"]
    assert sent[0]["client_item_id"] != sent[1]["client_item_id"]
    assert sent[0]["watched_at"] == "2026-01-01T20:00:00.000Z"


def test_history_episode_identifies_by_show_id(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"results": [{"index": 0, "status": "inserted", "resolved_tmdb_id": 95396}]})])
    _patch(monkeypatch, hi, http)

    hi.add(Adapter(), [{
        "type": "episode", "show_ids": {"tmdb": "95396"}, "ids": {"tmdb": "111"},
        "season": 1, "episode": 2, "series_title": "Severance", "title": "Half Loop",
        "watched_at": "2026-07-18T20:00:00Z",
    }])

    sent = http.calls[0]["json"]["items"][0]
    assert sent["tmdb_id"] == 95396
    assert sent["kind"] == "episode"
    assert sent["season"] == 1 and sent["episode"] == 2
    assert sent["episode_title"] == "Half Loop"


def test_history_rejects_missing_watched_at(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP()
    _patch(monkeypatch, hi, http)

    res = hi.add(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])

    assert http.calls == []
    assert res["unresolved_keys"] == ["tmdb:550"]


def test_history_writes_unknown_watch_dates(monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.history_dates import unknown_watch
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"results": [
        {"index": 0, "status": "inserted", "resolved_tmdb_id": 389},
        {"index": 1, "status": "inserted", "resolved_tmdb_id": 60625},
    ]})])
    _patch(monkeypatch, hi, http)

    res = hi.add(Adapter(), [
        unknown_watch({"type": "movie", "ids": {"tmdb": "389"}, "title": "12 Angry Men"}),
        unknown_watch({"type": "episode", "show_ids": {"tmdb": "60625"}, "season": 1, "episode": 1}),
    ])

    sent = http.calls[0]["json"]["items"]
    assert [row["date_unknown"] for row in sent] == [True, True]
    assert all("watched_at" not in row for row in sent)
    assert sent[0]["client_item_id"] == "cw:history:tmdb:389:unknown"
    assert sorted(res["confirmed_keys"]) == ["tmdb:389", "tmdb:60625#s01e01"]


def test_history_index_reads_unknown_watch_dates(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 5, "type": "movie", "tmdbId": 389, "title": "12 Angry Men", "watchedAt": "2026-11-18T20:49:00.597Z", "dateUnknown": True},
        {"id": 6, "type": "movie", "tmdbId": 550, "title": "Fight Club", "watchedAt": "1970-01-01T00:00:00.000Z", "dateUnknown": True},
        {"id": 7, "type": "movie", "tmdbId": 550, "title": "Fight Club", "watchedAt": "2024-03-10T20:00:00.000Z", "dateUnknown": False},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)

    idx = hi.build_index(Adapter())

    undated = idx["tmdb:389"]
    assert "watched_at" not in undated
    assert undated["watched"] is True and undated["_cw_watched_state"] is True
    assert idx["tmdb:550"]["watched_at"] == "2024-03-10T20:00:00.000Z"
    assert sorted(idx["tmdb:550"]["_punchplay_history_ids"]) == ["6", "7"]


def test_history_rewatch_mode_keeps_unknown_watch_dates_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 6, "type": "movie", "tmdbId": 550, "title": "Fight Club", "watchedAt": "1970-01-01T00:00:00.000Z", "dateUnknown": True},
        {"id": 8, "type": "movie", "tmdbId": 550, "title": "Fight Club", "watchedAt": "1970-01-01T00:00:00.000Z", "dateUnknown": True},
        {"id": 7, "type": "movie", "tmdbId": 550, "title": "Fight Club", "watchedAt": "2024-03-10T20:00:00.000Z", "dateUnknown": False},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)
    adapter = Adapter()
    adapter.config["_cw_history_rewatches"] = True

    idx = hi.build_index(adapter)

    assert len(idx) == 3
    assert sum(1 for entry in idx.values() if entry.get("_cw_watched_state") is True and "watched_at" not in entry) == 2


def test_history_index_collects_entry_ids_for_rewatches(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 7, "kind": "movie", "tmdb_id": 550, "title": "Fight Club", "year": 1999, "watched_at": "2026-01-01T20:00:00.000Z"},
        {"id": 9, "kind": "movie", "tmdb_id": 550, "title": "Fight Club", "year": 1999, "watched_at": "2026-06-01T20:00:00.000Z"},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)

    idx = hi.build_index(Adapter())

    entry = idx["tmdb:550"]
    assert sorted(entry["_punchplay_history_ids"]) == ["7", "9"]
    assert entry["watched_at"] == "2026-06-01T20:00:00.000Z"


def test_history_rewatch_mode_indexes_each_play_event(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 7, "kind": "movie", "tmdb_id": 550, "title": "Fight Club", "year": 1999, "watched_at": "2026-01-01T20:00:00.000Z"},
        {"id": 9, "kind": "movie", "tmdb_id": 550, "title": "Fight Club", "year": 1999, "watched_at": "2026-06-01T20:00:00.000Z"},
    ], "hasMore": False, "nextAfter": None})])
    _patch(monkeypatch, hi, http)
    adapter = Adapter()
    adapter.config["_cw_history_rewatches"] = True

    idx = hi.build_index(adapter)

    assert len(idx) == 2
    assert all(key.startswith("tmdb:550@") for key in idx)
    assert all(entry["_cw_rewatch_sync"] is True for entry in idx.values())


def test_history_remove_deletes_each_entry_id(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(204), _Resp(204)])
    _patch(monkeypatch, hi, http)

    res = hi.remove(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}, "_punchplay_history_ids": ["7", "9"]}])

    assert [c["method"] for c in http.calls] == ["DELETE", "DELETE"]
    assert http.calls[0]["url"].endswith("/watch-history/7")
    assert res["confirmed_keys"] == ["tmdb:550"]


def test_history_episode_remove_without_entry_id_is_unresolved(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP()
    _patch(monkeypatch, hi, http)

    res = hi.remove(Adapter(), [{"type": "episode", "show_ids": {"imdb": "tt11280740"}, "season": 1, "episode": 2}])

    assert http.calls == []
    assert res["unresolved_keys"] == ["imdb:tt11280740#s01e02"]


def test_a_sync_removal_without_entry_ids_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(204)])
    _patch(monkeypatch, hi, http)
    monkeypatch.setattr(hi, "build_index", lambda _adapter: pytest.fail("a sync must not look up plays"))

    res = hi.remove(Adapter(), [{"type": "episode", "show_ids": {"tmdb": "95396"}, "season": 1, "episode": 2}, {"type": "movie", "ids": {"tmdb": "550"}}])

    assert res["unresolved_keys"] == ["tmdb:95396#s01e02"]
    assert [c["method"] for c in http.calls] == ["DELETE"]
    assert "/title/movie/" in http.calls[0]["url"]


@pytest.mark.parametrize("item", [
    {"type": "episode", "show_ids": {"tmdb": "95396"}, "season": 1, "episode": 2},
    {"type": "movie", "ids": {"tmdb": "550"}},
], ids=["episode", "movie"])
def test_history_remove_looks_up_every_play_once_without_entry_ids(monkeypatch: pytest.MonkeyPatch, item: dict[str, Any]) -> None:
    from providers.sync.punchplay import _history as hi

    reads: list[int] = []

    def index(_adapter: Any) -> dict[str, dict[str, Any]]:
        reads.append(1)
        return {hi._key_of(item): {**item, "_punchplay_history_ids": ["7", "9"]}}

    http = FakeHTTP(([_Resp(404)] if item["type"] == "movie" else []) + [_Resp(204), _Resp(204)])
    _patch(monkeypatch, hi, http)
    monkeypatch.setattr(hi, "build_index", index)

    from cw_platform import manual_mode

    with manual_mode.manual("PUNCHPLAY"):
        res = hi.remove(Adapter(), [item, {"type": "movie", "ids": {"tmdb": "603"}}])

    assert [c["url"].rsplit("/", 1)[-1] for c in http.calls if c["method"] == "DELETE"] == ["7", "9"]
    assert res["confirmed_keys"] == [hi._key_of(item), "tmdb:603"]
    assert len(reads) == 1


# --- progress -----------------------------------------------------------------

def test_progress_index_uses_in_progress_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([
        _Resp(200, [
            {"id": 4, "type": "movie", "tmdbId": 550, "title": "Fight Club", "year": 1999,
             "progressSeconds": 1800, "durationSeconds": 8340, "progressPercent": 21.58,
             "updatedAt": "2026-01-01T20:00:00.000Z", "nowPlaying": False},
        ]),
        _Resp(200, {"items": [], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert idx["tmdb:550"]["_punchplay_progress_id"] == "4"
    assert http.calls[0]["method"] == "GET"
    assert http.calls[0]["url"].endswith("/playback/in-progress")


def _renumbered_progress_row(**extra: Any) -> dict[str, Any]:
    return {"id": 141085, "type": "episode", "tmdbId": 19849, "showTmdbId": 19849, "showTitle": "Blood+",
            "season": 2, "episode": 7, "progressSeconds": 430, "durationSeconds": 1440, "progressPercent": 29.86,
            "updatedAt": "2026-10-12T21:44:46.320Z", "mediaSource": "tvdb", "sourceId": 78960,
            "progressKey": "tvdb:show:78960:S2:E7", **extra}


@pytest.mark.parametrize(
    ("in_progress", "snapshot", "expected"),
    [
        ({"sourceSeason": 1, "sourceEpisode": 20}, None, "tmdb:19849#s01e20"),
        ({"sourceSeason": 1, "sourceEpisode": 20}, {}, "tmdb:19849#s01e20"),
        ({}, {"sourceSeason": 1, "sourceEpisode": 20}, "tmdb:19849#s01e20"),
        ({}, {}, "tmdb:19849#s02e07"),
        ({"sourceSeason": None, "sourceEpisode": 20}, None, "tmdb:19849#s02e07"),
        ({"sourceSeason": 1, "sourceEpisode": 0}, None, "tmdb:19849#s02e07"),
    ],
    ids=["source_numbering", "snapshot_row_follows_in_progress", "snapshot_corrects_numbering", "no_source_numbering", "partial_source", "invalid_source"],
)
def test_progress_index_reads_source_numbering(
    monkeypatch: pytest.MonkeyPatch,
    in_progress: dict[str, Any],
    snapshot: dict[str, Any] | None,
    expected: str,
) -> None:
    from providers.sync.punchplay import _progress as pr

    snapshot_rows = [] if snapshot is None else [_renumbered_progress_row(**snapshot)]
    http = FakeHTTP([
        _Resp(200, [_renumbered_progress_row(**in_progress)]),
        _Resp(200, {"items": snapshot_rows, "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert list(idx) == [expected]
    assert idx[expected]["_punchplay_progress_id"] == "141085"
    assert idx[expected]["progress_ms"] == 430000


def test_progress_coordinate_correction_keeps_another_entry_at_the_old_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([
        _Resp(200, [_renumbered_progress_row(), _renumbered_progress_row(id=141086)]),
        _Resp(200, {"items": [_renumbered_progress_row(sourceSeason=1, sourceEpisode=20)], "hasMore": False}),
    ])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert set(idx) == {"tmdb:19849#s02e07", "tmdb:19849#s01e20"}
    assert idx["tmdb:19849#s02e07"]["_punchplay_progress_id"] == "141086"
    assert idx["tmdb:19849#s01e20"]["_punchplay_progress_id"] == "141085"


def test_progress_snapshot_source_coordinates_cover_items_missing_from_in_progress(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    rows = [
        _renumbered_progress_row(id=141100, season=1, episode=5, sourceSeason=1, sourceEpisode=5),
        _renumbered_progress_row(id=141101, sourceSeason=1, sourceEpisode=20),
        _renumbered_progress_row(id=141102, season=3, episode=5, sourceSeason=1, sourceEpisode=30),
        _renumbered_progress_row(id=141103, season=4, episode=1, sourceSeason=1, sourceEpisode=39),
    ]
    http = FakeHTTP([
        _Resp(200, [rows[0]]),
        _Resp(200, {"items": rows[:2], "hasMore": True, "nextAfter": 141101}),
        _Resp(200, {"items": rows[2:], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert set(idx) == {f"tmdb:19849#s01e{episode:02d}" for episode in (5, 20, 30, 39)}
    assert {item["_punchplay_progress_id"] for item in idx.values()} == {"141100", "141101", "141102", "141103"}
    assert all(item["progress_ms"] == 430000 for item in idx.values())
    assert http.calls[2]["params"]["after"] == 141101


def test_progress_index_does_not_read_continue_watching(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([
        _Resp(200, [
            {"id": 9, "type": "episode", "tmdbId": 5978363, "showTmdbId": 69478,
             "showTitle": "The Handmaid's Tale", "episodeTitle": "Exile", "season": 6, "episode": 2,
             "progressSeconds": 753.0, "durationSeconds": 3307.93, "progressPercent": 22.764,
             "updatedAt": "2026-07-31T19:43:27.000Z"},
        ]),
        _Resp(200, {"items": [], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert idx["tmdb:69478#s06e02"]["progress_ms"] == 753000
    assert not any("/me/continue-watching" in call["url"] for call in http.calls)


def test_continue_watching_show_rows_are_not_playback_items() -> None:
    from providers.sync.punchplay import _progress as pr

    row = {
        "showTmdbId": 138502, "sourceId": 41, "mediaSource": "tmdb", "title": "X-Men '97",
        "year": 2024, "overallPercent": 41.6, "minutesWatched": 132, "minutesRemaining": 185,
        "episodeRuntimeMinutes": 33, "lastWatchedAt": "2026-08-14T14:34:49.000Z",
        "lastWatchedSeason": 2, "lastWatchedEpisode": 2, "nextSeason": 2, "nextEpisode": 3,
    }

    assert pr._row_to_minimal(row) is None
    assert pr._drop_reason(row) == "show_row_not_a_playback_item"


def test_progress_index_merges_sync_snapshot_playback(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([
        _Resp(200, {"items": []}),
        _Resp(200, {"items": [
            {"id": 7, "type": "episode", "tmdbId": 5978363, "showTmdbId": 69478,
             "showTitle": "The Handmaid's Tale", "episodeTitle": "Exile", "season": 6, "episode": 2,
             "progressSeconds": 753.0, "durationSeconds": 3307.93, "progressPercent": 22.764,
             "updatedAt": "2026-07-31T19:43:27.000Z"},
        ], "hasMore": False, "nextAfter": None}),
    ])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert idx["tmdb:69478#s06e02"]["progress_ms"] == 753000
    assert http.calls[1]["url"].endswith("/me/sync/snapshot")
    assert http.calls[1]["params"]["resource"] == "playback"


def test_progress_write_uses_incomplete_stop_for_passive_sync(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {})])
    _patch(monkeypatch, pr, http)

    res = pr.add(Adapter(), [{
        "type": "movie", "title": "Fight Club", "year": 1999, "ids": {"tmdb": "550"},
        "progress_ms": 1800000, "duration_ms": 8340000,
    }])

    call = http.calls[0]
    assert call["url"].endswith("/playback/stop")
    assert call["json"]["media_type"] == "movie"
    assert round(call["json"]["progress"], 4) == 0.2158
    assert call["json"]["watched"] is False
    assert call["json"]["watched_threshold"] == 1.0
    assert res["confirmed_keys"] == ["tmdb:550"]


@pytest.mark.parametrize("duration", [None, 0, -1, float("inf"), 0.0001])
def test_progress_write_rejects_percentage_without_usable_duration(monkeypatch: pytest.MonkeyPatch, duration) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([])
    _patch(monkeypatch, pr, http)

    res = pr.add(Adapter(), [{
        "type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"},
        "progress_percent": 25, "duration_seconds": duration,
    }])

    assert [c for c in http.calls if c["method"] != "GET"] == []
    assert res["confirmed_keys"] == []
    assert res["unresolved_keys"] == ["tmdb:550"]
    assert res["unresolved"][0]["status"] == "missing_supported_id_or_position"


def test_progress_write_with_only_a_percent_uses_the_punchplay_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([
        _Resp(200, {"title": {"runtimeMinutes": 139}}), _Resp(200, {}),
        _Resp(200, {"runtimeMinutes": 56}), _Resp(200, {}),
    ])
    _patch(monkeypatch, pr, http)

    res = pr.add(Adapter(), [
        {"type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"}, "progress_percent": 40},
        {"type": "episode", "title": "S06E02", "series_title": "The Handmaid's Tale", "show_ids": {"tmdb": "69478"}, "season": 6, "episode": 2,
         "progress_percent": 25},
    ])

    gets = [(c["url"], c.get("params")) for c in http.calls if c["method"] == "GET"]
    assert gets == [(pr.URL_TITLE.format(kind="movie", title_id="550"), {"scope": "title"}),
                    (pr.URL_TITLE_EPISODE.format(title_id="69478", season=6, episode=2), None)]
    posts = [c["json"] for c in http.calls if c["method"] == "POST"]
    assert [(p["duration_seconds"], round(p["progress"], 2)) for p in posts] == [(8340.0, 0.4), (3360.0, 0.25)]
    assert res["confirmed_keys"] == ["tmdb:550", "tmdb:69478#s06e02"]


@pytest.mark.parametrize("position", [0, 120])
def test_progress_write_accepts_position_without_duration(monkeypatch: pytest.MonkeyPatch, position) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {})])
    _patch(monkeypatch, pr, http)

    res = pr.add(Adapter(), [{
        "type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"},
        "position_seconds": position,
    }])

    assert res["confirmed_keys"] == ["tmdb:550"]
    assert http.calls[0]["json"]["position_seconds"] == position
    assert "duration_seconds" not in http.calls[0]["json"]


def test_progress_write_accepts_percentage_with_duration(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {})])
    _patch(monkeypatch, pr, http)

    res = pr.add(Adapter(), [{
        "type": "movie", "title": "Fight Club", "ids": {"tmdb": "550"},
        "progress_percent": 25, "duration_seconds": 8000,
    }])

    assert res["confirmed_keys"] == ["tmdb:550"]
    assert http.calls[0]["json"]["progress"] == 0.25
    assert http.calls[0]["json"]["duration_seconds"] == 8000


def test_progress_write_uses_progress_action_for_now_playing(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {})])
    _patch(monkeypatch, pr, http)

    pr.add(Adapter(), [{
        "type": "movie", "title": "Fight Club", "year": 1999, "ids": {"tmdb": "550"},
        "progress_ms": 1800000, "duration_ms": 8340000, "now_playing": True,
    }])

    assert http.calls[0]["url"].endswith("/playback/progress")


def test_progress_write_does_not_confirm_ignored_response(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {"ok": True, "ignored": "old_event"})])
    _patch(monkeypatch, pr, http)

    res = pr.add(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}, "position_seconds": 1800, "duration_seconds": 8340}])

    assert res["ok"] is False
    assert res["confirmed_keys"] == []
    assert res["unresolved_keys"] == ["tmdb:550"]


def test_progress_write_reads_canonical_ms_fields() -> None:
    from providers.sync.punchplay import _progress as pr

    plex_item = {
        "type": "episode", "title": "Exile", "series_title": "The Handmaid's Tale",
        "season": 6, "episode": 2, "show_ids": {"tmdb": "69478"},
        "progress_at": "2026-07-31T19:43:27Z", "progress_ms": 753000, "duration_ms": 3307930,
    }

    payload = pr._playback_payload(plex_item)

    assert payload is not None
    assert payload["position_seconds"] == 753.0
    assert payload["duration_seconds"] == 3307.93
    assert round(payload["progress"], 4) == 0.2276


def test_progress_round_trip_is_lossless_for_two_way() -> None:
    from cw_platform.orchestrator._planner import diff_progress
    from providers.sync.punchplay import _progress as pr

    key = "tmdb:69478#s06e02"
    plex = {key: {
        "type": "episode", "title": "Exile", "series_title": "The Handmaid's Tale",
        "season": 6, "episode": 2, "show_ids": {"tmdb": "69478"},
        "progress_at": "2026-07-31T19:43:27Z", "progress_ms": 753000, "duration_ms": 3307930,
    }}
    punchplay_row = {
        "id": 7, "type": "episode", "tmdbId": 5978363, "showTmdbId": 69478,
        "showTitle": "The Handmaid's Tale", "episodeTitle": "Exile", "season": 6, "episode": 2,
        "progressSeconds": 753.0, "durationSeconds": 3307.93, "progressPercent": 22.764,
        "updatedAt": "2026-07-31T19:43:27.000Z",
    }

    mirrored = pr._row_to_minimal(punchplay_row)
    assert mirrored is not None
    assert mirrored["progress_ms"] == 753000
    assert mirrored["duration_ms"] == 3307930
    assert mirrored["progress_at"] == "2026-07-31T19:43:27.000Z"

    adds, removes = diff_progress(plex, {key: mirrored})
    assert (len(adds), len(removes)) == (0, 0)


def test_progress_index_enriches_missing_episode_series_title(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    monkeypatch.setattr(
        pr,
        "_metadata_show_detail",
        lambda adapter, show_ids: {"title": "House of the Dragon", "year": 2022},
    )

    item = pr._row_to_minimal({
        "id": 7,
        "type": "episode",
        "tmdbId": 5978363,
        "showTmdbId": 94997,
        "season": 2,
        "episode": 7,
        "progressSeconds": 1770.0,
        "durationSeconds": 3821.0,
    }, Adapter())

    assert item is not None
    assert item["series_title"] == "House of the Dragon"
    assert item["series_year"] == 2022
    assert item["show_ids"] == {"tmdb": "94997"}


def test_progress_sends_distinct_session_ids_per_title(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {}), _Resp(200, {})])
    _patch(monkeypatch, pr, http)

    adapter = Adapter()
    adapter.config = {"punchplay": {"access_token": "at", "device_id": "crosswatch-abc"}}

    pr.add(adapter, [
        {"type": "episode", "show_ids": {"tmdb": "69478"}, "season": 6, "episode": 2,
         "series_title": "The Handmaid's Tale", "position_seconds": 753, "duration_seconds": 3307},
        {"type": "episode", "show_ids": {"tmdb": "94997"}, "season": 2, "episode": 7,
         "series_title": "House of the Dragon", "position_seconds": 1770, "duration_seconds": 3821},
    ])

    a, b = http.calls[0]["json"], http.calls[1]["json"]

    assert a["playback_session_id"] != b["playback_session_id"]
    assert a["playback_session_id"] == "cw-default-tmdb:69478#s06e02"
    assert b["playback_session_id"] == "cw-default-tmdb:94997#s02e07"
    assert a["event_id"] != b["event_id"]
    assert a["device_id"] == b["device_id"] == "crosswatch-abc"
    assert isinstance(a["event_created_at"], int)


def test_progress_session_id_is_stable_but_event_id_is_fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    item = {"type": "movie", "ids": {"tmdb": "550"}, "position_seconds": 100, "duration_seconds": 8340}

    first = FakeHTTP([_Resp(200, {})])
    _patch(monkeypatch, pr, first)
    pr.add(Adapter(), [dict(item)])

    second = FakeHTTP([_Resp(200, {})])
    _patch(monkeypatch, pr, second)
    pr.add(Adapter(), [dict(item)])

    assert first.calls[0]["json"]["playback_session_id"] == second.calls[0]["json"]["playback_session_id"]
    assert first.calls[0]["json"]["event_id"] != second.calls[0]["json"]["event_id"]


def test_progress_index_reports_dropped_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(200, {"items": [
        {"id": 1, "type": "episode", "tmdbId": 111, "showTmdbId": 94997, "season": 2, "episode": 7},
        {"id": 2, "type": "episode", "tmdbId": 222, "showTmdbId": None, "season": 6, "episode": 2},
    ]})])
    _patch(monkeypatch, pr, http)

    idx = pr.build_index(Adapter())

    assert list(idx) == ["tmdb:94997#s02e07"]
    assert pr._drop_reason({"type": "episode", "showTmdbId": None}) == "episode_missing_show_tmdb_id"


def test_progress_remove_dismisses_in_progress_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay import _progress as pr

    http = FakeHTTP([_Resp(204)])
    _patch(monkeypatch, pr, http)

    res = pr.remove(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}, "_punchplay_progress_id": "4"}])

    assert http.calls[0]["method"] == "DELETE"
    assert http.calls[0]["url"].endswith("/playback/in-progress/4")
    assert res["confirmed_keys"] == ["tmdb:550"]


# --- canonical field contract -------------------------------------------------

def test_ratings_index_is_understood_by_the_planner() -> None:
    from cw_platform.orchestrator._planner import diff_ratings
    from providers.sync.punchplay import _ratings as rt

    key = "tmdb:550"
    src = {key: {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club",
                 "rating": 8, "rated_at": "2026-01-01T00:00:00Z"}}

    same = rt._to_minimal({"tmdbId": 550, "kind": "movie", "rating": 8.0,
                           "ratedAt": "2026-01-01T00:00:00Z", "title": "Fight Club"})
    assert same is not None
    assert same["rating"] == 8
    assert "rated_at" in same
    assert diff_ratings(src, {key: same})[0] == []

    differs = rt._to_minimal({"tmdbId": 550, "kind": "movie", "rating": 5.0,
                              "ratedAt": "2025-01-01T00:00:00Z", "title": "Fight Club"})
    assert differs is not None
    assert len(diff_ratings(src, {key: differs})[0]) == 1


def test_history_index_survives_event_normalisation() -> None:
    from cw_platform.history_events import minimal_history_item, provider_event_id
    from cw_platform.orchestrator._history_rewatches import filter_history_events
    from providers.sync.punchplay import _history as h

    item = h._row_to_minimal({
        "id": 7, "type": "movie", "tmdbId": 550, "title": "Fight Club",
        "year": 1999, "watchedAt": "2026-01-01T20:00:00.000Z",
    })
    assert item is not None
    assert item["watched_at"] == "2026-01-01T20:00:00.000Z"

    kept = filter_history_events({"tmdb:550": item}, event_mode=False)
    assert kept, "history item must survive filter_history_events"

    normalised = minimal_history_item(item)
    assert h.HISTORY_ID_FIELD in normalised, "delete ids must survive normalisation"
    assert h.HISTORY_EVENT_ID_FIELD in normalised
    assert provider_event_id(normalised) == "7"


def test_punchplay_history_fields_are_registered_in_shared_contract() -> None:
    from cw_platform.history_events import EVENT_ID_FIELDS, EVENT_META_FIELDS
    from providers.sync.punchplay import _history as h

    assert h.HISTORY_EVENT_ID_FIELD in EVENT_ID_FIELDS
    assert h.HISTORY_ID_FIELD in EVENT_META_FIELDS


# --- rate limits --------------------------------------------------------------

def test_documented_budgets_match_the_docs() -> None:
    from providers.sync.punchplay._common import RATE_BUDGETS

    assert RATE_BUDGETS["bulk"] == (30, 60.0)
    assert RATE_BUDGETS["playback"] == (120, 300.0)
    assert RATE_BUDGETS["sync_read"] == (120, 60.0)
    assert RATE_BUDGETS["history_read"] == (120, 60.0)
    assert RATE_BUDGETS["token_read"] == (300, 60.0)
    assert RATE_BUDGETS["token_write"] == (120, 60.0)


def test_endpoint_bucket_routing() -> None:
    from providers.sync.punchplay._common import _endpoint_bucket

    assert _endpoint_bucket("POST", "https://punchplay.tv/api/platform/v1/sync/history") == "bulk"
    assert _endpoint_bucket("POST", "https://punchplay.tv/api/platform/v1/sync/watchlist") == "bulk"
    assert _endpoint_bucket("POST", "https://punchplay.tv/api/platform/v1/playback/progress") == "playback"
    assert _endpoint_bucket("GET", "https://punchplay.tv/api/platform/v1/me/sync/snapshot") == "sync_read"
    assert _endpoint_bucket("GET", "https://punchplay.tv/api/platform/v1/me/history") == "history_read"
    assert _endpoint_bucket("GET", "https://punchplay.tv/api/platform/v1/me/lists") == "lists_read"
    assert _endpoint_bucket("GET", "https://punchplay.tv/api/platform/v1/me") is None


def test_governor_blocks_once_a_bucket_is_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay._common import RateGovernor

    slept: list[float] = []
    clock = {"t": 1000.0}
    gov = RateGovernor({"bulk": (3, 60.0), "token_write": (100, 60.0)})

    monkeypatch.setattr("providers.sync.punchplay._common.time.monotonic", lambda: clock["t"])
    monkeypatch.setattr("providers.sync.punchplay._common.time.sleep", lambda s: (slept.append(s), clock.__setitem__("t", clock["t"] + s)))

    url = "https://punchplay.tv/api/platform/v1/sync/history"
    for _ in range(3):
        assert gov.acquire("POST", url) == 0.0
    assert slept == []

    gov.acquire("POST", url)

    assert slept and abs(slept[0] - 60.0) < 0.01


def test_governor_backs_off_on_low_remaining_header(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.punchplay._common import RateGovernor

    clock = {"mono": 500.0, "wall": 1_000_000.0}
    slept: list[float] = []
    monkeypatch.setattr("providers.sync.punchplay._common.time.monotonic", lambda: clock["mono"])
    monkeypatch.setattr("providers.sync.punchplay._common.time.time", lambda: clock["wall"])
    monkeypatch.setattr("providers.sync.punchplay._common.time.sleep", lambda s: (slept.append(s), clock.__setitem__("mono", clock["mono"] + s)))

    gov = RateGovernor()
    url = "https://punchplay.tv/api/platform/v1/me/history"

    gov.observe("GET", url, {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(int(clock["wall"]) + 12)})
    gov.acquire("GET", url)

    assert slept and abs(slept[0] - 12.0) < 0.5


def test_governor_ignores_healthy_remaining_header() -> None:
    from providers.sync.punchplay._common import RateGovernor

    gov = RateGovernor()
    url = "https://punchplay.tv/api/platform/v1/me/history"
    gov.observe("GET", url, {"X-RateLimit-Remaining": "250", "X-RateLimit-Reset": "99999999999"})

    assert gov.acquire("GET", url) == 0.0


def test_session_rate_limit_activity_logs_periodic_summaries(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync import _mod_common as common

    events: list[dict[str, Any]] = []
    clock = {"t": 1000.0}
    session = common.HitSession("PUNCHPLAY", lambda *_args: None)
    session._rate_limiter_meta = {"get_per_sec": 2.0, "post_per_sec": 0.5}
    session._rl_log_every_s = 60.0
    session._rl_log_min_sleep_s = 0.5

    def fake_log(provider: str, feature: str, level: str, msg: str, **fields: Any) -> None:
        events.append({"provider": provider, "feature": feature, "level": level, "msg": msg, **fields})

    monkeypatch.setattr(common.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(common, "cw_log", fake_log)

    session._log_rate_limit_summary("POST", 1.7)
    clock["t"] += 30.0
    session._log_rate_limit_summary("POST", 1.7)
    assert events == []

    clock["t"] += 31.0
    session._log_rate_limit_summary("POST", 1.7)

    assert len(events) == 1
    assert events[0]["msg"] == "client throttle activity"
    assert events[0]["bucket"] == "POST"
    assert events[0]["events"] == 3
    assert events[0]["configured_rps"] == 0.5


def test_budgets_are_configurable() -> None:
    from providers.sync.punchplay._common import budgets_from_cfg

    out = budgets_from_cfg({"rate_limit": {"bulk_per_min": 10, "playback_per_5min": 60}})

    assert out["bulk"] == (10, 60.0)
    assert out["playback"] == (60, 300.0)
    assert out["sync_read"] == (120, 60.0)


def test_default_config_exposes_rate_limits() -> None:
    from cw_platform.config_base import DEFAULT_CFG

    rl = DEFAULT_CFG["punchplay"]["rate_limit"]

    assert rl["bulk_per_min"] == 30
    assert rl["playback_per_5min"] == 120
    assert rl["sync_read_per_min"] == 120


# --- module dispatch ----------------------------------------------------------

def test_dry_run_does_not_hit_the_api(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync._mod_PUNCHPLAY import OPS
    from providers.sync.punchplay import _common

    http = FakeHTTP()
    monkeypatch.setattr(_common, "punchplay_request", http)

    cfg = {"punchplay": {"access_token": "at"}}
    res = OPS.add(cfg, [{"type": "movie", "ids": {"tmdb": "550"}}], feature="watchlist", dry_run=True)

    assert http.calls == []
    assert res["dry_run"] is True
    assert res["count"] == 1


def test_unsupported_feature_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync._mod_PUNCHPLAY import OPS

    res = OPS.add({"punchplay": {"access_token": "at"}}, [], feature="playlists")

    assert res["unsupported"] is True
    assert res["count"] == 0


@pytest.mark.parametrize("plays,deleted", [([{"id": 7}, {"id": 9}], ["7", "9"]), ([], [])], ids=["watched", "not_watched"])
def test_a_manual_movie_removal_reads_only_that_movie(monkeypatch: pytest.MonkeyPatch, plays: list[dict[str, Any]], deleted: list[str]) -> None:
    from cw_platform import manual_mode
    from providers.sync.punchplay import _history as hi

    http = FakeHTTP([_Resp(200, {"title": {}, "watchHistory": plays}), _Resp(204), _Resp(204)])
    _patch(monkeypatch, hi, http)
    monkeypatch.setattr(hi, "build_index", lambda _adapter: pytest.fail("one movie must not read the whole history"))

    with manual_mode.manual("PUNCHPLAY"):
        res = hi.remove(Adapter(), [{"type": "movie", "ids": {"tmdb": "550"}}])

    assert http.calls[0]["method"] == "GET" and http.calls[0]["url"].endswith("/title/movie/550")
    assert [c["url"].rsplit("/", 1)[-1] for c in http.calls if c["method"] == "DELETE"] == deleted
    assert res["confirmed_keys"] == ["tmdb:550"]
