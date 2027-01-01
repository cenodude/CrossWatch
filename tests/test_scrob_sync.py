# CrossWatch test scripts
from __future__ import annotations

import json
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Any

import pytest
import requests

from providers.sync import _mod_SCROB as mod
from providers.sync.scrob import _collection, _common, _history, _progress, _ratings, _watchlist
from cw_platform.id_map import minimal as id_minimal


@dataclass
class ResponseStub:
    status_code: int = 200
    payload: Any = None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return json.dumps(self.payload) if self.payload is not None else ""

    def json(self) -> Any:
        if self.payload is None:
            raise ValueError("no json")
        return self.payload


class FakeAdapter:
    def __init__(self, routes: dict[tuple[str, str], Any] | None = None) -> None:
        self.config = {
            "scrob": {
                "server_url": "http://host:7330",
                "api_key": "KEY",
                "username": "u",
                "password": "p",
                "api_prefix": "/api/proxy",
                "access_token": "JWT",
                "expires_at": 4102444800,
                "watchlist_name": "Watchlist",
            }
        }
        self.raw_cfg = self.config
        self.instance_id = "default"
        self.session = object()
        self.routes = routes or {}
        self.calls: list[dict[str, Any]] = []

    def respond(self, method: str, path: str, **kwargs: Any) -> Any:
        self.calls.append({"method": method, "path": path, **kwargs})
        handler = self.routes.get((method, path))
        if handler is None:
            return ResponseStub(200, {})
        return handler(kwargs) if callable(handler) else handler


@pytest.mark.parametrize("provider", [_progress, _ratings, _collection, _watchlist])
@pytest.mark.parametrize("operation", ["add", "remove"])
def test_failed_writes_preserve_reason_and_source_item(monkeypatch, provider, operation):
    items = [
        {"type": "movie", "ids": {"tmdb": str(tmdb)}, "title": title, "rating": 7,
         "progress_percent": 40, "duration_ms": 100000, "_scrob_media_id": str(tmdb),
         "_scrob_list_id": "1", "_scrob_list_item_id": str(tmdb)}
        for tmdb, title in [(550, "First movie"), (551, "Second movie")]
    ]
    monkeypatch.setattr(provider, "scrob_request", lambda *a, **kw: ResponseStub(503, {"detail": "unavailable"}))
    if provider is _progress:
        monkeypatch.setattr(provider, "webhook_post", lambda *a, **kw: ResponseStub(503, {}))
    if provider is _watchlist:
        monkeypatch.setattr(provider, "resolve_list_id", lambda *a, **kw: 1)
    result = getattr(provider, operation)(FakeAdapter(), iter(items))
    assert len(result["unresolved"]) == 2
    assert not result["confirmed_keys"]
    for row, item in zip(result["unresolved"], items):
        assert row["status"] == row["reason"] == "http:503"
        assert row["item"] == id_minimal(item)


@pytest.mark.parametrize("provider,operation,item,reason", [
    (_progress, "add", {"type": "movie", "ids": {"tmdb": "550"}, "progress_percent": 95, "duration_ms": 100000}, "outside_supported_progress_window"),
    (_progress, "add", {"type": "movie", "ids": {"tmdb": "550"}}, "missing_duration_or_percent"),
    (_progress, "remove", {"type": "movie", "ids": {"tmdb": "550"}}, "missing_scrob_media_id"),
    (_ratings, "add", {"type": "movie", "ids": {"tmdb": "550"}}, "missing_supported_id_or_rating"),
    (_collection, "add", {"type": "movie", "ids": {"imdb": "tt0137523"}}, "missing_supported_id_or_type"),
    (_watchlist, "add", {"type": "movie", "ids": {"imdb": "tt0137523"}}, "missing_supported_id_or_type"),
])
def test_validation_failures_preserve_reason_and_source_item(provider, operation, item, reason):
    result = getattr(provider, operation)(FakeAdapter(), [item])
    row = result["unresolved"][0]
    assert row["reason"] == row["status"] == reason
    assert row["item"] == id_minimal(item)


def test_watchlist_creation_failure_preserves_each_source(monkeypatch):
    monkeypatch.setattr(_watchlist, "resolve_list_id", lambda *a, **kw: None)
    items = [{"type": "movie", "ids": {"tmdb": str(tmdb)}} for tmdb in (550, 551)]
    rows = _watchlist.add(FakeAdapter(), iter(items))["unresolved"]
    assert [row["item"] for row in rows] == [id_minimal(item) for item in items]
    assert all(row["reason"] == "watchlist_unavailable" for row in rows)


@pytest.mark.parametrize("raises", [True, False])
def test_progress_transport_or_body_failure_has_a_stable_reason(monkeypatch, raises):
    def respond(*args, **kwargs):
        if raises:
            raise TimeoutError("transport detail")
        return ResponseStub(200, {"status": "ignored"})

    monkeypatch.setattr(_progress, "webhook_post", respond)
    item = {"type": "movie", "ids": {"tmdb": "550"}, "progress_percent": 40, "duration_ms": 100000}
    row = _progress.add(FakeAdapter(), [item])["unresolved"][0]
    assert row["reason"] == "progress_write_failed"
    assert row["status"] == ("TimeoutError" if raises else "http:200")
    assert row["item"] == id_minimal(item)


@pytest.fixture(autouse=True)
def _patch_transport(monkeypatch: pytest.MonkeyPatch):
    from providers.sync.scrob import _common

    def fake_request(adapter: Any, method: str, path: str, **kwargs: Any) -> ResponseStub:
        return adapter.respond(method, path, **kwargs)

    def fake_webhook(adapter: Any, path: str, payload: Any) -> ResponseStub:
        return adapter.respond("POST", path, json=payload)

    for module in (_common, _history, _ratings, _progress, _watchlist, _collection):
        if hasattr(module, "scrob_request"):
            monkeypatch.setattr(module, "scrob_request", fake_request)
        if hasattr(module, "webhook_post"):
            monkeypatch.setattr(module, "webhook_post", fake_webhook)
    yield


def history_row(**over: Any) -> dict[str, Any]:
    row = {
        "id": 11,
        "media": {"id": 5, "tmdb_id": 550, "type": "movie", "title": "Fight Club", "release_date": "1999-10-15"},
        "watched_at": "2026-08-01T20:00:00",
        "progress_seconds": 8340,
        "progress_percent": 1.0,
        "completed": True,
        "play_count": 1,
    }
    row.update(over)
    return row


def episode_row(**over: Any) -> dict[str, Any]:
    row = {
        "id": 21,
        "media": {
            "id": 9,
            "tmdb_id": 63056,
            "type": "episode",
            "title": "Winter Is Coming",
            "season_number": 1,
            "episode_number": 1,
            "show_title": "Game of Thrones",
            "show_tmdb_id": 1399,
            "show_tvdb_id": 121361,
        },
        "watched_at": "2026-08-02T21:30:00",
        "completed": True,
        "play_count": 1,
    }
    row.update(over)
    return row


def test_manifest_declares_supported_features_only():
    manifest = mod.get_manifest()
    assert manifest["name"] == "SCROB"
    assert manifest["version"] == mod.__VERSION__
    assert manifest["bidirectional"] is True
    assert manifest["features"] == {"watchlist": True, "ratings": True, "history": True, "progress": True, "playlists": True, "collection": True}


def test_capabilities_declare_event_history_and_rewatches():
    caps = mod.OPS.capabilities()
    assert caps["history"]["event_history"] is True
    assert caps["history"]["rewatches"] == {"read": True, "write": True, "account_gate": False}
    assert caps["progress"]["write_window_percent"] == {"min": 5, "max": 90}


def test_registry_discovers_scrob():
    from cw_platform.modules_registry import load_sync_ops, sync_provider_names, sync_provider_supports_feature

    assert "SCROB" in sync_provider_names()
    assert load_sync_ops("SCROB") is mod.OPS
    assert sync_provider_supports_feature("scrob", "history") is True
    assert sync_provider_supports_feature("scrob", "collection") is True
    assert sync_provider_supports_feature("scrob", "playlists") is True


def test_is_configured_checks_instances():
    assert mod.OPS.is_configured({}) is False
    assert mod.OPS.is_configured({"scrob": {"server_url": "http://s", "api_key": "k", "username": "u", "password": "p"}}) is True
    nested = {"scrob": {"instances": {"second": {"server_url": "http://s", "api_key": "k", "username": "u", "password": "p"}}}}
    assert mod.OPS.is_configured(nested) is True


def test_history_index_keys_are_event_scoped():
    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {"results": [history_row()], "total_pages": 1})})
    index = _history.build_index(adapter)
    (key, item), = index.items()
    expected = int(datetime(2026, 8, 1, 20, 0, tzinfo=timezone.utc).timestamp())
    assert key.endswith(f"@{expected}")
    assert item["ids"]["tmdb"] == "550"
    assert item["watched_at"] == "2026-08-01T20:00:00.000Z"
    assert item["_scrob_history_id"] == "11"
    assert item["_scrob_media_id"] == "5"

    from cw_platform.history_events import is_history_event_key

    assert is_history_event_key(key)


def test_history_index_keeps_multiple_plays_of_the_same_item():
    rows = [
        history_row(id=11, watched_at="2026-08-01T20:00:00"),
        history_row(id=12, watched_at="2026-07-01T20:00:00"),
        history_row(id=13, watched_at="2025-01-05T09:00:00"),
    ]
    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {"results": rows, "total_pages": 1})})
    index = _history.build_index(adapter)
    assert len(index) == 3
    assert {item["_scrob_history_id"] for item in index.values()} == {"11", "12", "13"}
    assert len({item["watched_at"] for item in index.values()}) == 3


def test_history_index_disambiguates_identical_timestamps():
    rows = [history_row(id=11), history_row(id=12)]
    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {"results": rows, "total_pages": 1})})
    index = _history.build_index(adapter)
    assert len(index) == 2
    assert any("~h12" in key for key in index)


def test_history_index_maps_episodes_to_show_scoped_keys():
    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {"results": [episode_row()], "total_pages": 1})})
    index = _history.build_index(adapter)
    (key, item), = index.items()
    assert "s01e01" in key
    assert item["type"] == "episode"
    assert item["show_ids"] == {"tmdb": "1399", "tvdb": "121361"}
    assert item["season"] == 1 and item["episode"] == 1
    assert item["series_title"] == "Game of Thrones"


def test_history_index_skips_incomplete_rows():
    rows = [history_row(completed=False), history_row(id=14, media={"id": 1, "tmdb_id": None, "type": "movie", "title": "x"})]
    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {"results": rows, "total_pages": 1})})
    assert _history.build_index(adapter) == {}


def test_history_index_follows_pagination():
    pages = {
        1: {"results": [history_row(id=1, watched_at="2026-08-01T20:00:00")], "total_pages": 2},
        2: {"results": [history_row(id=2, watched_at="2026-08-02T20:00:00")], "total_pages": 2},
    }
    adapter = FakeAdapter({("GET", "history"): lambda kw: ResponseStub(200, pages[kw["params"]["page"]])})
    assert len(_history.build_index(adapter)) == 2


@pytest.mark.parametrize("total", [50_000, 50_001])
def test_history_index_reads_past_old_page_cap(total: int):
    def page(kw: Any) -> ResponseStub:
        number = kw["params"]["page"]
        size = kw["params"]["page_size"]
        start = (number - 1) * size
        return ResponseStub(200, {
            "results": [history_row(id=i + 1) for i in range(start, min(start + size, total))],
            "page": number,
            "total_pages": (total + size - 1) // size,
            "total_results": total,
        })

    adapter = FakeAdapter({("GET", "history"): page})
    adapter.config["scrob"]["history_max_pages"] = 1

    index = _history.build_index(adapter)

    assert len(index) == total
    assert {row["_scrob_history_id"] for row in index.values()} == {str(i) for i in range(1, total + 1)}
    assert [call["params"]["page"] for call in adapter.calls] == list(range(1, (total + 99) // 100 + 1))


def test_history_index_rejects_changing_total():
    from providers.sync.scrob._common import ScrobError

    def page(kw: Any) -> ResponseStub:
        number = kw["params"]["page"]
        return ResponseStub(200, {"results": [history_row(id=number)], "total_pages": 3, "total_results": number + 2})

    with pytest.raises(ScrobError, match="scrob_history_total_changed:3->4"):
        _history.build_index(FakeAdapter({("GET", "history"): page}))


def test_history_index_rejects_missing_rows_on_last_page():
    from providers.sync.scrob._common import ScrobError

    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {
        "results": [history_row()], "total_pages": 1, "total_results": 2,
    })})

    with pytest.raises(ScrobError, match="scrob_history_incomplete_read:1/2"):
        _history.build_index(adapter)


def test_history_index_can_be_cancelled_between_pages(monkeypatch: pytest.MonkeyPatch):
    from cw_platform.run_control import SyncCancelled
    from providers.sync.scrob import _common

    adapter = FakeAdapter({("GET", "history"): ResponseStub(200, {
        "results": [history_row()], "total_pages": 2, "total_results": 2,
    })})

    def cancel():
        if adapter.calls:
            raise SyncCancelled()

    monkeypatch.setattr(_common, "raise_if_cancelled", cancel)

    with pytest.raises(SyncCancelled):
        _history.build_index(adapter)
    assert len(adapter.calls) == 1


def test_history_add_sends_watched_at_for_movies():
    adapter = FakeAdapter({("POST", "history"): ResponseStub(200, {"status": "ok"})})
    item = {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-08-01T20:00:00.000Z", "_cw_event_key": "tmdb:550@1754078400"}
    result = _history.add(adapter, [item])
    assert result["ok"] and result["confirmed_keys"] == ["tmdb:550@1754078400"]
    body = adapter.calls[0]["json"]
    assert body == {"completed": True, "watched_at": "2026-08-01T20:00:00.000Z", "media_type": "movie", "tmdb_id": 550, "source": "crosswatch"}


def test_history_add_event_keys_are_accounted_by_applier(monkeypatch: pytest.MonkeyPatch):
    from cw_platform.orchestrator import _applier

    unresolved_writes: list[Any] = []
    monkeypatch.setattr(_applier, "record_unresolved", lambda *a, **k: unresolved_writes.append((a, k)) or {"ok": True})

    adapter = FakeAdapter({("POST", "history"): ResponseStub(200, {"status": "ok"})})
    item = {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-08-01T20:00:00.000Z", "_cw_event_key": "tmdb:550@1754078400"}
    raw = _history.add(adapter, [item])

    normalized = _applier._normalize(raw, [item], "apply:add", dst="SCROB", feature="history", emit=lambda *a, **k: None)

    assert normalized["confirmed"] == 1
    assert normalized["unresolved"] == 0
    assert normalized["unresolved_keys"] == []
    assert unresolved_writes == []


def test_history_add_sends_full_episode_context():
    adapter = FakeAdapter({("POST", "history"): ResponseStub(200, {"status": "ok"})})
    item = {
        "type": "episode",
        "ids": {"tmdb": "63056"},
        "show_ids": {"tmdb": "1399", "tvdb": "121361"},
        "season": 1,
        "episode": 1,
        "watched_at": "2026-08-02T21:30:00.000Z",
    }
    result = _history.add(adapter, [item])
    assert result["ok"]
    body = adapter.calls[0]["json"]
    assert body["media_type"] == "episode"
    assert body["series_tmdb_id"] == 1399
    assert body["series_tvdb_id"] == 121361
    assert body["season_number"] == 1 and body["episode_number"] == 1
    assert body["tmdb_id"] == 63056


@pytest.mark.parametrize("item,sent", [
    ({"type": "movie", "ids": {"tmdb": "550"}, "watched": True, "_cw_watched_state": True}, True),
    ({"type": "episode", "ids": {}, "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1, "watched": True, "_cw_watched_state": True}, True),
    ({"type": "movie", "ids": {"tmdb": "550"}}, False),
])
def test_history_add_sends_an_unknown_watch_date_as_null(monkeypatch, item, sent):
    monkeypatch.setattr(_history, "_UNDATED_SERVERS", {})
    adapter = FakeAdapter({("POST", "history"): ResponseStub(200, {"status": "ok"}), ("GET", "history"): ResponseStub(200, {"results": []})})
    assert _history.add(adapter, [item])["ok"]
    posts = [call for call in adapter.calls if call["method"] == "POST"]
    assert ("watched_at" in posts[0]["json"]) is sent
    assert posts[0]["json"].get("watched_at") is None


@pytest.mark.parametrize("older", [True, False])
def test_history_never_keeps_a_date_an_older_scrob_invents(monkeypatch, older):
    monkeypatch.setattr(_history, "_UNDATED_SERVERS", {})
    rows = [{"id": 1, "watched_at": "2026-12-01T10:00:00", "media": {"tmdb_id": 550, "type": "movie"}}]
    deleted = []

    def post(kwargs):
        row = {"id": len(rows) + 1, "watched_at": "2026-12-01T12:00:00" if older else None, "media": {"tmdb_id": kwargs["json"]["tmdb_id"], "type": "movie"}}
        rows.append(row)
        return ResponseStub(200, {"status": "ok"})

    adapter = FakeAdapter({("POST", "history"): post, ("GET", "history"): lambda _kw: ResponseStub(200, {"results": [row for row in rows if row["watched_at"]]}),
                           ("DELETE", "history/event/2"): lambda _kw: deleted.append(2) or ResponseStub(200, {})})
    items = [{"type": "movie", "ids": {"tmdb": str(tmdb)}, "watched": True, "_cw_watched_state": True} for tmdb in (550, 603)]
    result = _history.add(adapter, items)
    posts = [call["json"]["tmdb_id"] for call in adapter.calls if call["method"] == "POST"]
    assert deleted == ([2] if older else [])
    assert posts == ([550] if older else [550, 603])
    assert [row["reason"] for row in result["unresolved"]] == (["scrob_undated_unsupported"] * 2 if older else [])
    assert sum(call["method"] == "GET" for call in adapter.calls) == 2


def test_history_reads_a_play_without_a_date_as_unknown():
    out = _history._row_to_minimal({"id": 7, "completed": True, "watched_at": None, "media": {"id": 1, "tmdb_id": 550, "type": "movie", "title": "Fight Club"}})
    assert out["watched"] and out["_cw_watched_state"] and "watched_at" not in out
    assert _history._event_key(out) == "tmdb:550@id:7"


def test_history_add_marks_items_without_ids_unresolved():
    adapter = FakeAdapter()
    result = _history.add(adapter, [{"type": "movie", "ids": {"imdb": "tt0137523"}, "title": "Fight Club", "year": 1999}])
    assert result["confirmed_keys"] == []
    assert result["unresolved"][0]["status"] == "missing_supported_id"
    assert not adapter.calls


def test_history_add_reports_http_failures():
    adapter = FakeAdapter({("POST", "history"): ResponseStub(404, {"detail": "TMDB Media not found"})})
    result = _history.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-08-01T20:00:00Z"}])
    assert result["ok"] is False
    assert result["unresolved"][0]["status"] == "http:404"
    assert "TMDB Media not found" in result["unresolved"][0]["error"]


def test_history_remove_deletes_plays_in_bulk(monkeypatch):
    monkeypatch.setattr(_history, "BULK_DELETE_MAX", 2)
    adapter = FakeAdapter()
    items = [{"type": "movie", "ids": {"tmdb": str(tmdb)}, "watched_at": f"2026-08-0{n}T20:00:00Z", "_scrob_history_id": str(n)}
             for n, tmdb in ((1, 550), (2, 603), (3, 680))]
    result = _history.remove(adapter, items)
    assert result["ok"] and len(result["confirmed_keys"]) == 3
    assert [(call["method"], call["path"], call["json"]) for call in adapter.calls] == [
        ("POST", "history/events/delete", {"ids": [1, 2]}),
        ("POST", "history/events/delete", {"ids": [3]}),
    ]


def test_history_remove_retries_a_failed_bulk_delete_per_play():
    adapter = FakeAdapter({("POST", "history/events/delete"): ResponseStub(503, {"detail": "unavailable"}),
                           ("DELETE", "history/event/12"): ResponseStub(500, {"detail": "broken"})})
    items = [{"type": "movie", "ids": {"tmdb": str(tmdb)}, "watched_at": f"2026-08-0{n}T20:00:00Z", "_scrob_history_id": str(n)}
             for n, tmdb in ((11, 550), (12, 603))]
    result = _history.remove(adapter, items)
    assert [call["path"] for call in adapter.calls] == ["history/events/delete", "history/event/11", "history/event/12"]
    assert len(result["confirmed_keys"]) == 1
    assert not result["ok"] and result["unresolved"][0]["status"] == "broken"


@pytest.mark.parametrize("raw", ["abc", "0"])
def test_history_remove_never_widens_an_invalid_play_id_to_the_whole_title(raw):
    adapter = FakeAdapter()
    result = _history.remove(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "_scrob_history_id": raw}])
    assert not result["ok"] and result["unresolved"][0]["status"] == "invalid_history_id"
    assert not adapter.calls


def test_history_remove_falls_back_to_item_delete():
    adapter = FakeAdapter({("DELETE", "history/item"): ResponseStub(200, {"status": "ok"})})
    item = {"type": "movie", "ids": {"tmdb": "550"}, "_scrob_media_id": "5"}
    result = _history.remove(adapter, [item])
    assert result["ok"]
    assert adapter.calls[0]["params"] == {"media_type": "movie", "id": 5}


@pytest.mark.parametrize("found,params", [
    ({"id": 2080, "tmdb_id": 5242815, "canonical_season_number": 1, "canonical_episode_number": 2}, {"media_type": "episode", "id": 2080}),
    ({"id": None, "tmdb_id": 5242815, "canonical_season_number": 1, "canonical_episode_number": 2}, {"media_type": "episode", "tmdb_id": 5242815}),
    ({"id": 2080, "tmdb_id": 5242815, "canonical_season_number": 3, "canonical_episode_number": 7}, None),
    ({}, None),
])
def test_history_remove_looks_up_an_episode_without_its_own_id(found, params):
    from cw_platform import manual_mode

    adapter = FakeAdapter({("GET", "shows/250505/season/1/2"): ResponseStub(200 if found else 404, found)})
    item = {"type": "episode", "ids": {}, "show_ids": {"tmdb": "250505"}, "season": 1, "episode": 2}
    assert not _history.remove(adapter, [item])["ok"] and not adapter.calls
    with manual_mode.manual("SCROB"):
        result = _history.remove(adapter, [item])
    deletes = [call for call in adapter.calls if call["method"] == "DELETE"]
    assert result["ok"] is (params is not None)
    assert [call["params"] for call in deletes] == ([params] if params else [])


def test_episode_rating_without_its_own_id_uses_the_scrob_episode():
    found = {"id": 2080, "tmdb_id": 5242815, "canonical_season_number": 1, "canonical_episode_number": 2}
    adapter = FakeAdapter({("GET", "shows/250505/season/1/2"): ResponseStub(200, found)})
    item = {"type": "episode", "ids": {}, "show_ids": {"tmdb": "250505"}, "season": 1, "episode": 2, "rating": 8}
    from cw_platform import manual_mode

    assert _ratings.add(adapter, [item])["unresolved"] and not adapter.calls
    with manual_mode.manual("SCROB"):
        assert _ratings.add(adapter, [item])["ok"]
        assert _ratings.remove(adapter, [item])["ok"]
    writes = [call for call in adapter.calls if call["method"] != "GET"]
    assert writes[0]["json"] == {"media_id": 2080, "media_type": "episode", "rating": 8.0}
    assert writes[1]["params"] == {"media_id": 2080, "media_type": "episode"}


def test_history_remove_falls_back_per_play_on_an_older_scrob_and_treats_404_as_done():
    adapter = FakeAdapter({("POST", "history/events/delete"): ResponseStub(404, {"detail": "Not Found"}),
                           ("DELETE", "history/event/11"): ResponseStub(404, {"detail": "gone"})})
    result = _history.remove(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "_scrob_history_id": "11"}])
    assert result["ok"] and len(result["confirmed_keys"]) == 1
    assert [call["path"] for call in adapter.calls] == ["history/events/delete", "history/event/11"]


@pytest.mark.parametrize("feature,path,status,cleared", [
    ("history", "history", 200, True),
    ("ratings", "ratings/all", 200, True),
    ("collection", "media/collect/all", 200, True),
    ("collection", "media/collect/all", 401, False),
    ("watchlist", None, 200, False),
    ("progress", None, 200, False),
])
def test_clear_all_uses_the_scrob_clear_routes(feature, path, status, cleared):
    adapter = FakeAdapter({("DELETE", path): ResponseStub(status, {"status": "ok"})})
    assert mod.SCROBModule.clear_all(adapter, feature) is cleared
    assert [(call["method"], call["path"]) for call in adapter.calls] == ([("DELETE", path)] if path else [])


def test_history_dry_run_writes_nothing():
    adapter = FakeAdapter()
    result = _history.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "watched_at": "2026-08-01T20:00:00Z"}], dry_run=True)
    assert result["confirmed_keys"]
    assert not adapter.calls


def test_ratings_index_maps_movies_shows_and_seasons():
    rows = [
        {"id": 1, "media": {"id": 5, "tmdb_id": 550, "type": "movie", "title": "Fight Club", "release_date": "1999-10-15"}, "season_number": None, "rating": 8.5, "rated_at": "2026-08-01T10:00:00"},
        {"id": 2, "media": {"id": 6, "tmdb_id": 1399, "type": "series", "title": "Game of Thrones"}, "season_number": None, "rating": 9.0, "rated_at": "2026-08-01T10:00:00"},
        {"id": 3, "media": {"id": 6, "tmdb_id": 1399, "type": "series", "title": "Game of Thrones"}, "season_number": 2, "rating": 7.0, "rated_at": "2026-08-01T10:00:00"},
    ]
    adapter = FakeAdapter({("GET", "ratings"): ResponseStub(200, {"results": rows})})
    index = _ratings.build_index(adapter)
    types = sorted(item["type"] for item in index.values())
    assert types == ["movie", "season", "show"]
    ratings = sorted(item["rating"] for item in index.values())
    assert ratings == [7, 9, 9]


def test_ratings_index_resolves_episode_context():
    rows = [{"id": 4, "media": {"id": 9, "tmdb_id": 63056, "type": "episode", "title": "Winter Is Coming"}, "season_number": None, "rating": 10, "rated_at": "2026-08-01T10:00:00"}]
    detail = {"tmdb_id": 63056, "type": "episode", "season_number": 1, "episode_number": 1, "show_tmdb_id": 1399, "show_title": "Game of Thrones"}
    adapter = FakeAdapter({
        ("GET", "ratings"): ResponseStub(200, {"results": rows}),
        ("GET", "media/episode/63056"): ResponseStub(200, detail),
    })
    index = _ratings.build_index(adapter)
    (key, item), = index.items()
    assert "s01e01" in key
    assert item["show_ids"] == {"tmdb": "1399"}
    assert item["rating"] == 10


def test_ratings_index_skips_unresolvable_episodes():
    rows = [{"id": 4, "media": {"id": 9, "tmdb_id": 63056, "type": "episode", "title": "x"}, "rating": 10, "rated_at": "2026-08-01T10:00:00"}]
    adapter = FakeAdapter({
        ("GET", "ratings"): ResponseStub(200, {"results": rows}),
        ("GET", "media/episode/63056"): ResponseStub(404, {"detail": "Episode not found"}),
    })
    assert _ratings.build_index(adapter) == {}


def test_ratings_add_maps_each_scope():
    adapter = FakeAdapter({("POST", "ratings"): ResponseStub(200, {"status": "ok"})})
    items = [
        {"type": "movie", "ids": {"tmdb": "550"}, "rating": 8},
        {"type": "show", "ids": {"tmdb": "1399"}, "rating": 9},
        {"type": "season", "show_ids": {"tmdb": "1399"}, "season": 2, "rating": 7},
        {"type": "episode", "ids": {"tmdb": "63056"}, "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1, "rating": 10},
    ]
    result = _ratings.add(adapter, items)
    assert len(result["confirmed_keys"]) == 4
    bodies = [call["json"] for call in adapter.calls]
    assert bodies[0] == {"tmdb_id": 550, "media_type": "movie", "rating": 8.0}
    assert bodies[1] == {"tmdb_id": 1399, "media_type": "series", "rating": 9.0}
    assert bodies[2] == {"tmdb_id": 1399, "media_type": "series", "season_number": 2, "rating": 7.0}
    assert bodies[3] == {"tmdb_id": 63056, "media_type": "episode", "rating": 10.0}


def test_ratings_rounds_to_the_shared_ten_point_scale():
    adapter = FakeAdapter({("POST", "ratings"): ResponseStub(200, {})})
    _ratings.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "rating": 8.5}])
    assert adapter.calls[0]["json"]["rating"] == 9.0


def test_ratings_remove_sends_scope_params():
    adapter = FakeAdapter({("DELETE", "ratings"): ResponseStub(200, {"status": "deleted"})})
    result = _ratings.remove(adapter, [{"type": "season", "show_ids": {"tmdb": "1399"}, "season": 2, "rating": 7}])
    assert result["ok"]
    assert adapter.calls[0]["params"] == {"tmdb_id": 1399, "media_type": "series", "season_number": 2}


def test_progress_index_converts_fraction_to_percent():
    rows = [{
        "id": 1,
        "media": {"id": 5, "tmdb_id": 550, "type": "movie", "title": "Fight Club", "runtime": 139},
        "watched_at": "2026-08-03T18:00:00",
        "progress_seconds": 3336,
        "progress_percent": 0.4,
        "completed": False,
    }]
    adapter = FakeAdapter({("GET", "history/continue-watching"): ResponseStub(200, {"continue_watching": rows})})
    index = _progress.build_index(adapter)
    (_, item), = index.items()
    assert item["progress_percent"] == 40.0
    assert item["progress_ms"] == 3336000
    assert item["duration_ms"] == 8340000
    assert item["_scrob_media_id"] == "5"
    assert item["progress_at_source"] == "scrob"
    assert adapter.calls[0]["params"] == {"limit": _progress.CONTINUE_WATCHING_LIMIT}


def test_progress_add_uses_a_stop_below_the_watched_threshold():
    adapter = FakeAdapter({("POST", "webhooks/kodi"): ResponseStub(200, {"status": "ok"})})
    item = {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "progress_percent": 40.0, "duration_ms": 8340000}
    result = _progress.add(adapter, [item])
    assert result["ok"] and result["confirmed_keys"]
    body = adapter.calls[0]["json"]
    assert body["event"] == "playback_stopped"
    assert body["total_seconds"] == 8340
    assert body["position_seconds"] == 3336
    assert body["session_id"].startswith("crosswatch-progress-")
    assert body["source"] == "crosswatch"


def test_progress_add_looks_up_the_show_tvdb_id_when_missing():
    from providers.sync.scrob import _common

    _common._SHOW_TVDB.clear()
    adapter = FakeAdapter({
        ("POST", "webhooks/kodi"): ResponseStub(200, {"status": "ok"}),
        ("GET", "shows/2996"): ResponseStub(200, {"tmdb_id": 2996, "tvdb_id": 78107}),
    })
    item = {"type": "episode", "ids": {}, "show_ids": {"tmdb": "2996"}, "season": 1, "episode": 2, "series_title": "The Office", "progress_percent": 40, "duration_ms": 1800000}

    assert _progress.add(adapter, [item, dict(item, episode=3)])["count"] == 2

    posted = [call["json"]["item"]["uniqueid"] for call in adapter.calls if call["method"] == "POST"]
    assert posted == [{"tmdb": "2996", "tvdb": "78107"}, {"tmdb": "2996", "tvdb": "78107"}]
    assert sum(1 for call in adapter.calls if call["path"] == "shows/2996") == 1
    _common._SHOW_TVDB.clear()


def test_progress_add_refuses_values_scrob_will_not_keep():
    adapter = FakeAdapter()
    items = [
        {"type": "movie", "ids": {"tmdb": "1"}, "progress_percent": 2.0, "duration_ms": 1000},
        {"type": "movie", "ids": {"tmdb": "2"}, "progress_percent": 95.0, "duration_ms": 1000},
    ]
    result = _progress.add(adapter, items)
    assert result["confirmed_keys"] == []
    assert {u["status"] for u in result["unresolved"]} == {"outside_supported_progress_window"}
    assert not adapter.calls


def test_progress_add_requires_duration():
    adapter = FakeAdapter()
    result = _progress.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "progress_percent": 40.0}])
    assert result["unresolved"][0]["status"] == "missing_duration_or_percent"
    assert [c["path"] for c in adapter.calls] == ["media/movie/550"]


def test_progress_add_with_only_a_percent_uses_the_scrob_runtime():
    from providers.sync.scrob import _common

    _common._SHOW_TVDB.clear()
    adapter = FakeAdapter({
        ("POST", "webhooks/kodi"): ResponseStub(200, {"status": "ok"}),
        ("GET", "media/movie/550"): ResponseStub(200, {"tmdb_id": 550, "runtime": 139}),
        ("GET", "shows/69478"): ResponseStub(200, {"tmdb_id": 69478, "tvdb_id": 321239}),
        ("GET", "shows/69478/season/6/2"): ResponseStub(200, {"canonical_season_number": 6, "canonical_episode_number": 2, "runtime": 56}),
    })
    items = [
        {"type": "movie", "ids": {"tmdb": "550"}, "progress_percent": 40.0},
        {"type": "episode", "ids": {}, "show_ids": {"tmdb": "69478"}, "season": 6, "episode": 2, "progress_percent": 25.0},
        {"type": "movie", "ids": {"tmdb": "551"}, "progress_percent": 2.0},
    ]

    result = _progress.add(adapter, items)

    bodies = [c["json"] for c in adapter.calls if c["method"] == "POST"]
    assert [(b["total_seconds"], b["position_seconds"]) for b in bodies] == [(8340, 3336), (3360, 840)]
    assert len(result["confirmed_keys"]) == 2 and result["unresolved"][0]["status"] == "outside_supported_progress_window"
    assert "media/movie/551" not in [c["path"] for c in adapter.calls]
    _common._SHOW_TVDB.clear()


def test_progress_remove_uses_scrob_media_id():
    adapter = FakeAdapter({("DELETE", "history/continue-watching"): ResponseStub(200, {"status": "ok"})})
    result = _progress.remove(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "_scrob_media_id": "5"}])
    assert result["ok"]
    assert adapter.calls[0]["params"] == {"media_id": 5}


def test_progress_remove_without_media_id_is_unresolved():
    adapter = FakeAdapter()
    result = _progress.remove(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert result["unresolved"][0]["status"] == "missing_scrob_media_id"
    assert not adapter.calls


def test_collection_index_reads_export_collection_rows():
    payload = {
        "collection": [
            {
                "id": 71,
                "movie": {"tmdb_id": 550, "type": "movie", "title": "Fight Club", "release_date": "1999-10-15"},
                "collected_at": "2026-08-01T10:00:00",
            },
            {
                "show": {"tmdb_id": 1399, "type": "series", "title": "Game of Thrones"},
                "seasons": [{"number": 1, "episodes": [{"number": 1, "tmdb_id": 63056, "title": "Winter Is Coming"}]}],
            },
        ]
    }
    adapter = FakeAdapter({("GET", "export/data"): ResponseStub(200, payload)})

    index = _collection.build_index(adapter)

    assert sorted(index) == ["tmdb:1399#s01e01", "tmdb:550"]
    assert index["tmdb:550"]["_scrob_collection_id"] == "71"
    assert index["tmdb:550"]["collected_at"] == "2026-08-01T10:00:00.000Z"
    assert index["tmdb:1399#s01e01"]["show_ids"] == {"tmdb": "1399"}


def test_collection_index_reads_nested_episode_export_rows():
    payload = [
        {
            "type": "episode",
            "collected_at": "2026-10-11T10:48:09.000Z",
            "episode": {"season": 1, "number": 2, "title": "Cat's in the Bag...", "ids": {"tmdb": 62086}},
            "show": {"title": "Breaking Bad", "year": 2008, "ids": {"tmdb": 1396, "tvdb": 81189}},
        },
        {
            "type": "episode",
            "episode": {"season": 0, "number": 1, "title": "Good Cop / Bad Cop", "ids": {"tmdb": 62131}},
            "show": {"title": "Breaking Bad", "year": 2008, "ids": {"tmdb": 1396, "tvdb": 81189}},
        },
    ]
    adapter = FakeAdapter({("GET", "export/data"): ResponseStub(200, payload)})

    index = _collection.build_index(adapter)

    assert sorted(index) == ["tmdb:1396#s00e01", "tmdb:1396#s01e02"]
    item = index["tmdb:1396#s01e02"]
    assert item["type"] == "episode"
    assert item["ids"] == {"tmdb": "62086"}
    assert item["show_ids"] == {"tmdb": "1396", "tvdb": "81189"}
    assert item["title"] == "Cat's in the Bag..."
    assert item["collected_at"] == "2026-10-11T10:48:09.000Z"
    assert _collection._payload_for(item) == (
        "media/collect",
        {"tmdb_id": 62086, "media_type": "episode", "series_tmdb_id": 1396, "season_number": 1, "episode_number": 2},
    )


def test_collection_add_maps_each_scope():
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, []),
        ("POST", "media/collect"): ResponseStub(200, {"status": "ok"}),
        ("POST", "media/collect-show"): ResponseStub(200, {"status": "ok", "count": 12}),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 5}),
    })
    items = [
        {"type": "movie", "ids": {"tmdb": "550"}},
        {"type": "show", "ids": {"tmdb": "1400"}},
        {"type": "season", "show_ids": {"tmdb": "1399"}, "season": 2},
        {"type": "episode", "ids": {"tmdb": "63056"}, "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1},
    ]

    result = _collection.add(adapter, items)

    assert result["ok"] and len(result["confirmed_keys"]) == 4
    bodies = [call["json"] for call in adapter.calls if call["method"] == "POST"]
    assert bodies[0] == {"tmdb_id": 550, "media_type": "movie"}
    assert bodies[1] == {"tmdb_id": 1400, "media_type": "series"}
    assert bodies[2] == {"series_tmdb_id": 1399, "season_number": 2}
    assert bodies[3] == {"tmdb_id": 63056, "media_type": "episode", "series_tmdb_id": 1399, "season_number": 1, "episode_number": 1}


def _season_reply(season: int, *episodes: tuple[int, int], canonical_season: int | None = None) -> ResponseStub:
    rows = [
        {"tmdb_id": ep_tmdb, "season_number": season, "episode_number": number,
         "canonical_season_number": season if canonical_season is None else canonical_season, "canonical_episode_number": number}
        for number, ep_tmdb in episodes
    ]
    return ResponseStub(200, {"episodes": rows})


def _jellyfin_episode(episode: int, season: int = 1) -> dict[str, Any]:
    return {"type": "episode", "ids": {"tvdb": str(349000 + episode)}, "show_ids": {"tmdb": "1396", "tvdb": "81189"}, "season": season, "episode": episode}


@pytest.mark.parametrize("item", [
    {"type": "movie", "ids": {"tmdb": "550"}},
    {"type": "episode", "show_ids": {"tmdb": "1396"}, "ids": {"tmdb": "62085"}, "season": 1, "episode": 1},
])
@pytest.mark.parametrize("value, sent", [
    ("2024-03-05T12:30:00Z", "2024-03-05T12:30:00.000Z"),
    (None, None),
    ("", None),
])
def test_collection_add_sends_the_collected_date(item, value, sent):
    adapter = FakeAdapter({("POST", "media/collect"): ResponseStub(200, {"status": "ok"})})
    assert _collection.add(adapter, [{**item, "collected_at": value}])["count"] == 1
    assert adapter.calls[-1]["json"].get("collected_at") == sent


def test_history_copies_are_kept_apart_per_api_key():
    def owner(**block):
        adapter = FakeAdapter({})
        adapter.config = {"scrob": {"server_url": "http://host", **block}}
        return _common._history_owner(adapter)

    first, second = owner(auth_method="api_key", api_key="A"), owner(auth_method="api_key", api_key="B")
    assert first != second
    assert owner(api_key="A", username="U") == "http://host|u"


def test_collection_add_finds_episode_tmdb_ids_from_one_season_read():
    adapter = FakeAdapter({
        ("GET", "shows/1396/season/1"): _season_reply(1, (1, 62085), (2, 62086)),
        ("POST", "media/collect"): ResponseStub(200, {"status": "ok"}),
    })

    result = _collection.add(adapter, [_jellyfin_episode(1), _jellyfin_episode(2)])

    assert result["confirmed_keys"] == ["tmdb:1396#s01e01", "tmdb:1396#s01e02"]
    assert _calls(adapter, "GET") == ["shows/1396/season/1"]
    assert [call["json"] for call in adapter.calls if call["method"] == "POST"] == [
        {"tmdb_id": 62085, "media_type": "episode", "series_tmdb_id": 1396, "season_number": 1, "episode_number": 1},
        {"tmdb_id": 62086, "media_type": "episode", "series_tmdb_id": 1396, "season_number": 1, "episode_number": 2},
    ]


def test_collection_add_reads_the_season_again_on_the_next_call():
    adapter = FakeAdapter({("GET", "shows/1396/season/1"): _season_reply(1, (2, 62086))})

    for _ in range(2):
        assert _collection.add(adapter, [_jellyfin_episode(2)], dry_run=True)["confirmed_keys"] == ["tmdb:1396#s01e02"]

    assert _calls(adapter, "GET") == ["shows/1396/season/1", "shows/1396/season/1"]
    assert _calls(adapter, "POST") == []


@pytest.mark.parametrize(
    "reply",
    [
        ResponseStub(404, {"detail": "Season not found"}),
        ResponseStub(503, {"detail": "down"}),
        requests.ConnectionError("down"),
        _season_reply(1, (1, 62085)),
        _season_reply(1, (2, 62086), canonical_season=2),
    ],
    ids=["not-found", "unavailable", "unreachable", "episode-missing", "other-episode-order"],
)
def test_collection_add_leaves_episode_unresolved_without_a_season_match(reply):
    def respond(_kwargs: dict[str, Any]) -> Any:
        if isinstance(reply, BaseException):
            raise reply
        return reply

    adapter = FakeAdapter({("GET", "shows/1396/season/1"): respond})

    result = _collection.add(adapter, [_jellyfin_episode(2)])

    assert result["confirmed_keys"] == []
    assert result["unresolved_keys"] == ["tmdb:1396#s01e02"]
    assert result["unresolved"][0]["reason"] == "missing_supported_id_or_type"
    assert _calls(adapter, "POST") == []


def _episode_export(show_tmdb: int, season: int, episode: int, ep_tmdb: int) -> list[dict[str, Any]]:
    return [{
        "type": "episode",
        "episode": {"season": season, "number": episode, "ids": {"tmdb": ep_tmdb}},
        "show": {"title": "Marshals", "ids": {"tmdb": show_tmdb}},
    }]


def test_collection_add_skips_show_and_season_covered_by_batch_episodes():
    adapter = FakeAdapter({("POST", "media/collect"): ResponseStub(200, {"status": "ok"})})
    items = [
        {"type": "episode", "ids": {"tmdb": "9001"}, "show_ids": {"tmdb": "500"}, "season": 1, "episode": 1},
        {"type": "season", "show_ids": {"tmdb": "500"}, "season": 1},
        {"type": "show", "ids": {"tmdb": "500"}},
    ]

    result = _collection.add(adapter, items)

    assert result["ok"]
    assert result["confirmed_keys"] == ["tmdb:500#s01e01"]
    assert sorted(result["skipped_keys"]) == ["tmdb:500#season:1", "tmdb:500#show"]
    assert [call["path"] for call in adapter.calls] == ["media/collect"]


def test_collection_add_skips_containers_already_covered_in_scrob():
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, _episode_export(500, 1, 1, 9001)),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 8}),
    })
    items = [
        {"type": "season", "show_ids": {"tmdb": "500"}, "season": 1},
        {"type": "show", "ids": {"tmdb": "500"}},
        {"type": "season", "show_ids": {"tmdb": "500"}, "season": 2},
    ]

    result = _collection.add(adapter, items)

    assert result["confirmed_keys"] == ["tmdb:500#season:2"]
    assert sorted(result["skipped_keys"]) == ["tmdb:500#season:1", "tmdb:500#show"]
    assert [(call["method"], call["path"]) for call in adapter.calls] == [("GET", "export/data"), ("POST", "media/collect-season")]


def test_collection_add_leaves_container_unresolved_when_coverage_unknown():
    adapter = FakeAdapter({("GET", "export/data"): ResponseStub(503, {"detail": "down"})})

    result = _collection.add(adapter, [{"type": "show", "ids": {"tmdb": "500"}}])

    assert not result["confirmed_keys"] and not result["skipped_keys"]
    assert result["unresolved_keys"] == ["tmdb:500#show"]
    assert all(call["method"] == "GET" for call in adapter.calls)


def _export_reads(*responses: Any) -> Any:
    remaining = list(responses)

    def respond(_kwargs: dict[str, Any]) -> Any:
        response = remaining.pop(0) if len(remaining) > 1 else remaining[0]
        if isinstance(response, BaseException):
            raise response
        return response

    return respond


def _calls(adapter: FakeAdapter, method: str) -> list[str]:
    return [call["path"] for call in adapter.calls if call["method"] == method]


SEASON_999 = {"type": "season", "show_ids": {"tmdb": "1396"}, "season": 999}
SEASON_999_KEY = "tmdb:1396#season:999"


def test_collection_add_leaves_empty_container_unresolved_when_nothing_is_present():
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, _episode_export(1396, 1, 1, 62085)),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 0}),
    })

    result = _collection.add(adapter, [SEASON_999])

    assert result["confirmed_keys"] == [] and result["skipped_keys"] == []
    assert result["count"] == 0
    assert result["unresolved_keys"] == [SEASON_999_KEY]
    row = result["unresolved"][0]
    assert row["reason"] == _collection.REASON_NOTHING_ADDED
    assert (row["endpoint"], row["status"], row["count"], row["result"]) == ("media/collect-season", 200, 0, "ok")
    assert row["item"]["season"] == 999


@pytest.mark.parametrize(
    "response",
    [ResponseStub(200, {"status": "ok"}), ResponseStub(200, None), ResponseStub(200, {"count": "unknown"}), ResponseStub(409, {"detail": "exists"})],
)
def test_collection_add_checks_container_when_response_shows_no_added_episodes(response):
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, []),
        ("POST", "media/collect-season"): response,
    })

    result = _collection.add(adapter, [SEASON_999])

    assert result["confirmed_keys"] == []
    assert result["unresolved_keys"] == [SEASON_999_KEY]


def test_collection_add_confirms_positive_counts_without_an_extra_read():
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, []),
        ("POST", "media/collect-show"): ResponseStub(200, {"status": "ok", "count": 12}),
    })

    result = _collection.add(adapter, [{"type": "show", "ids": {"tmdb": "1400"}}])

    assert result["confirmed_keys"] == ["tmdb:1400#show"]
    assert _calls(adapter, "GET") == ["export/data"]


def test_collection_add_skips_container_a_write_in_the_same_batch_filled():
    adapter = FakeAdapter({
        ("GET", "export/data"): _export_reads(ResponseStub(200, []), ResponseStub(200, _episode_export(500, 1, 1, 9001))),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 6}),
        ("POST", "media/collect-show"): ResponseStub(200, {"status": "ok", "count": 0}),
    })
    items = [{"type": "season", "show_ids": {"tmdb": "500"}, "season": 1}, {"type": "show", "ids": {"tmdb": "500"}}]

    result = _collection.add(adapter, items)

    assert result["confirmed_keys"] == ["tmdb:500#season:1"]
    assert result["skipped_keys"] == ["tmdb:500#show"]
    assert result["unresolved_keys"] == []


def test_collection_add_checks_presence_once_per_batch():
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, []),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 0}),
    })
    items = [{"type": "season", "show_ids": {"tmdb": "500"}, "season": season} for season in (1, 2, 3)]

    result = _collection.add(adapter, items)

    assert len(result["unresolved_keys"]) == 3
    assert _calls(adapter, "GET") == ["export/data", "export/data"]


@pytest.mark.parametrize("failure", [ResponseStub(503, {"detail": "down"}), ConnectionError("down")])
def test_collection_add_keeps_results_when_presence_check_fails(failure):
    adapter = FakeAdapter({
        ("GET", "export/data"): _export_reads(ResponseStub(200, []), failure),
        ("POST", "media/collect"): ResponseStub(200, {"status": "ok"}),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 0}),
    })
    movie = {"type": "movie", "ids": {"tmdb": "550"}}

    result = _collection.add(adapter, [movie, SEASON_999])

    assert result["confirmed_keys"] == ["tmdb:550"]
    assert result["unresolved_keys"] == [SEASON_999_KEY]
    assert result["unresolved"][0]["reason"] == _collection.REASON_PRESENCE_UNKNOWN


def test_collection_add_does_not_swallow_cancellation_during_presence_check():
    from cw_platform.run_control import SyncCancelled

    adapter = FakeAdapter({
        ("GET", "export/data"): _export_reads(ResponseStub(200, []), SyncCancelled("sync cancelled")),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 0}),
    })

    with pytest.raises(SyncCancelled):
        _collection.add(adapter, [SEASON_999])


@pytest.mark.parametrize("verification", [ResponseStub(200, []), ResponseStub(503, {"detail": "down"})])
def test_collection_add_gives_a_repeated_container_one_outcome(verification):
    counts = iter([6, 0])
    adapter = FakeAdapter({
        ("GET", "export/data"): _export_reads(ResponseStub(200, []), verification),
        ("POST", "media/collect-season"): lambda _kwargs: ResponseStub(200, {"status": "ok", "count": next(counts)}),
    })
    season = {"type": "season", "show_ids": {"tmdb": "500"}, "season": 1}

    result = _collection.add(adapter, [season, dict(season)])

    assert result["confirmed_keys"] == ["tmdb:500#season:1"]
    assert result["skipped_keys"] == [] and result["unresolved_keys"] == []
    assert _calls(adapter, "POST") == ["media/collect-season"]


def test_collection_add_keeps_earlier_chunks_when_a_later_presence_check_fails(monkeypatch):
    from types import SimpleNamespace

    from cw_platform.orchestrator import _applier

    monkeypatch.setattr(_applier, "record_unresolved", lambda *_a, **_k: {"ok": True})
    monkeypatch.setattr(_applier._unresolved_mod, "clear_superseded_keys", lambda *_a, **_k: {})
    counts = {1: 6, 2: 0, 3: 0}
    season_two = ResponseStub(200, _episode_export(500, 2, 1, 9001))
    adapter = FakeAdapter({
        ("GET", "export/data"): _export_reads(ResponseStub(200, []), season_two, season_two, ResponseStub(503, {"detail": "down"})),
        ("POST", "media/collect-season"): lambda kwargs: ResponseStub(200, {"status": "ok", "count": counts[kwargs["json"]["season_number"]]}),
    })
    provider = SimpleNamespace(add=lambda _cfg, items, **kwargs: _collection.add(adapter, items, dry_run=kwargs["dry_run"]))
    done: list[dict[str, Any]] = []

    def emit(event: str, **fields: Any) -> None:
        if event == "apply:add:done":
            done.append(fields)

    result = _applier.apply_add(
        dst_ops=provider, cfg={}, dst_name="SCROB", feature="collection",
        items=[{"type": "season", "show_ids": {"tmdb": "500"}, "season": season} for season in (1, 2, 3)],
        dry_run=False, emit=emit, dbg=lambda *_: None, chunk_size=2, chunk_pause_ms=0,
    )

    assert result["confirmed_keys"] == ["tmdb:500#season:1"]
    assert result["skipped_keys"] == ["tmdb:500#season:2"]
    assert result["unresolved_keys"] == ["tmdb:500#season:3"]
    assert (done[0]["added"], done[0]["skipped"], done[0]["unresolved"]) == (1, 1, 1)


def test_collection_add_keeps_movies_and_episodes_confirmed_at_any_count():
    adapter = FakeAdapter({("POST", "media/collect"): ResponseStub(200, {"status": "ok", "count": 0})})
    items = [
        {"type": "movie", "ids": {"tmdb": "550"}},
        {"type": "episode", "ids": {"tmdb": "63056"}, "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1},
    ]

    result = _collection.add(adapter, items)

    assert result["confirmed_keys"] == ["tmdb:550", "tmdb:1399#s01e01"]
    assert _calls(adapter, "GET") == []


def test_collection_add_dry_run_does_not_write_or_check_presence():
    adapter = FakeAdapter({("GET", "export/data"): ResponseStub(200, [])})

    result = _collection.add(adapter, [SEASON_999], dry_run=True)

    assert result["confirmed_keys"] == [SEASON_999_KEY]
    assert _calls(adapter, "POST") == []
    assert _calls(adapter, "GET") == ["export/data"]


@pytest.mark.parametrize("interactive", [False, True])
def test_empty_container_is_reported_unresolved_not_added(monkeypatch, interactive):
    from types import SimpleNamespace

    from cw_platform.interactive_reads import ReviewReads, use_review_reads
    from cw_platform.orchestrator import _applier
    from cw_platform.reason_labels import friendly_reason, reason_message
    from services.interactive_sync_report import SyncReport

    recorded: list[Any] = []
    monkeypatch.setattr(_applier, "record_unresolved", lambda _dst, _feature, items, **_kw: recorded.extend(items) or {"ok": True})
    monkeypatch.setattr(_applier._unresolved_mod, "clear_superseded_keys", lambda *_a, **_k: {})
    adapter = FakeAdapter({
        ("GET", "export/data"): ResponseStub(200, []),
        ("POST", "media/collect"): ResponseStub(200, {"status": "ok"}),
        ("POST", "media/collect-season"): ResponseStub(200, {"status": "ok", "count": 0}),
    })
    provider = SimpleNamespace(add=lambda _cfg, items, **kwargs: _collection.add(adapter, items, dry_run=kwargs["dry_run"]))
    report = SyncReport()
    done: list[dict[str, Any]] = []

    def emit(event: str, **fields: Any) -> None:
        report.event(dict(event=event, **fields))
        if event == "apply:add:done":
            done.append(fields)

    reads = ReviewReads()
    try:
        with use_review_reads(reads if interactive else None):
            result = _applier.apply_add(
                dst_ops=provider, cfg={}, dst_name="SCROB", feature="collection",
                items=[SEASON_999, {"type": "movie", "ids": {"tmdb": "550"}}],
                dry_run=False, emit=emit, dbg=lambda *_: None, chunk_size=100, chunk_pause_ms=0,
            )
    finally:
        reads.close()

    assert result["confirmed_keys"] == ["tmdb:550"]
    assert result["unresolved_keys"] == [SEASON_999_KEY]
    assert (done[0]["added"], done[0]["unresolved"], done[0]["skipped"]) == (1, 1, 0)
    assert done[0]["accepted_unverified"] == int(interactive)
    hint = recorded[0]["_cw_unresolved_hint"]
    assert hint == _collection.REASON_NOTHING_ADDED
    assert friendly_reason(hint) == "Nothing added to collection"
    assert "aired episodes" in reason_message(hint, provider="SCROB", feature="collection")


def test_collection_remove_maps_each_scope():
    adapter = FakeAdapter({
        ("DELETE", "media/collect"): ResponseStub(200, {"status": "ok"}),
        ("DELETE", "media/collect-show"): ResponseStub(200, {"status": "ok"}),
        ("DELETE", "media/collect-season"): ResponseStub(200, {"status": "ok"}),
    })
    items = [
        {"type": "movie", "ids": {"tmdb": "550"}, "_scrob_collection_id": "71"},
        {"type": "show", "ids": {"tmdb": "1399"}},
        {"type": "season", "show_ids": {"tmdb": "1399"}, "season": 2},
        {"type": "episode", "ids": {"tmdb": "63056"}, "show_ids": {"tmdb": "1399"}, "season": 1, "episode": 1},
    ]

    result = _collection.remove(adapter, items)

    assert result["ok"] and len(result["confirmed_keys"]) == 4
    params = [call["params"] for call in adapter.calls]
    assert params[0] == {"media_type": "movie", "id": 71}
    assert params[1] == {"tmdb_id": 1399}
    assert params[2] == {"series_tmdb_id": 1399, "season_number": 2}
    assert params[3] == {"media_type": "episode", "tmdb_id": 63056}


def test_watchlist_index_reads_the_named_list():
    lists = {"lists": [{"id": 3, "name": "Watchlist"}, {"id": 4, "name": "Favourites"}]}
    items = {
        "id": 3,
        "name": "Watchlist",
        "items": [
            {"id": 71, "added_at": "2026-08-01T10:00:00", "media": {"id": 5, "tmdb_id": 550, "type": "movie", "title": "Fight Club", "release_date": "1999-10-15"}},
            {"id": 72, "added_at": "2026-08-02T10:00:00", "media": {"id": 6, "tmdb_id": 1399, "type": "series", "title": "Game of Thrones"}},
        ],
    }
    adapter = FakeAdapter({("GET", "lists"): ResponseStub(200, lists), ("GET", "lists/3"): ResponseStub(200, items)})
    index = _watchlist.build_index(adapter)
    assert sorted(item["type"] for item in index.values()) == ["movie", "show"]
    movie = next(i for i in index.values() if i["type"] == "movie")
    assert movie["_scrob_list_item_id"] == "71"
    assert movie["_scrob_list_id"] == "3"
    assert movie["year"] == 1999


def test_watchlist_prefers_the_native_list_over_a_same_named_one():
    lists = {"lists": [{"id": 4, "name": "Watchlist", "is_watchlist": False}, {"id": 7, "name": "Watchlist", "is_watchlist": True}]}
    adapter = FakeAdapter({("GET", "lists"): ResponseStub(200, lists)})
    assert _watchlist.resolve_list_id(adapter, create=True) == 7
    assert not [c for c in adapter.calls if c.get("method") == "POST"]
    lists = {"lists": [{"id": 4, "name": "Watchlist", "is_watchlist": False}]}
    adapter = FakeAdapter({("GET", "lists"): ResponseStub(200, lists)})
    assert _watchlist.resolve_list_id(adapter, create=True) == 4


def test_watchlist_index_is_empty_when_the_list_is_missing():
    adapter = FakeAdapter({("GET", "lists"): ResponseStub(200, {"lists": []})})
    assert _watchlist.build_index(adapter) == {}


def test_watchlist_add_creates_the_list_once():
    created: dict[str, Any] = {}

    def create(kw: Any) -> ResponseStub:
        created.update(kw["json"])
        return ResponseStub(201, {"id": 9, "name": "Watchlist"})

    adapter = FakeAdapter({
        ("GET", "lists"): ResponseStub(200, {"lists": []}),
        ("GET", "lists/watchlist"): ResponseStub(422, {"detail": "invalid list id"}),
        ("POST", "lists"): create,
        ("POST", "lists/9/items"): ResponseStub(201, {"id": 1}),
    })
    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}, {"type": "show", "ids": {"tmdb": "1399"}}])
    assert len(result["confirmed_keys"]) == 2
    assert created == {"name": "Watchlist", "privacy_level": "private"}
    bodies = [c["json"] for c in adapter.calls if c["path"] == "lists/9/items"]
    assert bodies == [{"tmdb_id": 550, "media_type": "movie"}, {"tmdb_id": 1399, "media_type": "series"}]


def test_watchlist_add_treats_conflict_as_present():
    adapter = FakeAdapter({
        ("GET", "lists"): ResponseStub(200, {"lists": [{"id": 3, "name": "Watchlist"}]}),
        ("POST", "lists/3/items"): ResponseStub(409, {"detail": "Item already in list"}),
    })
    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert result["ok"] and result["confirmed_keys"]


def test_watchlist_remove_uses_list_item_id():
    adapter = FakeAdapter({("DELETE", "lists/3/items/71"): ResponseStub(200, {"status": "ok"})})
    item = {"type": "movie", "ids": {"tmdb": "550"}, "_scrob_list_id": "3", "_scrob_list_item_id": "71"}
    result = _watchlist.remove(adapter, [item])
    assert result["ok"]
    assert adapter.calls[0]["path"] == "lists/3/items/71"


def test_watchlist_remove_looks_up_missing_item_ids():
    lists = {"lists": [{"id": 3, "name": "Watchlist"}]}
    items = {"id": 3, "items": [{"id": 71, "media": {"id": 5, "tmdb_id": 550, "type": "movie", "title": "Fight Club"}}]}
    adapter = FakeAdapter({
        ("GET", "lists"): ResponseStub(200, lists),
        ("GET", "lists/3"): ResponseStub(200, items),
        ("DELETE", "lists/3/items/71"): ResponseStub(200, {"status": "ok"}),
    })
    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert result["ok"] and result["confirmed_keys"]


def test_watchlist_remove_reports_unknown_items():
    adapter = FakeAdapter({("GET", "lists"): ResponseStub(200, {"lists": []})})
    result = _watchlist.remove(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert result["unresolved"][0]["status"] == "missing_list_item_id"


def test_module_requires_a_connected_config():
    with pytest.raises(RuntimeError):
        mod.SCROBModule({"scrob": {"server_url": "http://s"}})


def test_module_ignores_unsupported_features():
    adapter = mod.SCROBModule({"scrob": {"server_url": "http://s", "api_key": "k", "username": "u", "password": "p"}})
    assert adapter.build_index("playlists") == {}
    assert adapter.add("playlists", [])["reason"] == "disabled_or_missing"
    assert adapter.remove("playlists", [])["reason"] == "disabled_or_missing"


def test_pair_override_renames_the_watchlist_list():
    from cw_platform.orchestrator._pairs import _deep_merge_provider_overrides

    cfg = {"scrob": {"server_url": "http://s", "api_key": "k", "username": "u", "password": "p", "watchlist_name": "Watchlist"}}
    _deep_merge_provider_overrides(cfg["scrob"], {"watchlist_name": "Plan to watch"})

    adapter = mod.SCROBModule(cfg)
    assert _watchlist.watchlist_name(adapter) == "Plan to watch"


def test_watchlist_name_falls_back_to_the_default():
    adapter = FakeAdapter()
    adapter.config["scrob"].pop("watchlist_name")
    assert _watchlist.watchlist_name(adapter) == "Watchlist"
    adapter.config["scrob"]["watchlist_name"] = "   "
    assert _watchlist.watchlist_name(adapter) == "Watchlist"


def test_renamed_list_is_the_one_read_and_created():
    adapter = FakeAdapter({
        ("GET", "lists"): ResponseStub(200, {"lists": [{"id": 3, "name": "Watchlist"}, {"id": 8, "name": "Plan to watch"}]}),
        ("GET", "lists/8"): ResponseStub(200, {"id": 8, "items": [
            {"id": 90, "media": {"id": 5, "tmdb_id": 550, "type": "movie", "title": "Fight Club"}},
        ]}),
    })
    adapter.config["scrob"]["watchlist_name"] = "Plan to watch"
    index = _watchlist.build_index(adapter)
    assert len(index) == 1
    assert next(iter(index.values()))["_scrob_list_id"] == "8"


def test_missing_renamed_list_is_created_with_that_name():
    created: dict[str, Any] = {}

    def create(kw: Any) -> ResponseStub:
        created.update(kw["json"])
        return ResponseStub(201, {"id": 12, "name": "Plan to watch"})

    adapter = FakeAdapter({
        ("GET", "lists"): ResponseStub(200, {"lists": [{"id": 3, "name": "Watchlist"}]}),
        ("POST", "lists"): create,
        ("POST", "lists/12/items"): ResponseStub(201, {"id": 1}),
    })
    adapter.config["scrob"]["watchlist_name"] = "Plan to watch"
    result = _watchlist.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])
    assert result["ok"]
    assert created["name"] == "Plan to watch"


def test_history_title_read_returns_every_play_of_the_movie_once():
    events = {"watched": True, "events": [{"id": 12, "watched_at": "2022-05-06T12:00:00"}, {"id": 11, "watched_at": None}]}
    adapter = FakeAdapter({("GET", "history/item-events"): ResponseStub(200, events)})
    item = {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "_scrob_media_id": "99", "watched_at": "2020-01-01T00:00:00Z"}
    rows = _history.read_titles(adapter, [item, item])
    assert rows is not None
    assert {row["_scrob_history_id"]: row.get("watched_at") for row in rows.values()} == {"12": "2022-05-06T12:00:00.000Z", "11": None}
    assert [call["params"] for call in adapter.calls] == [{"media_type": "movie", "tmdb_id": 550}] * 2
    assert not any("_scrob_media_id" in row for row in rows.values())


def test_history_title_read_of_an_episode_uses_the_scrob_episode():
    found = {"id": 2080, "tmdb_id": 5242815, "canonical_season_number": 1, "canonical_episode_number": 2}
    adapter = FakeAdapter({("GET", "shows/250505/season/1/2"): ResponseStub(200, found),
                           ("GET", "history/item-events"): ResponseStub(200, {"events": [{"id": 7, "watched_at": "2022-05-06T12:00:00"}]})})
    item = {"type": "episode", "ids": {"tmdb": "1"}, "show_ids": {"tmdb": "250505"}, "season": 1, "episode": 2}
    rows = _history.read_titles(adapter, [item])
    assert rows is not None and [(row["season"], row["episode"], row["_scrob_media_id"]) for row in rows.values()] == [(1, 2, "2080")]
    assert adapter.calls[-1]["params"] == {"media_type": "episode", "media_id": 2080}


@pytest.mark.parametrize("item", [
    {"type": "movie", "ids": {"imdb": "tt1"}},
    {"type": "show", "ids": {"tmdb": "1"}},
    {"type": "episode", "ids": {}, "show_ids": {"tmdb": "250505"}, "season": 1, "episode": 2},
])
def test_history_title_read_leaves_unclear_titles_to_the_full_read(item):
    adapter = FakeAdapter({("GET", "shows/250505/season/1/2"): ResponseStub(404, {})})
    assert _history.read_titles(adapter, [item]) is None
    assert not any(call["path"] == "history/item-events" for call in adapter.calls)


@pytest.mark.parametrize("response", [ResponseStub(404, {}), ResponseStub(500, {}), ResponseStub(200, {}), ResponseStub(200, {"events": [{"watched_at": None}]})])
def test_history_title_read_failure_never_counts_as_empty(response):
    adapter = FakeAdapter({("GET", "history/item-events"): response})
    with pytest.raises(_history.ScrobError):
        _history.read_titles(adapter, [{"type": "movie", "ids": {"tmdb": "550"}}])


def test_history_keeps_a_sent_watch_when_the_check_after_it_fails(monkeypatch):
    monkeypatch.setattr(_history, "_UNDATED_SERVERS", {})
    reads = []

    def read(_kw):
        reads.append(1)
        return ResponseStub(200, {"results": []}) if len(reads) == 1 else ResponseStub(500, {})

    adapter = FakeAdapter({("POST", "history"): ResponseStub(200, {"status": "ok"}), ("GET", "history"): read})
    result = _history.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "watched": True, "_cw_watched_state": True}])
    assert result["ok"] and result["confirmed_keys"]
    assert sum(call["method"] == "POST" for call in adapter.calls) == 1


def test_history_never_deletes_a_watch_that_arrived_beside_the_undated_one(monkeypatch):
    monkeypatch.setattr(_history, "_UNDATED_SERVERS", {})
    rows = []
    deleted = []

    def post(kwargs):
        rows.append({"id": 1, "watched_at": None, "media": {"tmdb_id": 550, "type": "movie"}})
        rows.append({"id": 2, "watched_at": "2026-12-01T12:00:00", "media": {"tmdb_id": 550, "type": "movie"}})
        return ResponseStub(200, {"status": "ok"})

    adapter = FakeAdapter({("POST", "history"): post, ("GET", "history"): lambda _kw: ResponseStub(200, {"results": list(rows)}),
                           ("DELETE", "history/event/2"): lambda _kw: deleted.append(2) or ResponseStub(200, {})})
    assert _history.add(adapter, [{"type": "movie", "ids": {"tmdb": "550"}, "watched": True, "_cw_watched_state": True}])["ok"]
    assert deleted == []


def test_episode_rating_scrob_does_not_have_is_reported_as_not_in_library():
    detail = {"detail": "Cannot create media row for episodes via rating"}
    adapter = FakeAdapter({("POST", "ratings"): ResponseStub(400, detail)})
    episode = {"type": "episode", "ids": {"tmdb": "1001"}, "show_ids": {"tmdb": "18347"}, "season": 6, "episode": 2, "rating": 8}
    result = _ratings.add(adapter, [episode])
    assert result["ok"] and not result["confirmed_keys"]
    assert result["unresolved"][0]["reason"] == "scrob_episode_not_in_library"
    other = FakeAdapter({("POST", "ratings"): ResponseStub(400, {"detail": "Invalid media_type: x"})})
    failed = _ratings.add(other, [episode])
    assert not failed["ok"] and failed["unresolved"][0]["reason"] == "http:400"


def _history_episode(episode: int, **extra: Any) -> dict[str, Any]:
    return {**_jellyfin_episode(episode), "watched_at": "2026-08-02T21:30:00.000Z", **extra}


def test_history_add_finds_episode_tmdb_ids_from_one_season_read():
    adapter = FakeAdapter({
        ("GET", "shows/1396/season/1"): _season_reply(1, (1, 62085), (2, 62086)),
        ("POST", "history"): ResponseStub(200, {"status": "ok"}),
    })

    result = _history.add(adapter, [_history_episode(1), _history_episode(2)])

    assert result["ok"]
    assert _calls(adapter, "GET") == ["shows/1396/season/1"]
    assert [call["json"]["tmdb_id"] for call in adapter.calls if call["method"] == "POST"] == [62085, 62086]


def test_history_add_with_own_episode_tmdb_id_reads_no_season():
    adapter = FakeAdapter({("POST", "history"): ResponseStub(200, {"status": "ok"})})

    assert _history.add(adapter, [_history_episode(2, ids={"tmdb": "62086"})])["ok"]
    assert _calls(adapter, "GET") == []
    assert [call["json"]["tmdb_id"] for call in adapter.calls if call["method"] == "POST"] == [62086]


def test_history_add_without_a_season_match_sends_the_request_as_before():
    adapter = FakeAdapter({
        ("GET", "shows/1396/season/1"): ResponseStub(404, {"detail": "Season not found"}),
        ("POST", "history"): ResponseStub(200, {"status": "ok"}),
    })

    assert _history.add(adapter, [_history_episode(2)])["ok"]
    posts = [call["json"] for call in adapter.calls if call["method"] == "POST"]
    assert len(posts) == 1 and posts[0]["tmdb_id"] == 0 and posts[0]["series_tmdb_id"] == 1396


def test_episode_tmdb_id_equal_to_the_show_id_is_treated_as_missing():
    adapter = FakeAdapter({
        ("GET", "shows/1396/season/1"): _season_reply(1, (1, 62085), (2, 62086)),
        ("POST", "history"): ResponseStub(200, {"status": "ok"}),
        ("POST", "media/collect"): ResponseStub(200, {"status": "ok"}),
    })
    item = _history_episode(2, ids={"tmdb": "1396"})

    assert _history.add(adapter, [item])["ok"]
    _collection.add(adapter, [{**item, "ids": {"tmdb": "1396"}}])
    rated = _ratings.add(adapter, [{**item, "rating": 8}])

    posts = [call["json"]["tmdb_id"] for call in adapter.calls if call["method"] == "POST" and call["path"] in ("history", "media/collect")]
    assert posts == [62086, 62086]
    assert rated["unresolved"] and not [call for call in adapter.calls if call["path"] == "ratings"]


def test_removals_never_send_the_show_tmdb_id_as_the_episode_id():
    adapter = FakeAdapter({("DELETE", "history/item"): ResponseStub(200, {"status": "ok"}),
                           ("DELETE", "media/collect"): ResponseStub(200, {"status": "ok"})})
    item = _history_episode(2, ids={"tmdb": "1396"})

    assert _history.remove(adapter, [item])["unresolved"]
    assert _collection.remove(adapter, [item])["unresolved"]
    assert not [call for call in adapter.calls if (call.get("params") or {}).get("tmdb_id") == 1396]
