# CrossWatch FlickList provider tests
from __future__ import annotations

import json
from typing import Any

import pytest
from tests.i18n_source import english_source


class _Resp:
    def __init__(self, status_code: int = 200, payload: Any = None, headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.text = json.dumps(self._payload)
        self.headers: dict[str, str] = dict(headers or {})

    def json(self) -> Any:
        return self._payload


class Event:
    def __init__(self, **kw: Any) -> None:
        self.action = kw.get("action", "start")
        self.media_type = kw.get("media_type", "movie")
        self.ids = kw.get("ids", {"tmdb": "550", "imdb": "tt0137523"})
        self.title = kw.get("title", "Fight Club")
        self.year = kw.get("year", 1999)
        self.season = kw.get("season")
        self.number = kw.get("number")
        self.progress = kw.get("progress", 10.0)
        self.account = kw.get("account", "user@example.com")
        self.server_uuid = kw.get("server_uuid", "srv-1")
        self.session_key = kw.get("session_key", "sess-1")
        self.raw = kw.get("raw", {})
        self.position_ms = kw.get("position_ms")
        self.duration_ms = kw.get("duration_ms")


CFG = {
    "flicklist": {"api_key": "fs_live_test"},
    "scrobble": {"watch": {"watched_at": 90}},
}


def test_sync_manifest_declares_full_provider_features() -> None:
    from providers.sync._mod_FLICKLIST import OPS, __VERSION__, get_manifest

    manifest = dict(get_manifest())
    features = dict(manifest["features"])
    caps = dict(manifest["capabilities"])

    assert manifest["name"] == "FLICKLIST"
    assert manifest["version"] == __VERSION__
    assert features == {"watchlist": True, "ratings": True, "history": True, "progress": True, "playlists": True, "collection": True}
    assert OPS.features() == features
    assert caps["watchlist"]["write"] is True
    assert caps["ratings"]["remove"] is True
    assert caps["history"]["write"] is True
    assert caps["history"]["event_history"] is True
    assert caps["history"]["rewatches"] == {"read": True, "write": True, "remove": False, "account_gate": False}
    assert caps["progress"]["read"] is True
    assert caps["playlists"]["create"] is True
    assert caps["playlists"]["reorder"] is False
    assert caps["collection"]["media_updates"] is True
    assert caps["collection"]["types"] == {"movies": True, "shows": True, "seasons": True, "episodes": True}
    assert caps["scrobble"]["write"] is True


def test_flicklist_is_registered_as_sync_provider() -> None:
    from cw_platform.modules_registry import MODULES

    assert MODULES["SYNC"]["_mod_FLICKLIST"] == "providers.sync._mod_FLICKLIST"


def test_device_code_uses_built_in_public_client_id() -> None:
    from providers.auth import _auth_FLICKLIST as auth

    assert auth.app_client_id({}) == "crosswatch_923f4294"


def test_common_helpers_preserve_flicklist_ids() -> None:
    from providers.sync.flicklist._common import half_point, read_minimal, write_ident

    item = read_minimal({"media_type": "movie", "title": "Fight Club", "ids": {"fldb": "fl_123", "tmdb": 550}})

    assert item["_flicklist_fldb"] == "fl_123"
    assert item["ids"]["tmdb"] == "550"
    assert write_ident(item) == {"ids": {"fldb": "fl_123"}, "media_type": "movie"}
    assert half_point(7.26) == 7.5


def test_episode_rows_keep_show_ids_out_of_episode_ids() -> None:
    from providers.sync.flicklist._common import key_of, read_minimal, write_ident

    item = read_minimal({"type": "episode", "title": "Monk", "season_number": 1, "episode_number": 2,
                         "ids": {"fldb": "flt_9", "tmdb": 1695, "imdb": "tt0312172", "tvdb": 78490}})

    assert item["ids"] == {}
    assert item["show_ids"] == {"tmdb": "1695", "imdb": "tt0312172", "tvdb": "78490"}
    assert key_of(item) == "tmdb:1695#s01e02"
    assert write_ident(item) == {"ids": {"fldb": "flt_9"}, "media_type": "show", "season": 1, "episode": 2}


def test_episode_write_ident_uses_show_ids() -> None:
    from providers.sync.flicklist._common import write_ident

    item = {
        "type": "episode",
        "title": "Episode",
        "series_title": "Ted Lasso",
        "season": 2,
        "episode": 4,
        "ids": {"tmdb": "3089818", "imdb": "tt14968638", "tvdb": "8554003"},
        "show_ids": {"tmdb": "97546", "imdb": "tt10986410", "tvdb": "383203"},
    }

    assert write_ident(item) == {
        "ids": {"tmdb": 97546, "imdb": "tt10986410", "tvdb": 383203},
        "media_type": "show",
        "season": 2,
        "episode": 4,
    }


def test_episode_zero_write_ident_is_unresolved() -> None:
    from providers.sync.flicklist._common import write_ident

    item = {"type": "episode", "season": 1, "episode": 0, "ids": {"tmdb": "50904"}, "show_ids": {"tmdb": "942"}}

    assert write_ident(item) is None


def test_episode_zero_is_unresolved_while_the_rest_of_the_batch_is_accepted() -> None:
    from providers.sync.flicklist import _history

    items = [{"type": "episode", "season": 1, "episode": episode, "ids": {"tmdb": str(50900 + episode)},
              "show_ids": {"tmdb": "942"}, "watched_at": "2026-01-02T03:04:05Z"} for episode in (0, 1)]

    accepted, unresolved_keys, unresolved = _history._accepted(items, include_watched_at=True)

    assert [payload["episode"] for _key, payload in accepted] == [1]
    assert len(unresolved_keys) == 1 and [row["status"] for row in unresolved] == ["missing_supported_id"]


def test_episode_write_ident_without_show_ids_is_unresolved() -> None:
    from providers.sync.flicklist._common import write_ident

    item = {
        "type": "episode",
        "season": 1,
        "episode": 1,
        "ids": {"tmdb": "2181581", "imdb": "tt11957006", "tvdb": "8444132"},
    }

    assert write_ident(item) is None


def test_history_add_sends_episode_payload_with_show_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(history, "flicklist_request", lambda adapter, method, url, **kwargs: calls.append({"method": method, "url": url, **kwargs}) or _Resp(200, {"added": 1}))

    item = {
        "type": "episode",
        "season": 1,
        "episode": 1,
        "watched_at": "2026-08-21T20:00:00.000Z",
        "ids": {"tmdb": "2181581", "imdb": "tt11957006", "tvdb": "8444132"},
        "show_ids": {"tmdb": "100088", "imdb": "tt3581920", "tvdb": "392256"},
    }

    res = history.add(object(), [item])

    assert res["count"] == 1
    assert calls[0]["json"]["items"] == [{
        "ids": {"tmdb": 100088, "imdb": "tt3581920", "tvdb": 392256},
        "media_type": "show",
        "season": 1,
        "episode": 1,
        "watched_at": "2026-08-21T20:00:00.000Z",
    }]


def test_history_add_rejects_success_status_without_write_counters(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    monkeypatch.setattr(history, "flicklist_request", lambda adapter, method, url, **kwargs: _Resp(200, {"ok": True}))

    res = history.add(object(), [{
        "type": "movie",
        "title": "Fight Club",
        "watched_at": "2026-08-21T20:00:00.000Z",
        "ids": {"tmdb": "550"},
    }])

    assert res["ok"] is False
    assert res["count"] == 0
    assert res["unresolved"][0]["status"] == "invalid_response"


def test_history_added_and_restored_items_match_sync_confirmations(monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.orchestrator._pairs_oneway import compute_effective_add
    from providers.sync._mod_FLICKLIST import _result_from
    from providers.sync.flicklist import _history as history
    from providers.sync.flicklist._common import key_of

    items = [
        {"type": "movie", "ids": {"tmdb": str(100000 + idx)}, "watched_at": "2026-08-21T20:00:00.000Z"}
        for idx in range(149)
    ]
    monkeypatch.setattr(history, "flicklist_request", lambda *args, **kwargs: _Resp(200, {"added": 14, "restored": 135}))

    result = _result_from(history.add(object(), items))
    attempted = [key_of(item) for item in items]
    confirmed = [key for key in result["confirmed_keys"] if key in set(attempted)]
    decision = compute_effective_add(
        attempted_keys=attempted,
        prov_confirmed=result["count"],
        confirmed_keys=confirmed,
        still_unresolved=set(),
        skipped_keys=set(),
        have_exact_keys=True,
        verify_after_write=False,
        provider_skipped=False,
    )

    assert decision["effective"] == 149
    assert decision["failed_keys"] == []


@pytest.mark.parametrize("operation", ["add", "remove"])
@pytest.mark.parametrize("mode", ["normal", "rewatch", "explicit"])
@pytest.mark.parametrize("media_type", ["movie", "episode"])
def test_history_write_confirmation_keys_follow_sync_mode(monkeypatch: pytest.MonkeyPatch, operation: str, mode: str, media_type: str) -> None:
    from providers.sync.flicklist import _history as history
    from providers.sync.flicklist._common import event_key, key_of

    items = [
        {"type": "movie", "ids": {"tmdb": "550"}, "watched_at": f"2026-08-{day}T20:00:00.000Z"}
        for day in (20, 21)
    ]
    if media_type == "episode":
        for item in items:
            item.update({"type": "episode", "show_ids": {"tmdb": "100088"}, "season": 1, "episode": 1})
    if mode != "normal":
        for item in items:
            item["_cw_rewatch_sync"] = True
            if mode == "explicit":
                item["_cw_event_key"] = event_key(item) + "~source"
    expected = [key_of(items[0])] if mode == "normal" else [str(item.get("_cw_event_key") or event_key(item)) for item in items]
    calls: list[dict[str, Any]] = []
    counter = "added" if operation == "add" else "removed"
    monkeypatch.setattr(history, "flicklist_request", lambda *args, **kwargs: calls.append(kwargs) or _Resp(200, {counter: len(expected)}))

    result = getattr(history, operation)(object(), items)

    assert result["confirmed_keys"] == expected
    assert result["unresolved_keys"] == []
    assert len(calls[0]["json"]["items"]) == len(expected)


def test_history_add_sends_1000_titles_per_request(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    class Adapter:
        config = {"flicklist": {}}

    sizes: list[int] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        items = list((kwargs.get("json") or {}).get("items") or [])
        sizes.append(len(items))
        return _Resp(200, {"added": len(items), "not_found": []})

    monkeypatch.setattr(history, "flicklist_request", fake_request)

    items = [
        {
            "type": "movie",
            "title": f"Movie {idx}",
            "watched_at": "2026-08-21T20:00:00.000Z",
            "ids": {"tmdb": str(100000 + idx)},
        }
        for idx in range(1205)
    ]

    res = history.add(Adapter(), items)

    assert sizes == [1000, 205]
    assert res["count"] == 1205


def test_season_rows_are_only_read_as_seasons_when_asked() -> None:
    from providers.sync.flicklist._common import key_of, read_minimal

    row = {"rating": 8.0, "season_number": 2, "episode_number": None, "title": "Breaking Bad", "year": 2008, "media_type": "tv", "ids": {"fldb": "flt_5b", "tmdb": 1396, "tvdb": 81189}}

    season = read_minimal(row, default_type="tv", seasons=True)
    assert season is not None
    assert season["type"] == "season"
    assert season["show_ids"] == {"tmdb": "1396", "tvdb": "81189"}
    assert key_of(season) == "tmdb:1396#season:2"
    assert key_of(read_minimal(row, default_type="tv") or {}) == "tmdb:1396#show"


def test_season_writes_need_the_season_opt_in() -> None:
    from providers.sync.flicklist._common import write_ident

    item = {"type": "season", "ids": {"tmdb": "3572"}, "show_ids": {"tmdb": "1396"}, "season": 2}

    assert write_ident(item) is None
    assert write_ident(item, seasons=True) == {"ids": {"tmdb": 1396}, "media_type": "show", "season": 2}
    assert write_ident({"type": "season", "ids": {"tmdb": "3572"}, "season": 2}, seasons=True) is None
    assert write_ident({"type": "season", "show_ids": {"tmdb": "1396"}, "_flicklist_fldb": "flt_5b", "season": 2}, seasons=True) == {"ids": {"fldb": "flt_5b"}, "media_type": "show", "season": 2}


def test_ratings_index_keeps_season_and_show_ratings_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _ratings as ratings

    ids = {"fldb": "flt_5b", "tmdb": 1396, "imdb": "tt0903747", "tvdb": 81189}
    rows = [
        {"rating": 9.0, "rated_at": "2026-10-01T00:00:00.000Z", "season_number": None, "episode_number": None, "title": "Breaking Bad", "media_type": "tv", "ids": ids},
        {"rating": 8.0, "rated_at": "2026-10-02T00:00:00.000Z", "season_number": 2, "episode_number": None, "title": "Breaking Bad", "media_type": "tv", "ids": ids},
        {"rating": 7.0, "rated_at": "2026-10-03T00:00:00.000Z", "season_number": 1, "episode_number": 1, "title": "Breaking Bad", "media_type": "tv", "ids": ids},
    ]
    monkeypatch.setattr(ratings, "flicklist_request", lambda *args, **kwargs: _Resp(200, rows))

    idx = ratings.build_index(object())

    assert {k: v["rating"] for k, v in idx.items()} == {"tmdb:1396#show": 9.0, "tmdb:1396#season:2": 8.0, "tmdb:1396#s01e01": 7.0}


def test_ratings_and_playlists_send_season_items(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _playlists as playlists
    from providers.sync.flicklist import _ratings as ratings

    calls: list[dict[str, Any]] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        if method == "GET" and url.endswith("/sync/lists"):
            return _Resp(200, [{"id": 42, "name": "Mine"}])
        calls.append({"method": method, "url": url, **kwargs})
        return _Resp(200, {"added": 1})

    monkeypatch.setattr(ratings, "flicklist_request", fake_request)
    monkeypatch.setattr(playlists, "flicklist_request", fake_request)
    item = {"type": "season", "show_ids": {"tmdb": "1396"}, "season": 2, "rating": 8}

    assert ratings.add(object(), [item])["count"] == 1
    assert playlists.add(object(), "42", [item])["count"] == 1
    assert calls[0]["json"]["items"] == [{"ids": {"tmdb": 1396}, "media_type": "show", "season": 2, "rating": 8.0}]
    assert calls[1]["json"]["items"] == [{"ids": {"tmdb": 1396}, "media_type": "show", "season": 2}]


def test_ratings_and_progress_episode_payloads_use_show_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _progress as progress
    from providers.sync.flicklist import _ratings as ratings

    calls: list[dict[str, Any]] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append({"method": method, "url": url, **kwargs})
        return _Resp(200, {"added": 1})

    monkeypatch.setattr(ratings, "flicklist_request", fake_request)
    monkeypatch.setattr(progress, "flicklist_request", fake_request)

    item = {
        "type": "episode",
        "season": 2,
        "episode": 4,
        "rating": 8,
        "progress_percent": 42.5,
        "ids": {"tmdb": "3089818", "imdb": "tt14968638", "tvdb": "8554003"},
        "show_ids": {"tmdb": "97546", "imdb": "tt10986410", "tvdb": "383203"},
    }

    assert ratings.add(object(), [item])["count"] == 1
    assert progress.add(object(), [item])["count"] == 1
    assert calls[0]["json"]["items"] == [{
        "ids": {"tmdb": 97546, "imdb": "tt10986410", "tvdb": 383203},
        "media_type": "show",
        "season": 2,
        "episode": 4,
        "rating": 8.0,
    }]
    assert calls[1]["json"] == {
        "ids": {"tmdb": 97546, "imdb": "tt10986410", "tvdb": 383203},
        "media_type": "show",
        "season": 2,
        "episode": 4,
        "progress": 42.5,
    }


def test_watchlist_rejects_episode_items_before_write(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _watchlist as watchlist

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(watchlist, "flicklist_request", lambda adapter, method, url, **kwargs: calls.append(kwargs) or _Resp(200, {}))

    item = {
        "type": "episode",
        "season": 1,
        "episode": 1,
        "ids": {"tmdb": "2181581"},
        "show_ids": {"tmdb": "100088"},
    }

    res = watchlist.add(object(), [item])

    assert calls == []
    assert res["count"] == 0
    assert res["unresolved"][0]["status"] == "unsupported_media_type"


def test_playlist_episode_payload_uses_show_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _playlists as playlists

    calls: list[dict[str, Any]] = []
    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        if method == "GET" and url.endswith("/sync/lists"):
            return _Resp(200, [{"id": 42, "name": "Mine"}])
        calls.append({"method": method, "url": url, **kwargs})
        return _Resp(200, {"added": 1})

    monkeypatch.setattr(playlists, "flicklist_request", fake_request)

    item = {
        "type": "episode",
        "season": 1,
        "episode": 3,
        "ids": {"tmdb": "4071040"},
        "show_ids": {"tmdb": "100088", "imdb": "tt3581920"},
    }

    res = playlists.add(object(), "42", [item])

    assert res["count"] == 1
    assert calls[0]["url"].endswith("/sync/lists/42/items")
    assert calls[0]["json"]["items"] == [{
        "ids": {"tmdb": 100088, "imdb": "tt3581920"},
        "media_type": "show",
        "season": 1,
        "episode": 3,
    }]


def test_sink_is_registered_for_webhook_and_watcher_destinations() -> None:
    from providers.scrobble.flicklist.sink import FlickListSink
    from providers.scrobble.routes import ROUTE_RATING_SINKS, ROUTE_SINKS, build_route_cfg, normalize_route
    from providers.scrobble.watch_manager import _make_sink
    from providers.webhooks.config import sink_configured, webhook_sinks
    from providers.webhooks.dispatch import _make_sink as make_webhook_sink

    route = normalize_route({"id": "R1", "provider": "plex", "sink": "flicklist"}, "R1")
    view = build_route_cfg(CFG, route)

    assert "flicklist" in ROUTE_SINKS
    assert "flicklist" in ROUTE_RATING_SINKS
    assert route["sink"] == "flicklist"
    assert view["flicklist"]["api_key"] == "fs_live_test"
    assert sink_configured(CFG, "flicklist", "default") is True
    assert sink_configured({"flicklist": {"token": "session-token"}}, "flicklist", "default") is True
    assert isinstance(_make_sink("flicklist", lambda: dict(CFG), "default"), FlickListSink)
    assert isinstance(make_webhook_sink("flicklist", "default", lambda: dict(CFG)), FlickListSink)

    cfg = {**CFG, "scrobble": {"webhook": {"sinks": ["flicklist"]}}}
    assert "flicklist" in webhook_sinks(cfg, "plex", "default")


def test_movie_scrobble_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.flicklist import sink as sink_mod
    from providers.scrobble.flicklist.sink import FlickListSink

    calls: list[dict[str, Any]] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append({"method": method, "url": url, **kwargs})
        return _Resp(204, {})

    monkeypatch.setattr(sink_mod, "flicklist_request", fake_request)
    monkeypatch.setattr(sink_mod, "record_watch", lambda *args, **kwargs: None)

    FlickListSink(cfg_provider=lambda: dict(CFG)).send(Event(action="start", progress=12.4))

    assert calls[0]["method"] == "POST"
    assert calls[0]["url"].endswith("/scrobble/start")
    assert calls[0]["json"] == {"ids": {"tmdb": 550, "imdb": "tt0137523"}, "media_type": "movie", "progress": 12.4}


def test_episode_scrobble_uses_show_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.flicklist import sink as sink_mod
    from providers.scrobble.flicklist.sink import FlickListSink

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(sink_mod, "flicklist_request", lambda adapter, method, url, **kwargs: calls.append({"method": method, "url": url, **kwargs}) or _Resp(204, {}))
    monkeypatch.setattr(sink_mod, "record_watch", lambda *args, **kwargs: None)

    FlickListSink(cfg_provider=lambda: dict(CFG)).send(Event(
        action="pause",
        media_type="episode",
        title="Severance",
        season=1,
        number=2,
        ids={"tmdb": "5978363", "imdb": "tt11280740", "tmdb_show": "95396", "imdb_show": "tt11280740"},
        progress=45,
    ))

    assert calls[0]["url"].endswith("/scrobble/pause")
    assert calls[0]["json"] == {
        "ids": {"tmdb": 95396, "imdb": "tt11280740"},
        "media_type": "show",
        "season": 1,
        "episode": 2,
        "progress": 45.0,
    }


def test_stop_between_flicklist_minimum_and_user_threshold_is_sent_as_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.flicklist import sink as sink_mod
    from providers.scrobble.flicklist.sink import FlickListSink

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(sink_mod, "flicklist_request", lambda adapter, method, url, **kwargs: calls.append({"url": url}) or _Resp(200, {}))
    monkeypatch.setattr(sink_mod, "record_watch", lambda *args, **kwargs: None)
    monkeypatch.setattr(sink_mod, "record_scrobble_event", lambda *args, **kwargs: None)
    cfg = {**CFG, "scrobble": {"flicklist": {"watched_at": 95}}}

    for progress in (40, 92, 96):
        FlickListSink(cfg_provider=lambda: dict(cfg)).send(Event(action="stop", progress=progress))

    assert [call["url"].rsplit("/", 1)[-1] for call in calls] == ["stop", "pause", "stop"]


def test_episode_scrobble_without_show_identity_is_not_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.flicklist import sink as sink_mod
    from providers.scrobble.flicklist.sink import FlickListSink

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(sink_mod, "flicklist_request", lambda adapter, method, url, **kwargs: calls.append({"method": method, "url": url, **kwargs}) or _Resp(200, {}))

    result = FlickListSink(cfg_provider=lambda: dict(CFG)).send(Event(
        action="start",
        media_type="episode",
        title="Severance",
        season=1,
        number=2,
        ids={"tmdb": "5978363", "imdb": "tt11280740"},
    ))

    assert result == {"ok": True, "log_status": "skipped", "reason": "missing_external_ids"}
    assert calls == []


def test_scrobble_sink_accepts_route_cfg_override(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.scrobble.flicklist import sink as sink_mod
    from providers.scrobble.flicklist.sink import FlickListSink

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(sink_mod, "flicklist_request", lambda adapter, method, url, **kwargs: calls.append({"method": method, "url": url, "cfg": adapter.config, **kwargs}) or _Resp(200, {}))
    monkeypatch.setattr(sink_mod, "record_watch", lambda *args, **kwargs: None)

    route_cfg = {
        "flicklist": {"api_key": "fs_live_route"},
        "scrobble": {"watch": {"route_provider": "plex", "route_provider_instance": "P1"}},
    }

    FlickListSink(cfg_provider=lambda: {}).send(Event(action="start"), cfg=route_cfg)

    assert calls
    assert calls[0]["cfg"]["flicklist"]["api_key"] == "fs_live_route"


def test_global_and_route_rating_surfaces_include_flicklist() -> None:
    from pathlib import Path

    import providers.webhooks.plex as wh
    from providers.scrobble.plex.ratings_sync import OPS_RATING_SINKS, RATING_SINKS

    root = Path(__file__).resolve().parents[1]
    watch = (root / "providers" / "scrobble" / "plex" / "watch.py").read_text(encoding="utf-8")
    api = (root / "api" / "scrobblerManagementAPI.py").read_text(encoding="utf-8")
    webhook_modal = english_source((root / "assets" / "js" / "modals" / "scrobbler-webhook" / "index.js").read_text(encoding="utf-8"))

    assert 'enable_flicklist = "flicklist" in custom_targets' in watch
    assert 'enable_flicklist = bool(watch_cfg.get("plex_flicklist_ratings"))' in watch
    assert '"flicklist": bool(watch.get("plex_flicklist_ratings"))' in api
    assert '"flicklist"' in webhook_modal.split("ratingSinks")[1].split("]")[0]
    assert "plex_flicklist_ratings" in wh._DEF_WEBHOOK
    assert "flicklist" in OPS_RATING_SINKS
    assert "flicklist" in RATING_SINKS
    assert "flicklist" in wh.RATING_SINKS


def test_history_index_uses_flicklist_header_pagination(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    class Adapter:
        config = {"flicklist": {"history_per_page": 100}}

    calls: list[dict[str, Any]] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append(kwargs)
        page = int((kwargs.get("params") or {}).get("page") or 1)
        payload = [
            {
                "media_type": "movie",
                "title": f"Movie {page}",
                "year": 2026,
                "watched_at": f"2026-08-2{page}T20:00:00.000Z",
                "ids": {"tmdb": 1000 + page},
            }
        ]
        return _Resp(200, payload, headers={"X-FlickList-Page-Count": "2"})

    monkeypatch.setattr(history, "flicklist_request", fake_request)

    out = history.build_index(Adapter())

    assert len(calls) == 3
    assert [call["params"]["page"] for call in calls[:2]] == [1, 2]
    assert sorted(out) == ["tmdb:1001@1787342400", "tmdb:1002@1787428800"]


def test_history_index_supplements_missing_movies_from_watched_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history
    from providers.sync.flicklist._common import URL_HISTORY, URL_WATCHED_MOVIES

    class Adapter:
        config = {"flicklist": {"history_per_page": 100}}

    calls: list[str] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append(url)
        if url == URL_HISTORY:
            return _Resp(200, [
                {
                    "id": 42,
                    "type": "episode",
                    "title": "Severance",
                    "episode_name": "Goodbye, Mrs. Selvig",
                    "season_number": 1,
                    "episode_number": 2,
                    "watched_at": "2026-08-21T20:00:00.000Z",
                    "ids": {"tmdb": 95396, "imdb": "tt11280740"},
                }
            ], headers={"X-FlickList-Page-Count": "1"})
        if url == URL_WATCHED_MOVIES:
            return _Resp(200, [
                {
                    "title": "Fight Club",
                    "year": 1999,
                    "plays": 1,
                    "last_watched_at": "2026-08-20T20:00:00.000Z",
                    "ids": {"tmdb": 550, "imdb": "tt0137523"},
                }
            ])
        return _Resp(404, {})

    monkeypatch.setattr(history, "flicklist_request", fake_request)

    out = history.build_index(Adapter())

    assert calls == [URL_HISTORY, URL_WATCHED_MOVIES]
    assert "tmdb:95396#s01e02@1787342400" in out
    assert out["tmdb:550"]["type"] == "movie"
    assert out["tmdb:550"]["watched_at"] == "2026-08-20T20:00:00.000Z"


def test_history_index_supplements_movie_only_accounts(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history
    from providers.sync.flicklist._common import URL_HISTORY, URL_WATCHED_MOVIES, URL_WATCHED_SHOWS

    calls: list[str] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append(url)
        if url == URL_HISTORY:
            return _Resp(200, [], headers={"X-FlickList-Page-Count": "1"})
        if url == URL_WATCHED_MOVIES:
            return _Resp(200, [{"title": "Heat", "year": 1995, "ids": {"tmdb": 949}}])
        if url == URL_WATCHED_SHOWS:
            return _Resp(200, [])
        return _Resp(404, {})

    monkeypatch.setattr(history, "flicklist_request", fake_request)

    out = history.build_index(object())

    assert calls == [URL_HISTORY, URL_WATCHED_MOVIES, URL_WATCHED_SHOWS]
    assert sorted(out) == ["tmdb:949"]


def test_history_index_supplements_empty_history_from_watched_show_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history
    from providers.sync.flicklist._common import URL_HISTORY, URL_WATCHED_MOVIES, URL_WATCHED_SHOWS

    calls: list[str] = []

    def fake_request(adapter: Any, method: str, url: str, **kwargs: Any) -> _Resp:
        calls.append(url)
        if url == URL_HISTORY:
            return _Resp(200, [], headers={"X-FlickList-Page-Count": "1"})
        if url == URL_WATCHED_MOVIES:
            return _Resp(200, [])
        if url == URL_WATCHED_SHOWS:
            return _Resp(200, [
                {
                    "show": {
                        "title": "Severance",
                        "year": 2022,
                        "ids": {"tmdb": 95396, "imdb": "tt11280740", "tvdb": 371980},
                    },
                    "last_watched_at": "2026-08-21T20:00:00.000Z",
                    "seasons": [
                        {
                            "number": 1,
                            "episodes": [
                                {"number": 1, "plays": 1, "last_watched_at": "2026-08-20T20:00:00.000Z"},
                                {"number": 2, "plays": 1, "last_watched_at": "2026-08-21T20:00:00.000Z"},
                            ],
                        }
                    ],
                }
            ])
        return _Resp(404, {})

    monkeypatch.setattr(history, "flicklist_request", fake_request)

    out = history.build_index(object())

    assert calls == [URL_HISTORY, URL_WATCHED_MOVIES, URL_WATCHED_SHOWS]
    assert sorted(out) == ["tmdb:95396#s01e01", "tmdb:95396#s01e02"]
    assert out["tmdb:95396#s01e02"]["watched_at"] == "2026-08-21T20:00:00.000Z"
    assert out["tmdb:95396#s01e02"]["show_ids"]["tmdb"] == "95396"


def test_playback_progress_service_registers_flicklist() -> None:
    from services.playback_progress.service import PHASE1_PROVIDERS, PlaybackProgressService

    cfg = {
        "flicklist": {
            "instances": {
                "kid": {"access_token": "session-token", "username": "kid"},
            }
        }
    }

    service = PlaybackProgressService()
    specs = [spec for spec in service.provider_instances(cfg) if spec["provider"] == "flicklist"]

    assert "flicklist" in PHASE1_PROVIDERS
    assert service._adapter("flicklist") is not None
    assert specs == [{"provider": "flicklist", "instance_id": "kid", "instance_label": "flicklist kid"}]


class _FakeFlickListOps:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def is_configured(self, cfg: dict[str, Any]) -> bool:
        return bool((cfg.get("flicklist") or {}).get("access_token") or (cfg.get("flicklist") or {}).get("api_key"))

    def capabilities(self) -> dict[str, Any]:
        return {
            "progress": {
                "read": True,
                "remove": True,
                "upsert": True,
                "types": {"movies": True, "episodes": True},
            },
            "history": {"write": True},
        }

    def build_index(self, cfg: dict[str, Any], *, feature: str) -> dict[str, dict[str, Any]]:
        assert feature == "progress"
        return {
            "tmdb:95396:s1e2": {
                "type": "episode",
                "title": "Goodbye, Mrs. Selvig",
                "series_title": "Severance",
                "season": 1,
                "episode": 2,
                "ids": {"tmdb": "95396", "imdb": "tt11280740"},
                "show_ids": {"tmdb": "95396", "imdb": "tt11280740"},
                "progress_percent": 45,
                "progress_at": "2026-08-22T20:00:00Z",
                "updated_at": "2026-08-22T20:00:00Z",
                "_flicklist_playback_id": "4471",
            }
        }

    def add(self, cfg: dict[str, Any], items: list[dict[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        self.calls.append({"op": "add", "feature": feature, "items": items, "dry_run": dry_run})
        return {"ok": True, "confirmed_keys": ["tmdb:95396:s1e2"]}

    def remove(self, cfg: dict[str, Any], items: list[dict[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        self.calls.append({"op": "remove", "feature": feature, "items": items, "dry_run": dry_run})
        return {"ok": True, "confirmed_keys": ["tmdb:95396:s1e2"]}


def test_flicklist_playback_adapter_lists_and_routes_actions() -> None:
    from services.playback_progress.adapters.flicklist import FlickListPlaybackAdapter

    fake = _FakeFlickListOps()
    adapter = FlickListPlaybackAdapter()
    adapter.ops = fake
    cfg = {"flicklist": {"access_token": "session-token"}}

    listed = adapter.list_progress(cfg, instance_id="default", instance_label="Default")
    assert listed.ok is True
    record = listed.items[0].to_dict()

    assert record["provider"] == "flicklist"
    assert record["remote_id"] == "4471"
    assert record["media_type"] == "episode"
    assert record["can_remove_progress"] is True
    assert record["can_mark_watched"] is True
    assert record["can_update_progress"] is True
    assert record["provider_metadata"]["show_ids"] == {"tmdb": "95396", "imdb": "tt11280740"}

    assert adapter.update_progress(cfg, record, 25, instance_id="default", instance_label="Default").ok is True
    assert adapter.mark_watched(cfg, record, instance_id="default", instance_label="Default").ok is True
    assert adapter.remove_progress(cfg, record, instance_id="default", instance_label="Default").ok is True

    assert fake.calls[0]["op"] == "add"
    assert fake.calls[0]["feature"] == "progress"
    assert fake.calls[0]["items"][0]["progress_percent"] == 25
    assert fake.calls[1]["op"] == "add"
    assert fake.calls[1]["feature"] == "history"
    assert fake.calls[2]["op"] == "remove"
    assert fake.calls[2]["feature"] == "progress"
    assert fake.calls[2]["items"][0]["_flicklist_playback_id"] == "4471"


def test_history_add_does_not_confirm_items_echoed_in_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    body = {
        "added": 0,
        "existing": 0,
        "not_found": [
            {"ids": {"fldb": None, "tmdb": 550, "imdb": "tt0137523", "tvdb": None}, "reason": "no_catalog_match"},
        ],
    }
    monkeypatch.setattr(history, "flicklist_request", lambda adapter, method, url, **kwargs: _Resp(200, body))

    res = history.add(object(), [{
        "type": "movie",
        "title": "Fight Club",
        "watched_at": "2026-08-21T20:00:00.000Z",
        "ids": {"tmdb": "550", "imdb": "tt0137523"},
    }])

    assert res["ok"] is False
    assert res["count"] == 0
    assert res["confirmed_keys"] == []
    assert res["unresolved"][0]["status"] == "not_found"


def test_history_add_confirms_when_counters_do_not_account_for_the_item(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    monkeypatch.setattr(history, "flicklist_request", lambda adapter, method, url, **kwargs: _Resp(200, {"added": 0, "existing": 0, "not_found": []}))

    res = history.add(object(), [{
        "type": "movie",
        "title": "Fight Club",
        "watched_at": "2026-08-21T20:00:00.000Z",
        "ids": {"tmdb": "550"},
    }])

    assert res["ok"] is True
    assert res["count"] == 1
    assert res["unresolved"] == []


def test_history_add_counts_existing_plays_as_confirmed(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history as history

    monkeypatch.setattr(history, "flicklist_request", lambda adapter, method, url, **kwargs: _Resp(200, {"added": 0, "existing": 1, "not_found": []}))

    res = history.add(object(), [{
        "type": "movie",
        "title": "Fight Club",
        "watched_at": "2026-08-21T20:00:00.000Z",
        "ids": {"tmdb": "550"},
    }])

    assert res["ok"] is True
    assert res["count"] == 1


def _flicklist_plays(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, list[Any], list[dict[str, Any]]]:
    from types import SimpleNamespace

    from providers.sync.flicklist import _history

    plays = [{"type": "movie", "ids": {"tmdb": "550"}, "watched_at": f"{year}-01-01T12:00:00Z"} for year in (2021, 2022)]
    other = {"type": "movie", "ids": {"tmdb": "603"}, "watched_at": "2020-01-01T12:00:00Z"}
    sent: list[Any] = []
    monkeypatch.setattr(_history, "build_index", lambda _adapter: {_history.event_key(row): row for row in [*plays, other]})
    monkeypatch.setattr(_history, "flicklist_request", lambda _adapter, method, _url, json: (sent.append(json["items"]), _Resp(200, {"removed": len(json["items"]), "not_found": []}))[1])
    adapter = SimpleNamespace(config={"flicklist": {}, "_cw_history_rewatches": True}, instance_id="default")
    return adapter, sent, [*plays, other]


def test_flicklist_never_hides_the_other_watches_of_a_title(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history

    adapter, sent, (first, second, other) = _flicklist_plays(monkeypatch)
    result = _history.remove(adapter, [first, other])
    assert [[row["ids"]["tmdb"] for row in batch] for batch in sent] == [[603]]
    assert not result["ok"]
    assert [row["reason"] for row in result["unresolved"]] == ["flicklist_single_play_remove_unsupported"]

    assert _history.remove(adapter, [first, second])["ok"]
    assert {row["ids"]["tmdb"] for row in sent[-1]} == {550}


def test_flicklist_title_removal_stays_one_request(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _history

    adapter, sent, (first, _second, _other) = _flicklist_plays(monkeypatch)
    adapter.config.pop("_cw_history_rewatches")
    monkeypatch.setattr(_history, "build_index", lambda _adapter: pytest.fail("a title removal needs no read"))
    assert _history.remove(adapter, [{key: value for key, value in first.items() if key != "watched_at"}])["ok"]
    assert len(sent) == 1


def test_editor_does_not_offer_single_watch_removal_on_flicklist() -> None:
    from cw_platform.modules_registry import load_sync_ops
    from services import editor_removal

    assert not editor_removal._supports_viewings("FLICKLIST", load_sync_ops("FLICKLIST"))
    assert editor_removal._supports_viewings("WETRAKR", load_sync_ops("WETRAKR"))
