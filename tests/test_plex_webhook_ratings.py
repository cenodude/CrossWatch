# CrossWatch test scripts
from __future__ import annotations

import json
import re

import pytest
from pathlib import Path
from typing import Any
from tests.i18n_source import english_source


ROOT = Path(__file__).resolve().parents[1]


def _js_const_array(relative_path: str, const_name: str) -> list[str]:
    text = (ROOT / relative_path).read_text(encoding="utf-8")
    match = re.search(rf"\bconst\s+{re.escape(const_name)}\s*=\s*(\[[^\]]*\])", text)
    assert match, f"{const_name} not found in {relative_path}"
    return list(json.loads(match.group(1)))


def _request(path: str = "/api/scrobbler/overview"):
    from starlette.requests import Request

    return Request(
        {
            "type": "http",
            "method": "GET",
            "path": path,
            "headers": [],
            "server": ("testserver", 80),
            "scheme": "http",
            "client": ("testclient", 50000),
            "app": object(),
        }
    )


def test_plex_webhook_ratings_forward_to_crosswatch_and_floppy(monkeypatch) -> None:
    from providers.scrobble.plex import ratings_sync
    from providers.webhooks import plex

    sent: list[dict[str, Any]] = []

    def fake_send_rating(provider: str, cfg: dict[str, Any], instance: str, item: dict[str, Any], rating: int) -> dict[str, Any]:
        sent.append({"provider": provider, "instance": instance, "item": item, "rating": rating})
        return {"ok": True, "resp": {"confirmed_keys": ["tmdb:550"]}}

    monkeypatch.setattr(plex, "_save_config", lambda _cfg: None)
    monkeypatch.setattr(ratings_sync, "send_rating", fake_send_rating)
    plex._LAST_RATING_BY_ACC.clear()

    cfg = {
        "scrobble": {
            "enabled": True,
            "sources": {"webhook": True},
            "webhook": {
                "sinks": ["crosswatch", "floppy"],
                "sink_instances": {"crosswatch": "CW-P01", "floppy": "F1"},
                "plex_crosswatch_ratings": True,
                "plex_floppy_ratings": True,
            },
        },
        "crosswatch": {"connected": True, "instances": {"CW-P01": {"connected": True}}},
        "floppy": {
            "server_url": "http://floppy.test",
            "api_token": "token",
            "instances": {"F1": {"server_url": "http://floppy.test", "api_token": "token"}},
        },
    }
    payload = {
        "event": "media.rate",
        "Account": {"title": "test-user"},
        "Metadata": {
            "type": "movie",
            "title": "Fight Club",
            "year": 1999,
            "ratingKey": "rk-550",
            "userRating": 8,
            "Guid": [{"id": "tmdb://550"}],
        },
    }

    result = plex.process_webhook(payload, {}, cfg=cfg)

    assert result["ok"] is True
    assert {call["provider"] for call in sent} == {"crosswatch", "floppy"}
    assert {call["instance"] for call in sent} == {"CW-P01", "F1"}
    assert all(call["item"]["ids"]["tmdb"] == 550 for call in sent)
    assert all(call["rating"] == 8 for call in sent)


@pytest.mark.parametrize("lookup", ["plex", "tmdb", "known", "missing"])
def test_plex_episode_rating_resolves_parent_without_replacing_episode_ids(monkeypatch, lookup) -> None:
    from providers.scrobble.plex import ratings_sync
    from providers.webhooks import plex

    sent = []
    parent_calls = []
    monkeypatch.setattr(plex, "_save_config", lambda _cfg: None)
    monkeypatch.setattr(plex, "archive_rating_results", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ratings_sync, "send_rating", lambda *args: sent.append(args[3]) or {"ok": True})
    monkeypatch.setattr(
        plex, "_plex_show_ids_from_metadata",
        lambda *_args, **_kwargs: parent_calls.append(True) or ({"tmdb": 213375, "tvdb": 426606} if lookup == "plex" else {}),
    )
    monkeypatch.setattr(plex, "show_tmdb_id", lambda *_args: 213375 if lookup == "tmdb" else None)
    plex._LAST_RATING_BY_ACC.clear()
    cfg = {
        "scrobble": {"enabled": True, "sources": {"webhook": True}, "webhook": {
            "sinks": ["crosswatch"], "plex_crosswatch_ratings": True,
        }},
        "crosswatch": {"enabled": True},
    }
    md = {
        "type": "episode", "title": "Theseus", "grandparentTitle": "VisionQuest",
        "parentIndex": 1, "index": 2, "ratingKey": "episode-2", "grandparentRatingKey": "show-1",
        "userRating": 6, "Guid": [{"id": "tmdb://6412926"}, {"id": "tvdb://12023758"}],
    }
    if lookup == "known":
        md["grandparentGuid"] = "tmdb://213375"

    result = plex.process_webhook({"event": "media.rate", "Metadata": md}, {}, cfg=cfg)

    assert result["ok"] is True
    assert len(sent) == 1
    assert sent[0]["ids"] == {"tmdb": 6412926, "tvdb": 12023758}
    assert sent[0]["rating"] == 6
    assert sent[0]["season"] == 1 and sent[0]["episode"] == 2
    if lookup == "missing":
        assert not sent[0].get("show_ids")
    else:
        assert sent[0]["show_ids"]["tmdb"] == 213375
    assert bool(parent_calls) is (lookup != "known")


def test_plex_webhook_rating_events_name_the_real_targets(monkeypatch) -> None:
    import cw_platform.event_archive as event_archive
    from providers.scrobble.plex import ratings_sync
    from providers.webhooks import plex

    archived: list[dict[str, Any]] = []

    def fake_send_rating(provider: str, cfg: dict[str, Any], instance: str, item: dict[str, Any], rating: int) -> dict[str, Any]:
        if provider == "floppy":
            return {"ok": False, "status": 503}
        if provider == "wetrakr":
            return {"ok": True, "skipped": True, "reason": "not_mapped"}
        return {"ok": True, "resp": {"confirmed_keys": ["tmdb:550"]}}

    monkeypatch.setattr(plex, "_save_config", lambda _cfg: None)
    monkeypatch.setattr(plex, "_sinks_from_webhook_cfg", lambda *_a: {"crosswatch", "floppy", "wetrakr"})
    monkeypatch.setattr(ratings_sync, "send_rating", fake_send_rating)
    monkeypatch.setattr(event_archive, "record_webhook", lambda **kw: archived.append(kw))
    plex._LAST_RATING_BY_ACC.clear()

    cfg = {
        "scrobble": {
            "enabled": True,
            "sources": {"webhook": True},
            "webhook": {
                "sinks": ["crosswatch", "floppy"],
                "sink_instances": {"crosswatch": "CW-P01", "floppy": "F1"},
                "plex_crosswatch_ratings": True,
                "plex_floppy_ratings": True,
                "plex_wetrakr_ratings": True,
            },
        },
        "crosswatch": {"connected": True, "instances": {"CW-P01": {"connected": True}}},
        "floppy": {
            "server_url": "http://floppy.test",
            "api_token": "token",
            "instances": {"F1": {"server_url": "http://floppy.test", "api_token": "token"}},
        },
    }
    payload = {
        "event": "media.rate",
        "Account": {"title": "test-user"},
        "Metadata": {
            "type": "movie",
            "title": "Fight Club",
            "year": 1999,
            "ratingKey": "rk-551",
            "userRating": 8,
            "Guid": [{"id": "tmdb://550"}],
        },
    }

    result = plex.process_webhook(payload, {}, cfg=cfg, provider_instance="P2")

    assert result["ok"] is True
    by_target = {row["destination_provider"]: row for row in archived}
    assert set(by_target) == {"crosswatch", "floppy", "wetrakr"}
    assert by_target["crosswatch"]["event_type"] == "rating_applied"
    assert by_target["crosswatch"]["destination_instance"] == "CW-P01"
    assert by_target["crosswatch"]["rating"] == 8
    assert by_target["floppy"]["event_type"] == "rating_failed"
    assert by_target["floppy"]["destination_instance"] == "F1"
    assert by_target["floppy"]["reason"] == "503"
    assert by_target["wetrakr"]["event_type"] == "rating_skipped"
    assert by_target["wetrakr"]["reason"] == "not_mapped"
    assert all(row["source_provider"] == "plex" and row["source_instance"] == "P2" for row in archived)


def test_global_plex_rating_surfaces_cover_dispatcher_sinks(monkeypatch) -> None:
    from api import scrobblerManagementAPI as management
    from providers.scrobble.plex import ratings_sync
    from providers.scrobble.plex.ratings_sync import RATING_SINKS
    from providers.sync._mod_SCROB import OPS as SCROB_OPS

    rating_sinks = set(RATING_SINKS)

    assert ratings_sync._ops("scrob") is SCROB_OPS
    assert SCROB_OPS.features()["ratings"] is True
    assert set(_js_const_array("assets/js/scrobbler.js", "plexRatingSinks")) == rating_sinks
    assert rating_sinks <= set(_js_const_array("assets/js/modals/scrobbler-webhook/index.js", "ratingSinks"))
    assert rating_sinks <= set(_js_const_array("assets/js/modals/scrobbler-route/index.js", "ratingSinks"))

    cfg = {
        "scrobble": {
            "enabled": True,
            "sources": {"watcher": True, "webhook": False},
            "watch": {f"plex_{sink}_ratings": True for sink in RATING_SINKS},
        },
        "security": {"webhook_ids": {"plexwatcher": "ratings-token"}},
    }
    monkeypatch.setattr(management, "_runtime_status", lambda _request, _cfg: {})
    monkeypatch.setattr(management, "request_user", lambda _request: None)

    overview = management.build_overview(cfg, _request())
    global_ratings = overview["source_state"]["global_plex_ratings"]

    assert set(global_ratings) - {"endpoint_url"} == rating_sinks
    assert all(global_ratings[sink] is True for sink in RATING_SINKS)
    assert global_ratings["endpoint_url"] == "http://testserver/webhook/plexwatcher?token=ratings-token"

    saved: dict[str, Any] = {}
    monkeypatch.setattr(management, "load_config", lambda: {"scrobble": {"watch": {}}})
    monkeypatch.setattr(management, "save_config", lambda cfg: saved.update(cfg))
    monkeypatch.setattr(management, "_after_config_save", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(management, "_watch_runtime_changed", lambda _before, _after: False)

    response = management.api_scrobbler_settings(
        _request("/api/scrobbler/settings"),
        {"global_plex_ratings": {sink: True for sink in RATING_SINKS}},
    )
    body = json.loads(bytes(response.body))

    assert body["ok"] is True
    assert all(saved["scrobble"]["watch"][f"plex_{sink}_ratings"] is True for sink in RATING_SINKS)


def test_scrobbler_overview_reuses_runtime_status(monkeypatch) -> None:
    from api import scrobblerManagementAPI as management

    calls = 0

    def fake_runtime(_request, _cfg):
        nonlocal calls
        calls += 1
        return {
            "running": True,
            "alive": True,
            "groups": [],
            "routes": [{"id": "R1", "running": True, "sink": "trakt"}],
        }

    cfg = {
        "trakt": {"access_token": "token"},
        "plex": {"token": "token", "baseurl": "http://plex"},
        "scrobble": {
            "enabled": True,
            "sources": {"watcher": True},
            "watch": {
                "routes": [
                    {
                        "id": "R1",
                        "enabled": True,
                        "provider": "plex",
                        "provider_instance": "default",
                        "sink": "trakt",
                        "sink_instance": "default",
                    }
                ]
            },
        },
    }
    monkeypatch.setattr(management, "_runtime_status", fake_runtime)
    monkeypatch.setattr(management, "_webhook_cards", lambda _cfg, _request: [])
    monkeypatch.setattr(management, "_eligible_sources", lambda _cfg: [])
    monkeypatch.setattr(management, "_destination_availability", lambda _cfg: [])
    monkeypatch.setattr(management, "request_user", lambda _request: None)

    overview = management.build_overview(cfg, _request())

    assert calls == 1
    assert overview["watcher_runtime"]["running"] is True
    assert overview["routes"][0]["runtime"]["running"] is True


def test_global_plex_rating_targets_only_show_configured_or_enabled_sinks() -> None:
    js = english_source((ROOT / "assets" / "js" / "scrobbler.js").read_text(encoding="utf-8"))
    block = js.split("function renderRatingsWebhook(o)", 1)[1].split("function renderWebhookDefaults(o)", 1)[0]

    assert "const configured = new Set((o.destination_availability || [])" in block
    assert ".filter((g) => (g?.profiles || []).some((p) => p?.configured))" in block
    assert "const visibleSinks = plexRatingSinks.filter((k) => configured.has(k) || r[k]);" in block
    assert "visibleSinks.map((k)" in block
    assert "plexRatingSinks.map((k)" not in block
    assert "Configure a ratings destination first." in block


def test_scrobbler_rating_modals_keep_enabled_unconfigured_sinks_visible() -> None:
    webhook = english_source((ROOT / "assets" / "js" / "modals" / "scrobbler-webhook" / "index.js").read_text(encoding="utf-8"))
    route = english_source((ROOT / "assets" / "js" / "modals" / "scrobbler-route" / "index.js").read_text(encoding="utf-8"))

    webhook_block = webhook.split("function visibleRatingSinks(selected = [])", 1)[1].split("function selectedSinkKey()", 1)[0]
    assert "const available = availableRatingSinks();" in webhook_block
    assert "ratingSinks.includes(x) && x !== self" in webhook_block
    assert "return [...selectedList.filter((x) => !available.includes(x)), ...available]" in webhook_block

    webhook_panel = webhook.split("function ratingsPanel(provider, ratingsTargets)", 1)[1].split("function optionsPanel()", 1)[0]
    assert "const targets = visibleRatingSinks(ratingsTargets);" in webhook_panel
    assert 'class="scrm-target${configured ? "" : " is-unconfigured"}"' in webhook_panel
    assert " - not configured" in webhook_panel

    route_render = route.split("function enableSelectedUnavailableRatingTargets()", 1)[1].split("function normalizeActiveTab", 1)[0]
    assert '.scrm-target.is-disabled input[data-rating-target]:checked' in route_render
    assert "input.disabled = false;" in route_render
    assert 'target?.classList.add("is-unconfigured");' in route_render


def test_scrobbler_loader_waits_for_auth_bootstrap_before_blocking() -> None:
    scrobbler = english_source((ROOT / "assets" / "js" / "scrobbler.js").read_text(encoding="utf-8"))
    core = english_source((ROOT / "assets" / "helpers" / "core.js").read_text(encoding="utf-8"))

    auth_block = scrobbler.split("async function authSetupBlocked()", 1)[1].split("async function j", 1)[0]
    assert "w.__cwAuthBootstrapState" in auth_block
    assert "w.__cwAuthBootstrapPromise" in auth_block
    assert "await pending.catch(() => null)" in auth_block
    assert "return resolved.blocked;" in auth_block
    assert "if (await authSetupBlocked()) throw authPendingError();" in scrobbler
    assert 'err.code = "auth_setup_pending";' in scrobbler
    assert "renderAuthPending();" in scrobbler
    assert 'Promise.resolve(boot).catch((err) => console.warn("[scrobbler] init failed", err));' in core
    assert 'Promise.resolve(window.Scrobbler?.refresh?.()).catch((err) => console.warn("[scrobbler] refresh failed", err));' in core


def test_send_rating_supports_scrob_ops_sink(monkeypatch) -> None:
    from providers.scrobble.plex.ratings_sync import send_rating
    from providers.sync.scrob import _ratings as scrob_ratings

    class Resp:
        status_code = 200
        text = "{}"

        def json(self) -> dict[str, Any]:
            return {"ok": True}

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(scrob_ratings, "scrob_request", lambda adapter, method, path, **kwargs: calls.append({"method": method, "path": path, **kwargs}) or Resp())

    cfg = {"scrob": {"server_url": "http://scrob.test", "api_key": "scrob-token", "username": "test-user", "password": "secret"}}
    item = {"type": "movie", "ids": {"tmdb": "550"}, "title": "Fight Club", "rating": 8}

    result = send_rating("scrob", cfg, "default", item, 8)

    assert result["ok"] is True
    assert calls == [{"method": "POST", "path": scrob_ratings.PATH_RATINGS, "json": {"tmdb_id": 550, "media_type": "movie", "rating": 8.0}}]


def test_plex_webhook_ratings_forward_to_every_dispatcher_sink(monkeypatch) -> None:
    from providers.scrobble.plex import ratings_sync
    from providers.scrobble.plex import watch as plex_watch
    from providers.webhooks import plex

    class Resp:
        status_code = 200
        text = "{}"

        def json(self) -> dict[str, Any]:
            return {"ok": True}

    trakt_calls: list[dict[str, Any]] = []
    ops_calls: list[dict[str, Any]] = []

    def fake_send_rating(provider: str, cfg: dict[str, Any], instance: str, item: dict[str, Any], rating: int) -> dict[str, Any]:
        ops_calls.append({"provider": provider, "instance": instance, "item": item, "rating": rating})
        return {"ok": True, "resp": {"confirmed_keys": ["tmdb:550"]}}

    monkeypatch.setattr(plex, "_save_config", lambda _cfg: None)
    monkeypatch.setattr(plex, "_post_trakt", lambda path, body, cfg, instance_id=None: trakt_calls.append({"path": path, "body": body}) or Resp())
    monkeypatch.setattr(plex_watch, "_simkl_send_rating", lambda media_type, ids, rating, cfg, logger, instance_id=None: {"ok": True, "provider": "simkl"})
    monkeypatch.setattr(plex_watch, "_mdblist_send_rating", lambda media_type, ids, rating, cfg, logger, instance_id=None: {"ok": True, "provider": "mdblist"})
    monkeypatch.setattr(ratings_sync, "send_rating", fake_send_rating)
    plex._LAST_RATING_BY_ACC.clear()

    flags = {f"plex_{sink}_ratings": True for sink in ratings_sync.RATING_SINKS}
    cfg = {
        "scrobble": {
            "enabled": True,
            "sources": {"webhook": True},
            "webhook": {
                "sinks": list(ratings_sync.RATING_SINKS),
                "sink_instances": {sink: f"{sink}-profile" for sink in ratings_sync.RATING_SINKS},
                "pause_debounce_seconds": 5,
                "suppress_start_at": 99,
                "probe_session_progress": True,
                **flags,
            },
            "trakt": {"stop_pause_threshold": 80, "force_stop_at": 95, "regress_tolerance_percent": 5},
        },
        "trakt": {"access_token": "trakt-token", "instances": {"trakt-profile": {"access_token": "trakt-token"}}},
        "simkl": {"access_token": "simkl-token", "instances": {"simkl-profile": {"access_token": "simkl-token"}}},
        "mdblist": {"api_key": "mdblist-token", "instances": {"mdblist-profile": {"api_key": "mdblist-token"}}},
        "crosswatch": {"enabled": True, "instances": {"crosswatch-profile": {"enabled": True}}},
        "floppy": {"instances": {"floppy-profile": {"server_url": "http://floppy.test", "api_token": "floppy-token"}}},
        "punchplay": {"access_token": "punchplay-token", "instances": {"punchplay-profile": {"access_token": "punchplay-token"}}},
        "flicklist": {"api_key": "flicklist-token", "instances": {"flicklist-profile": {"api_key": "flicklist-token"}}},
        "wetrakr": {"instances": {"wetrakr-profile": {"access_token": "wetrakr-token"}}},
        "movieparadise": {"instances": {"movieparadise-profile": {"access_token": "movieparadise-token"}}},
        "bingebase": {"instances": {"bingebase-profile": {"access_token": "bingebase-token"}}},
        "kitsu": {"instances": {"kitsu-profile": {"access_token": "kitsu-token"}}},
        "myanimelist": {"instances": {"myanimelist-profile": {"access_token": "mal-token"}}},
        "silo": {"instances": {"silo-profile": {"server_url": "http://silo.test", "access_token": "silo-token", "refresh_token": "r", "profile_id": "p-1"}}},
        "scrob": {
            "server_url": "http://scrob.test",
            "api_key": "scrob-token",
            "username": "test-user",
            "password": "secret",
            "instances": {
                "scrob-profile": {
                    "server_url": "http://scrob.test",
                    "api_key": "scrob-token",
                    "username": "test-user",
                    "password": "secret",
                }
            },
        },
    }
    payload = {
        "event": "media.rate",
        "Account": {"title": "test-user"},
        "Metadata": {
            "type": "movie",
            "title": "Fight Club",
            "year": 1999,
            "ratingKey": "rk-550-all",
            "userRating": 8,
            "Guid": [{"id": "tmdb://550"}],
        },
    }

    result = plex.process_webhook(payload, {}, cfg=cfg)

    assert result["ok"] is True
    assert set(result) >= {"trakt", "simkl", "mdblist", *ratings_sync.OPS_RATING_SINKS}
    assert trakt_calls and trakt_calls[0]["path"] == "/sync/ratings"
    assert {call["provider"] for call in ops_calls} == set(ratings_sync.OPS_RATING_SINKS)
    assert {call["instance"] for call in ops_calls} == {f"{sink}-profile" for sink in ratings_sync.OPS_RATING_SINKS}


@pytest.mark.parametrize("lookup", ["plex", "tmdb", "known", "missing"])
@pytest.mark.parametrize("custom", [False, True])
@pytest.mark.parametrize("rating", [6, 0])
def test_plex_watcher_episode_rating_resolves_parent(monkeypatch, lookup, custom, rating) -> None:
    from providers.scrobble.plex import ratings_sync, watch
    from providers.webhooks import plex

    sent = []
    parent_calls = []
    tmdb_calls = []
    monkeypatch.setattr(watch, "_archive_route_ratings", lambda *_args: None)
    monkeypatch.setattr(ratings_sync, "send_rating", lambda *args: sent.append(args) or {"ok": True})
    monkeypatch.setattr(
        plex, "_plex_show_ids_from_metadata",
        lambda *_args, **_kwargs: parent_calls.append(True) or ({"tmdb": 213375, "tvdb": 426606} if lookup == "plex" else {}),
    )
    monkeypatch.setattr(
        plex, "show_tmdb_id",
        lambda cfg, show, episode: tmdb_calls.append((dict(show), dict(episode))) or (213375 if lookup == "tmdb" else None),
    )
    watch._LAST_RATING_BY_ACC.clear()
    cfg = {"scrobble": {"enabled": True, "sources": {"watcher": True}, "watch": {
        "plex_crosswatch_ratings": True, "route_provider": "plex", "route_sink_instance": "CW-P01",
        "route_options": {"ratings": {"mode": "custom", "targets": ["crosswatch"]}},
    }}}
    md = {
        "type": "episode", "title": "Theseus", "grandparentTitle": "VisionQuest",
        "parentIndex": 1, "index": 2, "ratingKey": "episode-2", "grandparentRatingKey": "show-1",
        "userRating": rating, "Guid": [{"id": "tmdb://6412926"}, {"id": "imdb://tt38934465"}],
    }
    if lookup == "known":
        md["grandparentGuid"] = "tmdb://213375"

    result = watch.process_rating_webhook({"event": "media.rate", "Metadata": md}, {}, cfg_override=cfg, route_hook={} if custom else None)

    assert result["crosswatch"]["ok"]
    assert len(sent) == 1
    provider, _cfg, instance, item, value = sent[0]
    assert (provider, instance, value) == ("crosswatch", "CW-P01", rating)
    assert item["ids"] == {"tmdb": 6412926, "imdb": "tt38934465"}
    assert item["series_title"] == "VisionQuest"
    assert (item["season"], item["episode"]) == (1, 2)
    assert item.get("rating") == (rating or None)
    if lookup == "missing":
        assert not item.get("show_ids")
    else:
        assert item["show_ids"]["tmdb"] == 213375
    assert bool(parent_calls) is (lookup != "known")
    assert bool(tmdb_calls) is (lookup in {"tmdb", "missing"})
    if tmdb_calls:
        assert tmdb_calls[0][1]["imdb"] == "tt38934465"


@pytest.mark.parametrize("provider", ["kitsu", "myanimelist"])
@pytest.mark.parametrize("custom", [False, True])
@pytest.mark.parametrize("rating", [8.5, 0])
def test_anime_watcher_ratings_route_to_selected_profile(monkeypatch, provider, custom, rating):
    from providers.scrobble.plex import ratings_sync, watch

    calls = []
    monkeypatch.setattr(ratings_sync, "send_rating", lambda *args: calls.append(args) or {"ok": True})
    watch._LAST_RATING_BY_ACC.clear()
    cfg = {"scrobble": {"enabled": True, "sources": {"watcher": True}, "watch": {
        f"plex_{provider}_ratings": True,
        "route_provider": "plex", "route_sink_instance": "P01",
        "route_options": {"ratings": {"mode": "custom", "targets": [provider]}},
    }}}
    payload = {"event": "media.rate", "Metadata": {
        "type": "show", "title": "Cowboy Bebop", "ratingKey": "test",
        "userRating": rating, "Guid": [{"id": "tvdb://76885"}],
    }}
    result = watch.process_rating_webhook(payload, {}, cfg_override=cfg, route_hook={} if custom else None)
    assert result[provider]["ok"]
    assert len(calls) == 1
    assert calls[0][0] == provider and calls[0][2] == "P01"
    assert calls[0][3]["ids"] == {"tvdb": 76885}
    assert calls[0][4] == rating


@pytest.mark.parametrize("provider", ["kitsu", "myanimelist"])
@pytest.mark.parametrize("rating", [8.5, 0])
def test_anime_rating_dispatch_preserves_profile_and_handles_unrating(monkeypatch, provider, rating):
    from providers.scrobble.plex import ratings_sync

    calls = []
    class Ops:
        def add(self, cfg, items, **kwargs):
            calls.append(("add", cfg, items, kwargs))
            return {"confirmed_keys": ["mal:1"]}
        def remove(self, cfg, items, **kwargs):
            calls.append(("remove", cfg, items, kwargs))
            return {"confirmed_keys": ["mal:1"]}
    monkeypatch.setattr(ratings_sync, "_ops", lambda name: Ops())
    cfg = {provider: {"access_token": "default-token", "instances": {"P01": {"access_token": "selected-token"}}}}
    item = {"type": "show", "ids": {"mal": "1", "kitsu": "1"}}
    result = ratings_sync.send_rating(provider, cfg, "P01", item, rating)
    assert result["ok"]
    action, view, items, kwargs = calls[0]
    assert action == ("add" if rating else "remove")
    assert view["_cw_provider_instance"] == "P01"
    assert view[provider]["access_token"] == "selected-token"
    assert items[0]["ids"] == item["ids"]
    assert kwargs == {"feature": "ratings", "dry_run": False}
    if rating:
        assert items[0]["rating"] == 9


@pytest.mark.parametrize("provider", ["kitsu", "myanimelist"])
@pytest.mark.parametrize("media_type", ["season", "episode"])
def test_anime_rating_dispatch_skips_unsupported_media(provider, media_type):
    from providers.scrobble.plex.ratings_sync import send_rating

    result = send_rating(provider, {}, "default", {"type": media_type, "ids": {"mal": "1"}}, 8)
    assert result == {"ok": True, "skipped": True, "reason": "unsupported_media_type"}
