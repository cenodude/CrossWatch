from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
import requests

from api import manualAPI
from cw_platform.orchestrator import _applier
from providers.sync import _mod_common
from providers.sync.emby import _history as emby_history
from providers.sync.mdblist import _common as mdblist_common, _history as mdblist_history
from providers.sync.plex import _history as plex_history
from providers.sync.punchplay import _common as punchplay_common

SIMKL = {"provider": "SIMKL", "instance": "default"}
TRAKT = {"provider": "TRAKT", "instance": "default"}


def _targets(_cfg: Any, _user: Any = None) -> list[dict[str, Any]]:
    return [
        {**SIMKL, "history_enabled": True, "ratings_enabled": True, "watchlist_enabled": True, "episode_list": True},
        {**TRAKT, "history_enabled": True, "ratings_enabled": True, "watchlist_enabled": True, "collection_enabled": True, "episode_list": False},
    ]


class _Ops:
    def __init__(self, calls: list[tuple[str, str, list[dict[str, Any]]]], provider: str) -> None:
        self.calls = calls
        self.provider = provider

    def add(self, _cfg: Any, items: list[dict[str, Any]], feature: str = "") -> dict[str, Any]:
        self.calls.append((self.provider, feature, items))
        return {"ok": True, "count": len(items)}


remembered: list[tuple[tuple[Any, ...], dict[str, Any]]] = []


@pytest.fixture()
def calls(monkeypatch) -> list[tuple[str, str, list[dict[str, Any]]]]:
    seen: list[tuple[str, str, list[dict[str, Any]]]] = []
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda: {})
    monkeypatch.setattr(manualAPI, "_manual_history_targets", _targets)
    monkeypatch.setattr(manualAPI, "request_user", lambda _request: None)
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: _Ops(seen, provider))
    monkeypatch.setattr(manualAPI, "build_provider_config_view", lambda _cfg, provider, instance: {})
    monkeypatch.setattr(manualAPI, "_manual_external_ids", lambda _type, tmdb: {"tmdb": int(tmdb), "tvdb": 71470})
    monkeypatch.setattr(manualAPI, "_title_targets", lambda _cfg, rows, _request, **_kwargs: rows)
    monkeypatch.setattr(manualAPI, "_remember_sent", lambda *args, **kwargs: remembered.append((args, kwargs)))
    remembered.clear()
    return seen


def _body(response: Any) -> dict[str, Any]:
    return json.loads(response.body)


SHOW = {"type": "show", "tmdb": 655, "title": "Star Trek: The Next Generation", "year": 1987}


def test_manual_episodes_are_cleaned_sorted_and_unique() -> None:
    rows = manualAPI._manual_episodes([
        {"season": 1, "episode": 2, "air_date": "1987-09-28"},
        {"season": "1", "episode": "1"},
        {"season": 1, "episode": 2},
        {"season": -1, "episode": 1},
        {"season": 1, "episode": 0},
        "bad",
    ])

    assert rows == [
        {"season": 1, "episode": 1, "air_date": None},
        {"season": 1, "episode": 2, "air_date": "1987-09-28"},
    ]


def test_simkl_episode_rows_group_seasons_and_keep_specials_last() -> None:
    rows = manualAPI._simkl_episode_rows([
        {"type": "episode", "season": 1, "episode": 2, "title": "Encounter at Farpoint (2)", "date": "1987-09-28T20:00:00-05:00"},
        {"type": "episode", "season": 1, "episode": 1, "title": "Encounter at Farpoint (1)", "date": "1987-09-28T20:00:00-05:00"},
        {"type": "special", "episode": 1, "title": "Making of"},
        {"type": "episode", "season": 1, "episode": 1, "title": "Duplicate"},
        {"type": "episode", "title": "No numbers"},
    ])

    assert [row["season"] for row in rows] == [1, 0]
    assert rows[0]["name"] == "Season 1"
    assert rows[0]["episode_count"] == 2
    assert [ep["episode"] for ep in rows[0]["episodes"]] == [1, 2]
    assert rows[0]["episodes"][1] == {"episode": 2, "name": "Encounter at Farpoint (2)", "air_date": "1987-09-28"}
    assert rows[1]["name"] == "Specials"


MOVIE = {"type": "movie", "tmdb": 238, "title": "The Godfather", "year": 1972}


def _send_movie(**extra: Any) -> dict[str, Any]:
    return _body(manualAPI.api_manual_watched(payload={"item": MOVIE, "providers": [TRAKT], "actions": {"history": True}, **extra}))


def test_a_watched_title_goes_out_as_a_rewatch(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda provider, ops, mode: True)
    monkeypatch.setattr(manualAPI, "config_with_history_rewatches", lambda cfg, on: {"rewatches": on})
    assert _send_movie(rewatch=["TRAKT:default"])["ok"] is True
    _provider, _feature, items = calls[0]
    assert items[0]["_cw_rewatch_sync"] is True
    assert "@" in items[0]["_cw_event_key"]
    assert remembered[0][1] == {"rewatch": True}


def test_a_plain_add_stays_plain(calls) -> None:
    assert _send_movie()["ok"] is True
    assert "_cw_rewatch_sync" not in calls[0][2][0]
    assert remembered[0][1] == {"rewatch": False}


def test_a_provider_that_keeps_one_play_is_skipped_for_a_rewatch(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda provider, ops, mode: False)
    body = _send_movie(rewatch=["TRAKT:default"])
    assert calls == []
    assert body["results"][0]["history_skipped"] == "rewatch_not_supported"
    assert body["ok"] is True


EPISODES = [{"season": 1, "episode": 1, "air_date": "1987-09-28"}, {"season": 1, "episode": 2, "air_date": "1987-10-05"}]


def _send_episodes(**extra: Any) -> dict[str, Any]:
    payload = {"item": SHOW, "providers": [TRAKT], "actions": {"history": True}, "date_mode": "release", "episodes": EPISODES, **extra}
    return _body(manualAPI.api_manual_watched(payload=payload))


WATCHED_FIRST = [{"target": "TRAKT:default", "episodes": [{"season": 1, "episode": 1}]}]


def test_one_play_providers_still_get_the_unwatched_episodes(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda provider, ops, mode: False)
    body = _send_episodes(rewatch=WATCHED_FIRST)
    assert [row["episode"] for row in calls[0][2]] == [2]
    assert "_cw_rewatch_sync" not in calls[0][2][0]
    assert "history_skipped" not in body["results"][0]


def test_one_play_providers_skip_when_every_episode_is_watched(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda provider, ops, mode: False)
    every = [{"target": "TRAKT:default", "episodes": [{"season": 1, "episode": 1}, {"season": 1, "episode": 2}]}]
    assert _send_episodes(rewatch=every)["results"][0]["history_skipped"] == "rewatch_not_supported"
    assert calls == []


def test_only_watched_episodes_go_out_as_rewatches(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda provider, ops, mode: True)
    monkeypatch.setattr(manualAPI, "config_with_history_rewatches", lambda cfg, on: {"rewatches": on})
    _send_episodes(rewatch=WATCHED_FIRST)
    first, second = calls[0][2]
    assert first["_cw_rewatch_sync"] is True
    assert "_cw_rewatch_sync" not in second


def test_history_follows_the_whole_show_or_episode_rule_when_sending(calls, monkeypatch) -> None:
    rows = [{**TRAKT, "history_enabled": True, "history_whole_show": False, "history_episodes": True}]
    monkeypatch.setattr(manualAPI, "_title_targets", lambda _cfg, _rows, _request, **_kwargs: rows)
    whole = _body(manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT], "actions": {"history": True}}))
    assert whole["results"][0]["history_skipped"] == "history_not_supported"
    assert calls == []
    _send_episodes()
    assert len(calls[0][2]) == 2


def test_quick_add_keeps_what_was_sent_for_every_feature(calls) -> None:
    manualAPI.api_manual_watched(payload={"item": MOVIE, "providers": [TRAKT], "actions": {"history": True, "watchlist": True, "rating": True, "collection": True}, "rating": 8})
    assert [args[2] for args, _kwargs in remembered] == ["history", "watchlist", "ratings", "collection"]


def _rules(monkeypatch, *, linked: bool = False, anime: bool | None = None, caps: Any = None) -> None:
    ops = type("Ops", (), {"capabilities": lambda self: caps or {}})()
    monkeypatch.undo()
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: ops)
    monkeypatch.setattr(manualAPI, "user_profiles_for_instance", lambda cfg, provider, instance: [{"id": "P02"}] if linked else [])
    monkeypatch.setattr(manualAPI, "_manual_title_is_anime", lambda cfg, media_type, tmdb: anime)


ROW = {"provider": "TRAKT", "instance": "default", "history_enabled": True, "watchlist_enabled": True}
ANILIST = {"provider": "ANILIST", "instance": "default", "history_enabled": True}


def test_quick_add_targets_use_the_custom_account_name(monkeypatch) -> None:
    import api.editorAPI as editor

    ops = type("Ops", (), {"features": lambda self: {"history": True}, "is_configured": lambda self, cfg: True, "label": lambda self: "Trakt"})()
    monkeypatch.setattr(manualAPI, "sync_provider_names", lambda upper=True: ["TRAKT"])
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: ops)
    monkeypatch.setattr(manualAPI, "list_instance_ids", lambda cfg, provider: ["default", "P01"])
    monkeypatch.setattr(manualAPI, "build_provider_config_view", lambda cfg, provider, instance: {})
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda provider, ops, mode: False)
    monkeypatch.setattr(editor, "_provider_instance_label", lambda cfg, provider, instance: "Living room" if instance == "P01" else "Default")
    rows = {row["instance"]: row for row in manualAPI._manual_history_targets({})}
    assert rows["P01"]["instance_label"] == "Living room"
    assert rows["P01"]["display"] == "Trakt (Living room)"
    assert rows["default"]["display"] == "Trakt"


def test_quick_add_leaves_out_other_peoples_accounts(monkeypatch) -> None:
    _rules(monkeypatch, linked=True)
    assert manualAPI._title_targets({}, [ROW], None) == []


def test_quick_add_shows_a_profile_only_its_own_accounts(monkeypatch) -> None:
    import api.editorAPI as editor

    _rules(monkeypatch, linked=True)
    monkeypatch.setattr(editor, "_profile_instances", lambda cfg, profile: {("TRAKT", "default")})
    assert [row["provider"] for row in manualAPI._title_targets({}, [ROW, ANILIST], None, user_profile="P01")] == ["TRAKT"]


def test_episode_only_history_providers_stay_available_for_a_show(monkeypatch) -> None:
    caps = {"history": {"write": True, "types": {"movies": True, "shows": False, "episodes": True}}}
    _rules(monkeypatch, caps=caps)
    row = manualAPI._title_targets({}, [ROW], None, media_type="show")[0]
    assert row["history_enabled"] is True
    assert row["history_whole_show"] is False
    assert row["history_episodes"] is True
    assert "history_whole_show" not in manualAPI._title_targets({}, [ROW], None, media_type="movie")[0]


def test_quick_add_blocks_read_only_and_unsupported_types_per_feature(monkeypatch) -> None:
    _rules(monkeypatch, caps={"history": {"write": False}, "watchlist": {"write": True, "types": {"movies": True, "shows": False}}})
    assert manualAPI._title_targets({}, [ROW], None, media_type="show") == []
    rows = manualAPI._title_targets({}, [ROW], None, media_type="movie")
    assert rows[0]["history_enabled"] is False and rows[0]["watchlist_enabled"] is True


@pytest.mark.parametrize(("anime", "listed"), [(False, False), (True, True), (None, True)])
def test_anime_only_providers_stay_unless_the_title_is_known_not_to_be_anime(monkeypatch, anime, listed) -> None:
    _rules(monkeypatch, anime=anime)
    assert bool(manualAPI._title_targets({}, [ANILIST], None, media_type="movie", tmdb_id=238)) is listed


def test_manual_watched_sends_picked_episodes_with_their_air_dates(calls) -> None:
    res = manualAPI.api_manual_watched(payload={
        "item": SHOW,
        "providers": [SIMKL],
        "actions": {"history": True},
        "date_mode": "release",
        "episodes": [{"season": 1, "episode": 2, "air_date": "1987-09-28"}],
        "episode_source": "SIMKL:default",
    })

    body = _body(res)
    assert res.status_code == 200 and body["ok"] is True
    assert body["episodes"] == 1
    provider, feature, items = calls[0]
    assert (provider, feature) == ("SIMKL", "history")
    assert items == [{
        "type": "episode",
        "title": "Star Trek: The Next Generation",
        "series_title": "Star Trek: The Next Generation",
        "show_ids": {"tmdb": 655, "tvdb": 71470},
        "ids": {},
        "season": 1,
        "episode": 2,
        "watched_at": "1987-09-28T12:00:00Z",
        "year": 1987,
    }]


def test_manual_watched_keeps_the_whole_show_without_episodes(calls) -> None:
    res = manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT], "actions": {"history": True}})

    assert _body(res)["episodes"] == 0
    assert calls[0][2][0]["type"] == "show"


def test_manual_collection_is_sent_only_where_it_is_supported(calls) -> None:
    res = manualAPI.api_manual_watched(payload={
        "item": SHOW,
        "providers": [SIMKL, TRAKT],
        "actions": {"history": False, "collection": True},
        "date_mode": "custom",
        "watched_on": "2024-05-06",
    })

    body = _body(res)
    assert res.status_code == 200 and body["ok"] is True
    assert [(provider, feature) for provider, feature, _items in calls] == [("TRAKT", "collection")]
    sent = calls[0][2][0]
    assert sent["type"] == "show" and sent["collected_at"] == "2024-05-06T12:00:00Z" and "watched_at" not in sent
    assert body["results"][0]["collection_skipped"] == "collection_not_supported"


def test_provider_episode_list_only_goes_to_that_provider(calls) -> None:
    res = manualAPI.api_manual_watched(payload={
        "item": SHOW,
        "providers": [SIMKL, TRAKT],
        "actions": {"history": True},
        "episodes": [{"season": 1, "episode": 2}],
        "episode_source": "SIMKL:default",
    })

    assert res.status_code == 400
    assert _body(res)["error"] == "episode_source_mismatch"
    assert calls == []


def test_tmdb_episode_list_may_go_to_every_provider(calls) -> None:
    res = manualAPI.api_manual_watched(payload={
        "item": SHOW,
        "providers": [SIMKL, TRAKT],
        "actions": {"history": True},
        "episodes": [{"season": 1, "episode": 1}],
        "episode_source": "tmdb",
    })

    assert _body(res)["ok"] is True
    assert [provider for provider, _feature, _items in calls] == ["SIMKL", "TRAKT"]


def test_invalid_episode_picks_are_refused(calls) -> None:
    res = manualAPI.api_manual_watched(payload={
        "item": SHOW,
        "providers": [SIMKL],
        "actions": {"history": True},
        "episodes": [{"season": "x", "episode": 1}],
    })

    assert res.status_code == 400
    assert _body(res)["error"] == "invalid_episodes"


def test_episode_list_route_uses_tmdb_or_an_allowed_provider(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "_tmdb_season_list", lambda tmdb: [manualAPI._season_row(1, "Season 1", None, 25)])
    monkeypatch.setattr(manualAPI, "_provider_episode_list", lambda _cfg, provider, instance, tmdb: [manualAPI._season_row(1, "", [{"episode": 1, "name": "", "air_date": ""}])])

    tmdb = _body(manualAPI.api_manual_episodes(request=None, tmdb=655, source="tmdb", season=None))
    simkl = _body(manualAPI.api_manual_episodes(request=None, tmdb=655, source="SIMKL:default", season=None))
    trakt = manualAPI.api_manual_episodes(request=None, tmdb=655, source="TRAKT:default", season=None)

    assert tmdb["seasons"][0]["episode_count"] == 25
    assert simkl["source"] == "SIMKL:default"
    assert simkl["seasons"][0]["episodes"][0]["episode"] == 1
    assert trakt.status_code == 400
    assert _body(trakt)["error"] == "episode_list_not_available"


THREE_EPISODES = [{"season": 1, "episode": n, "air_date": None} for n in (3, 1, 2)]


def test_a_date_range_spreads_the_picked_episodes_in_order(calls) -> None:
    body = _send_episodes(date_mode="range", watched_on="2024-03-01", watched_until="2024-03-05", episodes=THREE_EPISODES)

    assert body["ok"] is True
    items = calls[0][2]
    assert [(row["episode"], row["watched_at"]) for row in items] == [
        (1, "2024-03-01T12:00:00Z"),
        (2, "2024-03-03T12:00:00Z"),
        (3, "2024-03-05T12:00:00Z"),
    ]


def test_a_date_range_on_one_day_keeps_every_episode_on_that_day(calls) -> None:
    _send_episodes(date_mode="range", watched_on="2024-03-01", watched_until="2024-03-01")

    assert {row["watched_at"] for row in calls[0][2]} == {"2024-03-01T12:00:00Z"}


def test_a_date_range_never_lands_in_the_future(calls) -> None:
    _send_episodes(date_mode="range", watched_on="2024-03-01", watched_until="2999-01-01")

    assert calls[0][2][-1]["watched_at"] < "2999"


@pytest.mark.parametrize("extra", [
    {"watched_on": "2024-03-05", "watched_until": "2024-03-01"},
    {"watched_on": "2024-03-01"},
    {"watched_on": "2024-03-01", "watched_until": "2024-03-05", "episodes": []},
])
def test_a_bad_date_range_is_refused(calls, extra) -> None:
    body = _send_episodes(date_mode="range", **extra)

    assert body["error"] == "invalid_date_range"
    assert calls == []


def _rated_targets(monkeypatch) -> None:
    types = {"TRAKT": {"show": True, "season": True, "episode": True}, "SIMKL": {"show": True, "season": False, "episode": False}}
    monkeypatch.setattr(manualAPI, "_title_targets", lambda _cfg, rows, _request, **_kwargs: [{**row, "ratings_types": types[row["provider"]]} for row in rows])


def test_season_and_episode_ratings_go_only_where_that_type_is_taken(calls, monkeypatch) -> None:
    _rated_targets(monkeypatch)
    ratings = [{"season": 1, "episode": 2, "rating": 9}, {"season": 1, "rating": 7}]
    body = _body(manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT, SIMKL], "actions": {"rating": True}, "ratings": ratings}))
    sent = {provider: items for provider, feature, items in calls if feature == "ratings"}
    assert [(row["type"], row.get("episode"), row["rating"]) for row in sent["TRAKT"]] == [("episode", 2, 9), ("season", None, 7)]
    assert sent["TRAKT"][0]["show_ids"]["tmdb"] == 655 and "watched_at" not in sent["TRAKT"][0]
    assert "SIMKL" not in sent
    simkl = next(row for row in body["results"] if row["provider"] == "SIMKL")
    assert simkl["rating_skipped"] == "ratings_not_supported"
    assert simkl["rating_skipped_types"] == ["episode", "season"]


def test_bad_season_or_episode_ratings_are_refused(calls) -> None:
    for ratings in ([{"season": 1, "episode": 2, "rating": 11}], [{"season": -1, "rating": 8}], [{"season": 1, "rating": 8}, {"season": 1, "rating": 6}], "x"):
        response = manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT], "actions": {"rating": True}, "ratings": ratings})
        assert response.status_code == 400
        assert _body(response)["error"] == "invalid_ratings"
    assert calls == []


def test_a_watch_without_a_date_skips_accounts_that_need_one(calls, monkeypatch) -> None:
    def split(feature, ops, items, **kwargs):
        return (items, []) if kwargs["provider"] == "TRAKT" else ([], [(item, "unknown_watch_date_unsupported") for item in items])
    monkeypatch.setattr(manualAPI, "split_unknown_dates", split)
    body = _body(manualAPI.api_manual_watched(payload={"item": MOVIE, "providers": [TRAKT, SIMKL], "actions": {"history": True}, "date_mode": "none"}))
    trakt = [items for provider, feature, items in calls if provider == "TRAKT" and feature == "history"][0]
    assert trakt[0]["watched"] is True and trakt[0]["_cw_watched_state"] is True and "watched_at" not in trakt[0]
    assert next(row for row in body["results"] if row["provider"] == "SIMKL")["history_skipped"] == "undated_not_supported"


def test_a_show_without_picked_episodes_cannot_be_logged_without_a_date(calls) -> None:
    response = manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT], "actions": {"history": True}, "date_mode": "none"})
    assert response.status_code == 400
    assert _body(response)["error"] == "undated_needs_episodes"


def test_same_as_a_watch_keeps_the_exact_time_and_refuses_the_future(calls) -> None:
    assert _send_movie(date_mode="same", watched_at="2026-11-22T19:21:00Z")["ok"] is True
    assert calls[0][2][0]["watched_at"] == "2026-11-22T19:21:00Z"
    response = manualAPI.api_manual_watched(payload={"item": MOVIE, "providers": [TRAKT], "actions": {"history": True}, "date_mode": "same", "watched_at": "2999-01-01T00:00:00Z"})
    assert response.status_code == 400
    assert _body(response)["error"] == "invalid_watched_at"


def test_quick_add_targets_report_rating_types_sync_pairs_and_undated_support(monkeypatch) -> None:
    import api.editorAPI as editor

    caps = {"ratings": {"write": True, "types": {"shows": True, "seasons": False, "episodes": True}}, "history": {"write": True, "unknown_dates": {"write": True}}}
    _rules(monkeypatch, caps=caps)
    monkeypatch.setattr(editor, "_pair_instances", lambda cfg, feature: {("TRAKT", "default")} if feature == "history" else set())
    row = manualAPI._title_targets({}, [{**ROW, "ratings_enabled": True}], None, media_type="show")[0]
    assert row["ratings_types"] == {"show": True, "season": False, "episode": True}
    assert row["in_pair"] == {"history": True, "rating": False, "watchlist": False, "collection": False}
    assert row["undated_write"] is True


def test_trending_needs_a_tmdb_key_and_returns_search_shaped_rows(monkeypatch) -> None:
    from api import metaAPI

    monkeypatch.setattr(metaAPI, "load_config", lambda: {})
    assert json.loads(bytes(metaAPI.api_metadata_trending(typ="movie", limit=12).body)) == {"ok": False, "error": "TMDb key missing"}
    seen: list[str] = []

    def fetch(url, params, timeout=20.0):
        seen.append(url)
        return {"results": [{"id": 5, "name": "Ember Road", "first_air_date": "2026-03-01", "overview": "x", "poster_path": "/p.jpg"}, {"id": 6, "adult": True, "name": "Hidden"}, {"name": "No id"}]}

    monkeypatch.setattr(metaAPI, "load_config", lambda: {"tmdb": {"api_key": "k"}})
    monkeypatch.setattr(metaAPI, "_tmdb_get_json", fetch)
    body = json.loads(bytes(metaAPI.api_metadata_trending(typ="show", limit=12).body))
    assert seen == ["https://api.themoviedb.org/3/trending/tv/week"]
    assert body["results"] == [{"tmdb": 5, "type": "show", "title": "Ember Road", "year": 2026, "overview": "x", "poster_path": "/p.jpg"}]


def test_a_score_is_only_checked_where_that_rating_type_is_sent(calls, monkeypatch) -> None:
    _rated_targets(monkeypatch)
    monkeypatch.setattr(manualAPI, "rating_supported", lambda provider, value, cfg: provider == "TRAKT")
    body = _body(manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT, SIMKL], "actions": {"rating": True}, "ratings": [{"season": 1, "episode": 2, "rating": 7.5}]}))
    assert body["ok"] is True
    assert [provider for provider, feature, _items in calls if feature == "ratings"] == ["TRAKT"]


OWN_DATES = [
    {"season": 1, "episode": 1, "air_date": "2002-06-01"},
    {"season": 1, "episode": 2, "air_date": "2002-06-02", "date_mode": "custom", "watched_on": "2024-05-06"},
    {"season": 1, "episode": 3, "air_date": "2002-06-03", "date_mode": "release"},
    {"season": 1, "episode": 4, "air_date": "2002-06-04", "date_mode": "none"},
    {"season": 1, "episode": 5, "air_date": "2002-06-05"},
]


def test_episodes_keep_their_own_dates_and_the_rest_share_one(calls) -> None:
    dated = [dict(row) for row in OWN_DATES if row.get("date_mode") != "none"]
    _send_episodes(date_mode="custom", watched_on="2024-01-02", episodes=dated)
    assert [(row["episode"], row["watched_at"]) for row in calls[0][2]] == [
        (1, "2024-01-02T12:00:00Z"), (2, "2024-05-06T12:00:00Z"), (3, "2002-06-03T12:00:00Z"), (5, "2024-01-02T12:00:00Z"),
    ]


def test_a_date_range_covers_only_episodes_without_their_own_date(calls) -> None:
    _send_episodes(date_mode="range", watched_on="2024-03-01", watched_until="2024-03-05", episodes=[row for row in OWN_DATES if row.get("date_mode") != "none"])
    by_episode = {row["episode"]: row["watched_at"] for row in calls[0][2]}
    assert by_episode[1] == "2024-03-01T12:00:00Z" and by_episode[5] == "2024-03-05T12:00:00Z"
    assert by_episode[2] == "2024-05-06T12:00:00Z"


def test_one_episode_without_a_date_is_skipped_only_where_it_is_not_taken(calls, monkeypatch) -> None:
    def split(_feature, _ops, items, **kwargs):
        return (items, []) if kwargs["provider"] == "TRAKT" else ([], [(item, "unknown_watch_date_unsupported") for item in items])
    monkeypatch.setattr(manualAPI, "split_unknown_dates", split)
    body = _body(manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT, SIMKL], "actions": {"history": True}, "date_mode": "custom", "watched_on": "2024-01-02", "episodes": OWN_DATES}))
    rows = {provider: items for provider, feature, items in calls if feature == "history"}
    assert sorted(row["episode"] for row in rows["TRAKT"]) == [1, 2, 3, 4, 5]
    assert "watched_at" not in next(row for row in rows["TRAKT"] if row["episode"] == 4)
    assert [row["episode"] for row in rows["SIMKL"]] == [1, 2, 3, 5]
    simkl = next(row for row in body["results"] if row["provider"] == "SIMKL")
    assert simkl["ok"] is True and simkl["history_undated_skipped"] == [{"season": 1, "episode": 4}]


def test_a_rewatch_and_an_episode_without_a_date_are_sent_apart(calls, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "split_unknown_dates", lambda _feature, _ops, items, **_kwargs: (items, []))
    monkeypatch.setattr(manualAPI, "history_rewatch_supported", lambda *_args, **_kwargs: True)
    rewatch = [{"target": "TRAKT:default", "episodes": [{"season": 1, "episode": 2}]}]
    body = _send_episodes(date_mode="custom", watched_on="2024-01-02", episodes=OWN_DATES, rewatch=rewatch)
    assert [[row["episode"] for row in items] for _provider, _feature, items in calls] == [[1, 2, 3, 5], [4]]
    assert [kwargs["rewatch"] for _args, kwargs in remembered] == [True, False]
    assert body["results"][0]["history"] == {"ok": True, "count": 5}


def test_the_shared_date_is_not_needed_when_every_episode_has_its_own(calls) -> None:
    body = _send_episodes(date_mode="custom", watched_on=None, episodes=OWN_DATES[1:3])
    assert body["ok"] is True
    assert [row["watched_at"] for row in calls[0][2]] == ["2024-05-06T12:00:00Z", "2002-06-03T12:00:00Z"]


@pytest.mark.parametrize("extra", [
    {"date_mode": "custom"}, {"date_mode": "custom", "watched_on": "soon"}, {"date_mode": "release"}, {"date_mode": "range"},
])
def test_bad_episode_dates_are_refused(calls, extra) -> None:
    response = manualAPI.api_manual_watched(payload={"item": SHOW, "providers": [TRAKT], "actions": {"history": True}, "episodes": [{"season": 1, "episode": 1, **extra}]})
    assert response.status_code == 400
    assert _body(response)["error"] == "invalid_episode_dates"
    assert calls == []


def _watched_request(**extra: Any) -> Any:
    payload = {"item": MOVIE, "providers": [TRAKT], "actions": {"history": True}, "request_id": "r1", "boot_id": manualAPI._BOOT_ID, **extra}
    return manualAPI.api_manual_watched(payload=payload)


@pytest.fixture()
def requests_log(monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "_REQUESTS", manualAPI.OrderedDict())


def test_a_retry_for_a_failed_rating_does_not_send_the_watch_again(calls, requests_log, monkeypatch) -> None:
    class HalfOps(_Ops):
        def add(self, _cfg: Any, items: list[dict[str, Any]], feature: str = "") -> dict[str, Any]:
            super().add(_cfg, items, feature=feature)
            return {"ok": feature != "ratings"}

    monkeypatch.setattr(manualAPI, "_manual_history_targets", lambda *args, **kwargs: [{**row, "ratings_enabled": True, "history_enabled": True} for row in _targets(*args, **kwargs)])
    monkeypatch.setattr(manualAPI, "rating_supported", lambda *_args: True)
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: HalfOps(calls, provider))
    both = {"actions": {"history": True, "rating": True}, "rating": 8}
    assert _body(_watched_request(**both))["results"][0]["outcome"] == {"history": "saved", "rating": "failed"}
    again = _body(_watched_request(**both, request_id="r2", providers=[{**TRAKT, "actions": ["rating"]}]))["results"][0]
    assert again["outcome"] == {"rating": "failed"}
    assert [feature for _provider, feature, _items in calls] == ["history", "ratings", "ratings"]


def test_a_watch_that_failed_halfway_is_reported_as_unsure(calls, requests_log, monkeypatch) -> None:
    class Broken(_Ops):
        def add(self, _cfg: Any, items: list[dict[str, Any]], feature: str = "") -> dict[str, Any]:
            raise TimeoutError

    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: Broken(calls, provider))
    assert _body(_watched_request())["results"][0]["outcome"] == {"history": "unsure"}


def test_accounts_that_were_never_contacted_may_be_retried(calls, requests_log, monkeypatch) -> None:
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda _provider: None)
    assert _body(_watched_request())["results"][0]["outcome"] == {"history": "failed"}


def test_the_same_request_is_answered_again_without_sending_twice(calls, requests_log) -> None:
    first = _body(_watched_request())
    assert _body(_watched_request(retry=True, retry_age=5)) == first
    assert len(calls) == 1


def test_a_request_still_running_is_not_started_twice(calls, requests_log, monkeypatch) -> None:
    import threading

    release, started = threading.Event(), threading.Event()

    class Slow(_Ops):
        def add(self, _cfg: Any, items: list[dict[str, Any]], feature: str = "") -> dict[str, Any]:
            started.set()
            release.wait(5)
            return super().add(_cfg, items, feature=feature)

    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: Slow(calls, provider))
    monkeypatch.setattr(manualAPI, "_REQUEST_WAIT", 0.05)
    worker = threading.Thread(target=_watched_request)
    worker.start()
    assert started.wait(5)
    waiting = _watched_request(retry=True, retry_age=1)
    assert waiting.status_code == 409 and _body(waiting)["error"] == "still_saving"
    release.set()
    worker.join(5)
    assert _body(_watched_request(retry=True, retry_age=2))["ok"] is True
    assert len(calls) == 1


@pytest.mark.parametrize("extra", [{"boot_id": "before-a-restart", "retry_age": 5}, {"retry_age": 4000}, {}])
def test_an_unknown_retry_is_never_sent(calls, requests_log, extra) -> None:
    response = _watched_request(retry=True, **extra)
    assert response.status_code == 409 and _body(response)["error"] == "not_verified"
    assert calls == []


def test_a_retry_that_never_reached_the_server_is_sent(calls, requests_log) -> None:
    assert _body(_watched_request(retry=True, retry_age=5))["ok"] is True
    assert len(calls) == 1


def test_a_crash_while_saving_is_not_sent_again(calls, requests_log, monkeypatch) -> None:
    def crash(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError

    monkeypatch.setattr(manualAPI, "_merge_send_results", crash)
    with pytest.raises(RuntimeError):
        _watched_request()
    assert _body(_watched_request(retry=True, retry_age=5))["error"] == "not_verified"
    assert len(calls) == 1


def test_one_request_id_cannot_be_reused_for_something_else(calls, requests_log) -> None:
    _watched_request()
    assert _body(_watched_request(date_mode="custom", watched_on="2024-01-02"))["error"] == "request_changed"
    assert len(calls) == 1


class _Session:
    def __init__(self, answers: list[Any]) -> None:
        self.answers = answers
        self.sent = 0

    def request(self, _method: str, _url: str, **_kwargs: Any) -> Any:
        self.sent += 1
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        response = requests.Response()
        response.status_code = answer
        return response


@pytest.mark.parametrize("answer", [requests.Timeout("late"), requests.ConnectionError("gone"), 500, 502, 503])
def test_a_watch_sent_by_hand_is_not_repeated_after_an_unclear_answer(monkeypatch, answer) -> None:
    monkeypatch.setattr(_mod_common, "_sleep_cancellable", lambda _seconds: None)
    session: Any = _Session([answer, 201])
    with _mod_common.single_write():
        try:
            response = _mod_common.request_with_retries(session, "POST", "https://example.test/sync/history")
            assert response.status_code == answer
        except requests.RequestException:
            assert isinstance(answer, Exception)
    assert session.sent == 1


@pytest.mark.parametrize("method,answer,active", [("POST", 429, True), ("GET", 500, True), ("POST", 500, False), ("POST", requests.Timeout("late"), False)])
def test_refused_calls_reads_and_syncs_still_retry(monkeypatch, method, answer, active) -> None:
    monkeypatch.setattr(_mod_common, "_sleep_cancellable", lambda _seconds: None)
    session: Any = _Session([answer, 200])
    with _mod_common.single_write(active):
        assert _mod_common.request_with_retries(session, method, "https://example.test").status_code == 200
    assert session.sent == 2


@pytest.mark.parametrize("feature,single", [("history", True), ("watchlist", False)])
def test_only_watches_are_sent_in_a_single_attempt(calls, monkeypatch, feature, single) -> None:
    seen: list[bool] = []

    class Watching(_Ops):
        def add(self, _cfg: Any, items: list[dict[str, Any]], feature: str = "") -> dict[str, Any]:
            seen.append(_mod_common._SINGLE_WRITE.get())
            return super().add(_cfg, items, feature=feature)

    monkeypatch.setattr(manualAPI, "_manual_history_targets", lambda *args, **kwargs: [{**row, "watchlist_enabled": True} for row in _targets(*args, **kwargs)])
    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: Watching(calls, provider))
    manualAPI.api_manual_watched(payload={"item": MOVIE, "providers": [TRAKT], "actions": {"history": feature == "history", "watchlist": feature == "watchlist"}})
    assert seen == [single]
    assert _mod_common._SINGLE_WRITE.get() is False


@pytest.mark.parametrize("actions,expected", [({"history": True}, "unsure"), ({"history": False, "watchlist": True}, "failed")])
def test_items_a_provider_did_not_take_are_not_called_saved(calls, requests_log, monkeypatch, actions, expected) -> None:
    class Unresolved(_Ops):
        def add(self, _cfg: Any, items: list[dict[str, Any]], feature: str = "") -> dict[str, Any]:
            super().add(_cfg, items, feature=feature)
            return {"ok": True, "count": 0, "unresolved": [{"item": items[0], "hint": "http:500"}]}

    monkeypatch.setattr(manualAPI, "load_sync_ops", lambda provider: Unresolved(calls, provider))
    body = _body(_watched_request(actions=actions))
    assert body["ok"] is False
    assert list(body["results"][0]["outcome"].values()) == [expected]


@pytest.mark.parametrize("single,expected", [(True, 1), (False, 3)])
def test_the_sync_engine_does_not_repeat_a_watch_sent_by_hand(monkeypatch, single, expected) -> None:
    monkeypatch.setattr("time.sleep", lambda _seconds: None)
    sent: list[int] = []

    def lost() -> None:
        sent.append(1)
        raise TimeoutError

    with _mod_common.single_write(single), pytest.raises(TimeoutError):
        _applier._retry(lost)
    assert len(sent) == expected


class _Plex:
    machineIdentifier = "machine"
    _token = "token"
    _baseurl = "http://plex.test"

    def __init__(self, answer: Any) -> None:
        self.answer = answer
        self.sent = 0
        self._session = self
        self.headers: dict[str, str] = {}

    def get(self, _url: str, **_kwargs: Any) -> Any:
        self.sent += 1
        if isinstance(self.answer, Exception):
            raise self.answer
        response = requests.Response()
        response.status_code = self.answer
        return response

    def fetchItem(self, _key: int) -> Any:
        return self

    def markWatched(self) -> None:
        self.sent += 1


@pytest.mark.parametrize("answer,single,expected", [
    (requests.Timeout("late"), True, 1), (503, True, 1), (408, True, 1), (404, True, 3), (requests.Timeout("late"), False, 3), (503, False, 3),
])
def test_plex_scrobbles_once_after_an_unclear_answer(monkeypatch, answer, single, expected) -> None:
    monkeypatch.setattr(plex_history, "_as_base_url", lambda _srv: "http://plex.test")
    monkeypatch.setattr(plex_history, "active_pms_token", lambda _srv: "token")
    server = _Plex(answer)
    write = plex_history._scrobble_once if single else plex_history._scrobble_with_date
    write(server, "42", 1700000000)
    assert server.sent == expected


@pytest.mark.parametrize("status,single,expected", [(500, True, 1), (408, True, 1), (400, True, 2), (500, False, 2)])
def test_emby_marks_played_once_after_an_unclear_answer(monkeypatch, status, single, expected) -> None:
    sent: list[str] = []

    class Http:
        def post(self, path: str, **_kwargs: Any) -> Any:
            sent.append(path)
            response = requests.Response()
            response.status_code = status
            return response

    with _mod_common.single_write(single):
        assert emby_history._mark_played(Http(), "user", "42", date_played_iso="2024-01-02T12:00:00Z") is False
    assert len([path for path in sent if "PlayedItems" in path]) == expected


@pytest.mark.parametrize("error,single,expected", [
    ("idempotency_indeterminate", True, 1), ("idempotency_conflict", True, 3), ("idempotency_indeterminate", False, 3),
])
def test_punchplay_does_not_resend_when_it_cannot_tell(monkeypatch, error, single, expected) -> None:
    keys: list[str] = []

    def answer(_adapter: Any, _method: str, _url: str, **kwargs: Any) -> Any:
        keys.append(kwargs["headers"]["Idempotency-Key"])
        response = requests.Response()
        response.status_code = 409
        response._content = json.dumps({"error": {"code": error}, "code": error}).encode()
        return response

    monkeypatch.setattr(punchplay_common, "punchplay_request", answer)
    monkeypatch.setattr(punchplay_common, "error_of", lambda _resp: error)
    with _mod_common.single_write(single):
        punchplay_common.bulk_write(object(), "history", [{"key": "a", "payload": {"tmdb_id": 1}}], lambda row: row["key"], feature="history")
    assert len(keys) == expected


@pytest.mark.parametrize("status,single,sent", [(503, True, 1), (500, True, 1), (429, True, 5), (503, False, 5), (500, False, 3)])
def test_mdblist_does_not_resend_after_an_unclear_answer(monkeypatch, tmp_path, status, single, sent) -> None:
    calls: list[str] = []

    def answer(_adapter: Any, _method: str, url: str, **_kwargs: Any) -> Any:
        calls.append(url)
        return SimpleNamespace(status_code=status, text="{}", json=dict)

    monkeypatch.setattr(mdblist_common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(mdblist_history, "mdblist_request", answer)
    monkeypatch.setattr(mdblist_history.time, "sleep", lambda _seconds: None)
    rows = [{"type": "show", "title": f"Show {number}", "ids": {"tmdb": number}, "watched_at": "2024-01-02T12:00:00Z"} for number in (1, 2)]
    adapter: Any = SimpleNamespace(
        config={"mdblist": {"api_key": "key", "history_write_delay_ms": 0}}, instance_id="default",
        cfg=SimpleNamespace(timeout=1, max_retries=0), client=SimpleNamespace(session=object()),
    )
    with _mod_common.single_write(single):
        mdblist_history.add(adapter, rows)
    assert len(calls) == sent


def test_mark_watched_is_sent_in_a_single_attempt_and_the_cleanup_is_not(monkeypatch) -> None:
    from services.playback_progress import service as playback
    from services.playback_progress.models import PlaybackActionResult

    seen: list[tuple[str, bool]] = []

    class Adapter:
        def mark_watched(self, *_args: Any, **_kwargs: Any) -> PlaybackActionResult:
            seen.append(("watch", _mod_common.single_write_active()))
            return PlaybackActionResult(True, "trakt", "default", "mark_watched")

    def cleanup(*_args: Any) -> PlaybackActionResult:
        seen.append(("cleanup", _mod_common.single_write_active()))
        return PlaybackActionResult(True, "trakt", "default", "remove_progress")

    monkeypatch.setattr(playback, "load_config", dict)
    target = playback.PlaybackProgressService()
    monkeypatch.setattr(target, "_adapter_for_action", lambda *_args: (Adapter(), {}, "default"))
    monkeypatch.setattr(target, "_cleanup_after_mark", cleanup)
    assert target.mark_watched({"provider": "trakt", "record": {"remote_id": "1"}})["ok"] is True
    assert seen == [("watch", True), ("cleanup", False)]
