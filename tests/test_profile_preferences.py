# /tests/test_profile_preferences.py
# CrossWatch - Profile display preferences and calendar boundaries
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from copy import deepcopy
from datetime import datetime

import pytest

from api import profileAPI
from cw_platform.profile_preferences import clean_timezone, clean_user_preferences
from services import profile_history
from services.playback_progress import service as playback
from tests.test_app_auth_api import _auth_cfg, _roundtrip_app_auth_root, _roundtrip_app_auth_user
from tests.test_profile_history import _synced_index


def test_theme_preference_is_saved_per_account_and_seeded_on_the_page():
    import ui_frontend

    assert "theme" not in clean_user_preferences(None)
    assert clean_user_preferences({"theme": "flat-light"})["theme"] == "flat-light"
    assert "theme" not in clean_user_preferences({"theme": "neon"})
    html = ui_frontend._seed_media_card_style('<html lang="en">', {"preferences": {"theme": "original"}})
    assert 'data-cw-user-theme="original"' in html
    assert "data-cw-user-theme" not in ui_frontend._seed_media_card_style('<html lang="en">', {"preferences": {}})


def test_preferences_default_and_invalid_values():
    defaults = clean_user_preferences(None)
    assert defaults["timezone"] == defaults["time_format"] == defaults["date_format"] == "auto"
    assert clean_user_preferences({"timezone": "../invalid", "time_format": "invalid", "date_format": "dd-mm"}) == defaults
    assert [clean_user_preferences({"date_format": value})["date_format"] for value in ("dmy", "mdy", "ymd")] == ["dmy", "mdy", "ymd"]
    assert clean_user_preferences({"timezone": "Asia/Kathmandu", "time_format": "12h"})["timezone"] == "Asia/Kathmandu"
    assert [clean_user_preferences({"week_start": value})["week_start"] for value in (None, "monday", "sunday", "Saturday", 1)] == ["auto", "monday", "sunday", "auto", "auto"]


def test_widget_display_preferences_default_to_the_app_setting_and_drop_bad_values():
    defaults = clean_user_preferences(None)
    assert defaults["history_display"] == defaults["ratings_display"] == defaults["scrobble_display"] == "auto"
    prefs = clean_user_preferences({"history_display": "COUNT:4", "ratings_display": "hours:72", "scrobble_display": "count:9"})
    assert (prefs["history_display"], prefs["ratings_display"], prefs["scrobble_display"]) == ("count:4", "hours:72", "auto")


def test_widget_display_preference_saves_through_the_profile_api(monkeypatch):
    from tests.test_app_auth_api import _request, _json_body

    raw = {"username": "Alice", "preferences": clean_user_preferences({"date_format": "dmy"})}
    cfg = {"app_auth": {"users": {"alice": raw}}}
    monkeypatch.setattr(profileAPI, "_profile_write", lambda request, mutate: (cfg, mutate(cfg, cfg["app_auth"], "alice", raw, {"username": "Alice"}, "")))
    monkeypatch.setattr(profileAPI, "_audit", lambda *args, **kwargs: None)
    response = profileAPI.api_profile_update(_request("/api/profile"), {"preferences": {"history_display": "count:5", "scrobble_display": "bad"}})
    prefs = _json_body(response)["user"]["preferences"]
    assert (prefs["history_display"], prefs["ratings_display"], prefs["scrobble_display"], prefs["date_format"]) == ("count:5", "auto", "auto", "dmy")


def test_widget_display_defaults_are_three_and_bad_values_fall_back():
    from cw_platform import config_base

    defaults = config_base.DEFAULT_CFG["ui"]
    assert defaults["recent_history_display"] == defaults["latest_ratings_display"] == defaults["recent_activity_display"] == "count:3"
    cfg = {"ui": {"recent_history_display": "count:9", "latest_ratings_display": "hours:48"}}
    config_base._normalize_ui(cfg)
    assert (cfg["ui"]["recent_history_display"], cfg["ui"]["latest_ratings_display"]) == ("count:5", "hours:48")
    assert "recent_history_limit" not in cfg["ui"] and "latest_ratings_limit" not in cfg["ui"]


@pytest.mark.parametrize("name", ["utc", "europe/amsterdam", "Europe/AMSTERDAM", "../UTC"])
def test_timezone_names_are_case_sensitive_on_every_platform(name):
    assert clean_timezone(name) == "auto"
    assert clean_timezone("UTC") == "UTC"
    assert clean_timezone("Europe/Amsterdam") == "Europe/Amsterdam"


@pytest.mark.parametrize("value,expected", [(0, False), (None, False), (False, False), ("", False), (1, True), (True, True), ("false", True)])
def test_toggle_api_preserves_boolean_conversion(monkeypatch, value, expected):
    from tests.test_app_auth_api import _request, _json_body

    raw = {"username": "Alice", "preferences": clean_user_preferences({"timezone": "UTC", "time_format": "24h"})}
    cfg = {"app_auth": {"users": {"alice": raw}}}
    def write(request, mutate):
        return cfg, mutate(cfg, cfg["app_auth"], "alice", raw, {"username": "Alice"}, "")
    monkeypatch.setattr(profileAPI, "_profile_write", write)
    monkeypatch.setattr(profileAPI, "_audit", lambda *args, **kwargs: None)
    response = profileAPI.api_profile_update(_request("/api/profile"), {"preferences": {"playing_card": value, "quick_add": value}})
    prefs = _json_body(response)["user"]["preferences"]
    assert prefs["playing_card"] is expected
    assert prefs["quick_add"] is expected
    assert prefs["timezone"] == "UTC"
    assert prefs["time_format"] == "24h"


def test_utc_history_reuses_cached_months(monkeypatch):
    index = _synced_index()
    expected = profile_history.build_history_payload(index, resolve_art=False)
    def unexpected_conversion(*args):
        pytest.fail("UTC month keys should come from the cached index")
    monkeypatch.setattr(profile_history, "month_key", unexpected_conversion)
    assert profile_history.build_history_payload(index, display_tz="UTC", resolve_art=False) == expected


def test_preferences_survive_config_roundtrip(monkeypatch, tmp_path):
    prefs = {"playing_card": False, "quick_add": False, "timezone": "Europe/Amsterdam", "time_format": "24h", "date_format": "dmy", "week_start": "monday", "language": "nl", "history_display": "count:5", "ratings_display": "hours:48", "scrobble_display": "auto", "layout": {"desktop": {"hub_overview": {"hidden": ["ratings"]}, "hub_tabs": {}}, "phone": {"phone_nav": {"shortcuts": ["history", "", ""], "labels": "both"}}}}
    admin = _roundtrip_app_auth_root(monkeypatch, tmp_path, {"preferences": prefs})
    assert admin["preferences"] == prefs
    managed_path = tmp_path / "managed"
    managed_path.mkdir()
    managed = _roundtrip_app_auth_user(monkeypatch, managed_path, {"username": "Alice", "password": _auth_cfg()["app_auth"]["password"], "preferences": prefs})
    assert managed["preferences"] == prefs


def test_partial_preference_update_preserves_other_settings_and_users(monkeypatch, tmp_path):
    from tests.test_app_auth_api import _request, _json_body
    from cw_platform import config_base

    cfg = _auth_cfg()
    password = cfg["app_auth"]["password"]
    raw = {"username": "Alice", "password": password, "preferences": clean_user_preferences({"quick_add": False, "time_format": "12h", "date_format": "ymd"})}
    other = {"username": "Bob", "password": password, "preferences": clean_user_preferences(None)}
    cfg["app_auth"]["users"] = {"alice": raw, "bob": other}
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "_get_cipher", lambda **kwargs: None)
    config_base.save_config(cfg)
    before = deepcopy(config_base.load_config()["app_auth"]["users"]["bob"])
    monkeypatch.setattr(profileAPI, "current_user", lambda *args: {"id": "alice", "username": "Alice"})
    monkeypatch.setattr(profileAPI, "_audit", lambda *args, **kwargs: None)
    result = profileAPI.api_profile_update(_request("/api/profile"), {"preferences": {"timezone": "Europe/Amsterdam"}})
    prefs = _json_body(result)["user"]["preferences"]
    assert prefs == {"playing_card": True, "quick_add": False, "timezone": "Europe/Amsterdam", "time_format": "12h", "date_format": "ymd", "week_start": "auto", "language": "en", "history_display": "auto", "ratings_display": "auto", "scrobble_display": "auto"}
    saved = config_base.load_config()["app_auth"]["users"]
    assert saved["alice"]["preferences"] == prefs
    assert saved["bob"] == before


@pytest.mark.parametrize("source", ["synced", "scrobble", "ratings", "watchlist"])
def test_history_month_counts_and_navigation_follow_timezone_without_mutating_cache(source):
    index = _synced_index()
    index["source"] = source
    stamps = ["2026-01-01T12:00:00+00:00", "2026-01-01T00:30:00+00:00", "2025-12-01T12:00:00+00:00"]
    for row, stamp in zip(index["rows"], stamps):
        row["sort_epoch"] = int(datetime.fromisoformat(stamp).timestamp())
        row["_month"] = stamp[:7]
    original = deepcopy(index)
    local = profile_history.build_history_payload(index, display_tz="America/Los_Angeles", month="2025-12", page_size=1, resolve_art=False)
    assert local["months"] == [{"month": "2026-01", "count": 1}, {"month": "2025-12", "count": 2}]
    assert local["page"] == 2
    assert local["items"][0]["sort_epoch"] == index["rows"][1]["sort_epoch"]
    utc = profile_history.build_history_payload(index, resolve_art=False)
    assert utc["months"] == [{"month": "2026-01", "count": 2}, {"month": "2025-12", "count": 1}]
    assert {key: value for key, value in index.items() if not key.startswith("_")} == original


def test_collection_month_counts_and_navigation_follow_timezone(monkeypatch):
    monkeypatch.setattr(profileAPI.hub_accounts, "set_up", lambda _cfg: {("PLEX", "default")})
    items = {f"tmdb:{i}": {"ids": {"tmdb": str(i)}, "type": "movie", "title": str(i), "collected_at": stamp} for i, stamp in enumerate(["2026-01-01T12:00:00Z", "2026-01-01T00:30:00Z"], 1)}
    state = {"providers": {"PLEX": {"collection": {"baseline": {"items": items}}}}}
    local = profileAPI.build_profile_collection_payload(state, {}, display_tz="America/Los_Angeles", month="2025-12", page_size=1)
    assert local["months"] == [{"month": "2026-01", "count": 1}, {"month": "2025-12", "count": 1}]
    assert local["page"] == 2
    assert local["items"][0]["last_collected_at"] == "2026-01-01T00:30:00Z"


def test_progress_month_counts_and_navigation_follow_timezone(monkeypatch):
    rows = [{"updated_at": stamp, "ids": {}, "media_type": "movie"} for stamp in ["2026-01-01T12:00:00Z", "2026-01-01T00:30:00Z"]]
    service = playback.PlaybackProgressService()
    monkeypatch.setattr(playback, "load_config", lambda: {})
    monkeypatch.setattr(playback, "_overlay_live_streams", lambda items, **kwargs: None)
    monkeypatch.setattr(service, "_apply_filters", lambda *args, **kwargs: deepcopy(rows))
    local = service.items(provider="plex", display_tz="America/Los_Angeles", month="2025-12", page_size=1)
    assert local["months"] == [{"month": "2026-01", "count": 1}, {"month": "2025-12", "count": 1}]
    assert local["page"] == 2
    assert local["items"][0]["updated_at"] == "2026-01-01T00:30:00Z"


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize("style", ["compact", "full"])
def test_media_card_preference_persists_and_seeds_pages(monkeypatch, tmp_path, admin, style):
    from tests.test_app_auth_api import _request, _json_body
    from cw_platform import config_base
    from ui_frontend import _seed_media_card_style

    cfg = _auth_cfg()
    cfg["ui"] = {"media_card": "full"}
    cfg["app_auth"]["users"] = {"alice": {"username": "Alice", "password": cfg["app_auth"]["password"]}}
    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    monkeypatch.setattr(config_base, "_get_cipher", lambda **kwargs: None)
    config_base.save_config(cfg)
    monkeypatch.setattr(profileAPI, "current_user", lambda *args: {"id": "alice", "username": "Alice", "is_admin": admin})
    monkeypatch.setattr(profileAPI, "_audit", lambda *args, **kwargs: None)
    result = profileAPI.api_profile_update(_request("/api/profile"), {"preferences": {"media_card": style}})
    user = _json_body(result)["user"]
    assert user["preferences"]["media_card"] == style
    saved = config_base.load_config()
    assert saved["ui"]["media_card"] == (style if admin else "full")
    assert f'data-cw-media-card="{style}"' in _seed_media_card_style('<html lang="en">', user)
    response = profileAPI.api_profile_get(_request("/api/profile"))
    assert _json_body(response)["user"]["preferences"]["media_card"] == style


def test_pages_carry_the_user_clock_and_timezone():
    from ui_frontend import _seed_media_card_style

    html = _seed_media_card_style('<html lang="en">', {"preferences": {"timezone": "Europe/Amsterdam", "time_format": "24h", "date_format": "dmy", "week_start": "monday"}})
    assert 'data-cw-timezone="Europe/Amsterdam" data-cw-time-format="24h" data-cw-date-format="dmy" data-cw-week-start="monday"' in html
    html = _seed_media_card_style('<html lang="en">', {"preferences": {"timezone": "Nowhere/<x>", "time_format": "25h", "date_format": "<b>", "week_start": "<b>"}})
    assert 'data-cw-timezone="auto" data-cw-time-format="auto" data-cw-date-format="auto" data-cw-week-start="auto"' in html
    assert "data-cw-time-format" not in _seed_media_card_style('<html lang="en">', None)


@pytest.mark.parametrize("value", [None, "invalid", [], {}])
def test_invalid_media_card_preference_is_ignored(value):
    assert "media_card" not in clean_user_preferences({"media_card": value})


def test_layout_saves_through_the_profile_api_and_keeps_other_preferences(monkeypatch):
    from tests.test_app_auth_api import _request, _json_body

    raw = {"username": "Alice", "preferences": {**clean_user_preferences({"date_format": "dmy", "quick_add": False}), "hub_hidden": ["compare"]}}
    cfg = {"app_auth": {"users": {"alice": raw}}}
    monkeypatch.setattr(profileAPI, "_profile_write", lambda request, mutate: (cfg, mutate(cfg, cfg["app_auth"], "alice", raw, {"username": "Alice"}, "")))
    monkeypatch.setattr(profileAPI, "_audit", lambda *args, **kwargs: None)
    body = _json_body(profileAPI.api_profile_update(_request("/api/profile"), {"preferences": {"layout": {"desktop": {"hub_overview": {"hidden": ["ratings", "<x>"]}}}}}))
    prefs = body["user"]["preferences"]
    assert (prefs["date_format"], prefs["quick_add"]) == ("dmy", False)
    assert "hub_hidden" not in prefs
    assert body["layout"]["desktop"]["hub_overview"]["hidden"] == ["ratings"]
    assert body["layout"]["desktop"]["hub_tabs"]["hidden"] == body["layout"]["phone"]["hub_tabs"]["hidden"] == ["compare"]
    body = _json_body(profileAPI.api_profile_update(_request("/api/profile"), {"preferences": {"timezone": "UTC"}}))
    assert body["user"]["preferences"]["layout"] == prefs["layout"]


def test_pages_are_written_with_the_saved_layout():
    import ui_frontend

    layout = {"desktop": {"hub_tabs": {"hidden": ["ratings"]}, "hub_overview": {"hidden": ["airing"]}}, "phone": {"phone_nav": {"labels": "both"}}}
    html = ui_frontend.get_hub_html({"is_admin": True, "username": "a", "preferences": {"layout": layout}})
    assert 'data-cw-labels="both"' in html
    assert 'data-profile-tab="ratings" data-lay="ratings" data-off="desktop"' in html
    assert 'data-profile-tab="history" data-lay="history" data-off=""' in html
    assert 'data-lay="airing" data-off="desktop" data-w="full"' in html
    assert "data-hub-customize" in html and "profile-hubtabs-dialog" not in html
    profile = ui_frontend.get_profile_html({"is_admin": True, "username": "a", "preferences": {"layout": layout}})
    assert 'id="settings-customize"' in profile and "/assets/js/customize.js" in profile
    assert "/assets/js/customize.js" not in html
