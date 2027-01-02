# /tests/test_ui_layout.py
# CrossWatch - Saved page layouts for the Hub, the Sync page and phone navigation
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import pytest

from cw_platform import ui_layout
from cw_platform.profile_preferences import clean_user_preferences
from cw_platform.ui_layout import SURFACES, PRESETS, Block, available_blocks, clean_layout, merge_layout, resolved_layout, surface_keys


@pytest.mark.parametrize("value", [None, "x", [], 3, {"tablet": {"hub_tabs": {}}}, {"phone": []}, {"phone": {"other": {}}}, {"desktop": {"phone_nav": {"labels": "both"}}}])
def test_unknown_layouts_are_dropped(value):
    assert clean_layout(value) == {}


def test_only_known_keys_and_real_changes_are_stored():
    keys = surface_keys("hub_overview")
    assert clean_layout({"desktop": {"hub_overview": {"order": keys, "hidden": ["<x>", "Ratings", "ratings", None]}}}) == {"desktop": {"hub_overview": {"hidden": ["ratings"]}}}
    assert clean_layout({"phone": {"phone_nav": {"shortcuts": ["evil", "calendar", "calendar"], "labels": "huge"}}}) == {"phone": {"phone_nav": {"shortcuts": ["calendar", "", ""]}}}


def test_a_chosen_default_is_remembered_as_chosen():
    saved = clean_layout({"phone": {"phone_nav": {"shortcuts": [], "labels": "default"}}})
    assert saved == {"phone": {"phone_nav": {}}}
    assert resolved_layout(saved)["set"] == ["phone.phone_nav"]
    assert clean_user_preferences({"layout": saved})["layout"] == saved


def test_one_change_keeps_everything_else():
    saved = merge_layout({}, {"desktop": {"hub_overview": {"hidden": ["ratings"]}}})
    moved = ["scrobble", *[key for key in surface_keys("hub_overview") if key != "scrobble"]]
    saved = merge_layout(saved, {"desktop": {"hub_overview": {"order": moved}}})
    saved = merge_layout(saved, {"phone": {"phone_nav": {"shortcuts": ["history"]}}})
    saved = merge_layout(saved, {"phone": {"phone_nav": {"labels": "both"}}})
    assert saved == {"desktop": {"hub_overview": {"order": moved, "hidden": ["ratings"], "seen": ["discover"]}}, "phone": {"phone_nav": {"shortcuts": ["history", "", ""], "labels": "both"}}}
    saved = merge_layout(saved, {"desktop": {"hub_overview": {"order": surface_keys("hub_overview")}}})
    assert saved["desktop"]["hub_overview"] == {"hidden": ["ratings"], "seen": ["discover"]}
    assert merge_layout(saved, "broken") == saved


def test_a_new_block_lands_after_its_neighbour(monkeypatch):
    order = ["ratings", *[key for key in surface_keys("hub_overview") if key != "ratings"]]
    blocks = list(SURFACES["hub_overview"])
    blocks.insert(3, Block("pinned", "x", "push_pin"))
    monkeypatch.setitem(ui_layout.SURFACES, "hub_overview", tuple(blocks))
    resolved = resolved_layout({"desktop": {"hub_overview": {"order": order}}})["desktop"]["hub_overview"]["order"]
    assert resolved.index("pinned") == resolved.index("airing") + 1
    assert resolved[0] == "ratings"


def test_ready_made_layouts_only_use_existing_blocks():
    assert all(set(keys) <= set(surface_keys("hub_overview")) for keys in PRESETS.values())


def test_blocks_follow_permissions_and_app_switches():
    keys = [block.key for block in available_blocks("hub_overview", {"watchlist": True}, {"show_latest_ratings_widget": False})]
    assert keys == ["upnext", "airing", "watchlist", "activity", "history", "scrobble"]


def test_discover_needs_its_permission():
    assert "discover" in [block.key for block in available_blocks("hub_tabs", {"discover": True}, {})]
    assert "discover" in [block.key for block in available_blocks("hub_overview", {"discover": True}, {})]
    assert [block.key for block in available_blocks("hub_discover", {"discover": True}, {})] == ["spotlight", "new", "linked", "trending", "popular", "soon"]
    assert available_blocks("hub_discover", {}, {}) == []


@pytest.mark.parametrize("saved", [{"hidden": ["ratings"]}, {"order": ["ratings", "continue"]}])
def test_the_discover_row_stays_off_in_a_layout_someone_made_before(saved):
    layout = clean_layout({"desktop": {"hub_overview": saved}})
    resolved = resolved_layout(layout)
    assert "discover" in resolved["desktop"]["hub_overview"]["hidden"]
    assert resolved["phone"]["hub_overview"]["hidden"] == []
    assert "discover" not in resolved["desktop"]["hub_tabs"]["hidden"]
    hidden = [key for key in resolved["desktop"]["hub_overview"]["hidden"] if key != "discover"]
    layout = merge_layout(layout, {"desktop": {"hub_overview": {"hidden": [*hidden, "history"]}}})
    assert "discover" not in resolved_layout(layout)["desktop"]["hub_overview"]["hidden"]
    assert clean_layout(layout) == layout


def test_a_first_change_or_only_a_style_keeps_the_discover_row():
    for change in ({"hidden": ["ratings"]}, {"order": ["ratings", "continue"]}, {"style": {"continue": "compact"}}):
        layout = merge_layout({}, {"desktop": {"hub_overview": change}})
        assert "discover" not in resolved_layout(layout)["desktop"]["hub_overview"]["hidden"]
    layout = merge_layout({"desktop": {"hub_overview": {"hidden": ["ratings"]}}}, {"desktop": {"hub_overview": resolved_layout({})["defaults"]["hub_overview"]}})
    assert resolved_layout(layout)["desktop"]["hub_overview"] == resolved_layout({})["desktop"]["hub_overview"]


def test_hidden_tabs_from_before_are_taken_over():
    layout = clean_user_preferences({"hub_hidden": ["Ratings", "overview", "upnext", "<x>"]})["layout"]
    expected = {"hub_tabs": {"hidden": ["upnext", "ratings"]}, "hub_overview": {"hidden": ["upnext"]}}
    assert layout == {"desktop": expected, "phone": expected}
    assert "layout" not in clean_user_preferences({"hub_hidden": []})
    assert "layout" not in clean_user_preferences({"hub_hidden": ["ratings"], "layout": {}})


def test_sync_sizes_and_views_only_keep_known_values():
    raw = {"size": {"watchlist": "huge", "history": "wide", "ratings": "small", "nope": "large"}, "view": {"history": "posters", "scrobble": "list"}}
    assert clean_layout({"desktop": {"sync_widgets": raw}}) == {"desktop": {"sync_widgets": {"size": {"history": "wide"}, "view": {"history": "posters"}}}}
    assert clean_layout({"desktop": {"sync_lanes": {"size": {"history": "wide", "ratings": "large"}}}}) == {"desktop": {"sync_lanes": {"size": {"ratings": "large"}}}}
    assert clean_layout({"desktop": {"sync_phone": {"hidden": []}}, "phone": {"sync_widgets": {"hidden": ["watchlist"]}}}) == {}


def test_one_size_change_keeps_the_other_sizes():
    saved = merge_layout({}, {"desktop": {"sync_widgets": {"size": {"history": "wide"}}}})
    saved = merge_layout(saved, {"desktop": {"sync_widgets": {"size": {"ratings": "large"}, "view": {"ratings": "posters"}}}})
    assert saved["desktop"]["sync_widgets"] == {"size": {"history": "wide", "ratings": "large"}, "view": {"ratings": "posters"}}
    saved = merge_layout(saved, {"desktop": {"sync_widgets": resolved_layout({})["defaults"]["sync_widgets"]}})
    assert saved == {"desktop": {"sync_widgets": {}}}


def test_sync_results_stay_off_on_phones_until_chosen():
    assert resolved_layout({})["phone"]["sync_phone"]["hidden"] == ["results"]
    saved = clean_layout({"phone": {"sync_phone": {"hidden": []}}})
    assert saved == {"phone": {"sync_phone": {"hidden": []}}}
    assert resolved_layout(saved)["phone"]["sync_phone"]["hidden"] == []


def test_tab_sections_follow_the_playback_permission():
    assert [block.key for block in available_blocks("hub_upnext", {}, {})] == ["planner", "new", "going", "returning", "hold", "stalled"]
    assert available_blocks("hub_playback", {"playback": False}, {}) == []
    assert [block.key for block in available_blocks("sync_widgets", {"sync": True}, {})] == ["watchlist", "history", "ratings", "scrobble"]
    assert [block.key for block in available_blocks("hub_playback", {"playback": True}, {})] == ["live", "almost", "progress", "forgotten"]
    saved = clean_layout({"desktop": {"hub_playback": {"hidden": ["forgotten", "other"]}}})
    assert saved == {"desktop": {"hub_playback": {"hidden": ["forgotten"]}}}


def test_styles_only_keep_known_values_and_start_at_the_default():
    default = resolved_layout({})
    assert default["desktop"]["hub_overview"]["style"] == {"continue": "default", "upnext": "default", "airing": "default", "discover": "artwork", "watchlist": "default"}
    assert set(default["desktop"]["hub_discover"]["style"].values()) == {"artwork"}
    assert default["phone"]["phone_look"] == {"covers": "2", "playback": "default", "overview": "default", "discover": "artwork"}
    assert ui_layout.phone_look_tokens(default) == ""
    saved = clean_layout({"desktop": {"hub_overview": {"style": {"continue": "artwork", "upnext": "huge", "airing": "default", "ratings": "compact"}}}})
    assert saved == {"desktop": {"hub_overview": {"style": {"continue": "artwork"}}}}
    layout = resolved_layout(saved)
    assert 'data-style="artwork"' in ui_layout.block_attrs(layout, "hub_overview", "continue")
    assert 'data-style="default"' in ui_layout.block_attrs(layout, "hub_overview", "upnext")
    assert "data-style" not in ui_layout.block_attrs(layout, "hub_overview", "ratings")


def test_phone_looks_are_saved_one_by_one():
    assert clean_layout({"desktop": {"phone_look": {"covers": "3"}}}) == {}
    assert clean_layout({"phone": {"phone_look": {"covers": "9", "overview": ["posters"], "other": "x"}}}) == {"phone": {"phone_look": {}}}
    saved = merge_layout({}, {"phone": {"phone_look": {"covers": "3"}}})
    saved = merge_layout(saved, {"phone": {"phone_look": {"playback": "compact"}}})
    assert saved == {"phone": {"phone_look": {"covers": "3", "playback": "compact"}}}
    assert ui_layout.phone_look_tokens(resolved_layout(saved)) == "covers-3 playback-compact"
    saved = merge_layout(saved, {"phone": {"phone_look": {"covers": "2"}}})
    assert ui_layout.phone_look_tokens(resolved_layout(saved)) == "playback-compact"
    assert clean_user_preferences({"layout": saved})["layout"] == saved
