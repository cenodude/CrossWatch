# /cw_platform/ui_layout.py
# CrossWatch - Customizable page blocks and saved layouts
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

DEVICES = ("desktop", "phone")
LABEL_MODES = ("default", "both", "icons")
SHORTCUT_ROUTES = frozenset({
    "settings/providers", "settings/sync", "settings/scrobbler", "snapshots", "playlists", "editor", "downloads",
    "profile/overview", "history", "calendar", "requests",
})
SHORTCUT_COUNT = 3


@dataclass(frozen=True)
class Block:
    key: str
    label: str
    icon: str
    width: str = "full"
    needs: str = ""
    switch: str = ""
    hidden: bool = False
    size: str = "small"
    view: str = "cards"
    style: str = ""


SURFACES: dict[str, tuple[Block, ...]] = {
    "hub_overview": (
        Block("continue", "profile.overview.continueWatching", "play_circle", needs="playback", style="default"),
        Block("upnext", "profile.overview.upNext", "queue_play_next", style="default"),
        Block("airing", "profile.overview.airingSoon", "event_upcoming", style="default"),
        Block("discover", "profile.discover.title", "explore", needs="discover", style="artwork"),
        Block("watchlist", "common.media.watchlist", "bookmark", width="half", needs="watchlist", style="default"),
        Block("activity", "profile.overview.recentActivity", "layers", width="half"),
        Block("history", "dashboard.widgets.recentHistory", "play_arrow", width="third", switch="show_recent_history_widget"),
        Block("ratings", "dashboard.widgets.latestRatings", "star", width="third", switch="show_latest_ratings_widget"),
        Block("scrobble", "dashboard.widgets.recentScrobble", "sensors", width="third", switch="show_recent_scrobble_widget"),
    ),
    "hub_tabs": (
        Block("discover", "profile.discover.title", "explore", needs="discover"),
        Block("upnext", "profile.upNext.title", "queue_play_next"),
        Block("playback", "profile.overview.continueWatching", "play_circle", needs="playback"),
        Block("watchlist", "common.media.watchlist", "bookmark", needs="watchlist"),
        Block("history", "profile.history.title", "history"),
        Block("ratings", "profile.ratings.title", "star"),
        Block("collection", "profile.tabs.collection", "video_library"),
        Block("compare", "profile.compare.title", "compare"),
    ),
    "hub_upnext": (
        Block("planner", "profile.upNext.planner.eyebrow", "schedule"),
        Block("new", "profile.upNext.groups.new", "fiber_new"),
        Block("going", "profile.upNext.groups.going", "play_circle"),
        Block("returning", "profile.upNext.groups.returning", "event_upcoming"),
        Block("hold", "profile.upNext.groups.hold", "pause_circle"),
        Block("stalled", "profile.upNext.groups.stalled", "hourglass_bottom"),
    ),
    "hub_playback": (
        Block("live", "profile.playback.groups.live", "play_circle"),
        Block("almost", "profile.playback.groups.almost", "flag"),
        Block("progress", "profile.playback.groups.progress", "pause_circle"),
        Block("forgotten", "profile.playback.groups.forgotten", "hourglass_bottom"),
    ),
    "hub_discover": (
        Block("spotlight", "profile.discover.spotlight", "wallpaper"),
        Block("new", "profile.discover.new", "auto_awesome", style="artwork"),
        Block("linked", "profile.discover.because", "join_inner", style="artwork"),
        Block("trending", "profile.overview.trendingTitle", "trending_up", style="artwork"),
        Block("popular", "profile.discover.popular", "local_fire_department", style="artwork"),
        Block("soon", "profile.discover.soon", "event_upcoming", style="artwork"),
    ),
    "sync_lanes": (
        Block("watchlist", "common.media.watchlist", "movie"),
        Block("ratings", "profile.ratings.title", "star"),
        Block("history", "profile.history.title", "play_arrow"),
        Block("progress", "profile.playback.title", "timelapse"),
        Block("playlists", "navigation.tabs.playlists", "queue_music"),
        Block("collection", "profile.collection.title", "inventory_2"),
    ),
    "sync_widgets": (
        Block("watchlist", "common.media.watchlist", "movie", switch="show_watchlist_preview", size="large"),
        Block("history", "dashboard.widgets.recentHistory", "play_arrow", switch="show_recent_history_widget"),
        Block("ratings", "dashboard.widgets.latestRatings", "star", switch="show_latest_ratings_widget"),
        Block("scrobble", "dashboard.widgets.recentScrobble", "sensors", switch="show_recent_scrobble_widget"),
    ),
    "sync_phone": (
        Block("results", "dashboard.widgets.mobile.syncResults", "sync_alt", hidden=True),
        Block("statistics", "dashboard.widgets.mobile.providerStats", "bar_chart"),
    ),
}

SURFACE_DEVICES: dict[str, tuple[str, ...]] = {"sync_widgets": ("desktop",), "sync_phone": ("phone",)}
SURFACE_NEEDS = {"hub_playback": "playback", "hub_discover": "discover", "sync_lanes": "sync", "sync_widgets": "sync", "sync_phone": "sync"}
CHOICES: dict[str, dict[str, tuple[str, ...]]] = {
    "hub_overview": {"style": ("compact", "default", "artwork")},
    "hub_discover": {"style": ("compact", "default", "artwork")},
    "sync_lanes": {"size": ("small", "large")},
    "sync_widgets": {"size": ("small", "wide", "large"), "view": ("cards", "posters")},
}

PHONE_LOOKS: dict[str, tuple[str, ...]] = {
    "covers": ("2", "3", "4"),
    "playback": ("default", "compact"),
    "overview": ("default", "posters"),
    "discover": ("artwork", "default", "compact"),
}

NEW_BLOCKS: dict[str, tuple[str, ...]] = {"hub_overview": ("discover",)}

PRESETS: dict[str, tuple[str, ...]] = {
    "watching": ("continue", "upnext", "airing", "watchlist"),
    "tracking": ("activity", "history", "ratings", "scrobble", "continue"),
    "minimal": ("continue", "upnext"),
}

_OVERVIEW_OF_TAB = {"playback": "continue", "upnext": "upnext", "watchlist": "watchlist"}


def surface_keys(surface: str) -> list[str]:
    return [block.key for block in SURFACES[surface]]


def surface_devices(surface: str) -> tuple[str, ...]:
    return SURFACE_DEVICES.get(surface, DEVICES)


def _default_hidden(surface: str) -> list[str]:
    return [block.key for block in SURFACES[surface] if block.hidden]


def _known(value: Any, keys: Iterable[str]) -> list[str]:
    if not isinstance(value, (list, tuple)):
        return []
    allowed = set(keys)
    return [key for key in dict.fromkeys(str(item or "").strip().lower() for item in value) if key in allowed]


def _full_order(saved: list[str], keys: list[str]) -> list[str]:
    if not saved:
        return list(keys)
    order = list(saved)
    for index, key in enumerate(keys):
        if key in order:
            continue
        before = next((item for item in reversed(keys[:index]) if item in order), None)
        order.insert(order.index(before) + 1 if before else 0, key)
    return order


def _arranged(saved: Mapping[str, Any]) -> bool:
    return "order" in saved or "hidden" in saved


def _clean_blocks(surface: str, raw: Mapping[str, Any]) -> dict[str, Any]:
    keys = surface_keys(surface)
    order = _known(raw.get("order"), keys)
    out: dict[str, Any] = {}
    if order and _full_order(order, keys) != keys:
        out["order"] = order
    if isinstance(raw.get("hidden"), (list, tuple)):
        picked = set(_known(raw["hidden"], keys))
        hidden = [key for key in keys if key in picked]
        if hidden != _default_hidden(surface):
            out["hidden"] = hidden
    seen = _known(raw.get("seen"), NEW_BLOCKS.get(surface, ()))
    if seen and _arranged(out):
        out["seen"] = seen
    for name, allowed in CHOICES.get(surface, {}).items():
        saved = raw.get(name)
        if not isinstance(saved, Mapping):
            continue
        chosen = {block.key: saved[block.key] for block in SURFACES[surface] if getattr(block, name) and saved.get(block.key) in allowed and saved[block.key] != getattr(block, name)}
        if chosen:
            out[name] = chosen
    return out


def _clean_shortcuts(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple)):
        return []
    picked = [item for item in dict.fromkeys(str(item or "").strip().lower() for item in value) if item in SHORTCUT_ROUTES][:SHORTCUT_COUNT]
    return picked + [""] * (SHORTCUT_COUNT - len(picked)) if picked else []


def _clean_nav(raw: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    shortcuts = _clean_shortcuts(raw.get("shortcuts"))
    if shortcuts:
        out["shortcuts"] = shortcuts
    labels = str(raw.get("labels") or "").strip().lower()
    if labels in LABEL_MODES and labels != "default":
        out["labels"] = labels
    return out


def _clean_look(raw: Mapping[str, Any]) -> dict[str, str]:
    return {name: raw[name] for name, allowed in PHONE_LOOKS.items() if raw.get(name) in allowed[1:]}


def clean_layout(raw: Any) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    if not isinstance(raw, Mapping):
        return out
    for device in DEVICES:
        saved = raw.get(device)
        if not isinstance(saved, Mapping):
            continue
        surfaces: dict[str, Any] = {name: _clean_blocks(name, saved[name]) for name in SURFACES if device in surface_devices(name) and isinstance(saved.get(name), Mapping)}
        if device == "phone" and isinstance(saved.get("phone_nav"), Mapping):
            surfaces["phone_nav"] = _clean_nav(saved["phone_nav"])
        if device == "phone" and isinstance(saved.get("phone_look"), Mapping):
            surfaces["phone_look"] = _clean_look(saved["phone_look"])
        if surfaces:
            out[device] = surfaces
    return out


def _merge_surface(surface: str, saved: Mapping[str, Any], value: Mapping[str, Any]) -> dict[str, Any]:
    out = {**saved, **{name: {**saved.get(name, {}), **item} if isinstance(item, Mapping) else item for name, item in value.items()}}
    if surface in NEW_BLOCKS and ("hidden" in value or not _arranged(saved)):
        out["seen"] = NEW_BLOCKS[surface]
    return out


def merge_layout(current: Any, incoming: Any) -> dict[str, dict[str, Any]]:
    out = clean_layout(current)
    for device in DEVICES:
        surfaces = incoming.get(device) if isinstance(incoming, Mapping) else None
        if not isinstance(surfaces, Mapping):
            continue
        saved = out.setdefault(device, {})
        for name, value in surfaces.items():
            if isinstance(value, Mapping):
                saved[name] = _merge_surface(name, saved.get(name, {}), value)
    return clean_layout(out)


def from_hub_hidden(value: Any) -> dict[str, dict[str, Any]]:
    tabs = _known(value, surface_keys("hub_tabs"))
    if not tabs:
        return {}
    overview = [_OVERVIEW_OF_TAB[key] for key in tabs if key in _OVERVIEW_OF_TAB]
    surfaces: dict[str, Any] = {"hub_tabs": {"hidden": tabs}}
    if overview:
        surfaces["hub_overview"] = {"hidden": overview}
    return clean_layout({device: surfaces for device in DEVICES})


def _resolved_blocks(surface: str, saved: Mapping[str, Any]) -> dict[str, Any]:
    hidden = list(saved.get("hidden", _default_hidden(surface)))
    if _arranged(saved):
        hidden += [key for key in NEW_BLOCKS.get(surface, ()) if key not in saved.get("seen", ()) and key not in hidden]
    return {
        "order": _full_order(saved.get("order") or [], surface_keys(surface)),
        "hidden": hidden,
        **{name: {block.key: saved.get(name, {}).get(block.key, getattr(block, name)) for block in SURFACES[surface] if getattr(block, name)} for name in CHOICES.get(surface, {})},
    }


def resolved_layout(saved: Any) -> dict[str, Any]:
    layout = clean_layout(saved)
    out: dict[str, Any] = {
        "set": [f"{device}.{name}" for device in DEVICES for name in layout.get(device, {})],
        "defaults": {name: _resolved_blocks(name, {}) for name in SURFACES},
    }
    for device in DEVICES:
        chosen = layout.get(device, {})
        out[device] = {name: _resolved_blocks(name, chosen.get(name, {})) for name in SURFACES if device in surface_devices(name)}
    nav = layout.get("phone", {}).get("phone_nav", {})
    out["phone"]["phone_nav"] = {"shortcuts": list(nav.get("shortcuts") or []), "labels": nav.get("labels") or "default"}
    look = layout.get("phone", {}).get("phone_look", {})
    out["phone"]["phone_look"] = {name: look.get(name, allowed[0]) for name, allowed in PHONE_LOOKS.items()}
    return out


def phone_look_tokens(layout: Mapping[str, Any]) -> str:
    return " ".join(f"{name}-{value}" for name, value in layout["phone"]["phone_look"].items() if value != PHONE_LOOKS[name][0])


def available_blocks(surface: str, permissions: Mapping[str, Any], switches: Mapping[str, Any]) -> list[Block]:
    if surface in SURFACE_NEEDS and not permissions.get(SURFACE_NEEDS[surface]):
        return []
    return [
        block for block in SURFACES[surface]
        if (not block.needs or permissions.get(block.needs)) and (not block.switch or switches.get(block.switch) is not False)
    ]


def block_attrs(layout: Mapping[str, Any], surface: str, key: str) -> str:
    block = next(item for item in SURFACES[surface] if item.key == key)
    off = " ".join(device for device in DEVICES if key in layout[device][surface]["hidden"])
    desktop, phone = (layout[device][surface]["order"].index(key) for device in DEVICES)
    width = f' data-w="{block.width}"' if surface == "hub_overview" else ""
    style = f' data-style="{layout["desktop"][surface]["style"][key]}"' if surface == "hub_overview" and block.style else ""
    return f'data-lay="{key}" data-off="{off}"{width}{style} style="--lay-desktop:{desktop};--lay-phone:{phone}"'
