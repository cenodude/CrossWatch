# /cw_platform/profile_preferences.py
# CrossWatch - Profile display preferences
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

from datetime import timezone, tzinfo
from functools import lru_cache
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError, available_timezones

from cw_platform.i18n import clean_language


@lru_cache(maxsize=1)
def _timezone_names() -> frozenset[str]:
    return frozenset(available_timezones())


def clean_timezone(value: Any) -> str:
    name = str(value or "auto").strip()
    if name == "auto":
        return name
    if name not in _timezone_names():
        return "auto"
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return "auto"
    return name


def display_timezone(value: Any) -> tzinfo:
    name = clean_timezone(value)
    return timezone.utc if name in {"auto", "UTC"} else ZoneInfo(name)


WIDGET_DISPLAYS = frozenset({"auto", "count:3", "count:4", "count:5", "hours:24", "hours:48", "hours:72"})
WIDGET_DISPLAY_KEYS = ("history_display", "ratings_display", "scrobble_display")


def clean_widget_display(value: Any) -> str:
    raw = str(value or "auto").strip().lower()
    return raw if raw in WIDGET_DISPLAYS else "auto"


HUB_TABS = ("upnext", "playback", "watchlist", "history", "ratings", "collection", "compare")


def clean_hub_hidden(value: Any) -> list[str]:
    picked = {str(item or "").strip().lower() for item in value} if isinstance(value, (list, tuple)) else set()
    return [key for key in HUB_TABS if key in picked]


def clean_user_preferences(raw: Any) -> dict[str, Any]:
    src = raw if isinstance(raw, dict) else {}
    time_format = str(src.get("time_format") or "auto")
    date_format = str(src.get("date_format") or "auto")
    week_start = str(src.get("week_start") or "auto")
    return {
        **({"media_card": src["media_card"]} if src.get("media_card") in ("full", "compact") else {}),
        **({"theme": src["theme"]} if src.get("theme") in ("flat-dark", "flat-light", "auto", "original") else {}),
        **({"start_page": src["start_page"]} if src.get("start_page") in ("main", "hub") else {}),
        "playing_card": src.get("playing_card") is not False,
        "quick_add": src.get("quick_add") is not False,
        "timezone": clean_timezone(src.get("timezone")),
        "time_format": time_format if time_format in {"auto", "12h", "24h"} else "auto",
        "date_format": date_format if date_format in {"auto", "dmy", "mdy", "ymd"} else "auto",
        "week_start": week_start if week_start in {"auto", "monday", "sunday"} else "auto",
        "language": clean_language(src.get("language")),
        **{key: clean_widget_display(src.get(key)) for key in WIDGET_DISPLAY_KEYS},
        "hub_hidden": clean_hub_hidden(src.get("hub_hidden")),
    }
