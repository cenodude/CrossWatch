# services/tracker_titles.py
# CrossWatch - Count and delete every tracker record of chosen titles
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.history_events import base_key_from_history_event
from cw_platform.id_map import canonical_key
from cw_platform.tracker_store import FEATURES, TrackerStore

MAX_TITLES = 500
_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb")
_LOG = logging.getLogger(__name__)


def titles_of(items: Iterable[Any]) -> list[dict[str, Any]]:
    out: dict[tuple[Any, ...], dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, Mapping):
            continue
        kind = str(item.get("type") or "").lower()
        child = kind in ("season", "episode")
        show = child or kind in ("show", "tv", "series", "anime")
        if not show and kind != "movie":
            continue
        raw = item.get("show_ids") if child else item.get("ids")
        ids = {k: str(raw[k]) for k in _ID_KEYS if raw.get(k) not in (None, "")} if isinstance(raw, Mapping) else {}
        name = str((item.get("series_title") if child else None) or item.get("title") or "").strip()
        year = None if child else item.get("year") or None
        anchor = next(((k, ids[k]) for k in _ID_KEYS if k in ids), ("title", name.lower()))
        title = out.setdefault((show, *anchor), {"show": show, "title": name, "year": year, "ids": {}, "base": ""})
        title["ids"] = {**ids, **title["ids"]}
        title["year"] = title["year"] or year
        if not show and ids:
            title["base"] = canonical_key({"type": "movie", "title": name, "year": year, "ids": title["ids"]})
    return list(out.values())


def preview(store: TrackerStore, titles: list[dict[str, Any]], effects: Mapping[str, Mapping[str, list[dict[str, str]]]]) -> dict[str, Any]:
    rows = []
    counts = dict.fromkeys(FEATURES, 0)
    for title, found in zip(titles, store.title_counts(titles)):
        if not found:
            continue
        rows.append({"title": title["title"], "year": title["year"], "type": "show" if title["show"] else "movie",
                     "counts": found, "total": sum(found.values())})
        for feature, count in found.items():
            counts[feature] += count
    returns: list[dict[str, str]] = []
    for feature in FEATURES:
        for ref in (effects.get(feature) or {}).get("returns") or [] if counts[feature] else []:
            if ref not in returns:
                returns.append(ref)
    return {"counts": counts, "total": sum(counts.values()), "titles": rows, "unmatched": len(titles) - len(rows), "returns_from": returns}


def delete(store: TrackerStore, instance: str, titles: list[dict[str, Any]], expected: int) -> dict[str, Any]:
    batch, removed = store.delete_titles(titles, expected=expected)
    try:
        from services.editor_removal import _remove_baseline

        for feature, keys in removed.items():
            stale = set(keys) | ({base_key_from_history_event(key) for key in keys} if feature == "history" else set())
            _remove_baseline("CROSSWATCH", instance, feature, stale)
    except Exception:
        _LOG.warning("Could not update the saved CrossWatch %s inventory after removing titles", instance, exc_info=True)
    counts = {feature: len(removed.get(feature, ())) for feature in FEATURES}
    return {"batch": batch, "count": sum(counts.values()), "counts": counts}
