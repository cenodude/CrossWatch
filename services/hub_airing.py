# services/hub_airing.py
# CrossWatch - Upcoming episodes from the scoped Hub history
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime, timezone
from typing import Any

from providers.scrobble._show_tmdb import show_tmdb_id
from services.episode_overview import episode_payload, map_episodes


def airing_payload(indices: list[dict[str, Any]], cfg: dict[str, Any], provider: Any, today: date,
                   annotate: Callable[[list[dict[str, Any]]], Any] | None = None) -> dict[str, Any]:
    candidates: dict[tuple, dict[str, Any]] = {}
    for index in indices:
        for row in index.get("rows", []):
            kind = row.get("_type") or row.get("type")
            if kind not in {"episode", "season", "show"}:
                continue
            ids = row.get("ids") or {}
            show_ids = dict(ids.get("show_ids") or {}) if kind in {"episode", "season"} else dict(ids)
            tmdb = row.get("tmdb") or ids.get("tmdb_show") or show_ids.get("tmdb")
            if tmdb:
                show_ids["tmdb"] = tmdb
            identity = tuple((key, str(show_ids[key])) for key in ("tmdb", "tvdb", "imdb") if show_ids.get(key))
            if not identity:
                continue
            show = candidates.setdefault(identity, {"ids": show_ids, "title": row.get("title"), "year": row.get("year"), "watched": set(), "epoch": 0})
            show["epoch"] = max(show["epoch"], int(row.get("sort_epoch") or 0))
            season, episode = row.get("season"), row.get("episode")
            if type(season) is int and type(episode) is int:
                show["watched"].add((season, episode))

    def resolve(show: dict[str, Any]) -> dict[str, Any]:
        ids = dict(show["ids"])
        tmdb = str(ids.get("tmdb") or "")
        if not tmdb.isascii() or not tmdb.isdecimal() or int(tmdb) <= 0:
            found = show_tmdb_id(cfg, ids, {}, strict=True)
            if found:
                ids["tmdb"] = str(found)
        return {**show, "ids": ids}

    shows: dict[str, dict[str, Any]] = {}
    unavailable = 0
    for show in map_episodes(resolve, candidates.values()):
        tmdb = str(show["ids"].get("tmdb") or "")
        if not tmdb.isascii() or not tmdb.isdecimal() or int(tmdb) <= 0:
            unavailable += 1
            continue
        if tmdb in shows:
            shows[tmdb]["watched"].update(show["watched"])
            shows[tmdb]["epoch"] = max(shows[tmdb]["epoch"], show["epoch"])
        else:
            shows[tmdb] = {**show, "key": f"tmdb:{tmdb}", "type": "show"}
    if annotate is not None and shows:
        annotate(list(shows.values()))
    dropped: set[str] = set()
    for tmdb, show in shows.items():
        status = str((show.get("cw_note") or {}).get("status") or "")
        show["status"] = status or None
        if status == "dropped":
            dropped.add(tmdb)
        if show["epoch"]:
            show["last_watched"] = datetime.fromtimestamp(show["epoch"], timezone.utc).isoformat().replace("+00:00", "Z")
    result = episode_payload(((show, show["watched"]) for show in shows.values()), provider, today)
    upcoming = result.pop("continue")
    result["seasons"] = {
        f"{row['show_ids']['tmdb']}:{row['season']}": row["season_progress"]
        for row in upcoming + result["airing"] if row.get("season_progress")
    }
    result["next"] = sorted((row for row in upcoming if row["show_ids"]["tmdb"] not in dropped), key=lambda row: str(row.get("date") or ""), reverse=True)[:12]
    result["unavailable"] += unavailable
    return result
