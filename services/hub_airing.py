# services/hub_airing.py
# CrossWatch - Upcoming episodes from the scoped Hub history
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from cw_platform.local_db import pair_skips
from cw_platform.orchestrator._dropped import show_level_tokens
from cw_platform.pair_scope import pair_feature_scope
from cw_platform.provider_instances import normalize_instance_id, provider_display_key
from providers.scrobble._show_tmdb import show_tmdb_id
from services import profile_history
from services.episode_overview import episode_payload, map_episodes


def _syncs_history(pair: Any) -> bool:
    if not isinstance(pair, Mapping) or pair.get("enabled") is False:
        return False
    features = pair.get("features")
    if isinstance(features, (list, tuple)):
        return "history" in {str(name).lower() for name in features}
    if isinstance(features, Mapping):
        value = features.get("history")
        return value is True or (isinstance(value, Mapping) and bool(value.get("enable") or value.get("enabled")))
    return True


def _account(provider: Any, instance: Any) -> tuple[str, str]:
    return provider_display_key(provider), normalize_instance_id(instance)


def pair_dropped_tokens(cfg: Mapping[str, Any], base: str | Path, accounts: Mapping[str, Any] | None) -> set[str]:
    allowed = None if not accounts else {
        _account(provider, instance) for provider, instances in accounts.items()
        for instance in (instances if isinstance(instances, (list, tuple, set)) else [instances])
    }
    try:
        scopes = [pair_feature_scope(cfg, pair, "history", index) for index, pair in enumerate(cfg.get("pairs") or [], 1) if _syncs_history(pair)]
        rows = pair_skips.load(base, scopes)
    except Exception:
        return set()
    tokens: set[str] = set()
    for (_scope, feature), state in rows.items():
        endpoints = state.get("endpoints")
        if feature != "history" or not isinstance(endpoints, list):
            continue
        ends = {_account(end[0], end[1]) for end in endpoints if isinstance(end, (list, tuple)) and len(end) >= 2}
        if not ends or (allowed is not None and not ends <= allowed):
            continue
        tokens.update(str(token) for token in state.get("dropped") or [] if str(token or "").strip())
    return tokens


def airing_payload(indices: list[dict[str, Any]], cfg: dict[str, Any], provider: Any, today: date,
                   annotate: Callable[[list[dict[str, Any]]], Any] | None = None, dropped_tokens: Iterable[str] = ()) -> dict[str, Any]:
    tokens = set(dropped_tokens)
    candidates: dict[tuple, dict[str, Any]] = {}
    for index in indices:
        for row in profile_history.iter_rows(index, ("episode", "season", "show")):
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
            show = candidates.setdefault(identity, {"ids": show_ids, "title": row.get("title"), "year": row.get("year"), "watched": set(), "epoch": 0, "dropped": False, "accounts": {}})
            if tokens and not show["dropped"] and show_level_tokens({"ids": show_ids}) & tokens:
                show["dropped"] = True
            epoch = int(row.get("sort_epoch") or 0)
            for end in _endpoints(row.get("_endpoints")):
                show["accounts"][end] = max(show["accounts"].get(end, 0), epoch)
            show["epoch"] = max(show["epoch"], epoch)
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
        dropped_here = show["dropped"] or bool(tokens and show_level_tokens({"ids": show["ids"]}) & tokens)
        if tmdb in shows:
            known = shows[tmdb]
            known["watched"].update(show["watched"])
            known["epoch"] = max(known["epoch"], show["epoch"])
            known["dropped"] = known["dropped"] or dropped_here
            for end, epoch in show["accounts"].items():
                known["accounts"][end] = max(known["accounts"].get(end, 0), epoch)
        else:
            shows[tmdb] = {**show, "key": f"tmdb:{tmdb}", "type": "show", "dropped": dropped_here}
    tracker = annotate(list(shows.values())) if annotate is not None and shows else None
    dropped: set[str] = set()
    for tmdb, show in shows.items():
        status = str((show.get("cw_note") or {}).get("status") or "")
        show["status"] = status or None
        if status == "dropped" or show["dropped"]:
            dropped.add(tmdb)
        if show["epoch"]:
            show["last_watched"] = datetime.fromtimestamp(show["epoch"], timezone.utc).isoformat().replace("+00:00", "Z")
    result = episode_payload(((show, show["watched"]) for show in shows.values()), provider, today)
    upcoming = result.pop("continue")
    result["seasons"] = {
        f"{row['show_ids']['tmdb']}:{row['season']}": row["season_progress"]
        for row in upcoming + result["airing"] if row.get("season_progress")
    }
    result["airing"] = [row for row in result["airing"] if row["show_ids"]["tmdb"] not in dropped]
    result["premieres"] = [row for row in result["premieres"] if row["show_ids"]["tmdb"] not in dropped]
    result["returning"] = [_next_row(row, shows.get(row["show_ids"]["tmdb"]) or {}) for row in result["returning"] if row["show_ids"]["tmdb"] not in dropped]
    result["next"] = [_next_row(row, shows.get(row["show_ids"]["tmdb"]) or {}) for row in sorted(
        (row for row in upcoming if row["show_ids"]["tmdb"] not in dropped), key=lambda row: str(row.get("date") or ""), reverse=True)]
    result["unavailable"] += unavailable
    if isinstance(tracker, Mapping):
        result["cw_tracker"] = dict(tracker)
    return result


def _endpoints(raw: Any) -> tuple[tuple[str, str], ...]:
    out: list[tuple[str, str]] = []
    for end in raw if isinstance(raw, (list, tuple)) else ():
        if isinstance(end, (list, tuple)) and len(end) >= 2 and str(end[0] or "").strip():
            ref = (str(end[0]).strip().upper(), str(end[1] or "default").strip() or "default")
            if ref not in out:
                out.append(ref)
    return tuple(out)


def _next_row(row: dict[str, Any], show: Mapping[str, Any]) -> dict[str, Any]:
    out = {key: value for key, value in row.items() if key != "season_progress"}
    accounts = show.get("accounts") or {}
    out["accounts"] = [{"provider": provider, "instance": instance} for (provider, instance), _epoch in sorted(accounts.items(), key=lambda entry: (-entry[1], entry[0]))]
    if show.get("cw_note"):
        out["cw_note"] = show["cw_note"]
    return out
