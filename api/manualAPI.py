# /api/manualAPI.py
# CrossWatch - Manual history marking API
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import hashlib
import json
import logging
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Mapping
from datetime import date as dt_date, datetime, timedelta, timezone
from typing import Any, cast

import requests
from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import JSONResponse

from cw_platform.access_policy import filter_instances_for_user, request_user
from cw_platform import manual_mode
from cw_platform.history_dates import adapter_flag, feature_flag, split_unknown_dates, unknown_date_capabilities, unknown_watch, watch_date_write
from cw_platform.modules_registry import load_sync_ops, sync_provider_names
from cw_platform.orchestrator._history_rewatches import config_with_history_rewatches, history_rewatch_supported
from cw_platform.provider_instances import build_provider_config_view, list_instance_ids, normalize_instance_id, user_profiles_for_instance
from cw_platform.rating_scales import rating_scale, rating_supported
from cw_platform.tracker_store import record_changes
from providers.sync._mod_common import single_write

router = APIRouter(prefix="/api/manual", tags=["manual"])

_LOG = logging.getLogger("crosswatch.api.manual")

MANUAL_EPISODES_MAX = 500
FEATURE_FLAGS = {"history": "history_enabled", "ratings": "ratings_enabled", "watchlist": "watchlist_enabled", "collection": "collection_enabled"}
ACTION_KEYS = {"history": "history", "ratings": "rating", "watchlist": "watchlist", "collection": "collection"}
RATING_TYPES = ("show", "season", "episode")
_EPISODE_LIST_TTL = 3600
_EPISODE_LIST_CACHE: dict[tuple[str, str, int], tuple[float, list[dict[str, Any]]]] = {}
_EPISODE_LIST_LOCK = threading.Lock()
_BOOT_ID = uuid.uuid4().hex
_REQUEST_TTL = 3600
_REQUEST_RETRY = 1800
_REQUEST_MAX = 2000
_REQUEST_WAIT = 50
_REQUESTS: "OrderedDict[str, _SavedRequest]" = OrderedDict()
_REQUESTS_LOCK = threading.Lock()


class _SavedRequest:
    def __init__(self, fingerprint: str) -> None:
        self.fingerprint = fingerprint
        self.created = time.time()
        self.done = threading.Event()
        self.response: JSONResponse | None = None


def _tmdb_api_key(cfg: dict[str, Any]) -> str:
    def _pick_from_block(blk: Any) -> str:
        if not isinstance(blk, dict):
            return ""
        k = str(blk.get("api_key") or "").strip()
        if k:
            return k
        insts = blk.get("instances")
        if isinstance(insts, dict):
            for v in insts.values():
                kk = str((v or {}).get("api_key") or "").strip() if isinstance(v, dict) else ""
                if kk:
                    return kk
        return ""

    return _pick_from_block(cfg.get("tmdb"))


def _normalize_media_type(value: Any) -> str:
    t = str(value or "").strip().lower()
    if t in {"tv", "show", "shows", "series", "anime"}:
        return "show"
    return "movie"


def _parse_manual_date(value: Any) -> str | None:
    s = str(value or "").strip()
    if not s:
        return None
    try:
        return dt_date.fromisoformat(s).isoformat()
    except Exception:
        return None


def _iso_noon_utc(date_str: str) -> str:
    d = dt_date.fromisoformat(date_str)
    return datetime(d.year, d.month, d.day, 12, 0, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


def _manual_range_times(start: Any, end: Any, count: int) -> list[str] | None:
    first = _parse_manual_date(start)
    last = _parse_manual_date(end)
    if not first or not last or last < first or count < 1:
        return None
    begin = datetime.fromisoformat(first).replace(hour=12, tzinfo=timezone.utc)
    finish = datetime.fromisoformat(last).replace(hour=12, tzinfo=timezone.utc)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    step = (finish - begin) / max(1, count - 1)
    stamps = [min(begin + step * index, now).replace(microsecond=0) for index in range(count)]
    return [stamp.isoformat().replace("+00:00", "Z") for stamp in stamps]


def _tmdb_release_date(cfg: dict[str, Any], media_type: str, tmdb_id: Any) -> str | None:
    api_key = _tmdb_api_key(cfg)
    if not api_key:
        return None

    typ = "tv" if _normalize_media_type(media_type) == "show" else "movie"
    try:
        from providers.metadata._meta_TMDB import TmdbProvider

        provider = TmdbProvider(lambda: {"tmdb": {"api_key": api_key}}, lambda _: None)
        data = provider.get_response(
            f"https://api.themoviedb.org/3/{typ}/{tmdb_id}",
            fresh=True, quiet_404=True, timeout=8, max_retries=0,
        ).data or {}
    except Exception:
        return None

    raw = data.get("first_air_date") if typ == "tv" else data.get("release_date")
    return _parse_manual_date(raw)


def _not_future(stamp: str) -> str | None:
    now = datetime.now(timezone.utc).replace(microsecond=0)
    picked = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    if picked.date() > now.date() + timedelta(days=1):
        return None
    return min(picked, now).isoformat().replace("+00:00", "Z")


def _manual_watched_at(cfg: dict[str, Any], media_type: str, tmdb_id: Any, mode: Any, custom_date: Any) -> tuple[str | None, str | None]:
    selected = str(mode or "today").strip().lower()
    if selected == "today":
        return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"), None
    if selected == "custom":
        picked = _parse_manual_date(custom_date)
        stamp = _not_future(_iso_noon_utc(picked)) if picked else None
        return (stamp, None) if stamp else (None, "invalid_custom_date")
    if selected == "release":
        release_date = _tmdb_release_date(cfg, media_type, tmdb_id)
        stamp = _not_future(_iso_noon_utc(release_date)) if release_date else None
        return (stamp, None) if stamp else (None, "release_date_unavailable")
    return None, "invalid_date_mode"


def _manual_exact_time(value: Any) -> tuple[str | None, str | None]:
    try:
        stamp = datetime.fromisoformat(str(value or "").strip().replace("Z", "+00:00"))
    except ValueError:
        return None, "invalid_watched_at"
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    stamp = stamp.astimezone(timezone.utc).replace(microsecond=0)
    if stamp > datetime.now(timezone.utc):
        return None, "invalid_watched_at"
    return stamp.isoformat().replace("+00:00", "Z"), None


def _manual_rating(value: Any) -> int | float | None:
    if value in (None, "") or isinstance(value, bool):
        return None
    try:
        rating = float(str(value).strip())
    except Exception:
        return None
    if not 0.5 <= rating <= 10 or not (rating * 2).is_integer():
        return None
    return int(rating) if rating.is_integer() else rating


def _manual_ratings(value: Any) -> list[dict[str, Any]] | None:
    if value in (None, ""):
        return []
    if not isinstance(value, list) or len(value) > MANUAL_EPISODES_MAX:
        return None
    out: list[dict[str, Any]] = []
    seen: set[tuple[int, int | None]] = set()
    for raw in value:
        if not isinstance(raw, dict):
            return None
        season = _int_or_none(raw.get("season"))
        episode = _int_or_none(raw.get("episode")) if raw.get("episode") not in (None, "") else None
        rating = _manual_rating(raw.get("rating"))
        if season is None or season < 0 or rating is None or (episode is not None and episode < 1) or (season, episode) in seen:
            return None
        seen.add((season, episode))
        out.append({"season": season, "episode": episode, "rating": rating})
    return out


def _manual_rating_items(show: dict[str, Any], rows: list[dict[str, Any]], rated_at: str, types: dict[str, bool]) -> tuple[list[dict[str, Any]], list[str]]:
    items: list[dict[str, Any]] = []
    skipped: list[str] = []
    for row in rows:
        kind = "season" if row["episode"] is None else "episode"
        if not types.get(kind):
            skipped.append(kind)
            continue
        if kind == "episode":
            item = _manual_episode_item(show, row, rated_at)
            item.pop("watched_at", None)
        else:
            item = {"type": "season", "title": show.get("title") or "", "show_ids": dict(show.get("ids") or {}), "ids": {}, "season": row["season"]}
            if show.get("year") not in (None, ""):
                item["year"] = show["year"]
        item["rating"] = row["rating"]
        item["rated_at"] = rated_at
        items.append(item)
    return items, sorted(set(skipped))


def _manual_external_ids(media_type: str, tmdb_id: Any) -> dict[str, Any]:
    try:
        from .metaAPI import _tmdb_external_ids

        raw = _tmdb_external_ids("tv" if _normalize_media_type(media_type) == "show" else "movie", tmdb_id) or {}
    except Exception:
        raw = {}

    out: dict[str, Any] = {}
    tmdb_s = str(tmdb_id or "").strip()
    if tmdb_s:
        out["tmdb"] = int(tmdb_s) if tmdb_s.isdigit() else tmdb_s

    for key in ("imdb", "tvdb"):
        val = raw.get(key)
        if val in (None, ""):
            continue
        s = str(val).strip()
        if not s:
            continue
        out[key] = int(s) if (key != "imdb" and s.isdigit()) else s
    return out


def _int_or_none(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _manual_episodes(value: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    seen: set[tuple[int, int]] = set()
    for raw in value if isinstance(value, list) else []:
        if not isinstance(raw, dict):
            continue
        season = _int_or_none(raw.get("season"))
        episode = _int_or_none(raw.get("episode"))
        if season is None or episode is None or season < 0 or episode < 1 or (season, episode) in seen:
            continue
        seen.add((season, episode))
        row = {"season": season, "episode": episode, "air_date": _parse_manual_date(raw.get("air_date"))}
        if raw.get("date_mode") not in (None, ""):
            row["date_mode"] = str(raw["date_mode"]).strip().lower()
            row["watched_on"] = _parse_manual_date(raw.get("watched_on"))
            if row["date_mode"] == "custom" and raw.get("watched_at"):
                row["watched_at"] = _manual_exact_time(raw.get("watched_at"))[0] or ""
        out.append(row)
    out.sort(key=lambda row: (row["season"], row["episode"]))
    return out


def _manual_episode_date_ok(row: dict[str, Any]) -> bool:
    mode = row.get("date_mode")
    if mode == "custom":
        if "watched_at" in row:
            return bool(row["watched_at"])
        return bool(row.get("watched_on") and _not_future(_iso_noon_utc(row["watched_on"])))
    if mode == "release":
        return bool(row["air_date"])
    return mode in (None, "today", "none")


def _manual_episode_time(row: dict[str, Any], now: str) -> str:
    if row["date_mode"] == "custom" and row.get("watched_at"):
        return str(row["watched_at"])
    picked = {"custom": row.get("watched_on"), "release": row.get("air_date")}.get(row["date_mode"])
    return (_not_future(_iso_noon_utc(picked)) if picked else None) or now


def _send_confirmed(res: Mapping[str, Any] | None) -> bool:
    return res is None or (bool(res.get("ok")) and not res.get("unresolved"))


def _capability_text(ops: Any, name: str) -> str:
    try:
        capabilities = ops.capabilities() if ops else None
    except Exception:
        return ""
    return str(capabilities.get(name) or "") if isinstance(capabilities, Mapping) else ""


def _has_saved_record(feature: str, provider: str, instance: str, item: Mapping[str, Any]) -> bool:
    from .editorAPI import _load_state_items

    try:
        rows = _load_state_items(cast(Any, feature), provider, instance)
    except Exception:
        return False
    movie = str(item.get("type") or "").lower() == "movie"
    wanted = {(name, str(value)) for name, value in (item.get("ids") or {}).items() if name in {"tmdb", "imdb", "tvdb"} and value}
    for row in rows.values():
        if not isinstance(row, Mapping) or (str(row.get("type") or "").lower() == "movie") != movie:
            continue
        ids = row.get("ids") if movie or str(row.get("type") or "").lower() in {"show", "tv"} else row.get("show_ids")
        if wanted & {(name, str(value)) for name, value in (ids or {}).items()}:
            return True
    return False


def _target_actions(raw: Mapping[str, Any]) -> set[str]:
    wanted = raw.get("actions")
    return set(ACTION_KEYS.values()) & {str(name) for name in wanted} if isinstance(wanted, list) else set(ACTION_KEYS.values())


def _merge_send_results(results: list[dict[str, Any]]) -> dict[str, Any]:
    if len(results) == 1:
        return results[0]
    merged: dict[str, Any] = {}
    for res in results:
        for key, value in res.items():
            if key in merged and isinstance(value, list) and isinstance(merged[key], list):
                merged[key] = merged[key] + value
            elif key in merged and type(value) is int and type(merged[key]) is int:
                merged[key] += value
            else:
                merged.setdefault(key, value)
    merged["ok"] = all(bool(res.get("ok")) for res in results)
    return merged


def _manual_episode_item(show: dict[str, Any], row: dict[str, Any], watched_at: str) -> dict[str, Any]:
    item: dict[str, Any] = {
        "type": "episode",
        "title": show.get("title") or "",
        "series_title": show.get("title") or "",
        "show_ids": dict(show.get("ids") or {}),
        "ids": {},
        "season": row["season"],
        "episode": row["episode"],
        "watched_at": watched_at,
    }
    if show.get("year") not in (None, ""):
        item["year"] = show["year"]
    return item


def _split_source(value: Any) -> tuple[str, str]:
    raw = str(value or "").strip()
    if not raw or raw.lower() == "tmdb":
        return "", ""
    provider, _, instance = raw.partition(":")
    return provider.strip().upper(), normalize_instance_id(instance or "default")


def _season_row(season: int, name: Any, episodes: list[dict[str, Any]] | None, count: Any = None) -> dict[str, Any]:
    label = str(name or "").strip() or ("Specials" if season == 0 else f"Season {season}")
    total = len(episodes) if episodes is not None else (_int_or_none(count) or 0)
    return {"season": season, "name": label, "episode_count": total, "episodes": episodes}


def _tmdb_season_list(tmdb_id: int) -> list[dict[str, Any]] | None:
    from .metaAPI import _cfg_ui_locale, _tmdb_provider

    provider = _tmdb_provider()
    if provider is None:
        return None
    data = provider.get_latest(f"https://api.themoviedb.org/3/tv/{tmdb_id}", {"language": _cfg_ui_locale() or "en-US"}, quiet_404=True) or {}
    rows = []
    for raw in data.get("seasons") or []:
        season = _int_or_none(raw.get("season_number")) if isinstance(raw, dict) else None
        if season is None or not (_int_or_none(raw.get("episode_count")) or 0):
            continue
        rows.append(_season_row(season, raw.get("name"), None, raw.get("episode_count")))
    rows.sort(key=lambda row: (row["season"] == 0, row["season"]))
    return rows


def _tmdb_season_episodes(tmdb_id: int, season: int) -> list[dict[str, Any]] | None:
    from .metaAPI import _cfg_ui_locale, _tmdb_provider

    provider = _tmdb_provider()
    if provider is None:
        return None
    data = provider.get_latest(f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season}", {"language": _cfg_ui_locale() or "en-US"}, quiet_404=True) or {}
    rows = []
    for raw in data.get("episodes") or []:
        episode = _int_or_none(raw.get("episode_number")) if isinstance(raw, dict) else None
        if episode is None or episode < 1:
            continue
        rows.append({"episode": episode, "name": str(raw.get("name") or ""), "air_date": _parse_manual_date(raw.get("air_date")) or ""})
    return rows


def _simkl_episode_rows(payload: Any) -> list[dict[str, Any]]:
    seasons: dict[int, list[dict[str, Any]]] = {}
    for raw in payload if isinstance(payload, list) else []:
        if not isinstance(raw, dict):
            continue
        kind = str(raw.get("type") or "episode").strip().lower()
        season = _int_or_none(raw.get("season"))
        episode = _int_or_none(raw.get("episode"))
        if kind == "special" and season is None:
            season = 0
        if season is None or episode is None or season < 0 or episode < 1:
            continue
        seasons.setdefault(season, []).append({
            "episode": episode,
            "name": str(raw.get("title") or ""),
            "air_date": _parse_manual_date(str(raw.get("date") or "")[:10]) or "",
        })
    rows = []
    for season, episodes in seasons.items():
        unique = {row["episode"]: row for row in episodes}
        rows.append(_season_row(season, "", [unique[key] for key in sorted(unique)]))
    rows.sort(key=lambda row: (row["season"] == 0, row["season"]))
    return rows


def _simkl_episode_list(cfg_view: dict[str, Any], tmdb_id: int) -> list[dict[str, Any]] | None:
    from cw_platform.simkl_http import pace_session
    from providers.sync.simkl._common import build_headers
    from providers.sync.simkl._history import BASE, simkl_api_params_from_headers

    headers = build_headers(cfg_view)
    simkl_id = ""
    with requests.Session() as session:
        pace_session(session)
        response = session.get(
            f"{BASE}/search/id",
            headers=headers,
            params=simkl_api_params_from_headers(headers, tmdb=str(tmdb_id), type="show"),
            timeout=10,
        )
        if not response.ok:
            return None
        found = response.json() if (response.text or "").strip() else []
        for row in found if isinstance(found, list) else []:
            if not isinstance(row, dict):
                continue
            raw_node = row.get("show")
            node: dict[str, Any] = raw_node if isinstance(raw_node, dict) else row
            if str(row.get("type") or node.get("type") or "").strip().lower() not in {"", "tv", "show"}:
                continue
            raw_ids = node.get("ids")
            ids: dict[str, Any] = raw_ids if isinstance(raw_ids, dict) else {}
            simkl_id = str(ids.get("simkl") or ids.get("simkl_id") or "").strip()
            if simkl_id:
                break
        if not simkl_id.isdigit():
            return None
        response = session.get(
            f"{BASE}/tv/episodes/{simkl_id}",
            headers=headers,
            params=simkl_api_params_from_headers(headers, extended="full"),
            timeout=15,
        )
        if not response.ok:
            return None
        return _simkl_episode_rows(response.json() if (response.text or "").strip() else [])


def _provider_episode_list(cfg: dict[str, Any], provider: str, instance: str, tmdb_id: int) -> list[dict[str, Any]] | None:
    key = (provider, instance, tmdb_id)
    now = time.monotonic()
    with _EPISODE_LIST_LOCK:
        hit = _EPISODE_LIST_CACHE.get(key)
        if hit and now - hit[0] < _EPISODE_LIST_TTL:
            return hit[1]
    rows = _simkl_episode_list(build_provider_config_view(cfg, provider, instance), tmdb_id) if provider == "SIMKL" else None
    if rows:
        with _EPISODE_LIST_LOCK:
            _EPISODE_LIST_CACHE[key] = (now, rows)
    return rows


def _manual_history_targets(cfg: dict[str, Any], user: Any = None) -> list[dict[str, Any]]:
    from .editorAPI import _feature_write_blocked, _provider_instance_label

    merged: dict[tuple[str, str], dict[str, Any]] = {}

    for provider in sync_provider_names(upper=True):
        ops = load_sync_ops(provider)
        if not ops:
            continue

        try:
            supported = dict(ops.features() or {})
        except Exception:
            supported = {}

        history_ok = bool(supported.get("history"))
        ratings_ok = bool(supported.get("ratings"))
        watchlist_ok = bool(supported.get("watchlist"))
        collection_ok = bool(supported.get("collection")) and _feature_write_blocked(ops, "collection", "") != "read_only"
        if not history_ok and not ratings_ok and not watchlist_ok and not collection_ok:
            continue

        try:
            instances = filter_instances_for_user(cfg, user, provider, list_instance_ids(cfg, provider))
        except Exception:
            instances = filter_instances_for_user(cfg, user, provider, ["default"])

        for raw_instance in instances:
            instance = normalize_instance_id(raw_instance)
            cfg_view = build_provider_config_view(cfg, provider, instance)
            try:
                configured = bool(ops.is_configured(cfg_view))
            except Exception:
                configured = False
            if not configured:
                continue

            label = provider.title()
            try:
                label = str(ops.label() or label)
            except Exception:
                pass

            instance_label = _provider_instance_label(cfg, provider, instance)
            merged[(provider, instance)] = {
                "provider": provider,
                "instance": instance,
                "label": label,
                "instance_label": instance_label,
                "display": label if instance == "default" else f"{label} · {instance_label}",
                "history_enabled": history_ok,
                "ratings_enabled": ratings_ok,
                "rating_scale": rating_scale(provider, cfg_view) if ratings_ok else None,
                "watchlist_enabled": watchlist_ok,
                "collection_enabled": collection_ok,
                "episode_list": history_ok and feature_flag(ops, "history", "episode_list"),
                "media_server": adapter_flag(ops, "library_presence"),
                "rewatch_write": history_ok and history_rewatch_supported(provider, ops, "write"),
                "first_watch_wipes": history_ok and feature_flag(ops, "history", "first_watch_wipes_movie"),
                "watchlist_excludes_watched": watchlist_ok and feature_flag(ops, "watchlist", "excludes_watched"),
                "rating_marks_watched": ratings_ok and feature_flag(ops, "ratings", "marks_watched_movie"),
            }

    out = [v for v in merged.values() if bool(v.get("history_enabled") or v.get("watchlist_enabled") or v.get("collection_enabled"))]
    out.sort(key=lambda item: (str(item.get("label") or "").lower(), str(item.get("instance") or "")))
    return out


def _manual_title_is_anime(cfg: dict[str, Any], media_type: str, tmdb_id: Any) -> bool | None:
    from cw_platform.anime_mapping.service import AnimeMappingService, show_is_anime

    try:
        service = AnimeMappingService(cfg)
        if not service.ready():
            return None
        ids = service.enrich_ids({"tmdb": tmdb_id}, media_type=media_type).get("ids") or {}
        if any(ids.get(key) for key in ("anilist", "mal", "kitsu")):
            return True
        return _normalize_media_type(media_type) == "show" and (
            show_is_anime(service.release_tag, {"tmdb": tmdb_id})
            or show_is_anime(service.release_tag, _manual_external_ids("show", tmdb_id)))
    except Exception:
        return None


def _anime_show_ids(cfg: dict[str, Any], tmdb_id: Any) -> dict[str, Any]:
    from cw_platform.anime_mapping.service import AnimeMappingService

    try:
        return AnimeMappingService(cfg).enrich_ids(_manual_external_ids("show", tmdb_id), media_type="show").get("ids") or {}
    except Exception:
        return {}


def _title_targets(
    cfg: dict[str, Any],
    rows: list[dict[str, Any]],
    request: Request | None,
    *,
    media_type: str = "",
    tmdb_id: Any = None,
    user_profile: str = "",
) -> list[dict[str, Any]]:
    from .editorAPI import _feature_write_blocked, _pair_instances, _profile_instances, _viewer_profile

    paired = {feature: _pair_instances(cfg, feature) for feature in FEATURE_FLAGS}
    profile = _viewer_profile(cfg, request, user_profile)
    owned = _profile_instances(cfg, profile) if profile else None
    anime = _manual_title_is_anime(cfg, media_type, tmdb_id) if tmdb_id not in (None, "") else None
    show_ids: dict[str, Any] | None = None
    out: list[dict[str, Any]] = []
    for row in rows:
        provider = str(row.get("provider") or "").upper()
        instance = normalize_instance_id(row.get("instance") or "default")
        if owned is not None and (provider, instance) not in owned:
            continue
        if owned is None and user_profiles_for_instance(cfg, provider, instance):
            continue
        ops = load_sync_ops(provider)
        if anime is False and adapter_flag(ops, "anime_only"):
            continue
        allowed = dict(row)
        for feature, flag in FEATURE_FLAGS.items():
            if allowed.get(flag) and (not ops or _feature_write_blocked(ops, feature, media_type)):
                allowed[flag] = False
        if media_type == "show" and row.get("history_enabled"):
            allowed["history_whole_show"] = bool(allowed.get("history_enabled"))
            allowed["history_episodes"] = bool(ops) and not _feature_write_blocked(ops, "history", "episode")
            allowed["history_enabled"] = allowed["history_whole_show"] or allowed["history_episodes"]
        if media_type == "show" and row.get("ratings_enabled") and ops:
            types = {kind: not _feature_write_blocked(ops, "ratings", kind) for kind in RATING_TYPES}
            allowed["ratings_types"] = types
            allowed["ratings_enabled"] = any(types.values())
        native = _capability_text(ops, "native_show_id")
        if native and anime and media_type == "show":
            if show_ids is None:
                show_ids = _anime_show_ids(cfg, tmdb_id)
            if not show_ids.get(native):
                allowed["ratings_enabled"] = allowed["watchlist_enabled"] = False
        if allowed.get("history_enabled") and ops:
            allowed["undated_write"] = bool(unknown_date_capabilities(ops)["write"])
            allowed["dated_write"] = watch_date_write(ops, media_type)
        allowed["in_pair"] = {ACTION_KEYS[feature]: (provider, instance) in paired[feature] for feature in FEATURE_FLAGS}
        if any(allowed.get(flag) for flag in FEATURE_FLAGS.values()):
            out.append(allowed)
    return out


def _rewatch_targets(value: Any) -> dict[tuple[str, str], set[tuple[int, int]]]:
    out: dict[tuple[str, str], set[tuple[int, int]]] = {}
    for raw in value if isinstance(value, list) else []:
        entry = raw if isinstance(raw, dict) else {"target": raw}
        episodes = entry.get("episodes")
        rows = episodes if isinstance(episodes, list) else []
        out[_split_source(entry.get("target"))] = {
            (season, episode)
            for row in rows if isinstance(row, dict)
            for season, episode in [(_int_or_none(row.get("season")), _int_or_none(row.get("episode")))]
            if season is not None and episode is not None
        }
    return out


def _remember_sent(provider: str, instance: str, feature: str, items: list[dict[str, Any]], res: dict[str, Any], *, rewatch: bool = False) -> None:
    from .editorAPI import remember_sent_items
    from services.editor_removal import forget_live_reads

    try:
        forget_live_reads(provider, instance, feature)
        remember_sent_items(provider, instance, cast(Any, feature), items, res, rewatch=rewatch)
    except Exception:
        _LOG.exception("manual %s state update failed for %s:%s", feature, provider, instance)


@router.get("/providers")
def api_manual_providers(
    media_type: str = Query("", max_length=20),
    tmdb: str = Query("", max_length=20),
    user_profile: str = Query("", max_length=120),
    request: Request = cast(Request, None),
) -> JSONResponse:
    from cw_platform.config_base import load_config
    from services.request_servers import service as downloads

    cfg = load_config() or {}
    user = request_user(request)
    kind = _normalize_media_type(media_type) if media_type else ""
    rows = _title_targets(
        cfg,
        _manual_history_targets(cfg, user),
        request,
        media_type=kind,
        tmdb_id=tmdb,
        user_profile=user_profile,
    )
    servers = downloads.server_choices(cfg, user, kind, tmdb) if kind and tmdb else []
    return JSONResponse({"ok": True, "providers": rows, "downloads": servers, "download_options": bool(servers) and downloads.is_admin(user), "boot_id": _BOOT_ID}, status_code=200)


@router.get("/episodes")
def api_manual_episodes(
    request: Request,
    tmdb: int = Query(..., ge=1),
    source: str = Query("tmdb", max_length=120),
    season: int | None = Query(None, ge=0),
) -> JSONResponse:
    from cw_platform.config_base import load_config

    cfg = load_config() or {}
    provider, instance = _split_source(source)
    try:
        if not provider:
            if season is not None:
                episodes = _tmdb_season_episodes(tmdb, season)
                if episodes is None:
                    return JSONResponse({"ok": False, "error": "tmdb_unavailable"}, status_code=200)
                return JSONResponse({"ok": True, "source": "tmdb", "season": season, "episodes": episodes})
            seasons = _tmdb_season_list(tmdb)
            if seasons is None:
                return JSONResponse({"ok": False, "error": "tmdb_unavailable"}, status_code=200)
            return JSONResponse({"ok": True, "source": "tmdb", "seasons": seasons})
        allowed = {
            (str(row.get("provider") or "").upper(), normalize_instance_id(row.get("instance") or "default"))
            for row in _manual_history_targets(cfg, request_user(request))
            if row.get("episode_list")
        }
        if (provider, instance) not in allowed:
            return JSONResponse({"ok": False, "error": "episode_list_not_available"}, status_code=400)
        seasons = _provider_episode_list(cfg, provider, instance, tmdb)
        if not seasons:
            return JSONResponse({"ok": False, "error": "episode_list_not_found"}, status_code=200)
        return JSONResponse({"ok": True, "source": f"{provider}:{instance}", "seasons": seasons})
    except Exception:
        _LOG.exception("manual episode list failed for %s", source)
        return JSONResponse({"ok": False, "error": "episode_list_failed"}, status_code=200)


def _saved_request(key: str, fingerprint: str, *, create: bool) -> tuple[_SavedRequest | None, bool]:
    now = time.time()
    with _REQUESTS_LOCK:
        for old, row in list(_REQUESTS.items()):
            if row.done.is_set() and (now - row.created > _REQUEST_TTL or len(_REQUESTS) >= _REQUEST_MAX):
                del _REQUESTS[old]
            else:
                break
        found = _REQUESTS.get(key)
        if found is not None or not create:
            return found, False
        _REQUESTS[key] = _SavedRequest(fingerprint)
        return _REQUESTS[key], True


@router.post("/watched")
def api_manual_watched(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> JSONResponse:
    from services import action_jobs

    started = action_jobs.start(request, payload, lambda body: api_manual_watched(body, request), stale_views=True, audit="manual_entry")
    if started is not None:
        return JSONResponse(started)
    request_id = str(payload.get("request_id") or "").strip()[:80]
    if not request_id:
        return _manual_watched(payload, request)
    user = request_user(request) or {}
    key = f"{user.get('id') or user.get('username') or ''}|{request_id}"
    body = {name: value for name, value in payload.items() if name not in {"retry", "retry_age", "boot_id"}}
    fingerprint = hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()
    age = payload.get("retry_age")
    recent = isinstance(age, (int, float)) and 0 <= age < _REQUEST_RETRY
    may_start = payload.get("retry") is not True or (recent and payload.get("boot_id") == _BOOT_ID)
    entry, owner = _saved_request(key, fingerprint, create=may_start)
    if entry is None:
        return JSONResponse({"ok": False, "error": "not_verified"}, status_code=409)
    if not owner:
        if entry.fingerprint != fingerprint:
            return JSONResponse({"ok": False, "error": "request_changed"}, status_code=409)
        if not entry.done.wait(_REQUEST_WAIT):
            return JSONResponse({"ok": False, "error": "still_saving"}, status_code=409)
        return entry.response or JSONResponse({"ok": False, "error": "not_verified"}, status_code=409)
    try:
        entry.response = _manual_watched(payload, request)
        return entry.response
    finally:
        entry.done.set()


def _manual_watched(payload: dict[str, Any], request: Request) -> JSONResponse:
    from cw_platform.config_base import load_config

    cfg = load_config() or {}
    item = payload.get("item") or {}
    selected_targets = payload.get("providers") or []

    media_type = _normalize_media_type(item.get("type") or item.get("media_type"))
    tmdb_id = item.get("tmdb") or item.get("tmdb_id") or (item.get("ids") or {}).get("tmdb")
    title = str(item.get("title") or item.get("name") or "").strip()
    year = item.get("year")

    if tmdb_id in (None, ""):
        return JSONResponse({"ok": False, "error": "missing_tmdb_id"}, status_code=400)
    if not isinstance(selected_targets, list) or not selected_targets:
        return JSONResponse({"ok": False, "error": "missing_providers"}, status_code=400)

    raw_actions = payload.get("actions") or {}
    actions = raw_actions if isinstance(raw_actions, dict) else {}
    do_history = bool(actions.get("history", True))
    do_watchlist = bool(actions.get("watchlist"))
    do_rating = bool(actions.get("rating"))
    rating_rows = _manual_ratings(payload.get("ratings")) if media_type == "show" else []
    if rating_rows is None:
        return JSONResponse({"ok": False, "error": "invalid_ratings"}, status_code=400)
    do_collection = bool(actions.get("collection"))
    if not (do_history or do_watchlist or do_rating or do_collection):
        return JSONResponse({"ok": False, "error": "missing_actions"}, status_code=400)

    raw_episodes = payload.get("episodes")
    episodes = _manual_episodes(raw_episodes) if media_type == "show" and do_history else []
    if raw_episodes and media_type == "show" and do_history and not episodes:
        return JSONResponse({"ok": False, "error": "invalid_episodes"}, status_code=400)
    if len(episodes) > MANUAL_EPISODES_MAX:
        return JSONResponse({"ok": False, "error": "too_many_episodes"}, status_code=400)
    if not all(_manual_episode_date_ok(row) for row in episodes):
        return JSONResponse({"ok": False, "error": "invalid_episode_dates"}, status_code=400)
    shared_rows = [row for row in episodes if "date_mode" not in row]
    source_provider, source_instance = _split_source(payload.get("episode_source"))
    if episodes and source_provider:
        picked = {
            (str(raw.get("provider") or "").strip().upper(), normalize_instance_id(raw.get("instance") or raw.get("provider_instance") or "default"))
            for raw in selected_targets
            if isinstance(raw, dict)
        }
        if picked != {(source_provider, source_instance)}:
            return JSONResponse({"ok": False, "error": "episode_source_mismatch"}, status_code=400)

    date_mode = str(payload.get("date_mode") or "today").strip().lower()
    unaired = [row for row in episodes if row.get("date_mode", date_mode) == "release" and row["air_date"] and not _not_future(_iso_noon_utc(row["air_date"]))]
    if unaired:
        if len(unaired) == len(episodes):
            return JSONResponse({"ok": False, "error": "episodes_not_aired"}, status_code=400)
        episodes = [row for row in episodes if row not in unaired]
        shared_rows = [row for row in shared_rows if row not in unaired]
    if episodes and not shared_rows and not do_collection:
        date_mode = "today"
    range_times: list[str] | None = None
    undated = date_mode == "none"
    if undated and do_history and media_type == "show" and not episodes:
        return JSONResponse({"ok": False, "error": "undated_needs_episodes"}, status_code=400)
    if undated:
        watched_at, dt_error = _manual_watched_at(cfg, media_type, tmdb_id, "today", None)
    elif date_mode == "same" or (date_mode == "custom" and payload.get("watched_at")):
        watched_at, dt_error = _manual_exact_time(payload.get("watched_at"))
    elif date_mode == "range":
        range_times = _manual_range_times(payload.get("watched_on"), payload.get("watched_until"), max(1, len(shared_rows))) if episodes else None
        if not range_times:
            return JSONResponse({"ok": False, "error": "invalid_date_range"}, status_code=400)
        watched_at, dt_error = range_times[0], None
    else:
        watched_at, dt_error = _manual_watched_at(
            cfg,
            media_type,
            tmdb_id,
            date_mode,
            payload.get("watched_on"),
        )
    if not watched_at and episodes and dt_error == "release_date_unavailable" and all(row["air_date"] for row in shared_rows or episodes):
        watched_at = _iso_noon_utc(min(row["air_date"] for row in shared_rows or episodes))
    if not watched_at:
        return JSONResponse({"ok": False, "error": dt_error or "invalid_watched_date"}, status_code=400)

    raw_rating = payload.get("rating")
    rating = _manual_rating(raw_rating)
    if do_rating and rating is None and not rating_rows:
        return JSONResponse({"ok": False, "error": "missing_rating"}, status_code=400)
    if raw_rating not in (None, "") and rating is None:
        return JSONResponse({"ok": False, "error": "invalid_rating"}, status_code=400)

    available = _title_targets(
        cfg,
        _manual_history_targets(cfg, request_user(request)),
        request,
        media_type=media_type,
        tmdb_id=tmdb_id,
        user_profile=str(payload.get("user_profile") or ""),
    )
    target_map = {
        (str(it.get("provider") or "").upper(), normalize_instance_id(it.get("instance") or "default")): it
        for it in available
    }

    if do_rating:
        rejected = []
        for raw in selected_targets:
            if not isinstance(raw, dict):
                continue
            provider = str(raw.get("provider") or "").strip().upper()
            instance = normalize_instance_id(raw.get("instance") or raw.get("provider_instance") or "default")
            target = target_map.get((provider, instance))
            if not target or not target.get("ratings_enabled") or "rating" not in _target_actions(raw):
                continue
            cfg_view = build_provider_config_view(cfg, provider, instance)
            types = target.get("ratings_types") or {"show": True}
            values = [rating] if rating is not None and (media_type != "show" or types.get("show")) else []
            values += [row["rating"] for row in rating_rows if types.get("season" if row["episode"] is None else "episode")]
            if not all(rating_supported(provider, value, cfg_view) for value in values):
                rejected.append({"provider": provider, "instance": instance, "ok": False,
                                 "rating": {"ok": False, "error": "unsupported_rating", "rating_scale": rating_scale(provider, cfg_view)}})
        if rejected:
            return JSONResponse({"ok": False, "error": "unsupported_rating", "results": rejected})

    ids = _manual_external_ids(media_type, tmdb_id)
    item_payload: dict[str, Any] = {
        "type": media_type,
        "title": title,
        "ids": ids,
        "watched_at": watched_at,
    }
    if year not in (None, ""):
        item_payload["year"] = year

    now = _manual_watched_at(cfg, media_type, tmdb_id, "today", None)[0] or watched_at
    shared_times = iter(range_times or [])
    history_items: list[dict[str, Any]] = []
    for row in episodes:
        if "date_mode" in row:
            row_time = _manual_episode_time(row, now)
        elif range_times:
            row_time = next(shared_times)
        else:
            row_time = (_not_future(_iso_noon_utc(row["air_date"])) or now) if date_mode == "release" and row["air_date"] else watched_at
        item = _manual_episode_item(item_payload, row, row_time)
        history_items.append(unknown_watch(item) if row.get("date_mode", date_mode) == "none" else item)
    if not episodes:
        history_items = [unknown_watch(item_payload) if undated else item_payload]
    dated_items = [row for row in history_items if row.get("watched_at")]
    undated_items = [row for row in history_items if not row.get("watched_at")]

    collection_payload = dict(item_payload)
    collection_payload.pop("watched_at", None)
    collection_payload["collected_at"] = watched_at

    rewatch_map = _rewatch_targets(payload.get("rewatch"))
    picks: dict[tuple[str, str], dict[str, Any]] = {}
    for raw in selected_targets:
        if isinstance(raw, dict):
            identity = (str(raw.get("provider") or "").strip().upper(), normalize_instance_id(raw.get("instance") or raw.get("provider_instance") or "default"))
            picks.setdefault(identity, raw)
    shared = (item_payload, collection_payload, dated_items, undated_items)

    def send_to(identity: tuple[str, str]) -> dict[str, Any]:
        provider, instance = identity
        raw = picks[identity]
        target = target_map.get(identity)
        item_payload, collection_payload, dated_items, undated_items = copy.deepcopy(shared)
        wanted = _target_actions(raw)
        run_history = do_history and "history" in wanted
        run_watchlist = do_watchlist and "watchlist" in wanted
        run_rating = do_rating and "rating" in wanted
        run_collection = do_collection and "collection" in wanted
        outcome = {name: "failed" for name, run in (("history", run_history), ("rating", run_rating), ("watchlist", run_watchlist), ("collection", run_collection)) if run}
        if not target:
            return {"provider": provider, "instance": instance, "ok": False, "error": "provider_not_allowed", "outcome": outcome}

        ops = load_sync_ops(provider)
        if not ops:
            return {"provider": provider, "instance": instance, "ok": False, "error": "provider_unavailable", "outcome": outcome}

        cfg_view = build_provider_config_view(cfg, provider, instance)
        history_res: dict[str, Any] | None = None
        history_skipped: str | None = None
        history_allowed = bool(target.get("history_enabled")) and target.get("history_episodes" if episodes else "history_whole_show") is not False
        watched = rewatch_map.get((provider, instance)) if run_history else None

        tracker_changes: dict[tuple[str, str], str] = {}
        target_ops: Any = ops

        def send(send_view: Mapping[str, Any], rows: list[dict[str, Any]], feature: str) -> Any:
            with record_changes(tracker_changes), single_write(feature == "history"), manual_mode.manual(provider, instance, feature):
                return target_ops.add(send_view, rows, feature=feature)

        def is_watched(row: dict[str, Any]) -> bool:
            return watched is not None and (not watched or (row.get("season"), row.get("episode")) in watched)

        rewatch = bool(dated_items) and watched is not None and history_rewatch_supported(provider, ops, "write")
        dated_rows = dated_items if rewatch else [row for row in dated_items if not is_watched(row)]
        undated_rows = [row for row in undated_items if not is_watched(row)]
        undated_skipped: list[Any] = []
        if undated_rows and run_history and history_allowed:
            undated_rows, undated_skipped = split_unknown_dates("history", ops, undated_rows, provider=provider, instance=instance)
        if undated_skipped and not dated_rows and not undated_rows:
            history_skipped = "undated_not_supported"
        if run_history and history_allowed and not dated_rows and not undated_rows:
            history_skipped = history_skipped or "rewatch_not_supported"
        elif run_history and history_allowed:
            from .editorAPI import _rewatch_send_item

            batches = [(dated_rows, True), (undated_rows, False)] if rewatch else [(dated_rows + undated_rows, False)]
            sent: list[dict[str, Any]] = []
            for rows, as_rewatch in batches:
                if not rows:
                    continue
                send_cfg = config_with_history_rewatches(cfg_view, True) if as_rewatch else cfg_view
                send_items = [_rewatch_send_item(row) if is_watched(row) else row for row in rows]
                try:
                    hr = send(send_cfg, send_items, "history")
                    batch_res = dict(hr) if isinstance(hr, dict) else {"ok": bool(hr)}
                    _remember_sent(provider, instance, "history", send_items, batch_res, rewatch=as_rewatch)
                except Exception:
                    _LOG.exception("manual history add failed for %s:%s", provider, instance)
                    batch_res = {"ok": False, "error": "history_add_failed"}
                sent.append(batch_res)
            history_res = _merge_send_results(sent)
        elif run_history:
            history_skipped = "history_not_supported"

        watchlist_res: dict[str, Any] | None = None
        watchlist_skipped: str | None = None
        if run_watchlist:
            if feature_flag(ops, "watchlist", "excludes_watched") and ((history_res is not None and _send_confirmed(history_res)) or _has_saved_record("history", provider, instance, item_payload)):
                watchlist_skipped = "watched_off_watchlist"
            elif bool(target.get("watchlist_enabled")):
                try:
                    wr = send(cfg_view, [item_payload], "watchlist")
                    watchlist_res = dict(wr) if isinstance(wr, dict) else {"ok": bool(wr)}
                    _remember_sent(provider, instance, "watchlist", [item_payload], watchlist_res)
                except Exception:
                    _LOG.exception("manual watchlist add failed for %s:%s", provider, instance)
                    watchlist_res = {"ok": False, "error": "watchlist_add_failed"}
            else:
                watchlist_skipped = "watchlist_not_supported"

        rating_res: dict[str, Any] | None = None
        rating_skipped: str | None = None
        rating_types_skipped: list[str] = []
        if run_rating:
            if bool(target.get("ratings_enabled")):
                types = target.get("ratings_types") or {"show": True}
                rated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if _has_saved_record("ratings", provider, instance, item_payload) else watched_at
                rating_items: list[dict[str, Any]] = []
                if rating is not None and (media_type != "show" or types.get("show")):
                    rating_payload = dict(item_payload)
                    rating_payload.pop("watched_at", None)
                    rating_payload["rating"] = rating
                    rating_payload["rated_at"] = rated_at
                    rating_items.append(rating_payload)
                elif rating is not None:
                    rating_types_skipped.append("show")
                child_items, child_skipped = _manual_rating_items(item_payload, rating_rows, rated_at, types)
                rating_items.extend(child_items)
                rating_types_skipped.extend(child_skipped)
                if rating_items:
                    try:
                        rr = send(cfg_view, rating_items, "ratings")
                        rating_res = dict(rr) if isinstance(rr, dict) else {"ok": bool(rr)}
                        _remember_sent(provider, instance, "ratings", rating_items, rating_res)
                    except Exception:
                        _LOG.exception("manual rating add failed for %s:%s", provider, instance)
                        rating_res = {"ok": False, "error": "rating_add_failed"}
                else:
                    rating_skipped = "ratings_not_supported"
            else:
                rating_skipped = "ratings_not_supported"

        collection_res: dict[str, Any] | None = None
        collection_skipped: str | None = None
        if run_collection:
            if bool(target.get("collection_enabled")):
                try:
                    cr = send(cfg_view, [collection_payload], "collection")
                    collection_res = dict(cr) if isinstance(cr, dict) else {"ok": bool(cr)}
                    _remember_sent(provider, instance, "collection", [collection_payload], collection_res)
                except Exception:
                    _LOG.exception("manual collection add failed for %s:%s", provider, instance)
                    collection_res = {"ok": False, "error": "collection_add_failed"}
            else:
                collection_skipped = "collection_not_supported"

        history_ok = bool(history_skipped) or _send_confirmed(history_res)
        watchlist_ok = bool(watchlist_skipped) or _send_confirmed(watchlist_res)
        rating_ok = bool(rating_skipped) or _send_confirmed(rating_res)
        collection_ok = bool(collection_skipped) or _send_confirmed(collection_res)
        ok = history_ok and watchlist_ok and rating_ok and collection_ok

        for name, passed in (("history", history_ok), ("rating", rating_ok), ("watchlist", watchlist_ok), ("collection", collection_ok)):
            if name in outcome:
                outcome[name] = "saved" if passed else "unsure" if name == "history" else "failed"

        entry: dict[str, Any] = {"provider": provider, "instance": instance, "ok": ok, "outcome": outcome}
        if history_res is not None:
            entry["history"] = history_res
        if history_skipped:
            entry["history_skipped"] = history_skipped
        if undated_skipped and episodes:
            entry["history_undated_skipped"] = [{"season": row.get("season"), "episode": row.get("episode")} for row, _reason in undated_skipped]
        if watchlist_res is not None:
            entry["watchlist"] = watchlist_res
        if watchlist_skipped:
            entry["watchlist_skipped"] = watchlist_skipped
        if rating_res is not None:
            entry["rating"] = rating_res
        if rating_skipped:
            entry["rating_skipped"] = rating_skipped
        if rating_types_skipped:
            entry["rating_skipped_types"] = sorted(set(rating_types_skipped))
        if collection_res is not None:
            entry["collection"] = collection_res
        if collection_skipped:
            entry["collection_skipped"] = collection_skipped
        if tracker_changes:
            entry["changes"] = list(tracker_changes.values())
        return entry

    from services.editor_removal import _by_account

    results = _by_account(list(picks), send_to)
    success_count = sum(1 for entry in results if entry.get("ok"))

    return JSONResponse(
        {
            "ok": success_count > 0 and all(bool(it.get("ok")) for it in results),
            "watched_at": watched_at,
            "episodes": len(episodes),
            "skipped_unaired": [{"season": row["season"], "episode": row["episode"]} for row in unaired],
            "results": results,
        },
        status_code=200,
    )
