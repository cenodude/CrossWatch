# /services/playback_progress/service.py
# CrossWatch - Playback Progress Service
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import json
import math
import re
import threading
import time
from collections import Counter
from dataclasses import replace
from concurrent.futures import Future, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Mapping, cast

from _logging import log as BASE_LOG
from cw_platform.config_base import load_config, save_config
from cw_platform.event_archive.query import SAVED_ID, latest_completed_watches
from cw_platform.profile_preferences import display_timezone
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.orchestrator._progress_completion import progress_caps_from_ops, progress_write_completion_policy
from cw_platform.provider_instances import build_provider_config_view, get_instance_block, get_provider_block, list_instance_ids, normalize_instance_id, list_user_profiles
from providers.sync._mod_common import single_write

from .adapters.base import PlaybackProgressAdapter, configured_label
from .adapters.crosswatch import CrossWatchPlaybackAdapter
from .adapters.flicklist import FlickListPlaybackAdapter
from .adapters.floppy import FloppyPlaybackAdapter
from .adapters.media_servers import EmbyPlaybackAdapter, JellyfinPlaybackAdapter, KodiPlaybackAdapter, PlexPlaybackAdapter
from .adapters.mdblist import MDBListPlaybackAdapter
from .adapters.nuvio import NuvioPlaybackAdapter
from .adapters.publicmetadb import PublicMetaDBPlaybackAdapter
from .adapters.punchplay import PunchPlayPlaybackAdapter
from .adapters.scrob import ScrobPlaybackAdapter
from .adapters.silo import SiloPlaybackAdapter
from .adapters.tofa import TofaPlaybackAdapter
from .adapters.simkl import SimklPlaybackAdapter
from .adapters.stremio import StremioPlaybackAdapter
from .adapters.trakt import TraktPlaybackAdapter
from .adapters.wetrakr import WeTrakrPlaybackAdapter
from .adapters.movieparadise import MovieParadisePlaybackAdapter
from .adapters.bingebase import BingeBasePlaybackAdapter
from .models import PlaybackActionResult, PlaybackCapabilities, PlaybackListResult, clean_mapping, utc_now_iso


LOG = BASE_LOG.child("PLAYBACK")
CACHE_TTL_SECONDS = 300.0
SNAPSHOT_RETENTION_SECONDS = 24 * 60 * 60
MAX_WORKERS = 6
FIRST_RESPONSE_SECONDS = 2.5
PHASE1_PROVIDERS = ("crosswatch", "trakt", "simkl", "mdblist", "publicmetadb", "wetrakr", "movieparadise", "bingebase", "punchplay", "flicklist", "plex", "emby", "jellyfin", "nuvio", "kodi", "stremio", "floppy", "scrob", "silo", "tofa")
SORT_VALUES = {"last_updated", "progress_high", "progress_low", "remaining_time", "rating_high", "title", "provider"}
LIVE_MEDIA_PROVIDERS = {"plex", "emby", "jellyfin", "kodi"}
LIVE_ACTIVE_STATES = {"playing", "paused", "buffering"}
LIVE_MAX_AGE_SECONDS = 10 * 60
CANONICAL_TMDB_RE = re.compile(r"^tmdb:(\d+)(?:#|$)", re.I)
EDITABLE_PROGRESS_MIN_PERCENT = 2.0
EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE = 100.0
GROUP_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mdblist", "wetrakr")


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return cast(Mapping[str, Any], value) if isinstance(value, Mapping) else {}


def _group_text(value: Any) -> str:
    return " ".join(str(value or "").strip().lower().split())


def _group_number(value: Any) -> str:
    if value is None or value == "":
        return ""
    try:
        return str(int(value))
    except Exception:
        return str(value).strip().lower()


def _group_id_value(provider: str, value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if provider == "imdb" and text.isdigit():
        text = f"tt{text}"
    return text.lower()


def _canonical_id_pair(value: Any) -> tuple[str, str] | None:
    text = str(value or "").strip()
    if not text or text.lower().startswith("unknown:"):
        return None
    base = text.split("#", 1)[0].strip()
    if ":" not in base:
        return None
    provider, ident = base.split(":", 1)
    provider = provider.strip().lower()
    ident = _group_id_value(provider, ident)
    if provider not in GROUP_ID_KEYS or not ident:
        return None
    return provider, ident


def _record_movie_id_aliases(item: Mapping[str, Any]) -> list[str]:
    ids = _as_mapping(item.get("ids"))
    aliases: list[str] = []
    canonical = _canonical_id_pair(item.get("canonical_key"))
    if canonical:
        aliases.append(f"{canonical[0]}:{canonical[1]}")
    for provider in GROUP_ID_KEYS:
        value = ids.get(provider) or item.get(provider)
        ident = _group_id_value(provider, value)
        if ident:
            aliases.append(f"{provider}:{ident}")
    return list(dict.fromkeys(aliases))


def _record_show_id_aliases(item: Mapping[str, Any]) -> list[str]:
    aliases: list[str] = []
    canonical = _canonical_id_pair(item.get("canonical_key"))
    if canonical:
        aliases.append(f"{canonical[0]}:{canonical[1]}")
    show_ids = _show_ids_for_artwork(item)
    for provider in GROUP_ID_KEYS:
        value = show_ids.get(provider)
        ident = _group_id_value(provider, value)
        if ident:
            aliases.append(f"{provider}:{ident}")
    return list(dict.fromkeys(aliases))


def _saved_id_aliases(item: Mapping[str, Any]) -> list[str]:
    if _group_text(item.get("media_type")) not in {"episode", "anime_episode"}:
        return [f"{SAVED_ID}{key}" for key in _record_movie_id_aliases(item)]
    show_ids = _show_ids_for_artwork(item)
    return [f"{SAVED_ID}{provider}:{ident}" for provider in GROUP_ID_KEYS if (ident := _group_id_value(provider, show_ids.get(provider)))]


def _without_completed_progress(items: list[dict[str, Any]], saved_ids: list[list[str]] | None = None) -> list[dict[str, Any]]:
    if saved_ids is None:
        saved_ids = [_saved_id_aliases(item) for item in items]
    aliases = [list(dict.fromkeys(_record_movie_id_aliases(item) + _record_show_id_aliases(item) + saved)) for item, saved in zip(items, saved_ids)]
    completed: dict[tuple[str, str, str, str, str, str], int] = {}
    for row in latest_completed_watches([key for keys in aliases for key in keys]):
        media_type = _group_text(row.get("media_type"))
        if media_type == "anime_episode":
            media_type = "episode"
        key = (
            _group_text(row.get("destination_provider")),
            normalize_instance_id(row.get("destination_instance")),
            str(row.get("item_key") or ""),
            media_type,
            _group_number(row.get("season")) if media_type == "episode" else "",
            _group_number(row.get("episode")) if media_type == "episode" else "",
        )
        completed[key] = max(completed.get(key, 0), int(row["completed_at"]))
    retained = []
    for item, keys in zip(items, aliases):
        media_type = _group_text(item.get("media_type"))
        if media_type == "anime_episode":
            media_type = "episode"
        provider = _group_text(item.get("provider"))
        instance = normalize_instance_id(item.get("instance_id"))
        season = _group_number(item.get("season")) if media_type == "episode" else ""
        episode = _group_number(item.get("episode")) if media_type == "episode" else ""
        last_completed = max((completed.get((provider, instance, key, media_type, season, episode), 0) for key in keys), default=0)
        updated = _record_time_value(item)
        if not last_completed or not updated or int(updated) > last_completed:
            retained.append(item)
    return retained


def _live_source_provider(value: Any) -> str:
    source = str(value or "").strip().lower()
    return {
        "plextrakt": "plex",
        "embytrakt": "emby",
        "jellyfintrakt": "jellyfin",
    }.get(source, source)


def _live_show_ids(ids: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in ids.items():
        text = str(key or "").strip().lower()
        if not text.endswith("_show") or value in (None, ""):
            continue
        out[text[:-5]] = value
    return out


def _live_item(stream: Mapping[str, Any]) -> dict[str, Any]:
    ids_value = stream.get("ids")
    ids: Mapping[str, Any] = cast(Mapping[str, Any], ids_value) if isinstance(ids_value, Mapping) else {}
    media_type = str(stream.get("media_type") or stream.get("type") or "").strip().lower()
    typ = "episode" if media_type in {"episode", "anime_episode"} else "movie"
    show_ids = _live_show_ids(ids)
    item: dict[str, Any] = {
        "type": typ,
        "title": stream.get("title"),
        "year": stream.get("year"),
        "season": stream.get("season"),
        "episode": stream.get("episode"),
        "ids": {str(k): v for k, v in ids.items() if not str(k).lower().endswith("_show")},
    }
    if show_ids:
        item["show_ids"] = show_ids
    return id_minimal(item)


def _title_key(value: Any) -> str:
    return " ".join(str(value or "").strip().lower().split())


def _live_match_keys(item: Mapping[str, Any]) -> set[str]:
    keys: set[str] = set()
    ck = str(item.get("canonical_key") or "").strip().lower()
    if not ck:
        try:
            ck = canonical_key(item).strip().lower()
        except Exception:
            ck = ""
    if ck and not ck.startswith("unknown:"):
        keys.add(f"key:{ck}")

    media_type = str(item.get("media_type") or item.get("type") or "").strip().lower()
    typ = "movie" if media_type == "movie" else "episode"
    title = _title_key(item.get("title"))
    series = _title_key(item.get("series_title"))
    season = _group_number(item.get("season"))
    episode = _group_number(item.get("episode"))
    year = _group_number(item.get("year"))
    if typ == "movie" and title:
        keys.add(f"live:movie:{title}:{year}")
    elif typ == "episode" and season and episode:
        for name in {series, title}:
            if name:
                keys.add(f"live:episode:{name}:{season}:{episode}")
    return {key for key in keys if key}


def _live_stream_keys(stream: Mapping[str, Any]) -> set[str]:
    return _live_match_keys(_live_item(stream))


def _live_progress_percent(stream: Mapping[str, Any]) -> float | None:
    raw = stream.get("progress")
    if raw in (None, ""):
        return None
    try:
        value = float(raw)
    except Exception:
        return None
    return round(max(0.0, min(100.0, value)), 3) if math.isfinite(value) else None


def _live_remaining_seconds(stream: Mapping[str, Any], progress_percent: float | None) -> int | None:
    raw = stream.get("duration_ms")
    if raw in (None, ""):
        return None
    try:
        duration_ms = float(raw)
    except Exception:
        return None
    if not math.isfinite(duration_ms) or duration_ms <= 0 or progress_percent is None:
        return None
    remaining = int(round((duration_ms / 1000.0) * max(0.0, 100.0 - min(progress_percent, 100.0)) / 100.0))
    return remaining if remaining > 0 else None


def _live_rank(stream: Mapping[str, Any]) -> tuple[int, int]:
    state = str(stream.get("state") or "").strip().lower()
    rank = 0 if state == "playing" else 1 if state == "buffering" else 2 if state == "paused" else 3
    try:
        updated = int(stream.get("updated") or 0)
    except Exception:
        updated = 0
    return (rank, -updated)


def _currently_watching_state() -> Any:
    try:
        from providers.scrobble.currently_watching import load_state

        return load_state()
    except Exception:
        return None


def _load_live_streams(now: int | None = None) -> list[dict[str, Any]]:
    data = _currently_watching_state()
    if data is None:
        return []
    if not isinstance(data, Mapping) or int(data.get("v") or 0) != 2 or not isinstance(data.get("streams"), Mapping):
        return []
    now_sec = int(now if now is not None else time.time())
    out: list[dict[str, Any]] = []
    for value in data.get("streams", {}).values():
        if not isinstance(value, Mapping):
            continue
        state = str(value.get("state") or "").strip().lower()
        provider = _live_source_provider(value.get("source"))
        try:
            updated = int(value.get("updated") or 0)
        except Exception:
            updated = 0
        if provider not in LIVE_MEDIA_PROVIDERS or state not in LIVE_ACTIVE_STATES:
            continue
        if updated and now_sec - updated > LIVE_MAX_AGE_SECONDS:
            continue
        stream = dict(value)
        stream["_live_provider"] = provider
        stream["_live_instance_id"] = normalize_instance_id(value.get("provider_instance")) if value.get("provider_instance") else ""
        out.append(stream)
    out.sort(key=_live_rank)
    return out


def _apply_live_overlay(item: dict[str, Any], stream: Mapping[str, Any]) -> None:
    progress = _live_progress_percent(stream)
    remaining = _live_remaining_seconds(stream, progress)
    provider = str(stream.get("_live_provider") or _live_source_provider(stream.get("source")) or "").strip().lower()
    instance_id = normalize_instance_id(stream.get("_live_instance_id") or stream.get("provider_instance"))
    item["live_session_key"] = json.dumps([provider, instance_id, str(stream.get("session_key") or ""), sorted(_live_stream_keys(stream))], separators=(",", ":"))
    item["live_routes"] = [dict(route) for route in stream.get("routes") or [] if isinstance(route, Mapping)]
    item["live_state"] = str(stream.get("state") or "").strip().lower()
    item["live_source"] = str(stream.get("source") or "").strip()
    item["live_provider"] = provider
    item["live_instance_id"] = instance_id
    item["live_updated"] = int(stream.get("updated") or 0) if str(stream.get("updated") or "").strip() else None
    item["live_started"] = int(stream.get("started") or 0) if str(stream.get("started") or "").strip() else None
    if progress is not None:
        item["live_progress_percent"] = progress
    if remaining is not None:
        item["live_remaining_seconds"] = remaining


def _overlay_live_streams(
    items: list[dict[str, Any]],
    streams: list[dict[str, Any]] | None = None,
    *,
    cfg: Mapping[str, Any] | None = None,
    user_filter: Mapping[str, Any] | None = None,
) -> None:
    if not items:
        return
    live_streams = streams if streams is not None else _load_live_streams()
    if cfg is not None and live_streams:
        from providers.scrobble.playing_routes import attach_playing_routes

        live_streams = [stream for stream in live_streams if _user_filter_allows(user_filter, _live_source_provider(stream.get("source")), stream.get("provider_instance"))]
        attach_playing_routes(live_streams, dict(cfg), {"instances": dict(user_filter)} if user_filter else {})
    if not live_streams:
        return
    by_key: dict[str, list[dict[str, Any]]] = {}
    for stream in live_streams:
        for key in _live_stream_keys(stream):
            by_key.setdefault(key, []).append(stream)
    if not by_key:
        return
    for item in items:
        provider = str(item.get("provider") or "").strip().lower()
        instance_id = normalize_instance_id(item.get("instance_id"))
        candidates: list[dict[str, Any]] = []
        for key in _live_match_keys(item):
            for stream in by_key.get(key, []):
                live_provider = str(stream.get("_live_provider") or _live_source_provider(stream.get("source")) or "").strip().lower()
                live_instance = normalize_instance_id(stream.get("_live_instance_id") or stream.get("provider_instance"))
                endpoints = {(live_provider, live_instance)}
                for route in stream.get("routes") or []:
                    if isinstance(route, Mapping) and route.get("destination"):
                        endpoints.add((str(route["destination"]).strip().lower(), normalize_instance_id(route.get("destination_instance"))))
                if (provider, instance_id) in endpoints:
                    candidates.append(stream)
        if candidates:
            _apply_live_overlay(item, sorted(candidates, key=_live_rank)[0])


def _record_group_keys(item: Mapping[str, Any], scope: str | None = None) -> list[str]:
    keys: list[str] = []
    if item.get("live_session_key"):
        keys.append(f"live:{item['live_session_key']}:{scope or ''}")
    key = str(item.get("canonical_key") or "").strip().lower()
    profile = scope if scope is not None else _group_text(normalize_instance_id(item.get("instance_id")))
    if key and not key.startswith("unknown:"):
        keys.append(f"key:{key}:profile:{profile}")
    media_type = _group_text(item.get("media_type"))
    if media_type == "movie":
        for alias in _record_movie_id_aliases(item):
            keys.append(f"id:movie:{alias}:profile:{profile}")
    elif media_type in {"episode", "anime_episode"}:
        season = _group_number(item.get("season"))
        episode = _group_number(item.get("episode"))
        for alias in _record_show_id_aliases(item):
            keys.append(f"id:episode:{alias}:{season}:{episode}:profile:{profile}")
    title = _group_text(item.get("title"))
    series = _group_text(item.get("series_title"))
    season = _group_number(item.get("season"))
    episode = _group_number(item.get("episode"))
    year = _group_number(item.get("year"))
    if media_type == "movie":
        fallback = f"fallback:movie:{title}:{year}:profile:{profile}"
    else:
        fallback = f"fallback:episode:{series or title}:{season}:{episode}:profile:{profile}"
    if fallback not in keys:
        keys.append(fallback)
    return keys


def _record_time_value(item: Mapping[str, Any]) -> float:
    try:
        live_updated = int(item.get("live_updated") or 0)
    except Exception:
        live_updated = 0
    if live_updated > 0:
        return float(live_updated)
    dt = _parse_iso(item.get("updated_at") or item.get("progress_at"))
    return dt.timestamp() if dt else 0.0


def _record_order_key(item: Mapping[str, Any]) -> tuple[float, int, str, str, str]:
    artwork = int(not _blank_scalar(item.get("poster_url"))) + int(not _blank_scalar(item.get("backdrop_url")))
    return (
        -_record_time_value(item),
        -artwork,
        str(item.get("provider") or "").strip().lower(),
        normalize_instance_id(item.get("instance_id")),
        str(item.get("remote_id") or "").strip(),
    )


def _float_or_none(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        number = float(value)
        return number if math.isfinite(number) else None
    except Exception:
        return None


def _split_session_groups(records: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    sessions: dict[str, list[dict[str, Any]]] = {}
    rest: list[dict[str, Any]] = []
    for record in records:
        session = str(record.get("live_session_key") or "")
        if session:
            sessions.setdefault(session, []).append(record)
        else:
            rest.append(record)
    if len(sessions) <= 1:
        return [records]
    return [*sessions.values(), *([rest] if rest else [])]


def _remaining_seconds(duration_seconds: Any, progress_percent: Any) -> int | None:
    duration = _float_or_none(duration_seconds)
    progress = _float_or_none(progress_percent)
    if duration is None or progress is None or duration <= 0:
        return None
    remaining = int(round(duration * max(0.0, 100.0 - min(progress, 100.0)) / 100.0))
    return remaining if remaining > 0 else None


def _blank_scalar(value: Any) -> bool:
    return value is None or value == ""


def _rating_value(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        rating = float(value)
        return rating if math.isfinite(rating) and rating > 0 else None
    except Exception:
        return None


def _with_remaining_fallback(item: dict[str, Any]) -> dict[str, Any]:
    item["rating"] = _rating_value(item.get("rating"))
    if not _blank_scalar(item.get("remaining_seconds")):
        return item
    remaining = _remaining_seconds(item.get("duration_seconds"), item.get("progress_percent"))
    if remaining is not None:
        item["remaining_seconds"] = remaining
    return item


def _artwork_identity_key(item: Mapping[str, Any]) -> str:
    media_type = _group_text(item.get("media_type") or item.get("type"))
    if media_type == "movie":
        return f"movie:{_group_text(item.get('title'))}:{_group_number(item.get('year'))}"
    if media_type in {"episode", "anime_episode"}:
        series = _group_text(item.get("series_title") or item.get("title"))
        return f"episode:{series}:{_group_number(item.get('season'))}:{_group_number(item.get('episode'))}"
    return ""


def _show_ids_for_artwork(item: Mapping[str, Any]) -> dict[str, Any]:
    meta = _as_mapping(item.get("provider_metadata"))
    show_ids = dict(_as_mapping(meta.get("show_ids")))
    ids = _as_mapping(item.get("ids"))
    for target, keys in {
        "tmdb": ("tmdb_show", "show_tmdb", "series_tmdb"),
        "imdb": ("imdb_show", "show_imdb", "series_imdb"),
        "tvdb": ("tvdb_show", "show_tvdb", "series_tvdb"),
    }.items():
        if not _blank_scalar(show_ids.get(target)):
            continue
        for key in keys:
            value = ids.get(key) or item.get(key)
            if not _blank_scalar(value):
                show_ids[target] = value
                break
    return clean_mapping(show_ids)


def _matches_show_tmdb(item: Mapping[str, Any], wanted: str) -> bool:
    if _group_text(item.get("media_type") or item.get("type")) not in {"episode", "anime_episode"}:
        return False
    return str(_show_ids_for_artwork(item).get("tmdb") or "").strip() == str(wanted or "").strip() != ""


def _artwork_identity_keys(item: Mapping[str, Any]) -> list[str]:
    media_type = _group_text(item.get("media_type") or item.get("type"))
    keys: list[str] = []
    ids = _as_mapping(item.get("ids"))
    if media_type == "movie":
        for provider in ("tmdb", "imdb", "tvdb"):
            value = ids.get(provider)
            if not _blank_scalar(value):
                keys.append(f"movie:{provider}:{_group_text(value)}")
    elif media_type in {"episode", "anime_episode"}:
        season = _group_number(item.get("season"))
        episode = _group_number(item.get("episode"))
        for provider, value in _show_ids_for_artwork(item).items():
            if provider in {"tmdb", "imdb", "tvdb"} and not _blank_scalar(value):
                keys.append(f"episode:{provider}:{_group_text(value)}:{season}:{episode}")
    fallback = _artwork_identity_key(item)
    if fallback:
        keys.append(fallback)
    return list(dict.fromkeys(keys))


def _share_artwork_metadata(items: list[dict[str, Any]]) -> None:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        for key in _artwork_identity_keys(item):
            grouped.setdefault(key, []).append(item)

    seen_groups: set[tuple[int, ...]] = set()
    for records in grouped.values():
        if len(records) < 2:
            continue
        group_key = tuple(sorted(id(record) for record in records))
        if group_key in seen_groups:
            continue
        seen_groups.add(group_key)
        shared_show_ids: dict[str, Any] = {}
        poster = ""
        backdrop = ""
        for record in records:
            for key, value in _show_ids_for_artwork(record).items():
                if not _blank_scalar(value):
                    shared_show_ids.setdefault(key, value)
            if _blank_scalar(poster) and not _blank_scalar(record.get("poster_url")):
                poster = str(record.get("poster_url") or "")
            if _blank_scalar(backdrop) and not _blank_scalar(record.get("backdrop_url")):
                backdrop = str(record.get("backdrop_url") or "")
        for record in records:
            if _blank_scalar(record.get("poster_url")) and poster:
                record["poster_url"] = poster
            if _blank_scalar(record.get("backdrop_url")) and backdrop:
                record["backdrop_url"] = backdrop
            if not shared_show_ids:
                continue
            meta = dict(_as_mapping(record.get("provider_metadata")))
            existing_show_ids = dict(_as_mapping(meta.get("show_ids")))
            merged_show_ids = clean_mapping({**shared_show_ids, **existing_show_ids})
            if merged_show_ids:
                meta["show_ids"] = merged_show_ids
                record["provider_metadata"] = clean_mapping(meta)
            ids = dict(_as_mapping(record.get("ids")))
            if not _blank_scalar(shared_show_ids.get("tmdb")):
                ids.setdefault("tmdb_show", shared_show_ids.get("tmdb"))
            if not _blank_scalar(shared_show_ids.get("imdb")):
                ids.setdefault("imdb_show", shared_show_ids.get("imdb"))
            if not _blank_scalar(shared_show_ids.get("tvdb")):
                ids.setdefault("tvdb_show", shared_show_ids.get("tvdb"))
            record["ids"] = clean_mapping(ids)


def _combine_records(records: list[dict[str, Any]]) -> dict[str, Any]:
    ordered = sorted(records, key=_record_order_key)
    primary = dict(ordered[0])
    live_records = [record for record in ordered if str(record.get("live_state") or "").strip().lower() in LIVE_ACTIVE_STATES]
    if live_records:
        live = sorted(
            live_records,
            key=lambda record: (
                0 if record.get("live_state") == "playing" else 1 if record.get("live_state") == "buffering" else 2,
                -int(record.get("live_updated") or 0),
            ),
        )[0]
        for key in (
            "live_session_key",
            "live_routes",
            "live_state",
            "live_source",
            "live_provider",
            "live_instance_id",
            "live_updated",
            "live_started",
            "live_progress_percent",
            "live_remaining_seconds",
        ):
            if key in live:
                primary[key] = live.get(key)
    if _blank_scalar(primary.get("remaining_seconds")):
        primary["remaining_seconds"] = next((record.get("remaining_seconds") for record in ordered if not _blank_scalar(record.get("remaining_seconds"))), None)
    if _blank_scalar(primary.get("duration_seconds")):
        primary["duration_seconds"] = next((record.get("duration_seconds") for record in ordered if not _blank_scalar(record.get("duration_seconds"))), None)
    artwork_records = sorted(
        records,
        key=lambda record: (
            str(record.get("provider") or "").strip().lower(),
            normalize_instance_id(record.get("instance_id")),
            str(record.get("remote_id") or "").strip(),
        ),
    )
    for field in ("poster_url", "backdrop_url"):
        primary[field] = next((record.get(field) for record in artwork_records if not _blank_scalar(record.get(field))), "")
    merged_ids: dict[str, Any] = {}
    for record in ordered:
        ids = record.get("ids")
        if not isinstance(ids, Mapping):
            continue
        for key, value in ids.items():
            if not _blank_scalar(value):
                merged_ids.setdefault(str(key), value)
    if merged_ids:
        primary["ids"] = merged_ids
    primary_meta_value = primary.get("provider_metadata")
    primary_meta: dict[str, Any] = (
        {str(key): value for key, value in primary_meta_value.items()}
        if isinstance(primary_meta_value, Mapping)
        else {}
    )
    if not isinstance(primary_meta.get("show_ids"), Mapping) or not primary_meta.get("show_ids"):
        for record in ordered:
            meta = record.get("provider_metadata")
            show_ids = meta.get("show_ids") if isinstance(meta, Mapping) else None
            if isinstance(show_ids, Mapping) and show_ids:
                primary_meta["show_ids"] = {str(key): value for key, value in show_ids.items()}
                break
    if primary_meta:
        primary["provider_metadata"] = primary_meta
    ratings = [rating for rating in (_rating_value(record.get("rating")) for record in ordered) if rating is not None]
    if ratings:
        primary["rating"] = max(ratings)
    else:
        primary["rating"] = None
    providers: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for record in ordered:
        provider = str(record.get("provider") or "").strip()
        instance_id = normalize_instance_id(record.get("instance_id"))
        key = (provider, instance_id)
        if key in seen:
            continue
        seen.add(key)
        providers.append(
            {
                "provider": provider,
                "provider_label": str(record.get("provider_label") or provider),
                "instance_id": instance_id,
                "instance_label": str(record.get("instance_label") or record.get("provider_label") or provider),
                "can_remove_progress": bool(record.get("can_remove_progress")),
                "can_mark_watched": bool(record.get("can_mark_watched")),
                "can_update_progress": bool(record.get("can_update_progress")),
                "remote_id": str(record.get("remote_id") or ""),
            }
        )
    primary["records"] = ordered
    primary["providers"] = providers
    primary["provider_count"] = len(providers)
    primary["is_combined"] = len(ordered) > 1
    primary["can_remove_progress"] = any(bool(record.get("can_remove_progress")) for record in ordered)
    primary["can_mark_watched"] = any(bool(record.get("can_mark_watched")) for record in ordered)
    primary["can_update_progress"] = any(bool(record.get("can_update_progress")) for record in ordered)
    combined_id = "|".join(
        sorted(
            f"{str(record.get('provider') or '').strip().lower()}:{normalize_instance_id(record.get('instance_id'))}:{str(record.get('remote_id') or record.get('canonical_key') or '').strip()}"
            for record in ordered
        )
    )
    primary["provider"] = "combined" if len(ordered) > 1 else primary.get("provider")
    primary["instance_id"] = "all" if len(ordered) > 1 else primary.get("instance_id")
    primary["remote_id"] = combined_id if len(ordered) > 1 else primary.get("remote_id")
    return primary


def _record_id_map(item: Mapping[str, Any]) -> dict[str, set[str]]:
    media_type = _group_text(item.get("media_type"))
    if media_type == "movie":
        aliases = _record_movie_id_aliases(item)
    elif media_type in {"episode", "anime_episode"}:
        show_ids = _show_ids_for_artwork(item)
        aliases = [f"{provider}:{ident}" for provider in GROUP_ID_KEYS if (ident := _group_id_value(provider, show_ids.get(provider)))]
    else:
        return {}
    out: dict[str, set[str]] = {}
    for alias in aliases:
        namespace, _, value = alias.partition(":")
        if value:
            out.setdefault(namespace, set()).add(value)
    return out


def _ids_conflict(ids: Mapping[str, set[str]], known: Mapping[str, set[str]]) -> bool:
    return any(namespace in known and not values & known[namespace] for namespace, values in ids.items())


def _group_records(records: list[dict[str, Any]], scopes: Mapping[str, str] | None = None) -> list[dict[str, Any]]:
    identity_groups: dict[str, list[dict[str, Any]]] = {}
    aliases: dict[str, str] = {}
    group_ids: dict[str, dict[str, set[str]]] = {}
    for item in records:
        scope = scopes.get(_profile_key(item.get("provider"), item.get("instance_id")), "unassigned") if scopes is not None else None
        keys = _record_group_keys(item, scope)
        ids = _record_id_map(item)
        group_key = next((aliases[key] for key in keys if not key.startswith("fallback:") and key in aliases), None)
        if group_key is None:
            loose = next((aliases[key] for key in keys if key.startswith("fallback:") and key in aliases), None)
            if loose is not None and not _ids_conflict(ids, group_ids.get(loose, {})):
                group_key = loose
        if group_key is None:
            group_key = keys[0] if keys else "fallback:unknown"
        identity_groups.setdefault(group_key, []).append(item)
        known = group_ids.setdefault(group_key, {})
        for namespace, values in ids.items():
            known.setdefault(namespace, set()).update(values)
        for key in keys:
            if key.startswith("fallback:"):
                aliases.setdefault(key, group_key)
            else:
                aliases[key] = group_key
    return [
        _combine_records(group)
        for identity_group in identity_groups.values()
        for group in _split_session_groups(identity_group)
    ]


def _grouping_scopes(cfg: Mapping[str, Any], specs: list[dict[str, str]], user_filter: Mapping[str, Any] | None) -> dict[str, str]:
    memberships: dict[str, list[str]] = {}
    if not user_filter:
        for profile in list_user_profiles(cfg):
            for provider, instances in (profile.get("instances") or {}).items():
                for instance in instances:
                    memberships.setdefault(_profile_key(provider, instance), []).append(str(profile["id"]))
    return {
        _profile_key(spec["provider"], spec["instance_id"]): "selected" if user_filter else json.dumps(sorted(memberships.get(_profile_key(spec["provider"], spec["instance_id"]), [])))
        for spec in specs
    }


def _grouping_mode(cfg: Mapping[str, Any]) -> str:
    return "separate" if _playback_settings(cfg).get("grouping") == "separate" else "automatic"


def _paused_month(item: Mapping[str, Any], display_tz: str = "UTC") -> str:
    dt = _parse_iso(item.get("updated_at") or item.get("progress_at"))
    return dt.astimezone(display_timezone(display_tz)).strftime("%Y-%m") if dt else ""


def _shelf_group(item: Mapping[str, Any], now: float) -> str:
    if str(item.get("live_state") or "").strip().lower() in {"playing", "buffering"}:
        return "live"
    progress = item.get("live_progress_percent") if item.get("live_progress_percent") is not None else item.get("progress_percent")
    if 0 < float(item.get("remaining_seconds") or 0) <= 600 or float(progress or 0) >= 90:
        return "almost"
    paused = float(item.get("live_updated") or 0)
    if not paused:
        stamp = _parse_iso(item.get("updated_at") or item.get("progress_at"))
        paused = stamp.timestamp() if stamp else 0
    return "forgotten" if paused and now - paused > 30 * 86400 else "progress"


def _playback_summary(rows: list[dict[str, Any]]) -> dict[str, int]:
    stale_before = datetime.now(timezone.utc) - timedelta(days=30)
    summary = {"total": len(rows), "movies": 0, "episodes": 0, "anime": 0, "almost_done": 0, "stale": 0}
    for row in rows:
        media = str(row.get("media_type") or "").lower()
        if media == "movie":
            summary["movies"] += 1
        elif media == "anime_episode":
            summary["anime"] += 1
        elif media:
            summary["episodes"] += 1
        try:
            if row.get("progress_percent") is not None and float(row["progress_percent"]) >= 90:
                summary["almost_done"] += 1
        except (TypeError, ValueError):
            pass
        paused = _parse_iso(row.get("updated_at") or row.get("progress_at"))
        if paused and paused < stale_before:
            summary["stale"] += 1
    return summary


def _duration_seconds_from_record(record: Mapping[str, Any]) -> int | None:
    try:
        duration = record.get("duration_seconds")
        if duration not in (None, ""):
            value = int(float(duration))
            return value if value > 0 else None
    except Exception:
        pass
    meta = _as_mapping(record.get("provider_metadata"))
    for key in ("progress_item", "resume_item"):
        item = _as_mapping(meta.get(key))
        for field in ("duration_ms", "duration"):
            try:
                raw = item.get(field)
                if raw in (None, ""):
                    continue
                value = int(float(raw))
                if value > 0:
                    return max(1, round(value / 1000))
            except Exception:
                continue
    return None


def _progress_edit_max_exclusive(adapter: PlaybackProgressAdapter | None, record: Mapping[str, Any]) -> float:
    ops = getattr(adapter, "ops", None)
    policy = progress_write_completion_policy(progress_caps_from_ops(ops))
    raw_percent = policy.get("percent")
    if raw_percent is None:
        cutoff = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE
    else:
        try:
            cutoff = float(raw_percent)
        except Exception:
            cutoff = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE
    if not math.isfinite(cutoff) or cutoff <= EDITABLE_PROGRESS_MIN_PERCENT or cutoff > EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE:
        cutoff = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE
    try:
        min_duration = int(policy.get("min_duration_seconds") or 0)
    except Exception:
        min_duration = 0
    if min_duration > 0:
        duration = _duration_seconds_from_record(record)
        if duration is not None and duration < min_duration:
            cutoff = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE
    return round(float(cutoff), 3)


def _apply_progress_edit_policy(result: PlaybackListResult, adapter: PlaybackProgressAdapter | None) -> PlaybackListResult:
    for record in result.items:
        record.editable_progress_min_percent = EDITABLE_PROGRESS_MIN_PERCENT
        record.editable_progress_max_exclusive = _progress_edit_max_exclusive(adapter, record.to_dict())
    return result


def _validated_progress_percent(value: Any, *, max_exclusive: float = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE) -> tuple[float | None, str]:
    try:
        progress = float(value)
    except Exception:
        return None, "Progress must be a number."
    if not math.isfinite(progress):
        return None, "Progress must be a finite number."
    try:
        upper = float(max_exclusive)
    except Exception:
        upper = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE
    if not math.isfinite(upper) or upper <= EDITABLE_PROGRESS_MIN_PERCENT or upper > EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE:
        upper = EDITABLE_PROGRESS_DEFAULT_MAX_EXCLUSIVE
    if progress < EDITABLE_PROGRESS_MIN_PERCENT or progress >= upper:
        return None, f"Progress must be at least {EDITABLE_PROGRESS_MIN_PERCENT:g} and below {upper:g} percent. Use Mark as Watched for completed items."
    return round(progress, 2), ""


def _watched_item(record: Mapping[str, Any], watched_at: str) -> dict[str, Any]:
    meta = _as_mapping(record.get("provider_metadata"))
    history = meta.get("history_item")
    if isinstance(history, Mapping):
        item = dict(history)
    else:
        media_type = str(record.get("media_type") or "").lower()
        item = {
            "type": "episode" if media_type in {"episode", "anime_episode"} else "movie",
            "title": record.get("episode_title") or record.get("title") or record.get("series_title"),
            "series_title": record.get("series_title"),
            "year": record.get("year"),
            "season": record.get("season"),
            "episode": record.get("episode"),
            "ids": dict(_as_mapping(record.get("ids"))),
        }
        show_ids = _as_mapping(meta.get("show_ids"))
        if show_ids:
            item["show_ids"] = dict(show_ids)
    item["watched_at"] = watched_at
    return clean_mapping({key: value for key, value in item.items() if value not in (None, "")})


def _same_record(item: Any, remote_id: str, key: str) -> bool:
    if remote_id:
        return str(getattr(item, "remote_id", "") or "") == remote_id
    return bool(key) and str(getattr(item, "canonical_key", "") or "") == key


def _instance_label(cfg: Mapping[str, Any], provider: str, instance_id: str) -> str:
    block = get_provider_block(cfg, provider, instance_id)
    label = configured_label(block, "Default" if instance_id == "default" else instance_id)
    if str(provider or "").strip().lower() in {"nuvio", "silo", "tofa"}:
        label = str(block.get("profile_name") or "").strip() or label
    provider_label = {
        "trakt": "Trakt",
        "simkl": "SIMKL",
        "mdblist": "MDBList",
        "publicmetadb": "PublicMetaDB",
        "wetrakr": "WeTrakr",
        "movieparadise": "Movie Paradise",
        "bingebase": "BingeBase",
        "plex": "Plex",
        "emby": "Emby",
        "jellyfin": "Jellyfin",
        "nuvio": "Nuvio",
        "kodi": "Kodi",
        "stremio": "Stremio",
        "floppy": "Floppy",
        "crosswatch": "CrossWatch",
        "silo": "Silo",
        "tofa": "Tofa",
    }.get(provider, provider)
    if label.lower() == "default":
        return f"{provider_label} Default"
    if label.lower().startswith(provider_label.lower()):
        return label
    return f"{provider_label} {label}"


def _profile_key(provider: Any, instance_id: Any) -> str:
    return f"{str(provider or '').strip().lower()}:{normalize_instance_id(instance_id)}"


def _user_filter_allows(user_filter: Mapping[str, Any] | None, provider: Any, instance_id: Any) -> bool:
    if not isinstance(user_filter, Mapping) or not user_filter:
        return True
    prov = str(provider or "").strip().upper()
    allowed = user_filter.get(prov)
    if not isinstance(allowed, list):
        return False
    inst = normalize_instance_id(instance_id)
    return inst in {normalize_instance_id(value) for value in allowed}


def _path_value(block: Mapping[str, Any], path: str) -> Any:
    value: Any = block
    for part in path.split("."):
        if not isinstance(value, Mapping):
            return None
        value = value.get(part)
    return value


def _profile_has_explicit_identity(cfg: Mapping[str, Any], provider: str, instance_id: Any) -> bool:
    inst = normalize_instance_id(instance_id)
    provider_key = str(provider or "").strip().lower()
    if provider_key in {"cw", "crosswatch"}:
        if inst == "default":
            return True
        base = cfg.get("crosswatch") if isinstance(cfg, Mapping) else None
        insts = (base or {}).get("instances") if isinstance(base, Mapping) else None
        return bool(isinstance(insts, Mapping) and inst in insts and isinstance(insts.get(inst), Mapping))
    raw = get_instance_block(cfg, provider, inst, create=False)
    if not raw:
        return False
    identity_paths = {
        "trakt": ("access_token", "token", "oauth.access_token"),
        "simkl": ("access_token", "token", "oauth.access_token"),
        "wetrakr": ("access_token", "refresh_token"),
        "movieparadise": ("access_token", "refresh_token"),
        "bingebase": ("access_token", "refresh_token"),
        "mdblist": ("access_token", "api_key", "key"),
        "publicmetadb": ("api_key",),
        "plex": (
            "account_token",
            "token",
            "pms_token",
            "pms.token",
            "pms.x_plex_token",
            "username",
            "account_id",
            "baseurl",
            "server_url",
            "server",
            "server_name",
            "machine_id",
        ),
        "emby": ("access_token", "user_id"),
        "jellyfin": ("access_token", "user_id"),
        "nuvio": ("access_token", "refresh_token", "profile_id"),
        "kodi": ("server", "server_url", "connection_verified", "username"),
        "stremio": ("auth_key", "authKey"),
        "floppy": ("server_url", "api_token"),
        "punchplay": ("access_token", "refresh_token", "user_id", "username"),
        "flicklist": ("api_key", "access_token", "token", "username", "user_id"),
        "scrob": ("server_url", "api_key", "username"),
        "silo": ("access_token", "refresh_token", "profile_id"),
        "tofa": ("access_token", "refresh_token", "profile_id"),
    }.get(str(provider or "").strip().lower(), ())
    return any(str(_path_value(raw, path) or "").strip() for path in identity_paths)


def _playback_settings(cfg: Mapping[str, Any]) -> Mapping[str, Any]:
    value = cfg.get("playback_progress") if isinstance(cfg, Mapping) else None
    return value if isinstance(value, Mapping) else {}


def _disabled_profiles(cfg: Mapping[str, Any]) -> set[str]:
    raw = _playback_settings(cfg).get("disabled_profiles")
    if not isinstance(raw, list):
        return set()
    return {_profile_key(*(str(item).split(":", 1) if ":" in str(item) else (item, "default"))) for item in raw}


def _profile_included(cfg: Mapping[str, Any], provider: Any, instance_id: Any) -> bool:
    return _profile_key(provider, instance_id) not in _disabled_profiles(cfg)


def _capability_error(cap: PlaybackCapabilities) -> dict[str, Any]:
    reason = str(cap.reason or "").strip()
    error_code = "unsupported" if cap.configured else "not_configured"
    message = reason or "Provider does not support playback listing."
    if cap.configured and "unavailable" in message.lower():
        error_code = "provider_unavailable"
    return {
        "ok": False,
        "provider": cap.provider,
        "provider_label": cap.provider_label,
        "instance_id": cap.instance_id,
        "instance_label": cap.instance_label,
        "operation": "list_progress",
        "error_code": error_code,
        "message": message,
        "retryable": False,
        "remote_status": None,
    }


def _enrich_list_error(error: dict[str, Any], cap: PlaybackCapabilities | None) -> dict[str, Any]:
    if cap is None:
        return error
    out = dict(error)
    out.setdefault("provider_label", cap.provider_label)
    out.setdefault("instance_label", cap.instance_label)
    return out


class _PlaybackReadSuperseded(Exception):
    pass


class PlaybackProgressService:
    def __init__(self) -> None:
        self.adapters: dict[str, PlaybackProgressAdapter] = {
            "trakt": TraktPlaybackAdapter(),
            "wetrakr": WeTrakrPlaybackAdapter(),
            "movieparadise": MovieParadisePlaybackAdapter(),
            "bingebase": BingeBasePlaybackAdapter(),
            "simkl": SimklPlaybackAdapter(),
            "mdblist": MDBListPlaybackAdapter(),
            "publicmetadb": PublicMetaDBPlaybackAdapter(),
            "plex": PlexPlaybackAdapter(),
            "emby": EmbyPlaybackAdapter(),
            "jellyfin": JellyfinPlaybackAdapter(),
            "nuvio": NuvioPlaybackAdapter(),
            "kodi": KodiPlaybackAdapter(),
            "stremio": StremioPlaybackAdapter(),
            "floppy": FloppyPlaybackAdapter(),
            "punchplay": PunchPlayPlaybackAdapter(),
            "flicklist": FlickListPlaybackAdapter(),
            "scrob": ScrobPlaybackAdapter(),
            "silo": SiloPlaybackAdapter(),
            "tofa": TofaPlaybackAdapter(),
            "crosswatch": CrossWatchPlaybackAdapter(),
        }
        self._cache: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._generations: dict[tuple[str, str], int] = {}
        self._lock = threading.RLock()
        self._inflight: dict[tuple[str, str, str], Future[PlaybackListResult]] = {}
        self._pool = ThreadPoolExecutor(max_workers=MAX_WORKERS * 2, thread_name_prefix="playback-list")

    def _adapter(self, provider: str) -> PlaybackProgressAdapter | None:
        provider_key = str(provider or "").strip().lower()
        return self.adapters.get(provider_key)

    def provider_instances(self, cfg: Mapping[str, Any] | None = None, user_filter: Mapping[str, Any] | None = None) -> list[dict[str, str]]:
        config = cfg or load_config()
        out: list[dict[str, str]] = []
        for provider in PHASE1_PROVIDERS:
            for instance_id in list_instance_ids(config, provider):
                inst = normalize_instance_id(instance_id)
                if not _user_filter_allows(user_filter, provider, inst):
                    continue
                if not _profile_has_explicit_identity(config, provider, inst):
                    continue
                out.append(
                    {
                        "provider": provider,
                        "instance_id": inst,
                        "instance_label": _instance_label(config, provider, inst),
                    }
                )
        return out

    def capabilities(self, cfg: Mapping[str, Any] | None = None, user_filter: Mapping[str, Any] | None = None) -> list[PlaybackCapabilities]:
        config = cfg or load_config()
        out: list[PlaybackCapabilities] = []
        for spec in self.provider_instances(config, user_filter=user_filter):
            provider = spec["provider"]
            adapter = self._adapter(provider)
            if not adapter:
                continue
            config_view = build_provider_config_view(config, provider, spec["instance_id"])
            try:
                cap = adapter.capabilities(config_view, instance_id=spec["instance_id"], instance_label=spec["instance_label"])
                cap.included = _profile_included(config, provider, spec["instance_id"])
                if not cap.included:
                    cap.reason = "Excluded from Playback Progress."
                cached = self._cache.get(self._cache_key(provider, spec["instance_id"], adapter))
                if cached:
                    cap.last_refresh = cached.get("refreshed_at")
                    err = cached.get("error")
                    if isinstance(err, Mapping):
                        cap.last_error = str(err.get("message") or err.get("error_code") or "")
                out.append(cap)
            except Exception:
                out.append(
                    PlaybackCapabilities(
                        provider=provider,
                        provider_label=getattr(adapter, "provider_label", provider),
                        instance_id=spec["instance_id"],
                        instance_label=spec["instance_label"],
                        included=_profile_included(config, provider, spec["instance_id"]),
                        configured=False,
                        reason="Capability detection failed.",
                        last_error="Capability detection failed.",
                    )
                )
        return out

    def _cache_key(self, provider: str, instance_id: str, adapter: PlaybackProgressAdapter | None = None) -> tuple[str, str, str]:
        prov = str(provider).lower()
        profile = str(getattr(adapter, "stremio_profile_id", "default") if prov == "stremio" else "default").strip() or "default"
        return (prov, normalize_instance_id(instance_id), profile)

    def invalidate(self, provider: str, instance_id: str) -> None:
        with self._lock:
            prefix = (str(provider).lower(), normalize_instance_id(instance_id))
            self._generations[prefix] = self._generations.get(prefix, 0) + 1
            for key in [key for key in self._cache if key[:2] == prefix]:
                self._cache.pop(key, None)
            for key in [key for key in self._inflight if key[:2] == prefix]:
                self._inflight.pop(key, None)
        LOG.debug(f"cache invalidated provider={provider} instance={normalize_instance_id(instance_id)}")

    def _submit_list(self, cfg: Mapping[str, Any], spec: Mapping[str, str], force_refresh: bool) -> Future[PlaybackListResult]:
        key = self._cache_key(spec["provider"], spec["instance_id"], self._adapter(spec["provider"]))
        with self._lock:
            running = self._inflight.get(key)
            if running and not running.done():
                return running
            entry = self._pool.submit(self._list_one, cfg, spec, force_refresh)
            self._inflight[key] = entry

        def _release(future: Future[PlaybackListResult]) -> None:
            with self._lock:
                if self._inflight.get(key) is future:
                    self._inflight.pop(key, None)

        entry.add_done_callback(_release)
        return entry

    def forget_record(self, provider: str, instance_id: str, record: Mapping[str, Any]) -> None:
        prefix = (str(provider).lower(), normalize_instance_id(instance_id))
        remote_id, key = str(record.get("remote_id") or ""), str(record.get("canonical_key") or "")
        with self._lock:
            entries = [entry for cache_key, entry in self._cache.items() if cache_key[:2] == prefix]
            running = any(not future.done() for cache_key, future in self._inflight.items() if cache_key[:2] == prefix)
            usable = (remote_id or key) and not running and all(
                isinstance(entry.get("result"), PlaybackListResult) and entry["result"].ok and not entry.get("stale") for entry in entries)
            if usable:
                for entry in entries:
                    result = entry["result"]
                    entry["result"] = replace(result, items=[item for item in result.items if not _same_record(item, remote_id, key)])
        if not usable:
            self.invalidate(provider, instance_id)
            return
        from services.hub_changes import mark_changed

        mark_changed(provider, instance_id)

    def _remember_watch(self, provider: str, instance_id: str, record: Mapping[str, Any], watched_at: str | None) -> None:
        from api.editorAPI import remember_sent_items

        when = watched_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        item = _watched_item(record, when)
        if not item.get("ids"):
            return
        try:
            remember_sent_items(str(provider).upper(), normalize_instance_id(instance_id), "history", [item], {"ok": True, "confirmed": 1})
        except Exception as exc:
            LOG.warn(f"mark watched not saved provider={provider} instance={instance_id} error={type(exc).__name__}")

    def mark_stale(self, provider: str, instance_id: str = "default") -> None:
        prefix = (str(provider).lower(), normalize_instance_id(instance_id))
        with self._lock:
            self._generations[prefix] = self._generations.get(prefix, 0) + 1
            for key, entry in self._cache.items():
                if key[:2] == prefix:
                    entry["stale"] = True
        from services.hub_changes import mark_changed

        mark_changed(provider, instance_id)

    def _activity_marker(self, adapter: PlaybackProgressAdapter, config_view: Mapping[str, Any], *, instance_id: str) -> str:
        marker_fn = getattr(adapter, "activity_marker", None)
        if callable(marker_fn):
            try:
                return str(marker_fn(config_view, instance_id=instance_id) or "")
            except TypeError:
                try:
                    return str(marker_fn(config_view) or "")
                except Exception:
                    return ""
            except Exception:
                return ""
        return ""

    def _cached_result(self, spec: Mapping[str, str]) -> PlaybackListResult | None:
        key = self._cache_key(spec["provider"], spec["instance_id"], self._adapter(spec["provider"]))
        with self._lock:
            cached = self._cache.get(key) or {}
            result = cached.get("result")
            if not isinstance(result, PlaybackListResult) or not result.ok:
                result = cached.get("last_good")
            checked = float(cached.get("checked") or cached.get("ts") or 0)
            if time.time() - checked < SNAPSHOT_RETENTION_SECONDS and isinstance(result, PlaybackListResult) and result.ok:
                return result
        return None

    def _fresh_cached_result(self, spec: Mapping[str, str]) -> PlaybackListResult | None:
        key = self._cache_key(spec["provider"], spec["instance_id"], self._adapter(spec["provider"]))
        with self._lock:
            running = self._inflight.get(key)
            if running and not running.done():
                return None
            cached = self._cache.get(key) or {}
            result = cached.get("result")
            if not cached.get("stale") and time.time() - float(cached.get("ts") or 0) < CACHE_TTL_SECONDS and isinstance(result, PlaybackListResult):
                return result
        return None

    def _list_one(
        self,
        cfg: Mapping[str, Any],
        spec: Mapping[str, str],
        force_refresh: bool,
    ) -> PlaybackListResult:
        provider = spec["provider"]
        instance_id = spec["instance_id"]
        adapter = self._adapter(provider)
        if adapter is None:
            return PlaybackListResult(False, provider, instance_id, error_code="unknown_provider", message="Provider module unavailable.")
        config_view = build_provider_config_view(cfg, provider, instance_id)
        cap = adapter.capabilities(config_view, instance_id=instance_id, instance_label=spec["instance_label"])
        if not cap.read:
            return PlaybackListResult(
                ok=False,
                provider=provider,
                instance_id=instance_id,
                error_code="unsupported" if cap.configured else "not_configured",
                message=cap.reason or "Provider does not support playback listing.",
            )

        key = self._cache_key(provider, instance_id, adapter)
        now = time.time()
        with self._lock:
            generation = self._generations.get(key[:2], 0)
            cached = self._cache.get(key)
            if not force_refresh and cached and not cached.get("stale") and (now - float(cached.get("ts") or 0)) < CACHE_TTL_SECONDS:
                result = cached.get("result")
                if isinstance(result, PlaybackListResult):
                    LOG.debug(f"cache hit provider={provider} instance={instance_id}")
                    return result

        marker = self._activity_marker(adapter, config_view, instance_id=instance_id)
        with self._lock:
            cached = self._cache.get(key)
            if (
                not force_refresh
                and cached
                and not cached.get("stale")
                and marker
                and marker == cached.get("activity_marker")
            ):
                result = cached.get("result")
                if isinstance(result, PlaybackListResult) and result.ok:
                    cached["ts"] = cached["checked"] = time.time()
                    LOG.debug(f"activity unchanged provider={provider} instance={instance_id}")
                    return result

        started = time.monotonic()
        try:
            result = adapter.list_progress(
                config_view,
                instance_id=instance_id,
                instance_label=spec["instance_label"],
                force_refresh=force_refresh,
            )
            if result.ok:
                result = _apply_progress_edit_policy(result, adapter)
        except Exception as exc:
            LOG.warn(f"provider list raised provider={provider} instance={instance_id} error={type(exc).__name__}")
            result = PlaybackListResult(False, provider, instance_id, error_code="provider_error", message="Provider request failed.", retryable=True)
        elapsed_ms = int((time.monotonic() - started) * 1000)
        stored_at = time.time()
        with self._lock:
            if generation != self._generations.get(key[:2], 0):
                raise _PlaybackReadSuperseded
            if result.ok:
                self._cache[key] = {"ts": stored_at, "checked": stored_at, "result": result, "activity_marker": marker, "refreshed_at": result.refreshed_at}
                LOG.debug(f"provider listed provider={provider} instance={instance_id} items={len(result.items)} elapsed_ms={elapsed_ms}")
            else:
                snapshot = self._cached_result(spec)
                checked = ((cached or {}).get("checked") or (cached or {}).get("ts")) if snapshot is not None else 0
                self._cache[key] = {"ts": stored_at, "checked": checked, "last_good": snapshot, "result": result, "activity_marker": marker, "error": result.to_error()}
                LOG.warn(f"provider list failed provider={provider} instance={instance_id} error={result.error_code or 'provider_error'} status={result.remote_status or ''} elapsed_ms={elapsed_ms}")
        return result

    def items(
        self,
        *,
        provider: str | None = None,
        instance_id: str | None = None,
        media_type: str | None = None,
        progress_min: float | None = None,
        progress_max: float | None = None,
        age: str | None = None,
        rating_min: float | None = None,
        search: str | None = None,
        sort: str = "last_updated",
        hide: Iterable[str] = (),
        hidden_records: bool = False,
        page: int = 1,
        page_size: int = 50,
        force_refresh: bool = False,
        user_filter: Mapping[str, Any] | None = None,
        month: str | None = None,
        display_tz: str = "UTC",
        tmdb: str | None = None,
        show_tmdb: str | None = None,
        keep: Callable[[Mapping[str, Any]], bool] | None = None,
    ) -> dict[str, Any]:
        cfg = load_config()
        provider_filter = str(provider or "").strip().lower()
        instance_filter = normalize_instance_id(instance_id) if instance_id else ""
        specs = [
            spec
            for spec in self.provider_instances(cfg, user_filter=user_filter)
            if (not provider_filter or spec["provider"] == provider_filter)
            and (not instance_filter or spec["instance_id"] == instance_filter)
        ]
        readable_specs: list[dict[str, str]] = []
        skipped_errors: list[dict[str, Any]] = []
        capabilities = self.capabilities(cfg, user_filter=user_filter)
        cap_by_key = {(cap.provider, cap.instance_id): cap for cap in capabilities}
        for spec in specs:
            cap = cap_by_key.get((spec["provider"], spec["instance_id"]))
            if cap and cap.read and cap.included:
                readable_specs.append(dict(spec))
            elif cap and cap.included and cap.configured:
                skipped_errors.append(_capability_error(cap))

        LOG.info(
            f"list requested providers={len(readable_specs)} force_refresh={bool(force_refresh)} "
            f"provider_filter={provider_filter or 'all'} instance_filter={instance_filter or 'all'}"
        )
        results: list[PlaybackListResult] = []
        loading: list[dict[str, Any]] = []
        if readable_specs:
            snapshots = {(spec["provider"], spec["instance_id"]): self._cached_result(spec) for spec in readable_specs}
            fresh = {} if force_refresh else {(spec["provider"], spec["instance_id"]): self._fresh_cached_result(spec) for spec in readable_specs}
            results.extend(result for result in fresh.values() if result is not None)
            jobs = [(spec, self._submit_list(cfg, spec, force_refresh)) for spec in readable_specs if fresh.get((spec["provider"], spec["instance_id"])) is None]
            if jobs:
                wait([future for _spec, future in jobs], timeout=0 if all(value is not None for value in snapshots.values()) else FIRST_RESPONSE_SECONDS)
            for spec, future in jobs:
                superseded = False
                if future.done():
                    try:
                        results.append(future.result())
                    except _PlaybackReadSuperseded:
                        superseded = True
                    except Exception:
                        results.append(PlaybackListResult(ok=False, provider=spec["provider"], instance_id=spec["instance_id"], error_code="provider_error", message="Provider request failed.", retryable=True))
                    if not superseded:
                        continue
                snapshot = self._cached_result(spec) if superseded else snapshots.get((spec["provider"], spec["instance_id"]))
                if snapshot is not None:
                    results.append(snapshot)
                cap = cap_by_key.get((spec["provider"], spec["instance_id"]))
                loading.append({
                    "provider": spec["provider"],
                    "provider_label": cap.provider_label if cap else spec["provider"],
                    "instance_id": spec["instance_id"],
                    "instance_label": spec["instance_label"],
                    "cached": snapshot is not None,
                })

        for result in list(results):
            if not result.ok:
                snapshot = self._cached_result({"provider": result.provider, "instance_id": result.instance_id})
                if snapshot is not None:
                    results.append(snapshot)
        errors = skipped_errors + [
            _enrich_list_error(r.to_error(), cap_by_key.get((r.provider, r.instance_id)))
            for r in results
            if not r.ok
        ]
        items = [_with_remaining_fallback(item.to_dict()) for result in results if result.ok for item in result.items]
        from services.media_scope import MediaScope

        media_scope = MediaScope(cfg)
        items = [
            item for item in items
            if media_scope.keep({**item, "type": item.get("media_type")},
                                item["provider"], item["instance_id"], "progress")
        ]
        saved_ids = [_saved_id_aliases(item) for item in items]
        _share_artwork_metadata(items)
        _overlay_live_streams(items, cfg=cfg, user_filter=user_filter)
        items = _without_completed_progress(items, saved_ids)
        summary_rows = [dict(item) for item in items]
        hidden = set(hide)
        now = time.time()

        def visible(item: Mapping[str, Any]) -> bool:
            return not hidden or _shelf_group(item, now) not in hidden

        account_counts = Counter((str(item["provider"]), str(item["instance_id"])) for item in items if visible(item))
        grouping = not provider_filter and _grouping_mode(cfg) == "automatic"
        scopes = _grouping_scopes(cfg, readable_specs, user_filter)
        if grouping:
            summary_rows = _group_records(summary_rows, scopes)
        summary = _playback_summary([item for item in summary_rows if visible(item)])
        hidden_ids = [
            f"{record.get('provider')}:{record.get('instance_id')}:{record.get('remote_id')}"
            for item in summary_rows if hidden_records and not visible(item)
            for record in item.get("records") or [item]
        ]
        filtered = self._apply_filters(items, media_type=media_type, progress_min=progress_min, progress_max=progress_max, age=age, rating_min=rating_min, search=search)
        wanted_tmdb = str(tmdb or "").strip()
        if wanted_tmdb:
            filtered = [item for item in filtered if str((item.get("ids") or {}).get("tmdb") or "").strip() == wanted_tmdb]
        wanted_show = str(show_tmdb or "").strip()
        if wanted_show:
            filtered = [item for item in filtered if _matches_show_tmdb(item, wanted_show)]
        if keep is not None:
            filtered = [item for item in filtered if keep(item)]
        if grouping:
            filtered = _group_records(filtered, scopes)
        filtered = [item for item in filtered if visible(item)]
        sorted_items = self._sort(filtered, sort)
        page = max(1, int(page or 1))
        page_size = max(1, min(250, int(page_size or 50)))
        months: list[dict[str, Any]] = []
        if (sort if sort in SORT_VALUES else "last_updated") == "last_updated":
            month_counts: dict[str, int] = {}
            for item in sorted_items:
                key = _paused_month(item, display_tz)
                if key:
                    month_counts[key] = month_counts.get(key, 0) + 1
            months = [{"month": key, "count": month_counts[key]} for key in sorted(month_counts, reverse=True)]
            wanted_month = str(month or "").strip()
            if wanted_month:
                for position, item in enumerate(sorted_items):
                    key = _paused_month(item, display_tz)
                    if key and key <= wanted_month:
                        page = position // page_size + 1
                        break
        total = len(sorted_items)
        start = (page - 1) * page_size
        end = start + page_size
        LOG.debug(f"list completed total={total} errors={len(errors)} loading={len(loading)} page={page} page_size={page_size}")
        with self._lock:
            entries = [self._cache.get(self._cache_key(spec["provider"], spec["instance_id"], self._adapter(spec["provider"]))) or {} for spec in readable_specs]
            checked = [float(entry.get("checked") or (entry.get("ts") if isinstance(entry.get("result"), PlaybackListResult) and entry["result"].ok else 0) or 0) for entry in entries]
        return {
            "items": sorted_items[start:end],
            "page": page,
            "page_size": page_size,
            "total": total,
            "months": months,
            "providers": [cap.to_dict() for cap in capabilities],
            "errors": errors,
            "loading": loading,
            "summary": summary,
            **({"hidden_records": hidden_ids} if hidden_records else {}),
            "accounts": [{"provider": key[0], "instance_id": key[1], "count": count} for key, count in account_counts.most_common()],
            "partial": bool((errors or loading) and items),
            "refreshed_at": utc_now_iso(),
            "checked_at": min(checked) if checked and all(checked) else None,
        }

    def settings(self, cfg: Mapping[str, Any] | None = None, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        config = cfg or load_config()
        disabled = _disabled_profiles(config)
        profiles = []
        for cap in self.capabilities(config, user_filter=user_filter):
            key = _profile_key(cap.provider, cap.instance_id)
            profiles.append(
                {
                    "key": key,
                    "provider": cap.provider,
                    "provider_label": cap.provider_label,
                    "instance_id": cap.instance_id,
                    "instance_label": cap.instance_label,
                    "configured": cap.configured,
                    "read": cap.read,
                    "included": key not in disabled,
                    "reason": cap.reason,
                }
            )
        return {
            "grouping": _grouping_mode(config),
            "disabled_profiles": sorted(disabled),
            "profiles": profiles,
            "refreshed_at": utc_now_iso(),
        }

    def save_settings(self, payload: Mapping[str, Any], user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        cfg = load_config()
        if payload.get("grouping", "automatic") not in ("automatic", "separate"):
            return {"ok": False, "message": "Choose Automatic or Separate instances."}
        known = {_profile_key(spec["provider"], spec["instance_id"]) for spec in self.provider_instances(cfg, user_filter=user_filter)}
        disabled = _disabled_profiles(cfg) - known
        profiles_value = payload.get("profiles")
        if isinstance(profiles_value, list):
            for item in profiles_value:
                if not isinstance(item, Mapping):
                    continue
                key = _profile_key(item.get("provider") or str(item.get("key") or "").split(":", 1)[0], item.get("instance_id") or (str(item.get("key") or "").split(":", 1)[1] if ":" in str(item.get("key") or "") else "default"))
                if key in known and not bool(item.get("included", True)):
                    disabled.add(key)
        else:
            raw = payload.get("disabled_profiles")
            if isinstance(raw, list):
                disabled |= {_profile_key(*(str(item).split(":", 1) if ":" in str(item) else (item, "default"))) for item in raw} & known

        block = cfg.setdefault("playback_progress", {})
        if not isinstance(block, dict):
            block = {}
            cfg["playback_progress"] = block
        block["disabled_profiles"] = sorted(disabled)
        if "grouping" in payload:
            block["grouping"] = payload["grouping"]
        block.pop("provider_timeout_seconds", None)
        save_config(cfg)
        with self._lock:
            self._cache.clear()
        LOG.info(f"settings saved disabled_profiles={len(disabled)}")
        return {"ok": True, "settings": self.settings(cfg, user_filter=user_filter)}

    def _apply_filters(self, items: list[dict[str, Any]], **filters: Any) -> list[dict[str, Any]]:
        media_type = str(filters.get("media_type") or "").strip().lower()
        q = str(filters.get("search") or "").strip().lower()
        age = str(filters.get("age") or "").strip().lower()
        rating_min = filters.get("rating_min")
        progress_min = filters.get("progress_min")
        progress_max = filters.get("progress_max")
        now = datetime.now(timezone.utc)
        out: list[dict[str, Any]] = []
        for item in items:
            if media_type and media_type not in {"all", item.get("media_type")}:
                continue
            progress = item.get("progress_percent")
            if progress_min is not None and (progress is None or float(progress) < float(progress_min)):
                continue
            if progress_max is not None and (progress is None or float(progress) > float(progress_max)):
                continue
            rating = item.get("rating")
            if rating_min is not None and (rating is None or float(rating) < float(rating_min)):
                continue
            if age:
                dt = _parse_iso(item.get("updated_at") or item.get("progress_at"))
                if age == "today":
                    if not dt or dt.date() != now.date():
                        continue
                elif age == "7d":
                    if not dt or dt < now - timedelta(days=7):
                        continue
                elif age == "30d":
                    if not dt or dt < now - timedelta(days=30):
                        continue
                elif age == "older_30d":
                    if not dt or dt >= now - timedelta(days=30):
                        continue
            if q:
                hay = " ".join(
                    str(item.get(key) or "")
                    for key in ("title", "series_title", "episode_title", "provider_label", "instance_label", "source_app", "source_device")
                ).lower()
                if item.get("season") is not None and item.get("episode") is not None:
                    hay += f" s{int(item['season']):02d}e{int(item['episode']):02d}"
                if q not in hay:
                    continue
            out.append(item)
        return out

    def _sort(self, items: list[dict[str, Any]], sort: str) -> list[dict[str, Any]]:
        key = sort if sort in SORT_VALUES else "last_updated"
        def ts(item: Mapping[str, Any]) -> float:
            dt = _parse_iso(item.get("updated_at") or item.get("progress_at"))
            return dt.timestamp() if dt else 0.0
        def progress_low(item: Mapping[str, Any]) -> float:
            progress = item.get("progress_percent")
            return float(progress) if progress is not None else math.inf
        def remaining_time(item: Mapping[str, Any]) -> int:
            remaining = item.get("remaining_seconds")
            return int(remaining) if remaining is not None else 10**12
        if key == "progress_high":
            return sorted(items, key=lambda x: float(x.get("progress_percent") or -1), reverse=True)
        if key == "progress_low":
            return sorted(items, key=progress_low)
        if key == "remaining_time":
            return sorted(items, key=remaining_time)
        if key == "rating_high":
            return sorted(items, key=lambda x: float(x.get("rating") or -1), reverse=True)
        if key == "title":
            return sorted(items, key=lambda x: str(x.get("series_title") or x.get("title") or "").lower())
        if key == "provider":
            return sorted(items, key=lambda x: (str(x.get("provider_label") or ""), str(x.get("instance_label") or ""), str(x.get("title") or "")))
        return sorted(items, key=ts, reverse=True)

    def _adapter_for_action(self, cfg: Mapping[str, Any], provider: str, instance_id: str) -> tuple[PlaybackProgressAdapter | None, dict[str, Any], str]:
        provider_key = str(provider or "").strip().lower()
        inst = normalize_instance_id(instance_id)
        adapter = self._adapter(provider_key)
        if not adapter:
            return None, {}, inst
        return adapter, build_provider_config_view(cfg, provider_key, inst), inst

    def _scope_denied(self, provider: str, instance_id: str, operation: str) -> dict[str, Any]:
        LOG.warn(f"{operation} denied by profile scope provider={provider} instance={instance_id}")
        return PlaybackActionResult(False, provider, instance_id, operation, error_code="profile_scope_denied", message="This provider instance is not assigned to your profile.").to_dict()

    def remove(self, payload: Mapping[str, Any], *, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        provider = str(payload.get("provider") or "").lower()
        instance_id = normalize_instance_id(payload.get("instance_id"))
        if not _user_filter_allows(user_filter, provider, instance_id):
            return self._scope_denied(provider, instance_id, "remove_progress")
        cfg = load_config()
        record_value = payload.get("record")
        record = _as_mapping(record_value) if isinstance(record_value, Mapping) else payload
        adapter, config_view, inst = self._adapter_for_action(cfg, provider, instance_id)
        if adapter is None:
            LOG.warn(f"remove requested unknown provider={provider} instance={inst}")
            return PlaybackActionResult(False, provider, inst, "remove_progress", error_code="unknown_provider", message="Unknown provider.").to_dict()
        label = _instance_label(cfg, provider, inst)
        LOG.info(f"remove progress requested provider={provider} instance={inst} remote_id={record.get('remote_id') or ''}")
        result = adapter.remove_progress(config_view, record, instance_id=inst, instance_label=label)
        if result.ok:
            self.forget_record(provider, inst, record)
            LOG.success(f"remove progress completed provider={provider} instance={inst} remote_id={record.get('remote_id') or ''}")
        else:
            LOG.warn(f"remove progress failed provider={provider} instance={inst} error={result.error_code or 'provider_error'}")
        return result.to_dict()

    def mark_watched(self, payload: Mapping[str, Any], *, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        provider = str(payload.get("provider") or "").lower()
        instance_id = normalize_instance_id(payload.get("instance_id"))
        if not _user_filter_allows(user_filter, provider, instance_id):
            return self._scope_denied(provider, instance_id, "mark_watched")
        cfg = load_config()
        record_value = payload.get("record")
        record = _as_mapping(record_value) if isinstance(record_value, Mapping) else payload
        adapter, config_view, inst = self._adapter_for_action(cfg, provider, instance_id)
        if adapter is None:
            LOG.warn(f"mark watched requested unknown provider={provider} instance={inst}")
            return PlaybackActionResult(False, provider, inst, "mark_watched", error_code="unknown_provider", message="Unknown provider.").to_dict()
        label = _instance_label(cfg, provider, inst)
        LOG.info(f"mark watched requested provider={provider} instance={inst} remote_id={record.get('remote_id') or ''}")
        with single_write():
            result = adapter.mark_watched(config_view, record, instance_id=inst, instance_label=label, watched_at=str(payload.get("watched_at") or "").strip() or None)
        if result.ok:
            watched_at = str(payload.get("watched_at") or "").strip() or None
            self._remember_watch(provider, inst, record, watched_at)
            cleanup = self._cleanup_after_mark(adapter, config_view, record, provider, inst, label)
            result.playback_cleanup_result = cleanup.to_dict()
            if cleanup.ok:
                self.forget_record(provider, inst, record)
            else:
                self.invalidate(provider, inst)
            LOG.success(f"mark watched completed provider={provider} instance={inst} remote_id={record.get('remote_id') or ''}")
        else:
            LOG.warn(f"mark watched failed provider={provider} instance={inst} error={result.error_code or 'provider_error'}")
        return result.to_dict()

    def _cleanup_after_mark(
        self,
        adapter: PlaybackProgressAdapter,
        config_view: Mapping[str, Any],
        record: Mapping[str, Any],
        provider: str,
        instance_id: str,
        instance_label: str,
    ) -> PlaybackActionResult:
        caps = adapter.capabilities(config_view, instance_id=instance_id, instance_label=instance_label)
        if not caps.remove_progress:
            return PlaybackActionResult(True, provider, instance_id, "remove_progress", remote_id=str(record.get("remote_id") or ""), canonical_key=str(record.get("canonical_key") or ""), message="Cleanup skipped because remove progress is unsupported.")
        return adapter.remove_progress(config_view, record, instance_id=instance_id, instance_label=instance_label)

    def bulk(self, payload: Mapping[str, Any], *, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        action = str(payload.get("action") or "").strip().lower()
        items_value = payload.get("items")
        items: list[Any] = items_value if isinstance(items_value, list) else []
        results: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, Mapping):
                results.append({"ok": False, "operation": action, "error_code": "invalid_item", "message": "Invalid selected item."})
                continue
            record_value = item.get("record")
            record = _as_mapping(record_value) if isinstance(record_value, Mapping) else item
            if action == "remove_progress":
                if not record.get("can_remove_progress"):
                    results.append({"ok": False, "provider": item.get("provider"), "instance_id": item.get("instance_id"), "operation": action, "remote_id": item.get("remote_id"), "canonical_key": item.get("canonical_key"), "error_code": "unsupported", "message": "Remove Progress is unsupported for this record."})
                    continue
                results.append(self.remove(item, user_filter=user_filter))
            elif action == "mark_watched":
                if not record.get("can_mark_watched"):
                    results.append({"ok": False, "provider": item.get("provider"), "instance_id": item.get("instance_id"), "operation": action, "remote_id": item.get("remote_id"), "canonical_key": item.get("canonical_key"), "error_code": "unsupported", "message": "Mark as Watched is unsupported for this record."})
                    continue
                results.append(self.mark_watched(item, user_filter=user_filter))
            elif action == "update_progress":
                if not record.get("can_update_progress"):
                    results.append({"ok": False, "provider": item.get("provider"), "instance_id": item.get("instance_id"), "operation": action, "remote_id": item.get("remote_id"), "canonical_key": item.get("canonical_key"), "error_code": "unsupported", "message": "Edit Progress is unsupported for this record."})
                    continue
                update_item = dict(item)
                update_item["progress_percent"] = payload.get("progress_percent")
                results.append(self.update_progress(update_item, user_filter=user_filter))
            else:
                results.append({"ok": False, "operation": action, "error_code": "unsupported_action", "message": "Unsupported bulk action."})
        successful = sum(1 for r in results if r.get("ok"))
        unsupported = sum(1 for r in results if r.get("error_code") == "unsupported")
        failed = sum(1 for r in results if not r.get("ok") and r.get("error_code") != "unsupported")
        LOG.info(f"bulk action completed action={action or 'unknown'} items={len(items)} successful={successful} failed={failed} unsupported={unsupported}")
        return {
            "results": [clean_mapping(r) for r in results],
            "successful": successful,
            "failed": failed,
            "skipped": 0,
            "unsupported": unsupported,
        }

    def update_progress(self, payload: Mapping[str, Any], *, user_filter: Mapping[str, Any] | None = None) -> dict[str, Any]:
        provider = str(payload.get("provider") or "").lower()
        instance_id = normalize_instance_id(payload.get("instance_id"))
        if not _user_filter_allows(user_filter, provider, instance_id):
            return self._scope_denied(provider, instance_id, "update_progress")
        cfg = load_config()
        record_value = payload.get("record")
        record = _as_mapping(record_value) if isinstance(record_value, Mapping) else payload
        adapter, config_view, inst = self._adapter_for_action(cfg, provider, instance_id)
        if adapter is None:
            LOG.warn(f"update progress requested unknown provider={provider} instance={inst}")
            return PlaybackActionResult(False, provider, inst, "update_progress", error_code="unknown_provider", message="Unknown provider.").to_dict()
        progress, reason = _validated_progress_percent(payload.get("progress_percent"), max_exclusive=_progress_edit_max_exclusive(adapter, record))
        if progress is None:
            LOG.warn(f"update progress rejected provider={provider} instance={instance_id} reason={reason}")
            return PlaybackActionResult(False, provider, instance_id, "update_progress", error_code="invalid_progress", message=reason).to_dict()
        if not record.get("can_update_progress"):
            LOG.warn(f"update progress unsupported provider={provider} instance={inst} remote_id={record.get('remote_id') or ''}")
            return PlaybackActionResult(False, provider, inst, "update_progress", remote_id=str(record.get("remote_id") or ""), canonical_key=str(record.get("canonical_key") or ""), error_code="unsupported", message="Edit Progress is unsupported for this record.").to_dict()
        label = _instance_label(cfg, provider, inst)
        LOG.info(f"update progress requested provider={provider} instance={inst} remote_id={record.get('remote_id') or ''} progress={progress:g}")
        result = adapter.update_progress(config_view, record, progress, instance_id=inst, instance_label=label)
        if result.ok:
            self.invalidate(provider, inst)
            LOG.success(f"update progress completed provider={provider} instance={inst} remote_id={record.get('remote_id') or ''} progress={progress:g}")
        else:
            LOG.warn(f"update progress failed provider={provider} instance={inst} error={result.error_code or 'provider_error'}")
        return result.to_dict()


_SERVICE = PlaybackProgressService()


def get_service() -> PlaybackProgressService:
    return _SERVICE
