# /services/profile_history.py
# CrossWatch - Profile history timeline
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import gc
import hashlib
import heapq
import json
import logging
import pickle
import re
import threading
import time
from bisect import bisect_right
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone, tzinfo
from functools import lru_cache
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from cw_platform.anime_mapping.history_coords import NATIVE_ANIME_ID_KEYS
from cw_platform.history_events import base_key_from_history_event, history_epoch_from_item, history_epoch_from_key, is_history_event_key
from cw_platform.id_map import KEY_PRIORITY, _se_fragment, _show_id_from, canonical_key
from cw_platform.library_presence import title_tokens
from cw_platform.profile_preferences import display_timezone

from services import dashboard_widgets as dw
from services import profile_history_store as pstore

_LOG = logging.getLogger("crosswatch.profile_history")
SOURCES = ("synced", "scrobble", "ratings", "watchlist")
PAGE_SIZE_MAX = 96
_TYPES = {
    "synced": ("movie", "episode"),
    "scrobble": ("movie", "episode"),
    "ratings": ("movie", "show", "season", "episode"),
    "watchlist": ("movie", "show", "anime"),
}
_TITLES = "movie_show"
_KNOWN_TYPES = ("movie", "show", "season", "episode", "anime")
_TYPE_ALIASES = {"tv": "show", "series": "show", "shows": "show"}
_UNDATED_SOURCES = {"ratings", "watchlist"}
_COVERAGE_SOURCES = {"synced", "ratings", "watchlist"}
_GROUPED_SOURCES = {"synced", "scrobble"}
_SHOW_PARTS = {"episode", "season", "show"}
_SHOW_ID_KEYS = ("tmdb", "tvdb", "imdb", "trakt", "simkl")
_SHOW_ROW_DROP = {"id", "key", "aliases", "season", "episode", "episode_label", "watch_count", "watch_epochs", "art_type", "tmdb", "event", "poster", "cover"}
_SCROBBLE_KINDS = {"scrobble", "history_sync"}
COVERAGE_FEATURES = {"synced": "history", "ratings": "ratings", "watchlist": "watchlist"}
SORTS = ("recent", "oldest", "title", "rating_high", "rating_low")
_DATED_SORTS = {"recent", "oldest"}
_ROW_FIELDS = (
    "id",
    "key",
    "aliases",
    "type",
    "art_type",
    "title",
    "year",
    "season",
    "episode",
    "episode_label",
    "rating",
    "ids",
    "tmdb",
    "poster",
    "cover",
    "sources",
    "source",
    "targets",
    "method",
    "event",
    "watch_count",
    "watch_epochs",
)
_INDEX_CACHE: "OrderedDict[tuple[Any, ...], dict[str, Any]]" = OrderedDict()
_INDEX_CACHE_MAX = 12
_INDEX_GROUPS: dict[tuple[Any, ...], tuple[tuple[Any, ...], int]] = {}
_INDEX_STORES: dict[str, int] = {"seq": 0}
_CACHE_LOCK = threading.Lock()
_BUILD_LOCK = threading.Lock()
_GC_PAUSE_LOCK = threading.Lock()
_GC_PAUSE: dict[str, Any] = {"depth": 0, "owner": False, "allowed": None}
_STORE_KEY = "_store"
_STORE_META = ("_store_schema", "_store_key")
_BUILT_KEY = "_store_built"
_SETTLED: dict[tuple[Any, ...], dict[str, Any]] = {}
_WRAP_LOCK = threading.Lock()
_ORDER_SQL = {
    "recent": "pos",
    "oldest": "(epoch = 0), epoch, pos",
    "title": "title_sort, season0, episode0, pos",
    "rating_high": "(rating IS NULL), -rating, pos",
    "rating_low": "(rating IS NULL), rating, pos",
}


def normalize_source(value: Any) -> str:
    raw = str(value or "").strip().lower()
    if raw in {"scrobble", "scrobbles"}:
        return "scrobble"
    if raw in {"ratings", "rating"}:
        return "ratings"
    if raw == "watchlist":
        return "watchlist"
    return "synced"


def clear_history_cache() -> None:
    with _CACHE_LOCK:
        _INDEX_CACHE.clear()
        _INDEX_GROUPS.clear()
        _SETTLED.clear()
    for source in ("synced", "scrobble", "ratings", "watchlist"):
        pstore.drop_files(source=source)


def drop_source_indexes(source: str) -> None:
    wanted = normalize_source(source)
    with _CACHE_LOCK:
        for key in [key for key in _INDEX_CACHE if key and key[0] == wanted]:
            _INDEX_CACHE.pop(key, None)
            _INDEX_GROUPS.pop(key, None)
        for group in [group for group in _SETTLED if group and group[0] == wanted]:
            _SETTLED.pop(group, None)
    pstore.drop_files(source=wanted)


def drop_profile_indexes(profile_id: str) -> None:
    with _CACHE_LOCK:
        for key in [key for key in _INDEX_CACHE if len(key) > 1 and key[1] == profile_id]:
            _INDEX_CACHE.pop(key, None)
            _INDEX_GROUPS.pop(key, None)
        for group in [group for group in _SETTLED if len(group) > 1 and group[1] == profile_id]:
            _SETTLED.pop(group, None)
    pstore.drop_files(profile=profile_id)


def month_key(epoch: int, tz: tzinfo = timezone.utc) -> str:
    try:
        return datetime.fromtimestamp(int(epoch), tz=tz).strftime("%Y-%m")
    except (OverflowError, OSError, ValueError):
        return ""


def _resolve(value: Any) -> Any:
    return value() if callable(value) else value


def _row_endpoints(row: Mapping[str, Any]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for ref in row.get("sources") or []:
        if not isinstance(ref, Mapping):
            continue
        provider = str(ref.get("provider") or "").strip().upper()
        if not provider:
            continue
        endpoint = (provider, str(ref.get("instance") or "default").strip() or "default")
        if endpoint not in out:
            out.append(endpoint)
    return out


def _ref(endpoint: tuple[str, str]) -> dict[str, str]:
    return {"provider": endpoint[0], "instance": endpoint[1]}


def _unfit_endpoints(source: str, endpoints: list[tuple[str, str]]) -> dict[str, tuple[tuple[str, str], ...]]:
    if source != "ratings" or not endpoints:
        return {}
    from cw_platform.modules_registry import load_sync_ops
    from cw_platform.orchestrator._pairs_utils import _DECLARED_TYPE_ALIASES, declared_types_for

    allowed: dict[str, set[str] | None] = {}
    for provider in {endpoint[0] for endpoint in endpoints}:
        try:
            allowed[provider] = declared_types_for(load_sync_ops(str(provider).upper()), "ratings")
        except Exception:
            allowed[provider] = None
    out: dict[str, tuple[tuple[str, str], ...]] = {}
    for typ in _KNOWN_TYPES:
        kind = _DECLARED_TYPE_ALIASES.get(typ, typ)
        out[typ] = tuple(endpoint for endpoint in endpoints if (types := allowed.get(endpoint[0])) is not None and kind not in types)
    return out


def _limits(
    limited: Callable[[list[tuple[str, str]]], Mapping[tuple[str, str], frozenset[str] | None]] | None,
    endpoints: list[tuple[str, str]],
) -> dict[tuple[str, str], frozenset[str] | None]:
    if limited is None or not endpoints:
        return {}
    try:
        found = limited(endpoints) or {}
    except Exception:
        return {}
    known = set(endpoints)
    return {endpoint: absent for endpoint, absent in found.items() if endpoint in known}


def _limited_skip(row: Mapping[str, Any], limits: Mapping[tuple[str, str], frozenset[str] | None],
                  skip: tuple[tuple[str, str], ...]) -> tuple[tuple[str, str], ...]:
    tokens: set[str] | None = None
    out: list[tuple[str, str]] = []
    for endpoint, absent in limits.items():
        if endpoint in row["_endpoints"] or endpoint in skip:
            continue
        if absent is None:
            out.append(endpoint)
            continue
        if tokens is None:
            tokens = set(title_tokens({"type": row["_type"], "ids": row.get("ids"), "season": row.get("season"), "episode": row.get("episode")}))
        if not tokens.isdisjoint(absent):
            out.append(endpoint)
    return tuple(out)


def _shown_skip(row: Mapping[str, Any]) -> tuple[tuple[str, str], ...]:
    quiet = row.get("_quiet") or ()
    return tuple(endpoint for endpoint in row.get("_skip") or () if endpoint not in quiet)


def _settled(row: Mapping[str, Any]) -> int:
    return len(row["_endpoints"]) + len(row.get("_skip") or ())


def _row_type(row: Mapping[str, Any]) -> str:
    typ = str(row.get("type") or "").strip().lower()
    typ = _TYPE_ALIASES.get(typ, typ)
    return typ if typ in _KNOWN_TYPES else "other"


def _watchlist_rows(items: Any) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in items or []:
        if not isinstance(item, Mapping):
            continue
        raw_sources = item.get("sources_by_provider")
        by_provider: Mapping[str, Any] = raw_sources if isinstance(raw_sources, Mapping) else {}
        sources = [
            {"provider": str(provider).upper(), "instance": str(instance or "default")}
            for provider, instances in by_provider.items()
            for instance in (instances if isinstance(instances, list) and instances else ["default"])
        ] or [{"provider": str(provider).upper(), "instance": "default"} for provider in item.get("sources") or []]
        rows.append({**item, "sources": sources, "sort_epoch": dw._as_int(item.get("added_epoch")) or 0})
    return rows


def _synced_rows(state: Any, tracker_items: Any, user_filter: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    alias_map = dw._history_alias_representatives()
    state_rows = dw._latest_history_state_rows(state or {}, user_filter=user_filter, raw_keys=True)
    tracker_rows = dw._latest_history_tracker_rows(tracker_items or {}, user_filter=user_filter, raw_keys=True)
    return dw._merge_history_rows(state_rows, tracker_rows, alias_map=alias_map, per_account=True)


def _scrobble_rows(user_filter: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    payload = dw.list_events(limit=dw.ACTIVITY_DEFAULT_LIMIT, offset=0, status="ok", kind="all", group_routes=True)
    rows: list[dict[str, Any]] = []
    for item in payload.get("items") or []:
        if not isinstance(item, Mapping) or str(item.get("kind") or "").strip().lower() not in _SCROBBLE_KINDS:
            continue
        row = dw._activity_row(item)
        row["key"] = f"scrobble:{row['id']}"
        if dw._sources_match_user(row.get("sources"), user_filter):
            for field in ("sources", "targets"):
                row[field] = [ref for ref in row.get(field) or [] if dw._sources_match_user([ref], user_filter)]
            rows.append(row)
    return rows


def _rating_rows(state: Any, tracker_items: Any, user_filter: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    aliases: dict[str, str] = {}

    def put(row: dict[str, Any]) -> None:
        match_key = str(row["key"])
        for alias in dw._rating_aliases(row):
            if alias in aliases:
                match_key = aliases[alias]
                break
        prev = rows.get(match_key)
        if prev is None:
            rows[match_key] = row
        else:
            values = dict(prev["_values"])
            for endpoint, value in row["_values"].items():
                current = values.get(endpoint)
                if current is None or value[1] >= current[1]:
                    values[endpoint] = value
            merged = dw._merge_rating_row(prev, row)
            merged["_values"] = values
            rows[match_key] = merged
        for alias in dw._rating_aliases(rows[match_key]):
            aliases[alias] = match_key

    def add(raw_key: Any, item: dict[str, Any], sources: list[dict[str, str]], from_tracker: bool) -> None:
        if dw._rating_value(item) is None:
            return
        row = dw._rating_row(str(raw_key), item, sources)
        if not row:
            return
        if from_tracker:
            row[dw._RATING_TRACKER_FLAG] = True
        epoch = int(row.get("sort_epoch") or 0)
        row["_values"] = {endpoint: (row["rating"], epoch) for endpoint in _row_endpoints(row)}
        put(row)

    for raw_key, raw_item in (tracker_items or {}).items():
        item = dw._unwrap_rating_item(raw_item)
        sources = dw._sources_from_item(item)
        if dw._sources_match_user(sources, user_filter):
            add(raw_key, item, sources, True)

    for provider, instance, block in dw._history_provider_blocks(state or {}, user_filter):
        ref = dw._provider_ref(provider, instance)
        for raw_key, raw_item in dw._feature_items(block, "ratings").items():
            add(raw_key, dw._unwrap_rating_item(raw_item), [ref], False)

    return list(rows.values())


def _is_anime(row: Mapping[str, Any]) -> bool:
    if row.get("_type") == "anime":
        return True
    raw = row.get("ids")
    ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    nested = ids.get("show_ids")
    show: Mapping[str, Any] = nested if isinstance(nested, Mapping) else {}
    return any(ids.get(key) or show.get(key) for key in NATIVE_ANIME_ID_KEYS)


def _show_ids(row: Mapping[str, Any]) -> Mapping[str, Any]:
    raw = row.get("ids")
    ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    if row["_type"] == "show":
        return ids
    nested = ids.get("show_ids")
    return nested if isinstance(nested, Mapping) else {}


def _assign_shows(rows: list[dict[str, Any]]) -> int:
    parent: dict[str, str] = {}

    def find(token: str) -> str:
        root = token
        while parent[root] != root:
            root = parent[root]
        while parent[token] != root:
            parent[token], token = root, parent[token]
        return root

    members: list[tuple[dict[str, Any], str]] = []
    for row in rows:
        if row["_type"] not in _SHOW_PARTS:
            continue
        ids = _show_ids(row)
        tokens = [f"{key}:{str(ids[key]).strip().lower()}" for key in _SHOW_ID_KEYS if ids.get(key) not in (None, "", 0)]
        if not tokens:
            title = dw._norm_text(row.get("title"))
            if not title:
                continue
            tokens = [f"title:{title}"]
        for token in tokens:
            parent.setdefault(token, token)
        root = find(tokens[0])
        for token in tokens[1:]:
            other = find(token)
            if other != root:
                parent[other] = root
        members.append((row, tokens[0]))
    shows: set[str] = set()
    for row, token in members:
        row["_show"] = find(token)
        shows.add(row["_show"])
    return len(shows)


def _show_row(lead: Mapping[str, Any]) -> dict[str, Any]:
    row = {key: value for key, value in lead.items() if key not in _SHOW_ROW_DROP}
    ids = dict(_show_ids(lead))
    row.update({
        "key": f"show:{lead['_show']}",
        "type": "show",
        "_type": "show",
        "ids": ids,
        "_endpoints": list(lead["_endpoints"]),
        "_coverage_comparable": True,
        "_mismatch": False,
        "_episodes": set(),
    })
    if ids.get("tmdb"):
        row["tmdb"] = ids["tmdb"]
    if lead["_type"] == "episode":
        row["last_season"] = lead.get("season")
        row["last_episode"] = lead.get("episode")
    return row


def build_history_index(
    source: Any,
    *,
    state: Any = None,
    tracker_items: Any = None,
    user_filter: Mapping[str, Any] | None = None,
    cfg: Mapping[str, Any] | None = None,
    limited: Callable[[list[tuple[str, str]]], Mapping[tuple[str, str], frozenset[str] | None]] | None = None,
) -> dict[str, Any]:
    from cw_platform.rating_scales import rating_comparator

    wanted = normalize_source(source)
    ratings_agree = rating_comparator(cfg or {}) if wanted == "ratings" else None
    if wanted == "scrobble":
        raw_rows = _scrobble_rows(user_filter)
    elif wanted == "ratings":
        raw_rows = _rating_rows(_resolve(state), _resolve(tracker_items), user_filter)
    elif wanted == "watchlist":
        raw_rows = _watchlist_rows(_resolve(state))
    else:
        raw_rows = _synced_rows(_resolve(state), _resolve(tracker_items), user_filter)
    rows: list[dict[str, Any]] = []
    endpoints: set[tuple[str, str]] = set()
    minutes = 0.0
    for raw in raw_rows:
        epoch = max(0, int(raw.get("sort_epoch") or raw.get("watched_at") or 0))
        if epoch <= 0 and wanted not in _UNDATED_SOURCES:
            continue
        row = {key: raw[key] for key in _ROW_FIELDS if raw.get(key) not in (None, "", [], {})}
        row["sort_epoch"] = epoch
        row["_month"] = month_key(epoch) if epoch else ""
        row["_type"] = _row_type(raw)
        values = raw.get("_values") if wanted == "ratings" else None
        if isinstance(values, Mapping) and values:
            row["_endpoints"] = list(values)
            row["_ratings"] = {endpoint: value[0] for endpoint, value in values.items()}
            row["_mismatch"] = not ratings_agree(row["_ratings"]) if ratings_agree else False
            row["_rating_adjusted"] = not row["_mismatch"] and len(set(row["_ratings"].values())) > 1
        else:
            row["_endpoints"] = _row_endpoints(raw)
            row["_mismatch"] = False
        row["_coverage_comparable"] = not (wanted == "synced" and row["_type"] in {"show", "season"})
        if raw.get("_raw_keys"):
            row["_raw_keys"] = raw["_raw_keys"]
        if raw.get("_watches"):
            row["_watches"] = raw["_watches"]
        endpoints.update(row["_endpoints"])
        if wanted == "scrobble":
            minutes += dw._duration_minutes(raw)
        rows.append(row)
    rows.sort(key=lambda row: row["sort_epoch"], reverse=True)

    ordered = sorted(endpoints)
    unfit = _unfit_endpoints(wanted, ordered)
    limits = _limits(limited, ordered) if wanted in _COVERAGE_SOURCES else {}
    for row in rows:
        skip = tuple(endpoint for endpoint in unfit.get(row["_type"], ()) if endpoint not in row["_endpoints"])
        quiet = _limited_skip(row, limits, skip) if limits else ()
        if quiet:
            row["_quiet"] = quiet
        if skip or quiet:
            row["_skip"] = skip + quiet
        if "_raw_keys" in row and (not row["_coverage_comparable"] or _settled(row) - len(quiet) >= len(ordered)):
            del row["_raw_keys"]
    counts: dict[str, Any] = {"all": len(rows), **{typ: 0 for typ in _TYPES[wanted]}}
    provider_counts: dict[str, int] = {}
    endpoint_counts: dict[tuple[str, str], int] = {}
    endpoint_comparable: dict[tuple[str, str], int] = {}
    endpoint_skipped: dict[tuple[str, str], int] = {}
    rating_counts = {format(value / 2, "g"): 0 for value in range(1, 21)}
    rating_total = 0
    full = 0
    mismatch = 0
    watches = 0
    for row in rows:
        watches += max(1, dw._as_int(row.get("watch_count")) or 1)
        if row["_type"] in counts:
            counts[row["_type"]] += 1
        for provider in {endpoint[0] for endpoint in row["_endpoints"]}:
            key = provider.lower()
            provider_counts[key] = provider_counts.get(key, 0) + 1
        for endpoint in row["_endpoints"]:
            endpoint_counts[endpoint] = endpoint_counts.get(endpoint, 0) + 1
            if row["_coverage_comparable"]:
                endpoint_comparable[endpoint] = endpoint_comparable.get(endpoint, 0) + 1
        if row["_coverage_comparable"]:
            for endpoint in row.get("_skip") or ():
                endpoint_skipped[endpoint] = endpoint_skipped.get(endpoint, 0) + 1
        if row["_coverage_comparable"] and ordered and _settled(row) >= len(ordered):
            full += 1
        if row["_mismatch"]:
            mismatch += 1
        rating = dw._rating_value(row)
        if wanted == "ratings" and rating is not None and 0 < rating <= 10:
            rating_counts[str(rating)] = rating_counts.get(str(rating), 0) + 1
            rating_total += rating
    if wanted == "ratings":
        counts["ratings"] = rating_counts
    if wanted in _GROUPED_SOURCES:
        counts["show"] = _assign_shows(rows)
        counts["anime"] = sum(1 for row in rows if _is_anime(row))
    return {
        "source": wanted,
        "rows": rows,
        "endpoints": ordered,
        "counts": counts,
        "provider_counts": provider_counts,
        "endpoint_counts": endpoint_counts,
        "endpoint_comparable": endpoint_comparable,
        "endpoint_skipped": endpoint_skipped,
        "full": full,
        "not_comparable": sum(not row["_coverage_comparable"] for row in rows),
        "mismatch": mismatch,
        "rating_total": rating_total,
        "minutes": minutes,
        "watches": watches,
    }


def set_gc_pause_guard(allowed: Callable[[], bool] | None) -> None:
    _GC_PAUSE["allowed"] = allowed


def _gc_pause_allowed() -> bool:
    allowed = _GC_PAUSE["allowed"]
    if allowed is None:
        return True
    try:
        return bool(allowed())
    except Exception:
        return False


def _build_without_gc(builder: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    allowed = _gc_pause_allowed()
    with _GC_PAUSE_LOCK:
        paused = allowed and gc.isenabled() and _GC_PAUSE["depth"] == 0
        _GC_PAUSE["depth"] += 1
        if paused:
            gc.disable()
            _GC_PAUSE["owner"] = True
    try:
        return builder()
    finally:
        with _GC_PAUSE_LOCK:
            _GC_PAUSE["depth"] -= 1
            if _GC_PAUSE["depth"] == 0 and _GC_PAUSE["owner"]:
                _GC_PAUSE["owner"] = False
                gc.enable()


def previous_index(group: tuple[Any, ...]) -> dict[str, Any] | None:
    with _CACHE_LOCK:
        newest = max(((seq, key) for key, (kept, seq) in _INDEX_GROUPS.items() if kept == group), default=None)
        hit = _INDEX_CACHE.get(newest[1]) if newest is not None else None
        if hit is not None and _usable(hit):
            return hit
        settled = _SETTLED.get(group)
        if settled is not None and _usable(settled):
            return settled
    try:
        opened = pstore.open_latest(group)
    except Exception:
        opened = None
    if opened is None:
        return None
    handle = _handle(*opened)
    with _CACHE_LOCK:
        _SETTLED[group] = handle
    return handle


def index_ready(cache_key: tuple[Any, ...] | None, group: tuple[Any, ...] | None) -> bool:
    if cache_key is None:
        return True
    with _CACHE_LOCK:
        hit = _INDEX_CACHE.get(cache_key)
        if hit is not None and _usable(hit):
            return True
    try:
        return pstore.file_for(cache_key, group).is_file()
    except OSError:
        return False


def is_current(index: Mapping[str, Any], cache_key: tuple[Any, ...] | None) -> bool:
    if cache_key is None:
        return True
    with _CACHE_LOCK:
        return _INDEX_CACHE.get(cache_key) is index


def _store_index(cache_key: tuple[Any, ...], group: tuple[Any, ...] | None, index: dict[str, Any], requested: int) -> dict[str, Any]:
    keep: list[Any] = []
    spare: list[Any] = []
    with _CACHE_LOCK:
        current = _INDEX_CACHE.get(cache_key)
        if current is not None and _usable(current):
            return current
        if group is not None:
            spare.append(_SETTLED.pop(group, None))
            stale = [key for key, (kept, seq) in _INDEX_GROUPS.items() if kept == group and key != cache_key and seq <= requested]
            for key in stale:
                spare.append(_INDEX_CACHE.pop(key, None))
                _INDEX_GROUPS.pop(key, None)
            _INDEX_STORES["seq"] += 1
            _INDEX_GROUPS[cache_key] = (group, _INDEX_STORES["seq"])
            keep = [key for key, (kept, _seq) in _INDEX_GROUPS.items() if kept == group]
        _INDEX_CACHE[cache_key] = index
        _INDEX_CACHE.move_to_end(cache_key)
        while len(_INDEX_CACHE) > _INDEX_CACHE_MAX:
            dropped, _ = _INDEX_CACHE.popitem(last=False)
            _INDEX_GROUPS.pop(dropped, None)
    if group is not None:
        held = [found[_STORE_KEY].path for found in spare if found is not None and isinstance(found.get(_STORE_KEY), pstore.IndexStore)]
        pstore.drop_files(group=group, keep=[pstore.file_for(key, group) for key in keep], spare=[path for path in held if path is not None])
    return index


def _ready_index(cache_key: tuple[Any, ...], group: tuple[Any, ...] | None) -> tuple[dict[str, Any] | None, int]:
    with _CACHE_LOCK:
        hit = _INDEX_CACHE.get(cache_key)
        if hit is not None and _usable(hit):
            _INDEX_CACHE.move_to_end(cache_key)
            return hit, 0
        requested = _INDEX_STORES["seq"]
    saved = _open_saved(cache_key, group)
    return (_store_index(cache_key, group, saved, requested) if saved is not None else None), requested


def saved_index(cache_key: tuple[Any, ...] | None, group: tuple[Any, ...] | None) -> dict[str, Any] | None:
    return _ready_index(cache_key, group)[0] if cache_key is not None else None


def cached_history_index(
    cache_key: tuple[Any, ...] | None,
    builder: Callable[[], dict[str, Any]],
    *,
    group: tuple[Any, ...] | None = None,
    later: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    if cache_key is None:
        return _build_without_gc(builder)
    ready, requested = _ready_index(cache_key, group)
    if ready is not None:
        return ready
    if later is not None and group is not None:
        previous = previous_index(group)
        if previous is not None and pstore.settle_allowed(previous.get(_BUILT_KEY)) and later():
            return previous
    with _BUILD_LOCK:
        with _CACHE_LOCK:
            hit = _INDEX_CACHE.get(cache_key)
        if hit is not None and _usable(hit):
            return hit
        index = _open_saved(cache_key, group)
        if index is None:
            started = time.time()
            index = _persist(_build_without_gc(builder), cache_key, group, started)
        return _store_index(cache_key, group, index, requested)


def _held_paths() -> list[Path | None]:
    with _CACHE_LOCK:
        found = [*_INDEX_CACHE.values(), *_SETTLED.values()]
    return [hit[_STORE_KEY].path for hit in found if isinstance(hit.get(_STORE_KEY), pstore.IndexStore)]


pstore.hold(_held_paths)


def _usable(index: Mapping[str, Any]) -> bool:
    store = index.get(_STORE_KEY)
    return not isinstance(store, pstore.IndexStore) or store.available()


def _handle(store: pstore.IndexStore, summary: Mapping[str, Any]) -> dict[str, Any]:
    handle = {key: value for key, value in summary.items() if key not in _STORE_META}
    handle[_STORE_KEY] = store
    return handle


def _open_saved(cache_key: tuple[Any, ...], group: tuple[Any, ...] | None) -> dict[str, Any] | None:
    try:
        opened = pstore.open_file(pstore.file_for(cache_key, group), cache_key)
    except Exception:
        return None
    return _handle(*opened) if opened else None


def _persist(index: dict[str, Any], cache_key: tuple[Any, ...], group: tuple[Any, ...] | None, built: float = 0.0) -> dict[str, Any]:
    rows = index.get("rows")
    if not isinstance(rows, list):
        return index
    summary = {key: value for key, value in index.items() if key not in {"rows", _STORE_KEY}}
    summary["row_count"] = len(rows)
    summary[_IMDB_MEDIA_KEY] = {key.split(":", 1)[0] for row in rows for key in _row_tmdb_keys(row) if ":imdb:" in key}
    summary["_store_schema"] = pstore.SCHEMA
    summary["_store_key"] = repr(cache_key)
    summary[_BUILT_KEY] = built
    path = pstore.file_for(cache_key, group)
    try:
        store = pstore.write_file(path, summary, rows, **_builders())
    except Exception as exc:
        _LOG.warning("profile_index_save_failed source=%s rows=%s error=%s", index.get("source"), len(rows), exc)
        return index
    pstore.prune([path])
    return _handle(store, summary)


def _raw_scalar(value: Any) -> Any:
    return value if value is None or isinstance(value, (int, float, str)) else repr(value)


def _safe_search(row: Mapping[str, Any]) -> str:
    try:
        return _search_text(row)
    except Exception:
        return ""


def _row_columns(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return (
        str(row.get("key") or ""),
        row.get("_type"),
        row.get("_show") or None,
        str(row.get("_month") or ""),
        dw._as_int(row.get("sort_epoch")) or 0,
        int(_is_anime(row)),
        int(bool(row.get("_mismatch"))),
        int(bool(row.get("_coverage_comparable", True))),
        len(row.get("_endpoints") or ()) + len(row.get("_skip") or ()),
        _raw_scalar(dw._rating_value(row)),
        str(row.get("title") or "").casefold(),
        dw._as_int(row.get("season")) or 0,
        dw._as_int(row.get("episode")) or 0,
        _raw_scalar(row.get("season")),
        _raw_scalar(row.get("episode")),
        pstore.encode_endpoints(row.get("_endpoints") or ()),
        pstore.encode_endpoints(row.get("_skip") or ()),
        _safe_search(row),
        str(row.get("_show") or row.get("key") or row.get("title") or ""),
    )


def _row_rating_aliases(row: Mapping[str, Any]) -> list[tuple[str, Any]]:
    if row.get("rating") is None:
        return []
    return [(str(alias), _raw_scalar(row["rating"])) for alias in dw._rating_aliases(row)]


def _builders() -> dict[str, Any]:
    return {"columns": _row_columns, "tokens": _row_tmdb_keys, "aliases": _row_rating_aliases}


def _store(index: Mapping[str, Any]) -> pstore.IndexStore:
    rows = index.get("rows")
    stamp = (id(rows), len(rows)) if isinstance(rows, list) else None
    found = index.get(_STORE_KEY)
    if isinstance(found, pstore.IndexStore) and (found.path is not None or found.stamp == stamp):
        return found
    with _WRAP_LOCK:
        found = index.get(_STORE_KEY)
        if isinstance(found, pstore.IndexStore) and (found.path is not None or found.stamp == stamp):
            return found
        store = pstore.write_memory({}, rows if isinstance(rows, list) else [], **_builders())
        store.stamp = stamp
        if isinstance(index, dict):
            index[_STORE_KEY] = store
    return store


def _row_count(index: Mapping[str, Any]) -> int:
    rows = index.get("rows")
    return len(rows) if isinstance(rows, list) else int(index.get("row_count") or 0)


def _fetch(index: Mapping[str, Any], positions: list[int]) -> dict[int, dict[str, Any]]:
    rows = index.get("rows")
    if isinstance(rows, list):
        return {pos: rows[pos] for pos in positions if 0 <= pos < len(rows)}
    return _store(index).rows(positions)


def _resolve_art(index: Mapping[str, Any], rows: dict[int, dict[str, Any]]) -> None:
    if not rows:
        return
    if isinstance(index.get("rows"), list):
        dw._resolve_missing_art_rows(list(rows.values()), size="w342")
        return
    before = {pos: pickle.dumps(row, protocol=pickle.HIGHEST_PROTOCOL) for pos, row in rows.items()}
    dw._resolve_missing_art_rows(list(rows.values()), size="w342")
    changed = {pos: row for pos, row in rows.items() if pickle.dumps(row, protocol=pickle.HIGHEST_PROTOCOL) != before[pos]}
    try:
        _store(index).save_rows(changed, **_builders())
    except Exception:
        pass


def rows_for_keys(index: Mapping[str, Any], keys: Any) -> list[dict[str, Any]]:
    wanted = {str(key) for key in keys or ()}
    rows = index.get("rows")
    if isinstance(rows, list):
        return [row for row in rows if str(row.get("key") or "") in wanted]
    return [row for _pos, row in _store(index).rows_for_keys(wanted)]


def iter_rows(index: Mapping[str, Any], types: Iterable[str] = ()) -> Iterator[dict[str, Any]]:
    rows = index.get("rows")
    if isinstance(rows, list):
        yield from rows
        return
    wanted = [str(kind) for kind in types]
    where = f"type IN ({','.join('?' * len(wanted))}) OR type IS NULL" if wanted else "1"
    for (data,) in _store(index).scan(f"SELECT data FROM rows WHERE {where} ORDER BY pos", wanted):
        yield pstore.unpack(data)


def _page_size(value: Any) -> int:
    return max(1, min(PAGE_SIZE_MAX, dw._as_int(value) or 48))


def normalize_sort(value: Any, source: str) -> str:
    wanted = str(value or "").strip().lower()
    if wanted not in SORTS or (wanted.startswith("rating_") and source != "ratings"):
        return "recent"
    return wanted


def _split_endpoint(value: Any) -> tuple[str, str]:
    provider, _, instance = str(value or "").strip().partition(":")
    return provider.strip().upper(), instance.strip()


def _search_text(row: Mapping[str, Any]) -> str:
    raw_ids = row.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    raw_show = ids.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show if isinstance(raw_show, Mapping) else {}
    parts = [
        row.get("title"),
        row.get("year"),
        row.get("episode_label"),
        row.get("key"),
        *(f"{name}:{value}" for name, value in ids.items() if not isinstance(value, Mapping)),
        *(f"{name}:{value}" for name, value in show_ids.items() if not isinstance(value, Mapping)),
        *(endpoint[0] for endpoint in row["_endpoints"]),
    ]
    return " ".join(str(part) for part in parts if part not in (None, "")).lower()


_REVIEW_STATE: dict[str, tuple[tuple[str, int, int, bytes], str, frozenset[str]]] = {}


def _review_file_stamp() -> tuple[str, int, int, bytes]:
    from cw_platform.review_store import ReviewedIssueStore

    path = ReviewedIssueStore().path
    try:
        stat = path.stat()
        with path.open("rb") as handle:
            counter = handle.read(28)[24:28]
        return str(path), stat.st_mtime_ns, stat.st_size, counter
    except OSError:
        return str(path), 0, 0, b""


def _revision(reviewed: frozenset[str]) -> str:
    return hashlib.sha256(",".join(sorted(reviewed)).encode()).hexdigest() if reviewed else ""


def reviewed_state() -> tuple[str, frozenset[str]]:
    from cw_platform.review_store import ReviewedIssueStore

    stamp = _review_file_stamp()
    cached = _REVIEW_STATE.get("state")
    if cached and cached[0] == stamp:
        return cached[1], cached[2]
    try:
        reviewed = frozenset(ReviewedIssueStore().reviewed_signatures()) if stamp[1] else frozenset()
    except Exception:
        return (cached[1], cached[2]) if cached else ("", frozenset())
    revision = _revision(reviewed)
    _REVIEW_STATE["state"] = (stamp, revision, reviewed)
    return revision, reviewed


def review_revision() -> str:
    return reviewed_state()[0]


def _scalar_ids(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        return {}
    return {key: str(value[key]) for key in KEY_PRIORITY if value.get(key) not in (None, "", 0, False) and not isinstance(value[key], (Mapping, list))}


def _key_epoch(key: str) -> int:
    return history_epoch_from_key(key) or dw._history_key_epoch(key) or 0


@lru_cache(maxsize=65536)
def _show_token(key: str, value: str) -> str:
    return _show_id_from({"show_ids": {key: value}}) or ""


def review_keys(row: Mapping[str, Any], feature: str, *, latest: bool = False) -> set[str]:
    typ = _row_type(row)
    raw_ids = row.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    bases: set[str] = set()
    if typ in {"episode", "season"}:
        fragment = _se_fragment({"type": typ, "season": row.get("season"), "episode": row.get("episode")})
        if fragment:
            bases |= {f"{token}{fragment}".lower() for token in (_show_token(key, value) for key, value in _scalar_ids(ids.get("show_ids")).items()) if token}
    else:
        bases |= {canonical_key({"type": typ, "ids": {key: value}}) for key, value in _scalar_ids(ids).items()}
    if feature != "history":
        bases |= {str(value) for value in (row.get("id"), row.get("key"), *(row.get("aliases") or [])) if value}
        return {base for base in bases if base and base != "unknown:"}
    newest = dw._as_int(row.get("sort_epoch")) or 0
    parts = [(key, base_key_from_history_event(key), _key_epoch(key))
             for key in (str(value) for value in (row.get("_raw_keys") or [row.get("id")]) if value) if "@" in key]
    current = [part for part in parts if abs(part[2] - newest) <= dw._HISTORY_BUCKET_SECONDS]
    if latest:
        parts = current
    bases |= {base for _key, base, _epoch in current}
    keys = {key for key, _base, _epoch in parts} | {key.lower() for key, _base, _epoch in parts}
    keys |= {f"{base}@{epoch}" for _key, base, epoch in parts if epoch}
    if newest > 0:
        keys |= {f"{base}@{newest}" for base in bases if base and base != "unknown:"}
    return keys


def _row_gaps(row: Mapping[str, Any], endpoints: list[tuple[str, str]]) -> list[tuple[str, str]]:
    if not row.get("_coverage_comparable", True):
        return []
    skip = row.get("_skip") or ()
    return [endpoint for endpoint in endpoints if endpoint not in row["_endpoints"] and endpoint not in skip]


_SIGN_PREFIXES: dict[tuple[str, tuple[str, str]], Any] = {}


def _sign_prefix(feature: str, endpoint: tuple[str, str]) -> Any:
    from cw_platform.provider_instances import normalize_instance_id

    prefix = _SIGN_PREFIXES.get((feature, endpoint))
    if prefix is None:
        identity = ["item", str(feature or "").lower(), str(endpoint[0] or "").upper(), normalize_instance_id(endpoint[1]).lower()]
        prefix = _SIGN_PREFIXES[(feature, endpoint)] = hashlib.sha256((json.dumps(identity)[:-1] + ", ").encode())
    return prefix


def review_signatures(row: Mapping[str, Any], feature: str, endpoints: list[tuple[str, str]], *, latest: bool = False) -> dict[str, tuple[str, str]]:
    encoded = [(json.dumps(key) + "]").encode() for key in review_keys(row, feature, latest=latest)]
    out: dict[str, tuple[str, str]] = {}
    for endpoint in endpoints:
        prefix = _sign_prefix(feature, endpoint)
        for data in encoded:
            digest = prefix.copy()
            digest.update(data)
            out[digest.hexdigest()] = endpoint
    return out


def _row_acknowledged(row: Mapping[str, Any], feature: str, endpoints: list[tuple[str, str]], reviewed: frozenset[str]) -> frozenset[tuple[str, str]]:
    gaps = _row_gaps(row, endpoints)
    if not gaps or not row.get("key"):
        return frozenset()
    return frozenset(endpoint for signature, endpoint in review_signatures(row, feature, gaps, latest=True).items() if signature in reviewed)


def acknowledged(index: Mapping[str, Any]) -> dict[str, frozenset[tuple[str, str]]]:
    feature = COVERAGE_FEATURES.get(normalize_source(index.get("source")))
    if not feature:
        return {}
    revision, reviewed = reviewed_state()
    cached = index.get("_acknowledged")
    if cached and cached[0] == revision:
        return cached[1]
    out: dict[str, frozenset[tuple[str, str]]] = {}
    if reviewed:
        endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
        for row in _gap_rows(index, len(endpoints)):
            hit = _row_acknowledged(row, feature, endpoints, reviewed)
            if hit:
                out[str(row["key"])] = hit
    if isinstance(index, dict):
        index["_acknowledged"] = (revision, out)
    return out


def refresh_acknowledged(index: dict[str, Any], keys: list[str], before: frozenset[str], changed: set[str], undo: bool) -> None:
    feature = COVERAGE_FEATURES.get(normalize_source(index.get("source")))
    revision, reviewed = reviewed_state()
    if not feature or reviewed != (before - changed if undo else before | changed):
        return
    previous = _revision(before)
    with _CACHE_LOCK:
        others = [other for other in _INDEX_CACHE.values() if other is not index]
    cached = index.get("_acknowledged")
    if cached and cached[0] == previous:
        out = dict(cached[1])
        endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
        for row in rows_for_keys(index, keys):
            key = str(row.get("key") or "")
            hit = _row_acknowledged(row, feature, endpoints, reviewed)
            if hit:
                out[key] = hit
            else:
                out.pop(key, None)
        index["_acknowledged"] = (revision, out)
    for other in others:
        kept = other.get("_acknowledged")
        if kept and kept[0] == previous and COVERAGE_FEATURES.get(normalize_source(other.get("source"))) != feature:
            other["_acknowledged"] = (revision, kept[1])


def _gap_rows(index: Mapping[str, Any], endpoint_total: int) -> Iterator[dict[str, Any]]:
    rows = index.get("rows")
    if isinstance(rows, list):
        yield from rows
        return
    if not endpoint_total:
        return
    found = [pos for (pos,) in _store(index).query(
        "SELECT pos FROM rows WHERE comparable = 1 AND key != '' AND settled < ? ORDER BY pos", (endpoint_total,))]
    for start in range(0, len(found), pstore.CHUNK):
        part = found[start:start + pstore.CHUNK]
        fetched = _fetch(index, part)
        for pos in part:
            if pos in fetched:
                yield fetched[pos]


def _public_row(row: Mapping[str, Any], source: str, endpoints: list[tuple[str, str]],
                ack: Mapping[str, frozenset[tuple[str, str]]] | None = None) -> dict[str, Any]:
    out = {key: value for key, value in row.items() if not key.startswith("_") and key != "art_reason"}
    if source in _COVERAGE_SOURCES:
        present = row["_endpoints"]
        ratings = row.get("_ratings") or {}
        out["present"] = [
            {**_ref(endpoint), "rating": ratings[endpoint]} if endpoint in ratings else _ref(endpoint)
            for endpoint in present
        ]
        if row.get("_coverage_comparable") is False:
            out["coverage_comparable"] = False
            out["missing"] = []
        else:
            seen = (ack or {}).get(str(row.get("key") or "")) or frozenset()
            skip = _shown_skip(row)
            out["missing"] = [_ref(endpoint) for endpoint in endpoints if endpoint not in present and endpoint not in seen and endpoint not in skip]
            if seen:
                out["acknowledged"] = [_ref(endpoint) for endpoint in endpoints if endpoint in seen]
    if source == "ratings":
        out["agree"] = not row["_mismatch"]
        out["rating_adjusted"] = bool(row.get("_rating_adjusted"))
    return out


def _endpoint_summary(index: Mapping[str, Any], endpoint: tuple[str, str], source: str, acked: int = 0) -> dict[str, Any]:
    out: dict[str, Any] = {**_ref(endpoint), "count": int((index.get("endpoint_counts") or {}).get(endpoint) or 0)}
    if source in _COVERAGE_SOURCES:
        comparable = _row_count(index) - int(index.get("not_comparable") or 0)
        skipped = int((index.get("endpoint_skipped") or {}).get(endpoint) or 0)
        out["missing"] = max(0, comparable - int((index.get("endpoint_comparable") or {}).get(endpoint) or 0) - skipped - acked)
    return out


def _acked_full(seen: Any, settled: int, endpoint_total: int) -> bool:
    return bool(seen) and settled + len(seen) >= endpoint_total


def _selection(
    index: Mapping[str, Any],
    *,
    media_type: str = "all",
    provider: str = "",
    coverage: str = "all",
    missing: str = "",
    rating: Any = "",
    search: str = "",
) -> tuple[str, list[Any], bool, Callable[[str, int], bool] | None]:
    source = normalize_source(index.get("source"))
    endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
    endpoint_total = len(endpoints)
    where = ["1"]
    params: list[Any] = []

    wanted_type = _TYPE_ALIASES.get(str(media_type or "all").strip().lower(), str(media_type or "all").strip().lower())
    grouped = source in _GROUPED_SOURCES and wanted_type in {"show", _TITLES}
    if grouped and wanted_type == _TITLES:
        where.append("(type = 'movie' OR (show IS NOT NULL AND show != ''))")
    elif grouped:
        where.append("show IS NOT NULL AND show != ''")
    elif wanted_type in _TYPES[source]:
        where.append("type = ?")
        params.append(wanted_type)
    elif source == "ratings" and wanted_type == _TITLES:
        where.append("type IN ('movie', 'show')")
    elif wanted_type == "anime" and source in _GROUPED_SOURCES:
        where.append("anime = 1")
    wanted_provider, wanted_instance = _split_endpoint(provider)
    if wanted_provider:
        where.append("instr(endpoints, ?) > 0")
        params.append(pstore.endpoint_token(wanted_provider, wanted_instance or None))
    ack = acknowledged(index) if source in _COVERAGE_SOURCES else {}
    checks: list[Callable[[str, int], bool]] = []
    missing_endpoint = _split_endpoint(missing)
    if source in _COVERAGE_SOURCES and missing_endpoint in endpoints:
        token = pstore.endpoint_token(*missing_endpoint)
        where.append("comparable = 1 AND instr(endpoints, ?) = 0 AND instr(skip, ?) = 0")
        params.extend((token, token))
        if ack:
            checks.append(lambda key, _settled: missing_endpoint not in ack.get(key, ()))
    wanted_coverage = str(coverage or "all").strip().lower()
    if source in _COVERAGE_SOURCES and endpoint_total and wanted_coverage == "full":
        where.append("comparable = 1 AND settled >= ?")
        params.append(endpoint_total)
    elif source in _COVERAGE_SOURCES and endpoint_total and wanted_coverage == "partial":
        where.append("comparable = 1 AND settled < ?")
        params.append(endpoint_total)
        if ack:
            checks.append(lambda key, settled: not _acked_full(ack.get(key), settled, endpoint_total))
    elif source in _COVERAGE_SOURCES and wanted_coverage == "acknowledged":
        if ack:
            checks.append(lambda key, _settled: key in ack)
        else:
            where.append("0")
    elif source == "ratings" and wanted_coverage == "mismatch":
        where.append("mismatch = 1")
    wanted_rating = dw._rating_value({"rating": rating}) if str(rating or "").strip() else None
    if source == "ratings" and wanted_rating is not None:
        where.append("rating = ?")
        params.append(wanted_rating)
    needle = str(search or "").strip().lower()
    if needle:
        where.append("instr(search, ?) > 0")
        params.append(needle)
    post = (lambda key, settled: all(check(key, settled) for check in checks)) if checks else None
    return " AND ".join(where), params, grouped, post


def _scan(
    index: Mapping[str, Any],
    where: str,
    params: list[Any],
    order_sql: str,
    columns: tuple[str, ...],
    post: Callable[[str, int], bool] | None,
    keep: Callable[[Mapping[str, Any]], bool] | None,
) -> Iterator[tuple[Any, ...]]:
    select = ", ".join(("pos", "key", "settled", *columns))
    found = _store(index).scan(f"SELECT {select} FROM rows WHERE {where} ORDER BY {order_sql}", params)
    if keep is None:
        for record in found:
            if post is None or post(record[1], record[2]):
                yield (record[0], *record[3:])
        return
    batch: list[tuple[Any, ...]] = []
    for record in found:
        if post is None or post(record[1], record[2]):
            batch.append(record)
        if len(batch) >= pstore.CHUNK:
            yield from _kept(index, batch, keep)
            batch = []
    if batch:
        yield from _kept(index, batch, keep)


def _kept(index: Mapping[str, Any], batch: list[tuple[Any, ...]], keep: Callable[[Mapping[str, Any]], bool]) -> Iterator[tuple[Any, ...]]:
    rows = _fetch(index, [record[0] for record in batch])
    for record in batch:
        row = rows.get(record[0])
        if row is not None and keep(row):
            yield (record[0], *record[3:])


_MONTH_TEXT = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def _calendar(tz: tzinfo, lo: int, hi: int, unit: str) -> Callable[[int], str]:
    fmt = "%Y-%m" if unit == "month" else "%Y-%m-%d"

    def slow(epoch: int) -> str:
        when = _local_time(epoch, tz)
        return when.strftime(fmt) if when else ""

    first, last = _local_time(lo, tz), _local_time(hi, tz)
    if first is None or last is None:
        return slow
    starts: list[float] = []
    labels: list[str] = []
    day = date(first.year, first.month, 1 if unit == "month" else first.day)
    end = last.date()
    try:
        while day <= end:
            starts.append(datetime(day.year, day.month, day.day, tzinfo=tz).timestamp())
            labels.append(day.strftime(fmt))
            day = _month_start(day, 1) if unit == "month" else day + timedelta(days=1)
    except (OverflowError, OSError, ValueError):
        return slow

    def label(epoch: int) -> str:
        if epoch < lo or epoch > hi:
            return slow(epoch)
        at = bisect_right(starts, epoch) - 1
        return labels[at] if at >= 0 else slow(epoch)

    return label


def _month_bounds(wanted: str, tz: tzinfo) -> tuple[float, float] | None:
    match = _MONTH_TEXT.match(wanted)
    if not match:
        return None
    try:
        start = date(int(match.group(1)), int(match.group(2)), 1)
        after = _month_start(start, 1)
        return (datetime(start.year, start.month, 1, tzinfo=tz).timestamp(),
                datetime(after.year, after.month, 1, tzinfo=tz).timestamp())
    except (OverflowError, OSError, ValueError):
        return None


def _month_position(store: pstore.IndexStore, where: str, params: list[Any], order: str, cond: str, values: list[Any]) -> int | None:
    if order == "oldest":
        first = store.query(f"SELECT epoch, pos FROM rows WHERE {where} AND {cond} ORDER BY (epoch = 0), epoch, pos LIMIT 1",
                            [*params, *values])
        if not first:
            return None
        epoch, pos = first[0]
        before = "((epoch = 0) < ?) OR ((epoch = 0) = ? AND (epoch < ? OR (epoch = ? AND pos < ?)))"
        zero = int(epoch == 0)
        return store.query(f"SELECT COUNT(*) FROM rows WHERE {where} AND ({before})", [*params, zero, zero, epoch, epoch, pos])[0][0]
    first = store.query(f"SELECT MIN(pos) FROM rows WHERE {where} AND {cond}", [*params, *values])
    if not first or first[0][0] is None:
        return None
    return store.query(f"SELECT COUNT(*) FROM rows WHERE {where} AND pos < ?", [*params, first[0][0]])[0][0]


def _group_order(entry: list[Any], order: str) -> tuple[Any, ...]:
    epoch, title, score = entry[1], entry[3], entry[4]
    if order == "oldest":
        return (not epoch, epoch)
    if order == "title":
        return (title, 0, 0)
    sign = -1 if order == "rating_high" else 1
    return (score is None, sign * (score or 0))


def _grouped_entries(records: Iterator[tuple[Any, ...]]) -> list[list[Any]]:
    groups: dict[str | int, list[Any]] = {}
    decoded: dict[str, list[tuple[str, str]]] = {}
    for pos, epoch, month, show, typ, season, episode, endpoints, title, score in records:
        token = pos if typ == "movie" else show
        group = groups.get(token)
        if group is None:
            group = groups[token] = [pos, epoch, month, title, score, [], set(), set()]
        if typ == "episode":
            group[6].add((season, episode))
        if endpoints in group[7]:
            continue
        group[7].add(endpoints)
        refs = decoded.get(endpoints)
        if refs is None:
            refs = decoded[endpoints] = pstore.decode_endpoints(endpoints)
        for endpoint in refs:
            if endpoint not in group[5]:
                group[5].append(endpoint)
    return [[*group[:6], len(group[6])] for group in groups.values()]


def _mixed_query(store: pstore.IndexStore, where: str, params: list[Any]) -> list[list[Any]]:
    movies = [[*record, [], 0] for record in store.query(
        f"SELECT pos, epoch, month, title_sort, rating FROM rows WHERE {where} AND type = 'movie' ORDER BY pos", params)]
    shows = _grouped_query(store, f"{where} AND type != 'movie'", params)
    return list(heapq.merge(shows, movies, key=lambda entry: entry[0]))


def _grouped_query(store: pstore.IndexStore, where: str, params: list[Any]) -> list[list[Any]]:
    episodes = dict(store.query(
        f"SELECT show, COUNT(*) FROM (SELECT DISTINCT show, season_raw, episode_raw FROM rows WHERE {where} AND type = 'episode')"
        " GROUP BY show", params))
    refs: dict[str, list[tuple[str, str]]] = {}
    for show, text, _first in store.query(
            f"SELECT show, endpoints, MIN(pos) AS first FROM rows WHERE {where} GROUP BY show, endpoints ORDER BY first", params):
        found = refs.setdefault(show, [])
        for endpoint in pstore.decode_endpoints(text):
            if endpoint not in found:
                found.append(endpoint)
    leads = store.query(
        f"SELECT r.pos, r.epoch, r.month, r.show, r.title_sort, r.rating FROM rows r JOIN"
        f" (SELECT MIN(pos) AS lead FROM rows WHERE {where} GROUP BY show) g ON r.pos = g.lead ORDER BY r.pos", params)
    return [[pos, epoch, month, title, score, refs.get(show, []), episodes.get(show, 0)]
            for pos, epoch, month, show, title, score in leads]


def _ack_settled(index: Mapping[str, Any], ack: Mapping[str, Any]) -> Iterator[tuple[str, int]]:
    rows = index.get("rows")
    if isinstance(rows, list):
        for row in rows:
            key = str(row.get("key") or "")
            if key in ack:
                yield key, _settled(row)
        return
    keys = list(ack)
    store = _store(index)
    for start in range(0, len(keys), pstore.CHUNK):
        part = keys[start:start + pstore.CHUNK]
        marks = ",".join("?" * len(part))
        yield from store.query(f"SELECT key, settled FROM rows WHERE key IN ({marks}) ORDER BY pos", part)


def build_history_payload(
    index: Mapping[str, Any],
    *,
    media_type: str = "all",
    provider: str = "",
    coverage: str = "all",
    missing: str = "",
    sort: str = "",
    rating: Any = "",
    search: str = "",
    month: str = "",
    page: int = 1,
    page_size: int = 48,
    resolve_art: bool = True,
    include_keys: bool = False,
    display_tz: str = "UTC",
    keep: Callable[[Mapping[str, Any]], bool] | None = None,
) -> dict[str, Any]:
    source = normalize_source(index.get("source"))
    endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
    endpoint_total = len(endpoints)
    tz = display_timezone(display_tz)
    where, params, grouped, post = _selection(
        index, media_type=media_type, provider=provider, coverage=coverage, missing=missing, rating=rating, search=search,
    )
    order = normalize_sort(sort, source)
    dated = order in _DATED_SORTS
    size = _page_size(page_size)
    current = max(1, dw._as_int(page) or 1)
    wanted_month = str(month or "").strip()
    store = _store(index)
    selection_positions: list[int] = []

    utc = tz is timezone.utc
    fast = not grouped and post is None and keep is None
    bounds = None
    if fast and not utc and wanted_month and dated:
        bounds = _month_bounds(wanted_month, tz)
        fast = bounds is not None
    if fast:
        total = store.query(f"SELECT COUNT(*) FROM rows WHERE {where}", params)[0][0]
        month_counts: dict[str, int] = {}
        if dated and utc:
            month_counts = dict(store.query(
                f"SELECT month, COUNT(*) FROM rows WHERE {where} AND month != '' GROUP BY month", params))
        elif dated:
            lo, hi = store.query(f"SELECT MIN(epoch), MAX(epoch) FROM rows WHERE {where} AND epoch > 0", params)[0]
            if lo is not None:
                label = _calendar(tz, lo, hi, "month")
                for (epoch,) in store.scan(f"SELECT epoch FROM rows WHERE {where} AND epoch > 0", params):
                    text = label(epoch)
                    if text:
                        month_counts[text] = month_counts.get(text, 0) + 1
        page_count = max(1, -(-total // size))
        if wanted_month and dated:
            lower, upper = bounds or (0.0, 0.0)
            if utc:
                cond, values = ("month != '' AND month >= ?", [wanted_month]) if order == "oldest" else ("month != '' AND month <= ?", [wanted_month])
            else:
                cond, values = ("epoch > 0 AND epoch >= ?", [lower]) if order == "oldest" else ("epoch > 0 AND epoch < ?", [upper])
            position = _month_position(store, where, params, order, cond, values)
            if position is not None:
                current = position // size + 1
        current = min(current, page_count)
        start = (current - 1) * size
        ordered = f"SELECT pos FROM rows WHERE {where} ORDER BY {_ORDER_SQL[order]}"
        positions = [pos for (pos,) in store.query(f"{ordered} LIMIT ? OFFSET ?", [*params, size, start])]
        if include_keys:
            selection_positions = [pos for (pos,) in store.query(f"{ordered} LIMIT ?", [*params, SELECTION_MAX])]
        fetched = _fetch(index, positions)
        if resolve_art and fetched:
            _resolve_art(index, fetched)
        selected = [fetched[pos] for pos in positions if pos in fetched]
        if not utc:
            selected = [{**row, "_month": month_key(int(row.get("sort_epoch") or 0), tz) if row.get("sort_epoch") else ""}
                        for row in selected]
    else:
        if grouped:
            if post is None and keep is None:
                mixed = str(media_type or "").strip().lower() == _TITLES
                entries = (_mixed_query if mixed else _grouped_query)(store, where, params)
            else:
                entries = _grouped_entries(_scan(
                    index, where, params, "pos",
                    ("epoch", "month", "show", "type", "season_raw", "episode_raw", "endpoints", "title_sort", "rating"), post, keep))
            if order != "recent":
                entries.sort(key=lambda entry: _group_order(entry, order))
        else:
            entries = [[pos, epoch, month_text] for pos, epoch, month_text in
                       _scan(index, where, params, _ORDER_SQL[order], ("epoch", "month"), post, keep)]
        if not utc:
            stamps = [entry[1] for entry in entries if entry[1]]
            if stamps:
                label = _calendar(tz, min(stamps), max(stamps), "month")
                for entry in entries:
                    entry[2] = label(entry[1]) if entry[1] else ""
            del stamps
        month_counts = {}
        if dated:
            for entry in entries:
                if entry[2]:
                    month_counts[entry[2]] = month_counts.get(entry[2], 0) + 1
        total = len(entries)
        page_count = max(1, -(-total // size))
        if wanted_month and dated:
            for position, entry in enumerate(entries):
                if entry[2] and (entry[2] >= wanted_month if order == "oldest" else entry[2] <= wanted_month):
                    current = position // size + 1
                    break
        current = min(current, page_count)
        start = (current - 1) * size
        chosen = entries[start:start + size]
        fetched = _fetch(index, [entry[0] for entry in chosen])
        if grouped:
            selected = []
            movies = {pos: row for pos, row in fetched.items() if row["_type"] == "movie"}
            shows = []
            if resolve_art:
                _resolve_art(index, movies)
            for entry in chosen:
                lead = fetched.get(entry[0])
                if lead is None:
                    continue
                if entry[0] in movies:
                    selected.append({**lead, "_month": entry[2]})
                    continue
                row = _show_row(lead)
                row["_endpoints"] = list(entry[5])
                row["episodes_watched"] = entry[6]
                row.pop("_episodes", None)
                row["_month"] = entry[2]
                selected.append(row)
                shows.append(row)
            if resolve_art and shows:
                dw._resolve_missing_art_rows(shows, size="w342")
        else:
            if resolve_art and fetched:
                _resolve_art(index, fetched)
            selected = [fetched[entry[0]] if utc else {**fetched[entry[0]], "_month": entry[2]}
                        for entry in chosen if entry[0] in fetched]
            if include_keys:
                selection_positions = [entry[0] for entry in entries[:SELECTION_MAX]]
        del entries
    if not dated:
        month_counts = {}

    counts = dict(index.get("counts") or {"all": 0})
    plays = int(counts.get("all") or 0)
    stats: dict[str, Any] = {
        "plays": plays,
        "movies": counts.get("movie", 0),
        "episodes": counts.get("episode", 0),
        "endpoints": endpoint_total,
    }
    if source == "synced":
        stats["watches"] = int(index.get("watches") or plays)
    ack = acknowledged(index) if source in _COVERAGE_SOURCES else {}
    ack_counts: dict[tuple[str, str], int] = {}
    if source in _COVERAGE_SOURCES:
        stats["full"] = int(index.get("full") or 0)
        not_comparable = int(index.get("not_comparable") or 0)
        settled = 0
        if ack:
            for key, row_settled in _ack_settled(index, ack):
                seen = ack.get(key)
                if not seen:
                    continue
                for endpoint in seen:
                    ack_counts[endpoint] = ack_counts.get(endpoint, 0) + 1
                settled += _acked_full(seen, row_settled, endpoint_total)
        stats["partial"] = max(0, plays - stats["full"] - not_comparable - settled)
        if ack:
            stats["acknowledged"] = len(ack)
        if not_comparable:
            stats["not_comparable"] = not_comparable
    if source == "ratings":
        stats["mismatch"] = int(index.get("mismatch") or 0)
        stats["average"] = round(float(index.get("rating_total") or 0) / plays, 1) if plays else 0
    if source == "scrobble":
        stats["hours"] = round(float(index.get("minutes") or 0.0) / 60.0, 1)

    payload: dict[str, Any] = {
        "ok": True,
        "source": source,
        "items": [_public_row(row, source, endpoints, ack) for row in selected],
        "total": total,
        "page": current,
        "page_size": size,
        "page_count": page_count,
        "has_more": start + size < total,
        "counts": counts,
        "stats": stats,
        "providers": [{"provider": key, "count": value} for key, value in sorted((index.get("provider_counts") or {}).items())],
        "endpoints": [_endpoint_summary(index, endpoint, source, ack_counts.get(endpoint, 0)) for endpoint in endpoints],
        "sort": order,
        "months": [{"month": key, "count": month_counts[key]} for key in sorted(month_counts, reverse=True)],
    }
    if include_keys:
        if grouped:
            payload["selection"] = []
        else:
            chosen_rows = _fetch(index, selection_positions)
            payload["selection"] = [selection_entry(chosen_rows[pos]) for pos in selection_positions
                                    if pos in chosen_rows and chosen_rows[pos].get("key")]
        payload["selection_truncated"] = not grouped and total > SELECTION_MAX
    return payload


_TITLE_GROUP = " GROUP BY CASE WHEN show IS NOT NULL AND show != '' THEN 's' || show ELSE 'k' || key END"
_KIND_WHERE = {"movie": " AND type = 'movie'", "show": " AND type != 'movie'"}


def search_titles(index: Mapping[str, Any], text: str, limit: int, *, kind: str = "", browse: bool = False) -> list[dict[str, Any]]:
    needle = str(text or "").strip().casefold()
    if (not needle and not browse) or limit < 1:
        return []
    found = _store(index).query(
        "SELECT MIN(pos), COUNT(*) FROM rows WHERE instr(title_sort, ?) > 0"
        + _KIND_WHERE.get(kind, "")
        + _TITLE_GROUP
        + " ORDER BY MAX(instr(title_sort, ?) = 1) DESC, MAX(instr(title_sort, ?) > 0) DESC, MIN(pos) LIMIT ?",
        [needle, needle, needle, int(limit)],
    )
    return _title_hits(index, found)


def search_ids(index: Mapping[str, Any], needles: Sequence[str], limit: int, *, kind: str = "") -> list[dict[str, Any]]:
    marks = [f" {str(needle).strip().casefold()} " for needle in needles if str(needle or "").strip()]
    if not marks or limit < 1:
        return []
    found = _store(index).query(
        "SELECT MIN(pos), COUNT(*) FROM rows WHERE ("
        + " OR ".join("instr(' ' || search || ' ', ?) > 0" for _mark in marks)
        + ")" + _KIND_WHERE.get(kind, "") + _TITLE_GROUP + " ORDER BY MIN(pos) LIMIT ?",
        [*marks, int(limit)],
    )
    return _title_hits(index, found)


def held_tokens(store: pstore.IndexStore, tokens: Sequence[str]) -> set[str]:
    marks = ",".join("?" * len(tokens))
    return {token for (token,) in store.query(f"SELECT DISTINCT token FROM lookup WHERE token IN ({marks})", list(tokens))}


def listed_titles(index: Mapping[str, Any], tokens: Sequence[str]) -> set[str]:
    return held_tokens(_store(index), tokens)


def watched_titles(index: Mapping[str, Any], tokens: Sequence[str]) -> dict[str, dict[str, Any]]:
    marks = ",".join("?" * len(tokens))
    out: dict[str, dict[str, Any]] = {}
    for token, typ, episodes in _store(index).query(
        "SELECT lookup.token, rows.type, COUNT(DISTINCT rows.season0 || ':' || rows.episode0) FROM lookup JOIN rows ON rows.pos = lookup.pos"
        f" WHERE lookup.token IN ({marks}) GROUP BY lookup.token, rows.type",
        list(tokens),
    ):
        entry = out.setdefault(token, {"whole": False, "episodes": 0})
        if typ == "episode":
            entry["episodes"] = int(episodes)
        elif typ != "season":
            entry["whole"] = True
    return out


def rated_titles(index: Mapping[str, Any], tokens: Sequence[str]) -> dict[str, Any]:
    marks = ",".join("?" * len(tokens))
    return dict(_store(index).query(
        "SELECT lookup.token, rows.rating FROM lookup JOIN rows ON rows.pos = lookup.pos"
        f" WHERE lookup.token IN ({marks}) AND rows.type NOT IN ('season', 'episode') AND rows.rating IS NOT NULL ORDER BY rows.epoch, rows.pos DESC",
        list(tokens),
    ))


def recent_titles(index: Mapping[str, Any], limit: int) -> list[dict[str, Any]]:
    if limit < 1:
        return []
    found = _store(index).query("SELECT MIN(pos), COUNT(*) FROM rows" + _TITLE_GROUP + " ORDER BY MIN(pos) LIMIT ?", [int(limit)])
    return _title_hits(index, found, views=True)


def recent_shows(index: Mapping[str, Any], since: int, limit: int) -> list[dict[str, Any]]:
    if limit < 1:
        return []
    found = _store(index).query(
        "SELECT pos, MAX(epoch * 10000000 + season0 * 10000 + MIN(episode0, 9999)) FROM rows WHERE type = 'episode' AND epoch >= ?" + _TITLE_GROUP + " ORDER BY 2 DESC LIMIT ?",
        [int(since), int(limit)],
    )
    rows = _fetch(index, [pos for pos, _rank in found])
    return [rows[pos] for pos, _rank in found if pos in rows]


def _title_hits(index: Mapping[str, Any], found: list[tuple[Any, ...]], *, views: bool = False) -> list[dict[str, Any]]:
    rows = _fetch(index, [pos for pos, _count in found])
    hits: list[dict[str, Any]] = []
    for pos, count in found:
        row = rows.get(pos)
        if row is None:
            continue
        part = row.get("_type") in ("episode", "season") and bool(row.get("_show"))
        lead = _show_row(row) if part else row
        hit = {
            "kind": "movie" if lead.get("_type") == "movie" else "show",
            "type": str(lead.get("_type") or lead.get("type") or ""),
            "title": str(lead.get("title") or ""),
            "year": lead.get("year"),
            "ids": dict(lead.get("ids") or {}) if isinstance(lead.get("ids"), Mapping) else {},
            "tmdb": lead.get("tmdb") or None,
            "rating": None if part else dw._rating_value(lead),
            "count": int(count or 0),
        }
        season = dw._as_int(row.get("season"))
        if views and part and season is not None:
            episode = dw._as_int(row.get("episode")) if row.get("_type") == "episode" else None
            hit["view"] = {"season": season, "episode": episode}
        hits.append(hit)
    return hits


def _local_time(epoch: int, tz: tzinfo) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(epoch), tz=tz)
    except (OverflowError, OSError, ValueError):
        return None


def _day_runs(days: list[date]) -> list[tuple[date, date]]:
    runs: list[tuple[date, date]] = []
    for day in days:
        if runs and (day - runs[-1][1]).days == 1:
            runs[-1] = (runs[-1][0], day)
        else:
            runs.append((day, day))
    return runs


def _play_milestone(number: int) -> bool:
    return number in (100, 250) or (number >= 500 and number % 500 == 0)


def _journal_milestones(dated: list[tuple[str, tuple[Any, ...]]], runs: list[tuple[date, date]], with_anime: bool) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    first_anime = with_anime
    for number, (day, record) in enumerate(reversed(dated), start=1):
        key = str(record[5] or "")
        if number == 1:
            out.append({"day": day, "kind": "first", "count": 1, "key": key})
        elif _play_milestone(number):
            out.append({"day": day, "kind": "plays", "count": number, "key": key})
        if first_anime and record[4]:
            out.append({"day": day, "kind": "first_anime", "count": 1, "key": key})
            first_anime = False
    record = 0
    for start, end in runs:
        length = (end - start).days + 1
        if length >= 3 and length > record:
            out.append({"day": end.isoformat(), "kind": "streak", "count": length, "key": ""})
        record = max(record, length)
    return sorted(out, key=lambda entry: entry["day"], reverse=True)


PERIODS = ("week", "month", "year")
PERIOD_COVERS = 6


def normalize_period(value: Any) -> str:
    wanted = str(value or "").strip().lower()
    return wanted if wanted in PERIODS else "week"


def _period_anchor(value: Any, now: date) -> date:
    try:
        anchor = date.fromisoformat(str(value or "").strip()[:10])
    except ValueError:
        return now
    return min(anchor, now)


def _month_start(day: date, shift: int = 0) -> date:
    index = day.year * 12 + day.month - 1 + shift
    return date(index // 12, index % 12 + 1, 1)


def _period_bounds(period: str, anchor: date) -> tuple[date, date, date]:
    if period == "year":
        start = date(anchor.year, 1, 1)
        return start, date(anchor.year, 12, 31), start
    if period == "month":
        start = _month_start(anchor)
        return start, _month_start(anchor, 1) - timedelta(days=1), start
    return anchor - timedelta(days=6), anchor, anchor


def _period_shift(period: str, anchor: date, step: int) -> date:
    if period == "year":
        return date(anchor.year + step, 1, 1)
    if period == "month":
        return _month_start(anchor, step)
    return anchor + timedelta(days=7 * step)


def _period_buckets(period: str, start: date, end: date) -> list[str]:
    if period == "year":
        return [f"{start.year}-{month:02d}" for month in range(1, 13)]
    return [(start + timedelta(days=offset)).isoformat() for offset in range((end - start).days + 1)]


def _title_identity(record: tuple[Any, ...], fallback: str) -> str:
    return str(record[3] or fallback)


def _history_period(
    index: Mapping[str, Any],
    dated: list[tuple[str, tuple[Any, ...]]],
    *,
    source: str,
    endpoints: list[tuple[str, str]],
    period: Any,
    anchor: Any,
    now: date,
    resolve_art: bool,
) -> dict[str, Any]:
    kind = normalize_period(period)
    start, end, at = _period_bounds(kind, _period_anchor(anchor, now))
    first, last = start.isoformat(), end.isoformat()
    before_start, before_end, _before = _period_bounds(kind, _period_shift(kind, at, -1))
    previous_first, previous_last = before_start.isoformat(), before_end.isoformat()
    width = 7 if kind == "year" else 10
    entries: dict[str, list[tuple[int, str, tuple[Any, ...]]]] = {key: [] for key in _period_buckets(kind, start, end)}
    earliest = ""
    previous_plays = 0
    for day, row in dated:
        if not earliest or day < earliest:
            earliest = day
        if previous_first <= day <= previous_last:
            previous_plays += 1
        if first <= day <= last:
            entries[day[:width]].append((row[1], day, row))

    titles: set[str] = set()
    active: set[str] = set()
    buckets: list[dict[str, Any]] = []
    covers: list[int] = []
    for key, bucket in entries.items():
        bucket.sort(key=lambda entry: entry[0], reverse=True)
        picks: dict[str, list[Any]] = {}
        for _epoch, day, record in bucket:
            identity = _title_identity(record, key)
            titles.add(identity)
            active.add(day)
            if identity in picks:
                picks[identity][1] += 1
            else:
                picks[identity] = [record, 1]
        shown = list(picks.values())[:PERIOD_COVERS]
        covers.extend(record[0] for record, _count in shown)
        buckets.append({"key": key, "count": len(bucket), "titles": len(picks), "more": max(0, len(picks) - len(shown)), "items": shown})

    rows = _fetch(index, list(dict.fromkeys(covers)))
    if resolve_art and rows:
        _resolve_art(index, rows)
    for bucket in buckets:
        bucket["items"] = [{**_public_row(rows[record[0]], source, endpoints), "plays": count}
                           for record, count in bucket["items"] if record[0] in rows]

    return {
        "kind": kind,
        "anchor": at.isoformat(),
        "start": first,
        "end": last,
        "today": now.isoformat(),
        "previous": _period_shift(kind, at, -1).isoformat() if earliest and earliest < first else None,
        "next": min(_period_shift(kind, at, 1), now).isoformat() if end < now else None,
        "plays": sum(bucket["count"] for bucket in buckets),
        "previous_plays": previous_plays,
        "titles": len(titles),
        "active_days": len(active),
        "buckets": buckets,
    }


def build_history_journal(
    index: Mapping[str, Any],
    *,
    year: Any = "",
    media_type: str = "all",
    provider: str = "",
    coverage: str = "all",
    missing: str = "",
    search: str = "",
    display_tz: str = "UTC",
    keep: Callable[[Mapping[str, Any]], bool] | None = None,
    today: date | None = None,
    period: Any = "",
    anchor: Any = "",
    resolve_art: bool = True,
) -> dict[str, Any]:
    source = normalize_source(index.get("source"))
    tz = display_timezone(display_tz)
    where, params, _grouped, post = _selection(
        index, media_type=media_type, provider=provider, coverage=coverage, missing=missing, search=search,
    )
    records = [(record[0], int(record[1] or 0), *record[2:])
               for record in _scan(index, where, params, "pos", ("epoch", "type", "ident", "anime", "key"), post, keep)
               if int(record[1] or 0) > 0]
    dated: list[tuple[str, tuple[Any, ...]]] = []
    year_counts: dict[str, int] = {}
    if records:
        label = _calendar(tz, min(record[1] for record in records), max(record[1] for record in records), "day")
        for record in records:
            day = label(record[1])
            if not day:
                continue
            dated.append((day, record))
            year_counts[day[:4]] = year_counts.get(day[:4], 0) + 1
    del records
    now = today or datetime.now(tz).date()
    years = sorted(year_counts, reverse=True)
    wanted = str(year or "").strip()
    if period and not wanted:
        wanted = str(_period_anchor(anchor, now).year)
    if wanted not in year_counts:
        wanted = str(now.year) if str(now.year) in year_counts or not years else years[0]

    days: dict[str, int] = {}
    months: dict[str, int] = {}
    titles: set[str] = set()
    movies = 0
    episodes = 0
    for day, record in dated:
        if not day.startswith(wanted):
            continue
        days[day] = days.get(day, 0) + 1
        months[day[:7]] = months.get(day[:7], 0) + 1
        if record[2] == "movie":
            movies += 1
        elif record[2] == "episode":
            episodes += 1
        titles.add(_title_identity(record, day))

    best = max(days.items(), key=lambda entry: (entry[1], entry[0])) if days else None
    year_runs = _day_runs(sorted(date.fromisoformat(day) for day in days))
    all_runs = _day_runs(sorted({date.fromisoformat(day) for day, _row in dated}))
    current = 0
    if all_runs and (now - all_runs[-1][1]).days <= 1:
        current = (all_runs[-1][1] - all_runs[-1][0]).days + 1
    wanted_type = str(media_type or "all").strip().lower()

    payload: dict[str, Any] = {
        "ok": True,
        "source": source,
        "year": int(wanted),
        "years": [{"year": int(key), "count": year_counts[key]} for key in years],
        "plays": sum(days.values()),
        "titles": len(titles),
        "movies": movies,
        "episodes": episodes,
        "active_days": len(days),
        "best_day": {"day": best[0], "count": best[1]} if best else None,
        "longest_streak": max(((end - start).days + 1 for start, end in year_runs), default=0),
        "current_streak": current,
        "days": days,
        "months": months,
        "milestones": _journal_milestones(dated, all_runs, wanted_type in {"", "all"}),
    }
    if period:
        endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
        payload["period"] = _history_period(
            index,
            dated, source=source, endpoints=endpoints, period=period, anchor=anchor, now=now, resolve_art=resolve_art,
        )
    return payload


_IMDB_MEDIA_KEY = "_imdb_media"
_IMDB_STATE_KEY = "_imdb_resolve"
_IMDB_RETRY_SECONDS = 600.0
_RESOLVE_LOCK = threading.Lock()
_RESOLVER = ThreadPoolExecutor(max_workers=2, thread_name_prefix="imdb-resolve")


def _tmdb_tokens(*values: Any) -> set[str]:
    return {str(value).strip() for value in values if value not in (None, "", 0) and str(value).strip()}


def _imdb_token(value: Any) -> str:
    text = str(value or "").strip()
    return text if text.startswith("tt") and text[2:].isdecimal() else ""


def _row_tmdb_keys(row: Mapping[str, Any]) -> set[str]:
    raw_ids = row.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    raw_show = ids.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show if isinstance(raw_show, Mapping) else {}
    typ = row.get("_type")
    if typ == "movie":
        prefix, tokens, imdb = "movie", _tmdb_tokens(ids.get("tmdb"), row.get("tmdb")), ids.get("imdb")
    elif typ in {"show", "anime"}:
        prefix, tokens, imdb = "show", _tmdb_tokens(ids.get("tmdb"), row.get("tmdb"), ids.get("tmdb_show")), ids.get("imdb")
    elif typ in {"season", "episode"}:
        prefix, tokens, imdb = "show", _tmdb_tokens(show_ids.get("tmdb"), ids.get("tmdb_show"), row.get("tmdb")), show_ids.get("imdb")
    else:
        return set()
    if tokens:
        return {f"{prefix}:{token}" for token in tokens}
    imdb = _imdb_token(imdb)
    return {f"{prefix}:imdb:{imdb}"} if imdb else set()


def _imdb_media(index: Mapping[str, Any]) -> set[str]:
    found = index.get(_IMDB_MEDIA_KEY)
    if isinstance(found, (set, frozenset)):
        return set(found)
    media = {token.split(":", 1)[0] for token in _store(index).tokens_like(":imdb:")}
    if isinstance(index, dict):
        index[_IMDB_MEDIA_KEY] = media
    return media


def prepare_title_lookup(index: dict[str, Any]) -> None:
    _store(index)


def _pending_imdb(index: Mapping[str, Any], done: set[str], media: str | None) -> list[str]:
    prefix = f"{media}:imdb:" if media else ""
    return sorted(token for token in _store(index).tokens_like(":imdb:") if token.startswith(prefix) and token not in done)


def imdb_resolving(index: dict[str, Any], media: str) -> bool:
    wanted = "movie" if str(media or "").strip().lower() == "movie" else "show"
    state = index.get(_IMDB_STATE_KEY)
    if wanted not in _imdb_media(index) or not state or state["future"] is None or state["future"].done():
        return False
    return bool(_pending_imdb(index, state["done"], wanted))


def has_imdb_only_rows(index: dict[str, Any], media: str) -> bool:
    wanted = "movie" if str(media or "").strip().lower() == "movie" else "show"
    return wanted in _imdb_media(index)


def _resolve_pending(index: Mapping[str, Any], state: dict[str, Any], pending: list[str], resolve: Callable[[str, str], Any]) -> None:
    def attempt(key: str) -> tuple[bool, Any]:
        media, _, imdb = key.split(":", 2)
        try:
            return True, resolve(media, imdb)
        except Exception:
            return False, None

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(attempt, pending))
    store = _store(index)
    with _RESOLVE_LOCK:
        for key, (ok, tmdb) in zip(pending, results):
            if not ok:
                state["retry_at"] = time.time() + _IMDB_RETRY_SECONDS
                continue
            state["done"].add(key)
            token = str(tmdb or "").strip()
            if token:
                store.link_token(f"{key.split(':', 1)[0]}:{token}", key)


def resolve_imdb_rows(index: dict[str, Any], resolve: Callable[[str, str], Any], *, media: str | None = None, wait: float = 2.0) -> None:
    if not _imdb_media(index):
        return
    with _RESOLVE_LOCK:
        state = index.setdefault(_IMDB_STATE_KEY, {"done": set(), "future": None, "retry_at": 0.0})
        future = state["future"]
        if future is None or future.done():
            pending = _pending_imdb(index, state["done"], media)
            if not pending or time.time() < state["retry_at"]:
                return
            future = state["future"] = _RESOLVER.submit(_resolve_pending, index, state, pending, resolve)
    try:
        future.result(timeout=wait)
    except Exception:
        return


def rows_for_tmdb(index: dict[str, Any], media: str, tmdb: Any, imdb: Any = "") -> list[dict[str, Any]]:
    store = _store(index)
    wanted = "movie" if str(media or "").strip().lower() == "movie" else "show"
    positions = store.token_positions(f"{wanted}:{str(tmdb or '').strip()}")
    imdb = _imdb_token(imdb)
    if imdb:
        seen = set(positions)
        positions.extend(pos for pos in store.token_positions(f"{wanted}:imdb:{imdb}") if pos not in seen)
    if not positions:
        return []
    rows = _fetch(index, positions)
    return [rows[pos] for pos in positions if pos in rows]


def _show_rating_row(item: Mapping[str, Any]) -> dict[str, Any]:
    raw_ids = item.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    raw_show = ids.get("show_ids")
    show_ids: Mapping[str, Any] = raw_show if isinstance(raw_show, Mapping) else {}
    return {"type": "show", "title": item.get("title"), "ids": dict(show_ids)}


def attach_user_ratings(items: Any, ratings_index: dict[str, Any]) -> None:
    store = _store(ratings_index)
    plans: list[tuple[dict[str, Any], list[list[str]]]] = []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        candidates = [item]
        if str(item.get("type") or "").lower() in {"episode", "season"}:
            candidates.append(_show_rating_row(item))
        plans.append((item, [[str(alias) for alias in dw._rating_aliases(row)] for row in candidates]))
    if not plans:
        return
    lookup = store.ratings_for(alias for _item, groups in plans for aliases in groups for alias in aliases)
    for item, groups in plans:
        for aliases in groups:
            found = next((lookup[alias] for alias in aliases if alias in lookup), None)
            if found is not None:
                item["user_rating"] = found
                break


def _held_whole(rows: list[dict[str, Any]], *, show_ids: bool = False) -> dict[str, Any]:
    ordered = sorted(rows, key=lambda row: int(row.get("sort_epoch") or 0), reverse=True)
    ids: dict[str, Any] = {}
    for row in ordered:
        own = dw._ids(row)
        for name, value in dw._as_dict(own.get("show_ids") if show_ids else own).items():
            if value not in (None, "") and not isinstance(value, (Mapping, list)):
                ids.setdefault(name, value)
    holders = list(dict.fromkeys(tuple(endpoint) for row in ordered for endpoint in row.get("_endpoints") or []))
    return {"epoch": int(ordered[0].get("sort_epoch") or 0), "ids": ids, "present": [_ref(endpoint) for endpoint in holders]}


def title_presence(index: dict[str, Any], media: str, tmdb: Any, imdb: Any = "") -> dict[str, Any] | None:
    rows = rows_for_tmdb(index, media, tmdb, imdb)
    if not rows:
        return None
    source = normalize_source(index.get("source"))
    endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
    present: list[tuple[str, str]] = []
    for row in rows:
        for endpoint in row.get("_endpoints") or []:
            if endpoint not in present:
                present.append(endpoint)
    newest = max(rows, key=lambda row: int(row.get("sort_epoch") or 0))
    out: dict[str, Any] = {
        "count": sum(max(1, dw._as_int(row.get("watch_count")) or 1) for row in rows) if source == "synced" else len(rows),
        "last_epoch": int(newest.get("sort_epoch") or 0),
        "present": [_ref(endpoint) for endpoint in present],
        "missing": [_ref(endpoint) for endpoint in endpoints if endpoint not in present],
    }
    if newest.get("key"):
        out["entry"] = selection_entry(newest)
    if source == "ratings":
        own = [row for row in rows if row.get("_type") not in {"season", "episode"}]
        latest = max(own, key=lambda row: int(row.get("sort_epoch") or 0)) if own else {}
        latest_endpoints = latest.get("_endpoints") or []
        out["rating"] = latest.get("rating")
        out["agree"] = not latest.get("_mismatch")
        out["rating_adjusted"] = bool(latest.get("_rating_adjusted"))
        out["present"] = _rated_refs(latest)
        latest_skip = _shown_skip(latest)
        out["missing"] = [_ref(endpoint) for endpoint in endpoints if endpoint not in latest_endpoints and endpoint not in latest_skip]
        if latest.get("key"):
            out["entry"] = selection_entry(latest)
        else:
            out.pop("entry", None)
        seasons = _newest_child_rows(rows, "season")
        if seasons:
            out["seasons"] = [
                {"season": season, "rating": row.get("rating"), "epoch": int(row.get("sort_epoch") or 0), "present": _rated_refs(row)}
                for (season, _), row in sorted(seasons.items())
            ]
    if source == "synced":
        whole = [row for row in rows if row.get("_type") == "show"]
        if whole:
            out["whole"] = _held_whole(whole)
        watched_seasons: dict[int, list[dict[str, Any]]] = {}
        for row in rows:
            number = dw._as_int(row.get("season"))
            if row.get("_type") == "season" and number is not None:
                watched_seasons.setdefault(number, []).append(row)
        if watched_seasons:
            out["seasons"] = [{"season": number, **_held_whole(held, show_ids=True)} for number, held in sorted(watched_seasons.items())]
    episodes: dict[tuple[int, int], int] = {}
    episode_endpoints: dict[tuple[int, int], list[tuple[str, str]]] = {}
    for row in rows:
        season = dw._as_int(row.get("season"))
        episode = dw._as_int(row.get("episode"))
        if row.get("_type") != "episode" or season is None or episode is None:
            continue
        epoch = int(row.get("sort_epoch") or 0)
        episodes[(season, episode)] = max(episodes.get((season, episode), 0), epoch)
        refs = episode_endpoints.setdefault((season, episode), [])
        for endpoint in row.get("_endpoints") or []:
            if endpoint not in refs:
                refs.append(endpoint)
    if episodes:
        rated = _newest_child_rows(rows, "episode") if source == "ratings" else {}
        out["episodes"] = [
            {
                "season": season, "episode": episode, "epoch": epoch,
                "present": _rated_refs(rated[(season, episode)]) if (season, episode) in rated else [_ref(endpoint) for endpoint in episode_endpoints[(season, episode)]],
                **({"rating": rated[(season, episode)].get("rating")} if (season, episode) in rated else {}),
            }
            for (season, episode), epoch in sorted(episodes.items())
        ]
    return out


def _rated_refs(row: Mapping[str, Any]) -> list[dict[str, Any]]:
    ratings = row.get("_ratings") or {}
    return [
        {**_ref(endpoint), "rating": ratings[endpoint]} if endpoint in ratings else _ref(endpoint)
        for endpoint in row.get("_endpoints") or []
    ]


def _newest_child_rows(rows: list[dict[str, Any]], kind: str) -> dict[tuple[int, int | None], dict[str, Any]]:
    out: dict[tuple[int, int | None], dict[str, Any]] = {}
    for row in rows:
        season = dw._as_int(row.get("season"))
        episode = dw._as_int(row.get("episode")) if kind == "episode" else None
        if row.get("_type") != kind or season is None or kind == "episode" and episode is None:
            continue
        key = (season, episode)
        if key not in out or int(row.get("sort_epoch") or 0) > int(out[key].get("sort_epoch") or 0):
            out[key] = row
    return out


def title_watch_history(indices: list[dict[str, Any]], media: str, tmdb: Any, imdb: Any = "") -> list[dict[str, Any]]:
    watches: dict[tuple[int | None, int | None], list[int]] = {}
    for index in indices:
        for row in rows_for_tmdb(index, media, tmdb, imdb):
            season = dw._as_int(row.get("season")) if media != "movie" else None
            episode = dw._as_int(row.get("episode")) if media != "movie" else None
            if media != "movie" and (season is None or episode is None):
                continue
            epochs = row.get("watch_epochs") or [row.get("sort_epoch")]
            for value in epochs:
                epoch = dw._as_int(value) or 0
                if epoch > 0:
                    watches.setdefault((season, episode), []).append(epoch)
    plays = [
        {"epoch": epoch, **({"season": season, "episode": episode} if season is not None else {})}
        for (season, episode), epochs in watches.items()
        for epoch in dw._distinct_watches(epochs)
    ]
    return sorted(plays, key=lambda play: play["epoch"], reverse=True)


TITLE_PLAYS_MAX = 50


def _undated_watch(item: Mapping[str, Any]) -> bool:
    if item.get("watched") is not True or history_epoch_from_item(item) is not None:
        return False
    return item.get("_cw_watched_state") is True or item.get("_wetrakr_watched_at_unknown") is True


def title_plays(state: Any, tracker_items: Any, user_filter: Mapping[str, Any] | None, tmdb: Any, imdb: Any = "") -> list[dict[str, Any]]:
    return title_play_summary(state, tracker_items, user_filter, tmdb, imdb)["plays"]


def _title_watches(
    state: Any, tracker_items: Any, user_filter: Mapping[str, Any] | None, tmdb: Any, imdb: Any = "", episode: tuple[int, int] | None = None,
) -> list[tuple[int, tuple[str, str], str, dict[str, Any]]]:
    wanted = str(tmdb or "").strip()
    wanted_imdb = _imdb_token(imdb)
    found: dict[tuple[Any, ...], tuple[int, tuple[str, str], str, dict[str, Any]]] = {}
    if not wanted:
        return []

    def matches(item: dict[str, Any]) -> bool:
        own = str(dw._tmdb_id(item) or "").strip()
        if own:
            return own == wanted
        return bool(wanted_imdb) and _imdb_token(dw._ids(item).get("imdb")) == wanted_imdb

    def wanted_kind(item: dict[str, Any]) -> bool:
        if episode is None:
            return dw._media_type(item) == "movie"
        return dw._media_type(item) == "episode" and (dw._as_int(item.get("season")), dw._as_int(item.get("episode"))) == episode

    def add(raw_key: Any, item: dict[str, Any], sources: list[dict[str, str]]) -> None:
        if not wanted_kind(item) or not matches(item):
            return
        if str(item.get("_stremio_watched_at_fallback") or "").strip():
            return
        if _undated_watch(item):
            epoch = 0
        else:
            epoch = int(history_epoch_from_item(item) or history_epoch_from_key(str(raw_key)) or 0)
            if epoch <= 0:
                return
        for endpoint in _row_endpoints({"sources": sources}):
            watch = (endpoint, epoch) if epoch else (endpoint, 0, base_key_from_history_event(str(raw_key)))
            kept = found.get(watch)
            if kept is None or (is_history_event_key(str(raw_key)) and not is_history_event_key(kept[2])):
                found[watch] = (epoch, endpoint, str(raw_key), item)

    for raw_key, raw_item in (_resolve(tracker_items) or {}).items():
        item = dw._unwrap_history_item(raw_item)
        sources = [source for source in dw._sources_from_item(item) if dw._sources_match_user([source], user_filter)]
        if sources:
            add(raw_key, item, sources)
    for provider, instance, block in dw._history_provider_blocks(_resolve(state) or {}, user_filter):
        ref = dw._provider_ref(provider, instance)
        for raw_key, raw_item in dw._feature_items(block, "history").items():
            add(raw_key, dw._unwrap_history_item(raw_item), [ref])
    return list(found.values())


def title_play_summary(
    state: Any, tracker_items: Any, user_filter: Mapping[str, Any] | None, tmdb: Any, imdb: Any = "", episode: tuple[int, int] | None = None,
) -> dict[str, Any]:
    found = _title_watches(state, tracker_items, user_filter, tmdb, imdb, episode)
    holders: dict[tuple[str, str], dict[str, Any]] = {}
    for epoch, endpoint, _raw_key, _item in found:
        holder = holders.setdefault(endpoint, {**_ref(endpoint), "watches": 0, "dated": 0, "undated": 0})
        holder["watches"] += 1
        holder["dated" if epoch > 0 else "undated"] += 1
    dated = dw._distinct_watches(entry[0] for entry in found if entry[0] > 0 and entry[1][0] != "STREMIO") if episode is not None else []
    known = dated[0] if len(dated) == 1 else 0
    placed = [(known if known and own and endpoint[0] == "STREMIO" else own, own, endpoint, raw_key, item) for own, endpoint, raw_key, item in found]
    plays: list[dict[str, Any]] = []
    truncated = False
    for epoch, own, endpoint, raw_key, item in sorted(placed, key=lambda entry: entry[0], reverse=True):
        last = plays[-1] if plays else None
        same = last is not None and (last["epoch"] == epoch == 0 or (epoch > 0 and last["epoch"] - epoch <= dw._HISTORY_BUCKET_SECONDS))
        play = last if same else None
        if play is None:
            if len(plays) >= TITLE_PLAYS_MAX:
                truncated = True
                break
            if episode is None:
                play = {"epoch": epoch, "type": "movie", "title": dw._title(item), "year": dw._year(item), "ids": dw._ids(item), "present": []}
            else:
                play = {"epoch": epoch, "type": "episode", "season": episode[0], "episode": episode[1], "show_ids": dw._ids(item).get("show_ids") or {}, "present": []}
            plays.append(play)
        if any(ref["provider"] == endpoint[0] and ref["instance"] == endpoint[1] for ref in play["present"]):
            continue
        play["present"].append({**_ref(endpoint), "key": raw_key, "epoch": own, "event": is_history_event_key(raw_key)})
    for play in plays:
        for field in ("title", "year", "ids", "show_ids"):
            if play.get(field) in (None, "", {}):
                play.pop(field, None)
    return {"plays": plays, "holders": [holders[key] for key in sorted(holders)], "truncated": truncated}


SELECTION_MAX = 1000
_SELECTION_FIELDS = ("id", "type", "title", "year", "season", "episode", "ids", "sort_epoch", "rating")


def selection_entry(row: Mapping[str, Any]) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "key": row["key"],
        "aliases": list(row.get("aliases") or []),
        "present": [_ref(endpoint) for endpoint in row.get("_endpoints") or []],
    }
    for field in _SELECTION_FIELDS:
        if row.get(field) not in (None, "", [], {}):
            entry[field] = row[field]
    return entry
