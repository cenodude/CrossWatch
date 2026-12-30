# SIMKL Module for history sync
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.history_events import has_history_watch
from cw_platform.interactive_reads import replaying, retaining
from cw_platform.run_control import cancel_requested, raise_if_cancelled

import json
import re
import time
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from itertools import chain
from typing import Any, Iterable, Mapping, cast

from cw_platform.anime_mapping.episodes import SourceCoordinate, resolve_absolute, resolve_source_coordinate
from cw_platform.anime_mapping.service import (
    PAIR_FEATURE_OPTIONS_KEY,
    mapping_enabled_for_feature,
    runtime_pair_feature_options,
)
from cw_platform.anime_mapping.storage import query_native_identity
from cw_platform.id_map import minimal as id_minimal, movie_part, part_fragment
from cw_platform.history_dates import is_unknown_watch, unknown_watch
from cw_platform.history_events import history_sync_key

from .._log import log as cw_log
from ._common import (
    _pair_scope,
    SIMKLFetchError,
    REWATCH_ACCOUNT_TYPES,
    account_type,
    activity_gated_read,
    adapter_headers,
    get_all_items,
    cache_anime_mappings,
    fetch_activities,
    extract_latest_ts,
    get_watermark,
    load_json_state,
    maybe_map_tvdb_ids,
    normalize_flat_watermarks,
    simkl_api_params_from_headers,
    key_of as simkl_key_of,
    normalize as simkl_normalize,
    save_json_state,
    slug_to_title,
    update_watermark_if_new,
    state_file,
    write_lock_held,
)

BASE = "https://api.simkl.com"
URL_ALL_ITEMS = f"{BASE}/sync/all-items"
URL_ADD_TO_LIST = f"{BASE}/sync/add-to-list"
URL_ADD = f"{BASE}/sync/history"
URL_REMOVE = f"{BASE}/sync/history/remove"
URL_EDIT_DATES = f"{BASE}/sync/history/edit-dates"
URL_REDIRECT = f"{BASE}/redirect"
URL_ANIME_EPISODES = f"{BASE}/anime/episodes"
_CACHE_SCHEMA = 7


def _unresolved_path() -> str:
    return str(state_file("simkl_history.unresolved.json"))


def _anime_resolve_path() -> str:
    return str(state_file("simkl_history.anime_resolve.json"))


def _anime_episode_map_path() -> str:
    return str(state_file("simkl_history.anime_episode_map.json"))


def _anime_episode_alias_path() -> str:
    return str(state_file("simkl_history.anime_episode_alias.json"))


def _source_alias_path() -> str:
    return str(state_file("simkl_history.source_alias.json"))


ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb")
_MOVIE_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl")  # anime IDs excluded to prevent SIMKL misrouting to anime bucket
_EPISODE_LOOKUP_ID_KEYS = ("tvdb", "anidb")


_REWATCH_ACCOUNT_WARNED: set[str] = set()


def _rewatch_account_ok(adapter: Any) -> bool:
    try:
        session = adapter.client.session
        headers = adapter_headers(adapter)
        timeout = float(getattr(adapter.cfg, "timeout", 15.0) or 15.0)
        tier = account_type(session, headers, timeout=timeout)
    except Exception:
        tier = ""
    if tier in REWATCH_ACCOUNT_TYPES:
        return True
    marker = tier or "unknown"
    if marker not in _REWATCH_ACCOUNT_WARNED:
        _REWATCH_ACCOUNT_WARNED.add(marker)
        _warn("rewatch_disabled", reason="simkl_account_not_pro_vip", account_type=marker)
    return False


def _rewatches_enabled(adapter: Any) -> bool:
    cfg = getattr(adapter, "config", None)
    if not (isinstance(cfg, Mapping) and cfg.get("_cw_history_rewatches")):
        return False
    return _rewatch_account_ok(adapter)


def _params(headers: Mapping[str, str], *, rewatches: bool = False, **extra: Any) -> dict[str, Any]:
    params = simkl_api_params_from_headers(headers, **extra)
    if rewatches:
        params["allow_rewatch"] = "yes"
    return params


def _copy_rewatch_fields(dst: dict[str, Any], src: Mapping[str, Any]) -> None:
    for key in ("rewatch_id", "rewatch_status", "is_rewatch", "history_id"):
        value = src.get(key)
        if value not in (None, ""):
            dst[key] = value
    if src.get("rewatch_id") not in (None, ""):
        dst["_simkl_rewatch_id"] = src.get("rewatch_id")
    if src.get("history_id") not in (None, ""):
        dst["_simkl_history_id"] = src.get("history_id")


def _add_rewatch_payload_fields(dst: dict[str, Any], src: Mapping[str, Any]) -> None:
    for key in ("rewatch_id", "_simkl_rewatch_id", "history_id", "_simkl_history_id"):
        value = src.get(key)
        if value not in (None, ""):
            dst["rewatch_id" if "rewatch" in key else "history_id"] = value
            return

def _maybe_map_tvdb(adapter: Any, ids: Mapping[str, Any]) -> dict[str, str]:
    def _fetch_rows() -> Iterable[Mapping[str, Any]]:
        headers = _headers(adapter, force_refresh=True)
        try:
            resp = adapter.client.session.get(
                f"{BASE}/sync/all-items/anime",
                headers=headers,
                params=simkl_api_params_from_headers(headers, extended="full_anime_seasons"),
                timeout=adapter.cfg.timeout,
            )
            data = resp.json() if resp.ok else {}
        except Exception:
            return []
        if isinstance(data, Mapping):
            rows = data.get("anime")
            return rows if isinstance(rows, list) else []
        return data if isinstance(data, list) else []

    return maybe_map_tvdb_ids(adapter, ids, fetch_rows=_fetch_rows)


def _dedupe_history_movies(out: dict[str, dict[str, Any]]) -> None:
    if not out:
        return

    bucket_ids: dict[str, dict[str, Any]] = {}
    by_tvdb: dict[str, list[str]] = {}
    by_tmdb: dict[str, list[str]] = {}

    for event_key, item in out.items():
        if not isinstance(item, Mapping):
            continue
        if str(item.get("type") or "").lower() != "movie" or movie_part(item):
            continue
        bucket_key = event_key.split("@", 1)[0]
        ids = dict(item.get("ids") or {})
        if not ids:
            continue
        if bucket_key in bucket_ids:
            continue
        bucket_ids[bucket_key] = ids
        tvdb = (str(ids.get("tvdb") or "")).strip()
        tmdb = (str(ids.get("tmdb") or "")).strip()
        if tvdb:
            by_tvdb.setdefault(tvdb, []).append(bucket_key)
        if tmdb:
            by_tmdb.setdefault(tmdb, []).append(bucket_key)

    if not bucket_ids:
        return

    drop_buckets: set[str] = set()

    def pick(groups: dict[str, list[str]]) -> None:
        for _gid, keys in groups.items():
            if len(keys) < 2:
                continue
            canonical: str | None = None

            for k in keys:
                ids = bucket_ids.get(k) or {}
                if ids.get("plex") or ids.get("guid"):
                    canonical = k
                    break
            if canonical is None:
                canonical = keys[0]
            for k in keys:
                if k != canonical:
                    drop_buckets.add(k)

    pick(by_tvdb)
    pick(by_tmdb)

    if not drop_buckets:
        return

    to_drop: list[str] = [
        ek for ek in list(out.keys())
        if ek.split("@", 1)[0] in drop_buckets
    ]
    for ek in to_drop:
        out.pop(ek, None)

    _dbg("index_reconcile", reason="dedupe_applied", strategy="prefer_plex_guid", buckets=len(drop_buckets), events=len(to_drop))

def _safe_int(value: Any) -> int:
    try:
        n = int(value)
        return n if n > 0 else 0
    except Exception:
        return 0


def _int_or_none(value: Any) -> int | None:
    try:
        return int(value)
    except Exception:
        return None


def _chunk_items(seq: list[Mapping[str, Any]], n: int) -> Iterable[list[Mapping[str, Any]]]:
    size = max(1, int(n or 1))
    for i in range(0, len(seq), size):
        yield seq[i : i + size]

def _log(msg: str, *, level: str = "debug", **fields: Any) -> None:
    cw_log("SIMKL", "history", level, msg, **fields)


def _dbg(event: str, **fields: Any) -> None:
    _log(event, level="debug", **fields)


def _info(event: str, **fields: Any) -> None:
    _log(event, level="info", **fields)


def _warn(event: str, **fields: Any) -> None:
    _log(event, level="warn", **fields)


def _now_epoch() -> int:
    return int(time.time())


def _as_epoch(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    if isinstance(value, str):
        try:
            return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
        except Exception:
            return None
    return None


def _as_iso(ts: int) -> str:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (
        (epoch + timedelta(seconds=int(ts)))
        .isoformat()
        .replace("+00:00", "Z")
    )


def _history_activity_markers(acts: Mapping[str, Any]) -> tuple[str | None, str | None, str | None, str | None, str | None, str | None]:
    movie_latest = extract_latest_ts(acts, (("movies", "all"), ("movies", "completed")))
    show_latest = extract_latest_ts(acts, (("tv_shows", "all"), ("shows", "all"), ("tv_shows", "watching"), ("shows", "watching"), ("tv_shows", "completed"), ("shows", "completed")))
    anime_latest = extract_latest_ts(acts, (("anime", "all"), ("anime", "watching"), ("anime", "completed")))
    movie_removed = extract_latest_ts(acts, (("movies", "removed_from_list"), ("movies", "removed")))
    show_removed = extract_latest_ts(acts, (("tv_shows", "removed_from_list"), ("shows", "removed_from_list"), ("tv_shows", "removed"), ("shows", "removed")))
    anime_removed = extract_latest_ts(acts, (("anime", "removed_from_list"), ("anime", "removed")))
    return movie_latest, show_latest, anime_latest, movie_removed, show_removed, anime_removed


def _headers(adapter: Any, *, force_refresh: bool = False) -> dict[str, str]:
    return adapter_headers(adapter, force_refresh=force_refresh)


def _ids_of(obj: Mapping[str, Any]) -> dict[str, Any]:
    ids = dict(obj.get("ids") or {})
    return {k: ids[k] for k in ID_KEYS if ids.get(k)}


def _episode_lookup_ids(item: Mapping[str, Any]) -> dict[str, str]:
    ids = dict(item.get("ids") or {})
    return {k: str(ids[k]) for k in _EPISODE_LOOKUP_ID_KEYS if ids.get(k)}


def _scalar_id(value: Any) -> str:
    if isinstance(value, (Mapping, list, tuple, set)):
        return ""
    if value in (None, "", True, False):
        return ""
    return str(value).strip()


def _episode_exact_ids(node: Mapping[str, Any]) -> dict[str, str]:
    raw = node.get("ids")
    ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    out: dict[str, str] = {}
    for field, keys in (("tvdb", ("tvdb", "tvdb_id")), ("anidb", ("anidb", "anidb_id"))):
        found = ""
        for key in keys:
            found = _scalar_id(ids.get(key))
            if found:
                break
        if not found:
            for key in keys:
                found = _scalar_id(node.get(key))
                if found:
                    break
        if found:
            out[field] = found
    return out


def _raw_show_ids(item: Mapping[str, Any]) -> dict[str, Any]:
    return dict(item.get("show_ids") or {})


def _thaw_key(item: Mapping[str, Any]) -> str:
    event_key = str(item.get("_cw_event_key") or "").strip() if item.get("_cw_rewatch_sync") is True else ""
    if event_key:
        return event_key
    typ = str(item.get("type") or "").lower()
    return simkl_key_of(item) if typ == "episode" else simkl_key_of(id_minimal(item))


def _show_ids_of_episode(item: Mapping[str, Any]) -> dict[str, Any]:
    show_ids = _raw_show_ids(item)
    return {k: show_ids[k] for k in ID_KEYS if show_ids.get(k)}


def _scope_ids_for_freeze(item: Mapping[str, Any]) -> dict[str, Any]:
    typ = str(item.get("type") or "").lower()
    if typ in ("season", "episode"):
        scoped = _show_ids_of_episode(item)
        if scoped:
            return scoped
    return _ids_of(item)


def _load_json(path: str) -> dict[str, Any]:
    return load_json_state(path)


def _save_json(path: str, data: Mapping[str, Any]) -> None:
    save_json_state(path, data)


def _is_null_env(row: Any) -> bool:
    return isinstance(row, Mapping) and row.get("type") == "null" and row.get("body") is None


def _load_unresolved() -> dict[str, Any]:
    return _load_json(_unresolved_path())


def _save_unresolved(data: Mapping[str, Any]) -> None:
    _save_json(_unresolved_path(), data)


def _freeze(
    item: Mapping[str, Any],
    *,
    action: str,
    reasons: list[str],
    ids_sent: Mapping[str, Any],
    watched_at: str | None,
) -> None:
    key = _thaw_key(item)
    data = _load_unresolved()
    row = data.get(key) or {
        "feature": "history",
        "action": action,
        "first_seen": _now_epoch(),
        "attempts": 0,
    }
    row.update({"item": id_minimal(item), "last_attempt": _now_epoch()})
    existing_reasons: list[str] = list(row.get("reasons", [])) if isinstance(row.get("reasons"), list) else []
    row["reasons"] = sorted(set(existing_reasons) | set(reasons or []))
    row["ids_sent"] = dict(ids_sent or {})
    if watched_at:
        row["watched_at"] = watched_at
    row["attempts"] = int(row.get("attempts", 0)) + 1
    data[key] = row
    _save_unresolved(data)


def _unfreeze(keys: Iterable[str]) -> None:
    data = _load_unresolved()
    changed = False
    for key in set(keys or []):
        if key in data:
            del data[key]
            changed = True
    if changed:
        _save_unresolved(data)



def _slug_to_title(slug: str | None) -> str:
    return slug_to_title(slug)


def _cache_path() -> str:
    return str(state_file("simkl.history.cache.json"))


def _cache_load() -> dict[str, dict[str, Any]]:
    data = _load_json(_cache_path())
    if not isinstance(data, dict):
        return {}
    if int(data.get("schema") or 0) != _CACHE_SCHEMA:
        return {}
    items = data.get("items")
    if not isinstance(items, dict):
        return {}
    out = {str(k): dict(v) for k, v in items.items() if isinstance(v, Mapping)}
    pruned = [k for k, v in out.items() if str((v or {}).get("type") or "").lower() == "season"]
    if pruned:
        for k in pruned:
            out.pop(k, None)
        _cache_save(out)
        _dbg("cache_pruned", reason="unsupported_season_rollups", count=len(pruned))
    return out


def _cache_doc_mode() -> bool:
    data = _load_json(_cache_path())
    return bool(data.get("rewatches")) if isinstance(data, dict) else False


def _cache_doc_is_stale(rewatches: bool | None = None) -> bool:
    data = _load_json(_cache_path())
    if not isinstance(data, dict) or not data:
        return False
    if int(data.get("schema") or 0) != _CACHE_SCHEMA:
        return True
    return rewatches is not None and bool(data.get("rewatches")) != bool(rewatches)


def _cache_save(items: Mapping[str, Any], *, rewatches: bool | None = None) -> None:
    mode = _cache_doc_mode() if rewatches is None else bool(rewatches)
    if any(isinstance(row, Mapping) and "_cw_simkl_native" in row for row in items.values()):
        items = {key: {field: value for field, value in row.items() if field != "_cw_simkl_native"} for key, row in items.items()}
    _save_json(
        _cache_path(),
        {"schema": _CACHE_SCHEMA, "generated_at": _as_iso(_now_epoch()), "rewatches": mode, "items": dict(items)},
    )


def _with_native_identity(item: Mapping[str, Any], info: Mapping[str, Any] | None) -> Mapping[str, Any]:
    if not info:
        return item
    record_id = str(info.get("simkl_record_id") or "").strip()
    if not record_id:
        return item
    out = dict(item)
    out["simkl_bucket"] = "anime"
    if str(out.get("type") or "").lower() == "episode":
        show_ids = dict(out.get("show_ids") or {})
        show_ids["simkl"] = record_id
        out["show_ids"] = show_ids
        native_number = _int_or_none(info.get("native_episode_number"))
        if native_number is not None and native_number > 0:
            out["_simkl_episode_number"] = native_number
    else:
        ids = dict(out.get("ids") or {})
        ids["simkl"] = record_id
        out["ids"] = ids
    if _thaw_key(out) != _thaw_key(item):
        return item
    return out


_INJECT_GRACE_SEC = 3600


def _has_expired_injection(cached: Mapping[str, Any]) -> bool:
    now_epoch = int(time.time())
    for v in (cached or {}).values():
        if not isinstance(v, Mapping):
            continue
        injected_at = _int_or_none(v.get("_cw_injected_at"))
        if injected_at is not None and (now_epoch - injected_at) > _INJECT_GRACE_SEC:
            return True
    return False


def _inject_adds_into_cache(items_list: list[Mapping[str, Any]]) -> None:
    """Inject newly-written items into the history cache immediately after a write.

    SIMKL's /sync/all-items?date_from filters by watched_at, not by ingestion time.
    Items added with historical watched_at dates (older than the current watermark)
    will never appear in future delta fetches, causing the orchestrator to re-plan
    them as missing on every sync. Updating the cache here prevents that loop.
    """
    if not items_list:
        return
    to_inject: dict[str, dict[str, Any]] = {}
    for item in items_list:
        if not isinstance(item, Mapping):
            continue
        watched_at = str(item.get("watched_at") or "").strip()
        if not watched_at:
            continue
        ts = _as_epoch(watched_at)
        if ts is None:
            continue
        bucket_key = simkl_key_of(item)
        if not bucket_key:
            continue
        event_key = f"{bucket_key}@{ts}"
        item_type = str(item.get("type") or "").lower()
        entry: dict[str, Any] = {"type": item_type, "watched": True, "watched_at": watched_at}
        if item.get("ids"):
            entry["ids"] = {k: v for k, v in item["ids"].items() if v}
        if item.get("show_ids"):
            entry["show_ids"] = {k: v for k, v in item["show_ids"].items() if v}
        if item_type == "season":
            continue
        if item_type == "episode":
            entry["season"] = item.get("season")
            entry["episode"] = item.get("episode")
            entry["series_title"] = item.get("series_title")
            entry["simkl_bucket"] = str(item.get("simkl_bucket") or "shows").strip().lower() or "shows"
            native_number = _int_or_none(item.get("_simkl_episode_number"))
            if native_number is not None and native_number > 0:
                entry["_simkl_episode_number"] = native_number
        else:
            entry["title"] = item.get("title")
            entry["year"] = item.get("year")
            bucket = str(item.get("simkl_bucket") or "").strip().lower()
            entry["simkl_bucket"] = bucket if bucket in {"movies", "shows", "anime"} else ("movies" if item_type == "movie" else "shows")
            anime_type = str(item.get("anime_type") or "").strip().lower()
            if anime_type:
                entry["anime_type"] = anime_type
            part = movie_part(item)
            if part:
                entry["part"] = part
        scope = _history_scope(entry, event_key=event_key)
        if scope:
            entry["_cw_scope"] = scope
        entry["_cw_injected_at"] = int(time.time())
        to_inject[event_key] = entry

    if not to_inject:
        return
    cached = _cache_load()
    cached.update(to_inject)
    _cache_save(cached)
    _dbg("cache_injected", count=len(to_inject))


def _response_bucket(simkl_type: Any) -> str | None:
    typ = str(simkl_type or "").strip().lower()
    if typ in {"movie", "movies"}:
        return "movies"
    if typ in {"show", "shows", "tv", "tv_show", "tv_shows"}:
        return "shows"
    if typ == "anime":
        return "anime"
    return None


def _response_classification(row: Any) -> dict[str, str]:
    if not isinstance(row, Mapping):
        return {}
    response = row.get("response")
    src: Mapping[str, Any] = response if isinstance(response, Mapping) else row
    out: dict[str, str] = {}
    bucket = _response_bucket(src.get("simkl_type") or src.get("type") or row.get("simkl_type"))
    if bucket:
        out["simkl_bucket"] = bucket
    anime_type = src.get("anime_type") or src.get("animeType") or row.get("anime_type") or row.get("animeType")
    if isinstance(anime_type, str) and anime_type.strip():
        out["anime_type"] = anime_type.strip().lower()
    status = src.get("status") or row.get("status")
    if isinstance(status, str) and status.strip():
        out["simkl_status"] = status.strip().lower()
    return out


def _response_ids(row: Any) -> dict[str, str]:
    if not isinstance(row, Mapping):
        return {}
    response = row.get("response")
    src: Mapping[str, Any] = response if isinstance(response, Mapping) else row
    ids = src.get("ids") if isinstance(src.get("ids"), Mapping) else row.get("ids")
    if not isinstance(ids, Mapping):
        return {}
    return {str(k).lower(): str(v) for k, v in ids.items() if v not in (None, "")}


def _classification_key(item: Mapping[str, Any]) -> str:
    return json.dumps(dict(_scope_ids_for_freeze(item) or _ids_of(item) or {}), sort_keys=True)


def _apply_response_classification(items_list: list[Mapping[str, Any]], payload: Mapping[str, Any]) -> None:
    added = payload.get("added")
    statuses = added.get("statuses") if isinstance(added, Mapping) else None
    if not isinstance(statuses, list):
        return

    by_key: dict[str, list[Mapping[str, Any]]] = {}
    by_id: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for item in items_list:
        if not isinstance(item, Mapping):
            continue
        by_key.setdefault(_classification_key(item), []).append(item)
        for field, value in (_scope_ids_for_freeze(item) or _ids_of(item) or {}).items():
            if value not in (None, ""):
                by_id.setdefault((str(field).lower(), str(value)), []).append(item)

    fallback = [item for item in items_list if isinstance(item, Mapping)]
    for idx, row in enumerate(statuses):
        cls = _response_classification(row)
        if not cls:
            continue
        matches: list[Mapping[str, Any]] = []
        ids = _response_ids(row)
        for field, value in ids.items():
            matches.extend(by_id.get((field, value), []))
        if not matches and ids:
            matches = by_key.get(json.dumps(ids, sort_keys=True), [])
        if not matches and idx < len(fallback):
            matches = [fallback[idx]]
        for item in matches:
            if isinstance(item, dict):
                item.update(cls)


def _fetch_all_items(
    session: Any,
    headers: Mapping[str, str],
    *,
    since_iso: str | None,
    timeout: float,
    rewatches: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    params = _params(
        headers,
        rewatches=rewatches,
        extended="full_anime_seasons",
        episode_watched_at="yes",
        include_all_episodes="yes",
        episode_tvdb_id="yes",
    )
    if since_iso:
        params["date_from"] = since_iso
    try:
        resp = get_all_items(session, URL_ALL_ITEMS, headers=headers, params=params, timeout=timeout)
    except Exception as exc:
        _warn("http_failed", op="index", method="GET", url=URL_ALL_ITEMS, error=str(exc))
        raise SIMKLFetchError("history all-items request failed") from exc
    if not resp.ok:
        _warn("http_failed", op="index", method="GET", url=URL_ALL_ITEMS, status=resp.status_code)
        raise SIMKLFetchError(f"history all-items request failed with HTTP {resp.status_code}")
    try:
        body = resp.json()
    except Exception as exc:
        _warn("http_failed", op="index", method="GET", url=URL_ALL_ITEMS, reason="invalid_json")
        raise SIMKLFetchError("history all-items returned invalid JSON") from exc
    out: dict[str, list[dict[str, Any]]] = {"movies": [], "shows": [], "anime": []}
    # SIMKL preserves a legacy response contract: applications with an internal
    # app ID <= 58447 receive JSON null for an empty result, while newer apps
    # receive the documented {}. SIMKL cannot change the legacy shape without
    # breaking backward compatibility, so CrossWatch accepts both.
    if body is None:
        _dbg("index_empty_response", shape="null", compatibility="legacy")
        return out
    if not isinstance(body, Mapping):
        response_headers = getattr(resp, "headers", {})
        content_type = ""
        if isinstance(response_headers, Mapping):
            content_type = str(
                response_headers.get("Content-Type")
                or response_headers.get("content-type")
                or ""
            ).split(";", 1)[0].strip()
        json_count = len(body) if isinstance(body, (list, tuple)) else None
        _warn(
            "http_failed",
            op="index",
            method="GET",
            url=URL_ALL_ITEMS,
            status=getattr(resp, "status_code", None),
            reason="invalid_response_shape",
            content_type=content_type or "unknown",
            json_type=type(body).__name__,
            json_count=json_count,
        )
        raise SIMKLFetchError("history all-items returned an invalid response shape")
    for kind in ("movies", "shows", "anime"):
        rows = body.get(kind)
        if isinstance(rows, list):
            out[kind] = [x for x in rows if isinstance(x, dict) and not _is_null_env(x)]
    cache_anime_mappings(out["anime"])
    return out


def _anime_type_from_row(row: Mapping[str, Any], show: Any, base: Mapping[str, Any]) -> str | None:
    for node in (show, row.get("anime"), row.get("show"), row, base):
        if not isinstance(node, Mapping):
            continue
        at = node.get("anime_type") or node.get("animeType")
        if isinstance(at, str) and at.strip():
            return at.strip().lower()
    return None


def _single_episode_anime_movie(
    row: Mapping[str, Any],
    show: Any,
    anime_type: str | None,
    show_ids: Mapping[str, Any],
    title: str | None,
    year: Any,
) -> dict[str, Any] | None:
    if not anime_type or anime_type == "movie" or _int_or_none(row.get("total_episodes_count")) != 1:
        return None
    raw_ids = show.get("ids") if isinstance(show, Mapping) else None
    tmdb_movie = _scalar_id(raw_ids.get("tmdbm")) if isinstance(raw_ids, Mapping) else ""
    if not tmdb_movie:
        return None
    watched_at = ""
    best_ts: int | None = None
    for season in row.get("seasons") or []:
        if not isinstance(season, Mapping):
            continue
        for episode in season.get("episodes") or []:
            if not isinstance(episode, Mapping):
                continue
            wa = str(episode.get("watched_at") or episode.get("last_watched_at") or "").strip()
            ts = _as_epoch(wa)
            if ts is not None and (best_ts is None or ts > best_ts):
                best_ts = ts
                watched_at = wa
    watched_at = watched_at or str(row.get("last_watched_at") or row.get("watched_at") or "").strip()
    if _as_epoch(watched_at) is None:
        return None
    ids = {key: show_ids[key] for key in ("simkl", "imdb", "mal", "anilist") if show_ids.get(key)}
    ids["tmdb"] = tmdb_movie
    item: dict[str, Any] = {
        "type": "movie",
        "title": title,
        "year": year,
        "ids": ids,
        "simkl_bucket": "anime",
        "anime_type": anime_type,
        "watched": True,
        "watched_at": watched_at,
    }
    _copy_rewatch_fields(item, row)
    return item


def _show_ids_overlap(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    for key in ("tmdb", "imdb", "tvdb", "trakt", "simkl"):
        lv = left.get(key)
        rv = right.get(key)
        if lv not in (None, "") and rv not in (None, "") and str(lv) == str(rv):
            return True
    return False


def _load_source_aliases() -> dict[str, dict[str, Any]]:
    data = _load_json(_source_alias_path())
    items = data.get("items") if isinstance(data, Mapping) else None
    if not isinstance(items, Mapping):
        return {}
    return {str(k): dict(v) for k, v in items.items() if isinstance(v, Mapping)}


def _save_source_aliases(items: Mapping[str, Mapping[str, Any]]) -> None:
    _save_json(_source_alias_path(), {"items": dict(items), "updated_at": _as_iso(_now_epoch())})


def _source_alias_record(item: Mapping[str, Any]) -> dict[str, Any] | None:
    source = _source_season_episode(item)
    if source is None:
        return None
    s_num, e_num = source
    ep_ids = _episode_lookup_ids(item)
    show_ids = _show_ids_of_episode(item)
    rec: dict[str, Any] = {
        "season": s_num,
        "episode": e_num,
        "ids": {str(k): str(v) for k, v in ep_ids.items() if v not in (None, "")},
        "show_ids": {str(k): str(v) for k, v in show_ids.items() if v not in (None, "")},
        "title": item.get("title"),
        "series_title": item.get("series_title"),
        "series_year": item.get("series_year") or item.get("year"),
    }
    abs_num = _int_or_none(item.get("_trakt_number_abs"))
    if abs_num is not None and abs_num > 0:
        rec["number_abs"] = abs_num
    return rec


def _remember_source_aliases(items: Iterable[Mapping[str, Any]]) -> None:
    data: dict[str, dict[str, Any]] | None = None
    for item in items:
        if not isinstance(item, Mapping):
            continue
        if str(item.get("type") or "").lower() != "episode":
            continue
        rec = _source_alias_record(item)
        if rec is None:
            continue
        key = _thaw_key(item)
        if not key:
            continue
        if data is None:
            data = _load_source_aliases()
        data[key] = rec
    if data is not None:
        _save_source_aliases(data)


def _forget_source_aliases(items: Iterable[Mapping[str, Any]]) -> None:
    keys = {_thaw_key(it) for it in items if isinstance(it, Mapping) and str(it.get("type") or "").lower() == "episode"}
    keys.discard("")
    if not keys:
        return
    data = _load_source_aliases()
    dropped = [k for k in keys if k in data]
    if not dropped:
        return
    for k in dropped:
        data.pop(k, None)
    _save_source_aliases(data)
    _dbg("source_alias_forgotten", count=len(dropped))


def prepare_source_snapshot(items: Iterable[Mapping[str, Any]]) -> int:
    """Seed SIMKL-owned source aliases from a normalized source snapshot before build_index()."""
    episodes = [it for it in items if isinstance(it, Mapping) and str(it.get("type") or "").lower() == "episode"]
    if not episodes:
        return 0
    with_ep_ids = sum(1 for it in episodes if _episode_lookup_ids(it))
    with_abs = sum(1 for it in episodes if _int_or_none(it.get("_trakt_number_abs")))
    _remember_source_aliases(episodes)
    stored = _load_source_aliases()
    exact = _source_episode_id_aliases()
    _dbg(
        "source_alias_prepared",
        episodes=len(episodes),
        source_with_episode_ids=with_ep_ids,
        source_with_number_abs=with_abs,
        stored_records=len(stored),
        unique_exact_ids=len(exact),
    )
    return len(episodes)


def _alias_view(rec: Mapping[str, Any], key: str) -> dict[str, Any]:
    ids_raw = rec.get("ids")
    show_ids_raw = rec.get("show_ids")
    return {
        "_key": key,
        "season": _int_or_none(rec.get("season")),
        "episode": _int_or_none(rec.get("episode")),
        "ids": dict(ids_raw) if isinstance(ids_raw, Mapping) else {},
        "show_ids": dict(show_ids_raw) if isinstance(show_ids_raw, Mapping) else {},
        "title": rec.get("title"),
        "series_title": rec.get("series_title"),
        "series_year": rec.get("series_year"),
    }


def _source_title_episode_aliases(show_ids: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    grouped: dict[str, dict[tuple[int, int], dict[str, Any]]] = {}
    for key, rec in _load_source_aliases().items():
        show_ids_raw = rec.get("show_ids")
        item_show_ids: Mapping[str, Any] = show_ids_raw if isinstance(show_ids_raw, Mapping) else {}
        if not _show_ids_overlap(show_ids, item_show_ids):
            continue
        title_key = _title_match_key(rec.get("title"))
        if not title_key:
            continue
        s_num = _int_or_none(rec.get("season"))
        e_num = _int_or_none(rec.get("episode"))
        if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
            continue
        grouped.setdefault(title_key, {})[(s_num, e_num)] = _alias_view(rec, key)

    out: dict[str, dict[str, Any]] = {}
    for title_key, choices in grouped.items():
        if len(choices) == 1:
            out[title_key] = next(iter(choices.values()))
    return out


def _source_abs_episode_aliases(show_ids: Mapping[str, Any]) -> dict[int, dict[str, Any]]:
    grouped: dict[int, dict[tuple[int, int], dict[str, Any]]] = {}
    for key, rec in _load_source_aliases().items():
        abs_num = _int_or_none(rec.get("number_abs"))
        if abs_num is None or abs_num <= 0:
            continue
        show_ids_raw = rec.get("show_ids")
        item_show_ids: Mapping[str, Any] = show_ids_raw if isinstance(show_ids_raw, Mapping) else {}
        if not _show_ids_overlap(show_ids, item_show_ids):
            continue
        s_num = _int_or_none(rec.get("season"))
        e_num = _int_or_none(rec.get("episode"))
        if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
            continue
        grouped.setdefault(abs_num, {})[(s_num, e_num)] = _alias_view(rec, key)

    out: dict[int, dict[str, Any]] = {}
    for abs_num, choices in grouped.items():
        if len(choices) == 1:
            out[abs_num] = next(iter(choices.values()))
    return out


def _source_episode_id_aliases() -> dict[tuple[str, str], dict[str, Any]]:
    grouped: dict[tuple[str, str], dict[tuple[int, int], dict[str, Any]]] = {}
    for key, rec in _load_source_aliases().items():
        ids_raw = rec.get("ids")
        ids_map: Mapping[str, Any] = ids_raw if isinstance(ids_raw, Mapping) else {}
        exact = {k: str(v) for k, v in ids_map.items() if k in _EPISODE_LOOKUP_ID_KEYS and v not in (None, "")}
        if not exact:
            continue
        s_num = _int_or_none(rec.get("season"))
        e_num = _int_or_none(rec.get("episode"))
        if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
            continue
        view = _alias_view(rec, key)
        for f, v in exact.items():
            grouped.setdefault((str(f), str(v)), {})[(s_num, e_num)] = view

    out: dict[tuple[str, str], dict[str, Any]] = {}
    for key, choices in grouped.items():
        if len(choices) == 1:
            out[key] = next(iter(choices.values()))
    return out


def _source_native_aliases() -> dict[str, dict[tuple[int, int], dict[str, Any]]]:
    out: dict[str, dict[tuple[int, int], dict[str, Any]]] = {}
    for key, rec in _load_source_aliases().items():
        show_ids_raw = rec.get("show_ids")
        simkl_id = str(show_ids_raw.get("simkl") or "").strip() if isinstance(show_ids_raw, Mapping) else ""
        s_num = _int_or_none(rec.get("season"))
        e_num = _int_or_none(rec.get("episode"))
        if not simkl_id or s_num is None or s_num < 0 or e_num is None or e_num <= 0:
            continue
        out.setdefault(simkl_id, {})[(s_num, e_num)] = _alias_view(rec, key)
    return out


def _tvdb_coordinate(node: Any) -> tuple[int, int] | None:
    tvdb = node.get("tvdb") if isinstance(node, Mapping) else None
    if not isinstance(tvdb, Mapping):
        return None
    s_num = _int_or_none(tvdb.get("season"))
    e_num = _int_or_none(tvdb.get("episode"))
    if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
        return None
    return s_num, e_num


def _row_tvdb_coordinates(row: Mapping[str, Any], cached_rows: Iterable[Any]) -> set[tuple[int, int]]:
    coords: set[tuple[int, int]] = set()
    for season in row.get("seasons") or []:
        for episode in (season.get("episodes") if isinstance(season, Mapping) else None) or []:
            coord = _tvdb_coordinate(episode)
            if coord is not None:
                coords.add(coord)
    for cached in cached_rows or []:
        coord = _tvdb_coordinate(cached)
        if coord is not None:
            coords.add(coord)
    return coords


_AIRED_ID_KEYS = ("tmdb", "tvdb", "imdb")


def _anime_source_coordinate(
    show_ids: Mapping[str, Any],
    native_number: int,
    release_tag: str,
    cache: dict[tuple[str, int], SourceCoordinate | None],
) -> SourceCoordinate | None:
    if not release_tag:
        return None
    key = (_show_identity_key(show_ids), int(native_number))
    if key in cache:
        return cache[key]
    try:
        found = resolve_source_coordinate(show_ids, native_number, release_tag=release_tag)
    except Exception as exc:
        _dbg("anibridge_reverse_failed", error=exc.__class__.__name__)
        found = None
    cache[key] = found
    return found


def _source_coordinate_show_ids(show_ids: Mapping[str, Any], coord: SourceCoordinate) -> dict[str, Any]:
    provider = str(coord.provider or "").strip().lower()
    ident = str(coord.ident or "").strip()
    out = dict(show_ids)
    if not provider or not ident or str(out.get(provider) or "").strip() == ident:
        return out
    out[provider] = ident
    for other in _AIRED_ID_KEYS:
        if other != provider:
            out.pop(other, None)
    return out


def _apply_since_limit(
    out: dict[str, dict[str, Any]],
    *,
    since: int | None,
    limit: int | None,
) -> None:
    if since is not None:
        cutoff = int(since)
        for k in list(out.keys()):
            ts = _int_or_none(str(k).rsplit("@", 1)[-1])
            if ts is not None and ts < cutoff:
                out.pop(k, None)

    if limit is None:
        return
    try:
        lim = int(limit)
    except Exception:
        return
    if lim <= 0 or len(out) <= lim:
        return

    scored: list[tuple[int, str]] = []
    for k in out.keys():
        ts = _safe_int(str(k).rsplit("@", 1)[-1])
        scored.append((ts, str(k)))
    scored.sort(reverse=True)
    keep = {k for _ts, k in scored[:lim]}
    for k in list(out.keys()):
        if k not in keep:
            out.pop(k, None)


def _show_identity_key(show_ids: Mapping[str, Any]) -> str:
    return json.dumps({str(k): str(v) for k, v in show_ids.items() if v not in (None, "")}, sort_keys=True)


_SCOPE_ID_PRIORITY = ("simkl", "anidb", "mal", "anilist", "kitsu", "tmdb", "imdb", "trakt", "tvdb")
_SCOPE_ID_PRIORITY_ANIME = tuple(k for k in _SCOPE_ID_PRIORITY if k != "tvdb")


def _scope_id(value: Any) -> str:
    if value in (None, "", True, False):
        return ""
    text = str(value).strip()
    return text.lower() if text.lower().startswith("tt") else text


def _scope_ids(item: Mapping[str, Any], field: str) -> Mapping[str, Any]:
    value = item.get(field)
    return value if isinstance(value, Mapping) else {}


def _scope_priority(item: Mapping[str, Any]) -> tuple[str, ...]:
    bucket = str(item.get("simkl_bucket") or "").strip().lower()
    if bucket == "anime" or str(item.get("anime_type") or "").strip():
        return _SCOPE_ID_PRIORITY_ANIME
    return _SCOPE_ID_PRIORITY


def _scope_tokens(prefix: str, ids: Mapping[str, Any], priority: tuple[str, ...]) -> set[str]:
    out: set[str] = set()
    for key in priority:
        value = _scope_id((ids or {}).get(key))
        if value:
            out.add(f"{prefix}:{key}:{value}")
    return out


def _primary_scope(prefix: str, ids: Mapping[str, Any], priority: tuple[str, ...]) -> str:
    for key in priority:
        value = _scope_id((ids or {}).get(key))
        if value:
            return f"{prefix}:{key}:{value}"
    return ""


def _history_scope(item: Mapping[str, Any], *, event_key: str | None = None) -> str:
    typ = str(item.get("type") or "").strip().lower()
    priority = _scope_priority(item)
    if typ == "episode":
        scope = _primary_scope("show", _scope_ids(item, "show_ids"), priority)
        if scope:
            return scope
        if event_key and "#" in event_key:
            return f"show:key:{str(event_key).split('@', 1)[0].split('#', 1)[0]}"
        return ""
    return _primary_scope(typ or "item", _scope_ids(item, "ids"), priority) or (str(event_key).split("@", 1)[0] if event_key else "")


_SCOPE_FALLBACK_NS = "key"


def _history_scope_map(item: Mapping[str, Any], *, event_key: str | None = None) -> dict[str, str]:
    typ = str(item.get("type") or "").strip().lower()
    priority = _scope_priority(item)
    out: dict[str, str] = {}
    if typ == "episode":
        for token in _scope_tokens("show", _scope_ids(item, "show_ids"), priority):
            out[token.split(":", 2)[1]] = token
        if event_key and "#" in event_key:
            out[_SCOPE_FALLBACK_NS] = f"show:key:{str(event_key).split('@', 1)[0].split('#', 1)[0]}"
    else:
        for token in _scope_tokens(typ or "item", _scope_ids(item, "ids"), priority):
            out[token.split(":", 2)[1]] = token
        if event_key:
            out[_SCOPE_FALLBACK_NS] = str(event_key).split("@", 1)[0]
    stored = str(item.get("_cw_scope") or "").strip()
    if stored:
        parts = stored.split(":", 2)
        if len(parts) == 3:
            out.setdefault(parts[1], stored)
    session = _int_or_none(item.get("rewatch_id") or item.get("_simkl_rewatch_id")) if item.get("is_rewatch") is True else None
    suffix = f"#rewatch:{session}" if session is not None else ""
    return {ns: f"{token}{suffix}" for ns, token in out.items() if token}


def _delta_replace_cache(
    cached: Mapping[str, Any],
    fetched: Mapping[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    touched: dict[str, set[str]] = {}
    for key, value in fetched.items():
        if not isinstance(value, Mapping):
            continue
        for ns, token in _history_scope_map(value, event_key=str(key)).items():
            touched.setdefault(ns, set()).add(token)
    if not touched:
        return {str(k): dict(v) for k, v in cached.items() if isinstance(v, Mapping)}

    final: dict[str, dict[str, Any]] = {}
    for key, value in cached.items():
        if not isinstance(value, Mapping):
            continue
        scope = _history_scope_map(value, event_key=str(key))
        replaced = False
        for ns in (*_scope_priority(value), _SCOPE_FALLBACK_NS):
            token = scope.get(ns)
            if token is None or ns not in touched:
                continue
            replaced = token in touched[ns]
            break
        if not replaced:
            final[str(key)] = dict(value)
    final.update({str(k): dict(v) for k, v in fetched.items() if isinstance(v, Mapping)})
    return final


def _watched_raw_coordinates(row: Mapping[str, Any]) -> set[tuple[int, int]]:
    coords: set[tuple[int, int]] = set()
    for season in row.get("seasons") or []:
        season = season if isinstance(season, Mapping) else {}
        raw_season = season.get("number") if season.get("number") is not None else season.get("season")
        s_num = _int_or_none(raw_season)
        if s_num is None or s_num < 0:
            continue
        for episode in (season.get("episodes") or []):
            episode = episode if isinstance(episode, Mapping) else {}
            raw_episode = episode.get("number") if episode.get("number") is not None else episode.get("episode")
            e_num = _int_or_none(raw_episode)
            if e_num is None or e_num <= 0:
                continue
            watched_at = (episode.get("watched_at") or episode.get("last_watched_at") or "").strip()
            if _as_epoch(watched_at) is None:
                continue
            coords.add((s_num, e_num))
    return coords


def _watched_coordinates_by_show(show_rows: list[Any]) -> dict[str, set[tuple[int, int]]]:
    out: dict[str, set[tuple[int, int]]] = {}
    for row in show_rows:
        if not isinstance(row, Mapping):
            continue
        show = row.get("show") or row
        if not show:
            continue
        row_show_ids = _ids_of(simkl_normalize(row)) or _ids_of(show)
        if not row_show_ids:
            continue
        out.setdefault(_show_identity_key(row_show_ids), set()).update(_watched_raw_coordinates(row))
    return out


def _alias_coordinate_allowed(
    alias: Mapping[str, Any],
    raw_season: int,
    raw_episode: int,
    watched_coords: set[tuple[int, int]],
    show_ids: Mapping[str, Any],
) -> bool:
    s_m = _int_or_none(alias.get("season"))
    e_m = _int_or_none(alias.get("episode"))
    if s_m is None or s_m < 0 or e_m is None or e_m <= 0:
        return True
    if (s_m, e_m) == (raw_season, raw_episode):
        return True
    alias_show_ids = alias.get("show_ids")
    if not isinstance(alias_show_ids, Mapping) or not _show_ids_overlap(show_ids, alias_show_ids):
        return True
    return (s_m, e_m) not in watched_coords


def _parse_rows(
    movie_rows: list[Any],
    show_rows: list[Any],
    anime_rows: list[Any],
    *,
    session: Any | None = None,
    headers: Mapping[str, str] | None = None,
    timeout: float | None = None,
    limit: int | None,
    bridge_tag: str = "",
) -> tuple[dict[str, dict[str, Any]], set[str], int | None, int | None, int | None, int, int]:
    """Parse raw API rows into history event dicts. Returns (out, thaw, latest_movies, latest_shows, latest_anime, movies_cnt, eps_cnt)."""
    out: dict[str, dict[str, Any]] = {}
    thaw: set[str] = set()
    latest_ts_movies: int | None = None
    latest_ts_shows: int | None = None
    latest_ts_anime: int | None = None
    added = 0
    movies_cnt = 0
    eps_cnt = 0
    anime_aliases = _load_anime_episode_alias_cache()
    anime_episode_cache = _load_anime_episode_map_cache()
    source_title_alias_cache: dict[str, dict[str, dict[str, Any]]] = {}
    source_abs_alias_cache: dict[str, dict[int, dict[str, Any]]] = {}
    source_ep_id_alias_cache: dict[tuple[str, str], dict[str, Any]] | None = None
    source_coord_cache: dict[tuple[str, int], SourceCoordinate | None] = {}
    source_native_alias_cache: dict[str, dict[tuple[int, int], dict[str, Any]]] | None = None
    stat_native_alias = 0
    watched_coords_by_show = _watched_coordinates_by_show(show_rows)
    stat_with_ids = 0
    stat_no_ids = 0
    stat_exact_hit = 0
    stat_collision = 0
    stat_coord_override = 0
    stat_coord_bridge = 0

    for row in movie_rows:
        if not isinstance(row, Mapping):
            continue
        watched_at = (row.get("last_watched_at") or row.get("watched_at") or "").strip()
        ts = _as_epoch(watched_at)
        if ts is None:
            continue
        movie_media = {"movie": row.get("movie")} if isinstance(row.get("movie"), Mapping) else row
        movie_norm = simkl_normalize(cast(Mapping[str, Any], movie_media))
        if not movie_norm or str(movie_norm.get("type") or "").lower() != "movie":
            continue
        movie_norm["watched"] = True
        movie_norm["watched_at"] = watched_at
        movie_norm["simkl_bucket"] = "movies"
        _copy_rewatch_fields(movie_norm, row)
        bucket_key = simkl_key_of(movie_norm)
        event_key = f"{bucket_key}@{ts}"
        if event_key in out:
            continue
        scope = _history_scope(movie_norm, event_key=event_key)
        if scope:
            movie_norm["_cw_scope"] = scope
        out[event_key] = movie_norm
        thaw.add(bucket_key)
        movies_cnt += 1
        added += 1
        latest_ts_movies = max(latest_ts_movies or 0, ts)
        if limit and added >= limit:
            return out, thaw, latest_ts_movies, latest_ts_shows, latest_ts_anime, movies_cnt, eps_cnt

    for row, row_kind in chain(((r, "shows") for r in show_rows), ((r, "anime") for r in anime_rows)):
        if not isinstance(row, Mapping):
            continue
        show = row.get("show") or row
        if not show:
            continue
        base = simkl_normalize(row)
        show_ids = dict(_ids_of(show))
        show_ids.update(_ids_of(base))
        if not show_ids:
            continue
        show_title = str(
            base.get("title") or (show.get("title") if isinstance(show, Mapping) else "") or "",
        ).strip()
        show_year = base.get("year") or (show.get("year") if isinstance(show, Mapping) else None)
        series_name: str | None = show_title or (base.get("title") if isinstance(base, Mapping) else None)
        if row_kind == "anime":
            raw_ids = show.get("ids") if isinstance(show, Mapping) else None
            if isinstance(raw_ids, Mapping):
                slug = raw_ids.get("tvdbslug") or raw_ids.get("trakttvslug")
                if isinstance(slug, str) and slug:
                    series_name = _slug_to_title(slug) or series_name
        if not (series_name.strip() if isinstance(series_name, str) else ""):
            sid = str(show_ids.get("simkl") or "").strip()
            series_name = f"SIMKL:{sid}" if sid else "Unknown Series"
        if row_kind == "anime":
            anime_type = _anime_type_from_row(row, show, base)
            if anime_type == "movie":
                watched_at = (row.get("last_watched_at") or row.get("watched_at") or "").strip()
                part_watches: dict[int, str] = {}
                best_ts: int | None = None
                best = ""
                for season in row.get("seasons") or []:
                    season = season if isinstance(season, Mapping) else {}
                    for episode in (season.get("episodes") or []):
                        episode = episode if isinstance(episode, Mapping) else {}
                        wa = (episode.get("watched_at") or episode.get("last_watched_at") or "").strip()
                        ts_wa = _as_epoch(wa)
                        if ts_wa is None:
                            continue
                        if best_ts is None or ts_wa > best_ts:
                            best_ts = ts_wa
                            best = wa
                        number = _int_or_none(episode.get("number") if episode.get("number") is not None else episode.get("episode"))
                        if number is not None and number > 0 and ts_wa > (_as_epoch(part_watches.get(number, "")) or -1):
                            part_watches[number] = wa
                if any(number > 1 for number in part_watches):
                    watches = [(None if number == 1 else number, wa) for number, wa in sorted(part_watches.items())]
                else:
                    watches = [(None, watched_at or best)]
                for part, part_watched_at in watches:
                    ts = _as_epoch(part_watched_at)
                    if ts is None:
                        continue
                    movie_item: dict[str, Any] = {
                        "type": "movie",
                        "title": series_name,
                        "year": show_year,
                        "ids": dict(show_ids),
                        "simkl_bucket": "anime",
                        "anime_type": "movie",
                        "watched": True,
                        "watched_at": part_watched_at,
                    }
                    if part:
                        movie_item["part"] = part
                        if show_ids.get("simkl"):
                            movie_item["ids"] = {"simkl": show_ids["simkl"]}
                    else:
                        _copy_rewatch_fields(movie_item, row)
                    bucket_key = simkl_key_of(movie_item)
                    event_key = f"{bucket_key}@{ts}"
                    if event_key in out:
                        continue
                    scope = _history_scope(movie_item, event_key=event_key)
                    if scope:
                        movie_item["_cw_scope"] = scope
                    out[event_key] = movie_item
                    thaw.add(bucket_key)
                    added += 1
                    latest_ts_anime = max(latest_ts_anime or 0, ts)
                    if limit and added >= limit:
                        return out, thaw, latest_ts_movies, latest_ts_shows, latest_ts_anime, movies_cnt, eps_cnt
                continue
            single_movie = _single_episode_anime_movie(row, show, anime_type, show_ids, show_title or series_name, show_year)
            single_ts = _as_epoch(single_movie["watched_at"]) if single_movie else None
            if single_movie and single_ts is not None:
                bucket_key = simkl_key_of(single_movie)
                event_key = f"{bucket_key}@{single_ts}"
                if event_key not in out:
                    scope = _history_scope(single_movie, event_key=event_key)
                    if scope:
                        single_movie["_cw_scope"] = scope
                    out[event_key] = single_movie
                    thaw.add(bucket_key)
                    added += 1
                    latest_ts_anime = max(latest_ts_anime or 0, single_ts)
                    if limit and added >= limit:
                        return out, thaw, latest_ts_movies, latest_ts_shows, latest_ts_anime, movies_cnt, eps_cnt
        row_native_aliases: dict[tuple[int, int], dict[str, Any]] = {}
        row_tvdb_coords: set[tuple[int, int]] = set()
        if row_kind == "anime":
            row_simkl_id = str(show_ids.get("simkl") or "").strip()
            if row_simkl_id:
                if source_native_alias_cache is None:
                    source_native_alias_cache = _source_native_aliases()
                row_native_aliases = source_native_alias_cache.get(row_simkl_id) or {}
            if row_native_aliases:
                row_tvdb_coords = _row_tvdb_coordinates(row, anime_episode_cache.get(row_simkl_id) or [])
        for season in row.get("seasons") or []:
            season = season if isinstance(season, Mapping) else {}
            raw_season = season.get("number") if season.get("number") is not None else season.get("season")
            s_num_internal = _int_or_none(raw_season)
            if s_num_internal is None or s_num_internal < 0:
                continue
            for episode in (season.get("episodes") or []):
                episode = episode if isinstance(episode, Mapping) else {}
                raw_episode = episode.get("number") if episode.get("number") is not None else episode.get("episode")
                e_num_internal = _int_or_none(raw_episode)
                if e_num_internal is None or e_num_internal <= 0:
                    continue
                s_num = s_num_internal
                e_num = e_num_internal
                alias: Mapping[str, Any] | None = None
                show_key = ""
                ep_show_ids: Mapping[str, Any] = show_ids
                src_ep_ids = _episode_exact_ids(episode)
                if src_ep_ids:
                    if source_ep_id_alias_cache is None:
                        source_ep_id_alias_cache = _source_episode_id_aliases()
                    stat_with_ids += 1
                    for _f, _v in src_ep_ids.items():
                        cand = source_ep_id_alias_cache.get((str(_f), str(_v)))
                        if not isinstance(cand, Mapping):
                            continue
                        if row_kind == "anime" or _alias_coordinate_allowed(
                            cand,
                            s_num_internal,
                            e_num_internal,
                            watched_coords_by_show.get(_show_identity_key(show_ids), set()),
                            show_ids,
                        ):
                            alias = cand
                            stat_exact_hit += 1
                        else:
                            stat_collision += 1
                        break
                else:
                    stat_no_ids += 1
                if row_native_aliases:
                    native_coord = (s_num_internal, e_num_internal)
                    native_alias = row_native_aliases.get(native_coord)
                    own_tvdb = _tvdb_coordinate(episode)
                    if (
                        native_alias is not None
                        and own_tvdb is not None
                        and own_tvdb != native_coord
                        and native_coord not in row_tvdb_coords
                    ):
                        alias = native_alias
                        stat_native_alias += 1
                if row_kind == "anime":
                    if alias is None:
                        alias_key = _anime_episode_alias_key(show_ids, e_num_internal)
                        alias_raw = anime_aliases.get(alias_key or "")
                        if isinstance(alias_raw, Mapping):
                            alias = alias_raw
                    if alias is None:
                        show_key = _show_identity_key(show_ids)
                        if show_key not in source_abs_alias_cache:
                            source_abs_alias_cache[show_key] = _source_abs_episode_aliases(show_ids)
                        abs_alias = source_abs_alias_cache.get(show_key, {}).get(e_num_internal)
                        if isinstance(abs_alias, Mapping):
                            alias = abs_alias
                    if alias is None:
                        title_value = episode.get("title")
                        if not _title_match_key(title_value) and session is not None and headers is not None and timeout is not None:
                            title_value = _anime_episode_title_for_number(
                                session,
                                headers,
                                timeout,
                                show_ids,
                                e_num_internal,
                                anime_episode_cache,
                            )
                        title_key = _title_match_key(title_value)
                        if title_key:
                            if show_key not in source_title_alias_cache:
                                source_title_alias_cache[show_key] = _source_title_episode_aliases(show_ids)
                            source_alias = source_title_alias_cache.get(show_key, {}).get(title_key)
                            if isinstance(source_alias, Mapping):
                                alias = source_alias
                            if alias is None:
                                alias = _source_episode_alias_for_native_number(
                                    source_title_alias_cache.get(show_key, {}),
                                    title_value,
                                    e_num_internal,
                                )
                    tvdb_map = episode.get("tvdb")
                    coord = _anime_source_coordinate(show_ids, e_num_internal, bridge_tag, source_coord_cache)
                    if coord is not None and coord.basis == "user_override":
                        s_num = coord.season
                        e_num = coord.episode
                        ep_show_ids = _source_coordinate_show_ids(show_ids, coord)
                        stat_coord_override += 1
                    elif alias is not None:
                        s_m = _int_or_none(alias.get("season"))
                        e_m = _int_or_none(alias.get("episode"))
                        if s_m is not None and s_m >= 0 and e_m is not None and e_m > 0:
                            s_num = s_m
                            e_num = e_m
                    elif isinstance(tvdb_map, Mapping):
                        s_m = _int_or_none(tvdb_map.get("season"))
                        e_m = _int_or_none(tvdb_map.get("episode"))
                        if s_m is not None and s_m >= 0 and e_m is not None and e_m >= 1:
                            s_num = s_m
                            e_num = e_m
                    elif coord is not None:
                        s_num = coord.season
                        e_num = coord.episode
                        ep_show_ids = _source_coordinate_show_ids(show_ids, coord)
                        stat_coord_bridge += 1
                    elif session is not None and headers is not None and timeout is not None:
                        mapped = _anime_tvdb_season_episode_for_number(
                            session,
                            headers,
                            timeout,
                            show_ids,
                            e_num_internal,
                            anime_episode_cache,
                        )
                        if mapped is not None:
                            s_num, e_num = mapped
                elif alias is not None:
                    s_m = _int_or_none(alias.get("season"))
                    e_m = _int_or_none(alias.get("episode"))
                    if s_m is not None and s_m >= 0 and e_m is not None and e_m > 0:
                        s_num = s_m
                        e_num = e_m
                watched_at = (episode.get("watched_at") or episode.get("last_watched_at") or "").strip()
                ts = _as_epoch(watched_at)
                if ts is None or s_num < 0 or e_num <= 0:
                    continue
                episode_ids = _episode_exact_ids(episode)
                alias_ids = alias.get("ids") if isinstance(alias, Mapping) and isinstance(alias.get("ids"), Mapping) and alias.get("ids") else None
                alias_show_ids = alias.get("show_ids") if isinstance(alias, Mapping) and isinstance(alias.get("show_ids"), Mapping) else None
                alias_title = alias.get("title") if isinstance(alias, Mapping) else None
                alias_series_title = alias.get("series_title") if isinstance(alias, Mapping) else None
                alias_series_year = alias.get("series_year") if isinstance(alias, Mapping) else None
                ep = {
                    "type": "episode",
                    "season": s_num,
                    "episode": e_num,
                    "ids": dict(alias_ids or episode_ids or {}),
                    "title": alias_title if isinstance(alias_title, str) and alias_title.strip() else f"S{s_num:02d}E{e_num:02d}",
                    "year": None,
                    "series_title": alias_series_title if isinstance(alias_series_title, str) and alias_series_title.strip() else series_name,
                    "series_year": alias_series_year if alias_series_year not in (None, "") else show_year,
                    "show_ids": dict(alias_show_ids or ep_show_ids),
                    "watched": True,
                    "watched_at": watched_at,
                    "simkl_bucket": row_kind,
                }
                _copy_rewatch_fields(ep, row)
                _copy_rewatch_fields(ep, episode)
                if row_kind == "anime":
                    simkl_record = str(show_ids.get("simkl") or "").strip()
                    if simkl_record:
                        ep["show_ids"].setdefault("simkl", simkl_record)
                        ep["_simkl_episode_number"] = e_num_internal
                    if retaining():
                        ep["_cw_simkl_native"] = dict(show_ids=show_ids, season=s_num_internal, episode=e_num_internal,
                                                       alias=dict(alias) if alias else None,
                                                       tvdb=episode.get("tvdb") or (dict(season=s_num, episode=e_num) if coord is None else None))
                bucket_key = simkl_key_of(ep)
                event_key = f"{bucket_key}@{ts}"
                if event_key in out:
                    continue
                scope = _history_scope(ep, event_key=event_key)
                if scope:
                    ep["_cw_scope"] = scope
                out[event_key] = ep
                thaw.add(bucket_key)
                eps_cnt += 1
                added += 1
                if row_kind == "anime":
                    latest_ts_anime = max(latest_ts_anime or 0, ts)
                else:
                    latest_ts_shows = max(latest_ts_shows or 0, ts)
                if limit and added >= limit:
                    return out, thaw, latest_ts_movies, latest_ts_shows, latest_ts_anime, movies_cnt, eps_cnt

    _dbg(
        "source_alias_readback",
        episodes_with_exact_ids=stat_with_ids,
        episodes_without_exact_ids=stat_no_ids,
        alias_applied=stat_exact_hit,
        alias_rejected_collision=stat_collision,
        alias_table_size=len(source_ep_id_alias_cache or {}),
        native_alias_applied=stat_native_alias,
    )
    if stat_coord_override or stat_coord_bridge:
        _info("anibridge_readback", overrides=stat_coord_override, reverse=stat_coord_bridge)
    return out, thaw, latest_ts_movies, latest_ts_shows, latest_ts_anime, movies_cnt, eps_cnt


_WATCH_STATUS = {"watching": "watching", "completed": "completed", "hold": "on_hold", "dropped": "dropped", "plantowatch": "planning"}


def _source_status_enabled(adapter: Any) -> bool:
    cfg = getattr(adapter, "raw_cfg", None)
    if not isinstance(cfg, Mapping) or PAIR_FEATURE_OPTIONS_KEY not in cfg:
        return False
    return bool(runtime_pair_feature_options(cfg, "history").get("use_source_status"))


def _undated_as_today(adapter: Any) -> bool:
    cfg = getattr(adapter, "raw_cfg", None)
    if not isinstance(cfg, Mapping) or PAIR_FEATURE_OPTIONS_KEY not in cfg:
        return False
    return bool(runtime_pair_feature_options(cfg, "history").get("undated_as_today"))


def _split_undated(adapter: Any, items: list[Mapping[str, Any]]) -> tuple[list[Mapping[str, Any]], list[dict[str, Any]]]:
    if _undated_as_today(adapter):
        converted = sum(is_unknown_watch(item) for item in items)
        if converted:
            _info("unknown_dates_as_today", count=converted, reason="explicit_date_conversion")
        return items, []
    kept: list[Mapping[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for item in items:
        if is_unknown_watch(item) and not _rewatches_enabled(adapter):
            kept.append({**item, "watched_at": "1970-01-01T00:00:01Z"})
        elif has_history_watch(item) and not str(item.get("watched_at") or item.get("watchedAt") or "").strip():
            skipped.append({"item": id_minimal(item), "hint": "missing_watched_at"})
        else:
            kept.append(item)
    return kept, skipped


def _apply_source_watch_status(
    adapter: Any,
    body: Mapping[str, Any],
    groups: Mapping[str, list[Mapping[str, Any]]],
    context: dict[str, Any],
) -> None:
    if adapter is None or not _source_status_enabled(adapter):
        return
    pending = []
    for bucket in ("shows", "anime"):
        for entry in body.get(bucket) or []:
            key = json.dumps(dict(entry.get("ids") or {}), sort_keys=True)
            statuses = {str(item.get("watch_status") or "").strip().lower() for item in groups.get(key, groups.get("part:" + key, []))}
            if len(statuses) != 1:
                continue
            status = {"on_hold": "hold", "dropped": "dropped"}.get(next(iter(statuses)))
            if status:
                pending.append((entry, status))
    if not pending:
        return
    if "rows" not in context:
        data = _source_status_body(adapter, _headers(adapter))
        if data is None:
            raise RuntimeError("simkl_source_status_lookup_failed")
        if not isinstance(data, Mapping):
            raise RuntimeError("simkl_source_status_invalid_response")
        context["rows"] = [row for bucket in ("shows", "anime") for row in (data.get(bucket) or []) if isinstance(row, Mapping)]
    for entry, status in pending:
        ids = {key: str(value) for key, value in (entry.get("ids") or {}).items()}
        matched = [row for row in context["rows"] if any(
            ids.get(key) == str(value) for key, value in ((row.get("show") or {}).get("ids") or {}).items()
        )]
        if any(str(row.get("status") or "").lower() == "completed" for row in matched):
            continue
        entry["status"] = status


def _source_status_body(adapter: Any, headers: Mapping[str, str]) -> Any:
    def fetch(since: str | None) -> Any:
        extra: dict[str, Any] = {"date_from": since} if since else {}
        resp = get_all_items(adapter.client.session, URL_ALL_ITEMS, headers=headers, params=_params(headers, **extra), timeout=adapter.cfg.timeout)
        return resp.json() if resp.ok else None

    return activity_gated_read(adapter.client.session, headers, "source_status.all_items", fetch, timeout=adapter.cfg.timeout,
                               valid=lambda data: isinstance(data, Mapping))


def _watch_status_by_record(adapter: Any) -> dict[str, str]:
    headers = _headers(adapter, force_refresh=True)
    try:
        body = _source_status_body(adapter, headers)
    except Exception as exc:
        _warn("watch_status_fetch_failed", error=str(exc))
        return {}
    out: dict[str, str] = {}
    for kind in ("movies", "shows", "anime"):
        rows = body.get(kind) if isinstance(body, Mapping) else None
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, Mapping):
                continue
            media = row.get("movie") if kind == "movies" else row.get("show")
            ids = media.get("ids") if isinstance(media, Mapping) else None
            record = str(ids.get("simkl") or ids.get("simkl_id") or "").strip() if isinstance(ids, Mapping) else ""
            status = _WATCH_STATUS.get(str(row.get("status") or "").strip().lower())
            if record and status:
                out[record] = status
    return out


def _id_tokens(ids: Mapping[str, Any]) -> set[str]:
    return {f"{key}:{str(value).strip().lower()}" for key, value in ids.items() if key in ID_KEYS and str(value or "").strip()}


def _show_status_by_id(adapter: Any) -> dict[str, set[str]]:
    headers = _headers(adapter, force_refresh=True)
    try:
        body = _source_status_body(adapter, headers)
    except Exception as exc:
        _warn("watch_status_fetch_failed", error=str(exc))
        return {}
    out: dict[str, set[str]] = {}
    for kind in ("shows", "anime"):
        rows = body.get(kind) if isinstance(body, Mapping) else None
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, Mapping):
                continue
            media = row.get("show")
            ids = media.get("ids") if isinstance(media, Mapping) else None
            status = _WATCH_STATUS.get(str(row.get("status") or "").strip().lower())
            if isinstance(ids, Mapping) and status:
                for token in _id_tokens(ids):
                    out.setdefault(token, set()).add(status)
    return out


def tag_dropped_shows(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    items = list(items)
    statuses = _show_status_by_id(adapter)
    if not statuses:
        _warn("dropped_tag_skipped", reason="status_lookup_empty", count=len(items))
        return {"attempted": 0, "confirmed": 0, "skipped": len(items), "errors": 0}
    shows: list[dict[str, Any]] = []
    skipped = 0
    for item in items:
        ids = {key: value for key, value in dict(item.get("ids") or {}).items() if key in ID_KEYS and value not in (None, "")}
        current = set().union(*(statuses[token] for token in _id_tokens(ids) if token in statuses))
        if not ids or current & {"dropped", "completed"}:
            skipped += 1
            continue
        shows.append({"ids": ids, "to": "dropped"})
    confirmed = 0
    not_found = 0
    errors = 0
    headers = _headers(adapter)
    for start in range(0, len(shows), 100):
        if cancel_requested():
            break
        part = shows[start:start + 100]
        try:
            resp = adapter.client.session.post(URL_ADD_TO_LIST, headers=headers, params=_params(headers), json={"shows": part}, timeout=adapter.cfg.timeout)
        except Exception as exc:
            _warn("dropped_tag_failed", count=len(part), error=str(exc))
            errors += len(part)
            continue
        if not (200 <= resp.status_code < 300):
            _warn("dropped_tag_http", count=len(part), status=resp.status_code, body=(resp.text or "")[:200])
            errors += len(part)
            continue
        try:
            body = resp.json() if (resp.text or "").strip() else {}
        except Exception:
            body = {}
        added = body.get("added") if isinstance(body, Mapping) else None
        value = added.get("shows") if isinstance(added, Mapping) else (body.get("shows") if isinstance(body, Mapping) else None)
        confirmed += len(value) if isinstance(value, list) else int(value or 0)
        missing = body.get("not_found") if isinstance(body, Mapping) else None
        missing_shows = missing.get("shows") if isinstance(missing, Mapping) else None
        if isinstance(missing_shows, list) and missing_shows:
            not_found += len(missing_shows)
            _warn("dropped_tag_not_found", count=len(missing_shows), first=str(missing_shows[0])[:200])
    _info("dropped_tagged", attempted=len(shows), confirmed=confirmed, skipped=skipped, not_found=not_found, errors=errors)
    return {"attempted": len(shows), "confirmed": confirmed, "skipped": skipped, "not_found": not_found, "errors": errors}


def _with_watch_status(adapter: Any, index: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    if not index or not _source_status_enabled(adapter):
        return index
    statuses = _watch_status_by_record(adapter)
    if not statuses:
        return index
    for item in index.values():
        if not isinstance(item, dict):
            continue
        ids = _show_ids_of_episode(item) if str(item.get("type") or "").lower() == "episode" else _ids_of(item)
        status = statuses.get(str(ids.get("simkl") or "").strip())
        if status:
            item["watch_status"] = status
    return index


def build_index(adapter: Any, since: int | None = None, limit: int | None = None) -> dict[str, dict[str, Any]]:
    rows = _with_watch_status(adapter, _build_index(adapter, since=since, limit=limit))
    out = {}
    for key, item in rows.items():
        if _as_epoch(item.get("watched_at")) == 1:
            item = unknown_watch(item)
            item.pop("_cw_event_key", None)
            key = history_sync_key(item, event_mode=_rewatches_enabled(adapter))
        out[key] = item
    return out


def _build_index(adapter: Any, since: int | None = None, limit: int | None = None) -> dict[str, dict[str, Any]]:
    session = adapter.client.session
    timeout = adapter.cfg.timeout
    normalize_flat_watermarks()
    rewatches = _rewatches_enabled(adapter)

    cached = _cache_load()
    cache_stale = _cache_doc_is_stale(rewatches)
    wm = "" if cache_stale else (get_watermark("history") or "")
    removed_wm = get_watermark("history_removed") or ""
    expired_injection = bool(cached and _has_expired_injection(cached))

    acts, _ = fetch_activities(session, _headers(adapter, force_refresh=True), timeout=timeout)

    act_latest: str | None = None
    rm_m: str | None = None
    rm_s: str | None = None
    rm_a: str | None = None
    removal_changed = False

    if isinstance(acts, Mapping):
        lm, ls, la, rm_m, rm_s, rm_a = _history_activity_markers(acts)
        candidates = [t for t in (lm, ls, la) if isinstance(t, str) and t]
        act_latest = max(candidates) if candidates else None

        removal_candidates = [t for t in (rm_m, rm_s, rm_a) if isinstance(t, str) and t]
        removal_changed = bool(removed_wm) and any(t > removed_wm for t in removal_candidates)

        unchanged = bool(wm) and (not act_latest or act_latest <= wm) and not removal_changed
        if unchanged and expired_injection:
            unchanged = False
        if unchanged and cached:
            _dbg("index_cache_hit", source="cache", reason="activities_unchanged", watermark=wm, count=len(cached))
            _info("index_done", count=len(cached), source="cache")
            out = dict(cached)
            _apply_since_limit(out, since=since, limit=limit)
            return out
    else:
        # Activities fetch failed - using cache to avoid full fetch
        if cached:
            _warn("index_reconcile", reason="activities_fetch_failed", source="cache_fallback")
            _info("index_done", count=len(cached), source="cache_fallback")
            out = dict(cached)
            _apply_since_limit(out, since=since, limit=limit)
            return out

    if not wm:
        # First sync: full fetch without date_from
        date_from: str | None = None
        strategy = "full"
        reason = "cold_start"
    elif removal_changed or expired_injection:
        date_from = None
        strategy = "full_replace"
        reason = "removed_from_list_changed" if removal_changed else "injected_grace_expired"
    else:
        date_from = wm
        strategy = "delta_replace"
        reason = "activities_changed"

    _dbg("index_reconcile", reason=reason, strategy=strategy, date_from=date_from or "-", watermark=wm or "-")

    headers = _headers(adapter, force_refresh=True)
    try:
        rows_by_kind = _fetch_all_items(session, headers, since_iso=date_from, timeout=timeout, rewatches=rewatches)
    except SIMKLFetchError:
        if not cached:
            raise
        _warn("index_reconcile", reason="all_items_fetch_failed", source="cache_fallback")
        _info("index_done", count=len(cached), source="cache_fallback")
        out = dict(cached)
        _apply_since_limit(out, since=since, limit=limit)
        return out
    movie_rows = list(rows_by_kind.get("movies") or [])
    show_rows = list(rows_by_kind.get("shows") or [])
    anime_rows = list(rows_by_kind.get("anime") or [])

    fetched, thaw, latest_ts_movies, latest_ts_shows, latest_ts_anime, movies_cnt, eps_cnt = _parse_rows(
        movie_rows,
        show_rows,
        anime_rows,
        session=session,
        headers=headers,
        timeout=timeout,
        limit=None,  # apply limit to final result only
        bridge_tag=_anibridge_release_tag(adapter),
    )
    if not rewatches:
        _dedupe_history_movies(fetched)
    _dbg("index_fetch_counts", movies=movies_cnt, episodes=eps_cnt, from_date=date_from or "")

    if strategy == "delta_replace":
        final = _delta_replace_cache(cached, fetched)
        if not rewatches:
            _dedupe_history_movies(final)
        if not fetched and movies_cnt == 0 and eps_cnt == 0:
            _dbg("index_reconcile", reason="incremental_empty", strategy="delta_keep_cache", watermark=wm or "-")
    else:
        final = fetched
    carried = 0
    now_epoch = int(time.time())
    for k, v in cached.items():
        if k in final or not isinstance(v, Mapping):
            continue
        injected_at = _int_or_none(v.get("_cw_injected_at"))
        if injected_at is None or (now_epoch - injected_at) > _INJECT_GRACE_SEC:
            continue
        final[str(k)] = dict(v)
        carried += 1
    if carried:
        _dbg("index_reconcile", reason="injected_write_grace", carried=carried, strategy=strategy)

    _cache_save(final, rewatches=rewatches)

    latest_any = max([t for t in (latest_ts_movies, latest_ts_shows, latest_ts_anime) if isinstance(t, int)], default=None)
    if act_latest:
        update_watermark_if_new("history", act_latest)
    elif latest_any is not None:
        update_watermark_if_new("history", _as_iso(latest_any))

    removal_candidates = [t for t in (rm_m, rm_s, rm_a) if isinstance(t, str) and t]
    if removal_candidates:
        update_watermark_if_new("history_removed", max(removal_candidates))

    if not rewatches:
        _unfreeze(thaw)
    _info("index_done", count=len(final), strategy=strategy, source="live")

    result = dict(final)
    _apply_since_limit(result, since=since, limit=limit)
    return result

def capture_index(adapter: Any, items: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    episodes = _load_anime_episode_map_cache()
    cache: dict[tuple[str, int], SourceCoordinate | None] = {}
    out = {}
    for key, raw in items.items():
        item = dict(raw)
        number = _int_or_none(item.get("_simkl_episode_number"))
        ids = item.get("show_ids") or {}
        if number is not None and ids.get("simkl"):
            native: dict[str, Any] = dict(item.get("_cw_simkl_native") or dict(show_ids=dict(ids), season=1, episode=number, derived=True))
            native["coordinate"] = _anime_source_coordinate(native["show_ids"], number, _anibridge_release_tag(adapter), cache)
            if not native.get("tvdb"):
                native["tvdb"] = next((row.get("tvdb") for row in episodes.get(str(ids["simkl"]), [])
                                       if _row_anime_episode_number(row) == number), None)
            item["_cw_simkl_native"] = native
        out[key] = item
    return out


def replay_index(adapter: Any, items: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    cache: dict[tuple[str, int], SourceCoordinate | None] = {}
    for key, raw in items.items():
        item = dict(raw)
        native = item.pop("_cw_simkl_native", None)
        if not isinstance(native, Mapping):
            number = _int_or_none(item.get("_simkl_episode_number"))
            show_ids = item.get("show_ids") or {}
            if number is None or not show_ids.get("simkl"):
                out[key] = item
                continue
            native = dict(show_ids=show_ids, season=item.get("season", 1), episode=number,
                          alias=dict(season=item.get("season"), episode=item.get("episode"), show_ids=show_ids))
        show_ids = native["show_ids"]
        coord = _anime_source_coordinate(show_ids, native["episode"], _anibridge_release_tag(adapter), cache)
        if "coordinate" in native and coord == native["coordinate"]:
            out[key] = item
            continue
        alias = native.get("alias") or {}
        tvdb = native.get("tvdb") or {}
        fallback = alias if alias else tvdb
        if coord is not None and (coord.basis == "user_override" or not fallback):
            item["season"], item["episode"] = coord.season, coord.episode
            item["show_ids"] = _source_coordinate_show_ids(show_ids, coord)
        else:
            season = _int_or_none(fallback.get("season"))
            episode = _int_or_none(fallback.get("episode"))
            item["season"] = season if season is not None and season >= 0 else native["season"]
            item["episode"] = episode if episode is not None and episode > 0 else native["episode"]
            item["show_ids"] = dict(alias.get("show_ids") or show_ids)
        if native.get("derived") and native.get("coordinate") is not None and coord is None and not alias:
            item["show_ids"] = {name: value for name, value in item["show_ids"].items() if name not in _AIRED_ID_KEYS}
        simkl_record = str(show_ids.get("simkl") or "").strip()
        if simkl_record:
            item["show_ids"].setdefault("simkl", simkl_record)
        if (item.get("season"), item.get("episode"), item.get("show_ids")) != (raw.get("season"), raw.get("episode"), raw.get("show_ids")):
            item["ids"] = {}
            item["title"] = f"S{item['season']:02d}E{item['episode']:02d}"
        stamp = _as_epoch(item.get("watched_at"))
        event_key = f"{simkl_key_of(item)}@{stamp}" if stamp is not None else key
        scope = _history_scope(item, event_key=event_key)
        if scope:
            item["_cw_scope"] = scope
        out[event_key] = item
    return out


def _undated_watched_state(item: Mapping[str, Any]) -> bool:
    return has_history_watch(item) and not item.get("_cw_rewatch_sync")


def _movie_add_entry(item: Mapping[str, Any]) -> dict[str, Any] | None:
    ids = {k: v for k, v in _ids_of(item).items() if k in _MOVIE_ID_KEYS}
    watched_at = (item.get("watched_at") or item.get("watchedAt") or "").strip()
    if not ids or (not watched_at and not _undated_watched_state(item)):
        return None
    return {"ids": ids, **({"watched_at": watched_at} if watched_at else {})}


def _is_anime_like(item: Mapping[str, Any], ids: Mapping[str, Any]) -> bool:
    bucket = str(item.get("simkl_bucket") or "").strip().lower()
    if bucket == "anime":
        return True
    typ = str(item.get("type") or "").lower()
    if typ == "anime":
        return True
    for k in ("mal", "anidb", "anilist", "kitsu"):
        if ids.get(k):
            return True
    return False


def _show_add_entry(adapter: Any, item: Mapping[str, Any]) -> dict[str, Any] | None:
    ids = _ids_of(item)
    if not ids:
        return None
    if _is_anime_like(item, ids):
        ids = _maybe_map_tvdb(adapter, ids)
    entry: dict[str, Any] = {"ids": ids, "use_tvdb_anime_seasons": True}
    watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
    if watched_at:
        entry["watched_at"] = watched_at
    return entry


def _show_scope_entry(
    adapter: Any,
    item: Mapping[str, Any],
    raw_show_ids: Mapping[str, Any],
    *,
    force_anime: bool = False,
) -> dict[str, Any] | None:
    show_ids = {k: str(raw_show_ids[k]) for k in ID_KEYS if raw_show_ids.get(k)}
    anime_like = force_anime or _is_anime_like(item, show_ids)
    has_tvdb_tmdb = bool(show_ids.get("tvdb") or show_ids.get("tmdb"))
    if anime_like and not has_tvdb_tmdb:
        show_ids = _maybe_map_tvdb(adapter, show_ids)
        has_tvdb_tmdb = bool(show_ids.get("tvdb") or show_ids.get("tmdb"))
    if not show_ids:
        return None

    show: dict[str, Any] = {"ids": show_ids}
    if has_tvdb_tmdb:
        show["use_tvdb_anime_seasons"] = True

    show_title = item.get("series_title") or item.get("title")
    if isinstance(show_title, str) and show_title.strip():
        show["title"] = show_title.strip()

    series_year = item.get("series_year") or item.get("year")
    if isinstance(series_year, int):
        show["year"] = series_year
    elif isinstance(series_year, str) and series_year.isdigit():
        show["year"] = int(series_year)

    return show


def _episode_add_entry(
    adapter: Any, item: Mapping[str, Any]
) -> tuple[tuple[dict[str, Any], int, int, str, dict[str, str]] | None, str | None]:
    show_ids_raw = _show_ids_of_episode(item)
    if not show_ids_raw:
        return None, "missing_show_ids"
    raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
    s_num = _safe_int(raw_season)
    e_num = _safe_int(item.get("episode") or item.get("episode_number"))
    watched_at = item.get("watched_at") or item.get("watchedAt")
    episode_ids = _episode_lookup_ids(item)
    if not e_num:
        return None, "missing_episode_number"
    if not isinstance(watched_at, str) or not watched_at:
        if not _undated_watched_state(item):
            return None, "missing_watched_at"
        watched_at = ""
    if not s_num:
        if _int_or_none(raw_season) == 0:
            s_num = 0
        else:
            return None, "missing_season"

    anime_force = s_num > 0 and _is_anime_like(item, show_ids_raw)
    show = _show_scope_entry(adapter, item, show_ids_raw, force_anime=anime_force)
    if not show:
        return None, "missing_show_ids"

    return (show, s_num, e_num, watched_at, episode_ids), None


def _merge_show_group(groups: dict[str, dict[str, Any]], show_entry: Mapping[str, Any]) -> dict[str, Any]:
    ids_key = json.dumps(show_entry.get("ids") or {}, sort_keys=True)
    group = groups.setdefault(ids_key, {"ids": dict(show_entry.get("ids") or {}), "seasons": []})
    for key in ("title", "year", "use_tvdb_anime_seasons"):
        value = show_entry.get(key)
        if value not in (None, "", False):
            group[key] = value
    return group


def _merge_show_season(group: dict[str, Any], season_number: int, *, watched_at: str | None = None) -> dict[str, Any]:
    # Ensure seasons list exists and is well-typed for analyzers.
    seasons_obj = group.setdefault("seasons", [])
    if not isinstance(seasons_obj, list):
        seasons_obj = []
        group["seasons"] = seasons_obj
    seasons = cast(list[dict[str, Any]], seasons_obj)
    season: dict[str, Any] | None = next(
        (s for s in seasons if isinstance(s, dict) and s.get("number") == season_number),
        None,
    )
    if season is None:
        season = {"number": season_number}
        seasons.append(season)
    if isinstance(watched_at, str) and watched_at and not season.get("watched_at"):
        season["watched_at"] = watched_at
    return season


def _library_tokens() -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    movies: set[tuple[str, str]] = set()
    shows: set[tuple[str, str]] = set()
    for item in _cache_load().values():
        typ = str(item.get("type") or "").lower()
        anime = str(item.get("simkl_bucket") or "").strip().lower() == "anime"
        if typ == "episode":
            ids, targets = _show_ids_of_episode(item), [shows]
        elif typ == "movie":
            ids, targets = _ids_of(item), [movies, shows] if anime else [movies]
        else:
            ids, targets = _ids_of(item), [shows]
        for field, value in ids.items():
            for target in targets:
                target.add((str(field), str(value)))
    return movies, shows


def _earliest_watched_at(entry: Mapping[str, Any]) -> tuple[int, str] | None:
    stamps: list[Any] = [entry.get("watched_at")]
    episodes = entry.get("episodes")
    stamps.extend(ep.get("watched_at") for ep in (episodes if isinstance(episodes, list) else []) if isinstance(ep, Mapping))
    seasons = entry.get("seasons")
    for season in seasons if isinstance(seasons, list) else []:
        if not isinstance(season, Mapping):
            continue
        stamps.append(season.get("watched_at"))
        episodes = season.get("episodes")
        stamps.extend(ep.get("watched_at") for ep in (episodes if isinstance(episodes, list) else []) if isinstance(ep, Mapping))
    dated: list[tuple[int, str]] = []
    for stamp in stamps:
        epoch = _as_epoch(stamp) if isinstance(stamp, str) and stamp else None
        if epoch is not None:
            dated.append((epoch, stamp))
    return min(dated) if dated else None


def _stamp_added_at(body: Mapping[str, Any]) -> int:
    try:
        movie_tokens, show_tokens = _library_tokens()
    except Exception as exc:
        _warn("added_at_skipped", error=str(exc))
        return 0
    fresh: dict[str, tuple[tuple[int, str], list[dict[str, Any]]]] = {}
    for kind in ("movies", "shows", "anime"):
        known = movie_tokens if kind == "movies" else show_tokens
        rows = body.get(kind)
        for entry in rows if isinstance(rows, list) else []:
            ids = entry.get("ids") if isinstance(entry, dict) else None
            if not isinstance(ids, Mapping) or not ids:
                continue
            if any((str(field), str(value)) in known for field, value in ids.items() if value not in (None, "")):
                continue
            earliest = _earliest_watched_at(entry)
            if earliest is None:
                continue
            ids_key = kind + ":" + json.dumps({str(k): str(v) for k, v in ids.items()}, sort_keys=True)
            best, entries = fresh.get(ids_key, (earliest, []))
            entries.append(entry)
            fresh[ids_key] = (min(best, earliest), entries)
    for best, entries in fresh.values():
        for entry in entries:
            entry["added_at"] = best[1]
    return len(fresh)


_WRITE_LOCK_RETRIES = 5
_WRITE_LOCK_WAIT_S = 4.0


def _post_write(session: Any, url: str, **kwargs: Any) -> Any:
    resp = session.post(url, **kwargs)
    for _ in range(_WRITE_LOCK_RETRIES):
        if not write_lock_held(resp):
            break
        raise_if_cancelled()
        time.sleep(_WRITE_LOCK_WAIT_S)
        raise_if_cancelled()
        resp = session.post(url, **kwargs)
    return resp


def _write_failure_hint(resp: Any = None, exc: Exception | None = None, *, reason: str = "write_failed") -> str:
    if exc is not None:
        name = exc.__class__.__name__ or "Exception"
        return f"simkl_{reason}:{name}"
    status = getattr(resp, "status_code", None)
    if status is not None:
        return f"simkl_{reason}:http_{status}"
    return f"simkl_{reason}"


def _unresolved_for_items(items_list: Iterable[Mapping[str, Any]], hint: str) -> list[dict[str, Any]]:
    return [{"item": id_minimal(item), "hint": hint, "reason": hint} for item in items_list if isinstance(item, Mapping)]


def _not_found_viewings(items: Iterable[Mapping[str, Any]], response: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    watched_at = _as_epoch(response.get("watched_at"))
    return [item for item in items if watched_at is None or _as_epoch(item.get("watched_at")) == watched_at]


def _history_verification_tokens(item: Mapping[str, Any]) -> set[str]:
    typ = str(item.get("type") or "").lower()
    if typ != "episode":
        return {f"{token}{part_fragment(item)}" for token in _scope_tokens(typ, _ids_of(item), ID_KEYS)}
    season = _int_or_none(item.get("season"))
    episode = _int_or_none(item.get("episode"))
    show_ids = _show_ids_of_episode(item)
    tokens = set()
    if season is not None and episode is not None:
        tokens.update(f"{token}#s{season}e{episode}" for token in _scope_tokens("show", show_ids, ID_KEYS))
    for namespace, value in _ids_of(item).items():
        if namespace in ID_KEYS and value and str(value) != str(show_ids.get(namespace) or ""):
            tokens.add(f"episode:{namespace}:{_scope_id(value)}")
    return tokens


def _verify_history_adds(adapter: Any, items: list[Mapping[str, Any]], *, rewatches: bool) -> set[str]:
    from cw_platform.orchestrator._history_rewatches import history_event_matches, history_timestamp_tolerance_seconds

    try:
        session = adapter.client.session
        headers = _headers(adapter, force_refresh=True)
        rows = _fetch_all_items(session, headers, since_iso=None, timeout=adapter.cfg.timeout, rewatches=rewatches)
        live, *_ = _parse_rows(
            rows["movies"], rows["shows"], rows["anime"], session=session, headers=headers,
            timeout=adapter.cfg.timeout, limit=None, bridge_tag=_anibridge_release_tag(adapter),
        )
        if not rewatches:
            _dedupe_history_movies(live)
        _cache_save(live, rewatches=rewatches)
        if rewatches or any(item.get("_cw_rewatch_sync") is True for item in items):
            config = getattr(adapter, "raw_cfg", None)
            tolerance = history_timestamp_tolerance_seconds(config if isinstance(config, Mapping) else {})
            matches = history_event_matches(
                {_thaw_key(item): item for item in items}, live, _history_verification_tokens,
                tolerance_seconds=tolerance,
            )
            verified = set(matches)
        else:
            present = set().union(*(_history_verification_tokens(item) for item in live.values()))
            verified = {_thaw_key(item) for item in items if _history_verification_tokens(item) & present}
        _info("add_verify_done", attempted=len(items), verified=len(verified), unresolved=len(items) - len(verified), rewatches=rewatches)
        return verified
    except Exception as exc:
        _warn("add_verify_failed", error_type=exc.__class__.__name__)
        return set()


def _rewatch_receipts(items: list[Mapping[str, Any]], payload: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    added = payload.get("added") or {}
    statuses = added.get("statuses") if isinstance(added, Mapping) else None
    if not isinstance(statuses, list):
        return {}
    receipts: dict[str, dict[str, Any]] = {}
    ambiguous: set[str] = set()
    candidate_counts = {
        "movies": sum(item.get("type") == "movie" for item in items),
        "episodes": sum(item.get("type") == "episode" for item in items),
    }
    for row in statuses:
        if not isinstance(row, Mapping):
            continue
        request = row.get("request")
        response = row.get("response")
        if not isinstance(request, Mapping) or not isinstance(response, Mapping):
            continue
        session_id = _int_or_none(response.get("rewatch_id") or row.get("rewatch_id"))
        status = response.get("rewatch_status") or row.get("rewatch_status")
        ids = request.get("ids")
        if not session_id or session_id < 0 or status not in {"active", "completed", "closed"} or not isinstance(ids, Mapping):
            continue
        bucket = _response_bucket(response.get("simkl_type"))
        if bucket is None:
            continue
        matches = []
        for item in items:
            if item.get("type") not in {"movie", "episode"}:
                continue
            movie = item.get("type") == "movie"
            if bucket != "anime" and movie != (bucket == "movies"):
                continue
            field = "movies" if movie else "episodes"
            if (_int_or_none(added.get(field)) or 0) < candidate_counts[field]:
                continue
            item_ids = _scope_ids_for_freeze(item) or _ids_of(item) or {}
            if not any(str(item_ids.get(name)) == str(value) for name, value in ids.items() if value not in (None, "")):
                continue
            if movie and (not request.get("watched_at") or _as_epoch(request["watched_at"]) != _as_epoch(item.get("watched_at"))):
                continue
            matches.append(item)
        for item in matches:
            key = _thaw_key(item)
            peers = [other for other in matches if (other.get("season"), other.get("episode")) == (item.get("season"), item.get("episode"))]
            if len({_thaw_key(other) for other in peers}) > 1:
                ambiguous.add(key)
                continue
            destination = id_minimal(item)
            destination.update(rewatch_id=session_id, _simkl_rewatch_id=session_id, rewatch_status=status, is_rewatch=True)
            if key in receipts and receipts[key]["item"]["rewatch_id"] != session_id:
                ambiguous.add(key)
            receipts[key] = {"key": key, "item": destination}
    return {key: value for key, value in receipts.items() if key not in ambiguous}


def _completed_movie_keys(items: Iterable[Mapping[str, Any]], payload: Mapping[str, Any]) -> set[str]:
    added = payload.get("added")
    statuses = added.get("statuses") if isinstance(added, Mapping) else None
    completed: set[tuple[str, str, str, int | None]] = set()
    for row in statuses if isinstance(statuses, list) else []:
        request = row.get("request") if isinstance(row, Mapping) else None
        response = row.get("response") if isinstance(row, Mapping) else None
        if not isinstance(request, Mapping) or not isinstance(response, Mapping) or response.get("status") != "completed":
            continue
        ids = request.get("ids")
        buckets = ("movies", "anime") if request.get("type") == "movie" else (str(_response_bucket(response.get("simkl_type"))),)
        for name, value in ids.items() if isinstance(ids, Mapping) else ():
            completed.update((bucket, str(name), str(value), _as_epoch(request.get("watched_at"))) for bucket in buckets)
    keys = set()
    for item in items:
        if item.get("type") != "movie" or movie_part(item):
            continue
        bucket = "anime" if str(item.get("simkl_bucket") or "").strip().lower() == "anime" else "movies"
        watched_at = _as_epoch(item.get("watched_at") or item.get("watchedAt"))
        if any((bucket, str(name), str(value), watched_at) in completed for name, value in _ids_of(item).items()):
            keys.add(_thaw_key(item))
    return keys


def finalize_add(adapter: Any, results: list[dict[str, Any]]) -> None:
    pending = [result for result in results if result.get("_simkl_history_verification")]
    if not pending:
        return
    if replaying():
        for result in pending:
            verification = result.pop("_simkl_history_verification")
            candidates = verification["items"]
            receipts = verification.get("receipts") or {}
            result["confirmed_keys"] = list(dict.fromkeys([*(result.get("confirmed_keys") or []), *receipts]))
            result.setdefault("confirmed_destinations", {}).update(receipts)
            result["accepted_not_seen_live_keys"] = []
            hint = "simkl_write_response_unconfirmed:add"
            result.setdefault("unresolved", []).extend(_unresolved_for_items([item for item in candidates if _thaw_key(item) not in receipts], hint))
            result["count"] = len(result.get("confirmed_keys") or [])
            _unfreeze(receipts)
        return
    items = [item for result in pending for item in result["_simkl_history_verification"]["items"]]
    rewatches = any(result["_simkl_history_verification"]["rewatches"] for result in pending)
    verified = _verify_history_adds(adapter, items, rewatches=rewatches)
    for result in pending:
        verification = result.pop("_simkl_history_verification")
        candidates = verification["items"]
        matched = [_thaw_key(item) for item in candidates if _thaw_key(item) in verified]
        missing = [item for item in candidates if _thaw_key(item) not in verified]
        field = "skipped_keys" if verification["zero_additions"] else "confirmed_keys"
        result[field] = list(dict.fromkeys([*(result.get(field) or []), *matched]))
        hint = "simkl_write_response_unconfirmed:add"
        result.setdefault("unresolved", []).extend(_unresolved_for_items(missing, hint))
        result["count"] = len(result.get("confirmed_keys") or [])
        _freeze_failed_adds(missing, hint)
        _unfreeze(matched)
        _info("write_confirmed", op="add", applied=result["count"],
              skipped=len(result.get("skipped_keys") or []), unresolved=len(result["unresolved"]))


def _freeze_failed_adds(items_list: Iterable[Mapping[str, Any]], hint: str) -> None:
    for item in items_list:
        ids = _scope_ids_for_freeze(item)
        watched_at = item.get("watched_at") or item.get("watchedAt") or None
        watched_str = watched_at if isinstance(watched_at, str) else None
        if ids:
            _freeze(
                item,
                action="add",
                reasons=[hint],
                ids_sent=ids,
                watched_at=watched_str,
            )


def _parse_add_payload(resp: Any, *, op: str) -> tuple[dict[str, Any], dict[str, int], dict[str, list[Any]], str | None]:
    added_new = {"movies": 0, "shows": 0, "episodes": 0}
    not_found: dict[str, list[Any]] = {"movies": [], "shows": [], "episodes": []}
    text = str(getattr(resp, "text", "") or "")
    if not text.strip():
        return {}, added_new, not_found, None
    try:
        payload_raw = resp.json()
    except Exception as exc:
        _dbg("parse_failed", op=op, error=str(exc))
        return {}, added_new, not_found, "simkl_write_response_malformed:json"
    if not isinstance(payload_raw, dict):
        return {}, added_new, not_found, f"simkl_write_response_malformed:{type(payload_raw).__name__}"
    a = payload_raw.get("added")
    if isinstance(a, dict):
        for key in ("movies", "shows", "episodes"):
            try:
                added_new[key] = int(a.get(key) or 0)
            except Exception:
                added_new[key] = 0
    nf = payload_raw.get("not_found")
    if isinstance(nf, dict):
        for key in ("movies", "shows", "episodes"):
            value = nf.get(key)
            not_found[key] = list(value) if isinstance(value, list) else []
    return payload_raw, added_new, not_found, None


def _anime_retry_show_ids(item: Mapping[str, Any]) -> dict[str, str]:
    show_ids = _show_ids_of_episode(item)
    return {k: str(show_ids[k]) for k in ("tvdb",) if show_ids.get(k)}


_ANIME_RESOLVE_MISS_TTL = 7 * 86400


class _AnimeResolveState:
    __slots__ = (
        "resolved",
        "misses",
        "checked",
        "resolved_new",
        "cached_positive",
        "cached_negative",
        "non_anime",
        "failed",
    )

    def __init__(self, resolved: dict[str, str], misses: dict[str, int]) -> None:
        self.resolved = resolved
        self.misses = misses
        self.checked = 0
        self.resolved_new = 0
        self.cached_positive = 0
        self.cached_negative = 0
        self.non_anime = 0
        self.failed = 0


def _load_anime_resolve_cache() -> _AnimeResolveState:
    data = _load_json(_anime_resolve_path())
    resolved: dict[str, str] = {}
    misses: dict[str, int] = {}
    if isinstance(data, Mapping):
        legacy = data.get("tvdb_to_simkl")
        if isinstance(legacy, Mapping):
            resolved.update({str(k): str(v) for k, v in legacy.items() if k and v})
        rows = data.get("resolved")
        if isinstance(rows, Mapping):
            resolved.update({str(k): str(v) for k, v in rows.items() if k and v})
        raw_misses = data.get("misses")
        if isinstance(raw_misses, Mapping):
            for k, v in raw_misses.items():
                ts = _int_or_none(v)
                if k and ts is not None:
                    misses[str(k)] = ts
    return _AnimeResolveState(resolved, misses)


def _save_anime_resolve_cache(state: _AnimeResolveState) -> None:
    _save_json(
        _anime_resolve_path(),
        {"resolved": dict(state.resolved), "misses": dict(state.misses), "updated_at": _as_iso(_now_epoch())},
    )


def _anibridge_config(adapter: Any, *, feature: str = "history") -> Mapping[str, Any] | None:
    cfg = getattr(adapter, "raw_cfg", None)
    if not isinstance(cfg, Mapping):
        return None
    block = cfg.get("anime_mapping")
    if not isinstance(block, Mapping) or not bool(block.get("enabled", False)):
        return None
    if PAIR_FEATURE_OPTIONS_KEY in cfg:
        opts = runtime_pair_feature_options(cfg, feature)
        if not opts.get("use_anime_mapping"):
            return None
    elif feature != "history" or not mapping_enabled_for_feature(cfg, feature):
        return None
    return block


def _anibridge_release_tag(adapter: Any) -> str:
    block = _anibridge_config(adapter)
    if block is None:
        return ""
    return str(block.get("release_tag") or "v3")


def _with_anibridge_map(adapter: Any, item: Mapping[str, Any], block: Mapping[str, Any] | None) -> Mapping[str, Any]:
    if block is None or str(item.get("type") or "").strip().lower() != "episode":
        return item
    if item.get("_cw_anime_map"):
        return item
    try:
        res = resolve_absolute(item, release_tag=str(block.get("release_tag") or "v3"))
    except Exception as exc:
        _dbg("anibridge_resolve_failed", error=exc.__class__.__name__)
        return item
    if res is None:
        return item
    out = dict(item)
    out["_cw_anime_map"] = {
        "absolute": res.absolute,
        "namespace": res.namespace,
        "target_id": res.target_id,
        "entry": res.entry,
        "release_tag": str(block.get("release_tag") or "v3"),
    }
    return out


def _apply_anibridge_maps(adapter: Any, items: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    block = _anibridge_config(adapter)
    if block is None:
        return items
    out = [_with_anibridge_map(adapter, it, block) for it in items]
    mapped = sum(1 for it in out if it.get("_cw_anime_map"))
    if mapped:
        _info("anibridge_mapped", episodes=mapped, candidates=len(out))
    return out


def _offline_simkl_id(namespace: str, ident: str, release_tag: str) -> str | None:
    try:
        found = query_native_identity(release_tag, namespace, ident)
    except Exception:
        return None
    value = str((found or {}).get("simkl") or "").strip()
    return value or None


def _redirect_simkl_id(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    namespace: str,
    ident: str,
    state: _AnimeResolveState,
    release_tag: str = "v3",
    allow_offline: bool = False,
) -> str | None:
    ns = str(namespace or "").strip().lower()
    value = str(ident or "").strip()
    if ns not in ("anidb", "mal", "anilist", "kitsu") or not value:
        return None
    cache_key = f"{ns}:{value}"
    cached = state.resolved.get(cache_key)
    if cached:
        return cached
    if allow_offline:
        offline = _offline_simkl_id(ns, value, release_tag)
        if offline:
            state.resolved[cache_key] = offline
            state.misses.pop(cache_key, None)
            _dbg("anime_identity_offline", namespace=ns, target=value, simkl=offline)
            return offline
    miss_ts = state.misses.get(cache_key)
    if miss_ts is not None and _now_epoch() - int(miss_ts) < _ANIME_RESOLVE_MISS_TTL:
        return None
    try:
        resp = session.get(
            URL_REDIRECT,
            headers=headers,
            params=simkl_api_params_from_headers(headers, **{"to": "simkl", ns: value}),
            timeout=timeout,
            allow_redirects=False,
        )
    except Exception as exc:
        _dbg("anibridge_redirect_failed", namespace=ns, error=exc.__class__.__name__)
        return None
    status = _int_or_none(getattr(resp, "status_code", None))
    resp_headers = getattr(resp, "headers", {})
    location = ""
    if status is not None and 300 <= status < 400 and isinstance(resp_headers, Mapping):
        location = str(resp_headers.get("Location") or resp_headers.get("location") or "")
    marker = "/anime/"
    if not location or marker not in location:
        state.misses[cache_key] = _now_epoch()
        _save_anime_resolve_cache(state)
        return None
    simkl_id = location.split(marker, 1)[1].split("/", 1)[0].strip()
    if not simkl_id.isdigit():
        return None
    state.resolved[cache_key] = simkl_id
    state.misses.pop(cache_key, None)
    _save_anime_resolve_cache(state)
    return simkl_id


def _anibridge_absolute(
    item: Mapping[str, Any],
    ids: Mapping[str, str],
    *,
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    resolve_state: _AnimeResolveState | None,
) -> int | None:
    raw = item.get("_cw_anime_map")
    if not isinstance(raw, Mapping) or resolve_state is None:
        return None
    absolute = _int_or_none(raw.get("absolute"))
    simkl_id = str(ids.get("simkl") or "").strip()
    if absolute is None or absolute <= 0 or not simkl_id:
        return None
    namespace = str(raw.get("namespace") or "")
    target_id = str(raw.get("target_id") or "")
    if str(namespace).strip().lower() == "simkl":
        return absolute if target_id == simkl_id else None
    release_tag = str(raw.get("release_tag") or "v3")
    resolved = _redirect_simkl_id(session, headers, timeout, namespace, target_id, resolve_state, release_tag)
    if resolved != simkl_id:
        _dbg(
            "anibridge_entity_rejected",
            namespace=namespace,
            target=target_id,
            expected=simkl_id,
            resolved=resolved,
        )
        return None
    return absolute


def _simkl_override_absolute(item: Mapping[str, Any], ids: Mapping[str, str]) -> int | None:
    raw = item.get("_cw_anime_map")
    if not isinstance(raw, Mapping):
        return None
    namespace = str(raw.get("namespace") or "").strip().lower()
    if namespace != "simkl":
        return None
    target_id = str(raw.get("target_id") or "").strip()
    simkl_id = str(ids.get("simkl") or "").strip()
    if not target_id or target_id != simkl_id:
        return None
    absolute = _int_or_none(raw.get("absolute"))
    return absolute if absolute is not None and absolute > 0 else None


def _log_anime_resolve_summary(state: _AnimeResolveState) -> None:
    if state.checked <= 0:
        return
    _info(
        "anime_resolve_summary",
        checked=state.checked,
        resolved=state.resolved_new,
        cached_positive=state.cached_positive,
        cached_negative=state.cached_negative,
        non_anime=state.non_anime,
        failed=state.failed,
    )


def _load_anime_episode_map_cache() -> dict[str, list[dict[str, Any]]]:
    data = _load_json(_anime_episode_map_path())
    shows = data.get("shows") if isinstance(data, Mapping) else None
    out: dict[str, list[dict[str, Any]]] = {}
    if not isinstance(shows, Mapping):
        return out
    for key, rows in shows.items():
        if not key or not isinstance(rows, list):
            continue
        clean = [dict(row) for row in rows if isinstance(row, Mapping)]
        if clean:
            out[str(key)] = clean
    return out


def _save_anime_episode_map_cache(rows: Mapping[str, list[dict[str, Any]]]) -> None:
    _save_json(_anime_episode_map_path(), {"shows": dict(rows), "updated_at": _as_iso(_now_epoch())})


def _load_anime_episode_alias_cache() -> dict[str, dict[str, Any]]:
    data = _load_json(_anime_episode_alias_path())
    rows = data.get("episodes") if isinstance(data, Mapping) else None
    if not isinstance(rows, Mapping):
        return {}
    return {str(k): dict(v) for k, v in rows.items() if k and isinstance(v, Mapping)}


def _save_anime_episode_alias_cache(rows: Mapping[str, Mapping[str, Any]]) -> None:
    _save_json(_anime_episode_alias_path(), {"episodes": dict(rows), "updated_at": _as_iso(_now_epoch())})


def _anime_episode_alias_key(ids: Mapping[str, Any], episode_number: int) -> str | None:
    simkl_id = str(ids.get("simkl") or ids.get("simkl_id") or "").strip()
    if not simkl_id:
        return None
    try:
        ep_num = int(episode_number)
    except Exception:
        return None
    if ep_num <= 0:
        return None
    return f"{simkl_id}:{ep_num}"


def _remember_anime_episode_aliases(
    retry_payload: Mapping[str, Any],
    retry_index: Mapping[tuple[str, int], Mapping[str, Any]],
    accepted: set[str],
) -> None:
    if not accepted:
        return
    rows = _load_anime_episode_alias_cache()
    changed = False
    ids_by_group: dict[str, dict[str, Any]] = {}
    for anime in retry_payload.get("anime") or []:
        if not isinstance(anime, Mapping):
            continue
        ids = {str(k): str(v) for k, v in dict(anime.get("ids") or {}).items() if v is not None}
        if ids:
            ids_by_group[json.dumps(ids, sort_keys=True)] = ids
    for (group_key, ep_num), item in retry_index.items():
        item_key = _thaw_key(item)
        if item_key not in accepted:
            continue
        alias_key = _anime_episode_alias_key(ids_by_group.get(group_key) or {}, ep_num)
        if not alias_key:
            continue
        raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
        raw_episode = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
        s_num = _int_or_none(raw_season)
        e_num = _int_or_none(raw_episode)
        if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
            continue
        show_ids = _show_ids_of_episode(item)
        if not show_ids:
            continue
        rows[alias_key] = {
            "season": s_num,
            "episode": e_num,
            "show_ids": {str(k): str(v) for k, v in show_ids.items() if v is not None},
            "title": item.get("title"),
            "series_title": item.get("series_title"),
            "series_year": item.get("series_year") or item.get("year"),
        }
        changed = True
    if changed:
        _save_anime_episode_alias_cache(rows)


def _title_match_key(value: Any) -> str:
    text = str(value or "").strip().lower()
    if not text:
        return ""
    return " ".join(part for part in re.split(r"[^a-z0-9]+", text) if part)


def _title_loose_match(left: Any, right: Any) -> bool:
    left_key = _title_match_key(left)
    right_key = _title_match_key(right)
    if not left_key or not right_key:
        return False
    if left_key == right_key:
        return True
    left_tokens = set(left_key.split())
    right_tokens = set(right_key.split())
    overlap = len(left_tokens & right_tokens)
    token_score = overlap / max(len(left_tokens | right_tokens), 1)
    sequence_score = SequenceMatcher(None, left_key, right_key).ratio()
    return token_score >= 0.4 or sequence_score >= 0.6 or (overlap >= 3 and token_score >= 0.2 and sequence_score >= 0.4)


def _title_match_score(left: Any, right: Any) -> float:
    left_key = _title_match_key(left)
    right_key = _title_match_key(right)
    if not left_key or not right_key:
        return 0.0
    left_tokens = set(left_key.split())
    right_tokens = set(right_key.split())
    token_score = len(left_tokens & right_tokens) / max(len(left_tokens | right_tokens), 1)
    sequence_score = SequenceMatcher(None, left_key, right_key).ratio()
    return max(token_score, sequence_score)


def _source_episode_alias_for_native_number(
    aliases: Mapping[str, Mapping[str, Any]],
    title: Any,
    episode_number: int,
) -> Mapping[str, Any] | None:
    if episode_number < 30:
        return None
    scored: list[tuple[float, Mapping[str, Any]]] = []
    for alias in aliases.values():
        if _int_or_none(alias.get("episode")) != episode_number:
            continue
        if not _title_loose_match(title, alias.get("title")):
            continue
        scored.append((_title_match_score(title, alias.get("title")), alias))
    if not scored:
        return None
    scored.sort(key=lambda row: row[0], reverse=True)
    if len(scored) > 1 and scored[0][0] == scored[1][0]:
        return None
    return scored[0][1]


def _anime_source_episode_absolute_match(item: Mapping[str, Any], rows: list[dict[str, Any]], e_num: int) -> int | None:
    if e_num < 30:
        return None
    native_hits = [row for row in rows if _row_anime_episode_number(row) == e_num]
    if not native_hits:
        return None
    row = max(native_hits, key=lambda candidate: _title_match_score(item.get("title"), candidate.get("title")))
    if not _title_loose_match(item.get("title"), row.get("title")):
        return None
    return e_num


def _anime_episode_rows(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    simkl_id: str,
    cache: dict[str, list[dict[str, Any]]],
    *,
    force_refresh: bool = False,
) -> list[dict[str, Any]]:
    simkl_id = str(simkl_id or "").strip()
    if not simkl_id:
        return []
    cached = cache.get(simkl_id)
    if isinstance(cached, list) and not force_refresh:
        return cached
    try:
        resp = session.get(
            f"{URL_ANIME_EPISODES}/{simkl_id}",
            headers=headers,
            params=simkl_api_params_from_headers(headers),
            timeout=timeout,
        )
    except Exception as exc:
        _dbg("anime_episode_map_failed", simkl=simkl_id, error=exc.__class__.__name__)
        return cached if isinstance(cached, list) else []
    if not (200 <= getattr(resp, "status_code", 0) < 300):
        _dbg("anime_episode_map_miss", simkl=simkl_id, status=getattr(resp, "status_code", None))
        return cached if isinstance(cached, list) else []
    try:
        payload = resp.json() if (getattr(resp, "text", "") or "").strip() else []
    except Exception as exc:
        _dbg("anime_episode_map_malformed", simkl=simkl_id, error=exc.__class__.__name__)
        return []
    if not isinstance(payload, list):
        return cached if isinstance(cached, list) else []
    rows: list[dict[str, Any]] = []
    for row in payload:
        if not isinstance(row, Mapping):
            continue
        episode = _int_or_none(row.get("episode"))
        if episode is None or episode <= 0:
            continue
        tvdb = row.get("tvdb") if isinstance(row.get("tvdb"), Mapping) else {}
        mapped: dict[str, Any] = {
            "episode": episode,
            "title": row.get("title"),
            "ids": _episode_exact_ids(row),
            "tvdb": {
                "season": _int_or_none(tvdb.get("season")) if isinstance(tvdb, Mapping) else None,
                "episode": _int_or_none(tvdb.get("episode")) if isinstance(tvdb, Mapping) else None,
            },
        }
        rows.append(mapped)
    if rows:
        cache[simkl_id] = rows
        _save_anime_episode_map_cache(cache)
    elif isinstance(cached, list):
        return cached
    return rows


def _row_anime_episode_number(row: Mapping[str, Any]) -> int | None:
    e_num = _int_or_none(row.get("episode"))
    return e_num if e_num is not None and e_num > 0 else None


def _anime_tvdb_season_episode_for_number(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    ids: Mapping[str, Any],
    episode_number: int,
    episode_cache: dict[str, list[dict[str, Any]]],
) -> tuple[int, int] | None:
    rows = _anime_episode_rows(session, headers, timeout, str(ids.get("simkl") or ""), episode_cache)
    if not rows:
        return None
    for row in rows:
        if _int_or_none(row.get("episode")) != int(episode_number):
            continue
        tvdb = row.get("tvdb")
        if not isinstance(tvdb, Mapping):
            return None
        season = _int_or_none(tvdb.get("season"))
        episode = _int_or_none(tvdb.get("episode"))
        if season is not None and season >= 0 and episode is not None and episode > 0:
            return season, episode
        return None
    return None


def _anime_episode_title_for_number(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    ids: Mapping[str, Any],
    episode_number: int,
    episode_cache: dict[str, list[dict[str, Any]]],
) -> str | None:
    rows = _anime_episode_rows(session, headers, timeout, str(ids.get("simkl") or ""), episode_cache)
    for row in rows:
        if _int_or_none(row.get("episode")) != int(episode_number):
            continue
        title = row.get("title")
        return title if isinstance(title, str) and title.strip() else None
    return None


def _confirmed_alias_native_number(
    ids: Mapping[str, str],
    item: Mapping[str, Any],
    s_num: int,
    e_num: int,
    alias_cache: Mapping[str, Mapping[str, Any]],
) -> int | None:
    simkl_id = str(ids.get("simkl") or "").strip()
    if not simkl_id or not alias_cache:
        return None
    show_ids = _show_ids_of_episode(item)
    prefix = f"{simkl_id}:"
    for key, alias in alias_cache.items():
        if not str(key).startswith(prefix) or not isinstance(alias, Mapping):
            continue
        if _int_or_none(alias.get("season")) != s_num or _int_or_none(alias.get("episode")) != e_num:
            continue
        alias_show_ids = alias.get("show_ids") if isinstance(alias.get("show_ids"), Mapping) else {}
        if show_ids and alias_show_ids and not _show_ids_overlap(show_ids, alias_show_ids):
            continue
        native = _int_or_none(str(key).split(":", 1)[1])
        if native is not None and native > 0:
            return native
    return None


def _row_episode_id(row: Mapping[str, Any], field: str) -> str:
    row_ids = row.get("ids") if isinstance(row.get("ids"), Mapping) else {}
    return str(cast(Mapping[str, Any], row_ids).get(field) or "").strip()


def _anime_row_confirms_source(row: Mapping[str, Any], item: Mapping[str, Any], s_num: int, e_num: int) -> bool:
    item_ids = _episode_lookup_ids(item)
    for field in _EPISODE_LOOKUP_ID_KEYS:
        row_value = _row_episode_id(row, field)
        item_value = str(item_ids.get(field) or "").strip()
        if row_value and item_value:
            return row_value == item_value
    tvdb = row.get("tvdb") if isinstance(row.get("tvdb"), Mapping) else {}
    row_season = _int_or_none(cast(Mapping[str, Any], tvdb).get("season"))
    row_episode = _int_or_none(cast(Mapping[str, Any], tvdb).get("episode"))
    if row_season is not None and row_episode is not None:
        return row_season == s_num and row_episode == e_num
    return False


def _anime_season_zero_native_number(item: Mapping[str, Any], rows: list[dict[str, Any]], e_num: int) -> int | None:
    candidate: Mapping[str, Any] | None = None
    item_ids = _episode_lookup_ids(item)
    for field in _EPISODE_LOOKUP_ID_KEYS:
        value = str(item_ids.get(field) or "").strip()
        if not value:
            continue
        hits = [row for row in rows if _row_episode_id(row, field) == value]
        if hits:
            if len(hits) != 1:
                return None
            candidate = hits[0]
            break
    if candidate is None:
        tvdb_hits = [
            row for row in rows
            if isinstance(row.get("tvdb"), Mapping)
            and _int_or_none(cast(Mapping[str, Any], row["tvdb"]).get("season")) == 0
            and _int_or_none(cast(Mapping[str, Any], row["tvdb"]).get("episode")) == e_num
        ]
        if len(tvdb_hits) == 1:
            candidate = tvdb_hits[0]
    if candidate is None:
        title_key = _title_match_key(item.get("title"))
        if title_key:
            title_hits = [row for row in rows if _title_match_key(row.get("title")) == title_key]
            if len(title_hits) == 1:
                candidate = title_hits[0]
    if candidate is None:
        return None
    native_number = _row_anime_episode_number(candidate)
    if native_number is None:
        return None
    native_hits = [row for row in rows if _row_anime_episode_number(row) == native_number]
    if len(native_hits) != 1:
        _dbg("anime_season_zero_ambiguous", native=native_number, rows=len(native_hits))
        return None
    return native_number


def _invalidate_anime_episode_alias(ids: Mapping[str, str], native_number: int) -> None:
    alias_key = _anime_episode_alias_key(ids, native_number)
    if not alias_key:
        return
    rows = _load_anime_episode_alias_cache()
    if rows.pop(alias_key, None) is None:
        return
    _save_anime_episode_alias_cache(rows)
    _dbg("anime_alias_rejected", alias=alias_key, reason="season_zero_unconfirmed")


def _anime_retry_episode_number(
    item: Mapping[str, Any],
    ids: Mapping[str, str],
    *,
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    episode_cache: dict[str, list[dict[str, Any]]],
    alias_cache: Mapping[str, Mapping[str, Any]] | None = None,
    resolve_state: _AnimeResolveState | None = None,
) -> int | None:
    raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
    raw_episode = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
    s_num = _int_or_none(raw_season)
    e_num = _int_or_none(raw_episode)
    if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
        return None
    if s_num == 0:
        rows = _anime_episode_rows(session, headers, timeout, str(ids.get("simkl") or ""), episode_cache)
        if not rows:
            return None
        alias_native = _confirmed_alias_native_number(ids, item, s_num, e_num, alias_cache) if alias_cache else None
        if alias_native is not None:
            native_hits = [r for r in rows if _row_anime_episode_number(r) == alias_native]
            if len(native_hits) == 1 and _anime_row_confirms_source(native_hits[0], item, s_num, e_num):
                return alias_native
            _invalidate_anime_episode_alias(ids, alias_native)
        return _anime_season_zero_native_number(item, rows, e_num)
    if alias_cache:
        alias_native = _confirmed_alias_native_number(ids, item, s_num, e_num, alias_cache)
        if alias_native is not None:
            return alias_native
    override_absolute = _simkl_override_absolute(item, ids)
    rows = _anime_episode_rows(session, headers, timeout, str(ids.get("simkl") or ""), episode_cache)
    if override_absolute is not None and not rows:
        return override_absolute
    if rows:
        if override_absolute is not None:
            abs_hits = [row for row in rows if _row_anime_episode_number(row) == override_absolute]
            if len(abs_hits) == 1:
                return override_absolute
            refreshed = _anime_episode_rows(
                session,
                headers,
                timeout,
                str(ids.get("simkl") or ""),
                episode_cache,
                force_refresh=True,
            )
            if refreshed is not rows:
                abs_hits = [row for row in refreshed if _row_anime_episode_number(row) == override_absolute]
                if len(abs_hits) == 1:
                    return override_absolute
                rows = refreshed
            return override_absolute
        abs_candidates = [_int_or_none(item.get("_trakt_number_abs"))]
        abs_candidates.append(
            _anibridge_absolute(
                item,
                ids,
                session=session,
                headers=headers,
                timeout=timeout,
                resolve_state=resolve_state,
            )
        )
        for abs_num in abs_candidates:
            if abs_num is None or abs_num <= 0:
                continue
            abs_hits = [row for row in rows if _row_anime_episode_number(row) == abs_num]
            if len(abs_hits) == 1:
                mapped = _row_anime_episode_number(abs_hits[0])
                if mapped:
                    return mapped
        direct = [
            row for row in rows
            if isinstance(row.get("tvdb"), Mapping)
            and _int_or_none(cast(Mapping[str, Any], row["tvdb"]).get("season")) == s_num
            and _int_or_none(cast(Mapping[str, Any], row["tvdb"]).get("episode")) == e_num
        ]
        if len(direct) == 1:
            mapped = _row_anime_episode_number(direct[0])
            if mapped:
                return mapped
        title_key = _title_match_key(item.get("title"))
        if title_key:
            title_hits = [row for row in rows if _title_match_key(row.get("title")) == title_key]
            if len(title_hits) == 1:
                mapped = _row_anime_episode_number(title_hits[0])
                if mapped:
                    return mapped
        absolute = _anime_source_episode_absolute_match(item, rows, e_num)
        if absolute:
            return absolute
    return None


def _source_season_episode(item: Mapping[str, Any]) -> tuple[int, int] | None:
    raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
    raw_episode = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
    s_num = _int_or_none(raw_season)
    e_num = _int_or_none(raw_episode)
    if s_num is None or s_num < 0 or e_num is None or e_num <= 0:
        return None
    return s_num, e_num


def _anime_retry_episode_numbers_for_group(
    items_list: list[Mapping[str, Any]],
    ids: Mapping[str, str],
    *,
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    episode_cache: dict[str, list[dict[str, Any]]],
    resolve_state: _AnimeResolveState | None = None,
) -> dict[str, int]:
    mapped: dict[str, int] = {}
    anchors_by_season: dict[int, list[tuple[int, int]]] = {}
    alias_cache = _load_anime_episode_alias_cache()
    for item in items_list:
        item_key = _thaw_key(item)
        source = _source_season_episode(item)
        if source is None:
            continue
        ep_num = _anime_retry_episode_number(
            item,
            ids,
            session=session,
            headers=headers,
            timeout=timeout,
            episode_cache=episode_cache,
            alias_cache=alias_cache,
            resolve_state=resolve_state,
        )
        if ep_num is None:
            continue
        mapped[item_key] = ep_num
        s_num, e_num = source
        anchors_by_season.setdefault(s_num, []).append((e_num, ep_num))

    rows = _anime_episode_rows(session, headers, timeout, str(ids.get("simkl") or ""), episode_cache)
    max_episode = max((_int_or_none(row.get("episode")) or 0 for row in rows), default=0)
    for item in items_list:
        item_key = _thaw_key(item)
        if item_key in mapped:
            continue
        source = _source_season_episode(item)
        if source is None:
            continue
        s_num, e_num = source
        if s_num == 0:
            continue
        candidates: set[int] = set()
        for anchor_source, anchor_mapped in anchors_by_season.get(s_num) or []:
            inferred = anchor_mapped + (e_num - anchor_source)
            if inferred > 0 and (not max_episode or inferred <= max_episode):
                candidates.add(inferred)
        if len(candidates) == 1:
            mapped[item_key] = next(iter(candidates))
    return mapped


def _resolved_anime_ids_for_tvdb(session: Any, headers: Mapping[str, str], timeout: float, tvdb: str, state: _AnimeResolveState) -> dict[str, str]:
    tvdb = str(tvdb or "").strip()
    if not tvdb:
        return {}
    state.checked += 1
    if tvdb in state.resolved:
        state.cached_positive += 1
        return {"simkl": state.resolved[tvdb], "tvdb": tvdb}
    miss_ts = state.misses.get(tvdb)
    if miss_ts is not None:
        if _now_epoch() - int(miss_ts) < _ANIME_RESOLVE_MISS_TTL:
            state.cached_negative += 1
            return {}
        state.misses.pop(tvdb, None)
    try:
        resp = session.get(
            URL_REDIRECT,
            headers=headers,
            params=simkl_api_params_from_headers(headers, to="simkl", tvdb=tvdb),
            timeout=timeout,
            allow_redirects=False,
        )
    except Exception as exc:
        state.failed += 1
        _dbg("anime_resolve_failed", method="redirect", tvdb=tvdb, error=exc.__class__.__name__)
        return {}
    status = _int_or_none(getattr(resp, "status_code", None))
    is_redirect = status is not None and 300 <= status < 400
    location = ""
    resp_headers = getattr(resp, "headers", {})
    if isinstance(resp_headers, Mapping):
        location = str(resp_headers.get("Location") or resp_headers.get("location") or "")
    if not (is_redirect and location):
        state.failed += 1
        _dbg("anime_resolve_failed", method="redirect", tvdb=tvdb, status=status)
        return {}
    marker = "/anime/"
    if marker not in location:
        state.non_anime += 1
        state.misses[tvdb] = _now_epoch()
        _save_anime_resolve_cache(state)
        return {}
    tail = location.split(marker, 1)[1]
    simkl_id = tail.split("/", 1)[0].strip()
    if not simkl_id.isdigit():
        return {}
    state.resolved[tvdb] = simkl_id
    state.misses.pop(tvdb, None)
    state.resolved_new += 1
    _save_anime_resolve_cache(state)
    return {"simkl": simkl_id, "tvdb": tvdb}


def _anibridge_native_simkl_ids(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    item: Mapping[str, Any],
    state: _AnimeResolveState,
) -> dict[str, str]:
    raw = item.get("_cw_anime_map")
    if not isinstance(raw, Mapping):
        return {}
    namespace = str(raw.get("namespace") or "").strip().lower()
    target_id = str(raw.get("target_id") or "").strip()
    if not namespace or not target_id:
        return {}
    if namespace == "simkl":
        _dbg("anime_identity_override", target=target_id)
        return {"simkl": target_id}
    release_tag = str(raw.get("release_tag") or "v3")
    simkl_id = _redirect_simkl_id(session, headers, timeout, namespace, target_id, state, release_tag, allow_offline=True)
    if not simkl_id:
        return {}
    _dbg("anibridge_native_entry", namespace=namespace, target=target_id, simkl=simkl_id)
    return {"simkl": simkl_id}


def _native_anime_ids_for_mismatched_show(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    item: Mapping[str, Any],
    state: _AnimeResolveState,
    *,
    mapping_enabled: bool,
) -> dict[str, str]:
    if not mapping_enabled:
        return {}
    mapped = _anibridge_native_simkl_ids(session, headers, timeout, item, state)
    if str(mapped.get("simkl") or "").strip():
        return mapped
    show_ids = _show_ids_of_episode(item)
    tvdb = str(show_ids.get("tvdb") or "").strip()
    if not (item.get("_cw_anime_map") or _is_anime_like(item, show_ids) or state.resolved.get(tvdb)):
        return {}
    if tvdb:
        resolved = _resolved_anime_ids_for_tvdb(session, headers, timeout, tvdb, state)
        if str(resolved.get("simkl") or "").strip():
            return resolved
    return {}


def _build_anime_retry_payload(
    items_list: Iterable[Mapping[str, Any]],
    *,
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    confirmed_keys: set[str] | None = None,
    response_ids_by_key: Mapping[str, Mapping[str, str]] | None = None,
    resolve_state: _AnimeResolveState | None = None,
) -> tuple[dict[str, Any], dict[tuple[str, int], Mapping[str, Any]], list[Mapping[str, Any]]]:
    groups: dict[str, dict[str, Any]] = {}
    index: dict[tuple[str, int], Mapping[str, Any]] = {}
    retry_items: list[Mapping[str, Any]] = []
    confirmed = set(confirmed_keys or set())
    response_ids = dict(response_ids_by_key or {})
    if resolve_state is None:
        resolve_state = _load_anime_resolve_cache()
    episode_cache = _load_anime_episode_map_cache()
    eligible_by_group: dict[str, tuple[dict[str, str], list[Mapping[str, Any]]]] = {}
    for item in items_list:
        item_key = _thaw_key(item)
        if item_key not in confirmed:
            continue
        ids = _anime_retry_show_ids(item)
        ids.update({k: str(v) for k, v in dict(response_ids.get(item_key) or {}).items() if k in {"simkl", "tvdb"} and v})
        if ids.get("tvdb") and not ids.get("simkl"):
            ids.update(_resolved_anime_ids_for_tvdb(session, headers, timeout, ids["tvdb"], resolve_state))
        if not ids:
            continue
        group_key = json.dumps(ids, sort_keys=True)
        _ids, grouped_items = eligible_by_group.setdefault(group_key, (dict(ids), []))
        grouped_items.append(item)

    for group_key, (ids, grouped_items) in eligible_by_group.items():
        mapped_by_key = _anime_retry_episode_numbers_for_group(
            grouped_items,
            ids,
            session=session,
            headers=headers,
            timeout=timeout,
            episode_cache=episode_cache,
            resolve_state=resolve_state,
        )
        for item in grouped_items:
            item_key = _thaw_key(item)
            mapped_episode = mapped_by_key.get(item_key)
            watched_at = item.get("watched_at") or item.get("watchedAt")
            if mapped_episode is None:
                continue
            if not isinstance(watched_at, str) or not watched_at:
                if not _undated_watched_state(item):
                    continue
                watched_at = ""
            group = groups.setdefault(group_key, {"ids": dict(ids), "episodes": []})
            group.setdefault("episodes", []).append({"number": mapped_episode, **({"watched_at": watched_at} if watched_at else {})})
            index[(group_key, mapped_episode)] = item
            retry_items.append(item)
    if not groups:
        return {}, {}, []
    return {"anime": list(groups.values())}, index, retry_items


def _match_show_group_key(obj: Mapping[str, Any], id_index: Mapping[tuple[str, str], str]) -> str | None:
    for field, value in (obj.get("ids") or {}).items():
        if value is None:
            continue
        matched = id_index.get((str(field), str(value)))
        if matched:
            return matched
    return None


def _match_retry_group_key(obj: Mapping[str, Any], retry_payload: Mapping[str, Any]) -> str | None:
    obj_ids = {str(k): str(v) for k, v in dict(obj.get("ids") or {}).items() if v is not None}
    if not obj_ids:
        return None
    for show in retry_payload.get("anime") or []:
        if not isinstance(show, Mapping):
            continue
        ids = {str(k): str(v) for k, v in dict(show.get("ids") or {}).items() if v is not None}
        if any(obj_ids.get(k) == v for k, v in ids.items()):
            return json.dumps(ids, sort_keys=True)
    return None


def _add_native_anime(
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    retry_candidates: list[Mapping[str, Any]],
    *,
    confirmed_keys: set[str] | None = None,
    response_ids_by_key: Mapping[str, Mapping[str, str]] | None = None,
    native_identity: dict[str, dict[str, Any]] | None = None,
    rewatches: bool = False,
    resolve_state: _AnimeResolveState | None = None,
    adapter: Any = None,
    status_context: dict[str, Any] | None = None,
) -> tuple[set[str], set[str], set[str], list[dict[str, Any]]]:
    body, retry_index, retry_items = _build_anime_retry_payload(
        retry_candidates,
        session=session,
        headers=headers,
        timeout=timeout,
        confirmed_keys=confirmed_keys,
        response_ids_by_key=response_ids_by_key,
        resolve_state=resolve_state,
    )
    confirmed = set(confirmed_keys or set())
    retry_item_keys = {_thaw_key(item) for item in retry_items}
    # Native anime candidates must not fall back to the normal show payload.
    # If we're unable to map them to SIMKL episode numbers, keep them visibly unresolved.
    # Experimental logic
    unmapped_items = [
        item for item in retry_candidates
        if _thaw_key(item) in confirmed and _thaw_key(item) not in retry_item_keys
    ]
    unmapped_keys = {_thaw_key(item) for item in unmapped_items}
    unmapped_unresolved = _unresolved_for_items(unmapped_items, "simkl_anime_unmapped:episodes")
    if not body:
        return set(), unmapped_keys, set(), unmapped_unresolved
    retry_keys = {_thaw_key(item) for item in retry_items}
    _stamp_added_at(body)
    try:
        status_groups: dict[str, list[Mapping[str, Any]]] = {}
        for (group_key, _episode), item in retry_index.items():
            status_groups.setdefault(group_key, []).append(item)
        _apply_source_watch_status(adapter, body, status_groups, status_context if status_context is not None else {})
        resp = _post_write(
            session,
            URL_ADD,
            headers=headers,
            params=_params(headers, rewatches=rewatches),
            json=body,
            timeout=timeout,
        )
    except Exception as exc:
        hint = _write_failure_hint(exc=exc, reason="anime_write_failed")
        _warn("write_failed", op="add_anime", error=str(exc))
        _freeze_failed_adds(retry_items, hint)
        return set(), retry_keys, set(), _unresolved_for_items(retry_items, hint)
    if not (200 <= resp.status_code < 300):
        hint = _write_failure_hint(resp, reason="anime_write_failed")
        _warn("write_failed", op="add_anime", status=resp.status_code, body=(resp.text or "")[:200])
        _freeze_failed_adds(retry_items, hint)
        return set(), retry_keys, set(), _unresolved_for_items(retry_items, hint)

    payload, added_new, not_found, parse_error = _parse_add_payload(resp, op="add_anime_response")
    if parse_error:
        _freeze_failed_adds(retry_items, parse_error)
        return set(), retry_keys, set(), _unresolved_for_items(retry_items, parse_error)

    failed: set[str] = set(unmapped_keys)
    unresolved: list[dict[str, Any]] = list(unmapped_unresolved)
    for obj in not_found["shows"][:50]:
        if not isinstance(obj, Mapping):
            continue
        group_key = _match_retry_group_key(obj, body)
        if not group_key:
            continue
        for (idx_group, _e_num), orig in retry_index.items():
            if idx_group == group_key:
                key = _thaw_key(orig)
                failed.add(key)
                unresolved.append({"item": id_minimal(orig), "hint": "simkl_not_found:anime:shows", "reason": "simkl_not_found:anime:shows"})
    for obj in not_found["episodes"][:50]:
        if not isinstance(obj, Mapping):
            continue
        group_key = _match_retry_group_key(obj, body)
        if not group_key:
            continue
        for episode in obj.get("episodes") or []:
            if not isinstance(episode, Mapping):
                continue
            e_num = _int_or_none(episode.get("number") if episode.get("number") is not None else episode.get("episode"))
            if e_num is None:
                continue
            orig = retry_index.get((group_key, e_num))
            if orig is not None:
                key = _thaw_key(orig)
                failed.add(key)
                unresolved.append({"item": id_minimal(orig), "hint": "simkl_not_found:anime:episodes", "reason": "simkl_not_found:anime:episodes"})
        for season in obj.get("seasons") or []:
            if not isinstance(season, Mapping):
                continue
            for episode in season.get("episodes") or []:
                if not isinstance(episode, Mapping):
                    continue
                e_num = _int_or_none(episode.get("number") if episode.get("number") is not None else episode.get("episode"))
                if e_num is None:
                    continue
                orig = retry_index.get((group_key, e_num))
                if orig is not None:
                    key = _thaw_key(orig)
                    failed.add(key)
                    unresolved.append({"item": id_minimal(orig), "hint": "simkl_not_found:anime:episodes", "reason": "simkl_not_found:anime:episodes"})

    accepted_candidates = [item for item in retry_items if _thaw_key(item) not in failed]
    accepted = {_thaw_key(item) for item in accepted_candidates}
    if failed:
        failed_items = [item for item in retry_candidates if _thaw_key(item) in failed]
        _freeze_failed_adds(failed_items, "simkl_not_found:anime")
    skipped = retry_keys - accepted - failed
    if accepted:
        _remember_anime_episode_aliases(body, retry_index, accepted)
        _unfreeze(accepted)
        if native_identity is not None:
            for (group_key, ep_num), orig in retry_index.items():
                item_key = _thaw_key(orig)
                if item_key not in accepted:
                    continue
                try:
                    group_ids = json.loads(group_key)
                except Exception:
                    continue
                record_id = str((group_ids or {}).get("simkl") or "").strip()
                if record_id:
                    native_identity[item_key] = {"simkl_record_id": record_id, "native_episode_number": int(ep_num)}
    if accepted or skipped:
        log_fields: dict[str, Any] = {
            "op": "add",
            "applied": len(accepted),
            "skipped": len(skipped),
            "unresolved": len(failed),
            "anime": len((body.get("anime") or [])),
        }
        if skipped:
            log_fields["reason"] = "simkl_write_response_ambiguous:anime_count"
        _info("anime_write_done", **log_fields)
    return accepted, failed, skipped, unresolved


_REDATE_FIELD = "_cw_redate_from"


def _is_redate(item: Any) -> bool:
    return isinstance(item, Mapping) and isinstance(item.get(_REDATE_FIELD), Mapping)


def _edit_dates_auth_ok(adapter: Any) -> bool:
    from providers.auth._auth_SIMKL import auth_version

    raw = getattr(adapter, "raw_cfg", None)
    block = raw.get("simkl") if isinstance(raw, Mapping) else None
    block = block if isinstance(block, Mapping) else {}
    token = str(getattr(getattr(adapter, "cfg", None), "access_token", "") or block.get("access_token") or "")
    return auth_version({**block, "access_token": token}) >= 2


def _simkl_record_id(value: Any) -> Any:
    text = str(value or "").strip()
    return int(text) if text.isdigit() else text


def _edit_dates_entry(item: Mapping[str, Any]) -> tuple[str, dict[str, Any]] | str:
    old = item.get(_REDATE_FIELD)
    watched_at = str(item.get("watched_at") or "").strip()
    if not isinstance(old, Mapping) or _as_epoch(watched_at) is None:
        return "simkl_edit_dates_missing_date"
    typ = str(old.get("type") or "").lower()
    anime = str(old.get("simkl_bucket") or "").strip().lower() == "anime"
    if typ == "movie":
        ids = _ids_of(old)
        if movie_part(old):
            return "simkl_edit_dates_unsupported"
        if not ids:
            return "missing_ids"
        kind, entry = ("anime" if anime else "movies"), {"ids": ids, "watched_at": watched_at}
    elif typ == "episode" and anime:
        record = _simkl_record_id(_raw_show_ids(old).get("simkl"))
        number = _int_or_none(old.get("_simkl_episode_number"))
        if not record or not number or number <= 0:
            return "simkl_anime_edit_dates_unmapped"
        kind, entry = "anime", {"ids": {"simkl": record}, "episodes": [{"number": number, "watched_at": watched_at}]}
    elif typ == "episode":
        show_ids = _show_ids_of_episode(old)
        s_num, e_num = _int_or_none(old.get("season")), _int_or_none(old.get("episode"))
        if not show_ids or s_num is None or s_num < 0 or not e_num or e_num <= 0:
            return "missing_show_ids_or_s/e"
        kind, entry = "shows", {"ids": show_ids, "seasons": [{"number": s_num, "episodes": [{"number": e_num, "watched_at": watched_at}]}]}
    else:
        return "simkl_edit_dates_unsupported"
    rewatch_id = _int_or_none(old.get("rewatch_id") or old.get("_simkl_rewatch_id"))
    if rewatch_id is not None:
        entry["rewatch_id"] = rewatch_id
    return kind, entry


def _ids_overlap(left: Any, right: Any) -> bool:
    if not isinstance(left, Mapping) or not isinstance(right, Mapping):
        return False
    return any(
        str(value).strip().lower() == str(right.get(key)).strip().lower()
        for key, value in left.items()
        if value not in (None, "") and right.get(key) not in (None, "")
    )


def _edit_dates_numbers(node: Mapping[str, Any]) -> set[tuple[int | None, int | None]]:
    out: set[tuple[int | None, int | None]] = {(1, _int_or_none(ep.get("number"))) for ep in node.get("episodes") or [] if isinstance(ep, Mapping)}
    for season in node.get("seasons") or []:
        if isinstance(season, Mapping):
            s_num = _int_or_none(season.get("number"))
            out.update((s_num, _int_or_none(ep.get("number"))) for ep in season.get("episodes") or [] if isinstance(ep, Mapping))
    return out


def _edit_dates_failures(payload: Mapping[str, Any], entries: list[tuple[str, dict[str, Any], Mapping[str, Any]]]) -> dict[int, str]:
    not_found = payload.get("not_found")
    not_found = not_found if isinstance(not_found, Mapping) else {}
    titles = [row for field in ("movies", "shows", "anime") for row in (not_found.get(field) or []) if isinstance(row, Mapping)]
    episodes = [row for row in (not_found.get("episodes") or []) if isinstance(row, Mapping)]
    errors = [row for row in (payload.get("errors") or []) if isinstance(row, Mapping)]
    failed: dict[int, str] = {}
    for index, (_kind, entry, _item) in enumerate(entries):
        ids = entry["ids"]
        numbers = _edit_dates_numbers(entry)
        if any(_ids_overlap(ids, row.get("ids") or row) for row in titles):
            failed[index] = "simkl_edit_dates_not_found"
        if any(_ids_overlap(ids, row.get("ids")) and numbers & _edit_dates_numbers(row) for row in episodes):
            failed[index] = "simkl_edit_dates_not_watched"
        for row in errors:
            request = row.get("request")
            request = request if isinstance(request, Mapping) else {}
            if not _ids_overlap(ids, request.get("ids")):
                continue
            if _int_or_none(request.get("rewatch_id")) != _int_or_none(entry.get("rewatch_id")):
                continue
            asked = _edit_dates_numbers(request)
            if asked and not numbers & asked:
                continue
            error = row.get("error")
            error = error if isinstance(error, Mapping) else {}
            failed[index] = f"simkl_edit_dates_{error.get('code') or 'error'}"
    return failed


def _post_edit_dates(adapter: Any, body: Mapping[str, Any]) -> Any:
    headers = _headers(adapter)
    return _post_write(adapter.client.session, URL_EDIT_DATES, headers=headers, params=simkl_api_params_from_headers(headers),
                       json=body, timeout=adapter.cfg.timeout)


def edit_dates(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[list[str], list[dict[str, Any]]]:
    items_list = [item for item in items or [] if isinstance(item, Mapping)]
    if not items_list:
        return [], []
    if not _edit_dates_auth_ok(adapter):
        _warn("write_skipped", op="edit_dates", reason="auth_v1", count=len(items_list))
        return [], _unresolved_for_items(items_list, "simkl_edit_dates_requires_auth_v2")
    unresolved: list[dict[str, Any]] = []
    entries: list[tuple[str, dict[str, Any], Mapping[str, Any]]] = []
    for item in items_list:
        built = _edit_dates_entry(item)
        if isinstance(built, str):
            unresolved.extend(_unresolved_for_items([item], built))
        else:
            entries.append((built[0], built[1], item))
    if not entries:
        return [], unresolved
    sent = [item for _kind, _entry, item in entries]
    body: dict[str, list[dict[str, Any]]] = {}
    for kind, entry, _item in entries:
        body.setdefault(kind, []).append(entry)
    try:
        resp = _post_edit_dates(adapter, body)
    except Exception as exc:
        _warn("write_failed", op="edit_dates", error=str(exc))
        return [], unresolved + _unresolved_for_items(sent, _write_failure_hint(exc=exc, reason="edit_dates_failed"))
    if not 200 <= resp.status_code < 300:
        _warn("write_failed", op="edit_dates", status=resp.status_code, body=(resp.text or "")[:200])
        return [], unresolved + _unresolved_for_items(sent, _write_failure_hint(resp, reason="edit_dates_failed"))
    try:
        payload = resp.json()
    except Exception:
        payload = None
    if not isinstance(payload, Mapping):
        return [], unresolved + _unresolved_for_items(sent, "simkl_edit_dates_unreadable")
    failed = _edit_dates_failures(payload, entries)
    for index, hint in failed.items():
        unresolved.extend(_unresolved_for_items([entries[index][2]], hint))
    accepted = [item for index, item in enumerate(sent) if index not in failed]
    if not accepted:
        _info("write_done", op="edit_dates", applied=0, unresolved=len(unresolved))
        return [], unresolved
    dated = [item if item.get("_cw_rewatch_sync") is True or item.get("_cw_event_key") else {**item, "_cw_rewatch_sync": True}
             for item in accepted]
    verified = _verify_history_adds(adapter, dated, rewatches=_rewatches_enabled(adapter))
    confirmed = [_thaw_key(item) for item in accepted if _thaw_key(item) in verified]
    unresolved.extend(_unresolved_for_items([item for item in accepted if _thaw_key(item) not in verified],
                                            "simkl_write_response_unconfirmed:edit_dates"))
    _info("write_done", op="edit_dates", applied=len(confirmed), unresolved=len(unresolved))
    return confirmed, unresolved


def _add_with_redates(adapter: Any, items: list[Any]) -> tuple[int, list[dict[str, Any]]]:
    rest = [item for item in items if not _is_redate(item)]
    if rest:
        count, unresolved = add(adapter, rest)
    else:
        count, unresolved = 0, []
        setattr(adapter, "_simkl_history_add_confirmed_keys", [])
        setattr(adapter, "_simkl_history_add_skipped_keys", [])
        setattr(adapter, "_simkl_history_add_verification", None)
    confirmed, failed = edit_dates(adapter, [item for item in items if _is_redate(item)])
    known = [str(key) for key in getattr(adapter, "_simkl_history_add_confirmed_keys", None) or [] if key]
    setattr(adapter, "_simkl_history_add_confirmed_keys", list(dict.fromkeys([*known, *confirmed])))
    return int(count) + len(confirmed), list(unresolved) + failed


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items = list(items or [])
    if any(_is_redate(item) for item in items):
        return _add_with_redates(adapter, items)
    session = adapter.client.session
    headers = _headers(adapter)
    timeout = adapter.cfg.timeout
    rewatches = _rewatches_enabled(adapter)
    setattr(adapter, "_simkl_history_add_confirmed_keys", [])
    setattr(adapter, "_simkl_history_add_skipped_keys", [])
    setattr(adapter, "_simkl_history_add_verification", None)
    movies: list[dict[str, Any]] = []
    shows_whole: list[dict[str, Any]] = []
    shows_scoped: dict[str, dict[str, Any]] = {}
    anime_parts: dict[str, dict[str, Any]] = {}
    scoped_items: dict[str, list[Mapping[str, Any]]] = {}  # ids_key for original items (seasons)
    scoped_ep_index: dict[tuple[str, int, int], list[Mapping[str, Any]]] = {}  # (ids_key, season, ep) for original episode item
    scoped_ep_id_index: dict[tuple[str, str], list[Mapping[str, Any]]] = {}  # episode-level lookup ids for original episode item
    scoped_id_index: dict[tuple[str, str], str] = {}  # (field, str(value)) ids_key, for matching
    failed_thaw_keys: set[str] = set()  # thaw keys of items confirmed as not_found, excluded from cache injection
    unresolved: list[dict[str, Any]] = []
    thaw_keys: list[str] = []
    main_thaw_keys: list[str] = []
    main_items_list: list[Mapping[str, Any]] = []
    items_list, undated = _split_undated(adapter, _apply_anibridge_maps(adapter, list(items or [])))
    unresolved.extend(undated)
    mapping_enabled = _anibridge_config(adapter) is not None
    native_retry_candidates: list[Mapping[str, Any]] = []
    native_retry_confirmed_keys: set[str] = set()
    native_retry_response_ids: dict[str, dict[str, str]] = {}
    native_identity: dict[str, dict[str, Any]] = {}
    native_resolve_state = _load_anime_resolve_cache()
    native_episode_cache = _load_anime_episode_map_cache()
    native_alias_cache = _load_anime_episode_alias_cache()

    guid_eps = sum(
        1
        for it in items_list
        if str((it.get("ids") or {}).get("guid") or "").startswith("plex://show/")
    )
    guid_mov = sum(
        1
        for it in items_list
        if str((it.get("ids") or {}).get("guid") or "").startswith("plex://movie/")
    )
    _dbg("write_prepare", op="add", item_count=len(items_list), guid_eps=guid_eps, guid_movies=guid_mov)

    for item in items_list:
        if isinstance(item, dict):
            item["_adapter"] = adapter

    unresolved_eps_missing = 0

    for item in items_list:
        typ = str(item.get("type") or "").lower()
        bucket = str(item.get("simkl_bucket") or "").strip().lower()
        part = movie_part(item)
        if typ == "movie" and bucket == "anime" and part:
            part_ids = _ids_of(item)
            part_ids = {"simkl": part_ids["simkl"]} if part_ids.get("simkl") else part_ids
            watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
            if not part_ids or (not watched_at and not _undated_watched_state(item)):
                unresolved.append({"item": id_minimal(item), "hint": "missing_ids_or_watched_at"})
                continue
            ids_key = "part:" + json.dumps(part_ids, sort_keys=True)
            group = anime_parts.setdefault(ids_key, {"ids": part_ids, "seasons": [{"number": 1, "episodes": []}]})
            group["seasons"][0]["episodes"].append({"number": part, **({"watched_at": watched_at} if watched_at else {})})
            scoped_items.setdefault(ids_key, []).append(item)
            scoped_ep_index.setdefault((ids_key, 1, part), []).append(item)
            for _f, _v in part_ids.items():
                scoped_id_index.setdefault((_f, str(_v)), ids_key)
            key = _thaw_key(item)
            thaw_keys.append(key)
            main_thaw_keys.append(key)
            main_items_list.append(item)
            continue
        if typ == "movie" and bucket == "anime":
            entry = _show_add_entry(adapter, item)
            if entry:
                shows_whole.append(entry)
                key = _thaw_key(item)
                thaw_keys.append(key)
                main_thaw_keys.append(key)
                main_items_list.append(item)
                record_id = str(dict(entry.get("ids") or {}).get("simkl") or "").strip()
                if record_id:
                    native_identity[key] = {"simkl_record_id": record_id}
            else:
                unresolved.append({"item": id_minimal(item), "hint": "missing_ids_or_watched_at"})
            continue

        if typ == "movie":
            entry = _movie_add_entry(item)
            if entry:
                movies.append(entry)
                key = _thaw_key(item)
                thaw_keys.append(key)
                main_thaw_keys.append(key)
                main_items_list.append(item)
            else:
                unresolved.append({"item": id_minimal(item), "hint": "missing_ids_or_watched_at"})
            continue

        if typ == "season":
            unresolved.append(
                {"item": id_minimal(item), "hint": "unsupported_history_season_rollup"},
            )
            continue

        if typ == "episode":
            raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
            is_season_zero = _int_or_none(raw_season) == 0
            anime_like_ep = _is_anime_like(item, _show_ids_of_episode(item))
            native_ids = _native_anime_ids_for_mismatched_show(
                session,
                headers,
                timeout,
                item,
                native_resolve_state,
                mapping_enabled=mapping_enabled,
            )
            native_num = None
            if native_ids:
                native_num = _anime_retry_episode_number(
                    item,
                    native_ids,
                    session=session,
                    headers=headers,
                    timeout=timeout,
                    episode_cache=native_episode_cache,
                    alias_cache=native_alias_cache,
                    resolve_state=native_resolve_state,
                )
            if native_ids and native_num is not None:
                key = _thaw_key(item)
                native_retry_candidates.append(item)
                native_retry_confirmed_keys.add(key)
                native_retry_response_ids[key] = native_ids
                thaw_keys.append(key)
                continue
            if is_season_zero and (native_ids or anime_like_ep):
                unresolved_eps_missing += 1
                unresolved.append(
                    {"item": id_minimal(item), "hint": "simkl_anime_season_zero_unmapped"},
                )
                continue

            packed, reason = _episode_add_entry(adapter, item)
            if packed is None:
                unresolved_eps_missing += 1
                unresolved.append(
                    {"item": id_minimal(item), "hint": reason or "missing_show_ids_or_s/e_or_watched_at"},
                )
                continue

            show_entry, s_num, e_num, watched_at, episode_ids = packed
            ids_key = json.dumps(dict(show_entry.get("ids") or {}), sort_keys=True)
            group = _merge_show_group(shows_scoped, show_entry)
            season = _merge_show_season(group, s_num)
            ep_payload: dict[str, Any] = {"number": e_num, **({"watched_at": watched_at} if watched_at else {})}
            if episode_ids:
                ep_payload["ids"] = dict(episode_ids)
            season.setdefault("episodes", []).append(ep_payload)
            scoped_items.setdefault(ids_key, []).append(item)
            scoped_ep_index.setdefault((ids_key, s_num, e_num), []).append(item)
            for _f, _v in episode_ids.items():
                if _v is not None:
                    scoped_ep_id_index.setdefault((_f, str(_v)), []).append(item)
            for _f, _v in (show_entry.get("ids") or {}).items():
                if _v is not None:
                    scoped_id_index.setdefault((_f, str(_v)), ids_key)

            key = _thaw_key(item)
            thaw_keys.append(key)
            main_thaw_keys.append(key)
            main_items_list.append(item)
            continue

        entry = _show_add_entry(adapter, item)
        if entry:
            shows_whole.append(entry)
            key = _thaw_key(item)
            thaw_keys.append(key)
            main_thaw_keys.append(key)
            main_items_list.append(item)
        else:
            unresolved.append({"item": id_minimal(item), "hint": "missing_ids"})

    _dbg("write_prepare", op="add", movies=len(movies), shows_whole=len(shows_whole), shows_scoped=len(shows_scoped), unresolved_eps_missing=unresolved_eps_missing)
    _log_anime_resolve_summary(native_resolve_state)

    body: dict[str, Any] = {}
    if movies:
        body["movies"] = movies

    shows_payload: list[dict[str, Any]] = []
    if shows_whole:
        shows_payload.extend(shows_whole)
    if shows_scoped:
        shows_payload.extend(list(shows_scoped.values()))
    if shows_payload:
        body["shows"] = shows_payload
    if anime_parts:
        body["anime"] = list(anime_parts.values())

    status_context: dict[str, Any] = {}
    _apply_source_watch_status(adapter, body, scoped_items, status_context)

    native_accepted: set[str] = set()
    native_failed: set[str] = set()
    native_skipped: set[str] = set()
    native_unresolved: list[dict[str, Any]] = []
    if native_retry_candidates:
        native_accepted, native_failed, native_skipped, native_unresolved = _add_native_anime(
            session,
            headers,
            timeout,
            native_retry_candidates,
            confirmed_keys=native_retry_confirmed_keys,
            response_ids_by_key=native_retry_response_ids,
            native_identity=native_identity,
            rewatches=rewatches,
            resolve_state=native_resolve_state,
            adapter=adapter,
            status_context=status_context,
        )
        unresolved.extend(native_unresolved)
        failed_thaw_keys.update(native_failed)
        if body:
            time.sleep(1.05)

    if not body:
        confirmed_keys = list(dict.fromkeys(native_accepted))
        confirmed_key_set = set(confirmed_keys)
        failed_key_set = set(failed_thaw_keys)
        skipped_keys = [
            key for key in dict.fromkeys(thaw_keys)
            if key and key not in confirmed_key_set and key not in failed_key_set
        ]
        setattr(adapter, "_simkl_history_add_confirmed_keys", confirmed_keys)
        setattr(adapter, "_simkl_history_add_skipped_keys", skipped_keys)
        if confirmed_keys and not rewatches:
            _items_to_inject = [it for it in items_list if _thaw_key(it) in confirmed_key_set]
            _inject_adds_into_cache([_with_native_identity(it, native_identity.get(_thaw_key(it))) for it in _items_to_inject])
            _remember_source_aliases(_items_to_inject)
        _info("write_skipped", op="add", reason="empty_payload", unresolved=len(unresolved))
        return len(confirmed_keys), unresolved

    stamped = _stamp_added_at(body)
    if stamped:
        _dbg("write_prepare", op="add", added_at=stamped)

    try:
        resp = _post_write(
            session,
            URL_ADD,
            headers=headers,
            params=_params(headers, rewatches=rewatches),
            json=body,
            timeout=timeout,
        )
        if 200 <= resp.status_code < 300:
            _unfreeze(main_thaw_keys)
            payload: dict[str, Any] = {}
            eps_count = sum(
                len(season.get("episodes", []))
                for group in shows_scoped.values()
                for season in group.get("seasons", [])
            )
            seasons_count = sum(
                1
                for group in shows_scoped.values()
                for season in group.get("seasons", [])
                if season.get("watched_at")
            )

            payload, added_new, not_found, parse_error = _parse_add_payload(resp, op="add_response")
            if parse_error:
                _freeze_failed_adds(main_items_list, parse_error)
                unresolved.extend(_unresolved_for_items(main_items_list, parse_error))
                _info("write_done", op="add", ok=False, applied=0, unresolved=len(unresolved), reason=parse_error)
                return 0, unresolved
            if isinstance(payload, dict):
                _apply_response_classification(items_list, payload)

            unknown_failed = 0
            reported_total = (
                int(added_new.get("movies") or 0)
                + int(added_new.get("shows") or 0)
                + int(added_new.get("episodes") or 0)
            )
            has_not_found = bool(not_found["shows"] or not_found["movies"] or not_found["episodes"])
            if not_found["shows"] or not_found["movies"] or not_found["episodes"]:
                _dbg("resolve_miss", op="add", movies=len(not_found["movies"]), shows=len(not_found["shows"]), episodes=len(not_found["episodes"]))

            for obj in not_found["movies"]:
                ids = obj.get("ids") if isinstance(obj, Mapping) else None
                originals = [
                    item for item in main_items_list
                    if item.get("type") == "movie" and isinstance(ids, Mapping)
                    and any(str(_ids_of(item).get(k)) == str(v) for k, v in ids.items() if v not in (None, ""))
                ]
                if originals:
                    originals = _not_found_viewings(originals, obj)
                if originals:
                    failed_thaw_keys.update(_thaw_key(item) for item in originals)
                    unresolved.extend(_unresolved_for_items(originals, "simkl_not_found:movies"))
                    continue
                unknown_failed += 1
                if isinstance(obj, dict):
                    unresolved.append({"item": obj, "hint": "simkl_not_found:movies", "reason": "simkl_not_found:movies"})
                else:
                    unresolved.append({"item": {"raw": obj}, "hint": "simkl_not_found:movies", "reason": "simkl_not_found:movies"})

            for obj in not_found["shows"]:
                originals = None
                if isinstance(obj, dict):
                    for _f, _v in (obj.get("ids") or {}).items():
                        if _v is not None:
                            _ikey = scoped_id_index.get((_f, str(_v)))
                            if _ikey:
                                originals = scoped_items.get(_ikey)
                                break
                if originals:
                    for orig in originals:
                        failed_thaw_keys.add(_thaw_key(orig))
                        unresolved.append({"item": id_minimal(orig), "hint": "simkl_not_found:shows", "reason": "simkl_not_found:shows"})
                else:
                    unknown_failed += 1
                    if isinstance(obj, dict):
                        unresolved.append({"item": obj, "hint": "simkl_not_found:shows", "reason": "simkl_not_found:shows"})
                    else:
                        unresolved.append({"item": {"raw": obj}, "hint": "simkl_not_found:shows", "reason": "simkl_not_found:shows"})

            for obj in not_found["episodes"]:
                if not isinstance(obj, dict):
                    unresolved.append({"item": {"raw": obj}, "hint": "simkl_not_found:episodes", "reason": "simkl_not_found:episodes"})
                    unknown_failed += 1
                    continue
                _matched_ids_key = _match_show_group_key(obj, scoped_id_index)
                if _matched_ids_key:
                    for _s in (obj.get("seasons") or []):
                        if not isinstance(_s, Mapping):
                            continue
                        _snum = _int_or_none(_s.get("number") if _s.get("number") is not None else _s.get("season"))
                        for _e in (_s.get("episodes") or []):
                            if not isinstance(_e, Mapping):
                                continue
                            _enum = _int_or_none(_e.get("number") if _e.get("number") is not None else _e.get("episode"))
                            if _snum is None or _enum is None:
                                unknown_failed += 1
                                unresolved.append({"item": obj, "hint": "simkl_not_found:episodes", "reason": "simkl_not_found:episodes"})
                                continue
                            originals = scoped_ep_index.get((_matched_ids_key, _snum, _enum), [])
                            if not originals:
                                for _f, _v in (_e.get("ids") or {}).items():
                                    if _v is None:
                                        continue
                                    originals = scoped_ep_id_index.get((_f, str(_v)), [])
                                    if originals:
                                        break
                            originals = _not_found_viewings(originals, _e)
                            if originals:
                                failed_thaw_keys.update(_thaw_key(orig) for orig in originals)
                                unresolved.extend(_unresolved_for_items(originals, "simkl_not_found:episodes"))
                            else:
                                unknown_failed += 1
                                unresolved.append({"item": obj, "hint": "simkl_not_found:episodes", "reason": "simkl_not_found:episodes"})
                else:
                    _ep_count = sum(len(_s.get("episodes") or []) for _s in (obj.get("seasons") or []) if isinstance(_s, Mapping))
                    unknown_failed += _ep_count if _ep_count > 0 else 1
                    unresolved.append({"item": obj, "hint": "simkl_not_found:episodes", "reason": "simkl_not_found:episodes"})

            not_found_count = len(failed_thaw_keys) + unknown_failed
            verified_skipped: set[str] = set()
            pending_keys: set[str] = set()
            candidates = [item for item in main_items_list if _thaw_key(item) not in failed_thaw_keys]
            if _pair_scope() and reported_total == 0 and not rewatches and not any(item.get("_cw_rewatch_sync") is True for item in candidates):
                completed = _completed_movie_keys(candidates, payload)
                candidates = [item for item in candidates if _thaw_key(item) not in completed]
            if candidates and (rewatches or any(item.get("_cw_rewatch_sync") is True for item in candidates)
                               or (reported_total == 0 and not has_not_found)):
                config = getattr(adapter, "config", None)
                if replaying() or isinstance(config, Mapping) and config.get("_cw_defer_add_verification"):
                    pending_keys = {_thaw_key(item) for item in candidates}
                    setattr(adapter, "_simkl_history_add_verification", {
                        "items": [id_minimal(item) for item in candidates],
                        "rewatches": rewatches, "zero_additions": reported_total == 0,
                        "receipts": _rewatch_receipts(candidates, payload) if replaying() and unknown_failed == 0 else {},
                    })
                else:
                    verified = _verify_history_adds(adapter, candidates, rewatches=rewatches)
                    unconfirmed = [item for item in candidates if _thaw_key(item) not in verified]
                    hint = "simkl_write_response_unconfirmed:add"
                    _freeze_failed_adds(unconfirmed, hint)
                    unresolved.extend(_unresolved_for_items(unconfirmed, hint))
                    failed_thaw_keys.update(_thaw_key(item) for item in unconfirmed)
                    if reported_total == 0:
                        verified_skipped = verified
                    _unfreeze(verified)

            native_candidate_keys = {_thaw_key(item) for item in native_retry_candidates}
            thaw_key_set = set(thaw_keys)
            main_confirmed_keys: list[str] = []
            for item in items_list:
                key = _thaw_key(item)
                if not key or key in failed_thaw_keys or key in native_candidate_keys or key in verified_skipped or key in pending_keys:
                    continue
                if key not in thaw_key_set:
                    continue
                main_confirmed_keys.append(key)
            confirmed_keys = list(dict.fromkeys(main_confirmed_keys + list(native_accepted)))
            confirmed_key_set = set(confirmed_keys)
            failed_key_set = set(failed_thaw_keys)
            skipped_keys = [
                key for key in dict.fromkeys(thaw_keys)
                if key and key not in confirmed_key_set and key not in failed_key_set and key not in pending_keys
            ]
            ok = len(confirmed_keys)
            setattr(adapter, "_simkl_history_add_confirmed_keys", confirmed_keys)
            setattr(adapter, "_simkl_history_add_skipped_keys", skipped_keys)
            if ok > 0 and not rewatches:
                _items_to_inject = [it for it in items_list if _thaw_key(it) in confirmed_key_set]
                _inject_adds_into_cache([_with_native_identity(it, native_identity.get(_thaw_key(it))) for it in _items_to_inject])
                _remember_source_aliases(_items_to_inject)
            _info(
                "write_pending" if pending_keys else "write_done",
                op="add",
                ok=len(unresolved) == 0 and ok + len(skipped_keys) == len(thaw_keys),
                applied=ok,
                skipped=len(skipped_keys),
                pending=len(pending_keys),
                unresolved=len(unresolved),
                movies=len(movies),
                shows_payload=len(shows_payload),
                seasons=seasons_count,
                episodes=eps_count,
                not_found=not_found_count,
                anime_mapped=len(native_accepted | native_failed | native_skipped),
                reported_movies=int(added_new.get("movies") or 0),
                reported_shows=int(added_new.get("shows") or 0),
                reported_episodes=int(added_new.get("episodes") or 0),
            )
            return ok, unresolved

        failure_hint = _write_failure_hint(resp, reason="write_failed")
        _warn("write_failed", op="add", status=resp.status_code, body=(resp.text or '')[:200])
    except Exception as exc:
        failure_hint = _write_failure_hint(exc=exc, reason="write_failed")
        _warn("write_failed", op="add", error=str(exc))

    _freeze_failed_adds(main_items_list, failure_hint)
    unresolved.extend(_unresolved_for_items(main_items_list, failure_hint))
    _info("write_done", op="add", ok=False, applied=0, unresolved=len(unresolved))
    return 0, unresolved

def _native_anime_remove_body(
    items_list: list[Mapping[str, Any]],
    *,
    session: Any,
    headers: Mapping[str, str],
    timeout: float,
    state: _AnimeResolveState,
    rewatches: bool = False,
    mapping_enabled: bool = False,
) -> tuple[dict[str, Any], list[str], set[int], set[int], set[int]]:
    episode_cache = _load_anime_episode_map_cache()
    alias_cache = _load_anime_episode_alias_cache()
    groups: dict[str, tuple[dict[str, str], list[Mapping[str, Any]]]] = {}
    native_groups: dict[str, list[tuple[Mapping[str, Any], int]]] = {}
    movie_records: dict[str, Mapping[str, Any]] = {}
    part_records: dict[str, list[tuple[Mapping[str, Any], int]]] = {}
    detected_ids: set[int] = set()
    unmapped_ids: set[int] = set()
    for item in items_list:
        typ = str(item.get("type") or "").lower()
        bucket = str(item.get("simkl_bucket") or "").strip().lower()
        if typ == "movie":
            if bucket != "anime":
                continue
            detected_ids.add(id(item))
            record_id = str(_ids_of(item).get("simkl") or "").strip()
            part = movie_part(item)
            if record_id and part:
                part_records.setdefault(record_id, []).append((item, part))
            elif record_id:
                movie_records.setdefault(record_id, item)
            else:
                unmapped_ids.add(id(item))
            continue
        if typ != "episode":
            continue
        record_id = str(_show_ids_of_episode(item).get("simkl") or "").strip()
        native_number = _int_or_none(item.get("_simkl_episode_number"))
        if record_id and native_number is not None and native_number > 0:
            detected_ids.add(id(item))
            native_groups.setdefault(record_id, []).append((item, native_number))
            continue
        native_ids = _native_anime_ids_for_mismatched_show(
            session, headers, timeout, item, state, mapping_enabled=mapping_enabled,
        )
        ids = {k: str(v) for k, v in native_ids.items() if k in {"simkl", "tvdb"} and v}
        if not ids.get("simkl"):
            if bucket == "anime":
                detected_ids.add(id(item))
                unmapped_ids.add(id(item))
            continue
        detected_ids.add(id(item))
        gkey = json.dumps(ids, sort_keys=True)
        _ids, grouped = groups.setdefault(gkey, (dict(ids), []))
        grouped.append(item)

    anime_out: list[dict[str, Any]] = []
    thaw: list[str] = []
    mapped_ids: set[int] = set()
    for record_id, item in movie_records.items():
        row: dict[str, Any] = {"ids": {"simkl": record_id}}
        if rewatches:
            watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
            if watched_at:
                row["watched_at"] = watched_at
            _add_rewatch_payload_fields(row, item)
        anime_out.append(row)
        thaw.append(_thaw_key(item))
        mapped_ids.add(id(item))
    for record_id, parts in part_records.items():
        part_episodes: list[dict[str, Any]] = []
        for item, part in parts:
            part_row: dict[str, Any] = {"number": part}
            if rewatches:
                watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
                if watched_at:
                    part_row["watched_at"] = watched_at
                _add_rewatch_payload_fields(part_row, item)
            part_episodes.append(part_row)
            thaw.append(_thaw_key(item))
            mapped_ids.add(id(item))
        anime_out.append({"ids": {"simkl": record_id}, "seasons": [{"number": 1, "episodes": part_episodes}]})
    for record_id, pairs in native_groups.items():
        episodes: list[dict[str, Any]] = []
        for item, number in pairs:
            episode_row: dict[str, Any] = {"number": number}
            if rewatches:
                watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
                if watched_at:
                    episode_row["watched_at"] = watched_at
                _add_rewatch_payload_fields(episode_row, item)
            episodes.append(episode_row)
            thaw.append(_thaw_key(item))
            mapped_ids.add(id(item))
        anime_out.append({"ids": {"simkl": record_id}, "episodes": episodes})
    _dbg("anime_remove_native", records=len(native_groups), movies=len(movie_records), resolved_records=len(groups))

    for _gkey, (ids, grouped) in groups.items():
        episodes = []
        for item in grouped:
            number = _anime_retry_episode_number(
                item,
                ids,
                session=session,
                headers=headers,
                timeout=timeout,
                episode_cache=episode_cache,
                alias_cache=alias_cache,
                resolve_state=state,
            )
            if number is None:
                unmapped_ids.add(id(item))
                continue
            episode_row: dict[str, Any] = {"number": number}
            if rewatches:
                watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
                if watched_at:
                    episode_row["watched_at"] = watched_at
                _add_rewatch_payload_fields(episode_row, item)
            episodes.append(episode_row)
            thaw.append(_thaw_key(item))
            mapped_ids.add(id(item))
        if episodes:
            anime_out.append({"ids": dict(ids), "episodes": episodes})

    body = {"anime": anime_out} if anime_out else {}
    return body, thaw, mapped_ids, detected_ids, unmapped_ids


def _live_history_base_keys(adapter: Any) -> set[str] | None:
    try:
        session = adapter.client.session
        timeout = adapter.cfg.timeout
        rewatches = _rewatches_enabled(adapter)
        rows_by_kind = _fetch_all_items(
            session,
            _headers(adapter, force_refresh=True),
            since_iso=None,
            timeout=timeout,
            rewatches=rewatches,
        )
        fetched, *_ = _parse_rows(
            list(rows_by_kind.get("movies") or []),
            list(rows_by_kind.get("shows") or []),
            list(rows_by_kind.get("anime") or []),
            session=session,
            headers=_headers(adapter),
            timeout=timeout,
            limit=None,
        )
        if not rewatches:
            _dedupe_history_movies(fetched)
            _cache_save(fetched)
            return {str(k).split("@", 1)[0] for k in fetched}
        return {str(k) for k in fetched}
    except Exception as exc:
        _warn("remove_verify_failed", error=str(exc), error_type=exc.__class__.__name__)
        return None


def _verify_removals(adapter: Any, accepted: list[Mapping[str, Any]]) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]], bool]:
    live = _live_history_base_keys(adapter)
    if live is None:
        return [], list(accepted), False
    remaining = [it for it in accepted if _thaw_key(it) in live]
    if remaining:
        try:
            time.sleep(1.05)
        except Exception:
            pass
        live_retry = _live_history_base_keys(adapter)
        if live_retry is not None:
            live = live_retry
            remaining = [it for it in accepted if _thaw_key(it) in live]
    confirmed = [it for it in accepted if _thaw_key(it) not in live]
    return confirmed, remaining, True


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    session = adapter.client.session
    headers = _headers(adapter)
    timeout = adapter.cfg.timeout
    rewatches = _rewatches_enabled(adapter)
    unresolved: list[dict[str, Any]] = []
    items_list: list[Mapping[str, Any]] = _apply_anibridge_maps(adapter, list(items or []))
    setattr(adapter, "_simkl_history_remove_confirmed_keys", [])
    setattr(adapter, "_simkl_history_remove_skipped_keys", [])
    if not items_list:
        _info("write_skipped", op="remove", reason="empty_payload", unresolved=len(unresolved))
        return 0, unresolved
    chunk_size = 500
    native_resolve_state = _load_anime_resolve_cache()
    accepted: list[Mapping[str, Any]] = []
    for part in _chunk_items(items_list, chunk_size):
        part = list(part)
        native_body, native_thaw, native_mapped_ids, native_detected_ids, native_unmapped_ids = _native_anime_remove_body(
            part,
            session=session,
            headers=headers,
            timeout=timeout,
            state=native_resolve_state,
            rewatches=rewatches,
            mapping_enabled=_anibridge_config(adapter) is not None,
        )
        anime_unmapped_s00: set[int] = set()
        for item in part:
            if id(item) in native_mapped_ids:
                continue
            typ = str(item.get("type") or "").lower()
            if typ not in ("episode", "movie"):
                continue
            raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
            if typ == "episode" and _int_or_none(raw_season) == 0 and (
                id(item) in native_detected_ids or _is_anime_like(item, _show_ids_of_episode(item))
            ):
                anime_unmapped_s00.add(id(item))
                unresolved.append({"item": id_minimal(item), "hint": "simkl_anime_season_zero_unmapped", "reason": "simkl_anime_season_zero_unmapped"})
                continue
            if id(item) in native_unmapped_ids:
                unresolved.append({"item": id_minimal(item), "hint": "simkl_anime_remove_unmapped", "reason": "simkl_anime_remove_unmapped"})
        if native_body:
            try:
                resp = _post_write(
                    session,
                    URL_REMOVE,
                    headers=headers,
                    params=_params(headers, rewatches=rewatches),
                    json=native_body,
                    timeout=timeout,
                )
                if 200 <= resp.status_code < 300:
                    accepted.extend(it for it in part if id(it) in native_mapped_ids)
                else:
                    _warn("write_failed", op="remove", target="anime", status=resp.status_code, body=(resp.text or '')[:200])
                    for item in part:
                        if id(item) in native_mapped_ids:
                            unresolved.append({"item": id_minimal(item), "hint": _write_failure_hint(resp, reason="anime_remove_failed")})
            except Exception as exc:
                _warn("write_failed", op="remove", target="anime", error=str(exc))
                for item in part:
                    if id(item) in native_mapped_ids:
                        unresolved.append({"item": id_minimal(item), "hint": _write_failure_hint(exc=exc, reason="anime_remove_failed")})
        rest = [
            it for it in part
            if id(it) not in native_mapped_ids
            and id(it) not in anime_unmapped_s00
            and id(it) not in native_unmapped_ids
        ]
        movies: list[dict[str, Any]] = []
        shows_whole: list[dict[str, Any]] = []
        shows_scoped: dict[str, dict[str, Any]] = {}
        thaw_keys: list[str] = []
        submitted: list[Mapping[str, Any]] = []
        for item in rest:
            typ = str(item.get("type") or "").lower()
            bucket = str(item.get("simkl_bucket") or "").strip().lower()
            if bucket == "anime":
                unresolved.append({"item": id_minimal(item), "hint": "simkl_anime_remove_unmapped", "reason": "simkl_anime_remove_unmapped"})
                continue
            if typ == "movie":
                ids = _ids_of(item)
                if not ids:
                    unresolved.append({"item": id_minimal(item), "hint": "missing_ids"})
                    continue
                movie_row: dict[str, Any] = {"ids": ids}
                if rewatches:
                    watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
                    if watched_at:
                        movie_row["watched_at"] = watched_at
                    _add_rewatch_payload_fields(movie_row, item)
                movies.append(movie_row)
                thaw_keys.append(_thaw_key(item))
                submitted.append(item)
                continue
            if typ == "season":
                show_ids = _raw_show_ids(item)
                show_entry = _show_scope_entry(adapter, item, show_ids) if show_ids else None
                s_num = _int_or_none(item.get("season") if item.get("season") is not None else item.get("season_number"))
                if not show_entry or s_num is None or s_num < 0:
                    unresolved.append({"item": id_minimal(item), "hint": "missing_show_ids_or_season"})
                    continue
                group = _merge_show_group(shows_scoped, show_entry)
                _merge_show_season(group, s_num)
                thaw_keys.append(_thaw_key(item))
                submitted.append(item)
                continue
            if typ == "episode":
                show_ids = _show_ids_of_episode(item)
                raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
                raw_episode = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
                s_num = _safe_int(raw_season)
                e_num = _safe_int(raw_episode)
                episode_ids = _episode_lookup_ids(item)
                if not s_num:
                    if _int_or_none(raw_season) == 0:
                        s_num = 0
                    else:
                        unresolved.append({"item": id_minimal(item), "hint": "missing_show_ids_or_s/e"})
                        continue
                if not show_ids or e_num <= 0:
                    unresolved.append({"item": id_minimal(item), "hint": "missing_show_ids_or_s/e"})
                    continue
                show_entry = _show_scope_entry(adapter, item, show_ids)
                if not show_entry:
                    unresolved.append({"item": id_minimal(item), "hint": "missing_show_ids_or_s/e"})
                    continue
                group = _merge_show_group(shows_scoped, show_entry)
                season = _merge_show_season(group, s_num)
                episode_payload: dict[str, Any] = {"number": e_num}
                if rewatches:
                    watched_at = str(item.get("watched_at") or item.get("watchedAt") or "").strip()
                    if watched_at:
                        episode_payload["watched_at"] = watched_at
                    _add_rewatch_payload_fields(episode_payload, item)
                if episode_ids:
                    episode_payload["ids"] = dict(episode_ids)
                season.setdefault("episodes", []).append(episode_payload)
                thaw_keys.append(_thaw_key(item))
                submitted.append(item)
                continue
            ids = _ids_of(item)
            if ids:
                shows_whole.append({"ids": ids})
                thaw_keys.append(_thaw_key(item))
                submitted.append(item)
            else:
                unresolved.append({"item": id_minimal(item), "hint": "missing_ids"})

        body: dict[str, Any] = {}
        if movies:
            body["movies"] = movies
        shows_payload: list[dict[str, Any]] = []
        if shows_whole:
            shows_payload.extend(shows_whole)
        if shows_scoped:
            shows_payload.extend(list(shows_scoped.values()))
        if shows_payload:
            body["shows"] = shows_payload
        if not body or not submitted:
            continue
        try:
            resp = _post_write(
                session,
                URL_REMOVE,
                headers=headers,
                params=_params(headers, rewatches=rewatches),
                json=body,
                timeout=timeout,
            )
            if 200 <= resp.status_code < 300:
                accepted.extend(submitted)
                continue
            _warn("write_failed", op="remove", status=resp.status_code, body=(resp.text or '')[:200])
        except Exception as exc:
            _warn("write_failed", op="remove", error=str(exc))
        for item in submitted:
            ids = _scope_ids_for_freeze(item)
            if ids:
                _freeze(
                    item,
                    action="remove",
                    reasons=["write_failed"],
                    ids_sent=ids,
                    watched_at=None,
                )

    confirmed: list[Mapping[str, Any]] = []
    if accepted:
        confirmed, remaining, verified = (accepted, [], False) if replaying() else _verify_removals(adapter, accepted)
        hint = "simkl_remove_not_confirmed" if verified else "simkl_remove_verification_failed"
        for item in remaining:
            unresolved.append({"item": id_minimal(item), "hint": hint, "reason": hint})
        _info("remove_verify", attempted=len(accepted), confirmed=len(confirmed), remaining=len(remaining))
        if confirmed:
            _unfreeze([_thaw_key(it) for it in confirmed])
            _forget_source_aliases(confirmed)

    confirmed_keys = [k for k in dict.fromkeys(_thaw_key(it) for it in confirmed) if k]
    confirmed_key_set = set(confirmed_keys)
    setattr(adapter, "_simkl_history_remove_confirmed_keys", confirmed_keys)
    setattr(
        adapter,
        "_simkl_history_remove_skipped_keys",
        [k for k in dict.fromkeys(_thaw_key(it) for it in items_list) if k and k not in confirmed_key_set],
    )
    ok = len(confirmed_keys)
    _info("write_done", op="remove", ok=len(unresolved) == 0 and ok > 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved
