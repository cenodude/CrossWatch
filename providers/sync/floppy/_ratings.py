# providers/sync/floppy/_ratings.py
# CrossWatch - Floppy ratings sync
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cw_platform import capture_mode
from cw_platform.id_map import minimal as id_minimal
from providers.auth._auth_FLOPPY import FloppyAuthError, FloppyRequestError
from providers.sync._mod_common import build_op_result, unresolved_keys

from ._common import ANIME_BUCKET, _row_episode_number, _state_dir, _write_file, api_get, api_patch, bucket_body, bucket_params, canonical_item_key, confirmed_destination, failure_reason, floppy_type_for_item, int_or_none, item_from_row, media_parts_from_item_id, paged, rating_number, show_bucket, show_path, tmdb_enriched_item, tmdb_id_for_item, unresolved, write_bucket
from ._history import _write_target

_SHADOW_TTL = 180.0
_WRITE_SHADOW: dict[tuple[str, str], dict[str, Any]] = {}
_UNWATCHED_SCHEMA = 1


class _Untracked(Exception):
    pass


def _scope(adapter: Any) -> str:
    pair = os.getenv("CW_PAIR_KEY") or os.getenv("CW_PAIR_SCOPE") or os.getenv("CW_SYNC_PAIR") or os.getenv("CW_PAIR")
    if not pair:
        return ""
    instance = str(getattr(adapter, "instance_id", "default") or "default").strip() or "default"
    return f"{instance}:{pair}"


def _merge_shadow(adapter: Any, out: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    scope = _scope(adapter)
    if not scope:
        return out
    now = time.time()
    for shadow_key, row in list(_WRITE_SHADOW.items()):
        row_scope, key = shadow_key
        if row_scope != scope:
            continue
        if now - float(row.get("_ts") or 0) > _SHADOW_TTL:
            _WRITE_SHADOW.pop(shadow_key, None)
            continue
        if key in out:
            _WRITE_SHADOW.pop(shadow_key, None)
            continue
        item = row.get("item")
        if isinstance(item, Mapping):
            out[key] = dict(item)
    return out


def _remember(adapter: Any, key: str, item: Mapping[str, Any] | None) -> None:
    scope = _scope(adapter)
    if not scope:
        return
    shadow_key = (scope, key)
    if item is None:
        _WRITE_SHADOW.pop(shadow_key, None)
        return
    _WRITE_SHADOW[shadow_key] = {"_ts": time.time(), "item": dict(item)}


def _rated_at(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _season_from_row(row: Mapping[str, Any]) -> dict[str, Any] | None:
    parts = [p for p in str(row.get("item_id") or "").strip("/").split("/") if p]
    if len(parts) != 4 or parts[0] != "tv" or parts[1] != "tmdb":
        return None
    season = int_or_none(parts[3])
    if season is None or season < 0:
        return None
    return {"type": "season", "show_ids": {"tmdb": parts[2]}, "season": season}


def _rated_item(row: Mapping[str, Any], media_type: str) -> dict[str, Any] | None:
    if media_type == "season":
        return _season_from_row(row)
    if media_type == "episode":
        _typ, _source, _media_id, season, episode = media_parts_from_item_id(row.get("item_id"))
        return item_from_row(row, force_type="episode") if season is not None and episode is not None else None
    if media_type == ANIME_BUCKET:
        item = item_from_row(row, force_type="tv")
        return item if item and item.get("type") == "show" else None
    return item_from_row(row, force_type=media_type)


def _patch_score(adapter: Any, path: str, rating: float | None, params: Mapping[str, str] | None = None) -> bool:
    try:
        api_patch(adapter, path, json={"score": rating}, params=params)
    except FloppyAuthError as exc:
        if getattr(exc, "status_code", None) != 404:
            raise
        return False
    return True


def _episode_tracked(adapter: Any, tmdb_id: str, season: int, episode: int, bucket: str = "") -> bool:
    try:
        data = api_get(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/{episode}", params=bucket_params(bucket))
    except FloppyRequestError as exc:
        if exc.status_code != 404:
            raise
        return True
    return not (isinstance(data, Mapping) and data.get("tracked") is False)


def _show_titles(rows: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    shows = [item_from_row(row, force_type="tv") for row in rows]
    return {str(show["ids"]["tmdb"]): str(show["title"]) for show in shows if show and show.get("title")}


def _unwatched_file(adapter: Any) -> Path:
    instance = str(getattr(adapter, "instance_id", "default") or "default").strip() or "default"
    return _state_dir() / f"floppy.unwatched_ratings.{re.sub(r'[^A-Za-z0-9_-]', '_', instance)}.json"


def _unwatched_seasons(adapter: Any) -> set[tuple[str, int]]:
    try:
        data = json.loads(_unwatched_file(adapter).read_text("utf-8"))
        if data["schema"] != _UNWATCHED_SCHEMA:
            raise ValueError("schema")
        return {(str(tmdb_id), int(season)) for tmdb_id, season in data["seasons"]}
    except FileNotFoundError:
        return set()
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise RuntimeError("floppy_unwatched_ratings_unreadable") from exc


def _save_unwatched(adapter: Any, seasons: set[tuple[str, int]]) -> bool:
    return _write_file(_unwatched_file(adapter), {"schema": _UNWATCHED_SCHEMA, "seasons": sorted(seasons)})


def _season_rows(adapter: Any, tmdb_id: str, season: int, bucket: str) -> dict[int, Mapping[str, Any]]:
    rows = paged(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/episodes", params=bucket_params(bucket))
    return {number: row for row in rows if (number := _row_episode_number(row)) is not None}


def _add_unwatched(adapter: Any, out: dict[str, dict[str, Any]], titles: Mapping[str, str]) -> None:
    seasons = _unwatched_seasons(adapter)
    kept: set[tuple[str, int]] = set()
    for tmdb_id, season in sorted(seasons):
        try:
            rows = _season_rows(adapter, tmdb_id, season, ANIME_BUCKET if show_bucket(adapter, tmdb_id) == ANIME_BUCKET else "")
        except FloppyAuthError as exc:
            if exc.status_code != 404:
                raise
            continue
        for episode, row in rows.items():
            rating = rating_number(row.get("score"))
            item = id_minimal({"type": "episode", "show_ids": {"tmdb": tmdb_id}, "season": season, "episode": episode})
            key = canonical_item_key(item)
            if rating is None or rating <= 0 or key in out:
                continue
            kept.add((tmdb_id, season))
            if titles.get(tmdb_id):
                item["title"] = titles[tmdb_id]
            item["rating"] = rating
            out[key] = item
    if kept != seasons and not capture_mode.active("FLOPPY"):
        _save_unwatched(adapter, _unwatched_seasons(adapter) - (seasons - kept))


def _rate_unwatched(adapter: Any, tmdb_id: str, season: int, episode: int, rating: float, bucket: str, rows: Mapping[int, Mapping[str, Any]]) -> bool:
    if (rows.get(episode) or {}).get("can_rate") is not True:
        return False
    seasons = _unwatched_seasons(adapter)
    if (tmdb_id, season) not in seasons and not _save_unwatched(adapter, seasons | {(tmdb_id, season)}):
        raise RuntimeError("floppy_unwatched_ratings_not_saved")
    api_patch(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/episodes/{episode}/score", json={"score": rating, **bucket_body(bucket)}, params=bucket_params(bucket))
    return True


def build_index(adapter: Any, **_kwargs: Any) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    titles: dict[str, str] = {}
    for media_type, params in (("movie", None), ("tv", None), (ANIME_BUCKET, None), ("season", {"rating": "rated"}), ("episode", {"rating": "rated"})):
        try:
            rows = paged(adapter, f"media/{media_type}", params=params)
        except FloppyAuthError as exc:
            status = getattr(exc, "status_code", None)
            if media_type in {"movie", "tv"} or status not in ({400, 403, 404} if media_type == ANIME_BUCKET else {400, 404}):
                raise
            rows = []
        if media_type in {"tv", ANIME_BUCKET}:
            titles.update(_show_titles(rows))
        for row in rows:
            rating = rating_number(row.get("score"))
            if rating is None or rating <= 0:
                continue
            item = _rated_item(row, media_type)
            if not item:
                continue
            item["rating"] = rating
            rated_at = _rated_at(row.get("scored_at"))
            if rated_at:
                item["rated_at"] = rated_at
            item["_floppy_consumption_id"] = row.get("consumption_id")
            out[canonical_item_key(item)] = item
    _add_unwatched(adapter, out, titles)
    return _merge_shadow(adapter, out)


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, clear=False, dry_run=dry_run)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, clear=True, dry_run=dry_run)


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], *, clear: bool, dry_run: bool = False) -> dict[str, Any]:
    confirmed: list[str] = []
    confirmed_destinations: dict[str, dict[str, Any]] = {}
    skipped: list[str] = []
    unresolved_rows: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    season_rows: dict[tuple[str, int, str], dict[int, Mapping[str, Any]]] = {}
    unwatched: dict[tuple[str, int, str], list[tuple[str, int, float, dict[str, Any]]]] = {}

    def applied(key: str, item: Mapping[str, Any], rating: float | None) -> None:
        confirmed.append(key)
        confirmed_destinations[key] = confirmed_destination(item)
        if clear:
            _remember(adapter, key, None)
        else:
            cached = id_minimal(item)
            cached["rating"] = rating
            if item.get("rated_at"):
                cached["rated_at"] = item.get("rated_at")
            _remember(adapter, key, cached)
        results.append({"status": "applied", "item": id_minimal(item), "canonical_key": key})

    for raw in [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]:
        key = canonical_item_key(raw)
        raw_type = str(raw.get("type") or "").strip().lower()
        typ = "season" if raw_type == "season" else floppy_type_for_item(raw)
        nested = typ in {"season", "episode"}
        item = tmdb_enriched_item(adapter, raw, episode_show=nested)
        tmdb_id = tmdb_id_for_item(item, episode_show=nested)
        rating = None if clear else rating_number(item.get("rating"))
        season = int_or_none(item.get("season")) if nested else None
        episode = int_or_none(item.get("episode")) if typ == "episode" else None
        if typ not in {"movie", "tv", "season", "episode"}:
            skipped.append(key)
            results.append({"status": "skipped", "reason": "floppy_rating_type_unsupported", "item": id_minimal(item), "canonical_key": key})
            continue
        if not tmdb_id:
            entry = unresolved(item, "floppy_tmdb_id_missing")
            unresolved_rows.append(entry)
            results.append(entry)
            continue
        if nested and (season is None or season < 0 or (typ == "episode" and (episode is None or episode <= 0))):
            entry = unresolved(item, "floppy_episode_id_missing")
            unresolved_rows.append(entry)
            results.append(entry)
            continue
        if rating is None and not clear:
            entry = unresolved(item, "floppy_rating_missing")
            unresolved_rows.append(entry)
            results.append(entry)
            continue
        if rating is not None and rating <= 0 and not clear:
            skipped.append(key)
            results.append({"status": "skipped", "reason": "floppy_rating_zero_is_clear", "item": id_minimal(item), "canonical_key": key})
            continue
        if dry_run:
            confirmed.append(key)
            confirmed_destinations[key] = confirmed_destination(item)
            results.append({"status": "dry_run", "item": id_minimal(item), "canonical_key": key})
            continue
        try:
            if typ == "episode" and season is not None and episode is not None:
                target_id, target_season, target_episode = _write_target(adapter, str(tmdb_id), item, season, episode)
                bucket = write_bucket(adapter, target_id, item)
                if rating is not None and not _episode_tracked(adapter, target_id, target_season, target_episode, bucket):
                    place = (target_id, target_season, bucket)
                    written = False
                    if (target_id, target_season, target_episode) == (str(tmdb_id), season, episode):
                        if place not in season_rows:
                            season_rows[place] = _season_rows(adapter, *place)
                        written = _rate_unwatched(adapter, target_id, target_season, target_episode, rating, bucket, season_rows[place])
                    if written:
                        unwatched.setdefault(place, []).append((key, target_episode, rating, item))
                        continue
                    entry = unresolved(item, "floppy_rating_episode_unwatched")
                    unresolved_rows.append(entry)
                    results.append(entry)
                    continue
                api_patch(adapter, f"media/tv/tmdb/{target_id}/{target_season}/episodes/{target_episode}/score", json={"score": rating, **bucket_body(bucket)}, params=bucket_params(bucket))
            elif typ == "season" and season is not None:
                stored = _patch_score(adapter, f"media/tv/tmdb/{tmdb_id}/{season}", rating, bucket_params(write_bucket(adapter, tmdb_id, item)))
                if not stored and not clear:
                    raise _Untracked()
            elif typ == "tv":
                bucket = write_bucket(adapter, tmdb_id, item)
                if clear:
                    api_patch(adapter, show_path(tmdb_id, bucket), json={"score": None})
                elif not _patch_score(adapter, show_path(tmdb_id, bucket), rating):
                    raise _Untracked()
            elif clear:
                api_patch(adapter, f"media/{typ}/tmdb/{tmdb_id}", json={"score": None})
            elif not _patch_score(adapter, f"media/{typ}/tmdb/{tmdb_id}", rating):
                raise _Untracked()
        except _Untracked:
            entry = unresolved(item, "floppy_rating_unwatched")
            unresolved_rows.append(entry)
            results.append(entry)
            continue
        except Exception as exc:
            entry = unresolved(item, failure_reason(exc))
            unresolved_rows.append(entry)
            results.append(entry)
            continue
        applied(key, item, rating)
    for place, writes in unwatched.items():
        reason = "floppy_rating_episode_unwatched"
        try:
            stored = _season_rows(adapter, *place)
        except Exception as exc:
            stored, reason = {}, failure_reason(exc)
        for key, number, wanted, item in writes:
            score = rating_number((stored.get(number) or {}).get("score"))
            if score is not None and abs(score - wanted) < 0.06:
                applied(key, item, wanted)
                continue
            entry = unresolved(item, reason)
            unresolved_rows.append(entry)
            results.append(entry)
    return build_op_result(ok=not unresolved_rows, count=len(confirmed), confirmed_keys=confirmed, confirmed_destinations=confirmed_destinations, unresolved_keys=unresolved_keys(unresolved_rows, canonical_item_key), unresolved=unresolved_rows, results=results, attempted=len(confirmed) + len(skipped) + len(unresolved_rows), skipped=len(skipped), skipped_keys=skipped)
