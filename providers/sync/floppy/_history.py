# providers/sync/floppy/_history.py
# CrossWatch - Floppy history sync
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from cw_platform import manual_mode
from cw_platform.anime_mapping.coordinates import translate
from cw_platform.anime_mapping.episodes import resolve_source_coordinate
from cw_platform.anime_mapping.overrides import find_source_override
from cw_platform.anime_mapping.service import PAIR_FEATURE_OPTIONS_KEY, mapping_enabled_for_feature, runtime_pair_feature_options
from cw_platform.anime_mapping.storage import query_edges
from cw_platform.history_events import history_epoch_from_item, history_epoch_from_value, history_sync_key, minimal_history_item
from cw_platform.id_map import minimal as id_minimal
from cw_platform.memory_release import register_cache
from providers.auth._auth_FLOPPY import FloppyAuthError
from providers.sync._mod_common import build_op_result, unresolved_keys

from ._common import ANIME_BUCKET, COMPLETED, PAUSED, absolute_to_coord, api_delete, api_patch, api_post, api_request, bucket_body, bucket_params, canonical_item_key, confirmed_destination, failure_reason, has_coord, history_cache, int_or_none, item_from_row, media_parts_from_item_id, paged, reset_layout_cache, show_bucket, show_layout, show_seasons, tmdb_enriched_item, tmdb_id_for_item, track_media, unresolved, write_bucket

_SRC_SNAPSHOT: dict[str, Any] = {"scope": None, "shows": {}}
_SEASON_EPISODE_CACHE: dict[tuple[str, int], set[int] | None] = {}


def _release_run_lookups() -> None:
    _SRC_SNAPSHOT["scope"] = None
    _SRC_SNAPSHOT["shows"] = {}
    reset_layout_cache()
    _SEASON_EPISODE_CACHE.clear()


register_cache("floppy_history_run", _release_run_lookups)


class FloppyCoordinateError(RuntimeError):
    def __init__(self, message: str, *, reason: str = "floppy_episode_coord_missing") -> None:
        super().__init__(message)
        self.reason = reason


def _rewatches_enabled(adapter: Any) -> bool:
    cfg = getattr(adapter, "config", None)
    return bool(isinstance(cfg, Mapping) and cfg.get("_cw_history_rewatches"))


def _history_key(adapter: Any, item: Mapping[str, Any]) -> str:
    return history_sync_key(item, event_mode=_rewatches_enabled(adapter))


def _history_minimal(adapter: Any, item: Mapping[str, Any]) -> dict[str, Any]:
    return minimal_history_item(item, event_mode=_rewatches_enabled(adapter))


def _watched_at(item: Mapping[str, Any]) -> str:
    value = str(item.get("watched_at") or item.get("last_watched_at") or item.get("collected_at") or "").strip()
    return value or datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _episode_numbers(item: Mapping[str, Any]) -> tuple[int | None, int | None]:
    season_raw = item.get("season") if item.get("season") is not None else item.get("season_number")
    episode_raw = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
    if season_raw is None or episode_raw is None:
        return None, None
    try:
        season = int(season_raw)
        episode = int(episode_raw)
    except Exception:
        return None, None
    return season, episode


def _explicit_absolute(item: Mapping[str, Any]) -> int | None:
    for key in ("_simkl_episode_number", "_trakt_number_abs"):
        number = int_or_none(item.get(key))
        if number is not None and number > 0:
            return number
    return None


def _absolute_hint(item: Mapping[str, Any], season: int, episode: int) -> int | None:
    explicit = _explicit_absolute(item)
    if explicit is not None:
        return explicit
    return episode if season == 1 and episode > 0 else None


def _floppy_coord(item: Mapping[str, Any]) -> tuple[int, int] | None:
    season = int_or_none(item.get("_floppy_season"))
    episode = int_or_none(item.get("_floppy_episode"))
    if season is None or episode is None or season < 0 or episode <= 0:
        return None
    return season, episode


def _row_episode_number(row: Mapping[str, Any]) -> int | None:
    for key in ("episode_number", "number", "episode"):
        number = int_or_none(row.get(key))
        if number is not None and number > 0:
            return number
    _, _, _, _, episode = media_parts_from_item_id(row.get("item_id"))
    return episode if isinstance(episode, int) and episode > 0 else None


def _season_episode_numbers(adapter: Any, tmdb_id: str, season: int) -> set[int] | None:
    key = (str(tmdb_id or "").strip(), int(season))
    if not key[0] or key[1] < 0:
        return None
    if key in _SEASON_EPISODE_CACHE:
        return _SEASON_EPISODE_CACHE[key]
    seasons = show_seasons(adapter, key[0])
    if seasons and key[1] > 0 and key[1] not in seasons:
        _SEASON_EPISODE_CACHE[key] = set()
        return set()
    try:
        rows = paged(adapter, f"media/tv/tmdb/{key[0]}/{key[1]}/episodes")
    except FloppyAuthError as exc:
        if exc.status_code != 404:
            raise
        return None
    numbers = {number for number in (_row_episode_number(row) for row in rows) if number}
    _SEASON_EPISODE_CACHE[key] = numbers
    return numbers


def _floppy_coord_status(adapter: Any, tmdb_id: str, season: int, episode: int) -> bool | None:
    if not tmdb_id or season < 0 or episode <= 0:
        return None
    numbers = _season_episode_numbers(adapter, tmdb_id, season)
    if numbers is None:
        return None
    return episode in numbers


def _detached_floppy_coord(adapter: Any, item: Mapping[str, Any]) -> bool:
    if not _anime_mapping_enabled(adapter) or _SRC_SNAPSHOT.get("scope") != _pair_scope():
        return False
    if str(item.get("type") or "").strip().lower() != "episode":
        return False
    tmdb_id = tmdb_id_for_item(item, episode_show=True)
    season, episode = _episode_numbers(item)
    if not tmdb_id or season is None or episode is None:
        return False
    record = (_SRC_SNAPSHOT.get("shows") or {}).get(tmdb_id)
    if not isinstance(record, Mapping):
        return False
    source_item = (record.get("items") or {}).get((season, episode))
    if not isinstance(source_item, Mapping):
        return False
    if _explicit_absolute(source_item) is None or not _anime_native_ids(source_item):
        return False
    return _floppy_coord_status(adapter, tmdb_id, season, episode) is False


def _anime_mapping_enabled(adapter: Any) -> bool:
    cfg = getattr(adapter, "config", None)
    if not isinstance(cfg, Mapping):
        return False
    if PAIR_FEATURE_OPTIONS_KEY in cfg:
        return bool(runtime_pair_feature_options(cfg, "history").get("use_anime_mapping"))
    return bool(mapping_enabled_for_feature(cfg, "history"))


def _anime_release_tag(adapter: Any) -> str:
    cfg = getattr(adapter, "config", None)
    block = cfg.get("anime_mapping") if isinstance(cfg, Mapping) else {}
    if isinstance(block, Mapping):
        value = str(block.get("release_tag") or "").strip()
        if value:
            return value
    return "v3"


def _anime_native_ids(item: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw in (item.get("show_ids"), item.get("ids")):
        if not isinstance(raw, Mapping):
            continue
        for key in ("anidb", "mal", "anilist", "kitsu", "simkl"):
            value = str(raw.get(key) or "").strip()
            if value:
                out.setdefault(key, value)
    amap = item.get("_cw_anime_map")
    if isinstance(amap, Mapping):
        namespace = str(amap.get("namespace") or "").strip().lower()
        target_id = str(amap.get("target_id") or "").strip()
        if namespace and target_id:
            out.setdefault(namespace, target_id)
    return out


def _show_ids(item: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    raw = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else item.get("ids")
    if not isinstance(raw, Mapping):
        return out
    for key, value in raw.items():
        text = str(value or "").strip()
        if text:
            out[str(key).strip().lower()] = text
    return out


def _override_target_for_absolute(
    item: Mapping[str, Any],
    tmdb_id: str,
    native_ids: Mapping[str, str],
    absolute: int,
) -> tuple[str, int, int] | None:
    known_ids = _show_ids(item)
    if tmdb_id:
        known_ids.setdefault("tmdb", str(tmdb_id))
    for namespace in ("simkl", "anidb", "mal", "anilist", "kitsu"):
        ident = native_ids.get(namespace, "")
        if not ident:
            continue
        try:
            ruled = find_source_override(namespace, ident, absolute)
        except Exception:
            ruled = None
        if ruled is None:
            continue
        provider = str(ruled.provider or "").strip().lower()
        target_id = str(ruled.ident or "").strip()
        if provider == "tmdb" and target_id:
            expected = target_id
        else:
            expected = known_ids.get(provider)
            if expected and target_id != expected:
                continue
            expected = tmdb_id
        if provider != "tmdb":
            continue
        if not expected:
            continue
        season = int_or_none(ruled.season)
        episode = int_or_none(ruled.episode)
        if season is not None and season >= 0 and episode is not None and episode > 0:
            return str(expected), season, episode
    return None


def _anime_target_for_absolute(
    adapter: Any,
    tmdb_id: str,
    item: Mapping[str, Any],
    absolute: int,
) -> tuple[str, int, int] | None:
    if not _anime_mapping_enabled(adapter):
        return None
    if str(item.get("type") or "").strip().lower() != "episode":
        return None
    native_ids = _anime_native_ids(item)
    if not native_ids:
        return None

    release_tag = _anime_release_tag(adapter)
    override_target = _override_target_for_absolute(item, tmdb_id, native_ids, absolute)
    if override_target is not None:
        return override_target

    try:
        source_coord = resolve_source_coordinate(
            _show_ids(item),
            absolute,
            release_tag=release_tag,
            preferred_provider="tmdb",
        )
    except Exception:
        source_coord = None
    if source_coord is not None and source_coord.provider == "tmdb":
        return source_coord.ident, source_coord.season, source_coord.episode

    found: set[tuple[str, int, int]] = set()
    for namespace in ("anidb", "mal", "anilist", "kitsu"):
        ident = native_ids.get(namespace)
        if not ident:
            continue
        try:
            rows = query_edges(release_tag, namespace, ident)
        except Exception:
            rows = []
        for row in rows:
            if namespace == "anidb" and str(row.get("source_scope") or "").strip().upper() != "R":
                continue
            if str(row.get("target_provider") or "").strip().lower() != "tmdb":
                continue
            if str(row.get("target_kind") or "").strip().lower() != "show":
                continue
            target_id = str(row.get("target_id") or "").strip()
            if not target_id:
                continue
            season = _season_from_scope(row.get("target_scope"))
            if season is None or season < 0:
                continue
            episode = translate(row.get("source_range"), row.get("target_range"), absolute)
            if episode is None or int(episode) <= 0:
                continue
            found.add((target_id, int(season), int(episode)))
    if len(found) == 1:
        return next(iter(found))
    return None


def _anime_coordinate_for_absolute(
    adapter: Any,
    tmdb_id: str,
    item: Mapping[str, Any],
    absolute: int,
) -> tuple[int, int] | None:
    target = _anime_target_for_absolute(adapter, tmdb_id, item, absolute)
    if target is None:
        return None
    return target[1], target[2]


def _season_from_scope(value: Any) -> int | None:
    text = str(value or "").strip().lower()
    if not text.startswith("s"):
        return None
    return int_or_none(text[1:])


def _pair_scope() -> str:
    for name in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        value = str(os.getenv(name) or "").strip()
        if value:
            return value
    return ""


def prepare_source_snapshot(items: Iterable[Mapping[str, Any]]) -> int:
    shows: dict[str, dict[str, Any]] = {}
    reset_layout_cache()
    _SEASON_EPISODE_CACHE.clear()
    count = 0
    for item in items or []:
        if not isinstance(item, Mapping) or str(item.get("type") or "").strip().lower() != "episode":
            continue
        tmdb_id = tmdb_id_for_item(item, episode_show=True)
        if not tmdb_id:
            continue
        season, episode = _episode_numbers(item)
        if season is None or episode is None or season < 0 or episode < 1:
            continue
        record = shows.setdefault(tmdb_id, {"coords": set(), "abs": {}})
        record["coords"].add((season, episode))
        hint = _absolute_hint(item, season, episode)
        if hint is not None:
            record["abs"][(season, episode)] = hint
        kept = record.setdefault("items", {})
        if _explicit_absolute(item) is not None or _anime_native_ids(item):
            kept[(season, episode)] = dict(item)
        else:
            kept.pop((season, episode), None)
        epoch = history_epoch_from_item(item)
        if epoch is not None:
            record.setdefault("plays", {}).setdefault((season, episode), set()).add(epoch)
        count += 1
    _SRC_SNAPSHOT["scope"] = _pair_scope()
    _SRC_SNAPSHOT["shows"] = shows
    return count


def _rekey_to_source_numbering(adapter: Any, out: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    shows: dict[str, dict[str, Any]] = _SRC_SNAPSHOT.get("shows") or {}
    if not shows or not out or _SRC_SNAPSHOT.get("scope") != _pair_scope():
        return out
    event_mode = _rewatches_enabled(adapter)
    owned_by_show: dict[str, dict[tuple[int, int], list[str]]] = {}
    for key, item in out.items():
        if str(item.get("type") or "").strip().lower() != "episode":
            continue
        raw_show_ids = item.get("show_ids")
        show_ids: Mapping[str, Any] = raw_show_ids if isinstance(raw_show_ids, Mapping) else {}
        show = str(show_ids.get("tmdb") or "").strip()
        season, episode = _episode_numbers(item)
        if not show or season is None or episode is None:
            continue
        owned_by_show.setdefault(show, {}).setdefault((season, episode), []).append(key)

    for show, record in shows.items():
        wanted: set[tuple[int, int]] = record["coords"]
        source_owned = owned_by_show.get(show) or {}
        candidates = sorted(coord for coord in record["abs"] if coord in wanted)
        if not candidates:
            continue
        layout: list[tuple[int, int]] | None = None
        for coord in candidates:
            absolute = record["abs"].get(coord)
            if absolute is None:
                continue
            source_item = (record.get("items") or {}).get(coord)
            if not isinstance(source_item, Mapping) or (not _anime_native_ids(source_item) and _explicit_absolute(source_item) is None):
                continue
            real_show = show
            real = None
            target = _anime_target_for_absolute(adapter, show, source_item, absolute)
            if target is not None:
                real_show, real = target[0], (target[1], target[2])
                if real == coord and real[1] != absolute:
                    if _floppy_coord_status(adapter, real_show, real[0], absolute) is True:
                        real = (real[0], absolute)
                    else:
                        if layout is None:
                            layout = show_layout(adapter, real_show)
                        fallback = absolute_to_coord(layout, absolute)
                        if fallback is not None:
                            real = fallback
            if real is None:
                if real_show == show and coord in source_owned and _explicit_absolute(source_item) is None:
                    continue
                if layout is None:
                    layout = show_layout(adapter, show)
                if not layout:
                    continue
                real = absolute_to_coord(layout, absolute)
            if real is None or (real == coord and real_show == show):
                continue
            owned = owned_by_show.get(real_show) or {}
            if not owned:
                continue
            keys = owned.get(real) or []
            key = ""
            if event_mode and isinstance(source_item, Mapping):
                source_key = _history_key(adapter, source_item)
                source_event = source_key.rsplit("@", 1)[-1] if "@" in source_key else ""
                for candidate in keys:
                    candidate_event = candidate.rsplit("@", 1)[-1] if "@" in candidate else ""
                    if source_event and candidate_event == source_event:
                        key = candidate
                        break
            if not key and (real_show != show or real not in wanted):
                key = keys[0] if keys else ""
            if not key:
                continue
            item = out.get(key)
            if not isinstance(item, Mapping):
                continue
            rekeyed = dict(item)
            rekeyed["_floppy_season"], rekeyed["_floppy_episode"] = real
            if real_show != show:
                rekeyed["_floppy_tmdb_id"] = real_show
                show_ids = dict(rekeyed.get("show_ids") or {})
                show_ids["tmdb"] = show
                rekeyed["show_ids"] = show_ids
            rekeyed["season"], rekeyed["episode"] = coord
            new_key = _history_key(adapter, rekeyed) if _rewatches_enabled(adapter) else canonical_item_key(rekeyed)
            existing = out.get(new_key)
            if isinstance(existing, Mapping) and _floppy_coord(existing) == real:
                continue
            if isinstance(existing, Mapping) and key != new_key:
                old_show = str((existing.get("show_ids") or {}).get("tmdb") or "").strip()
                old_season, old_episode = _episode_numbers(existing)
                old_owned = owned_by_show.get(old_show) or {}
                if old_season is not None and old_episode is not None:
                    old_coord = (old_season, old_episode)
                    old_keys = old_owned.get(old_coord) or []
                    if new_key in old_keys:
                        old_keys.remove(new_key)
                    if old_keys:
                        old_owned[old_coord] = old_keys
                    else:
                        old_owned.pop(old_coord, None)
                out.pop(new_key, None)
            out.pop(key, None)
            out[new_key] = rekeyed
            if key in keys:
                keys.remove(key)
            if keys:
                owned[real] = keys
            else:
                owned.pop(real, None)
            owned.setdefault(coord, []).append(new_key)
    return out


def _write_target_result(adapter: Any, tmdb_id: str, item: Mapping[str, Any], season: int, episode: int) -> tuple[str, int, int, bool]:
    stored = _floppy_coord(item)
    if stored is not None:
        target_id = str(item.get("_floppy_tmdb_id") or tmdb_id or "").strip()
        return target_id, stored[0], stored[1], _anime_write_needs_readback(adapter, item, season, episode, stored[0], stored[1])
    absolute = _explicit_absolute(item)
    if absolute is None:
        return tmdb_id, season, episode, _anime_write_needs_readback(adapter, item, season, episode, season, episode)
    mapped = _anime_target_for_absolute(adapter, tmdb_id, item, absolute)
    if mapped is not None:
        target_id, mapped_season, mapped_episode = mapped
        if (mapped_season, mapped_episode) == (season, episode) and mapped_episode != absolute:
            if _floppy_coord_status(adapter, target_id, mapped_season, absolute) is True:
                return target_id, mapped_season, absolute, _anime_write_needs_readback(adapter, item, season, episode, mapped_season, absolute)
            layout = show_layout(adapter, target_id)
            real = absolute_to_coord(layout, absolute)
            if real is not None:
                return target_id, real[0], real[1], _anime_write_needs_readback(adapter, item, season, episode, real[0], real[1])
            raise FloppyCoordinateError(f"FLOPPY episode coordinate not found: tmdb:{target_id} S{mapped_season}E{mapped_episode}")
        mapped_status = _floppy_coord_status(adapter, target_id, mapped_season, mapped_episode)
        if mapped_status is True or (mapped_status is None and mapped_episode == absolute):
            return target_id, mapped_season, mapped_episode, _anime_write_needs_readback(adapter, item, season, episode, mapped_season, mapped_episode)
        layout = show_layout(adapter, target_id)
        real = absolute_to_coord(layout, absolute)
        if real is not None:
            return target_id, real[0], real[1], _anime_write_needs_readback(adapter, item, season, episode, real[0], real[1])
        raise FloppyCoordinateError(f"FLOPPY episode coordinate not found: tmdb:{target_id} S{mapped_season}E{mapped_episode}")
    layout = show_layout(adapter, tmdb_id)
    if not layout:
        if _anime_native_ids(item) and absolute != episode:
            raise FloppyCoordinateError(f"FLOPPY episode coordinate not found: tmdb:{tmdb_id} S{season}E{episode}")
        return tmdb_id, season, episode, _anime_write_needs_readback(adapter, item, season, episode, season, episode)
    if has_coord(layout, season, episode):
        return tmdb_id, season, episode, _anime_write_needs_readback(adapter, item, season, episode, season, episode)
    real = absolute_to_coord(layout, absolute)
    if real is not None:
        return tmdb_id, real[0], real[1], _anime_write_needs_readback(adapter, item, season, episode, real[0], real[1])
    raise FloppyCoordinateError(f"FLOPPY episode coordinate not found: tmdb:{tmdb_id} S{season}E{episode}")


def _anime_write_needs_readback(
    adapter: Any,
    item: Mapping[str, Any],
    source_season: int,
    source_episode: int,
    write_season: int,
    write_episode: int,
) -> bool:
    if _floppy_coord(item) is not None and _explicit_absolute(item) is None and not _anime_native_ids(item):
        return False
    if not _anime_mapping_enabled(adapter):
        return (write_season, write_episode) != (source_season, source_episode)
    if _explicit_absolute(item) is not None:
        return True
    if _anime_native_ids(item):
        return True
    return (write_season, write_episode) != (source_season, source_episode)


def _write_coord(adapter: Any, tmdb_id: str, item: Mapping[str, Any], season: int, episode: int) -> tuple[int, int]:
    _target_id, real_season, real_episode, _verify = _write_target_result(adapter, tmdb_id, item, season, episode)
    return real_season, real_episode


def _write_target(adapter: Any, tmdb_id: str, item: Mapping[str, Any], season: int, episode: int) -> tuple[str, int, int]:
    target_id, real_season, real_episode, _verify = _write_target_result(adapter, tmdb_id, item, season, episode)
    return target_id, real_season, real_episode


def _history_id(item: Mapping[str, Any]) -> str | None:
    for key in ("_floppy_consumption_id", "consumption_id", "history_id", "_history_id"):
        value = str(item.get(key) or "").strip()
        if value:
            return value
    return None


def _movie_history(adapter: Any, tmdb_id: str) -> list[Mapping[str, Any]]:
    try:
        return paged(adapter, f"media/movie/tmdb/{tmdb_id}/history")
    except FloppyAuthError as exc:
        if exc.status_code != 404:
            raise
        return []


def _episode_history(adapter: Any, tmdb_id: str, season: int, episode: int, bucket: str | None = None) -> list[Mapping[str, Any]]:
    try:
        return paged(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/{episode}/history", params=bucket_params(bucket))
    except FloppyAuthError as exc:
        if exc.status_code != 404:
            raise
        return []


def _existing_bucket(adapter: Any, tmdb_id: str) -> str:
    return ANIME_BUCKET if show_bucket(adapter, tmdb_id) == ANIME_BUCKET else ""


def _row_epoch(row: Mapping[str, Any]) -> int | None:
    return history_epoch_from_value(row.get("end_date") or row.get("progressed_at") or row.get("created_at") or row.get("watched_at"))


def _remove_anime_episode_watch(adapter: Any, tmdb_id: str, season: int, episode: int, history_id: str | None, *, exact: bool) -> None:
    rows = paged(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/{episode}/history", params=bucket_params(ANIME_BUCKET))
    if not rows:
        return
    if history_id and exact:
        target = next((row for row in rows if str(row.get("consumption_id") or "").strip() == history_id), None)
        if target is None:
            return
        latest = max(rows, key=lambda row: _row_epoch(row) or 0)
        if latest is not target:
            api_request(adapter, "DELETE", f"media/tv/tmdb/{tmdb_id}/{season}/{episode}/history/{history_id}", ok=(200, 202, 204), params=bucket_params(ANIME_BUCKET))
            return
    api_request(adapter, "DELETE", f"media/tv/tmdb/{tmdb_id}/{season}/episodes/{episode}/watch", ok=(200, 202, 204), params=bucket_params(ANIME_BUCKET))


def _history_rows_include_write(adapter: Any, item: Mapping[str, Any], rows: Iterable[Mapping[str, Any]], *, exact_time: bool = False) -> bool:
    rows_list = [row for row in rows or [] if isinstance(row, Mapping)]
    if not rows_list:
        return False
    if not exact_time and not _rewatches_enabled(adapter):
        return True
    target = history_epoch_from_value(_watched_at(item))
    if target is None:
        return True
    for row in rows_list:
        row_ts = history_epoch_from_value(row.get("end_date") or row.get("progressed_at") or row.get("created_at") or row.get("watched_at"))
        if row_ts == target:
            return True
    return False


def _history_row_for_item(adapter: Any, item: Mapping[str, Any], rows: Iterable[Mapping[str, Any]], *, exact_time: bool = False) -> Mapping[str, Any] | None:
    rows_list = [row for row in rows or [] if isinstance(row, Mapping)]
    if not rows_list:
        return None
    if not exact_time and not _rewatches_enabled(adapter):
        return rows_list[0]
    target = history_epoch_from_value(_watched_at(item))
    if target is None:
        return rows_list[0]
    for row in rows_list:
        row_ts = history_epoch_from_value(row.get("end_date") or row.get("progressed_at") or row.get("created_at") or row.get("watched_at"))
        if row_ts == target:
            return row
    return None


def _put_latest(out: dict[str, dict[str, Any]], item: dict[str, Any]) -> None:
    key = canonical_item_key(item)
    current = out.get(key)
    if not current or str(item.get("watched_at") or "") >= str(current.get("watched_at") or ""):
        out[key] = item


def _movie_history_item(tmdb_id: str, row: Mapping[str, Any]) -> dict[str, Any] | None:
    merged = {
        "item_id": f"movie/tmdb/{tmdb_id}",
        "media_type": "movie",
        "source": "tmdb",
        "media_id": tmdb_id,
        **dict(row or {}),
    }
    item = item_from_row(merged, force_type="movie")
    if not item:
        return None
    watched_at = row.get("end_date") or row.get("progressed_at") or row.get("created_at")
    if not watched_at:
        return None
    item["watched"] = True
    item["watched_at"] = watched_at
    item["_floppy_consumption_id"] = row.get("consumption_id")
    return item


def _external_id(adapter: Any, item: Mapping[str, Any], key: str) -> str | None:
    if not _rewatches_enabled(adapter):
        return None
    for field in (
        "provider_event_id",
        "_trakt_history_id",
        "trakt_history_id",
        "_publicmetadb_history_id",
        "_simkl_history_id",
        "_simkl_rewatch_id",
        "_punchplay_history_id",
        "rewatch_id",
    ):
        value = str(item.get(field) or "").strip()
        if value:
            return f"cw:{field}:{value}"[:255]
    return f"cw:{key}"[:255] if key else None


def _augment_absolute_episode_history(adapter: Any, out: dict[str, dict[str, Any]]) -> None:
    shows: dict[str, dict[str, Any]] = _SRC_SNAPSHOT.get("shows") or {}
    if not shows or not _anime_mapping_enabled(adapter) or _SRC_SNAPSHOT.get("scope") != _pair_scope():
        return
    event_mode = _rewatches_enabled(adapter)
    for show, record in shows.items():
        items = record.get("items") if isinstance(record, Mapping) else {}
        if not isinstance(items, Mapping):
            continue
        for coord, source_item in items.items():
            if not isinstance(source_item, Mapping):
                continue
            absolute = _explicit_absolute(source_item)
            if absolute is None or not _anime_native_ids(source_item):
                continue
            source_key = _history_key(adapter, source_item)
            if source_key in out:
                continue
            season, episode = _episode_numbers(source_item)
            if season is None or episode is None:
                continue
            try:
                target_id, real_season, real_episode, _verify = _write_target_result(adapter, show, source_item, season, episode)
            except FloppyCoordinateError:
                continue
            if not target_id or (target_id == show and (real_season, real_episode) == (season, episode)):
                continue
            rows = _episode_history(adapter, target_id, real_season, real_episode, _existing_bucket(adapter, target_id))
            row = _history_row_for_item(adapter, source_item, rows, exact_time=event_mode)
            if row is None:
                continue
            rekeyed = dict(source_item)
            rekeyed["watched"] = True
            rekeyed["watched_at"] = row.get("end_date") or row.get("progressed_at") or row.get("created_at") or source_item.get("watched_at")
            rekeyed["_floppy_season"] = real_season
            rekeyed["_floppy_episode"] = real_episode
            if target_id != show:
                rekeyed["_floppy_tmdb_id"] = target_id
            rekeyed["_floppy_consumption_id"] = row.get("consumption_id")
            if event_mode:
                key = _history_key(adapter, rekeyed)
                if key:
                    out[key] = _history_minimal(adapter, rekeyed)
            else:
                out[source_key] = _history_minimal(adapter, rekeyed)


def _add_episode_replays(adapter: Any, out: dict[str, dict[str, Any]], rows: Sequence[tuple[Mapping[str, Any], dict[str, Any]]]) -> None:
    shows: dict[str, dict[str, Any]] = _SRC_SNAPSHOT.get("shows") or {}
    if not shows or _SRC_SNAPSHOT.get("scope") != _pair_scope():
        return
    for row, item in rows:
        _kind, source, media_id, season, episode = media_parts_from_item_id(row.get("item_id"))
        record = shows.get(str(media_id)) if source == "tmdb" else None
        plays = record.get("plays") if isinstance(record, Mapping) else None
        wanted = plays.get((season, episode)) if isinstance(plays, Mapping) else None
        if not wanted or not wanted - {_row_epoch(row)}:
            continue
        current = str(row.get("consumption_id") or "")
        for entry in _episode_history(adapter, str(media_id), int(season or 0), int(episode or 0), _existing_bucket(adapter, str(media_id))):
            consumption = str(entry.get("consumption_id") or "")
            if not entry.get("end_date") or not consumption or consumption == current:
                continue
            replay = dict(item)
            replay["watched_at"] = entry.get("end_date")
            replay["_floppy_consumption_id"] = entry.get("consumption_id")
            key = _history_key(adapter, replay)
            if key and key not in out:
                out[key] = _history_minimal(adapter, replay)


def build_index(adapter: Any, **_kwargs: Any) -> dict[str, dict[str, Any]]:
    with history_cache(adapter):
        return _build_index(adapter)


def _build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    event_mode = _rewatches_enabled(adapter)
    for row in paged(adapter, "media/movie"):
        if int_or_none(row.get("status")) != COMPLETED and not row.get("end_date"):
            continue
        item = item_from_row(row, force_type="movie")
        if not item:
            continue
        if event_mode:
            tmdb_id = tmdb_id_for_item(item)
            history_rows = _movie_history(adapter, tmdb_id) if tmdb_id else []
            expanded = [_movie_history_item(tmdb_id, hist) for hist in history_rows] if tmdb_id else []
            expanded = [hist for hist in expanded if hist]
            if expanded:
                for hist_item in expanded:
                    key = _history_key(adapter, hist_item)
                    if key:
                        out[key] = _history_minimal(adapter, hist_item)
                continue
        item["watched"] = True
        item["watched_at"] = row.get("end_date") or row.get("progressed_at") or row.get("created_at")
        item["_floppy_consumption_id"] = row.get("consumption_id")
        if event_mode:
            key = _history_key(adapter, item)
            if key:
                out[key] = _history_minimal(adapter, item)
        else:
            _put_latest(out, item)
    episode_rows: list[tuple[Mapping[str, Any], dict[str, Any]]] = []
    for row in paged(adapter, "media/episode"):
        if not row.get("end_date"):
            continue
        item = item_from_row(row, force_type="episode")
        if not item:
            continue
        if _detached_floppy_coord(adapter, item):
            continue
        item["watched"] = True
        item["watched_at"] = row.get("end_date") or row.get("progressed_at") or row.get("created_at")
        item["_floppy_consumption_id"] = row.get("consumption_id")
        if event_mode:
            key = _history_key(adapter, item)
            if key:
                out[key] = _history_minimal(adapter, item)
            episode_rows.append((row, item))
        else:
            _put_latest(out, item)
    if episode_rows:
        _add_episode_replays(adapter, out, episode_rows)
    _augment_absolute_episode_history(adapter, out)
    return _rekey_to_source_numbering(adapter, out)


def _window_tokens(item: Mapping[str, Any]) -> set[str]:
    kind = str(item.get("type") or "").lower()
    if kind == "movie":
        ids = item.get("ids")
        ids = ids if isinstance(ids, Mapping) else {}
        return {f"movie|{name}:{str(ids[name]).lower()}" for name in ("tmdb", "imdb", "tvdb") if ids.get(name)}
    season, episode = int_or_none(item.get("season")), int_or_none(item.get("episode"))
    show_ids = item.get("show_ids")
    show_ids = show_ids if isinstance(show_ids, Mapping) else {}
    if kind != "episode" or season is None or episode is None:
        return set()
    return {f"episode|{name}:{str(show_ids[name]).lower()}#{season}x{episode}" for name in ("tmdb", "imdb", "tvdb") if show_ids.get(name)}


def same_watch_adds(adapter: Any, items: Sequence[Mapping[str, Any]], window: int) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    if window <= 0 or not items:
        return list(items), []
    plays: dict[str, list[int]] = {}
    for row in build_index(adapter).values():
        epoch = history_epoch_from_item(row)
        if epoch is not None:
            for token in _window_tokens(row):
                plays.setdefault(token, []).append(epoch)
    merged: set[int] = set()
    for position in sorted(range(len(items)), key=lambda n: (history_epoch_from_item(items[n]) if isinstance(items[n], Mapping) else None) or 0):
        item = items[position]
        epoch = history_epoch_from_item(item) if isinstance(item, Mapping) else None
        if epoch is None:
            continue
        tokens = _window_tokens(id_minimal(item))
        if any(abs(epoch - other) < window for token in tokens for other in plays.get(token, ())):
            merged.add(position)
        else:
            for token in tokens:
                plays.setdefault(token, []).append(epoch)
    if not merged:
        return list(items), []
    return ([item for n, item in enumerate(items) if n not in merged],
            [item for n, item in enumerate(items) if n in merged])


def read_titles(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]] | None:
    out: dict[str, dict[str, Any]] = {}
    event_mode = _rewatches_enabled(adapter)
    for wanted in items:
        typ = str(wanted.get("type") or "").lower()
        tmdb_id = tmdb_id_for_item(wanted, episode_show=typ == "episode")
        season, episode = _episode_numbers(wanted)
        if not tmdb_id or typ not in {"movie", "episode"} or (typ == "episode" and (season is None or episode is None)):
            return None
        if typ == "movie":
            rows = _movie_history(adapter, tmdb_id)
        elif season is None or episode is None:
            return None
        else:
            bucket = _existing_bucket(adapter, tmdb_id)
            if bucket == ANIME_BUCKET or _floppy_coord(wanted) is not None or _explicit_absolute(wanted) is not None:
                return None
            rows = _episode_history(adapter, tmdb_id, season, episode, bucket)
        if not rows or any(not row.get("end_date") or not row.get("consumption_id") for row in rows):
            return None
        for row in rows:
            if typ == "movie":
                item = _movie_history_item(tmdb_id, row)
            else:
                item = {"type": "episode", "show_ids": {"tmdb": tmdb_id}, "season": season, "episode": episode, "watched": True,
                        "watched_at": row["end_date"], "_floppy_consumption_id": row["consumption_id"]}
            if not item:
                return None
            for field in ("title", "year", "poster"):
                if wanted.get(field) and not item.get(field):
                    item[field] = wanted[field]
            if not event_mode:
                _put_latest(out, item)
            elif key := _history_key(adapter, item):
                out[key] = _history_minimal(adapter, item)
    return out


def destination_comparison_view(adapter: Any, index: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    return _rekey_to_source_numbering(adapter, {str(k): dict(v) for k, v in (index or {}).items() if isinstance(v, Mapping)})


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    confirmed: list[str] = []
    confirmed_destinations: dict[str, dict[str, Any]] = {}
    unresolved_rows: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    for raw in [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]:
        key = _history_key(adapter, raw)
        typ = str(id_minimal(raw).get("type") or "").lower()
        item = tmdb_enriched_item(adapter, raw, episode_show=typ == "episode")
        if typ == "movie":
            tmdb_id = tmdb_id_for_item(item)
            if not tmdb_id:
                entry = unresolved(item, "floppy_tmdb_id_missing")
                unresolved_rows.append(entry)
                results.append(entry)
                continue
            if dry_run:
                confirmed.append(key)
                confirmed_destinations[key] = confirmed_destination(item)
                results.append({"status": "dry_run", "item": _history_minimal(adapter, item), "canonical_key": key})
                continue
            try:
                _write_movie_history(adapter, tmdb_id, _watched_at(item), item, key)
            except Exception as exc:
                entry = unresolved(item, failure_reason(exc))
                unresolved_rows.append(entry)
                results.append(entry)
                continue
            confirmed.append(key)
            confirmed_destinations[key] = confirmed_destination(item)
            results.append({"status": "applied", "item": _history_minimal(adapter, item), "canonical_key": key})
            continue
        if typ == "episode":
            tmdb_id = tmdb_id_for_item(item, episode_show=True)
            season, episode = _episode_numbers(item)
            if not tmdb_id or season is None or episode is None:
                entry = unresolved(item, "floppy_episode_id_missing")
                unresolved_rows.append(entry)
                results.append(entry)
                continue
            if dry_run:
                confirmed.append(key)
                confirmed_destinations[key] = confirmed_destination(item)
                results.append({"status": "dry_run", "item": _history_minimal(adapter, item), "canonical_key": key})
                continue
            try:
                tmdb_id, season, episode, verify_after_write = _write_target_result(adapter, tmdb_id, item, season, episode)
                bucket = write_bucket(adapter, tmdb_id, item)
                existing_history = _episode_history(adapter, tmdb_id, season, episode, bucket)
                if _rewatches_enabled(adapter) or not existing_history:
                    payload = {"end_date": _watched_at(item), **bucket_body(bucket)}
                    external_id = _external_id(adapter, item, key)
                    if external_id:
                        payload["external_id"] = external_id
                    api_post(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/episodes/{episode}/watch", json=payload)
                if verify_after_write and not _history_rows_include_write(adapter, item, _episode_history(adapter, tmdb_id, season, episode, bucket), exact_time=True):
                    entry = unresolved(item, "floppy_history_write_not_readable")
                    unresolved_rows.append(entry)
                    results.append(entry)
                    continue
            except Exception as exc:
                entry = unresolved(item, failure_reason(exc))
                unresolved_rows.append(entry)
                results.append(entry)
                continue
            confirmed.append(key)
            confirmed_destinations[key] = confirmed_destination(item)
            results.append({"status": "applied", "item": _history_minimal(adapter, item), "canonical_key": key})
            continue
        entry = unresolved(item, "floppy_history_type_unsupported")
        unresolved_rows.append(entry)
        results.append(entry)
    return build_op_result(ok=not unresolved_rows, count=len(confirmed), confirmed_keys=confirmed, confirmed_destinations=confirmed_destinations, unresolved_keys=unresolved_keys(unresolved_rows, lambda it: _history_key(adapter, it)), unresolved=unresolved_rows, results=results, attempted=len(confirmed) + len(unresolved_rows))


def _write_movie_history(adapter: Any, tmdb_id: str, watched_at: str, item: Mapping[str, Any], key: str) -> None:
    if _rewatches_enabled(adapter):
        payload = {"end_date": watched_at}
        external_id = _external_id(adapter, item, key)
        if external_id:
            payload["external_id"] = external_id
        api_post(adapter, f"media/movie/tmdb/{tmdb_id}/watch", json=payload)
        return
    if manual_mode.active("FLOPPY") and any(row.get("end_date") for row in _movie_history(adapter, tmdb_id)):
        return
    track_media(adapter, "movie", tmdb_id, payload={"status": COMPLETED, "end_date": watched_at})


def _remove_latest_movie_watch(adapter: Any, tmdb_id: str) -> None:
    try:
        api_request(adapter, "DELETE", f"media/movie/tmdb/{tmdb_id}/watch", ok=(200, 204))
    except FloppyAuthError as exc:
        if getattr(exc, "status_code", None) != 404:
            raise
        watched = [row for row in _movie_history(adapter, tmdb_id) if row.get("end_date") and row.get("consumption_id")]
        if len(watched) > 1:
            newest = max(watched, key=lambda row: history_epoch_from_value(row.get("end_date")) or 0)
            api_delete(adapter, f"media/movie/tmdb/{tmdb_id}/history/{newest['consumption_id']}")
            if newest.get("score") is not None:
                api_patch(adapter, f"media/movie/tmdb/{tmdb_id}", json={"score": newest["score"]})
            return
    else:
        _pause_when_unwatched(adapter, tmdb_id)
        return
    _pause_movie(adapter, tmdb_id)


def _pause_when_unwatched(adapter: Any, tmdb_id: str) -> None:
    if not any(row.get("end_date") for row in _movie_history(adapter, tmdb_id)):
        _pause_movie(adapter, tmdb_id)


def _pause_movie(adapter: Any, tmdb_id: str) -> None:
    try:
        api_patch(adapter, f"media/movie/tmdb/{tmdb_id}", json={"status": PAUSED, "end_date": None})
    except FloppyAuthError as exc:
        if getattr(exc, "status_code", None) != 404:
            raise


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    confirmed: list[str] = []
    confirmed_destinations: dict[str, dict[str, Any]] = {}
    unresolved_rows: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    for raw in [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]:
        key = _history_key(adapter, raw)
        typ = str(id_minimal(raw).get("type") or "").lower()
        item = tmdb_enriched_item(adapter, raw, episode_show=typ == "episode")
        if dry_run:
            confirmed.append(key)
            confirmed_destinations[key] = confirmed_destination(item)
            results.append({"status": "dry_run", "item": _history_minimal(adapter, item), "canonical_key": key})
            continue
        try:
            if typ == "movie":
                tmdb_id = tmdb_id_for_item(item)
                if not tmdb_id:
                    raise ValueError("missing tmdb")
                if _rewatches_enabled(adapter):
                    history_id = _history_id(item)
                    if not history_id:
                        raise ValueError("missing history id")
                    api_delete(adapter, f"media/movie/tmdb/{tmdb_id}/history/{history_id}")
                    _pause_when_unwatched(adapter, tmdb_id)
                else:
                    _remove_latest_movie_watch(adapter, tmdb_id)
            elif typ == "episode":
                tmdb_id = tmdb_id_for_item(item, episode_show=True)
                season, episode = _episode_numbers(item)
                if not tmdb_id or season is None or episode is None:
                    raise ValueError("missing episode ids")
                tmdb_id, season, episode = _write_target(adapter, tmdb_id, item, season, episode)
                history_id = _history_id(item)
                if not history_id and _rewatches_enabled(adapter):
                    raise ValueError("missing history id")
                if show_bucket(adapter, tmdb_id) == ANIME_BUCKET:
                    _remove_anime_episode_watch(adapter, tmdb_id, season, episode, history_id, exact=_rewatches_enabled(adapter))
                    history_id = None
                elif not history_id:
                    rows = _episode_history(adapter, tmdb_id, season, episode)
                    history_id = str((rows[0] if rows else {}).get("consumption_id") or "").strip()
                    if not history_id:
                        api_delete(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/episodes/{episode}/watch")
                if history_id:
                    api_delete(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/{episode}/history/{history_id}")
            else:
                raise ValueError("unsupported")
        except Exception:
            entry = unresolved(item, "floppy_history_remove_failed")
            unresolved_rows.append(entry)
            results.append(entry)
            continue
        confirmed.append(key)
        confirmed_destinations[key] = confirmed_destination(item)
        results.append({"status": "applied", "item": _history_minimal(adapter, item), "canonical_key": key})
    return build_op_result(ok=not unresolved_rows, count=len(confirmed), confirmed_keys=confirmed, confirmed_destinations=confirmed_destinations, unresolved_keys=unresolved_keys(unresolved_rows, lambda it: _history_key(adapter, it)), unresolved=unresolved_rows, results=results, attempted=len(confirmed) + len(unresolved_rows))
