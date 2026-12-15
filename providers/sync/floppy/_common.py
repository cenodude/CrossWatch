# providers/sync/floppy/_common.py
# CrossWatch - Floppy sync helpers
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from cw_platform import capture_mode
from cw_platform.anime_mapping.storage import query_edges
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.config_base import state_dir as cw_state_dir
from cw_platform.id_map import canonical_key, coalesce_ids, ids_from, merge_ids, minimal as id_minimal
from cw_platform.run_control import raise_if_cancelled
from .._pagination import page_numbers
from providers.auth._auth_FLOPPY import FloppyAuthError, FloppyRequestError, is_configured as auth_is_configured, provider_block
from providers.sync._mod_common import safe_json


PLANNING = 0
PAUSED = 2
COMPLETED = 3
PAGE_SIZE = 200
MAX_EMPTY_SEASONS = 2
ANIME_BUCKET = "anime"
TV_BUCKET = "tv"
ANIME_ID_KEYS = ("mal", "anilist", "kitsu", "anidb")
ANIME_LOOKUP_KEYS = ("tmdb", "tvdb", "imdb")

CACHE_SCHEMA = 1
CACHED_LISTS = frozenset({"media/movie", "media/tv", "media/anime", "media/season", "media/episode"})
CACHED_HISTORY = re.compile(r"^media/(?:movie|tv|anime)/[^/]+/[^/]+(?:/\d+/\d+)?/history$")
CACHED_ITEM_FIELDS = ("source", "media_id", "media_type", "library_media_type", "ids", "title", "image", "season_number", "episode_number")
STATE_DIR: Path | None = None

_LAYOUT_CACHE: dict[str, list[tuple[int, int]]] = {}
_SEASONS_CACHE: dict[str, set[int] | None] = {}


def int_or_none(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except Exception:
        return None


def configured_block(cfg: Mapping[str, Any] | None, instance_id: str = "default") -> dict[str, Any]:
    return provider_block(cfg or {}, instance_id)


def is_configured(cfg: Mapping[str, Any] | None, instance_id: str = "default") -> bool:
    return auth_is_configured(configured_block(cfg, instance_id))


def pair_provider_block(adapter: Any) -> dict[str, Any]:
    cfg = getattr(adapter, "config", {}) or {}
    pair = cfg.get("_pair_providers") if isinstance(cfg, Mapping) else None
    raw = pair.get("floppy") if isinstance(pair, Mapping) else None
    if isinstance(raw, Mapping):
        return dict(raw)
    return {}


def watchlist_name(adapter: Any) -> str:
    pair = pair_provider_block(adapter)
    block = configured_block(getattr(adapter, "config", None), getattr(adapter, "instance_id", "default"))
    return str(pair.get("watchlist_name") or block.get("watchlist_name") or "Watchlist").strip() or "Watchlist"


def anime_library_enabled(adapter: Any) -> bool:
    pair = pair_provider_block(adapter)
    if "anime_library" in pair:
        return bool(pair.get("anime_library"))
    block = configured_block(getattr(adapter, "config", None), getattr(adapter, "instance_id", "default"))
    return bool(block.get("anime_library"))


def _anime_mapping_release(adapter: Any) -> str | None:
    cfg = getattr(adapter, "config", None)
    block = cfg.get("anime_mapping") if isinstance(cfg, Mapping) else None
    if not isinstance(block, Mapping) or not block.get("enabled"):
        return None
    return str(block.get("release_tag") or "").strip() or "v3"


def _show_id_map(item: Mapping[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    typ = str(item.get("type") or "").strip().lower()
    sources = (item.get("show_ids"),) if typ in {"episode", "season"} and isinstance(item.get("show_ids"), Mapping) else (item.get("ids"), item.get("show_ids"))
    for raw in sources:
        if not isinstance(raw, Mapping):
            continue
        for key, value in raw.items():
            text = str(value or "").strip()
            if text:
                out.setdefault(str(key).strip().lower(), text)
    return out


def is_anime_item(adapter: Any, item: Mapping[str, Any]) -> bool:
    if str(item.get("type") or "").strip().lower() == "anime":
        return True
    ids = _show_id_map(item)
    if any(ids.get(key) for key in ANIME_ID_KEYS):
        return True
    amap = item.get("_cw_anime_map")
    if isinstance(amap, Mapping) and str(amap.get("namespace") or "").strip().lower() in ANIME_ID_KEYS and str(amap.get("target_id") or "").strip():
        return True
    release = _anime_mapping_release(adapter)
    if not release:
        return False
    cache = getattr(adapter, "_floppy_anime_lookup", None)
    if not isinstance(cache, dict):
        cache = {}
        try:
            setattr(adapter, "_floppy_anime_lookup", cache)
        except Exception:
            pass
    for provider in ANIME_LOOKUP_KEYS:
        ident = ids.get(provider)
        if not ident:
            continue
        hit = cache.get((provider, ident))
        if hit is None:
            try:
                rows = query_edges(release, provider, ident)
            except Exception:
                rows = []
            hit = any(
                str(row.get("source_kind") or "").strip().lower() == "show"
                and str(row.get("target_provider") or "").strip().lower() in ANIME_ID_KEYS
                for row in rows
            )
            cache[(provider, ident)] = hit
        if hit:
            return True
    return False


def _load_show_buckets(adapter: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for media_type in ("tv", "anime"):
        try:
            rows = paged(adapter, f"media/{media_type}")
        except FloppyAuthError as exc:
            if getattr(exc, "status_code", None) not in ({400, 404} if media_type == "tv" else {400, 403, 404}):
                raise
            rows = []
        for row in rows:
            inner_raw = row.get("item")
            inner: Mapping[str, Any] = inner_raw if isinstance(inner_raw, Mapping) else {}
            typ, source, media_id, _, _ = media_parts_from_item_id(row.get("item_id"))
            source = str(inner.get("source") or source or "").strip()
            media_id = str(inner.get("media_id") or media_id or "").strip()
            if source != "tmdb" or not media_id or str(inner.get("media_type") or typ or "").strip().lower() != "tv":
                continue
            bucket = ANIME_BUCKET if str(inner.get("library_media_type") or "").strip().lower() == ANIME_BUCKET else TV_BUCKET
            if out.get(media_id) != ANIME_BUCKET:
                out[media_id] = bucket
    return out


def show_buckets(adapter: Any) -> dict[str, str]:
    cached = getattr(adapter, "_floppy_show_buckets", None)
    if isinstance(cached, dict):
        return cached
    loaded = _load_show_buckets(adapter)
    try:
        setattr(adapter, "_floppy_show_buckets", loaded)
    except Exception:
        pass
    return loaded


def show_bucket(adapter: Any, tmdb_id: Any) -> str | None:
    key = str(tmdb_id or "").strip()
    return show_buckets(adapter).get(key) if key else None


def write_bucket(adapter: Any, tmdb_id: Any, item: Mapping[str, Any] | None = None) -> str:
    key = str(tmdb_id or "").strip()
    if not key:
        return ""
    buckets = show_buckets(adapter)
    existing = buckets.get(key)
    if existing is None:
        existing = ANIME_BUCKET if anime_library_enabled(adapter) and isinstance(item, Mapping) and is_anime_item(adapter, item) else TV_BUCKET
        buckets[key] = existing
    return ANIME_BUCKET if existing == ANIME_BUCKET else ""


def bucket_params(bucket: str | None) -> dict[str, str] | None:
    return {"library_media_type": bucket} if bucket else None


def bucket_body(bucket: str | None) -> dict[str, str]:
    return {"library_media_type": bucket} if bucket else {}


def show_path(tmdb_id: Any, bucket: str | None = None) -> str:
    return f"media/{ANIME_BUCKET if bucket == ANIME_BUCKET else 'tv'}/tmdb/{tmdb_id}"


def api_request(adapter: Any, method: str, path: str, *, ok: tuple[int, ...] = (200,), **kwargs: Any) -> Any:
    client = adapter.client
    url = f"{client.api_base}/{str(path or '').strip('/')}"
    headers = dict(kwargs.pop("headers", {}) or {})
    headers.update({"Accept": "application/json", "Authorization": f"Bearer {client.api_token}", "User-Agent": http_user_agent(override_env="CW_FLOPPY_UA")})
    if method.upper() in {"POST", "PUT", "PATCH"}:
        headers.setdefault("Content-Type", "application/json")
    try:
        resp = client.session.request(method.upper(), url, headers=headers, timeout=client.timeout, verify=client.verify_ssl, **kwargs)
    finally:
        if method.upper() != "GET":
            library_written(adapter)
    status = int(getattr(resp, "status_code", 0) or 0)
    if status in (401, 403):
        raise FloppyAuthError("Floppy rejected the API token", reason="invalid_api_token", status_code=status)
    if status not in ok:
        parts: list[str] = []
        data = safe_json(resp)
        if isinstance(data, Mapping):
            for key in ("detail", "error", "errors"):
                value = data.get(key)
                if value:
                    parts.append(str(value))
        detail = " | ".join(parts)
        raise FloppyRequestError(detail or f"Floppy request failed ({status})", reason=f"http_{status}", status_code=status)
    if status == 204:
        return {}
    data = safe_json(resp)
    return data if data is not None else {}


def api_get(adapter: Any, path: str, **kwargs: Any) -> Any:
    return api_request(adapter, "GET", path, **kwargs)


def api_post(adapter: Any, path: str, **kwargs: Any) -> Any:
    return api_request(adapter, "POST", path, ok=(200, 201), **kwargs)


def api_put(adapter: Any, path: str, **kwargs: Any) -> Any:
    return api_request(adapter, "PUT", path, ok=(200, 201, 204), **kwargs)


def api_patch(adapter: Any, path: str, **kwargs: Any) -> Any:
    return api_request(adapter, "PATCH", path, ok=(200,), **kwargs)


def api_delete(adapter: Any, path: str, **kwargs: Any) -> Any:
    return api_request(adapter, "DELETE", path, ok=(200, 202, 204, 404), **kwargs)


def _page_signature(rows: list[Any]) -> str:
    parts: list[str] = []
    for row in rows:
        if not isinstance(row, Mapping):
            parts.append("")
            continue
        parts.append("|".join(str(row.get(k) or "") for k in ("item_id", "consumption_id", "id", "media_id", "end_date")))
    return "\n".join(parts)


def _total_of(data: Mapping[str, Any]) -> int | None:
    pagination = data.get("pagination")
    raw = data.get("count") if data.get("count") is not None else (pagination.get("total") if isinstance(pagination, Mapping) else None)
    try:
        return int(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None


def _state_dir() -> Path:
    return cw_state_dir() if STATE_DIR is None else STATE_DIR


def _cache_owner(adapter: Any) -> str | None:
    client = getattr(adapter, "client", None)
    token = str(getattr(client, "api_token", "") or "")
    if not token:
        return None
    return hashlib.sha256(f"{getattr(client, 'api_base', '')}|{token}".encode()).hexdigest()[:24]


def _cache_file(owner: str, name: str) -> Path:
    return _state_dir() / f"floppy.cache.{owner}.{name}"


def _cache_key(path: str, params: Mapping[str, Any] | None) -> str | None:
    clean = str(path or "").strip("/")
    if clean not in CACHED_LISTS and not CACHED_HISTORY.match(clean):
        return None
    query = sorted((str(k), str(v)) for k, v in dict(params or {}).items() if k not in {"limit", "offset"} and v is not None)
    return json.dumps([clean, query], separators=(",", ":"))


def library_written(adapter: Any) -> None:
    try:
        setattr(adapter, "_floppy_cache_stamp", "")
    except Exception:
        pass
    owner = _cache_owner(adapter)
    if owner is None:
        return
    try:
        stamp = _cache_file(owner, "stamp")
        stamp.parent.mkdir(parents=True, exist_ok=True)
        tmp = _cache_file(owner, "stamp.tmp")
        tmp.write_text(uuid.uuid4().hex, "utf-8")
        os.replace(tmp, stamp)
    except OSError:
        try:
            for entry in _state_dir().glob(f"floppy.cache.{owner}.*.json"):
                entry.unlink(missing_ok=True)
        except OSError:
            pass


def _cache_stamp(adapter: Any, owner: str) -> str:
    memo = getattr(adapter, "_floppy_cache_stamp", None)
    if isinstance(memo, str):
        return memo
    stamp = ""
    try:
        data = api_get(adapter, "library/activity")
        activity = str(data.get("last_activity") or "") if isinstance(data, Mapping) else ""
        if activity:
            try:
                nonce = _cache_file(owner, "stamp").read_text("utf-8").strip()
            except OSError:
                nonce = ""
            stamp = f"{activity}|{nonce}"
    except FloppyRequestError:
        stamp = ""
    try:
        setattr(adapter, "_floppy_cache_stamp", stamp)
    except Exception:
        pass
    return stamp


def _cached_row(row: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(row)
    inner = row.get("item")
    if isinstance(inner, Mapping):
        out["item"] = {key: inner[key] for key in CACHED_ITEM_FIELDS if key in inner}
    return out


def _cache_load(file: Path, key: str, stamp: str) -> list[Mapping[str, Any]] | None:
    try:
        data = json.loads(file.read_text("utf-8"))
    except Exception:
        return None
    if (not isinstance(data, dict) or data.get("schema") != CACHE_SCHEMA or data.get("key") != key or data.get("stamp") != stamp
            or not isinstance(data.get("rows"), list) or not all(isinstance(row, dict) for row in data["rows"])):
        return None
    return data["rows"]


def _cache_save(file: Path, key: str, stamp: str, rows: list[Mapping[str, Any]]) -> None:
    try:
        file.parent.mkdir(parents=True, exist_ok=True)
        tmp = file.with_name(f"{file.name}.tmp")
        tmp.write_text(json.dumps({"schema": CACHE_SCHEMA, "key": key, "stamp": stamp, "rows": rows}, ensure_ascii=False, separators=(",", ":")), "utf-8")
        os.replace(tmp, file)
    except Exception:
        pass


def paged(adapter: Any, path: str, *, params: Mapping[str, Any] | None = None, require_total: bool = True,
          require_envelope: bool = False) -> list[Mapping[str, Any]]:
    key = _cache_key(path, params) if require_total else None
    owner = _cache_owner(adapter) if key and not capture_mode.active("FLOPPY") else None
    if not key or owner is None:
        return _read_pages(adapter, path, params=params, require_total=require_total, require_envelope=require_envelope)
    stamp = _cache_stamp(adapter, owner)
    if not stamp:
        return _read_pages(adapter, path, params=params, require_total=require_total, require_envelope=require_envelope)
    file = _cache_file(owner, f"{hashlib.sha256(key.encode()).hexdigest()[:24]}.json")
    hit = _cache_load(file, key, stamp)
    if hit is not None:
        return hit
    rows: list[Mapping[str, Any]] = [_cached_row(row) for row in _read_pages(adapter, path, params=params, require_total=require_total, require_envelope=require_envelope)]
    if getattr(adapter, "_floppy_cache_stamp", None) == stamp:
        _cache_save(file, key, stamp, rows)
    return rows


def _read_pages(adapter: Any, path: str, *, params: Mapping[str, Any] | None = None, require_total: bool = True,
                require_envelope: bool = False) -> list[Mapping[str, Any]]:
    out: list[Mapping[str, Any]] = []
    base = dict(params or {})
    limit = max(1, min(PAGE_SIZE, int(base.pop("limit", PAGE_SIZE) or PAGE_SIZE)))
    offset = max(0, int(base.pop("offset", 0) or 0))
    seen: set[bytes] = set()
    total: int | None = None
    while True:
        raise_if_cancelled()
        data = api_get(adapter, path, params={**base, "limit": limit, "offset": offset})
        enveloped = isinstance(data, Mapping)
        rows = data.get("results") if enveloped else data
        if not isinstance(rows, list):
            raise RuntimeError(f"floppy_invalid_response:{path}")
        if require_envelope and (not enveloped or any(not isinstance(row, Mapping) for row in rows)):
            raise RuntimeError(f"floppy_invalid_response:{path}")
        if enveloped:
            page_total = _total_of(data)
            if require_total and page_total is None:
                raise RuntimeError(f"floppy_missing_total:{path}")
            if total is not None and page_total is not None and page_total != total:
                raise RuntimeError(f"floppy_total_changed:{path}:{total}->{page_total}")
            total = page_total if page_total is not None else total
        if not rows:
            break
        before = len(out)
        out.extend(row for row in rows if isinstance(row, Mapping))
        if not enveloped:
            break
        signature = hashlib.sha256(_page_signature(rows).encode()).digest()
        if signature in seen:
            if require_total:
                raise RuntimeError(f"floppy_repeated_page:{path}")
            del out[before:]
            break
        seen.add(signature)
        offset += len(rows)
        if total is None and len(rows) < limit:
            break
        if total is not None and offset >= total:
            break
    if require_total and total is not None and len(out) != total:
        raise RuntimeError(f"floppy_incomplete_read:{path}:{len(out)}/{total}")
    return out


def media_parts_from_item_id(value: Any) -> tuple[str | None, str | None, str | None, int | None, int | None]:
    parts = [p for p in str(value or "").strip("/").split("/") if p]
    if len(parts) < 3:
        return None, None, None, None, None
    typ, source, media_id = parts[0], parts[1], parts[2]
    season = episode = None
    if len(parts) >= 5:
        try:
            season = int(parts[3])
            episode = int(parts[4])
        except Exception:
            season = episode = None
    return typ, source, media_id, season, episode


def reset_layout_cache() -> None:
    _LAYOUT_CACHE.clear()
    _SEASONS_CACHE.clear()


def _row_episode_number(row: Mapping[str, Any]) -> int | None:
    for key in ("episode_number", "number", "episode"):
        number = int_or_none(row.get(key))
        if number is not None and number > 0:
            return number
    _, _, _, _, episode = media_parts_from_item_id(row.get("item_id"))
    return episode if isinstance(episode, int) and episode > 0 else None


def _season_episodes(adapter: Any, tmdb_id: str, season: int) -> list[int]:
    try:
        rows = paged(adapter, f"media/tv/tmdb/{tmdb_id}/{season}/episodes")
    except FloppyAuthError as exc:
        if exc.status_code != 404:
            raise
        return []
    numbers = {n for n in (_row_episode_number(row) for row in rows) if n}
    return sorted(numbers)


def _row_season_number(row: Any) -> int | None:
    if not isinstance(row, Mapping):
        return None
    item = row.get("item")
    number = int_or_none((item if isinstance(item, Mapping) else row).get("season_number"))
    return number if number is not None and number >= 0 else None


def show_seasons(adapter: Any, tmdb_id: Any) -> set[int] | None:
    key = str(tmdb_id or "").strip()
    if not key:
        return None
    if key in _SEASONS_CACHE:
        return _SEASONS_CACHE[key]
    try:
        data = api_get(adapter, f"media/tv/tmdb/{key}")
    except FloppyAuthError as exc:
        if exc.status_code != 404:
            raise
        return None
    found: set[int] = set()
    if isinstance(data, Mapping):
        related = data.get("related")
        rows = related.get("seasons") if isinstance(related, Mapping) else None
        if isinstance(rows, list):
            found = {n for n in (_row_season_number(row) for row in rows) if n is not None}
        details = data.get("details")
        count = int_or_none(details.get("seasons")) if isinstance(details, Mapping) else None
        if not any(n > 0 for n in found) and count is not None and count > 0:
            found |= set(range(1, count + 1))
    seasons = found if any(n > 0 for n in found) else None
    _SEASONS_CACHE[key] = seasons
    return seasons


def show_layout(adapter: Any, tmdb_id: str) -> list[tuple[int, int]]:
    key = str(tmdb_id or "").strip()
    if not key:
        return []
    cached = _LAYOUT_CACHE.get(key)
    if cached is not None:
        return cached
    layout: list[tuple[int, int]] = []
    seasons = show_seasons(adapter, key)
    if seasons:
        for season in sorted(n for n in seasons if n > 0):
            layout.extend((season, number) for number in _season_episodes(adapter, key, season))
        _LAYOUT_CACHE[key] = layout
        return layout
    empty = 0
    for season in page_numbers():
        numbers = _season_episodes(adapter, key, season)
        if not numbers:
            empty += 1
            if empty >= MAX_EMPTY_SEASONS:
                break
            continue
        empty = 0
        layout.extend((season, number) for number in numbers)
    _LAYOUT_CACHE[key] = layout
    return layout


def absolute_to_coord(layout: list[tuple[int, int]], absolute: int) -> tuple[int, int] | None:
    if not layout or absolute is None or absolute <= 0 or absolute > len(layout):
        return None
    return layout[absolute - 1]


def has_coord(layout: list[tuple[int, int]], season: int, episode: int) -> bool:
    try:
        return (int(season), int(episode)) in layout
    except Exception:
        return False


def floppy_type_for_item(item: Mapping[str, Any]) -> str | None:
    typ = str(item.get("type") or id_minimal(item).get("type") or "").strip().lower()
    if typ == "movie":
        return "movie"
    if typ in {"show", "series", "tv"}:
        return "tv"
    if typ == "episode":
        return "episode"
    return None


def tmdb_id_for_item(item: Mapping[str, Any], *, episode_show: bool = False) -> str | None:
    src = item.get("show_ids") if episode_show and isinstance(item.get("show_ids"), Mapping) else item
    ids = ids_from(src if isinstance(src, Mapping) else item)
    val = str(ids.get("tmdb") or "").strip()
    return val or None


def _tmdb_metadata_provider(adapter: Any) -> Any | None:
    cached = getattr(adapter, "_floppy_tmdb_provider", None)
    if cached is not None:
        return cached
    cfg = getattr(adapter, "config", None) or getattr(adapter, "raw_cfg", None) or {}
    if not isinstance(cfg, Mapping):
        return None
    tmdb_raw = cfg.get("tmdb")
    metadata_raw = cfg.get("metadata")
    tmdb: Mapping[str, Any] = tmdb_raw if isinstance(tmdb_raw, Mapping) else {}
    metadata: Mapping[str, Any] = metadata_raw if isinstance(metadata_raw, Mapping) else {}
    if not str(tmdb.get("api_key") or metadata.get("tmdb_api_key") or "").strip():
        return None
    try:
        from providers.metadata._meta_TMDB import TmdbProvider

        provider = TmdbProvider(lambda: dict(cfg), lambda _cfg: None)
        setattr(adapter, "_floppy_tmdb_provider", provider)
        return provider
    except Exception:
        return None


def _metadata_lookup_ids(item: Mapping[str, Any], *, episode_show: bool = False) -> dict[str, str]:
    show_ids = item.get("show_ids")
    if episode_show and isinstance(show_ids, Mapping):
        source = merge_ids({str(k): v for k, v in show_ids.items()}, {})
    else:
        source = merge_ids(ids_from(item), ids_from(id_minimal(item)))
        if isinstance(show_ids, Mapping):
            source = merge_ids(source, {str(k): v for k, v in show_ids.items()})
    return {key: str(source.get(key) or "").strip() for key in ("tmdb", "imdb", "tvdb") if str(source.get(key) or "").strip()}


def resolved_tmdb_id_for_item(adapter: Any, item: Mapping[str, Any], *, episode_show: bool = False) -> str | None:
    direct = tmdb_id_for_item(item, episode_show=episode_show)
    if direct:
        return direct
    lookup_ids = _metadata_lookup_ids(item, episode_show=episode_show)
    if not lookup_ids:
        return None
    provider = _tmdb_metadata_provider(adapter)
    if provider is None:
        return None
    typ = str(item.get("type") or id_minimal(item).get("type") or "").strip().lower()
    entity = "tv" if episode_show or typ in {"episode", "episodes", "season", "seasons", "show", "series", "tv"} else "movie"
    try:
        detail = provider.fetch(entity=entity, ids=lookup_ids, need={"poster": False, "backdrop": False, "ids": True})
    except Exception:
        return None
    if not isinstance(detail, Mapping) or str(detail.get("type") or entity) != entity:
        return None
    detail_ids = detail.get("ids")
    if not isinstance(detail_ids, Mapping):
        return None
    tmdb = str(detail_ids.get("tmdb") or "").strip()
    return tmdb if tmdb.isdigit() else None


def tmdb_enriched_item(adapter: Any, item: Mapping[str, Any], *, episode_show: bool = False) -> dict[str, Any]:
    out = dict(item)
    tmdb_id = resolved_tmdb_id_for_item(adapter, out, episode_show=episode_show)
    if not tmdb_id:
        return out
    if episode_show:
        show_ids_raw = out.get("show_ids")
        show_ids: Mapping[str, Any] = show_ids_raw if isinstance(show_ids_raw, Mapping) else {}
        merged = dict(show_ids)
        merged["tmdb"] = tmdb_id
        out["show_ids"] = merged
        return out
    ids_raw = out.get("ids")
    ids: Mapping[str, Any] = ids_raw if isinstance(ids_raw, Mapping) else {}
    merged = dict(ids)
    merged["tmdb"] = tmdb_id
    out["ids"] = merged
    return out


def confirmed_destination(item: Mapping[str, Any]) -> dict[str, Any]:
    return {"key": canonical_item_key(item), "item": id_minimal(item)}


def canonical_item_key(item: Mapping[str, Any]) -> str:
    return canonical_key(id_minimal(item))


def item_from_row(row: Mapping[str, Any], *, force_type: str | None = None) -> dict[str, Any] | None:
    item_id = row.get("item_id")
    typ, source, media_id, season, episode = media_parts_from_item_id(item_id)
    inner_raw = row.get("item")
    inner: Mapping[str, Any] = inner_raw if isinstance(inner_raw, Mapping) else {}
    source = str(source or inner.get("source") or row.get("source") or "").strip()
    media_id = str(row.get("media_id") or media_id or inner.get("media_id") or "").strip()
    typ = str(force_type or row.get("media_type") or typ or inner.get("media_type") or "").strip().lower()
    if source != "tmdb" or not media_id:
        return None
    inner_ids_raw = inner.get("ids")
    inner_ids = coalesce_ids(inner_ids_raw) if isinstance(inner_ids_raw, Mapping) else {}
    if typ == "episode" or (season is not None and episode is not None):
        if season is None or episode is None:
            return None
        out = {"type": "episode", "show_ids": {"tmdb": media_id}, "season": season, "episode": episode}
    elif typ in {"tv", "show", "series"}:
        out: dict[str, Any] = {"type": "show", "ids": {**inner_ids, "tmdb": media_id}}
    elif typ == "movie":
        out = {"type": "movie", "ids": {**inner_ids, "tmdb": media_id}}
    else:
        return None
    title = str(row.get("title") or inner.get("title") or "").strip()
    if title:
        out["title"] = title
    image = str(row.get("image") or inner.get("image") or "").strip()
    if image:
        out["poster"] = image
    return out


def ensure_media(adapter: Any, media_type: str, tmdb_id: str, *, payload: Mapping[str, Any] | None = None, bucket: str | None = None) -> None:
    track_media(adapter, media_type, tmdb_id, payload=payload, bucket=bucket)


def track_media(adapter: Any, media_type: str, tmdb_id: str, *, payload: Mapping[str, Any] | None = None, patch_payload: Mapping[str, Any] | None = None, bucket: str | None = None) -> None:
    body = {"source": "tmdb", "media_id": str(tmdb_id)}
    body.update({k: v for k, v in dict(payload or {}).items() if v is not None})
    anime = media_type == "tv" and bucket == ANIME_BUCKET
    if anime:
        body.update(bucket_body(bucket))
    try:
        api_post(adapter, f"media/{media_type}", json=body)
        return
    except FloppyAuthError as exc:
        if getattr(exc, "status_code", None) not in {400, 409}:
            raise
        post_exc = exc
    try:
        patch_body = payload if patch_payload is None else patch_payload
        patch_path = show_path(tmdb_id, bucket) if anime else f"media/{media_type}/tmdb/{tmdb_id}"
        api_patch(adapter, patch_path, json={k: v for k, v in dict(patch_body or {}).items() if v is not None})
    except FloppyAuthError as exc:
        if getattr(exc, "status_code", None) == 404:
            raise post_exc
        raise


def unresolved(item: Mapping[str, Any], reason: str) -> dict[str, Any]:
    return {"status": "unresolved", "reason": reason, "item": id_minimal(item), "canonical_key": canonical_item_key(item)}


def failure_reason(exc: Exception) -> str:
    status = getattr(exc, "status_code", None)
    reason = f"floppy_http_{status}" if status else str(getattr(exc, "reason", "") or "floppy_error")
    detail = str(exc or "").strip().replace("\n", " ")
    return f"{reason}:{detail[:160]}" if detail else reason


def rating_number(value: Any) -> float | None:
    try:
        number = float(str(value).strip())
    except Exception:
        return None
    if 10 < number <= 100:
        number /= 10.0
    if not 0.0 <= number <= 10.0:
        return None
    return round(max(0.0, min(10.0, number)), 1)
