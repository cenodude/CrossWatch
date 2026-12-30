# /providers/sync/_tmdb_lookup.py
# TMDb id lookup for items written to TMDb-only destinations
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import threading
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

_PROVIDER_ATTR = "_cw_tmdb_lookup_provider"
_SHOW_SCOPED = {"episode", "episodes", "season", "seasons"}
_SHOW_TYPES = {"show", "shows", "series", "tv"}
_LINKS_FILE = "tmdb_imdb_links.json"
_LINKS_LOCK = threading.Lock()


class TmdbLookupUnavailable(RuntimeError):
    pass


def _links_path() -> Path:
    from cw_platform.config_base import state_dir

    return state_dir() / _LINKS_FILE


def _load_links(*, strict: bool = False) -> dict[str, str] | None:
    fallback = None if strict else {}
    try:
        data = json.loads(_links_path().read_text("utf-8") or "{}")
    except FileNotFoundError:
        return {}
    except Exception:
        return fallback
    if not isinstance(data, dict):
        return fallback
    return {str(k): str(v) for k, v in data.items() if isinstance(v, str)}


def _remember_link(entity: str, tmdb: str, imdb: str) -> bool:
    key = f"{entity}:{tmdb}"
    with _LINKS_LOCK:
        links = _load_links(strict=True)
        if links is None:
            return False
        if key in links:
            return links[key] == imdb
        links[key] = imdb
        try:
            path = _links_path()
            tmp = path.with_name(f"{path.name}.tmp")
            tmp.write_text(json.dumps(links, sort_keys=True), "utf-8")
            os.replace(tmp, path)
        except Exception:
            return False
        return (_load_links() or {}).get(key) == imdb


def tmdb_provider(adapter: Any) -> Any | None:
    cached = getattr(adapter, _PROVIDER_ATTR, None)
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
        setattr(adapter, _PROVIDER_ATTR, provider)
        return provider
    except Exception:
        return None


def tmdb_id_for(adapter: Any, ids: Mapping[str, Any] | None, entity: str) -> str:
    ids = ids if isinstance(ids, Mapping) else {}
    tmdb = str(ids.get("tmdb") or "").strip()
    if tmdb.isdigit():
        return tmdb
    provider = tmdb_provider(adapter)
    if provider is None:
        return ""
    imdb = str(ids.get("imdb") or "").strip().lower()
    tvdb = str(ids.get("tvdb") or "").strip()
    lookups: list[tuple[str, str]] = []
    if imdb.startswith("tt") and imdb[2:].isdigit():
        lookups.append(("find_imdb", imdb))
    if tvdb.isdigit():
        lookups.append(("find_tvdb", tvdb))
    failed: Exception | None = None
    for name, value in lookups:
        find = getattr(provider, name, None)
        if not callable(find):
            continue
        try:
            found = find(value, entity)
        except Exception as exc:
            failed = exc
            continue
        tmdb = str(found.get("tmdb") or "").strip() if isinstance(found, Mapping) else ""
        if tmdb.isdigit():
            return tmdb
    if failed is not None:
        raise TmdbLookupUnavailable("tmdb_lookup_unavailable") from failed
    return ""


def _target(item: Mapping[str, Any]) -> tuple[str, str]:
    typ = str(item.get("type") or "").strip().lower()
    if typ in _SHOW_SCOPED:
        return "show_ids", "tv"
    if typ in _SHOW_TYPES:
        return "ids", "tv"
    return "ids", "movie"


def tmdb_resolver(adapter: Any) -> Callable[[Mapping[str, Any]], Mapping[str, Any]]:
    found_ids: dict[tuple[str, str], str] = {}
    state = {"failed": False}

    def lookup(imdb: str, entity: str) -> str:
        memo = (entity, imdb)
        if memo in found_ids:
            return found_ids[memo]
        if state["failed"]:
            return ""
        find = getattr(tmdb_provider(adapter), "find_imdb", None)
        if not callable(find):
            state["failed"] = True
            return ""
        try:
            found = find(imdb, entity)
        except Exception:
            state["failed"] = True
            return ""
        tmdb = str(found.get("tmdb") or "").strip() if isinstance(found, Mapping) else ""
        found_ids[memo] = tmdb if tmdb.isdigit() and _remember_link(entity, tmdb, imdb) else ""
        return found_ids[memo]

    def resolve(item: Mapping[str, Any]) -> Mapping[str, Any]:
        field, entity = _target(item)
        raw = item.get(field)
        ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
        if str(ids.get("tmdb") or "").strip():
            return item
        imdb = str(ids.get("imdb") or "").strip().lower()
        if not imdb.startswith("tt") or not imdb[2:].isdigit():
            return item
        tmdb = lookup(imdb, entity)
        if not tmdb:
            return item
        out = dict(item)
        out[field] = {**ids, "tmdb": tmdb}
        return out

    return resolve


def tmdb_runtime(adapter: Any) -> Callable[..., int | None]:
    seen: dict[tuple[str, int, int | None], dict[int, int]] = {}
    state = {"failed": False}

    def _ms(minutes: Any) -> int:
        return minutes * 60_000 if type(minutes) is int and minutes > 0 else 0

    def _read(entity: str, tmdb: int, season: int | None) -> dict[int, int]:
        lookup = getattr(tmdb_provider(adapter), "lookup", None)
        if not callable(lookup):
            state["failed"] = True
            return {}
        try:
            data = lookup(entity, tmdb, season=season).data
        except ValueError:
            return {}
        except Exception as exc:
            state["failed"] = getattr(getattr(exc, "response", None), "status_code", None) != 404
            return {}
        if season is None:
            return {0: _ms(data.get("runtime"))}
        return {row["episode_number"]: _ms(row.get("runtime")) for row in data["episodes"]}

    def runtime(entity: str, tmdb: Any, season: Any = None, episode: Any = None) -> int | None:
        try:
            wanted, part = int(tmdb), None if entity == "movie" else int(season)
            row = 0 if part is None else int(episode)
        except (TypeError, ValueError):
            return None
        memo = (entity, wanted, part)
        if memo not in seen:
            if state["failed"]:
                return None
            seen[memo] = _read(*memo)
        return seen[memo].get(row) or None

    return runtime


def with_known_imdb(item: Mapping[str, Any], links: Mapping[str, str]) -> Mapping[str, Any]:
    field, entity = _target(item)
    raw = item.get(field)
    ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    tmdb = str(ids.get("tmdb") or "").strip()
    if not tmdb or str(ids.get("imdb") or "").strip():
        return item
    imdb = links.get(f"{entity}:{tmdb}")
    if not imdb:
        return item
    out = dict(item)
    out[field] = {**ids, "imdb": imdb}
    return out


def restore_imdb(index: Mapping[str, Any]) -> dict[str, Any]:
    links = (_load_links() or {}) if index else {}
    if not links:
        return dict(index or {})
    return {k: with_known_imdb(v, links) if isinstance(v, Mapping) else v for k, v in index.items()}
