# /api/metaAPI.py
# CrossWatch - Metadata API for media information
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

import requests
from fastapi import APIRouter, Body, Path as FPath, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
)
from pydantic import BaseModel

from cw_platform.config_base import CONFIG, load_config, save_config
from cw_platform.metadata_cache import (
    configured_metadata_locale,
    merge_metadata_cache_payload,
    metadata_cache_path,
    prune_metadata_cache,
    read_metadata_cache,
    read_resolution_cache,
    read_resolution_index,
    resolution_cache_key,
    write_metadata_cache,
    write_resolution_cache,
    write_resolution_index,
)
from cw_platform.orchestrator._state_store import StateStore
from services import artwork_choices as _artwork

try:
    from providers.metadata._meta_FANART import TTL_MISSING as _FANART_TTL_MISSING
except Exception:
    _FANART_TTL_MISSING = 7 * 86400

try:
    from _logging import log as cw_log
except Exception:  # pragma: no cover
    def cw_log(
        message: str,
        *,
        level: str = "INFO",
        module: str = "META",
        extra: dict[str, Any] | None = None,
    ) -> None:
        return

router = APIRouter(tags=["metadata"])
LOG = logging.getLogger(__name__)
_SAFE_CACHE_PART_RE = re.compile(r"[^a-zA-Z0-9._-]+")


def _runtime_debug_enabled() -> bool:
    try:
        cfg = load_config() or {}
        return bool((cfg.get("runtime") or {}).get("debug"))
    except Exception:
        return False


def _meta_debug(event: str, **fields: Any) -> None:
    if not _runtime_debug_enabled():
        return
    clean = {
        str(k): v
        for k, v in fields.items()
        if v not in (None, "", [], {})
    }
    suffix = " ".join(f"{k}={v}" for k, v in clean.items())
    msg = event if not suffix else f"{event} {suffix}"
    cw_log(msg, level="debug", module="META", extra=clean or None)


def _debug_caller(request: Request | None) -> str | None:
    if request is None:
        return None
    try:
        referer = str(request.headers.get("referer") or "").strip()
        if referer:
            return referer.rsplit("/", 1)[-1] or referer
    except Exception:
        pass
    return str(getattr(request.url, "path", "") or "").strip() or None

try:
    from providers.metadata.registry import (
        metadata_providers_html,
        metadata_providers_manifests,
    )
except Exception:
    metadata_providers_html = (
        lambda: "<div class='sub'>No metadata providers found.</div>"
    )
    metadata_providers_manifests = lambda: []


def _env() -> tuple[Any | None, Path, Callable[..., Any]]:
    try:
        import crosswatch as CW

        return CW._METADATA, Path(CW.CACHE_DIR or "./.cache"), CW._load_state
    except Exception:
        return None, Path("./.cache"), (lambda: {})


def _norm_media_type(x: str | None) -> str:
    t = (x or "").strip().lower()
    if t in {"tv", "show", "shows", "series", "season", "episode"}:
        return "show"
    if t in {"movie", "movies", "film", "films"}:
        return "movie"
    return "movie"


def _shorten(txt: str, limit: int = 280) -> str:
    if not txt or len(txt) <= limit:
        return txt or ""
    cut = txt[:limit].rsplit(" ", 1)[0].rstrip(",.;:!-–—")
    return f"{cut}…"


def _meta_cache_enabled() -> bool:
    try:
        md = (load_config() or {}).get("metadata") or {}
        return bool(md.get("meta_cache_enable", True))
    except Exception:
        return True


def _meta_cache_dir() -> Path:
    _, base, _ = _env()
    d = base / "meta"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _safe_cache_part(value: Any, *, default: str = "x") -> str:
    txt = _SAFE_CACHE_PART_RE.sub("_", str(value or "").strip())
    txt = txt.strip("._-")
    return txt or default


def _safe_cache_digest_stem(prefix: str, *parts: Any) -> str:
    safe_prefix = _safe_cache_part(prefix, default="cache")
    payload = "\x1f".join(_safe_cache_part(part) for part in parts)
    digest = hashlib.sha256(payload.encode("utf-8", errors="ignore")).hexdigest()
    return f"{safe_prefix}_{digest}"


def _cache_base_path(cache_root: Path, stem: str) -> Path:
    safe_stem = _safe_cache_part(stem, default="cache")
    return _ensure_under_root(cache_root, cache_root / safe_stem)


_CACHE_FILE_SUFFIXES = (".jpg", ".jpeg", ".png", ".webp", ".json")


def _cache_matches(cache_root: Path, stem: str) -> list[Path]:
    safe_stem = _safe_cache_part(stem, default="cache")
    try:
        return [p for p in (cache_root / f"{safe_stem}{suffix}" for suffix in _CACHE_FILE_SUFFIXES) if p.is_file()]
    except Exception:
        return []


def _meta_cache_path(entity: str, tmdb_id: str | int, locale: str | None) -> Path:
    return metadata_cache_path(_meta_cache_dir(), entity, tmdb_id, locale)


def _cfg_ui_locale() -> str | None:
    try:
        cfg = load_config() or {}
        return configured_metadata_locale(cfg)
    except Exception:
        return None


def _lang_from_locale(locale: str | None) -> str | None:
    loc = (locale or "").strip()
    if not loc:
        return None
    return (loc.split("-", 1)[0] or "").lower() or None


def _img_lang(img: dict[str, Any]) -> str | None:
    for k in ("lang", "iso_639_1", "language", "locale"):
        v = img.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip().lower()
    return None


def _locale_tag(locale: str | None) -> str:
    return (locale or "any").strip().replace("/", "_").replace(":", "_") or "any"

def _tmdb_include_image_language(locale: str | None) -> str:
    base = _lang_from_locale(locale) or "en"
    parts: list[str] = []
    for p in (base, "en", "null"):
        if p and p not in parts:
            parts.append(p)
    return ",".join(parts)


def _tmdb_retry_policy() -> tuple[int, float, float]:
    try:
        md = (load_config() or {}).get("metadata") or {}
        max_retries = int(md.get("backoff_max_retries", 4))
        base_s = int(md.get("backoff_base_ms", 500)) / 1000.0
        max_s = int(md.get("backoff_max_ms", 4000)) / 1000.0
    except Exception:
        return 4, 0.5, 4.0
    return max(0, max_retries), max(0.05, base_s), max(0.1, max_s)


def _tmdb_get_json(
    url: str,
    params: dict[str, Any] | None = None,
    *,
    timeout: float = 20.0,
    max_retries: int | None = None,
) -> Any | None:
    from providers.metadata._meta_TMDB import TmdbProvider

    query = dict(params or {})
    api_key = str(query.pop("api_key", "") or "").strip()
    retries, base_s, max_s = _tmdb_retry_policy()
    cfg = {
        "tmdb": {"api_key": api_key},
        "metadata": {"backoff_max_retries": retries, "backoff_base_ms": int(base_s * 1000), "backoff_max_ms": int(max_s * 1000)},
    }
    try:
        return TmdbProvider(lambda: cfg, lambda _: None).get_response(url, query, quiet_404=True, timeout=timeout, max_retries=max_retries).data
    except Exception:
        return None


def _tmdb_fetch_posters(api_key: str, typ: str, tmdb_id: str, locale: str | None) -> list[dict[str, Any]]:
    kind = "movie" if typ == "movie" else "tv"
    url = f"https://api.themoviedb.org/3/{kind}/{tmdb_id}/images"
    params = {"api_key": api_key, "include_image_language": _tmdb_include_image_language(locale)}
    data = _tmdb_get_json(url, params)
    posters = data.get("posters") if isinstance(data, dict) else None
    if not isinstance(posters, list):
        return []
    out: list[dict[str, Any]] = []
    for p in posters:
        if not isinstance(p, dict):
            continue
        fp = p.get("file_path")
        if not fp:
            continue
        out.append(
            {
                "path": fp,
                "url": f"https://image.tmdb.org/t/p/original{fp}",
                "iso_639_1": p.get("iso_639_1") or "",
                "vote_average": p.get("vote_average") or 0,
                "vote_count": p.get("vote_count") or 0,
            }
        )
    return out


def _tmdb_fetch_episode_stills(
    api_key: str,
    show_tmdb_id: str | int,
    season: int,
    episode: int,
) -> list[dict[str, Any]]:
    url = f"https://api.themoviedb.org/3/tv/{show_tmdb_id}/season/{season}/episode/{episode}/images"
    data = _tmdb_get_json(url, {"api_key": api_key})
    stills = data.get("stills") if isinstance(data, dict) else None
    if not isinstance(stills, list):
        return []
    out: list[dict[str, Any]] = []
    for img in stills:
        if not isinstance(img, dict):
            continue
        fp = img.get("file_path")
        if not fp:
            continue
        out.append(
            {
                "path": fp,
                "url": f"https://image.tmdb.org/t/p/original{fp}",
                "vote_average": img.get("vote_average") or 0,
                "vote_count": img.get("vote_count") or 0,
            }
        )
    return out


_TMDB_SIZED_URL_RE = re.compile(r"^(https://image\.tmdb\.org/t/p/)(w\d{1,4}|original)(/[^?#]+)$")


def _tmdb_size_url(img: dict[str, Any], size_tag: str) -> str | None:
    path = img.get("path") or img.get("file_path")
    if path:
        return f"https://image.tmdb.org/t/p/{size_tag}{path}"
    url = img.get("url") or ""
    sized = _TMDB_SIZED_URL_RE.fullmatch(url)
    if sized:
        return f"{sized.group(1)}{size_tag}{sized.group(3)}"
    return url or None


def _tmdb_url_size_mismatch(url: Any, size_tag: str) -> bool:
    sized = _TMDB_SIZED_URL_RE.fullmatch(str(url or ""))
    return bool(sized) and sized.group(2) != size_tag

_TMBD_SIZE_RE = re.compile(r"^w\d{1,4}$", re.IGNORECASE)

def _sanitize_tmdb_size(size: str | None, *, default: str = "w342") -> str:
    s = (size or "").strip()
    if not s:
        return default
    s = s.lower()
    if s == "original":
        return "original"
    if _TMBD_SIZE_RE.fullmatch(s):
        try:
            n = int(s[1:])
        except Exception:
            raise ValueError("Invalid size")
        if 1 <= n <= 2000:
            return f"w{n}"
    raise ValueError("Invalid size")

def _ensure_under_root(root: Path, p: Path) -> Path:
    root_r = root.resolve()
    p_r = p.resolve()
    try:
        p_r.relative_to(root_r)
    except Exception:
        raise ValueError("Invalid path")
    return p_r


def _safe_tmdb_art_response_path(cache_dir: Path | str, path: Path | str) -> str:
    cache_root = os.path.realpath(os.fspath(_cache_subdir(cache_dir, "art")))
    candidate = os.path.realpath(os.fspath(path))
    placeholder = os.path.realpath(os.fspath(_placeholder_poster()))

    root_prefix = cache_root.rstrip(os.sep) + os.sep
    allowed = candidate == placeholder
    if not allowed and candidate.startswith(root_prefix):
        try:
            allowed = os.path.commonpath([cache_root, candidate]) == cache_root
        except ValueError:
            allowed = False

    root_cmp = os.path.normcase(cache_root)
    candidate_cmp = os.path.normcase(candidate)
    placeholder_cmp = os.path.normcase(placeholder)
    root_prefix_cmp = root_cmp.rstrip(os.sep) + os.sep
    if not allowed and (
        candidate_cmp == placeholder_cmp or candidate_cmp.startswith(root_prefix_cmp)
    ):
        try:
            allowed = candidate_cmp == placeholder_cmp or os.path.commonpath(
                [root_cmp, candidate_cmp]
            ) == root_cmp
        except ValueError:
            allowed = False
    if not allowed:
        raise ValueError("Invalid art path")
    return candidate


def _cache_subdir(cache_dir: Path | str, name: str) -> Path:
    base = Path(cache_dir).resolve()
    base.mkdir(parents=True, exist_ok=True)
    child = (base / _safe_cache_part(name, default="cache")).resolve()
    return _ensure_under_root(base, child)


def _read_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _write_json(path: Path, data: dict[str, Any]) -> None:
    try:
        path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    except Exception:
        return


def _pick_best_image(imgs: list[dict[str, Any]], locale: str | None, *, kind: str = "poster") -> dict[str, Any] | None:
    if not imgs:
        return None
    pref = _lang_from_locale(locale)
    best: dict[str, Any] | None = None
    best_key: tuple[int, float, int] = (-10**9, float(-10**9), -10**9)
    for i, img in enumerate(imgs):
        if not isinstance(img, dict) or not img.get("url"):
            continue
        if kind == "backdrop":
            try:
                width = float(img.get("w") or img.get("width") or 0)
                height = float(img.get("h") or img.get("height") or 0)
            except (TypeError, ValueError):
                width = height = 0
            if width > 0 and height > 0 and width <= height:
                continue
        lang = _img_lang(img)
        score = 0
        if lang:
            score += 10
        else:
            score -= 5
        if pref and lang and lang.startswith(pref):
            score += 50
        if lang in {"en", "en-us", "en-gb"}:
            score += 30
        if kind == "backdrop" and not lang:
            score = 100
        vscore = 0.0
        for k in ("score", "vote_average", "vote", "rating"):
            raw = img.get(k)
            if raw is None:
                continue
            if isinstance(raw, (int, float)):
                vscore = float(raw)
                break
            if isinstance(raw, str):
                txt = raw.strip()
                if not txt:
                    continue
                try:
                    vscore = float(txt)
                    break
                except ValueError:
                    continue
        key = (score, vscore, -i)

        if key > best_key:
            best_key = key
            best = img
    return best

def _need_satisfied(meta: dict[str, Any], need: dict[str, Any] | None) -> bool:
    if not need:
        return True
    if not isinstance(meta, dict):
        return False

    optional_fields = {
        "tagline",
        "runtime_minutes",
        "score",
        "certification",
        "ids",
    }

    def has_img(k: str) -> bool:
        return bool(((meta.get("images") or {}).get(k) or []))

    def has_nested(k: str) -> bool:
        det = meta.get("detail") or {}
        if k == "genres":
            return bool(meta.get("genres") or det.get("genres"))
        if k == "release":
            return bool(
                meta.get("release")
                or det.get("release_date")
                or det.get("first_air_date")
            )
        if k == "title":
            return bool(
                meta.get("title") or det.get("title") or det.get("name")
            )
        if k == "year":
            return bool(
                meta.get("year")
                or det.get("year")
                or det.get("release_year")
                or det.get("first_air_year")
            )
        if k == "videos":
            return "videos" in meta
        if k in {"credits", "recommendations"}:
            return k in meta
        if k == "collection":
            return "belongs_to_collection" in det or str(meta.get("type") or "").lower() in {"tv", "show"}
        if k == "seasons":
            return "seasons" in det or str(meta.get("type") or "").lower() == "movie"
        if k == "vote_count":
            return "vote_count" in meta or "vote_count" in det
        if k == "series_info":
            return all(
                field in det
                for field in (
                    "status",
                    "number_of_seasons",
                    "number_of_episodes",
                    "next_episode_to_air",
                )
            )
        return bool(meta.get(k))

    for k, v in (need or {}).items():
        if not v:
            continue
        if k in {"poster", "backdrop", "logo"}:
            if not has_img(k):
                return False
        elif k in optional_fields:
            continue
        elif not has_nested(k):
            return False
    return True


def _read_meta_cache(
    entity: str,
    tmdb_id: str | int,
    locale: str | None,
) -> dict[str, Any] | None:
    return read_metadata_cache(
        _meta_cache_dir(),
        entity,
        tmdb_id,
        locale,
        ttl_seconds=None,
    )


def _write_meta_cache(
    entity: str,
    tmdb_id: str | int,
    locale: str | None,
    payload: dict[str, Any],
) -> None:
    write_metadata_cache(_meta_cache_dir(), entity, tmdb_id, locale, payload)


def _merge_meta_cache_payload(base: dict[str, Any] | None, extra: dict[str, Any]) -> dict[str, Any]:
    return merge_metadata_cache_payload(base, extra)


def _prune_meta_cache_if_needed() -> None:
    try:
        md = (load_config() or {}).get("metadata") or {}
        cap_mb = int(md.get("meta_cache_max_mb", 0))
        prune_metadata_cache(_meta_cache_dir(), max_mb=cap_mb)
    except Exception:
        pass


def _tmdb_provider() -> Any | None:
    _METADATA, _, _ = _env()
    providers = getattr(_METADATA, "providers", None)
    if not isinstance(providers, dict):
        return None
    for name, prov in providers.items():
        if str(name).upper() == "TMDB" and hasattr(prov, "resolve_namespace"):
            return prov
    return None


def _entity_from_kind(kind: Any) -> str:
    return "movie" if str(kind or "").strip().lower() == "movie" else "show"


_RESOLVED_ENTITY_MEMO: dict[str, str] = {}
_META_CACHE_MAX_AGE = 30 * 86400


class _NoMetadataResult(RuntimeError):
    pass


def _resolve_entity(
    entity: str,
    tmdb_id: str | int,
    *,
    title: str | None = None,
    year: int | str | None = None,
    imdb_id: str | None = None,
    tvdb_id: str | int | None = None,
    locale: str | None = None,
) -> str:
    cache_dir = _meta_cache_dir()

    if not str(title or "").strip():
        indexed = read_resolution_index(cache_dir, entity, tmdb_id)
        return indexed or entity

    try:
        key = resolution_cache_key(
            tmdb_id,
            imdb_id=imdb_id,
            tvdb_id=tvdb_id,
            title=title,
            year=year,
        )
    except Exception:
        return entity

    memo = _RESOLVED_ENTITY_MEMO.get(key)
    if memo is not None:
        return memo

    record = read_resolution_cache(cache_dir, key)
    if isinstance(record, dict):
        if str(record.get("status") or "") == "resolved":
            resolved = _entity_from_kind(record.get("resolved_type"))
            _RESOLVED_ENTITY_MEMO[key] = resolved
            _meta_debug(
                "resolution_cache_hit",
                tmdb_id=tmdb_id,
                requested=entity,
                resolved=resolved,
                reason=record.get("reason"),
            )
            return resolved
        return entity

    provider = _tmdb_provider()
    if provider is None:
        return entity

    try:
        outcome = provider.resolve_namespace(
            tmdb_id=tmdb_id,
            requested_type=entity,
            title=title,
            year=year,
            imdb_id=imdb_id,
            tvdb_id=tvdb_id,
            locale=locale,
        )
    except Exception:
        return entity

    if not isinstance(outcome, dict):
        _meta_debug("resolution_transient_failure", tmdb_id=tmdb_id, requested=entity)
        return entity

    resolved = _entity_from_kind(outcome.get("resolved_type"))
    status = str(outcome.get("status") or "unresolved")
    write_resolution_cache(
        cache_dir,
        key,
        {
            "tmdb_id": str(tmdb_id),
            "title": str(title or ""),
            "year": year,
            "resolved_type": resolved,
            "status": status,
            "reason": outcome.get("reason"),
        },
    )
    if status == "resolved":
        _RESOLVED_ENTITY_MEMO[key] = resolved
        write_resolution_index(cache_dir, entity, tmdb_id, resolved)
        if resolved != entity:
            _meta_debug(
                "resolution_namespace_corrected",
                tmdb_id=tmdb_id,
                requested=entity,
                resolved=resolved,
                reason=outcome.get("reason"),
            )
    return resolved if status == "resolved" else entity


@lru_cache(maxsize=4096)
def _resolve_tmdb_cached(
    entity: str,
    tmdb_id: str,
    locale: str | None,
    need_key: tuple[str, ...],
) -> dict[str, Any]:
    _METADATA, _, _ = _env()
    if _METADATA is None:
        raise _NoMetadataResult("MetadataManager not available")
    need = {k: True for k in need_key} if need_key else None
    result = (
        _METADATA.resolve(
            entity=entity,
            ids={"tmdb": tmdb_id},
            locale=locale,
            need=need,
        )
        or {}
    )
    if not isinstance(result, dict) or not result:
        raise _NoMetadataResult("empty metadata result")
    return result


def _provider_meta(entity: str, tmdb_id: str, locale: str | None, need_key: tuple[str, ...]) -> dict[str, Any]:
    provider = _tmdb_provider()
    if provider is None:
        raise _NoMetadataResult("TMDb provider not available")
    result = provider.fetch(entity=entity, ids={"tmdb": tmdb_id}, locale=locale, need={k: True for k in need_key}) or {}
    if not isinstance(result, dict) or not result:
        raise _NoMetadataResult("empty metadata result")
    return result


def clear_memory_caches() -> None:
    _resolve_tmdb_cached.cache_clear()
    _RESOLVED_ENTITY_MEMO.clear()
    clear = getattr(_tmdb_provider(), "clear_cache", None)
    if callable(clear):
        clear()
    clear_fanart = getattr(_fanart_provider(), "clear_cache", None)
    if callable(clear_fanart):
        clear_fanart()
    _ARTWORK_OPTIONS.clear()
    _artwork.clear_memory()
    from providers.metadata._meta_TMDB import clear_all_caches

    clear_all_caches()


def get_meta(
    api_key: str,
    typ: str,
    tmdb_id: str | int,
    cache_dir: Path | str,
    *,
    need: dict[str, Any] | None = None,
    locale: str | None = None,
    title: str | None = None,
    year: int | str | None = None,
    imdb_id: str | None = None,
    tvdb_id: str | int | None = None,
) -> dict[str, Any]:
    requested_entity = "movie" if str(typ).lower() == "movie" else "show"
    eff_need = need or {"poster": True, "backdrop": True, "logo": False}
    need_key = tuple(sorted(k for k, v in eff_need.items() if v))
    eff_locale = locale or _cfg_ui_locale()
    entity = _resolve_entity(
        requested_entity,
        tmdb_id,
        title=title,
        year=year,
        imdb_id=imdb_id,
        tvdb_id=tvdb_id,
        locale=eff_locale,
    )
    cached = None
    expired = False
    live = entity == "show" and bool(eff_need.get("seasons") or eff_need.get("series_info"))
    if _meta_cache_enabled():
        cached = _read_meta_cache(entity, tmdb_id, eff_locale or "en-US")
        expired = bool(cached) and time.time() - float(cached.get("fetched_at") or 0) > _META_CACHE_MAX_AGE
        if cached and not live and not expired and _need_satisfied(cached, eff_need):
            _meta_debug(
                "meta_cache_hit",
                type=entity,
                tmdb_id=tmdb_id,
                locale=eff_locale or "en-US",
            )
            cached["resolved_type"] = entity
            return cached
        _meta_debug(
            "meta_cache_miss",
            type=entity,
            tmdb_id=tmdb_id,
            locale=eff_locale or "en-US",
        )

    try:
        res = (_provider_meta if live or expired else _resolve_tmdb_cached)(entity, str(tmdb_id), eff_locale, need_key) or {}
    except _NoMetadataResult:
        res = {}
    except Exception as e:
        _meta_debug(
            "metadata_resolve_failed",
            type=entity,
            tmdb_id=tmdb_id,
            locale=eff_locale or "en-US",
            error=e.__class__.__name__,
        )
        res = {}

    if res and _meta_cache_enabled():
        try:
            payload = _merge_meta_cache_payload(cached, dict(res))
            payload["locale"] = eff_locale or payload.get("locale") or None
            _write_meta_cache(
                entity,
                tmdb_id,
                eff_locale or "en-US",
                payload,
            )
            _prune_meta_cache_if_needed()
        except Exception:
            pass

    if not res and (live or expired) and cached and _need_satisfied(cached, eff_need):
        res = cached
    if res:
        res["resolved_type"] = entity
    return res or {}


def get_runtime(
    api_key: str,
    typ: str,
    tmdb_id: str | int,
    cache_dir: Path | str,
) -> int | None:
    meta = get_meta(
        api_key,
        typ,
        tmdb_id,
        cache_dir,
        need={"runtime_minutes": True},
    )
    return meta.get("runtime_minutes")


def _cache_download(
    url: str,
    dest_path: Path,
    timeout: float = 15.0,
) -> tuple[Path, str]:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    if not dest_path.exists():
        r = requests.get(url, stream=True, timeout=timeout)
        r.raise_for_status()
        part = dest_path.with_name(f"{dest_path.name}.{os.getpid()}.{threading.get_ident()}.part")
        try:
            with open(part, "wb") as f:
                for chunk in r.iter_content(64 * 1024):
                    if chunk:
                        f.write(chunk)
            try:
                os.replace(part, dest_path)
            except OSError:
                if not dest_path.exists():
                    raise
        finally:
            part.unlink(missing_ok=True)
    ext = dest_path.suffix.lower()
    if ext in (".jpg", ".jpeg"):
        mime = "image/jpeg"
    elif ext == ".png":
        mime = "image/png"
    else:
        mime = "application/octet-stream"
    return dest_path, mime

def _placeholder_poster() -> Path:
    local = Path(__file__).resolve().parents[1] / "assets" / "img" / "placeholder_poster.svg"
    if local.exists():
        return local
    return Path("/app/assets/img/placeholder_poster.svg")


def _is_placeholder_art(path: str | Path) -> bool:
    return Path(path).name == _placeholder_poster().name


def _art_candidates(
    meta: dict[str, Any],
    kind: str,
) -> list[dict[str, Any]]:
    images = meta.get("images") or {}
    arr = images.get(kind) or images.get(f"{kind}s") or []
    if isinstance(arr, list):
        return [x for x in arr if isinstance(x, dict)]
    if isinstance(arr, dict):
        return [arr]
    return []


def get_art_file(
    api_key: str,
    typ: str,
    tmdb_id: str | int,
    size: str,
    cache_dir: Path | str,
    locale: str | None = None,
    *,
    kind: str = "poster",
    title: str | None = None,
    year: int | str | None = None,
) -> tuple[str, str]:
    cache_root = _cache_subdir(cache_dir, "art")
    cache_root.mkdir(parents=True, exist_ok=True)

    art_kind = str(kind).strip().lower()
    if art_kind not in {"poster", "backdrop", "logo"}:
        art_kind = "poster"
    eff_locale = locale or _cfg_ui_locale() or None

    requested_entity = "movie" if str(typ).strip().lower() == "movie" else "show"
    resolved_entity = _resolve_entity(
        requested_entity,
        tmdb_id,
        title=title,
        year=year,
        locale=eff_locale,
    )
    if resolved_entity != requested_entity:
        typ = "movie" if resolved_entity == "movie" else "tv"
        _meta_debug(
            "art_namespace_corrected",
            tmdb_id=tmdb_id,
            requested=requested_entity,
            resolved=resolved_entity,
            kind=art_kind,
        )

    loc_tag = _safe_cache_part(_locale_tag(eff_locale), default="any")
    safe_typ = _safe_cache_part(typ, default="media")
    safe_tmdb_id = _safe_cache_part(tmdb_id)
    safe_kind = _safe_cache_part("backdrop-v2" if art_kind == "backdrop" else art_kind, default="poster")
    safe_size = _safe_cache_part(_sanitize_tmdb_size(size), default="w342")
    cache_stem = _safe_cache_digest_stem("tmdb_art", safe_typ, safe_tmdb_id, safe_kind, loc_tag, safe_size)
    base = _cache_base_path(cache_root, cache_stem)
    meta_path = base.with_suffix(".json")

    cached_info = _read_json(meta_path) if meta_path.exists() else {}
    if art_kind in {"logo", "backdrop"} and cached_info.get("missing") and time.time() - cached_info.get("ts", 0) < 86400:
        return str(_placeholder_poster()), "image/svg+xml"
    cached_art = None
    if cached_info.get("url") and not _tmdb_url_size_mismatch(cached_info.get("url"), safe_size):
        for f in _cache_matches(cache_root, cache_stem):
            if f.suffix.lower() != ".json" and f.exists():
                cached_art = f
                break
    if cached_art:
        ext = cached_art.suffix.lower()
        mime = "image/jpeg" if ext in {".jpg", ".jpeg"} else "image/png" if ext == ".png" else "application/octet-stream"
        _meta_debug(
            "art_cache_hit",
            type=typ,
            tmdb_id=tmdb_id,
            kind=art_kind,
            size=safe_size,
            locale=eff_locale or "any",
        )
        return str(cached_art), mime

    meta = get_meta(
        api_key,
        typ,
        str(tmdb_id),
        cache_dir=cache_dir,
        need={"logo": True} if art_kind == "logo" else {"poster": True, "backdrop": True},
        locale=eff_locale,
        title=title,
        year=year,
    ) or {}
    eff_locale = eff_locale or meta.get("locale") or None

    art = _art_candidates(meta, art_kind)

    has_lang = any(_img_lang(p) for p in art if isinstance(p, dict))
    if art_kind == "poster" and (not art or not has_lang):
        posters2 = _tmdb_fetch_posters(api_key, typ, str(tmdb_id), eff_locale)
        if posters2:
            art = posters2

    best = _pick_best_image(art, eff_locale, kind=art_kind)
    if not best:
        if art_kind in {"logo", "backdrop"} and art_kind in (meta.get("images") or {}):
            _write_json(meta_path, {"missing": True, "ts": int(time.time())})
        return str(_placeholder_poster()), "image/svg+xml"

    size_tag = safe_size
    src_url = _tmdb_size_url(best, size_tag) or ""
    if art_kind == "logo" and src_url.lower().endswith(".svg"):
        src_url = src_url[:-4] + ".png"
    if not src_url:
        return str(_placeholder_poster()), "image/svg+xml"

    base = _cache_base_path(cache_root, cache_stem)
    meta_path = base.with_suffix(".json")

    ext = Path(src_url.split("?", 1)[0]).suffix.lower() or ".jpg"
    if ext not in {".jpg", ".jpeg", ".png", ".webp"}:
        ext = ".jpg"
    dest = base.with_suffix(ext)

    # Enforce cache paths stay inside the cache root
    _ensure_under_root(cache_root, meta_path)
    _ensure_under_root(cache_root, dest)

    prev_url = _read_json(meta_path).get("url") if meta_path.exists() else None
    if (prev_url and prev_url != src_url) or (not meta_path.exists()):
        for f in _cache_matches(cache_root, cache_stem):
            if f.name != meta_path.name:
                try:
                    f.unlink()
                except Exception:
                    pass

    art_hit = bool(dest.exists() and prev_url == src_url)
    _meta_debug(
        "art_cache_hit" if art_hit else "art_cache_miss",
        type=typ,
        tmdb_id=tmdb_id,
        kind=art_kind,
        size=size_tag,
        locale=eff_locale or "any",
    )

    path, mime = _cache_download(src_url, dest)
    _write_json(meta_path, {"url": src_url, "ts": int(time.time())})
    return str(path), mime


def get_episode_still_file(
    api_key: str,
    show_tmdb_id: str | int,
    season: int,
    episode: int,
    size: str,
    cache_dir: Path | str,
    *,
    backdrop_fallback: Callable[[], tuple[str, str]] | None = None,
) -> tuple[str, str]:
    cache_root = _cache_subdir(cache_dir, "art")
    cache_root.mkdir(parents=True, exist_ok=True)

    safe_size = _safe_cache_part(_sanitize_tmdb_size(size), default="w300")
    cache_stem = _safe_cache_digest_stem("tv_still", "tv", show_tmdb_id, season, episode, safe_size)
    base = _cache_base_path(cache_root, cache_stem)
    meta_path = base.with_suffix(".json")

    cached_art = None
    if meta_path.exists() and _read_json(meta_path).get("url"):
        for f in _cache_matches(cache_root, cache_stem):
            if f.suffix.lower() != ".json" and f.exists():
                cached_art = f
                break
    if cached_art:
        ext = cached_art.suffix.lower()
        mime = "image/jpeg" if ext in {".jpg", ".jpeg"} else "image/png" if ext == ".png" else "application/octet-stream"
        _meta_debug(
            "art_cache_hit",
            type="tv",
            tmdb_id=show_tmdb_id,
            kind="still",
            season=season,
            episode=episode,
            size=safe_size,
        )
        return str(cached_art), mime

    def show_art_fallback() -> tuple[str, str]:
        last: tuple[str, str] | None = None
        for fallback_kind in ("backdrop", "poster"):
            if fallback_kind == "backdrop" and backdrop_fallback is not None:
                path, mime = backdrop_fallback()
            else:
                path, mime = get_art_file(
                    api_key,
                    "tv",
                    show_tmdb_id,
                    size,
                    cache_dir,
                    kind=fallback_kind,
                )
            last = (path, mime)
            if not _is_placeholder_art(path):
                return path, mime
        return last or (str(_placeholder_poster()), "image/svg+xml")

    stills = _tmdb_fetch_episode_stills(api_key, show_tmdb_id, season, episode)
    best = _pick_best_image(stills, None)
    if not best:
        return show_art_fallback()

    src_url = _tmdb_size_url(best, safe_size) or ""
    if not src_url:
        return show_art_fallback()

    ext = Path(src_url.split("?", 1)[0]).suffix.lower() or ".jpg"
    if ext not in {".jpg", ".jpeg", ".png", ".webp"}:
        ext = ".jpg"
    dest = base.with_suffix(ext)

    meta_path = _ensure_under_root(cache_root, meta_path)
    dest = _ensure_under_root(cache_root, dest)

    prev_url = _read_json(meta_path).get("url") if meta_path.exists() else None
    if (prev_url and prev_url != src_url) or (not meta_path.exists()):
        for f in _cache_matches(cache_root, cache_stem):
            if f.name != meta_path.name:
                try:
                    f.unlink()
                except Exception:
                    pass

    art_hit = bool(dest.exists() and prev_url == src_url)
    _meta_debug(
        "art_cache_hit" if art_hit else "art_cache_miss",
        type="tv",
        tmdb_id=show_tmdb_id,
        kind="still",
        season=season,
        episode=episode,
        size=safe_size,
    )

    path, mime = _cache_download(src_url, dest)
    _write_json(meta_path, {"url": src_url, "ts": int(time.time())})
    return str(path), mime


def get_poster_file(
    api_key: str,
    typ: str,
    tmdb_id: str | int,
    size: str,
    cache_dir: Path | str,
    locale: str | None = None,
) -> tuple[str, str]:
    return get_art_file(api_key, typ, tmdb_id, size, cache_dir, locale=locale, kind="poster")

def _tmdb_external_ids(entity: str, tmdb_id: str | int) -> dict[str, str]:
    try:
        cfg = load_config() or {}
        tmdb_cfg = cfg.get("tmdb") or {}
        api_key = str(tmdb_cfg.get("api_key") or "").strip()
        if not api_key:
            return {}

        base = "movie" if str(entity).lower() == "movie" else "tv"
        url = f"https://api.themoviedb.org/3/{base}/{tmdb_id}/external_ids"

        data = _tmdb_get_json(url, {"api_key": api_key}, timeout=8) or {}
        if not isinstance(data, dict):
            return {}
    except Exception:
        return {}

    out: dict[str, str] = {}
    imdb_id = data.get("imdb_id")
    if imdb_id:
        out["imdb"] = imdb_id

    tvdb_id = data.get("tvdb_id")
    if tvdb_id:
        out["tvdb"] = str(tvdb_id)

    return out


@router.get("/api/metadata/providers", tags=["metadata"])
def api_metadata_providers() -> JSONResponse:
    return JSONResponse(jsonable_encoder(metadata_providers_manifests()))


@router.get("/api/metadata/providers/html", tags=["metadata"])
def api_metadata_providers_html() -> HTMLResponse:
    return HTMLResponse(metadata_providers_html())


@router.get("/art/tmdb/{typ}/{tmdb_id}", tags=["metadata"])
def api_tmdb_art(
    request: Request,
    typ: str = FPath(...),
    tmdb_id: int = FPath(...),
    size: str = Query("w342"),
    kind: str = Query("poster"),
    season: int | None = Query(None, ge=0),
    episode: int | None = Query(None, ge=1),
    locale: str | None = Query(None),
    title: str | None = Query(None),
    year: int | None = Query(None),
    av: str | None = Query(None, max_length=16),
    ov: str | None = Query(None, max_length=16),
):
    t = typ.lower()
    if t == "show":
        t = "tv"
    if t not in {"movie", "tv"}:
        return PlainTextResponse("Bad type", status_code=400)

    cfg = load_config() or {}
    api_key = str(((cfg.get("tmdb") or {}).get("api_key") or "")).strip()
    if not api_key:
        return PlainTextResponse("TMDb key missing", status_code=404, headers=_ART_NO_KEY_HEADERS)

    try:
        _, base, _ = _env()
        eff_locale = locale or configured_metadata_locale(cfg)
        try:
            size_tag = _sanitize_tmdb_size(size)
        except Exception:
            return PlainTextResponse("Invalid size", status_code=400)

        _meta_debug(
            "art_request",
            caller=_debug_caller(request),
            type=t,
            tmdb_id=tmdb_id,
            kind=kind,
        )

        art_kind = str(kind or "poster").strip().lower()
        rev = _artwork.revision(t, tmdb_id) if art_kind in _artwork.KINDS else ""
        stale_ov = isinstance(ov, str) and ov != rev
        if rev:
            chosen = _artwork_choice_file(t, tmdb_id, art_kind, size_tag, base)
            if chosen is not None:
                chosen = _sized_art_file(chosen[0], chosen[1], size_tag)
                cache = "no-store" if stale_ov else (_ART_CACHE_KEEP if ov == rev else "no-cache")
                return _art_conditional(request, FileResponse(chosen[0], media_type=chosen[1], headers={"Cache-Control": cache}))
        stale_av = (isinstance(av, str) and av != _fanart_art_version()) or stale_ov
        fanart_mode = _fanart_mode(art_kind)
        fanart_cache: str | None = None
        if fanart_mode == "fanart":
            fanart_response, fanart_cache = _fanart_tmdb_override(t, tmdb_id, art_kind, eff_locale, title=title, year=year)
            fanart_response = _sized_art_response(fanart_response, size_tag)
            if fanart_response is not None:
                return _art_conditional(request, _no_store_if(fanart_response, stale_av))
        if art_kind in {"still", "episode_still"}:
            if t != "tv" or season is None or episode is None:
                return PlainTextResponse("Episode still requires tv, season and episode", status_code=400)

            chosen_backdrop: tuple[str, str] | None = None

            def show_backdrop() -> tuple[str, str]:
                nonlocal fanart_cache, chosen_backdrop
                fanart_cache = "no-cache"
                if _artwork.revision(t, tmdb_id):
                    chosen_backdrop = _artwork_choice_file(t, tmdb_id, "backdrop", size_tag, base)
                    if chosen_backdrop is not None:
                        chosen_backdrop = _sized_art_file(chosen_backdrop[0], chosen_backdrop[1], size_tag)
                        return chosen_backdrop
                mode = _fanart_mode("backdrop")
                if mode == "fanart":
                    response, _ = _fanart_tmdb_override(t, tmdb_id, "backdrop", eff_locale)
                    if response is not None:
                        return _sized_art_file(str(response.path), response.media_type or "image/jpeg", size_tag)
                path, mime = get_art_file(api_key, t, tmdb_id, size_tag, base, locale=eff_locale, kind="backdrop")
                if mode == "tmdb_first" and _is_placeholder_art(path):
                    response, _ = _fanart_tmdb_override(t, tmdb_id, "backdrop", eff_locale)
                    if response is not None:
                        return _sized_art_file(str(response.path), response.media_type or "image/jpeg", size_tag)
                return path, mime

            local_path, mime = get_episode_still_file(
                api_key,
                tmdb_id,
                int(season),
                int(episode),
                size_tag,
                base,
                backdrop_fallback=show_backdrop,
            )
            if chosen_backdrop is not None and local_path == chosen_backdrop[0]:
                return _art_conditional(request, FileResponse(local_path, media_type=mime, headers={"Cache-Control": "no-store" if stale_av else "no-cache"}))
        else:
            local_path, mime = get_art_file(
                api_key,
                t,
                tmdb_id,
                size_tag,
                base,
                locale=eff_locale,
                kind=kind,
                title=title,
                year=year,
            )
        safe_path = _safe_tmdb_art_response_path(base, local_path)
        if fanart_mode == "tmdb_first" and _is_placeholder_art(safe_path):
            fanart_response, fanart_cache = _fanart_tmdb_override(t, tmdb_id, art_kind, eff_locale, title=title, year=year)
            fanart_response = _sized_art_response(fanart_response, size_tag)
            if fanart_response is not None:
                return _art_conditional(request, _no_store_if(fanart_response, stale_av))
        if art_kind == "logo" and _is_placeholder_art(safe_path):
            return PlainTextResponse("Logo not available", status_code=404, headers={"Cache-Control": "public, max-age=3600"})
        if art_kind == "backdrop" and _is_placeholder_art(safe_path):
            return PlainTextResponse("Backdrop not available", status_code=404, headers={"Cache-Control": "public, max-age=3600"})
        return _art_conditional(request, FileResponse(
            safe_path,
            media_type=mime,
            headers={
                "Cache-Control": "no-store" if stale_av or _is_placeholder_art(safe_path) else (fanart_cache or _ART_CACHE_KEEP)
            },
        ))
    except Exception as e:
        LOG.exception("TMDb art fetch failed")
        return PlainTextResponse("Art not available", status_code=404)


_TMDB_IMAGE_PATH_RE = re.compile(r"^/[A-Za-z0-9_-]{4,64}\.(jpg|jpeg|png)$", re.IGNORECASE)


def get_tmdb_image_file(path: str, size: str, cache_dir: Path | str) -> tuple[str, str]:
    raw = str(path or "").strip()
    match = _TMDB_IMAGE_PATH_RE.fullmatch(raw)
    if not match:
        raise ValueError("Invalid image path")
    extension = ".png" if match.group(1).lower() == "png" else ".jpg"
    size_tag = _sanitize_tmdb_size(size, default="w185")
    cache_root = _cache_subdir(cache_dir, "art")
    base = _cache_base_path(cache_root, _safe_cache_digest_stem("tmdb_path", raw, size_tag))
    dest = _ensure_under_root(cache_root, base.with_suffix(extension))
    local, mime = _cache_download(f"https://image.tmdb.org/t/p/{size_tag}{raw}", dest)
    return str(local), mime


_LOOKUP_PATTERNS = {"imdb": re.compile(r"^tt\d{1,10}$"), "tvdb": re.compile(r"^\d{1,10}$")}
_LOOKUP_NEGATIVE_TTL = 7 * 86400
_LOOKUP_MAX = 5000
_LOOKUP_LOCK = threading.Lock()
_LOOKUP_CACHE: dict[str, list[int]] | None = None


def _lookup_file() -> Path:
    _, base, _ = _env()
    return base / "tmdb_find.json"


def _lookup_entries() -> dict[str, list[int]]:
    global _LOOKUP_CACHE
    if _LOOKUP_CACHE is None:
        try:
            data = json.loads(_lookup_file().read_bytes().decode("utf-8"))
        except Exception:
            data = {}
        _LOOKUP_CACHE = {str(k): [int(v[0]), int(v[1])] for k, v in data.items() if isinstance(v, list) and len(v) == 2} if isinstance(data, dict) else {}
    return _LOOKUP_CACHE


def _lookup_store(key: str, tmdb_id: int | None) -> None:
    with _LOOKUP_LOCK:
        entries = _lookup_entries()
        entries[key] = [int(tmdb_id or 0), int(time.time())]
        if len(entries) > _LOOKUP_MAX:
            for old in sorted(entries, key=lambda k: entries[k][1])[: len(entries) - _LOOKUP_MAX]:
                entries.pop(old, None)
        try:
            target = _lookup_file()
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(json.dumps(entries, separators=(",", ":")).encode("utf-8"))
        except Exception:
            pass


def _lookup_tmdb_id(api_key: str, t: str, ns: str, value: str, episode: bool = False) -> int | None:
    key = f"{t}:{ns}:{value}" + (":ep" if episode else "")
    with _LOOKUP_LOCK:
        hit = _lookup_entries().get(key)
    if hit is not None:
        if hit[0]:
            return hit[0]
        if time.time() - hit[1] < _LOOKUP_NEGATIVE_TTL:
            return None
    data = _tmdb_get_json(
        f"https://api.themoviedb.org/3/find/{value}",
        {"api_key": api_key, "external_source": f"{ns}_id"},
        timeout=8,
    )
    if data is None:
        return None
    rows = [] if episode else (data or {}).get("movie_results" if t == "movie" else "tv_results") or []
    if t == "tv" and not rows:
        episode_row = ((data or {}).get("tv_episode_results") or [{}])[0]
        show = episode_row.get("show_id") if isinstance(episode_row, dict) else None
        rows = [{"id": show}] if show else []
    found = rows[0].get("id") if rows and isinstance(rows[0], dict) else None
    tmdb_id = int(found) if isinstance(found, int) or (isinstance(found, str) and found.isdigit()) else None
    _lookup_store(key, tmdb_id)
    return tmdb_id


@router.get("/art/lookup/{typ}", tags=["metadata"])
def api_art_lookup(
    typ: str = FPath(...),
    imdb: str | None = Query(None, max_length=16),
    tvdb: str | None = Query(None, max_length=16),
    size: str = Query("w185"),
    episode: bool = Query(False),
) -> Any:
    t = "tv" if typ.lower() in ("tv", "show") else typ.lower()
    if t not in ("movie", "tv"):
        return PlainTextResponse("Bad type", status_code=400)
    try:
        size_tag = _sanitize_tmdb_size(size)
    except Exception:
        return PlainTextResponse("Invalid size", status_code=400)
    api_key = str(((load_config() or {}).get("tmdb") or {}).get("api_key") or "").strip()
    if not api_key:
        return PlainTextResponse("TMDb key missing", status_code=404, headers=_ART_NO_KEY_HEADERS)
    for ns, value in (("imdb", imdb), ("tvdb", tvdb)):
        clean = str(value or "").strip().lower()
        if not clean or not _LOOKUP_PATTERNS[ns].match(clean):
            continue
        tmdb_id = _lookup_tmdb_id(api_key, t, ns, clean, episode and t == "tv")
        if tmdb_id:
            return RedirectResponse(f"/art/tmdb/{t}/{tmdb_id}?fallback=2&size={size_tag}", status_code=307)
    return PlainTextResponse("Not found", status_code=404)


@router.get("/art/tmdb/image", tags=["metadata"])
def api_tmdb_image(
    path: str = Query(..., max_length=80),
    size: str = Query("w185"),
):
    cfg = load_config() or {}
    if not str(((cfg.get("tmdb") or {}).get("api_key") or "")).strip():
        return PlainTextResponse("TMDb key missing", status_code=404, headers=_ART_NO_KEY_HEADERS)
    try:
        _, base, _ = _env()
        local_path, mime = get_tmdb_image_file(path, size, base)
        cache_root = os.path.realpath(os.fspath(_cache_subdir(base, "art")))
        safe_path = os.path.realpath(local_path)
        if not safe_path.startswith(cache_root + os.sep):
            raise ValueError("Invalid image path")
        return FileResponse(
            safe_path,
            media_type=mime,
            headers={"Cache-Control": "public, max-age=31536000, immutable"},
        )
    except ValueError:
        return PlainTextResponse("Invalid image", status_code=400)
    except Exception:
        LOG.warning("TMDb image fetch failed")
        return PlainTextResponse("Image not available", status_code=404)


_FANART_KINDS = {"disc", "logo", "clearart", "background", "poster", "banner", "thumb", "character", "season_poster", "season_thumb", "season_banner"}
_FANART_DISC_TYPES = {"bluray", "dvd", "3d"}
_FANART_URL_RE = re.compile(r"^https://assets\.fanart\.tv/fanart/[A-Za-z0-9/_.-]+\.(png|jpg|jpeg)$", re.IGNORECASE)
_FANART_MASKS = {"••••••••", "********", "**********"}
_FANART_TMDB_KINDS = {"logo": ("logos", "logo", False), "backdrop": ("backgrounds", "background", True)}
_ART_CACHE_KEEP = "public, max-age=31536000, immutable"
_ART_NO_KEY_HEADERS = {"Cache-Control": "private, max-age=600"}
_FANART_ART_MODES = {"fanart", "tmdb_first", "tmdb"}
_FANART_CACHE_MISSING = f"public, max-age={_FANART_TTL_MISSING}"
_FANART_CACHE_UNSURE = "public, max-age=3600"


def _fanart_provider() -> Any | None:
    _METADATA, _, _ = _env()
    providers = getattr(_METADATA, "providers", None)
    if isinstance(providers, dict):
        prov = providers.get("FANART")
        if prov is not None and hasattr(prov, "pick"):
            return prov
    try:
        from providers.metadata._meta_FANART import FanartProvider

        return FanartProvider(load_config, save_config)
    except Exception:
        return None


def _fanart_art_mode(value: Any) -> str:
    from providers.metadata._meta_FANART import art_mode

    return art_mode(value)


def _fanart_block(cfg: dict[str, Any]) -> dict[str, Any]:
    block = cfg.get("fanart")
    return dict(block) if isinstance(block, dict) else {}


def _fanart_masked(value: str) -> bool:
    s = str(value or "").strip()
    return s in _FANART_MASKS or (len(s) >= 3 and all(ch in {"*", "•"} for ch in s))


def _tmdb_tvdb_lookup(tmdb_id: int) -> str:
    api_key = str(((load_config() or {}).get("tmdb") or {}).get("api_key") or "").strip()
    if not api_key:
        raise RuntimeError("TMDb key missing")
    data = _tmdb_get_json(f"https://api.themoviedb.org/3/tv/{tmdb_id}/external_ids", {"api_key": api_key}, timeout=8)
    if not isinstance(data, dict):
        raise RuntimeError("TMDb external ids unavailable")
    return str(data.get("tvdb_id") or "")


def _fanart_ids(prov: Any, t: str, tmdb_id: int, *, tvdb: int | None = None, imdb: str | None = None) -> tuple[dict[str, str], bool]:
    if t == "movie":
        ids = {"tmdb": str(tmdb_id)}
        if imdb:
            ids["imdb"] = imdb
        return ids, True
    if tvdb:
        return {"tvdb": str(tvdb)}, True
    tvdb_id, certain = prov.tvdb_for_tmdb(tmdb_id, lambda: _tmdb_tvdb_lookup(tmdb_id))
    return ({"tvdb": tvdb_id} if tvdb_id else {}), certain


def _fanart_file(row: dict[str, Any] | None) -> tuple[str, str] | None:
    url = str((row or {}).get("url") or "")
    match = _FANART_URL_RE.fullmatch(url)
    if not match:
        return None
    _, base, _ = _env()
    cache_root = _cache_subdir(base, "art")
    extension = ".png" if match.group(1).lower() == "png" else ".jpg"
    stem = _cache_base_path(cache_root, _safe_cache_digest_stem("fanart", url))
    dest = _ensure_under_root(cache_root, stem.with_suffix(extension))
    local_path, mime = _cache_download(url, dest)
    packed_path, mime = _packed_art_file(str(local_path), mime)
    return _safe_tmdb_art_response_path(base, packed_path), mime


_ART_COPY_MAX_PIXELS = 40_000_000
_ART_COPY_MIMES = {"image/jpeg", "image/png", "image/webp"}


def _art_copy(path: str, mime: str, width: int | None, quality: int) -> tuple[str, str]:
    if mime not in _ART_COPY_MIMES:
        return path, mime
    tmp: Path | None = None
    try:
        source = Path(path)
        st = source.stat()
        _, base, _ = _env()
        root = _cache_subdir(base, "art")
        root.mkdir(parents=True, exist_ok=True)
        label = f"w{width}" if width else "full"
        stem = _safe_cache_digest_stem("sized" if width else "packed", os.path.realpath(source), label, st.st_mtime_ns, st.st_size)
        dest = _ensure_under_root(root, _cache_base_path(root, stem).with_suffix(".webp"))
        keep = dest.with_suffix(".keep")
        if dest.is_file():
            return str(dest), "image/webp"
        if keep.is_file():
            return path, mime
        from PIL import Image

        with Image.open(source) as img:
            if img.width * img.height > _ART_COPY_MAX_PIXELS or (width and img.width <= width * 1.1):
                return path, mime
            target = width or img.width
            height = max(1, round(img.height * target / img.width))
            alpha = img.mode in {"RGBA", "LA"} or (img.mode == "P" and "transparency" in img.info)
            if width and img.format == "JPEG":
                img.draft("RGB", (target, height))
            out = img.convert("RGBA" if alpha else "RGB")
            if out.size != (target, height):
                out = out.resize((target, height), Image.Resampling.LANCZOS)
        tmp = dest.with_name(f"{dest.stem}.{os.getpid()}.{threading.get_ident()}.tmp")
        out.save(tmp, "WEBP", quality=quality, method=4)
        if not width and tmp.stat().st_size >= st.st_size:
            keep.touch()
            return path, mime
        os.replace(tmp, dest)
        tmp = None
        return str(dest), "image/webp"
    except Exception:
        return path, mime
    finally:
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except Exception:
                pass


def _sized_art_file(path: str, mime: str, size_tag: str) -> tuple[str, str]:
    tag = str(size_tag or "")
    if not tag.startswith("w") or not tag[1:].isdigit():
        return path, mime
    return _art_copy(path, mime, int(tag[1:]), 82)


def _fanart_compress() -> bool:
    try:
        return _fanart_block(load_config() or {}).get("compress") is not False
    except Exception:
        return True


def _packed_art_file(path: str, mime: str) -> tuple[str, str]:
    return _art_copy(path, mime, None, 85) if _fanart_compress() else (path, mime)


def _sized_art_response(response: FileResponse | None, size_tag: str) -> FileResponse | None:
    if response is None:
        return None
    path, mime = _sized_art_file(str(response.path), response.media_type or "", size_tag)
    if path == str(response.path):
        return response
    return FileResponse(path, media_type=mime, headers={"Cache-Control": response.headers.get("cache-control") or _ART_CACHE_KEEP})


def _artwork_choice_file(t: str, tmdb_id: int, art_kind: str, size_tag: str, base: Path) -> tuple[str, str] | None:
    row = _artwork.choice(t, tmdb_id, art_kind)
    if not row:
        return None
    if row.get("missing") and time.time() - int(row.get("missing_at") or 0) < 86400:
        return None
    found: tuple[str, str] | None = None
    if row.get("source") == "tmdb":
        try:
            local_path, mime = get_tmdb_image_file(str(row.get("ref") or ""), size_tag, base)
            found = (_safe_tmdb_art_response_path(base, local_path), mime)
        except Exception:
            found = None
    if found is None:
        pinned = _artwork.pin_file(t, tmdb_id, art_kind) or _artwork.repin(t, tmdb_id, art_kind)
        if pinned:
            found = (str(pinned[0]), pinned[1])
            if row.get("source") == "fanart":
                found = _packed_art_file(*found)
    _artwork.mark_missing(t, tmdb_id, art_kind, found is None)
    return found


_WATCH_PROVIDERS: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}
_REGION_RE = re.compile(r"^[A-Z]{2}$")


@router.get("/api/metadata/watch-providers", tags=["metadata"])
def api_watch_providers(media: str = Query("movie", alias="type"), region: str | None = Query(None, max_length=2)) -> JSONResponse:
    api_key = str(((load_config() or {}).get("tmdb") or {}).get("api_key") or "").strip()
    if not api_key:
        return JSONResponse({"ok": False, "error": "Connect TMDb Metadata first."}, status_code=404)
    t = "tv" if str(media or "").strip().lower() in {"tv", "show"} else "movie"
    locale = str(_cfg_ui_locale() or "")
    guess = locale.replace("_", "-").split("-")[-1].upper() if "-" in locale or "_" in locale else ""
    reg = str(region or guess or "US").upper()
    if not _REGION_RE.fullmatch(reg):
        reg = "US"
    now = time.time()
    hit = _WATCH_PROVIDERS.get((t, reg))
    if hit and now - hit[0] < 86400:
        return JSONResponse({"ok": True, "region": reg, "providers": hit[1]})
    data = _tmdb_get_json(f"https://api.themoviedb.org/3/watch/providers/{t}", {"api_key": api_key, "watch_region": reg}, timeout=12)
    if not isinstance(data, dict):
        return JSONResponse({"ok": False, "error": "TMDb services could not be loaded."}, status_code=502)
    def _priority(row: dict[str, Any]) -> int:
        for value in ((row.get("display_priorities") or {}).get(reg) if isinstance(row.get("display_priorities"), dict) else None, row.get("display_priority")):
            if value is None:
                continue
            try:
                return int(value)
            except (TypeError, ValueError):
                continue
        return 999

    rows = [row for row in data.get("results") or [] if isinstance(row, dict)]
    rows.sort(key=lambda row: (_priority(row), str(row.get("provider_name") or "").lower()))
    out: list[dict[str, Any]] = []
    for row in rows[:120]:
        try:
            provider_id = int(row.get("provider_id") or 0)
        except Exception:
            continue
        name = str(row.get("provider_name") or "").strip()[:80]
        logo = str(row.get("logo_path") or "")
        if provider_id > 0 and name:
            out.append({"id": provider_id, "name": name, **({"logo": logo} if _TMDB_IMAGE_PATH_RE.fullmatch(logo) else {})})
    if len(_WATCH_PROVIDERS) > 32:
        _WATCH_PROVIDERS.clear()
    _WATCH_PROVIDERS[(t, reg)] = (now, out)
    return JSONResponse({"ok": True, "region": reg, "providers": out})


_ARTWORK_FANART_KINDS = {"poster": "poster", "backdrop": "background", "logo": "logo", "disc": "disc"}
_ARTWORK_TMDB_FIELDS = {"poster": "posters", "backdrop": "backdrops", "logo": "logos"}
_ARTWORK_THUMB_SIZES = {"poster": "w185", "backdrop": "w300", "logo": "w185"}
_ARTWORK_OPTIONS_TTL = 600.0
_ARTWORK_OPTIONS: dict[tuple[str, int], tuple[float, dict[str, list[dict[str, Any]]]]] = {}


def _artwork_type(typ: str) -> str | None:
    t = str(typ or "").strip().lower()
    return "movie" if t == "movie" else "tv" if t in {"tv", "show"} else None


def _artwork_tmdb_options(api_key: str, t: str, tmdb_id: int) -> dict[str, list[dict[str, Any]]]:
    key = (t, tmdb_id)
    now = time.time()
    cached = _ARTWORK_OPTIONS.get(key)
    if cached and now - cached[0] < _ARTWORK_OPTIONS_TTL:
        return cached[1]
    data = _tmdb_get_json(f"https://api.themoviedb.org/3/{t}/{tmdb_id}/images", {"api_key": api_key}, timeout=12)
    if not isinstance(data, dict):
        raise RuntimeError("TMDb images unavailable")
    out: dict[str, list[dict[str, Any]]] = {}
    for kind, field in _ARTWORK_TMDB_FIELDS.items():
        rows: list[dict[str, Any]] = []
        for img in data.get(field) or []:
            if not isinstance(img, dict):
                continue
            ref = str(img.get("file_path") or "")
            if ref.lower().endswith(".svg"):
                ref = ref[:-4] + ".png"
            if not _artwork.TMDB_PATH_RE.fullmatch(ref):
                continue
            rows.append({
                "source": "tmdb",
                "ref": ref,
                "lang": str(img.get("iso_639_1") or "").lower(),
                "width": int(img.get("width") or 0),
                "height": int(img.get("height") or 0),
                "score": round(float(img.get("vote_average") or 0), 1),
                "thumb": f"/art/tmdb/image?path={quote(ref, safe='/')}&size={_ARTWORK_THUMB_SIZES[kind]}",
            })
        out[kind] = rows
    if len(_ARTWORK_OPTIONS) > 256:
        _ARTWORK_OPTIONS.clear()
    _ARTWORK_OPTIONS[key] = (now, out)
    return out


def _artwork_fanart_options(t: str, tmdb_id: int, kind: str) -> list[dict[str, Any]]:
    prov = _fanart_provider()
    if prov is None or not prov.configured():
        return []
    ids, _ = _fanart_ids(prov, t, tmdb_id)
    if not ids:
        return []
    data, _ = prov.lookup(t, ids)
    rows = prov.images_from(t, data).get(_ARTWORK_FANART_KINDS[kind]) or []
    out: list[dict[str, Any]] = []
    for row in sorted(rows, key=lambda r: -int(r.get("likes") or 0)):
        url = str(row.get("url") or "")
        if not _artwork.FANART_URL_RE.fullmatch(url):
            continue
        option: dict[str, Any] = {
            "source": "fanart",
            "ref": url,
            "lang": str(row.get("lang") or "").lower(),
            "likes": int(row.get("likes") or 0),
            "thumb": f"/api/artwork/fanart-thumb?u={quote(url, safe='')}",
        }
        disc_type = str(row.get("disc_type") or "").lower()
        if kind == "disc" and disc_type in _FANART_DISC_TYPES:
            option["disc_type"] = disc_type
        out.append(option)
    return out


@router.get("/api/artwork/fanart-thumb", tags=["metadata"])
def api_artwork_fanart_thumb(u: str = Query(..., max_length=300)):
    if not _artwork.FANART_URL_RE.fullmatch(u):
        return PlainTextResponse("Invalid image", status_code=400)
    try:
        found = _fanart_file({"url": u})
        if not found:
            return PlainTextResponse("Invalid image", status_code=400)
        return FileResponse(found[0], media_type=found[1], headers={"Cache-Control": "public, max-age=31536000, immutable"})
    except Exception:
        LOG.warning("fanart.tv thumbnail fetch failed")
        return PlainTextResponse("Image not available", status_code=404)


@router.get("/api/artwork/{typ}/{tmdb_id}", tags=["metadata"])
def api_artwork_options(typ: str = FPath(...), tmdb_id: int = FPath(..., ge=1), kind: str = Query("poster")) -> JSONResponse:
    t = _artwork_type(typ)
    art_kind = str(kind or "").strip().lower()
    if t is None or art_kind not in _artwork.KINDS or (art_kind == "disc" and t != "movie"):
        return JSONResponse({"ok": False, "error": "Invalid request"}, status_code=400)
    api_key = str(((load_config() or {}).get("tmdb") or {}).get("api_key") or "").strip()
    if not api_key:
        return JSONResponse({"ok": False, "error": "Connect TMDb Metadata first."}, status_code=404)
    options: list[dict[str, Any]] = []
    errors: list[str] = []
    if art_kind != "disc":
        try:
            options.extend(_artwork_tmdb_options(api_key, t, tmdb_id).get(art_kind) or [])
        except Exception:
            errors.append("TMDb artwork could not be loaded.")
    try:
        options.extend(_artwork_fanart_options(t, tmdb_id, art_kind))
    except Exception:
        errors.append("fanart.tv artwork could not be loaded.")
    prov = _fanart_provider()
    current = _artwork.choices(t, tmdb_id).get(art_kind)
    return JSONResponse({
        "ok": True,
        "kind": art_kind,
        "options": options,
        "current": {k: current[k] for k in ("source", "ref", "missing") if k in current} if current else None,
        "rev": _artwork.revision(t, tmdb_id),
        "fanart": bool(prov is not None and prov.configured()),
        "errors": errors,
    })


@router.post("/api/artwork/{typ}/{tmdb_id}", tags=["metadata"])
def api_artwork_choose(typ: str = FPath(...), tmdb_id: int = FPath(..., ge=1), payload: dict[str, Any] = Body(...)) -> JSONResponse:
    t = _artwork_type(typ)
    if t is None:
        return JSONResponse({"ok": False, "error": "Invalid request"}, status_code=400)
    body = payload if isinstance(payload, dict) else {}
    try:
        rev = _artwork.set_choice(t, tmdb_id, str(body.get("kind") or ""), str(body.get("source") or ""), str(body.get("ref") or ""), lang=str(body.get("lang") or ""))
    except _artwork.ArtworkChoiceError as e:
        return JSONResponse({"ok": False, "error": _artwork.public_error(e)}, status_code=400)
    except Exception:
        LOG.warning("artwork choice save failed")
        return JSONResponse({"ok": False, "error": "The image could not be downloaded."}, status_code=502)
    return JSONResponse({"ok": True, "rev": rev})


@router.delete("/api/artwork/{typ}/{tmdb_id}", tags=["metadata"])
def api_artwork_reset(typ: str = FPath(...), tmdb_id: int = FPath(..., ge=1), kind: str | None = Query(None)) -> JSONResponse:
    t = _artwork_type(typ)
    if t is None:
        return JSONResponse({"ok": False, "error": "Invalid request"}, status_code=400)
    try:
        rev = _artwork.reset(t, tmdb_id, str(kind).strip().lower() if kind else None)
    except _artwork.ArtworkChoiceError as e:
        return JSONResponse({"ok": False, "error": _artwork.public_error(e)}, status_code=400)
    except Exception:
        LOG.warning("artwork choice reset failed")
        return JSONResponse({"ok": False, "error": "Reset failed"}, status_code=500)
    return JSONResponse({"ok": True, "rev": rev})


def _fanart_art_version() -> str:
    try:
        from providers.metadata._meta_FANART import art_version

        return art_version(load_config() or {})
    except Exception:
        return "t"


def _no_store_if(response: FileResponse, stale: bool) -> FileResponse:
    if stale:
        response.headers["Cache-Control"] = "no-store"
    return response


def _art_conditional(request: Request, response: Response) -> Response:
    if not isinstance(response, FileResponse) or response.headers.get("cache-control") == "no-store":
        return response
    try:
        info = os.stat(response.path)
    except (OSError, TypeError, ValueError):
        return response
    tag = hashlib.sha256(f"{os.fspath(response.path)}:{info.st_mtime_ns}:{info.st_size}".encode("utf-8", errors="ignore")).hexdigest()[:32]
    etag = f'"{tag}"'
    response.headers["ETag"] = etag
    try:
        sent = str(request.headers.get("if-none-match") or "")
    except Exception:
        sent = ""
    tags = {part.strip().removeprefix("W/") for part in sent.split(",") if part.strip()}
    if etag in tags or "*" in tags:
        return Response(status_code=304, headers={"ETag": etag, "Cache-Control": response.headers.get("cache-control", "no-cache")})
    return response


def _fanart_mode(art_kind: str) -> str:
    spec = _FANART_TMDB_KINDS.get(art_kind)
    prov = _fanart_provider() if spec else None
    if not spec or prov is None:
        return "tmdb"
    try:
        return str(prov.mode(spec[0]))
    except Exception:
        return "tmdb"


def _fanart_tmdb_override(
    t: str,
    tmdb_id: int,
    art_kind: str,
    locale: str | None,
    *,
    title: str | None = None,
    year: int | None = None,
) -> tuple[FileResponse | None, str | None]:
    spec = _FANART_TMDB_KINDS.get(art_kind)
    if not spec:
        return None, None
    pref, fanart_kind, textless = spec
    prov = _fanart_provider()
    if prov is None or not prov.prefers(pref):
        return None, None
    try:
        requested = "movie" if t == "movie" else "show"
        resolved = _resolve_entity(requested, tmdb_id, title=title, year=year, locale=locale)
        entity = "movie" if resolved == "movie" else "tv"
        ids, ids_certain = _fanart_ids(prov, entity, tmdb_id)
        if not ids:
            return None, _FANART_CACHE_MISSING if ids_certain else _FANART_CACHE_UNSURE
        data, certain = prov.lookup(entity, ids)
        row = prov.pick_from(entity, data, fanart_kind, lang=_lang_from_locale(locale) or "", textless=textless)
        found = _fanart_file(row)
        if found:
            path, mime = found
            return FileResponse(path, media_type=mime, headers={"Cache-Control": _ART_CACHE_KEEP}), None
        return None, _FANART_CACHE_MISSING if ids_certain and certain else _FANART_CACHE_UNSURE
    except Exception:
        LOG.warning("fanart.tv art fetch failed, using TMDb")
        return None, _FANART_CACHE_UNSURE


@router.get("/art/fanart/{typ}/{tmdb_id}", tags=["metadata"])
def api_fanart_art(
    typ: str = FPath(...),
    tmdb_id: int = FPath(..., ge=1),
    kind: str = Query("logo"),
    disc: str | None = Query(None),
    season: int | None = Query(None, ge=0),
    tvdb: int | None = Query(None, ge=1),
    imdb: str | None = Query(None, max_length=16),
    locale: str | None = Query(None),
    ov: str | None = Query(None, max_length=16),
):
    t = str(typ or "").strip().lower()
    t = "tv" if t in {"tv", "show"} else t
    art_kind = str(kind or "").strip().lower()
    disc_type = str(disc or "").strip().lower()
    if t not in {"movie", "tv"} or art_kind not in _FANART_KINDS or (disc_type and disc_type not in _FANART_DISC_TYPES):
        return PlainTextResponse("Bad request", status_code=400)
    if art_kind == "disc" and t == "movie" and _artwork.choice(t, tmdb_id, "disc"):
        rev = _artwork.revision(t, tmdb_id)
        _, base, _ = _env()
        chosen = _artwork_choice_file(t, tmdb_id, "disc", "", base)
        if chosen is not None:
            cache = _ART_CACHE_KEEP if ov and ov == rev else "no-cache"
            return FileResponse(chosen[0], media_type=chosen[1], headers={"Cache-Control": cache})
    missing = {"Cache-Control": _FANART_CACHE_MISSING}
    prov = _fanart_provider()
    if prov is None or not prov.configured():
        return PlainTextResponse("fanart.tv is off", status_code=404, headers={"Cache-Control": "no-store"})
    try:
        ids, ids_certain = _fanart_ids(prov, t, tmdb_id, tvdb=tvdb, imdb=imdb)
        if not ids:
            return PlainTextResponse("Art not available", status_code=404, headers=missing if ids_certain else {"Cache-Control": "no-store"})
        lang = _lang_from_locale(locale or _cfg_ui_locale()) or ""
        data, certain = prov.lookup(t, ids)
        row = prov.pick_from(t, data, art_kind, lang=lang, disc_type=disc_type, season=season, textless=art_kind == "background")
        found = _fanart_file(row)
        if not found:
            return PlainTextResponse("Art not available", status_code=404, headers=missing if ids_certain and certain else {"Cache-Control": "no-store"})
        path, mime = found
        return FileResponse(path, media_type=mime, headers={"Cache-Control": _ART_CACHE_KEEP})
    except Exception:
        LOG.warning("fanart.tv art fetch failed")
        return PlainTextResponse("Art not available", status_code=404, headers={"Cache-Control": "no-store"})


@router.post("/api/fanart/save", tags=["metadata"])
def api_fanart_save(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    try:
        cfg = load_config() or {}
        block = _fanart_block(cfg)
        key = str((payload or {}).get("api_key") or "").strip()
        personal = str((payload or {}).get("personal_api_key") or "").strip()
        if _fanart_masked(key):
            key = str(block.get("api_key") or "").strip()
        if _fanart_masked(personal):
            personal = str(block.get("personal_api_key") or "").strip()
        prov = _fanart_provider()
        if prov is None:
            return {"ok": False, "error": "fanart.tv provider unavailable"}
        ok, error = prov.check_key(key, personal)
        if not ok:
            return {"ok": False, "error": error}
        cfg["fanart"] = {**block, "enabled": True, "api_key": key, "personal_api_key": personal}
        save_config(cfg)
        return {"ok": True}
    except Exception:
        LOG.warning("fanart.tv key save failed")
        return {"ok": False, "error": "fanart.tv key save failed"}


@router.post("/api/fanart/settings", tags=["metadata"])
def api_fanart_settings(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    try:
        cfg = load_config() or {}
        block = _fanart_block(cfg)
        if isinstance((payload or {}).get("enabled"), bool):
            block["enabled"] = payload["enabled"]
        for name in ("logos", "backgrounds"):
            value = (payload or {}).get(name)
            if isinstance(value, bool) or (isinstance(value, str) and value in _FANART_ART_MODES):
                block[name] = _fanart_art_mode(value)
        if isinstance((payload or {}).get("compress"), bool):
            block["compress"] = payload["compress"]
        if (payload or {}).get("nudge_dismissed") is True:
            block["nudge_dismissed"] = True
        cfg["fanart"] = block
        save_config(cfg)
        return {"ok": True, "enabled": block.get("enabled") is True, "logos": _fanart_art_mode(block.get("logos")), "backgrounds": _fanart_art_mode(block.get("backgrounds")), "compress": block.get("compress") is not False}
    except Exception:
        LOG.warning("fanart.tv settings save failed")
        return {"ok": False, "error": "fanart.tv settings save failed"}


@router.post("/api/fanart/disconnect", tags=["metadata"])
def api_fanart_disconnect() -> dict[str, Any]:
    try:
        cfg = load_config() or {}
        block = _fanart_block(cfg)
        cfg["fanart"] = {**block, "enabled": False, "api_key": "", "personal_api_key": ""}
        save_config(cfg)
        return {"ok": True}
    except Exception:
        LOG.warning("fanart.tv key delete failed")
        return {"ok": False, "error": "fanart.tv key delete failed"}


@router.get("/api/metadata/tmdb/season", tags=["metadata"])
def api_tmdb_season(
    tmdb: int = Query(..., ge=1),
    season: int = Query(..., ge=0),
    locale: str | None = Query(None),
) -> JSONResponse:
    provider = _tmdb_provider()
    if provider is None:
        return JSONResponse({"ok": False, "error": "metadata_unavailable"})
    eff_locale = locale or _cfg_ui_locale() or "en-US"
    try:
        data = provider._get(
            f"https://api.themoviedb.org/3/tv/{tmdb}/season/{season}",
            {"language": eff_locale},
            quiet_404=True,
        ) or {}
    except Exception:
        return JSONResponse({"ok": False, "error": "season_unavailable"})
    episodes = [
        {
            "episode": row.get("episode_number"),
            "name": row.get("name") or "",
            "air_date": row.get("air_date") or "",
            "runtime": row.get("runtime"),
            "overview": row.get("overview") or "",
            "vote_average": row.get("vote_average"),
            "vote_count": row.get("vote_count"),
            "has_still": bool(row.get("still_path")),
            "guest_stars": [
                {"id": person.get("id"), "name": person.get("name"),
                 "character": person.get("character") or "", "profile_path": person.get("profile_path") or ""}
                for person in row.get("guest_stars") or []
                if isinstance(person, dict) and person.get("name")
            ],
            "crew": [
                {"id": person.get("id"), "name": person.get("name"), "job": person.get("job") or ""}
                for person in row.get("crew") or []
                if isinstance(person, dict) and person.get("name")
                and (person.get("job") == "Director" or person.get("department") == "Writing"
                     or person.get("job") in {"Writer", "Screenplay", "Story", "Teleplay"})
            ],
        }
        for row in data.get("episodes") or []
        if isinstance(row, dict) and row.get("episode_number") is not None
    ]
    return JSONResponse(
        {
            "ok": True,
            "tmdb": tmdb,
            "season": season,
            "name": data.get("name") or "",
            "air_date": data.get("air_date") or "",
            "overview": _shorten(data.get("overview") or "", 400),
            "poster_path": data.get("poster_path") or "",
            "vote_average": data.get("vote_average") or 0,
            "episodes": episodes,
        },
        headers={"Cache-Control": "private, max-age=3600"},
    )



@router.get("/api/metadata/tmdb/collection", tags=["metadata"])
def api_tmdb_collection(collection: int = Query(..., ge=1), locale: str | None = Query(None)) -> JSONResponse:
    provider = _tmdb_provider()
    if provider is None:
        return JSONResponse({"ok": False, "error": "metadata_unavailable"})
    try:
        data = provider._get(f"https://api.themoviedb.org/3/collection/{collection}", {"language": locale or _cfg_ui_locale() or "en-US"}, quiet_404=True) or {}
        if not data.get("id"):
            return JSONResponse({"ok": False, "error": "collection_unavailable"})
        parts = [
            {"id": row["id"], "title": row.get("title") or "", "release_date": row.get("release_date") or "", "poster_path": row.get("poster_path") or ""}
            for row in data.get("parts") or [] if isinstance(row, dict) and row.get("id")
        ]
        parts.sort(key=lambda row: (row["release_date"] or "9999", row["id"]))
        return JSONResponse({"ok": True, "id": data["id"], "name": data.get("name") or "", "parts": parts[:100]}, headers={"Cache-Control": "private, max-age=3600"})
    except Exception:
        return JSONResponse({"ok": False, "error": "collection_unavailable"})


@router.get("/api/metadata/tmdb/person", tags=["metadata"])
def api_tmdb_person(person: int = Query(..., ge=1), locale: str | None = Query(None)) -> JSONResponse:
    provider = _tmdb_provider()
    if provider is None:
        return JSONResponse({"ok": False, "error": "metadata_unavailable"})
    try:
        data = provider._get(f"https://api.themoviedb.org/3/person/{person}", {"language": locale or _cfg_ui_locale() or "en-US", "append_to_response": "combined_credits"}, quiet_404=True) or {}
        if not data.get("id"):
            return JSONResponse({"ok": False, "error": "person_unavailable"})
        credits = []
        seen = set()
        for row in sorted((row for row in (data.get("combined_credits") or {}).get("cast") or [] if isinstance(row, dict)), key=lambda row: float(row.get("popularity") or 0), reverse=True):
            kind = row.get("media_type")
            key = (kind, row.get("id"))
            if kind not in {"movie", "tv"} or not row.get("id") or key in seen or row.get("adult"):
                continue
            seen.add(key)
            credits.append({"id": row["id"], "type": "movie" if kind == "movie" else "show", "title": row.get("title") or row.get("name") or "", "date": row.get("release_date") or row.get("first_air_date") or "", "character": row.get("character") or "", "poster_path": row.get("poster_path") or ""})
        return JSONResponse({"ok": True, "id": data["id"], "name": data.get("name") or "", "biography": data.get("biography") or "", "profile_path": data.get("profile_path") or "", "credits": credits[:24]}, headers={"Cache-Control": "private, max-age=3600"})
    except Exception:
        return JSONResponse({"ok": False, "error": "person_unavailable"})


class MetadataResolveIn(BaseModel):
    entity: str | None = None
    ids: dict[str, Any]
    locale: str | None = None
    need: dict[str, Any] | None = None
    strategy: str | None = None


@router.get("/api/metadata/search", tags=["metadata"])
def api_metadata_search(
    q: str = Query(..., min_length=2),
    typ: str = Query("movie"),
    year: int | None = Query(None),
    limit: int = Query(10, ge=1, le=20),
) -> JSONResponse:
    cfg = load_config() or {}
    api_key = ((cfg.get("tmdb") or {}).get("api_key") or "").strip()
    if not api_key:
        return JSONResponse(
            {"ok": False, "error": "TMDb key missing"},
            status_code=200,
        )

    entity = _norm_media_type(typ)
    base = "movie" if entity == "movie" else "tv"

    url = f"https://api.themoviedb.org/3/search/{base}"
    params: dict[str, Any] = {
        "api_key": api_key,
        "query": q,
        "include_adult": False,
        "language": (cfg.get("ui") or {}).get("locale") or "en-US",
        "page": 1,
    }
    if year:
        if base == "movie":
            params["year"] = year
        else:
            params["first_air_date_year"] = year

    data = _tmdb_get_json(url, params, timeout=8)
    if not isinstance(data, dict):
        LOG.warning("TMDb search failed")
        return JSONResponse({"ok": False, "error": "search failed"}, status_code=200)

    out: list[dict[str, Any]] = []
    for raw in (data.get("results") or [])[:limit]:
        tmdb_id = raw.get("id")
        if not tmdb_id:
            continue
        title = raw.get("title") or raw.get("name") or ""
        date = raw.get("release_date") or raw.get("first_air_date") or ""
        year_val = int(date.split("-", 1)[0]) if date else None

        out.append(
            {
                "tmdb": tmdb_id,
                "type": entity,
                "title": title,
                "year": year_val,
                "overview": _shorten(raw.get("overview") or "", 240),
                "poster_path": raw.get("poster_path"),
                "vote_average": raw.get("vote_average"),
                "vote_count": raw.get("vote_count") or 0,
                "genre_ids": raw.get("genre_ids") or [],
            }
        )

    return JSONResponse({"ok": True, "results": out})


def trending_titles(cfg: dict[str, Any], typ: str, limit: int, *, max_retries: int | None = None) -> list[dict[str, Any]] | None:
    api_key = ((cfg.get("tmdb") or {}).get("api_key") or "").strip()
    entity = _norm_media_type(typ)
    base = "movie" if entity == "movie" else "tv"
    params: dict[str, Any] = {"api_key": api_key, "language": (cfg.get("ui") or {}).get("locale") or "en-US"}
    data = _tmdb_get_json(f"https://api.themoviedb.org/3/trending/{base}/week", params, timeout=8, max_retries=max_retries) if api_key else None
    if not isinstance(data, dict):
        return None
    out: list[dict[str, Any]] = []
    for raw in data.get("results") or []:
        tmdb_id = raw.get("id")
        if not tmdb_id or raw.get("adult"):
            continue
        date = raw.get("release_date") or raw.get("first_air_date") or ""
        out.append({
            "tmdb": tmdb_id,
            "type": entity,
            "title": raw.get("title") or raw.get("name") or "",
            "year": int(date.split("-", 1)[0]) if date[:4].isdigit() else None,
            "overview": _shorten(raw.get("overview") or "", 240),
            "poster_path": raw.get("poster_path"),
            "vote_average": raw.get("vote_average"),
        })
        if len(out) >= limit:
            break
    return out


@router.get("/api/metadata/trending", tags=["metadata"])
def api_metadata_trending(
    typ: str = Query("movie"),
    limit: int = Query(12, ge=1, le=20),
) -> JSONResponse:
    cfg = load_config() or {}
    if not ((cfg.get("tmdb") or {}).get("api_key") or "").strip():
        return JSONResponse({"ok": False, "error": "TMDb key missing"}, status_code=200)
    out = trending_titles(cfg, typ, limit)
    if out is None:
        return JSONResponse({"ok": False, "error": "trending failed"}, status_code=200)
    return JSONResponse({"ok": True, "results": out})


@router.post("/api/metadata/resolve", tags=["metadata"])
def api_metadata_resolve(
    request: Request,
    payload: MetadataResolveIn = Body(...),
) -> JSONResponse:
    _METADATA, _, _ = _env()
    if _METADATA is None:
        return JSONResponse(
            {"ok": False, "error": "MetadataManager not available"},
            status_code=500,
        )
    try:
        entity = _norm_media_type(payload.entity)
        base_ids: dict[str, Any] = payload.ids or {}
        _meta_debug(
            "metadata_resolve_request",
            caller=_debug_caller(request),
            entity=payload.entity or entity,
            normalized=entity,
            tmdb_id=base_ids.get("tmdb"),
        )
        res = (
            _METADATA.resolve(
                entity=entity,
                ids=base_ids,
                locale=payload.locale,
                need=payload.need,
                strategy=payload.strategy or "first_success",
            )
            or {}
        )

        if not isinstance(res, dict):
            res = {}
        res.setdefault("type", entity)

        ids = res.get("ids") or {}
        if not isinstance(ids, dict):
            ids = {}
        tmdb_id = None
        if isinstance(base_ids, dict):
            tmdb_id = base_ids.get("tmdb")
        if not tmdb_id:
            tmdb_id = ids.get("tmdb")

        resolved_entity = entity
        if tmdb_id:
            resolved_entity = _resolve_entity(
                entity,
                tmdb_id,
                title=base_ids.get("title") if isinstance(base_ids, dict) else None,
                year=base_ids.get("year") if isinstance(base_ids, dict) else None,
                imdb_id=base_ids.get("imdb") if isinstance(base_ids, dict) else None,
                tvdb_id=base_ids.get("tvdb") if isinstance(base_ids, dict) else None,
                locale=payload.locale,
            )
        res["resolved_type"] = resolved_entity

        if tmdb_id and not ids.get("imdb"):
            extra_ids = _tmdb_external_ids(resolved_entity, tmdb_id)
            imdb_id = extra_ids.get("imdb")
            if imdb_id:
                ids["imdb"] = imdb_id
            tvdb_id = extra_ids.get("tvdb")
            if tvdb_id and not ids.get("tvdb"):
                ids["tvdb"] = tvdb_id

        res["ids"] = ids

        return JSONResponse({"ok": True, "result": res})
    except Exception:
        LOG.exception("Metadata resolve failed")
        return JSONResponse(
            {"ok": False, "error": "metadata_resolve_failed"},
            status_code=500,
        )


@router.post("/api/metadata/bulk", tags=["metadata"])
def api_metadata_bulk(
    request: Request,
    payload: dict[str, Any] = Body(
        ..., description="items[] with {type|entity|media_type, tmdb}; need{} optional"
    ),
    overview: str | None = Query(
        "full",
        description="none|short|full",
    ),
    locale: str | None = Query(
        None,
        description="e.g., 'nl-NL'",
    ),
) -> JSONResponse:
    cfg = load_config() or {}
    _METADATA, base_cache, _ = _env()
    last_sync_epoch = StateStore(CONFIG).last_sync_epoch()
    api_key = ((cfg.get("tmdb") or {}).get("api_key") or "").strip()
    md_cfg = (cfg.get("metadata") or {})
    bulk_max = int(md_cfg.get("bulk_max", 300))
    default_workers = 6

    items = (payload or {}).get("items") or []
    if not isinstance(items, list) or not items:
        return JSONResponse(
            {
                "ok": False,
                "error": "Body must include a non-empty 'items' array.",
                "missing_tmdb_key": not bool(api_key),
            },
            status_code=200,
        )
    items = items[:bulk_max]

    req_need = (payload or {}).get("need") or {
        "overview": True,
        "tagline": True,
        "runtime_minutes": True,
        "score": True,
    }
    req_need = dict(req_need, overview=(overview != "none"))
    eff_locale = (
        locale
        or md_cfg.get("locale")
        or (cfg.get("ui") or {}).get("locale")
        or None
    )

    try:
        requested_workers = int((payload or {}).get("concurrency") or default_workers)
    except Exception:
        requested_workers = default_workers
    workers = max(1, min(requested_workers, 12))

    first = items[0] if items else {}
    _meta_debug(
        "metadata_bulk_request",
        caller=_debug_caller(request),
        count=len(items),
        workers=workers,
        first_type=(first.get("type") or first.get("entity") or first.get("media_type")) if isinstance(first, dict) else None,
        first_tmdb=(first.get("tmdb") or first.get("id")) if isinstance(first, dict) else None,
    )

    def _fetch_one(item: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        typ = _norm_media_type(
            item.get("type")
            or item.get("entity")
            or item.get("media_type")
        )
        tmdb_id = str(item.get("tmdb") or item.get("id") or "").strip()
        key = f"{typ}:{tmdb_id or 'UNKNOWN'}"
        if not tmdb_id:
            return key, {"ok": False, "error": "missing tmdb id"}
        item["type"] = typ
        raw_item_ids = item.get("ids")
        item_ids: dict[str, Any] = raw_item_ids if isinstance(raw_item_ids, dict) else {}
        try:
            meta = (
                get_meta(
                    api_key,
                    typ,
                    tmdb_id,
                    base_cache,
                    need=req_need,
                    locale=eff_locale,
                    title=item.get("title") or item_ids.get("title"),
                    year=item.get("year") or item_ids.get("year"),
                    imdb_id=item.get("imdb") or item_ids.get("imdb"),
                    tvdb_id=item.get("tvdb") or item_ids.get("tvdb"),
                )
                or {}
            )
        except Exception as e:
            LOG.exception("metadata resolver failed")
            return key, {"ok": False, "error": "resolver failed"}
        if not meta:
            return key, {"ok": False, "error": "no metadata"}
        keep = {
            "type",
            "title",
            "year",
            "ids",
            "runtime_minutes",
            "overview",
            "tagline",
            "images",
            "genres",
            "videos",
            "score",
            "vote_count",
            "certification",
            "release",
            "detail",
            "credits",
            "recommendations",
        }
        out: dict[str, Any] = {"type": meta.get("type") or typ}
        for k in keep:
            if k != "type" and k in meta:
                out[k] = meta[k]
        if meta.get("resolved_type"):
            out["resolved_type"] = meta["resolved_type"]
        if overview == "short" and out.get("overview"):
            out["overview"] = _shorten(out["overview"], 280)
        if "score" not in out:
            va: Any = (out.get("detail") or {}).get("vote_average") or meta.get(
                "vote_average"
            )
            try:
                out["score"] = int(round(float(va) * 10))
            except Exception:
                pass

        return key, {"ok": True, "meta": out}

    results: dict[str, Any] = {}
    fetched = 0
    if len(items) <= 8:
        for it in items:
            k, v = _fetch_one(it)
            results[k] = v
            if v.get("ok"):
                fetched += 1
    else:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            for fut in as_completed([ex.submit(_fetch_one, it) for it in items]):
                try:
                    k, v = fut.result()
                except Exception as e:
                    k, v = "unknown:0", {
                        "ok": False,
                        "error": "worker error",
                    }
                results[k] = v
                if v.get("ok"):
                    fetched += 1

    failed_keys = [k for k, v in results.items() if not v.get("ok")]
    _meta_debug(
        "metadata_bulk_done",
        caller=_debug_caller(request),
        count=len(items),
        fetched=fetched,
        failed=len(failed_keys),
    )

    return JSONResponse(
        {
            "ok": True,
            "count": len(items),
            "fetched": fetched,
            "missing_tmdb_key": not bool(api_key),
            "results": results,
            "last_sync_epoch": last_sync_epoch,
        },
        status_code=200,
    )
