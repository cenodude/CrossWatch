# /api/profileAPI.py
# CrossWatch - User Profile API
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

from api.view_cache import background_view

from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import Future
from typing import Any

import base64
import hashlib
import itertools
import json
import logging
import re
import secrets
import threading
import time
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

from fastapi import APIRouter, Body, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response

from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.public_url import public_url_allowed

from api.appAuthAPI import (
    ADMIN_USER_ID,
    COOKIE_NAME,
    MIN_PASSWORD_LENGTH,
    _admin_identity,
    _audit,
    _cfg_auth,
    _cfg_pwd,
    _cfg_users,
    _clear_user_sessions_except,
    _iter_sessions,
    _normalize_app_user_id,
    _origin_allowed,
    _origin_blocked_response,
    _password_hash,
    _password_matches,
    RECOVERY_CODE_ITERATIONS,
    _prune_sessions,
    _public_session_state,
    _public_user,
    _sync_legacy_session,
    _totp_clean_code,
    _totp_enabled,
    _totp_new_secret,
    _totp_public,
    _totp_record_for_user,
    _totp_uri,
    _totp_verify,
    clean_user_preferences,
    current_user,
    effective_user_profile_id,
)
from cw_platform.collection_media import combine_media
from cw_platform.config_base import CONFIG as CONFIG_DIR, load_config, update_config
from cw_platform.id_map import canonical_key
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.profile_preferences import WIDGET_DISPLAY_KEYS, display_timezone
from cw_platform.ui_layout import merge_layout, resolved_layout
from cw_platform.user_profile_avatars import profile_avatar_url
from cw_platform.provider_instances import (
    DEFAULT_OVERVIEW_SCOPE,
    get_provider_block,
    instance_display_label,
    instances_for_user_profile,
    list_user_profiles,
    normalize_instance_id,
    provider_display_key,
    sanitize_instance_label,
)
from api.dashboardAPI import _dashboard_widgets_version
from api.watchlistAPI import _item_for_user_filter as _watchlist_item_for_user_filter
from api.watchlistAPI import _load_watchlist_state, _tmdb_api_key, _watchlist_version
from cw_platform.access_policy import clean_managed_permissions, managed_user_can_write, request_user, scope_state_to_instances
from services import hub_accounts, hub_missing, hub_tracker, profile_history, state_corrections
from services import profile_history_store as pstore
from services.media_scope import MediaScope
from services.dashboard_widgets import _tracker_feature_items
from services.watchlist import build_watchlist

router = APIRouter(prefix="/api/profile", tags=["profile"])
SHELF_MODES = ("synced", "shelf", "all", "unwatched", "not_on_server", "not_on_shelf")
_SHELF_BASE = {"unwatched": "shelf", "not_on_server": "shelf", "not_on_shelf": "all"}
_MEDIA_SERVERS = {"plex", "jellyfin", "emby", "silo", "tofa"}

_LOG = logging.getLogger("crosswatch.api.profile")

MAX_AVATAR_BYTES = 5 * 1024 * 1024
AVATAR_CACHE_HEADERS = {"Cache-Control": "private, max-age=31536000, immutable"}
AVATAR_THUMB_SIZE = 320
AVATAR_THUMB_MAX_PIXELS = 40_000_000
LINKED_AVATAR_PREFIX = "linked-"
AVATAR_TYPES = {
    "image/png": (".png", b"\x89PNG\r\n\x1a\n"),
    "image/jpeg": (".jpg", b"\xff\xd8\xff"),
    "image/webp": (".webp", b"RIFF"),
}
DEFAULT_AVATAR_SVG = b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128"><rect width="128" height="128" rx="64" fill="#202638"/><circle cx="64" cy="49" r="22" fill="#9fb3ff"/><path d="M28 110c5-25 21-38 36-38s31 13 36 38" fill="#9fb3ff"/></svg>'


def _json_error(error: str, status_code: int) -> JSONResponse:
    return JSONResponse({"ok": False, "error": error}, status_code=status_code, headers={"Cache-Control": "no-store"})


ProfileContext = tuple[dict[str, Any], dict[str, Any], str, dict[str, Any], dict[str, Any], str]


def _profile_context_from_config(cfg: dict[str, Any], request: Request) -> ProfileContext | JSONResponse:
    token = request.cookies.get(COOKIE_NAME)
    user = current_user(cfg, token)
    if not user:
        return _json_error("Unauthorized", 401)
    a = _cfg_auth(cfg)
    if user.get("is_admin"):
        return cfg, a, ADMIN_USER_ID, a, _admin_identity(a), str(token or "")
    uid = _normalize_app_user_id(user.get("id"))
    raw = _cfg_users(a, create=True).get(uid)
    if not uid or not isinstance(raw, dict):
        return _json_error("User not found", 404)
    return cfg, a, uid, raw, user, str(token or "")


def _profile_context(request: Request) -> ProfileContext | JSONResponse:
    return _profile_context_from_config(load_config() or {}, request)


def _profile_write(request: Request, mutator: Any) -> tuple[dict[str, Any], Any] | JSONResponse:
    if not _origin_allowed(request):
        return _origin_blocked_response()

    def _mutate(cfg: dict[str, Any]) -> Any:
        ctx = _profile_context_from_config(cfg, request)
        if isinstance(ctx, JSONResponse):
            return ctx
        return mutator(*ctx)

    cfg, result = update_config(_mutate)
    if isinstance(result, JSONResponse):
        return result
    return cfg, result


def _target_type(uid: str) -> str:
    return "admin_user" if uid == ADMIN_USER_ID else "managed_user"


def _account_password(a: dict[str, Any], uid: str, raw: dict[str, Any]) -> dict[str, Any] | None:
    pwd = _cfg_pwd(a) if uid == ADMIN_USER_ID else raw.get("password")
    return pwd if isinstance(pwd, dict) else None


def _avatar_dir() -> Path:
    path = Path(CONFIG_DIR) / "profile_avatars"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _avatar_path(filename: Any) -> Path | None:
    name = Path(str(filename or "")).name
    if not name or not re.fullmatch(r"[a-f0-9]{32}\.(png|jpg|webp)", name):
        return None
    root = _avatar_dir().resolve()
    path = (root / name).resolve()
    if root not in path.parents and path != root:
        return None
    return path


def _avatar_media_type_for_path(path: Path) -> str:
    suffix = path.suffix.lower()
    for media_type, (ext, _magic) in AVATAR_TYPES.items():
        if ext == suffix:
            return media_type
    return "image/png"


def _avatar_thumb(path: Path) -> Path | None:
    thumb = path.with_name(f"{path.stem}.thumb.webp")
    try:
        if thumb.exists() and thumb.stat().st_mtime_ns >= path.stat().st_mtime_ns:
            return thumb
        from PIL import Image, ImageOps

        with Image.open(path) as img:
            width, height = img.size
            if max(width, height) <= AVATAR_THUMB_SIZE or width * height > AVATAR_THUMB_MAX_PIXELS:
                return None
            img = ImageOps.exif_transpose(img)
            img = img.convert("RGBA" if "A" in img.getbands() or "transparency" in img.info else "RGB")
            img = ImageOps.fit(img, (AVATAR_THUMB_SIZE, AVATAR_THUMB_SIZE), Image.Resampling.LANCZOS)
            tmp = thumb.with_name(f"{thumb.name}.{secrets.token_hex(6)}.tmp")
            img.save(tmp, "WEBP", quality=84, method=4)
        tmp.replace(thumb)
        return thumb
    except Exception:
        return None


def _avatar_file_response(path: Path, media_type: str) -> FileResponse:
    thumb = _avatar_thumb(path)
    if thumb is not None:
        return FileResponse(thumb, media_type="image/webp", headers=AVATAR_CACHE_HEADERS)
    return FileResponse(path, media_type=media_type, headers=AVATAR_CACHE_HEADERS)


def _remove_avatar_file(path: Path) -> None:
    for target in (path, path.with_name(f"{path.stem}.thumb.webp")):
        try:
            target.unlink(missing_ok=True)
        except Exception:
            pass


def _linked_avatar_digest(url: str, version: int) -> str:
    source = f"{url}\0{version}".encode("utf-8", "surrogatepass")
    return hashlib.sha256(source).hexdigest()[:32]


def _linked_avatar_cache_path(url: str, version: int, content_type: str = "") -> Path | None:
    root = _avatar_dir().resolve()
    digest = _linked_avatar_digest(url, version)
    if content_type:
        avatar_type = AVATAR_TYPES.get(content_type)
        if not avatar_type:
            return None
        path = (root / f"{LINKED_AVATAR_PREFIX}{digest}{avatar_type[0]}").resolve()
        return path if root in path.parents else None
    for ext, _magic in AVATAR_TYPES.values():
        path = (root / f"{LINKED_AVATAR_PREFIX}{digest}{ext}").resolve()
        if root in path.parents and path.exists():
            return path
    return None


def _write_linked_avatar_cache(path: Path, data: bytes) -> bool:
    tmp = path.with_name(f"{path.name}.{secrets.token_hex(6)}.tmp")
    try:
        tmp.write_bytes(data)
        tmp.replace(path)
        return True
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except Exception:
            pass
    return False


def _linked_avatar_source(raw: dict[str, Any]) -> tuple[str, int]:
    candidates: list[tuple[str, Any]] = []
    plex_sso = raw.get("plex_sso")
    if isinstance(plex_sso, dict):
        candidates.append((str(plex_sso.get("linked_thumb") or plex_sso.get("thumb") or "").strip(), plex_sso.get("linked_at")))
    oidc = raw.get("oidc_identity")
    if isinstance(oidc, dict):
        candidates.append((str(oidc.get("picture") or "").strip(), oidc.get("linked_at")))
    oidc_user = raw.get("oidc")
    if isinstance(oidc_user, dict):
        candidates.append((str(oidc_user.get("picture") or "").strip(), oidc_user.get("linked_at")))
    for url, updated_at in candidates:
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            continue
        try:
            version = int(updated_at or 0)
        except Exception:
            version = 0
        return url, version
    return "", 0


def _avatar_url(raw: dict[str, Any], user_id: Any = "") -> str:
    avatar = raw.get("avatar")
    version = 0
    if isinstance(avatar, dict):
        path = _avatar_path(avatar.get("file"))
        if path is not None and path.exists():
            try:
                version = max(int(avatar.get("updated_at") or 0), int(path.stat().st_mtime_ns // 1_000_000))
            except Exception:
                version = int(avatar.get("updated_at") or 0)
        else:
            path = None
    else:
        path = None
    if path is None:
        linked_url, linked_version = _linked_avatar_source(raw)
        if not linked_url:
            return ""
        version = linked_version
    uid = _normalize_app_user_id(user_id)
    if uid:
        return f"/api/profile/avatar/{uid}?ts={version}"
    return f"/api/profile/avatar?ts={version}"


class _LinkedAvatarRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: urllib.request.Request, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> urllib.request.Request | None:
        if not public_url_allowed(newurl, ("https",)):
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_LINKED_AVATAR_OPENER = urllib.request.build_opener(_LinkedAvatarRedirectHandler)


def _open_linked_avatar(req: urllib.request.Request) -> Any:
    return _LINKED_AVATAR_OPENER.open(req, timeout=8)


def _avatar_response(raw: dict[str, Any]) -> Response:
    avatar = raw.get("avatar")
    path = _avatar_path(avatar.get("file") if isinstance(avatar, dict) else "")
    if path is None or not path.exists():
        linked_url, version = _linked_avatar_source(raw)
        if linked_url:
            cached = _linked_avatar_cache_path(linked_url, version)
            if cached is not None:
                return _avatar_file_response(cached, _avatar_media_type_for_path(cached))
            if public_url_allowed(linked_url, ("https",)):
                try:
                    req = urllib.request.Request(linked_url, headers={"User-Agent": http_user_agent()})
                    with _open_linked_avatar(req) as res:
                        content_type = str(res.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
                        if content_type in AVATAR_TYPES:
                            data = res.read(MAX_AVATAR_BYTES + 1)
                            if len(data) <= MAX_AVATAR_BYTES:
                                cached = _linked_avatar_cache_path(linked_url, version, content_type)
                                if cached is not None and _write_linked_avatar_cache(cached, data):
                                    return _avatar_file_response(cached, content_type)
                                return Response(content=data, media_type=content_type, headers=AVATAR_CACHE_HEADERS)
                except Exception:
                    pass
        return Response(content=DEFAULT_AVATAR_SVG, media_type="image/svg+xml", headers={"Cache-Control": "no-store"})
    media_type = str((avatar or {}).get("content_type") or "image/png") if isinstance(avatar, dict) else "image/png"
    return _avatar_file_response(path, media_type)


def _profile_label(cfg: dict[str, Any], profile_id: Any) -> str:
    pid = str(profile_id or "").strip()
    if not pid:
        return ""
    for row in list_user_profiles(cfg):
        if str(row.get("id") or "") == pid:
            return str(row.get("label") or pid)
    return pid


def _public_profile(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], token: str | None) -> dict[str, Any]:
    user = _admin_identity(a) if uid == ADMIN_USER_ID else _public_user(uid, raw)
    user["display_name"] = str(raw.get("display_name") or user.get("display_name") or user.get("username") or "").strip()
    user["label"] = user["display_name"] or str(user.get("username") or "")
    user["avatar_url"] = _avatar_url(raw, uid) or ("" if uid == ADMIN_USER_ID else profile_avatar_url(cfg, user.get("profile_id")))
    user["profile_label"] = "Administrator" if uid == ADMIN_USER_ID else _profile_label(cfg, user.get("profile_id"))
    current_session, other_sessions = _public_session_state(a, token)
    other_sessions = [
        row for row in other_sessions
        if _normalize_app_user_id(row.get("user_id")) == uid
    ]
    user["current_session"] = current_session
    user["other_sessions"] = other_sessions
    user["other_session_count"] = len(other_sessions)
    user["recovery_codes_count"] = len(raw.get("recovery_codes") or []) if isinstance(raw.get("recovery_codes"), list) else 0
    user["created_at"] = int(raw.get("created_at") or 0)
    user["preferences"] = clean_user_preferences(raw.get("preferences"))
    if (user.get("is_admin") or "media_card" not in user["preferences"]) and "media_card" in (cfg.get("ui") or {}):
        user["preferences"]["media_card"] = "compact" if (cfg.get("ui") or {}).get("media_card") == "compact" else "full"
    return user


def _clean_display_name(value: Any, fallback: str) -> str:
    text = " ".join(str(value or "").strip().split())[:64]
    return text or fallback


def _decode_avatar(payload: dict[str, Any]) -> tuple[bytes, str] | JSONResponse:
    content_type = str(payload.get("content_type") or payload.get("type") or "").split(";", 1)[0].strip().lower()
    data = str(payload.get("data") or "")
    if data.startswith("data:"):
        head, _, body = data.partition(",")
        match = re.match(r"^data:([^;,]+);base64$", head, re.I)
        if match:
            content_type = match.group(1).lower()
        data = body
    if content_type not in AVATAR_TYPES:
        return _json_error("Unsupported image type", 400)
    try:
        raw = base64.b64decode(data, validate=True)
    except Exception:
        return _json_error("Invalid image data", 400)
    if not raw:
        return _json_error("Image is required", 400)
    if len(raw) > MAX_AVATAR_BYTES:
        return _json_error("Profile picture must be 5 MB or smaller", 413)
    _ext, magic = AVATAR_TYPES[content_type]
    if content_type == "image/webp":
        if not (raw.startswith(b"RIFF") and raw[8:12] == b"WEBP"):
            return _json_error("Invalid image file", 400)
    elif not raw.startswith(magic):
        return _json_error("Invalid image file", 400)
    return raw, content_type


def _generate_recovery_codes(raw: dict[str, Any]) -> list[str]:
    codes = [f"{secrets.token_hex(5).upper()}-{secrets.token_hex(5).upper()}" for _ in range(10)]
    raw["recovery_codes"] = [_password_hash(code, iterations=RECOVERY_CODE_ITERATIONS) for code in codes]
    return codes


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _collection_state(include_sync_users: bool = True) -> dict[str, Any]:
    try:
        state = StateStore(CONFIG_DIR).load_state_features({"collection"}, include_sync_users=include_sync_users) or {}
        return state_corrections.apply_corrections(state, {"collection"}) if isinstance(state, dict) else {}
    except Exception:
        from services.view_cache import STRICT_READ
        if STRICT_READ.get():
            raise
        return {}


def _collection_baseline_items(node: Any) -> dict[str, Any]:
    baseline = _as_dict(_as_dict(_as_dict(node).get("collection")).get("baseline"))
    items = baseline.get("items")
    return items if isinstance(items, dict) else {}


def _iter_collection_baselines(state: dict[str, Any]):
    providers = _as_dict(state.get("providers"))
    for provider, pnode in providers.items():
        prov = provider_display_key(provider)
        items = _collection_baseline_items(pnode)
        if items:
            yield prov, "default", items
        for instance, inode in _as_dict(_as_dict(pnode).get("instances")).items():
            items = _collection_baseline_items(inode)
            if items:
                yield prov, normalize_instance_id(instance), items


def _collection_user_filter(cfg: dict[str, Any], profile_id: str) -> dict[str, set[str]]:
    raw = instances_for_user_profile(cfg, profile_id) if profile_id else {}
    return {
        provider_display_key(provider): {normalize_instance_id(inst) for inst in (instances or [])}
        for provider, instances in raw.items()
    }


def _collection_source_allowed(user_filter: dict[str, set[str]], provider: str, instance: str) -> bool:
    if not user_filter:
        return True
    return normalize_instance_id(instance) in user_filter.get(provider_display_key(provider), set())


def _collection_media_type(item: dict[str, Any]) -> str:
    raw = str(item.get("type") or item.get("media_type") or item.get("art_type") or "").strip().lower()
    if raw in {"movie", "movies"}:
        return "movie"
    if raw in {"season", "seasons"}:
        return "season"
    if raw in {"episode", "episodes", "anime_episode"}:
        return "episode"
    if raw in {"show", "shows", "tv", "series", "anime"}:
        return "show"
    if item.get("episode") is not None or item.get("episode_number") is not None:
        return "episode"
    if item.get("season") is not None or item.get("season_number") is not None:
        return "season"
    return raw or "movie"


def _collection_date_sort(value: Any) -> float:
    if value is None:
        return 0.0
    try:
        ts = float(value)
        if ts > 100000000000:
            ts = ts / 1000
        if ts > 0:
            return ts
    except Exception:
        pass
    raw = str(value or "").strip()
    if not raw:
        return 0.0
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def _collection_first_text(item: dict[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        value = item.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return ""


def _collection_ids(item: dict[str, Any]) -> dict[str, Any]:
    ids = item.get("ids")
    out = dict(ids) if isinstance(ids, dict) else {}
    for key in ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mdblist"):
        for raw_key in (key, f"{key}_id"):
            if raw_key in item and item.get(raw_key) not in (None, ""):
                out.setdefault(key, item.get(raw_key))
    return out


def _collection_item_key(raw_key: Any, item: dict[str, Any]) -> str:
    try:
        key = canonical_key(item)
    except Exception:
        key = ""
    key = str(key or "").strip().lower()
    if key and key != "unknown:":
        return key
    return str(raw_key or "").strip().lower() or "unknown:"


def _collection_add_unique(target: list[Any], value: Any) -> None:
    if value in (None, ""):
        return
    if value not in target:
        target.append(value)


def _collection_merge_group(group: dict[str, Any], item: dict[str, Any], *, raw_key: str, provider: str, instance: str) -> None:
    ids = _collection_ids(item)
    base = group.setdefault("ids", {})
    if isinstance(base, dict):
        for key, value in ids.items():
            if value not in (None, ""):
                base.setdefault(key, value)
    for key in ("title", "series_title", "show_title", "name", "year", "release_year", "season", "season_number", "episode", "episode_number", "overview"):
        if group.get(key) in (None, "") and item.get(key) not in (None, ""):
            group[key] = item.get(key)
    raw_show_ids = item.get("show_ids")
    if isinstance(raw_show_ids, dict) and raw_show_ids:
        show_ids = group.setdefault("show_ids", {})
        if isinstance(show_ids, dict):
            for key, value in raw_show_ids.items():
                if value not in (None, ""):
                    show_ids.setdefault(str(key), value)
    for key in ("poster", "poster_url", "cover", "poster_cover", "backdrop_url", "background_url", "fanart"):
        if group.get(key) in (None, "") and item.get(key):
            group[key] = item.get(key)
    media_type = _collection_media_type(item)
    if group.get("type") in (None, ""):
        group["type"] = media_type
    collected_at = _collection_first_text(item, ("collected_at", "added_at", "date_added", "created_at", "datecreated", "date"))
    library = _collection_first_text(item, ("library_title", "library_name", "section_title", "section_name", "collection_name"))
    source: dict[str, Any] = {
        "provider": provider,
        "instance": normalize_instance_id(instance),
        "key": raw_key,
        "collected_at": collected_at,
    }
    if library:
        source["library"] = library
    fmt, media = combine_media([(item.get("format"), item.get("media_info"))]) if item.get("format") or item.get("media_info") else ("", {})
    quality = {key: value for key, value in (("format", fmt), ("resolution", media.get("resolution")), ("hdr", media.get("hdr"))) if value}
    if quality:
        source["quality"] = quality
    sources = group.setdefault("collection_sources", [])
    if isinstance(sources, list):
        sources.append(source)
    by_provider = group.setdefault("sources_by_provider", {})
    if isinstance(by_provider, dict):
        insts = by_provider.setdefault(provider.lower(), [])
        if isinstance(insts, list):
            _collection_add_unique(insts, normalize_instance_id(instance))
    libraries = group.setdefault("libraries", [])
    if isinstance(libraries, list):
        _collection_add_unique(libraries, library)
    dates = group.setdefault("_collection_dates", [])
    if isinstance(dates, list):
        _collection_add_unique(dates, collected_at)
    if item.get("format") or item.get("media_info"):
        media_entries = group.setdefault("_media_entries", [])
        if isinstance(media_entries, list):
            media_entries.append((item.get("format"), item.get("media_info")))


def _collection_finalize_group(key: str, group: dict[str, Any]) -> dict[str, Any]:
    dates = [d for d in group.pop("_collection_dates", []) if d]
    dates_sorted = sorted(dates, key=_collection_date_sort)
    media_format, media_info = combine_media(group.pop("_media_entries", None) or [])
    raw_sources = group.get("collection_sources")
    sources: list[Any] = raw_sources if isinstance(raw_sources, list) else []
    providers = sorted({str(src.get("provider") or "").lower() for src in sources if isinstance(src, dict) and src.get("provider")})
    instances = sorted({
        f"{str(src.get('provider') or '').lower()}:{normalize_instance_id(src.get('instance'))}"
        for src in sources if isinstance(src, dict) and src.get("provider")
    })
    out = dict(group)
    out["key"] = key
    out["collection_key"] = key
    out["type"] = _collection_media_type(out)
    out["title"] = _collection_first_text(out, ("title", "series_title", "show_title", "name")) or "Untitled"
    out["providers"] = providers
    out["owned_provider_count"] = len(providers)
    out["owned_instance_count"] = len(instances)
    out["owned_count"] = len(sources)
    show_ids = out.get("show_ids")
    if isinstance(show_ids, dict) and show_ids and out["type"] in {"episode", "season"}:
        ids = out.get("ids")
        if not isinstance(ids, dict):
            ids = {}
        else:
            ids = dict(ids)
        for src, dst in (("tmdb", "tmdb_show"), ("imdb", "imdb_show"), ("tvdb", "tvdb_show")):
            value = show_ids.get(src)
            if value not in (None, "") and not ids.get(dst):
                ids[dst] = value
        out["ids"] = ids
    out["first_collected_at"] = dates_sorted[0] if dates_sorted else ""
    out["last_collected_at"] = dates_sorted[-1] if dates_sorted else ""
    out["collected_at"] = out["last_collected_at"]
    out["sources"] = providers
    out.pop("format", None)
    out.pop("media_info", None)
    if media_format:
        out["format"] = media_format
    if media_info:
        out["media_info"] = media_info
    return out


_COLLECTION_INDEXES: "OrderedDict[tuple, CollectionIndex]" = OrderedDict()
_COLLECTION_INDEX_MAX = 8
_COLLECTION_CACHE_LOCK = threading.Lock()
_COLLECTION_BUILDS: dict[tuple, Future] = {}
_COLLECTION_SEQ = itertools.count()
_COLLECTION_LATEST: dict[str, int] = {}
_COLLECTION_SETTLED: dict[str, "CollectionIndex"] = {}


def _build_collection_index(
    state: dict[str, Any],
    cfg: dict[str, Any],
    profile_id: str,
) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, int]]:
    user_filter = _collection_user_filter(cfg, profile_id)
    if profile_id and not user_filter:
        user_filter = {"__NONE__": {"__NONE__"}}
    groups: dict[str, dict[str, Any]] = {}
    excluded = hub_accounts.excluded(cfg, "collection")
    ready = hub_accounts.set_up(cfg)
    for prov, inst, items in _iter_collection_baselines(state):
        ref = (provider_display_key(prov), normalize_instance_id(inst))
        if not _collection_source_allowed(user_filter, prov, inst) or ref in excluded or ref not in ready:
            continue
        for raw_key, raw_item in items.items():
            if not isinstance(raw_item, dict):
                continue
            item = dict(raw_item)
            key = _collection_item_key(raw_key, item)
            _collection_merge_group(groups.setdefault(key, {}), item, raw_key=str(raw_key), provider=prov, instance=inst)
    items = [_collection_finalize_group(key, group) for key, group in groups.items()]
    counts: dict[str, int] = {"all": len(items), "movie": 0, "show": 0, "season": 0, "episode": 0}
    provider_counts: dict[str, int] = {}
    for item in items:
        typ = _collection_media_type(item)
        counts[typ] = counts.get(typ, 0) + 1
        for prov in item.get("providers") or []:
            provider_counts[str(prov).lower()] = provider_counts.get(str(prov).lower(), 0) + 1
    return items, counts, provider_counts


_COLLECTION_KINDS = {"": "type IN ('movie', 'show')", "movie": "type = 'movie'", "show": "type = 'show'"}


class CollectionIndex:
    def __init__(self, store: pstore.IndexStore, summary: dict[str, Any]) -> None:
        self.store = store
        self.counts: dict[str, int] = dict(summary.get("counts") or {})
        self.providers: dict[str, int] = dict(summary.get("providers") or {})
        self.expected: dict[str, set[str]] = dict(summary.get("expected") or {})
        self.missing: dict[str, int] = dict(summary.get("missing") or {})
        self.partial = int(summary.get("partial") or 0)
        self.total = int(summary.get("total") or 0)
        self.built_at = float(summary.get("_store_built") or 0.0)
        self.type_counts: dict[str, tuple[dict[str, int], dict[str, int], int]] = {}

    def available(self) -> bool:
        return self.store.available()

    def rows(self, positions: list[int]) -> list[dict[str, Any]]:
        found = self.store.rows(positions)
        return [found[pos] for pos in positions if pos in found]

    def first_with_shelf(self, key: str) -> dict[str, Any] | None:
        found = self.rows([pos for (pos,) in self.store.query("SELECT pos FROM rows WHERE shelf = ? ORDER BY pos LIMIT 1", (key,))])
        return found[0] if found else None

    def on_server_shelves(self, keys: Any) -> set[str]:
        wanted = [str(key) for key in keys if key]
        found: set[str] = set()
        for start in range(0, len(wanted), pstore.CHUNK):
            part = wanted[start:start + pstore.CHUNK]
            found.update(shelf for (shelf,) in self.store.query(
                f"SELECT DISTINCT shelf FROM rows WHERE on_server = 1 AND shelf IN ({','.join('?' * len(part))})", part))
        return found

    def search_titles(self, needle: str, limit: int, *, kind: str = "", browse: bool = False) -> list[dict[str, Any]]:
        if (not needle and not browse) or limit < 1:
            return []
        return self._hits([pos for (pos,) in self.store.query(
            f"SELECT pos FROM rows WHERE {_COLLECTION_KINDS.get(kind, _COLLECTION_KINDS[''])} AND instr(title_sort, ?) > 0"
            " ORDER BY instr(title_sort, ?) = 1 DESC, epoch DESC, pos LIMIT ?",
            (needle, needle, int(limit)),
        )])

    def search_ids(self, needles: list[str], limit: int, *, kind: str = "") -> list[dict[str, Any]]:
        marks = [f" {needle} " for needle in needles if needle]
        if not marks or limit < 1:
            return []
        return self._hits([pos for (pos,) in self.store.query(
            f"SELECT pos FROM rows WHERE {_COLLECTION_KINDS.get(kind, _COLLECTION_KINDS[''])} AND ("
            + " OR ".join("instr(' ' || search || ' ', ?) > 0" for _mark in marks) + ") ORDER BY epoch DESC, pos LIMIT ?",
            (*marks, int(limit)),
        )])

    def _hits(self, found: list[int]) -> list[dict[str, Any]]:
        hits: list[dict[str, Any]] = []
        for row in self.rows(found):
            ids = dict(row.get("ids") or {}) if isinstance(row.get("ids"), dict) else {}
            kind = "movie" if _collection_media_type(row) == "movie" else "show"
            hits.append({"kind": kind, "type": kind, "title": str(row.get("title") or ""), "year": row.get("year"),
                         "ids": ids, "tmdb": ids.get("tmdb") or None, "rating": None, "count": 1})
        return hits

    def get(self, token: str, default: Any = None) -> Any:
        positions = self.store.token_positions(token)
        return self.rows(positions) if positions else default


def _collection_token_text(values: Any) -> str:
    found = sorted({str(value) for value in values})
    return "\x1e" + "\x1e".join(found) + "\x1e" if found else ""


def _collection_title_key(item: dict[str, Any]) -> str:
    return str(item.get("title") or "").lower()


def _collection_year_key(item: dict[str, Any]) -> int:
    try:
        return int(str(item.get("year") or 0)[:4])
    except (TypeError, ValueError):
        return 0


def _collection_search_text(item: dict[str, Any]) -> str:
    ids = [f"{name}:{value}" for group in (item.get("ids"), item.get("show_ids")) if isinstance(group, dict)
           for name, value in group.items() if value not in (None, "") and not isinstance(value, dict)]
    return " ".join(
        str(value or "")
        for value in (
            item.get("title"),
            item.get("series_title"),
            item.get("show_title"),
            item.get("year"),
            item.get("key"),
            " ".join(str(p) for p in item.get("providers") or []),
            " ".join(str(lib) for lib in item.get("libraries") or []),
            " ".join(ids),
        )
    ).lower()


def _collection_row_columns(expected: dict[str, set[str]]) -> Any:
    def columns(item: dict[str, Any]) -> tuple[Any, ...]:
        typ = _collection_media_type(item)
        providers = _collection_item_providers(item)
        return (
            str(item.get("key") or ""),
            typ,
            _collection_date_sort(item.get("last_collected_at")),
            _collection_year_key(item),
            _collection_title_key(item),
            _collection_token_text(providers),
            _collection_token_text(expected.get(typ, set()) - providers) if expected else "",
            _collection_search_text(item),
            _shelf_key(item),
            int(not providers.isdisjoint(_MEDIA_SERVERS)),
        )

    return columns


def _collection_write(state: Any, cfg: dict[str, Any], profile_id: str, key: tuple | None) -> CollectionIndex:
    started = time.time()
    items, counts, provider_counts = _build_collection_index(_as_dict(state() if callable(state) else state), cfg, profile_id)
    expected = _collection_expected(items)
    missing, partial = _collection_coverage(items, expected)
    summary = {"counts": counts, "providers": provider_counts, "expected": expected, "missing": missing, "partial": partial,
               "total": len(items), "_store_built": started}
    builders = {"columns": _collection_row_columns(expected), "tokens": _collection_tmdb_keys,
                "tables": pstore.COLLECTION_TABLES, "names": pstore.COLLECTION_COLUMNS}
    if key is None:
        return CollectionIndex(pstore.write_memory(summary, items, **builders), summary)
    path = pstore.file_for(key, ("collection", profile_id))
    try:
        store = pstore.write_file(path, {**summary, "_store_schema": pstore.COLLECTION_SCHEMA, "_store_key": repr(key)}, items, **builders)
    except Exception as exc:
        _LOG.warning("collection_index_save_failed rows=%s error=%s", len(items), exc)
        return CollectionIndex(pstore.write_memory(summary, items, **builders), summary)
    pstore.prune([path])
    return CollectionIndex(store, summary)


def _collection_held_paths() -> list[Path | None]:
    with _COLLECTION_CACHE_LOCK:
        found = [*_COLLECTION_INDEXES.values(), *_COLLECTION_SETTLED.values()]
    return [index.store.path for index in found]


pstore.hold(_collection_held_paths)


def _collection_open(key: tuple, profile_id: str) -> CollectionIndex | None:
    try:
        opened = pstore.open_file(pstore.file_for(key, ("collection", profile_id)), key, pstore.COLLECTION_SCHEMA)
    except Exception:
        return None
    return CollectionIndex(*opened) if opened else None


def _collection_previous(profile_id: str) -> CollectionIndex | None:
    with _COLLECTION_CACHE_LOCK:
        held = [found for key, found in reversed(_COLLECTION_INDEXES.items()) if key[0] == profile_id and found.available()]
        if held:
            return held[0]
        settled = _COLLECTION_SETTLED.get(profile_id)
        if settled is not None and settled.available():
            return settled
    try:
        opened = pstore.open_latest(("collection", profile_id), pstore.COLLECTION_SCHEMA)
    except Exception:
        opened = None
    if opened is None:
        return None
    found = CollectionIndex(*opened)
    with _COLLECTION_CACHE_LOCK:
        _COLLECTION_SETTLED[profile_id] = found
    return found


def _collection_key_ready(key: tuple, profile_id: str) -> bool:
    with _COLLECTION_CACHE_LOCK:
        hit = _COLLECTION_INDEXES.get(key)
        if hit is not None and hit.available():
            return True
    try:
        return pstore.file_for(key, ("collection", profile_id)).is_file()
    except OSError:
        return False


def collection_index_ready(profile_id: str) -> bool:
    try:
        return _collection_key_ready((profile_id, *collection_cache_fingerprint()), profile_id)
    except Exception:
        return True


def _collection_index(
    state: dict[str, Any] | Any,
    cfg: dict[str, Any],
    profile_id: str,
    cache_key: tuple | None,
    *,
    settle: bool = False,
) -> CollectionIndex:
    if cache_key is None:
        return _collection_write(state, cfg, profile_id, None)
    key = (profile_id, *cache_key)
    with _COLLECTION_CACHE_LOCK:
        hit = _COLLECTION_INDEXES.get(key)
        if hit is not None and hit.available():
            _COLLECTION_INDEXES.move_to_end(key)
            return hit
    if settle and not _collection_key_ready(key, profile_id):
        previous = _collection_previous(profile_id)
        if previous is not None and pstore.settle_allowed(previous.built_at) and _refresh_later("collection", profile_id):
            return previous
    with _COLLECTION_CACHE_LOCK:
        hit = _COLLECTION_INDEXES.get(key)
        if hit is not None and hit.available():
            _COLLECTION_INDEXES.move_to_end(key)
            return hit
        future = _COLLECTION_BUILDS.get(key)
        build = future is None
        if build:
            future = Future()
            _COLLECTION_BUILDS[key] = future
            seq = next(_COLLECTION_SEQ)
    assert future is not None
    if not build:
        return future.result()
    try:
        hit = _collection_open(key, profile_id) or _collection_write(state, cfg, profile_id, key)
        spare: list[CollectionIndex] = []
        with _COLLECTION_CACHE_LOCK:
            newest = seq >= _COLLECTION_LATEST.get(profile_id, -1)
            if newest:
                _COLLECTION_LATEST[profile_id] = seq
                settled = _COLLECTION_SETTLED.pop(profile_id, None)
                if settled is not None:
                    spare.append(settled)
                for stale in [found for found in _COLLECTION_INDEXES if found != key and found[0] == profile_id]:
                    spare.append(_COLLECTION_INDEXES.pop(stale))
            _COLLECTION_INDEXES[key] = hit
            while len(_COLLECTION_INDEXES) > _COLLECTION_INDEX_MAX:
                _COLLECTION_INDEXES.popitem(last=False)
        if newest and hit.store.path is not None:
            pstore.drop_files(group=("collection", profile_id), keep=[hit.store.path], spare=[found.store.path for found in spare if found.store.path is not None])
        future.set_result(hit)
        return hit
    except BaseException as exc:
        future.set_exception(exc)
        raise
    finally:
        with _COLLECTION_CACHE_LOCK:
            _COLLECTION_BUILDS.pop(key, None)


def _collection_ready(cfg: dict[str, Any], profile_id: str) -> CollectionIndex | None:
    cache_key = collection_cache_fingerprint()
    key = (profile_id, *cache_key)
    with _COLLECTION_CACHE_LOCK:
        hit = _COLLECTION_INDEXES.get(key)
        if hit is not None and hit.available():
            _COLLECTION_INDEXES.move_to_end(key)
            return hit
        building = key in _COLLECTION_BUILDS
    if not building and _collection_key_ready(key, profile_id):
        return _collection_index(_collection_state, cfg, profile_id, cache_key)
    _warm_once("collection", profile_id)
    return _collection_previous(profile_id)


def _search_history_index(cfg: dict[str, Any], profile_id: str, source: str) -> dict[str, Any] | None:
    wanted = profile_history.normalize_source(source)
    cache_key, _version, _feature = _history_index_key(cfg, profile_id, wanted)
    if cache_key is None:
        return None
    group = (wanted, profile_id)
    index = profile_history.saved_index(cache_key, group)
    if index is not None:
        return index
    _warm_once(wanted, profile_id)
    return profile_history.previous_index(group)


def clear_collection_indexes() -> None:
    with _COLLECTION_CACHE_LOCK:
        _COLLECTION_INDEXES.clear()
        _COLLECTION_SETTLED.clear()
    pstore.drop_files(source="collection")


_COLLECTION_CONFIG: dict[str, Any] = {}


def _collection_config_digest() -> str:
    from cw_platform.config_base import CONFIG
    from services.view_cache import digest

    path = Path(CONFIG_DIR) / "config.json"
    try:
        stat = path.stat()
    except OSError:
        return ""
    stamp = (str(path), stat.st_mtime_ns, stat.st_size)
    with _COLLECTION_CACHE_LOCK:
        if _COLLECTION_CONFIG.get("stamp") == stamp:
            return _COLLECTION_CONFIG["value"]
    try:
        if path.resolve() != (Path(CONFIG) / "config.json").resolve():
            return digest(stamp)
        cfg = load_config() or {}
        value = digest((
            hub_accounts.signature(cfg, "collection"),
            sorted((str(row.get("id") or ""), digest(row.get("instances") or {})) for row in list_user_profiles(cfg)),
        ))
    except Exception:
        return digest(stamp)
    with _COLLECTION_CACHE_LOCK:
        _COLLECTION_CONFIG.update(stamp=stamp, value=value)
    return value


def collection_cache_fingerprint() -> tuple:
    from cw_platform.local_db import state as sqlite_state

    from cw_platform.local_db import manual_policy as sqlite_manual_policy

    stamp = (sqlite_state.fingerprint(CONFIG_DIR, {"collection"}), sqlite_manual_policy.fingerprint(CONFIG_DIR, {"collection"}))
    return (stamp, _collection_config_digest())


def _collection_month_at(ts: float, zone: Any) -> str:
    if not ts:
        return ""
    moment = datetime.fromtimestamp(ts, tz=zone)
    return f"{moment.year:04d}-{moment.month:02d}"


def _collection_item_providers(item: dict[str, Any]) -> set[str]:
    return {str(prov).lower() for prov in item.get("providers") or []}


def _collection_expected(items: list[dict[str, Any]]) -> dict[str, set[str]]:
    expected: dict[str, set[str]] = {}
    for item in items:
        expected.setdefault(_collection_media_type(item), set()).update(_collection_item_providers(item))
    if len(set().union(*expected.values()) if expected else ()) < 2:
        return {}
    return expected


def _collection_gaps(item: dict[str, Any], expected: dict[str, set[str]]) -> set[str]:
    return expected.get(_collection_media_type(item), set()) - _collection_item_providers(item)


def _collection_coverage(items: list[dict[str, Any]], expected: dict[str, set[str]]) -> tuple[dict[str, int], int]:
    missing: dict[str, int] = {}
    partial = 0
    for item in items:
        gaps = _collection_gaps(item, expected)
        if not gaps:
            continue
        partial += 1
        for prov in gaps:
            missing[prov] = missing.get(prov, 0) + 1
    return missing, partial


def _shelf_key(item: dict[str, Any]) -> str:
    typ = _collection_media_type(item)
    if typ not in {"movie", "show"}:
        return ""
    ids = item.get("ids") if isinstance(item.get("ids"), dict) else {}
    tmdb = str((ids or {}).get("tmdb") or "").strip()
    if not tmdb.isdigit():
        return ""
    return f"{'movie' if typ == 'movie' else 'tv'}:{int(tmdb)}"


def _shelf_only_item(key: str, entry: dict[str, Any], info: dict[str, Any]) -> dict[str, Any]:
    added = str(entry.get("added_at") or "")
    item: dict[str, Any] = {
        "key": f"shelf:{key}",
        "collection_key": f"shelf:{key}",
        "type": entry.get("type") or "movie",
        "title": entry.get("title") or "Untitled",
        "ids": dict(entry.get("ids") or {}),
        "providers": [],
        "sources": [],
        "libraries": [],
        "owned_count": 0,
        "owned_provider_count": 0,
        "owned_instance_count": 0,
        "first_collected_at": added,
        "last_collected_at": added,
        "collected_at": added,
        "shelf": info,
        "shelf_only": True,
    }
    if entry.get("year"):
        item["year"] = entry["year"]
    return item


_HDR_STATS = {"dolby_vision": "Dolby Vision", "hdr10_plus": "HDR10+", "hdr10": "HDR10", "hlg": "HLG"}
_ATMOS = {"dolby_atmos", "dolby_digital_plus_atmos"}


def _shelf_stats(items: list[dict[str, Any]], owner: str) -> dict[str, Any]:
    stats: dict[str, Any] = {
        "titles": 0, "copies": 0, "formats": {}, "lent": 0, "spent": 0.0, "status": {}, "uhd": 0,
        "picture": {}, "decades": {},
    }
    for item in items:
        info = item.get("shelf")
        if not isinstance(info, dict):
            continue
        stats["titles"] += 1
        stats["copies"] += int(info.get("copies") or 0)
        status = str(info.get("status") or "owned")
        stats["status"][status] = stats["status"].get(status, 0) + 1
        for fmt, count in (info.get("per_format") or {}).items():
            stats["formats"][fmt] = stats["formats"].get(fmt, 0) + int(count or 0)
        if info.get("lent"):
            stats["lent"] += 1
        stats["spent"] += float(info.get("spent") or 0)
        media_raw = item.get("media_info")
        media: dict[str, Any] = media_raw if isinstance(media_raw, dict) else {}
        if "4k_bluray" in (info.get("formats") or []) or media.get("resolution") == "uhd_4k":
            stats["uhd"] += 1
        hdr = _HDR_STATS.get(str(media.get("hdr") or ""))
        if hdr:
            stats["picture"][hdr] = stats["picture"].get(hdr, 0) + 1
        if str(media.get("audio") or "") in _ATMOS:
            stats["picture"]["Dolby Atmos"] = stats["picture"].get("Dolby Atmos", 0) + 1
        try:
            year = int(str(item.get("year") or "")[:4])
        except ValueError:
            year = 0
        if year >= 1900:
            decade = f"{year // 10 * 10}s"
            stats["decades"][decade] = stats["decades"].get(decade, 0) + 1
    stats["spent"] = round(stats["spent"], 2)
    try:
        from services import shelf_store

        stats["currency"] = shelf_store.currency(owner)
    except Exception:
        stats["currency"] = ""
    return stats


def _shelf_matcher(wanted: str) -> Any:
    value = str(wanted or "").strip()
    if not value:
        return None
    kind, _, arg = value.partition(":")

    def keep(info: Any) -> bool:
        if not isinstance(info, dict):
            return False
        if kind == "lent":
            return bool(info.get("lent"))
        if kind == "format":
            return arg in (info.get("formats") or [])
        if kind == "location":
            return arg in (info.get("shelves") or [])
        if kind == "price":
            return not info.get("spent")
        return True

    return keep


def _on_server(item: dict[str, Any]) -> bool:
    return any(str(prov).lower() in _MEDIA_SERVERS for prov in item.get("providers") or [])


def _shelf_state(owner: str) -> tuple[dict[str, Any], dict[str, Any]]:
    try:
        from services import shelf_store

        stored = shelf_store.entries(owner)
        infos = shelf_store.summaries(owner) if stored else {}
    except Exception:
        stored, infos = {}, {}
    return stored, infos


def _shelf_info(infos: dict[str, Any], key: str, on_server: bool) -> Any:
    info = infos.get(key) if key else None
    if info is None:
        return None
    return {**info, "on_server": True} if on_server else info


def _collection_order(entries: list[list[Any]], wanted_sort: str) -> None:
    if wanted_sort == "price_desc":
        entries.sort(key=lambda entry: float((entry[4] or {}).get("spent") or -1), reverse=True)
    elif wanted_sort == "purchased_desc":
        entries.sort(key=lambda entry: (str((entry[4] or {}).get("purchased") or ""), entry[1]), reverse=True)
    elif wanted_sort == "title":
        entries.sort(key=lambda entry: (entry[2], entry[3]))
    elif wanted_sort == "title_desc":
        entries.sort(key=lambda entry: (entry[2], entry[3]), reverse=True)
    elif wanted_sort == "collected_at_asc":
        entries.sort(key=lambda entry: (entry[1], entry[2]))
    elif wanted_sort == "year_desc":
        entries.sort(key=lambda entry: (entry[3], entry[1]), reverse=True)
    elif wanted_sort == "year_asc":
        entries.sort(key=lambda entry: (entry[3] or 9999, entry[2]))
    else:
        entries.sort(key=lambda entry: (entry[1], entry[2]), reverse=True)


def _collection_materialize(index: CollectionIndex, chosen: list[list[Any]]) -> list[dict[str, Any]]:
    rows = index.store.rows([entry[0] for entry in chosen if not isinstance(entry[0], dict)])
    out: list[dict[str, Any]] = []
    for entry in chosen:
        if isinstance(entry[0], dict):
            out.append(entry[0])
            continue
        row = rows.get(entry[0])
        if row is not None:
            out.append({**row, "shelf": entry[4]} if entry[4] is not None else row)
    return out


def _collection_keep(index: CollectionIndex, entries: list[list[Any]], keep: Any) -> list[list[Any]]:
    kept: list[list[Any]] = []
    for start in range(0, len(entries), pstore.CHUNK):
        part = entries[start:start + pstore.CHUNK]
        for entry, item in zip(part, _collection_materialize(index, part)):
            if keep(item):
                kept.append(entry)
    return kept


def _collection_types(media_type: Any) -> tuple[str, ...]:
    wanted = str(media_type or "all").strip().lower()
    if wanted in {"", "all"}:
        return ()
    return ("movie", "show") if wanted == "movie_show" else (wanted,)


def _collection_synced_entries(
    index: CollectionIndex,
    infos: dict[str, Any],
    *,
    media_type: str,
    provider: str,
    coverage: str,
    missing: str,
    search: str,
    keep: Any,
) -> list[list[Any]]:
    where: list[str] = []
    params: list[Any] = []
    wanted_types = _collection_types(media_type)
    if wanted_types:
        where.append(f"type IN ({','.join('?' * len(wanted_types))})")
        params.extend(wanted_types)
    wanted_provider = str(provider or "").strip().lower()
    if wanted_provider:
        where.append("instr(providers, ?) > 0")
        params.append(f"\x1e{wanted_provider}\x1e")
    wanted_missing = str(missing or "").strip().lower()
    if index.expected and wanted_missing:
        where.append("instr(gaps, ?) > 0")
        params.append(f"\x1e{wanted_missing}\x1e")
    elif index.expected and str(coverage or "").strip().lower() in {"partial", "full"}:
        where.append("gaps != ''" if str(coverage).strip().lower() == "partial" else "gaps = ''")
    needle = str(search or "").strip().lower()
    if needle:
        where.append("instr(search, ?) > 0")
        params.append(needle)
    clause = f" WHERE {' AND '.join(where)}" if where else ""
    entries = [
        [pos, epoch or 0.0, title or "", year or 0, _shelf_info(infos, shelf or "", bool(on_server))]
        for pos, epoch, title, year, shelf, on_server in index.store.scan(
            f"SELECT pos, epoch, title_sort, year, shelf, on_server FROM rows{clause} ORDER BY pos", params
        )
    ]
    return entries if keep is None else _collection_keep(index, entries, keep)


def _collection_shelf_entries(
    index: CollectionIndex,
    shelf_data: tuple[dict[str, Any], dict[str, Any]],
    shelf_mode: str,
    watched: Any,
    needle: str,
) -> list[list[Any]]:
    stored, infos = shelf_data
    base = _SHELF_BASE.get(shelf_mode, shelf_mode)
    if base == "shelf" and not stored:
        return []
    hit = "instr(search, ?) > 0" if needle else "0"
    clause = " WHERE shelf != ''" if base == "shelf" else ""
    entries: list[list[Any]] = []
    seen: set[str] = set()
    for pos, epoch, title, year, shelf, on_server, typ, providers, found in index.store.scan(
        f"SELECT pos, epoch, title_sort, year, shelf, on_server, type, providers, {hit} FROM rows{clause} ORDER BY pos",
        [needle] if needle else [],
    ):
        info = _shelf_info(infos, shelf or "", bool(on_server))
        if info is None and base == "shelf":
            continue
        if info is not None:
            seen.add(shelf)
        entries.append([pos, epoch or 0.0, title or "", year or 0, info, typ or "", providers or "", bool(found), bool(on_server)])
    if stored and base in {"shelf", "all"}:
        for key, entry in stored.items():
            if key in seen:
                continue
            item = _shelf_only_item(key, entry, infos.get(key) or {})
            entries.append([
                item, _collection_date_sort(item.get("last_collected_at")), _collection_title_key(item), _collection_year_key(item),
                item.get("shelf"), _collection_media_type(item), _collection_token_text(_collection_item_providers(item)),
                bool(needle) and needle in _collection_search_text(item), _on_server(item),
            ])
    if shelf_mode == "not_on_server":
        return [entry for entry in entries if entry[4] and not entry[8]]
    if shelf_mode == "not_on_shelf":
        return [entry for entry in entries if not entry[4] and entry[8]]
    if shelf_mode == "unwatched" and callable(watched):
        shelved = [entry for entry in entries if entry[4]]
        out: list[list[Any]] = []
        for start in range(0, len(shelved), pstore.CHUNK):
            part = shelved[start:start + pstore.CHUNK]
            for entry, item in zip(part, _collection_materialize(index, part)):
                ids = item.get("ids") if isinstance(item.get("ids"), dict) else {}
                media = "movie" if entry[5] == "movie" else "show"
                if not watched(media, str((ids or {}).get("tmdb") or ""), str((ids or {}).get("imdb") or "")):
                    out.append(entry)
        return out
    return entries


def _collection_entry_counts(entries: list[list[Any]]) -> tuple[dict[str, int], dict[str, int]]:
    counts: dict[str, int] = {"all": len(entries), "movie": 0, "show": 0, "season": 0, "episode": 0}
    provider_counts: dict[str, int] = {}
    for entry in entries:
        counts[entry[5]] = counts.get(entry[5], 0) + 1
        for prov in entry[6].strip("\x1e").split("\x1e") if entry[6] else ():
            provider_counts[prov] = provider_counts.get(prov, 0) + 1
    return counts, provider_counts


def _collection_type_counts(index: CollectionIndex, wanted_type: str) -> tuple[dict[str, int], dict[str, int], int]:
    if wanted_type not in index.counts:
        return dict.fromkeys(index.providers, 0), dict.fromkeys(index.missing, 0), 0
    held = index.type_counts.get(wanted_type)
    if held is not None:
        return held
    provider_counts = dict.fromkeys(index.providers, 0)
    missing = dict.fromkeys(index.missing, 0)
    partial = 0
    for providers, gaps, count in index.store.scan(
        "SELECT providers, gaps, COUNT(*) FROM rows WHERE type = ? GROUP BY providers, gaps", [wanted_type]
    ):
        for prov in providers.strip("\x1e").split("\x1e") if providers else ():
            provider_counts[prov] = provider_counts.get(prov, 0) + count
        for prov in gaps.strip("\x1e").split("\x1e") if gaps else ():
            missing[prov] = missing.get(prov, 0) + count
        partial += count if gaps else 0
    index.type_counts[wanted_type] = (provider_counts, missing, partial)
    return index.type_counts[wanted_type]


def build_profile_collection_payload(
    state: dict[str, Any] | Any,
    cfg: dict[str, Any],
    *,
    profile_id: str = "",
    media_type: str = "all",
    provider: str = "",
    coverage: str = "all",
    missing: str = "",
    search: str = "",
    sort: str = "collected_at",
    page: int = 1,
    page_size: int = 48,
    cache_key: tuple | None = None,
    include_keys: bool = False,
    month: str = "",
    display_tz: str = "UTC",
    shelf: str = "synced",
    watched: Any = None,
    shelf_filter: str = "",
    shelf_owner: str = "administrator",
    keep: Any = None,
    settle: bool = False,
) -> dict[str, Any]:
    index = _collection_index(state, cfg, profile_id, cache_key, settle=settle)
    shelf_mode = str(shelf or "synced").strip().lower()
    if shelf_mode not in SHELF_MODES:
        shelf_mode = "synced"
    shelf_data = _shelf_state(shelf_owner)
    shelf_locations: list[str] = []
    synced = shelf_mode == "synced"
    wanted_types = _collection_types(media_type)
    if synced:
        expected = index.expected
        counts = dict(index.counts)
        if not wanted_types:
            provider_counts, missing_counts, partial = dict(index.providers), dict(index.missing), index.partial
        else:
            found = [_collection_type_counts(index, kind) for kind in wanted_types]
            provider_counts = {name: sum(part[0].get(name, 0) for part in found) for name in found[0][0]}
            missing_counts = {name: sum(part[1].get(name, 0) for part in found) for name in found[0][1]}
            partial = sum(part[2] for part in found)
        entries = _collection_synced_entries(
            index, shelf_data[1], media_type=media_type, provider=provider, coverage=coverage, missing=missing, search=search, keep=keep,
        )
    else:
        expected, missing_counts, partial = {}, {}, 0
        entries = _collection_shelf_entries(index, shelf_data, shelf_mode, watched, str(search or "").strip().lower())
        shelf_locations = sorted({name for entry in entries for name in ((entry[4] or {}).get("shelves") or [])}, key=str.lower)
        narrow = _shelf_matcher(shelf_filter) if shelf_mode != "not_on_shelf" else None
        if narrow is not None:
            entries = [entry for entry in entries if narrow(entry[4])]
        counts, provider_counts = _collection_entry_counts(entries)
        if wanted_types:
            entries = [entry for entry in entries if entry[5] in wanted_types]
            provider_counts = {**dict.fromkeys(provider_counts, 0), **_collection_entry_counts(entries)[1]}
        wanted_provider = str(provider or "").strip().lower()
        if wanted_provider:
            token = f"\x1e{wanted_provider}\x1e"
            entries = [entry for entry in entries if token in entry[6]]
        if keep is not None:
            entries = _collection_keep(index, entries, keep)
        if str(search or "").strip():
            entries = [entry for entry in entries if entry[7]]
    wanted_sort = str(sort or "collected_at").strip().lower()
    _collection_order(entries, wanted_sort)
    page = max(1, int(page or 1))
    page_size = min(120, max(1, int(page_size or 48)))
    months: list[dict[str, Any]] = []
    if wanted_sort in {"collected_at", "collected_at_asc"}:
        zone = display_timezone(display_tz)
        entry_months = [_collection_month_at(entry[1], zone) for entry in entries]
        month_counts: dict[str, int] = {}
        for key in entry_months:
            if key:
                month_counts[key] = month_counts.get(key, 0) + 1
        months = [{"month": key, "count": month_counts[key]} for key in sorted(month_counts, reverse=True)]
        wanted_month = str(month or "").strip()
        if wanted_month:
            for position, key in enumerate(entry_months):
                if key and (key <= wanted_month if wanted_sort == "collected_at" else key >= wanted_month):
                    page = position // page_size + 1
                    break
    total = len(entries)
    start = (page - 1) * page_size
    end = start + page_size

    payload: dict[str, Any] = {
        "ok": True,
        "items": _collection_materialize(index, entries[start:end]),
        "total": total,
        "page": page,
        "page_size": page_size,
        "has_more": end < total,
        "counts": counts,
        "months": months,
        "providers": [
            {"provider": key, "count": count, **({"missing": missing_counts.get(key, 0)} if expected else {})}
            for key, count in sorted(provider_counts.items())
        ],
        "shelf": shelf_mode,
    }
    if expected:
        payload["partial"] = partial
    if not synced:
        payload["shelf_stats"] = _shelf_stats(_collection_materialize(index, [entry for entry in entries if isinstance(entry[4], dict)]), shelf_owner)
        payload["shelf_locations"] = shelf_locations
        payload["shelf_filter"] = str(shelf_filter or "")
    if include_keys:
        limit = profile_history.SELECTION_MAX
        payload["selection"] = [_collection_selection_entry(item) for item in _collection_materialize(index, entries[:limit]) if item.get("key") and not item.get("shelf_only")]
        payload["selection_truncated"] = total > limit
    return payload


def _collection_selection_entry(item: dict[str, Any]) -> dict[str, Any]:
    raw_by_provider = item.get("sources_by_provider")
    by_provider: dict[str, Any] = raw_by_provider if isinstance(raw_by_provider, dict) else {}
    entry: dict[str, Any] = {
        "key": item["key"],
        "present": [
            {"provider": str(provider).upper(), "instance": str(instance or "default")}
            for provider, instances in by_provider.items()
            for instance in (instances if isinstance(instances, list) and instances else ["default"])
        ],
    }
    for field in ("type", "title", "year", "season", "episode", "ids", "show_ids"):
        if item.get(field) not in (None, "", [], {}):
            entry[field] = item[field]
    return entry


@router.get("/collection")
@background_view
def api_profile_collection(
    request: Request,
    media_type: str = Query("all", alias="type"),
    provider: str = Query(""),
    coverage: str = Query("all", max_length=16),
    missing: str = Query("", max_length=40),
    search: str = Query(""),
    sort: str = Query("collected_at"),
    page: int = Query(1, ge=1),
    page_size: int = Query(48, ge=1, le=120),
    user_profile: str = Query(""),
    include_keys: bool = Query(False),
    month: str = Query(""),
    display_tz: str = Query("UTC", max_length=128),
    shelf: str = Query("synced", max_length=16),
    shelf_filter: str = Query("", max_length=80),
    tracker_status: str = Query("", max_length=20),
    tracker_tag: str = Query("", max_length=40),
    tracker_instance: str = Query("", max_length=64),
    summary_only: bool = Query(False),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    profile_id = effective_user_profile_id(cfg, token, user_profile)
    if summary_only is True:
        index = _collection_index(_collection_state, cfg, profile_id, collection_cache_fingerprint(), settle=True)
        return JSONResponse({"ok": True, "total": index.total, "counts": index.counts,
                             "providers": [{"provider": key, "count": value} for key, value in sorted(index.providers.items())]},
                            headers={"Cache-Control": "no-store"})
    watched = None
    if str(shelf or "").strip().lower() == "unwatched":
        try:
            history_index, _version = _profile_history_index(cfg, profile_id, "synced")
            _resolve_imdb_rows(cfg, history_index)
            watched = lambda media, tmdb, imdb="": bool(tmdb or imdb) and bool(profile_history.rows_for_tmdb(history_index, media, tmdb, imdb))
        except Exception:
            watched = None
    payload = build_profile_collection_payload(
        _collection_state,
        cfg,
        profile_id=profile_id,
        media_type=media_type,
        provider=provider,
        coverage=coverage,
        missing=missing,
        search=search,
        sort=sort,
        page=page,
        page_size=page_size,
        cache_key=collection_cache_fingerprint(),
        settle=True,
        include_keys=include_keys,
        month=month,
        display_tz=display_tz,
        shelf=shelf,
        watched=watched,
        shelf_filter=shelf_filter,
        shelf_owner=_shelf_owner(ctx),
        keep=hub_tracker.note_matcher(cfg, request, user_profile, tracker_status, tracker_tag, tracker_instance),
    )
    payload["cw_tracker"] = hub_tracker.attach_notes(cfg, request, payload.get("items") or [], user_profile, tracker_instance)
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


def _shelf_entity(typ: str) -> str | None:
    t = str(typ or "").strip().lower()
    return "movie" if t == "movie" else "tv" if t in {"tv", "show"} else None


def _shelf_owner(ctx: Any) -> str:
    if ctx[2] == ADMIN_USER_ID:
        return ADMIN_USER_ID
    return re.sub(r"[^a-z0-9_-]", "-", _normalize_app_user_id(ctx[2]))[:64] or "unknown"


def _shelf_can_write(ctx: Any) -> bool:
    if ctx[2] == ADMIN_USER_ID:
        return True
    for source in (ctx[3], ctx[4]):
        perms = source.get("permissions") if isinstance(source, dict) else None
        if isinstance(perms, dict) and perms.get("write"):
            return True
    return False


def _shelf_writer(request: Request) -> tuple[str, JSONResponse | None]:
    if not _origin_allowed(request):
        return "", _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return "", ctx
    if not _shelf_can_write(ctx):
        return "", _json_error("You can not change your shelf", 403)
    return _shelf_owner(ctx), None


def _shelf_synced_media(cfg: dict[str, Any], token: str, entity: str, tmdb_id: int) -> dict[str, Any] | None:
    try:
        profile_id = effective_user_profile_id(cfg, token, "")
        item = _collection_index(_collection_state, cfg, profile_id, collection_cache_fingerprint(), settle=True).first_with_shelf(f"{entity}:{int(tmdb_id)}")
    except Exception:
        return None
    if item is None:
        return None
    media = item.get("media_info") if isinstance(item.get("media_info"), dict) else {}
    if not item.get("format") and not media:
        return None
    out: dict[str, Any] = {"providers": list(item.get("providers") or [])}
    if item.get("format"):
        out["format"] = item["format"]
    if media:
        out["media_info"] = dict(media)
    return out


@router.get("/shelf")
def api_profile_shelf_index(request: Request) -> JSONResponse:
    from services import shelf_store

    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    owner = _shelf_owner(ctx)
    items = shelf_store.summaries(owner)
    if items:
        try:
            profile_id = effective_user_profile_id(ctx[0], ctx[5], "")
            index = _collection_index(_collection_state, ctx[0], profile_id, collection_cache_fingerprint(), settle=True)
            for key in index.on_server_shelves(items):
                items[key] = {**items[key], "on_server": True}
        except Exception:
            pass
    return JSONResponse({"ok": True, "items": items, "currency": shelf_store.currency(owner), "can_edit": _shelf_can_write(ctx)}, headers={"Cache-Control": "no-store"})


@router.put("/shelf/settings")
def api_profile_shelf_settings(request: Request, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    from services import shelf_store

    owner, blocked = _shelf_writer(request)
    if blocked is not None:
        return blocked
    try:
        value = shelf_store.set_currency(owner, (payload or {}).get("currency"))
    except shelf_store.ShelfError as e:
        return _json_error(shelf_store.public_error(e), 400)
    return JSONResponse({"ok": True, "currency": value})


@router.get("/shelf/{typ}/{tmdb_id}")
def api_profile_shelf_entry(request: Request, typ: str, tmdb_id: int) -> JSONResponse:
    from services import shelf_store

    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    entity = _shelf_entity(typ)
    if entity is None or tmdb_id < 1:
        return _json_error("Invalid title", 400)
    entry = shelf_store.get(_shelf_owner(ctx), entity, tmdb_id)
    payload: dict[str, Any] = {"ok": True, "entry": entry, "can_edit": _shelf_can_write(ctx)}
    synced = _shelf_synced_media(ctx[0], ctx[5], entity, tmdb_id)
    if synced:
        payload["synced"] = synced
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@router.put("/shelf/{typ}/{tmdb_id}")
def api_profile_shelf_save(request: Request, typ: str, tmdb_id: int, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    from services import shelf_store

    owner, blocked = _shelf_writer(request)
    if blocked is not None:
        return blocked
    entity = _shelf_entity(typ)
    if entity is None or tmdb_id < 1:
        return _json_error("Invalid title", 400)
    try:
        entry = shelf_store.put(owner, entity, tmdb_id, payload if isinstance(payload, dict) else {})
    except shelf_store.ShelfError as e:
        return _json_error(shelf_store.public_error(e), 400)
    return JSONResponse({"ok": True, "entry": entry, "summary": shelf_store.summary(entry)})


@router.delete("/shelf/{typ}/{tmdb_id}")
def api_profile_shelf_remove(request: Request, typ: str, tmdb_id: int) -> JSONResponse:
    from services import shelf_store

    owner, blocked = _shelf_writer(request)
    if blocked is not None:
        return blocked
    entity = _shelf_entity(typ)
    if entity is None or tmdb_id < 1:
        return _json_error("Invalid title", 400)
    return JSONResponse({"ok": True, "removed": shelf_store.remove(owner, entity, tmdb_id)})


def _feature_state(feature: str, include_sync_users: bool = True) -> dict[str, Any]:
    try:
        state = StateStore(CONFIG_DIR).load_state_features({feature}, include_sync_users=include_sync_users) or {}
        return state if isinstance(state, dict) else {}
    except Exception:
        from services.view_cache import STRICT_READ
        if STRICT_READ.get():
            raise
        return {}


def _history_state() -> dict[str, Any]:
    return state_corrections.apply_corrections(_feature_state("history"), {"history"})


def _ratings_state() -> dict[str, Any]:
    return state_corrections.apply_corrections(_feature_state("ratings"), {"ratings"})


def _history_user_filter(cfg: dict[str, Any], profile_id: str) -> dict[str, Any]:
    if not profile_id:
        return {}
    return instances_for_user_profile(cfg, profile_id) or {"__NONE__": ["__NONE__"]}


def _watchlist_items(cfg: dict[str, Any], user_filter: dict[str, Any]) -> list[dict[str, Any]]:
    try:
        items = build_watchlist(scope_state_to_instances(MediaScope(cfg).state(state_corrections.apply_corrections(_load_watchlist_state(), {"watchlist"})), user_filter), tmdb_ok=bool(_tmdb_api_key(cfg))) or []
    except Exception:
        from services.view_cache import STRICT_READ
        if STRICT_READ.get():
            raise
        return []
    if not user_filter:
        return items
    return [
        scoped
        for item in items
        if isinstance(item, dict)
        for scoped in [_watchlist_item_for_user_filter(item, user_filter)]
        if scoped is not None
    ]


def history_cache_version(cfg: dict[str, Any], source: str, profile_id: str) -> str:
    from services.view_cache import index_config_file_digest

    if source == "watchlist":
        try:
            return _watchlist_version(requested_profile=profile_id, config_stamp=lambda: index_config_file_digest(CONFIG_DIR))
        except Exception:
            return ""
    feature = {"scrobble": "scrobble", "ratings": "ratings"}.get(source, "history")
    try:
        return _dashboard_widgets_version(
            CONFIG_DIR,
            cfg=cfg,
            requested={feature},
            state_features=set() if feature == "scrobble" else {feature},
            profile=profile_id,
            limits={},
            config_stamp=index_config_file_digest,
        )
    except Exception:
        return ""


def _history_index_key(cfg: dict[str, Any], profile_id: str, wanted: str, version: str | None = None) -> tuple[tuple[Any, ...] | None, str, str]:
    version = history_cache_version(cfg, wanted, profile_id) if version is None else version
    feature = {"synced": "history", "ratings": "ratings", "watchlist": "watchlist"}.get(wanted, "")
    if not version:
        return None, version, feature
    excluded = hub_accounts.signature(cfg, feature) if feature else ()
    missing = hub_missing.signature(cfg, feature, CONFIG_DIR)
    return (wanted, profile_id, version, excluded, missing), version, feature


def history_index_ready(cfg: dict[str, Any], source: str, profile_id: str, version: str | None = None) -> bool:
    wanted = profile_history.normalize_source(source)
    try:
        key, _version, _feature = _history_index_key(cfg, profile_id, wanted, version)
        return profile_history.index_ready(key, (wanted, profile_id))
    except Exception:
        return True


def _refresh_later(source: str, profile_id: str) -> bool:
    if not _INDEX_WARM_STATE["enabled"]:
        return False
    _remember_index(source, profile_id)
    warm_profile_indexes()
    return True


def _profile_history_index(
    cfg: dict[str, Any], profile_id: str, source: str, *, remember: bool = True, settle: bool = True,
) -> tuple[dict[str, Any], str]:
    wanted = profile_history.normalize_source(source)
    if remember:
        _remember_index(wanted, profile_id)
    ratings = wanted == "ratings"
    media_scope = MediaScope(cfg)
    user_filter = _history_user_filter(cfg, profile_id)
    cache_key, version, feature = _history_index_key(cfg, profile_id, wanted)

    def build() -> dict[str, Any]:
        if wanted == "watchlist":
            scoped = hub_accounts.scope(cfg, user_filter, feature)
            state_source: Any = lambda: _watchlist_items(cfg, scoped)
        else:
            loaded = media_scope.state(_ratings_state() if ratings else _history_state())
            scoped = hub_accounts.scope(cfg, user_filter, feature)
            state_source = lambda: loaded
        return profile_history.build_history_index(
            wanted,
            cfg=cfg,
            state=state_source,
            tracker_items=lambda: media_scope.tracker(
                _tracker_feature_items("ratings" if ratings else "history"), "ratings" if ratings else "history"
            ),
            user_filter=scoped,
            limited=lambda endpoints: hub_missing.rules(cfg, feature, endpoints, CONFIG_DIR),
        )

    index = profile_history.cached_history_index(
        cache_key, build, group=(wanted, profile_id), later=(lambda: _refresh_later(wanted, profile_id)) if settle else None,
    )
    if not profile_history.is_current(index, cache_key):
        return index, f"settling:{index.get('_store_built') or ''}"
    return index, version


_INDEX_WARM_REQUESTS: "OrderedDict[tuple[str, str], float]" = OrderedDict()
_INDEX_WARM_SAVED: dict[tuple[str, str], float] = {}
_INDEX_WARM_LOCK = threading.Lock()
_INDEX_WARM_STATE = {"enabled": False, "running": False, "again": False}
_INDEX_WARM_ONCE: set[tuple[str, str]] = set()
_INDEX_WARM_MAX = 8
_INDEX_WARM_RETENTION_SECONDS = 24 * 60 * 60
_INDEX_WARM_DELAY_SECONDS = 3.0
_INDEX_WARM_SAVE_SECONDS = 60 * 60
_INDEX_WARM_STARTUP_DELAY_SECONDS = 60.0
_INDEX_WARM_SOURCES = frozenset({"synced", "scrobble", "ratings", "watchlist", "collection"})


def _index_warm_path() -> Path:
    return Path(CONFIG_DIR) / ".cw_state" / "profile_index_warm.json"


def _save_index_warm(entries: list[tuple[tuple[str, str], float]]) -> None:
    try:
        path = _index_warm_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{threading.get_ident()}.tmp")
        tmp.write_bytes(json.dumps([[source, profile, seen] for (source, profile), seen in entries]).encode("utf-8"))
        tmp.replace(path)
    except Exception:
        pass


def _load_index_warm() -> None:
    try:
        rows = json.loads(_index_warm_path().read_bytes().decode("utf-8"))
    except Exception:
        return
    cutoff = time.time() - _INDEX_WARM_RETENTION_SECONDS
    valid = sorted(
        (
            (float(row[2]), (row[0], row[1]))
            for row in (rows if isinstance(rows, list) else [])
            if isinstance(row, list) and len(row) == 3 and row[0] in _INDEX_WARM_SOURCES and isinstance(row[1], str)
            and isinstance(row[2], (int, float)) and not isinstance(row[2], bool) and float(row[2]) >= cutoff
        ),
    )
    with _INDEX_WARM_LOCK:
        for seen, key in valid:
            if key not in _INDEX_WARM_REQUESTS:
                _INDEX_WARM_REQUESTS[key] = seen
                _INDEX_WARM_SAVED[key] = seen
        ordered = sorted(_INDEX_WARM_REQUESTS.items(), key=lambda entry: entry[1])
        _INDEX_WARM_REQUESTS.clear()
        _INDEX_WARM_REQUESTS.update(ordered[-_INDEX_WARM_MAX:])


def _remember_index(source: str, profile_id: str) -> None:
    key = (source, str(profile_id or ""))
    now = time.time()
    with _INDEX_WARM_LOCK:
        _INDEX_WARM_REQUESTS[key] = now
        _INDEX_WARM_REQUESTS.move_to_end(key)
        while len(_INDEX_WARM_REQUESTS) > _INDEX_WARM_MAX:
            dropped, _ = _INDEX_WARM_REQUESTS.popitem(last=False)
            _INDEX_WARM_SAVED.pop(dropped, None)
        snapshot = None
        if _INDEX_WARM_STATE["enabled"] and now - _INDEX_WARM_SAVED.get(key, 0.0) >= _INDEX_WARM_SAVE_SECONDS:
            _INDEX_WARM_SAVED[key] = now
            snapshot = list(_INDEX_WARM_REQUESTS.items())
    if snapshot is not None:
        _save_index_warm(snapshot)


def forget_profile_indexes(profile_id: str) -> None:
    wanted = str(profile_id or "")
    if not wanted:
        return
    with _INDEX_WARM_LOCK:
        gone = [key for key in _INDEX_WARM_REQUESTS if key[1] == wanted]
        for key in gone:
            _INDEX_WARM_REQUESTS.pop(key, None)
            _INDEX_WARM_SAVED.pop(key, None)
        _INDEX_WARM_ONCE.difference_update([key for key in _INDEX_WARM_ONCE if key[1] == wanted])
        snapshot = list(_INDEX_WARM_REQUESTS.items()) if gone and _INDEX_WARM_STATE["enabled"] else None
    if snapshot is not None:
        _save_index_warm(snapshot)
    from cw_platform.local_db import discover

    discover.forget(CONFIG_DIR, wanted)
    profile_history.drop_profile_indexes(wanted)
    with _COLLECTION_CACHE_LOCK:
        for key in [key for key in _COLLECTION_INDEXES if key and key[0] == wanted]:
            _COLLECTION_INDEXES.pop(key, None)
        _COLLECTION_LATEST.pop(wanted, None)
        _COLLECTION_SETTLED.pop(wanted, None)
    pstore.drop_files(group=("collection", wanted))


def _index_sync_running() -> bool:
    try:
        from api.syncAPI import _is_sync_running

        return bool(_is_sync_running())
    except Exception:
        return False


def _warm_once(source: str, profile_id: str) -> None:
    if not _INDEX_WARM_STATE["enabled"]:
        return
    with _INDEX_WARM_LOCK:
        _INDEX_WARM_ONCE.add((source, str(profile_id or "")))
    warm_profile_indexes()


def _warm_index_pass() -> bool:
    cutoff = time.time() - _INDEX_WARM_RETENTION_SECONDS
    with _INDEX_WARM_LOCK:
        for key in [key for key, seen in _INDEX_WARM_REQUESTS.items() if seen < cutoff]:
            _INDEX_WARM_REQUESTS.pop(key, None)
        wanted = list(reversed(_INDEX_WARM_REQUESTS))
        wanted += sorted(_INDEX_WARM_ONCE - set(wanted))
    for source, profile_id in wanted:
        if not _INDEX_WARM_STATE["enabled"] or _index_sync_running():
            return False
        try:
            cfg = load_config() or {}
            if source == "collection":
                _collection_lookup(cfg, profile_id, collection_cache_fingerprint(), settle=False)
            else:
                profile_history.prepare_title_lookup(_profile_history_index(cfg, profile_id, source, remember=False, settle=False)[0])
        except Exception:
            pass
        with _INDEX_WARM_LOCK:
            _INDEX_WARM_ONCE.discard((source, profile_id))
    return True


def _warm_index_loop() -> None:
    while True:
        time.sleep(_INDEX_WARM_DELAY_SECONDS)
        with _INDEX_WARM_LOCK:
            _INDEX_WARM_STATE["again"] = False
        finished = False
        try:
            finished = _warm_index_pass()
        finally:
            with _INDEX_WARM_LOCK:
                if not finished or not _INDEX_WARM_STATE["again"]:
                    _INDEX_WARM_STATE["running"] = False
                    return


def warm_profile_indexes() -> None:
    with _INDEX_WARM_LOCK:
        if not _INDEX_WARM_STATE["enabled"] or not (_INDEX_WARM_REQUESTS or _INDEX_WARM_ONCE):
            return
        if _INDEX_WARM_STATE["running"]:
            _INDEX_WARM_STATE["again"] = True
            return
        _INDEX_WARM_STATE["running"] = True
    try:
        threading.Thread(target=_warm_index_loop, name="profile-index-warm", daemon=True).start()
    except Exception:
        with _INDEX_WARM_LOCK:
            _INDEX_WARM_STATE["running"] = False


def _on_store_change(_kind: str = "") -> None:
    if _INDEX_WARM_STATE["enabled"] and not _index_sync_running():
        warm_profile_indexes()


def _on_tracker_items_change() -> None:
    _on_store_change("tracker")


def _gc_pause_allowed() -> bool:
    return not _index_sync_running()


def start_index_warm() -> None:
    from cw_platform import change_signal
    from cw_platform.tracker_store import add_item_listener

    _load_index_warm()
    profile_history.set_gc_pause_guard(_gc_pause_allowed)
    _INDEX_WARM_STATE["enabled"] = True
    change_signal.subscribe(_on_store_change)
    add_item_listener(_on_tracker_items_change)
    timer = threading.Timer(_INDEX_WARM_STARTUP_DELAY_SECONDS, warm_profile_indexes)
    timer.daemon = True
    timer.start()


def stop_index_warm() -> None:
    from cw_platform import change_signal

    _INDEX_WARM_STATE["enabled"] = False
    change_signal.unsubscribe(_on_store_change)
    profile_history.set_gc_pause_guard(None)


def _collection_tmdb_keys(item: dict[str, Any]) -> set[str]:
    typ = _collection_media_type(item)
    raw_ids = item.get("ids")
    ids: dict[str, Any] = raw_ids if isinstance(raw_ids, dict) else {}
    raw_show_ids = item.get("show_ids")
    show_ids: dict[str, Any] = raw_show_ids if isinstance(raw_show_ids, dict) else {}
    if typ == "movie":
        prefix, values = "movie", (ids.get("tmdb"),)
    elif typ == "show":
        prefix, values = "show", (ids.get("tmdb"), show_ids.get("tmdb"), ids.get("tmdb_show"))
    else:
        prefix, values = "show", (show_ids.get("tmdb"), ids.get("tmdb_show"))
    return {f"{prefix}:{str(value).strip()}" for value in values if value not in (None, "") and str(value).strip()}


def _collection_lookup(cfg: dict[str, Any], profile_id: str, cache_key: tuple, *, settle: bool = True) -> CollectionIndex:
    return _collection_index(_collection_state, cfg, profile_id, cache_key, settle=settle)


def _collection_presence(items: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not items:
        return None
    present: list[dict[str, str]] = []
    for item in items:
        for ref in _collection_selection_entry(item)["present"]:
            if ref not in present:
                present.append(ref)
    return {"count": len(items), "present": present}


def _title_imdb(cfg: dict[str, Any], media: str, tmdb: Any, indices: list[dict[str, Any]]) -> str:
    from providers.scrobble._show_tmdb import tmdb_imdb

    try:
        if not any(profile_history.has_imdb_only_rows(index, media) for index in indices):
            return ""
        return tmdb_imdb(cfg, media, tmdb)
    except Exception:
        return ""


def build_profile_title_payload(
    cfg: dict[str, Any],
    *,
    profile_id: str = "",
    media: str = "movie",
    tmdb: Any = "",
    watchlist: bool = True,
) -> dict[str, Any]:
    media = "movie" if str(media or "").strip().lower() == "movie" else "show"
    out: dict[str, Any] = {"ok": True, "type": media, "tmdb": str(tmdb)}
    history_indices: list[dict[str, Any]] = []
    sources = ["synced", "scrobble", "ratings"] + (["watchlist"] if watchlist else [])
    indices: dict[str, dict[str, Any] | None] = {}
    for source in sources:
        try:
            indices[source] = _profile_history_index(cfg, profile_id, source)[0]
        except Exception:
            indices[source] = None
    imdb = _title_imdb(cfg, media, tmdb, [index for index in indices.values() if index is not None])
    for source, index in indices.items():
        try:
            out[source] = profile_history.title_presence(index, media, tmdb, imdb) if index is not None else None
            if index is not None and source in {"synced", "scrobble"}:
                history_indices.append(index)
        except Exception:
            out[source] = None
    out["plays"] = profile_history.title_watch_history(history_indices, media, tmdb, imdb) if history_indices else None
    _remember_index("collection", profile_id)
    try:
        lookup = _collection_lookup(cfg, profile_id, collection_cache_fingerprint())
        out["collection"] = _collection_presence(lookup.get(f"{media}:{str(tmdb).strip()}") or [])
    except Exception:
        out["collection"] = None
    return out


@router.get("/title")
def api_profile_title(
    request: Request,
    media_type: str = Query("movie", alias="type"),
    tmdb: int = Query(..., ge=1),
    user_profile: str = Query(""),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    can_watchlist = uid == ADMIN_USER_ID or bool(clean_managed_permissions(user.get("permissions")).get("watchlist"))
    payload = build_profile_title_payload(cfg, profile_id=profile_id, media=media_type, tmdb=tmdb, watchlist=can_watchlist)
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


def build_title_marks(cfg: dict[str, Any], profile_id: str, media: str, ids: list[int], *, watchlist: bool = True) -> dict[str, dict[str, Any]]:
    tokens = {f"{media}:{tmdb}": str(tmdb) for tmdb in ids}
    wanted = list(tokens)

    def read(source: str) -> dict[str, Any]:
        if source == "collection":
            collection = _collection_ready(cfg, profile_id)
            return dict.fromkeys(profile_history.held_tokens(collection.store, wanted), True) if collection is not None else {}
        index = _search_history_index(cfg, profile_id, source)
        if index is None:
            return {}
        if source == "watchlist":
            return dict.fromkeys(profile_history.listed_titles(index, wanted), True)
        return profile_history.rated_titles(index, wanted) if source == "ratings" else profile_history.watched_titles(index, wanted)

    out: dict[str, dict[str, Any]] = {}
    for source, name in (("synced", "history"), ("scrobble", "history"), ("watchlist", "watchlist"), ("ratings", "rating"), ("collection", "collection")):
        if source == "watchlist" and not watchlist:
            continue
        try:
            found = read(source)
        except Exception:
            continue
        for token, value in found.items():
            out.setdefault(tokens[token], {}).setdefault(name, value)
    return out


@router.get("/title-marks")
def api_profile_title_marks(
    request: Request,
    media_type: str = Query("movie", alias="type"),
    tmdb: str = Query(..., max_length=600),
    user_profile: str = Query(""),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    raw_ids = tmdb.split(",")
    if len(raw_ids) > 50 or any(not value.isascii() or not value.isdigit() or int(value) <= 0 for value in raw_ids):
        return JSONResponse({"ok": False, "error": "invalid_ids"}, status_code=400)
    ids = list(dict.fromkeys(int(value) for value in raw_ids))
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    can_watchlist = uid == ADMIN_USER_ID or bool(clean_managed_permissions(user.get("permissions")).get("watchlist"))
    titles = build_title_marks(cfg, profile_id, "movie" if media_type == "movie" else "show", ids, watchlist=can_watchlist)
    return JSONResponse({"ok": True, "titles": titles}, headers={"Cache-Control": "no-store"})


@router.get("/title/plays")
def api_profile_title_plays(
    request: Request,
    tmdb: int = Query(..., ge=1),
    season: int | None = Query(None, ge=0),
    episode: int | None = Query(None, ge=1),
    user_profile: str = Query(""),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    media_scope = MediaScope(cfg)
    try:
        index: dict[str, Any] | None = _profile_history_index(cfg, profile_id, "synced")[0]
        endpoints = [{"provider": endpoint[0], "instance": endpoint[1]} for endpoint in index.get("endpoints") or []]
    except Exception:
        index, endpoints = None, []
    picked = (season, episode) if season is not None and episode is not None else None
    summary = profile_history.title_play_summary(
        lambda: media_scope.state(_history_state()),
        lambda: media_scope.tracker(_tracker_feature_items("history"), "history"),
        _history_user_filter(cfg, profile_id),
        tmdb,
        "" if picked else _title_imdb(cfg, "movie", tmdb, [index] if index is not None else []),
        picked,
    )
    extra = {"season": season, "episode": episode} if picked else {}
    return JSONResponse({"ok": True, "tmdb": str(tmdb), **extra, **summary, "endpoints": endpoints}, headers={"Cache-Control": "no-store"})



def _resolve_imdb_rows(cfg: dict[str, Any], index: dict[str, Any], media: str | None = None) -> None:
    from providers.scrobble._show_tmdb import movie_tmdb_id, show_tmdb_id, tmdb_configured

    if not tmdb_configured(cfg):
        return

    def resolve(media: str, imdb: str) -> Any:
        if media == "movie":
            return movie_tmdb_id(cfg, {"imdb": imdb}, strict=True)
        return show_tmdb_id(cfg, {"imdb": imdb}, {}, strict=True)

    try:
        profile_history.resolve_imdb_rows(index, resolve, media=media)
    except Exception:
        return


def build_movie_watch_status(cfg: dict[str, Any], profile_id: str, ids: list[int]) -> dict[str, bool | None]:
    indices = []
    for source in ("synced", "scrobble"):
        try:
            index, _version = _profile_history_index(cfg, profile_id, source)
            _resolve_imdb_rows(cfg, index, "movie")
            indices.append(index)
        except Exception:
            indices.append(None)
    from providers.scrobble._show_tmdb import tmdb_configured

    resolving = tmdb_configured(cfg)
    unknown = any(index is None or (resolving and profile_history.imdb_resolving(index, "movie")) for index in indices)
    out = {}
    for tmdb in ids:
        watched = any(index is not None and bool(profile_history.title_presence(index, "movie", tmdb)) for index in indices)
        out[str(tmdb)] = True if watched else (None if unknown else False)
    return out


@router.get("/movie-watch-status")
def api_movie_watch_status(request: Request, tmdb: str = Query(..., max_length=1200), user_profile: str = Query("")) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    raw_ids = tmdb.split(",")
    if len(raw_ids) > 100 or any(not value.isascii() or not value.isdigit() or int(value) <= 0 for value in raw_ids):
        return JSONResponse({"ok": False, "error": "invalid_ids"}, status_code=400)
    ids = list(dict.fromkeys(int(value) for value in raw_ids))
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    return JSONResponse({"ok": True, "watched": build_movie_watch_status(cfg, profile_id, ids)}, headers={"Cache-Control": "no-store"})


def build_profile_history_payload(
    cfg: dict[str, Any],
    *,
    profile_id: str = "",
    source: str = "synced",
    media_type: str = "all",
    provider: str = "",
    coverage: str = "all",
    missing: str = "",
    sort: str = "",
    rating: str = "",
    search: str = "",
    month: str = "",
    display_tz: str = "UTC",
    page: int = 1,
    page_size: int = 48,
    include_keys: bool = False,
    keep: Any = None,
) -> dict[str, Any]:
    wanted = profile_history.normalize_source(source)
    index, version = _profile_history_index(cfg, profile_id, wanted)
    payload = profile_history.build_history_payload(
        index,
        media_type=media_type,
        provider=provider,
        coverage=coverage,
        missing=missing,
        sort=sort,
        rating=rating,
        search=search,
        month=month,
        display_tz=display_tz,
        page=page,
        page_size=page_size,
        include_keys=include_keys,
        keep=keep,
    )
    _fill_history_tmdb(cfg, payload.get("items"))
    if wanted == "synced":
        ratings_index, _ = _profile_history_index(cfg, profile_id, "ratings")
        profile_history.attach_user_ratings(payload.get("items"), ratings_index)
    payload["version"] = version
    return payload


def _fill_history_tmdb(cfg: dict[str, Any], rows: Any) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from providers.scrobble._show_tmdb import fill_display_tmdb, tmdb_configured
    from services.dashboard_widgets import _media_type

    if not tmdb_configured(cfg) or not isinstance(rows, list):
        return

    def fill(row: Any) -> None:
        if not isinstance(row, dict):
            return
        ids = dict(row.get("ids") or {}) if isinstance(row.get("ids"), dict) else {}
        show_ids = dict(ids.get("show_ids") or {}) if isinstance(ids.get("show_ids"), dict) else {}
        kind = _media_type(row)
        try:
            if not fill_display_tmdb(cfg, kind, ids, show_ids):
                return
        except Exception:
            return
        if kind in {"episode", "season"}:
            row["tmdb_show"] = show_ids["tmdb"]
        else:
            row["tmdb"] = ids["tmdb"]

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(fill, rows))


def _hub_account_rows(cfg: dict[str, Any], profile_id: str, feature: str) -> list[dict[str, Any]]:
    from cw_platform.provider_instances import list_instance_ids

    state = {"history": _history_state, "ratings": _ratings_state, "watchlist": _load_watchlist_state, "collection": _collection_state}[feature]()
    extra = [("CROSSWATCH", normalize_instance_id(inst)) for inst in list_instance_ids(cfg, "crosswatch")] if feature in ("history", "ratings") else []
    user_filter = _history_user_filter(cfg, profile_id)
    rows = hub_accounts.accounts(cfg, user_filter, feature, state, extra)
    if feature in hub_missing.FEATURES:
        for row in rows:
            row["count_missing"] = hub_missing.counts_all(cfg, feature, row["provider"], row["instance"])
            row["count_missing_default"] = hub_missing.default(row["provider"])
    return rows


@router.get("/hub-accounts")
def api_profile_hub_accounts(request: Request, feature: str = Query("history"), user_profile: str = Query("")) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, user, token = ctx
    if feature not in hub_accounts.FEATURES:
        return _json_error("invalid_request", 400)
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    rows = _hub_account_rows(cfg, profile_id, feature)
    return JSONResponse({"ok": True, "feature": feature, "accounts": rows, "can_edit": managed_user_can_write(user)}, headers={"Cache-Control": "no-store"})


@router.post("/hub-accounts")
def api_profile_hub_accounts_save(request: Request, payload: dict[str, Any] = Body(...), user_profile: str = Query("")) -> JSONResponse:
    if not _origin_allowed(request):
        return _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, user, token = ctx
    if not managed_user_can_write(user):
        return _json_error("profile_scope_denied", 403)
    feature = str(payload.get("feature") or "")
    wanted = payload.get("excluded")
    count_missing = payload.get("count_missing")
    if feature not in hub_accounts.FEATURES or not isinstance(wanted, list) or not isinstance(count_missing, (list, type(None))):
        return _json_error("invalid_request", 400)
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    visible = [(row["provider"], row["instance"]) for row in _hub_account_rows(cfg, profile_id, feature)]
    user_filter = _history_user_filter(cfg, profile_id)

    def save(current: dict[str, Any]) -> None:
        hub_accounts.save(current, user_filter, feature, visible, wanted)
        if count_missing is not None:
            hub_missing.save(current, feature, visible, count_missing)

    update_config(save)
    profile_history.clear_history_cache()
    return JSONResponse({"ok": True, "feature": feature, "accounts": _hub_account_rows(load_config() or {}, profile_id, feature)})


@router.post("/tracker-status")
def api_profile_tracker_status(request: Request, payload: dict[str, Any] = Body(...)) -> Any:
    from api.trackerAPI import tracker_notes_bulk
    from cw_platform.provider_instances import normalize_instance_id

    if not _origin_allowed(request):
        return _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, user, _token = ctx
    if not managed_user_can_write(user):
        return _json_error("profile_scope_denied", 403)
    items = payload.get("items")
    if not isinstance(items, list) or not items or len(items) > 5000:
        return _json_error("invalid_request", 400)
    instance = normalize_instance_id(payload.get("instance"))
    targets = hub_tracker.note_targets(cfg, instance, items)
    if not targets:
        return _json_error("no_changes", 400)
    return tracker_notes_bulk(request, {"provider_instance": instance, "keys": list(targets), "action": "status", "status": payload.get("status") or "", "defaults": targets})


@router.post("/fix-match")
def api_profile_fix_match(request: Request, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    from cw_platform.provider_instances import normalize_instance_id
    from cw_platform.show_titles import fill_missing_show_titles
    from services import hub_fix_match

    if not _origin_allowed(request):
        return _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, user, _token = ctx
    if not managed_user_can_write(user):
        return _json_error("profile_scope_denied", 403)
    action = str(payload.get("action") or "")
    provider = str(payload.get("provider") or "").strip().upper()
    instance = normalize_instance_id(payload.get("instance"))
    feature = str(payload.get("feature") or "").strip().lower()
    original = payload.get("original")
    if action not in ("locate", "save", "save_target") or not provider or not isinstance(original, dict):
        return _json_error("invalid_request", 400)
    if action == "locate":
        result = hub_fix_match.locate(cfg, request, provider, instance, feature, original)
    else:
        corrected = payload.get("item")
        if not isinstance(corrected, dict):
            return _json_error("invalid_request", 400)
        if action == "save_target":
            more = payload.get("more")
            extra = more if isinstance(more, list) else []
            changes = [(original, corrected)] + [(row["original"], row["item"]) for row in extra[:500]
                                                 if isinstance(row, dict) and isinstance(row.get("original"), dict) and isinstance(row.get("item"), dict)]
            filled = fill_missing_show_titles([item for _, item in changes], [before for before, _ in changes])
            changes = [(before, item) for (before, _), item in zip(changes, filled)]
            result = hub_fix_match.save_for_target(cfg, request, provider, instance, feature, changes)
        else:
            corrected = fill_missing_show_titles([corrected], [original])[0]
            result = hub_fix_match.save(cfg, request, provider, instance, feature, original, corrected, str(payload.get("pair_id") or "")[:256])
    if isinstance(result, JSONResponse):
        return result
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@router.get("/tracker-reviews")
def api_profile_tracker_reviews(request: Request, user_profile: str = Query(""), tracker_instance: str = Query("", max_length=64)) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    return JSONResponse({"ok": True, **hub_tracker.reviews(ctx[0], request, user_profile, tracker_instance)}, headers={"Cache-Control": "no-store"})


@router.get("/airing")
@background_view
def api_profile_airing(request: Request, day: str = Query("", max_length=10), user_profile: str = Query(""), tracker_instance: str = Query("", max_length=64)) -> JSONResponse:
    from providers.metadata._meta_TMDB import TmdbProvider
    from services.hub_airing import airing_payload, pair_dropped_tokens

    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    try:
        today = date.fromisoformat(day) if day else datetime.now(timezone.utc).date()
    except ValueError:
        return _json_error("Invalid date", 400)
    if not _tmdb_api_key(cfg):
        return JSONResponse({"ok": True, "day": today.isoformat(), "airing": [], "metadata_available": False})
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    indices = [_profile_history_index(cfg, profile_id, source)[0] for source in ("synced", "scrobble")]
    provider = TmdbProvider(lambda: cfg, lambda _: None)

    def annotate(shows: list[dict[str, Any]]) -> dict[str, Any] | None:
        return hub_tracker.attach_notes(cfg, request, shows, user_profile, tracker_instance)

    dropped = pair_dropped_tokens(cfg, CONFIG_DIR, hub_accounts.scope(cfg, _history_user_filter(cfg, profile_id), "history"))
    return JSONResponse(airing_payload(indices, cfg, provider, today, annotate, dropped), headers={"Cache-Control": "no-store"})


@router.get("/history")
@background_view
def api_profile_history(
    request: Request,
    source: str = Query("synced"),
    media_type: str = Query("all", alias="type"),
    provider: str = Query(""),
    coverage: str = Query("all"),
    missing: str = Query("", max_length=160),
    sort: str = Query("", max_length=20),
    search: str = Query(""),
    month: str = Query(""),
    display_tz: str = Query("UTC", max_length=128),
    page: int = Query(1, ge=1),
    page_size: int = Query(48, ge=1, le=profile_history.PAGE_SIZE_MAX),
    user_profile: str = Query(""),
    include_keys: bool = Query(False),
    tracker_status: str = Query("", max_length=20),
    tracker_tag: str = Query("", max_length=40),
    tracker_instance: str = Query("", max_length=64),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    payload = build_profile_history_payload(
        cfg,
        profile_id=profile_id,
        source=source,
        media_type=media_type,
        provider=provider,
        coverage=coverage,
        missing=missing,
        sort=sort,
        search=search,
        month=month,
        display_tz=display_tz,
        page=page,
        page_size=page_size,
        include_keys=include_keys,
        keep=hub_tracker.note_matcher(cfg, request, user_profile, tracker_status, tracker_tag, tracker_instance),
    )
    payload["cw_tracker"] = hub_tracker.attach_notes(cfg, request, payload.get("items") or [], user_profile, tracker_instance)
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@router.get("/history/journal")
def api_profile_history_journal(
    request: Request,
    source: str = Query("synced"),
    media_type: str = Query("all", alias="type"),
    provider: str = Query(""),
    coverage: str = Query("all"),
    missing: str = Query("", max_length=160),
    search: str = Query(""),
    year: str = Query("", max_length=4),
    period: str = Query("", max_length=8),
    anchor: str = Query("", max_length=10),
    display_tz: str = Query("UTC", max_length=128),
    user_profile: str = Query(""),
    tracker_status: str = Query("", max_length=20),
    tracker_tag: str = Query("", max_length=40),
    tracker_instance: str = Query("", max_length=64),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    wanted = profile_history.normalize_source(source)
    if wanted not in {"synced", "scrobble"}:
        return _json_error("invalid_request", 400)
    index, version = _profile_history_index(cfg, profile_id, wanted)
    payload = profile_history.build_history_journal(
        index,
        year=year,
        media_type=media_type,
        provider=provider,
        coverage=coverage,
        missing=missing,
        search=search,
        display_tz=display_tz,
        keep=hub_tracker.note_matcher(cfg, request, user_profile, tracker_status, tracker_tag, tracker_instance),
        period=period,
        anchor=anchor,
    )
    if payload.get("period"):
        _fill_history_tmdb(cfg, [item for bucket in payload["period"]["buckets"] for item in bucket["items"]])
    payload["version"] = version
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@router.post("/history/scrobbles/remove")
def api_profile_scrobbles_remove(request: Request, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    if not _origin_allowed(request):
        return _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, user, token = ctx
    if not managed_user_can_write(user):
        return _json_error("profile_scope_denied", 403)
    event_ids = payload.get("ids")
    if not isinstance(event_ids, list) or not 1 <= len(event_ids) <= profile_history.SELECTION_MAX or any(not isinstance(key, str) or not key.strip() or len(key) > 128 for key in event_ids):
        return _json_error("invalid_ids", 400)
    from services.activity import remove_scrobble_events
    from services.dashboard_widgets import _activity_row, _sources_match_user
    from services.view_cache import CACHE

    profile_id = str(effective_user_profile_id(cfg, token, "") or "").strip()
    user_filter = _history_user_filter(cfg, profile_id)
    try:
        result = remove_scrobble_events(event_ids, allowed=lambda item: _sources_match_user(_activity_row(item).get("sources"), user_filter))
    except PermissionError:
        return _json_error("profile_scope_denied", 403)
    if result["events_removed"]:
        profile_history.drop_source_indexes("scrobble")
        CACHE.drop({"/api/profile/history"}, lambda arguments: profile_history.normalize_source(arguments.get("source")) == "scrobble")
        CACHE.drop({"/api/dashboard/widgets"})
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@router.post("/history/acknowledge")
def api_profile_history_acknowledge(request: Request, payload: dict[str, Any] = Body(...), user_profile: str = Query("")) -> JSONResponse:
    import sqlite3

    from cw_platform.orchestrator._reviewed import issue_title
    from cw_platform.review_store import ReviewedIssueStore
    from services.view_cache import CACHE

    if not _origin_allowed(request):
        return _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    if not managed_user_can_write(user):
        return _json_error("profile_scope_denied", 403)
    source = profile_history.normalize_source(payload.get("source"))
    feature = profile_history.COVERAGE_FEATURES.get(source)
    keys = payload.get("keys")
    if not feature or not isinstance(keys, list) or not 1 <= len(keys) <= profile_history.SELECTION_MAX or any(not isinstance(key, str) or not key or len(key) > 512 for key in keys):
        return _json_error("invalid_request", 400)
    if source == "watchlist" and uid != ADMIN_USER_ID and not clean_managed_permissions(user.get("permissions")).get("watchlist"):
        return _json_error("Watchlist access required", 403)
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    index, _version = _profile_history_index(cfg, profile_id, source, settle=False)
    endpoints = [tuple(endpoint) for endpoint in index.get("endpoints") or []]
    wanted = str(payload.get("endpoint") or "").strip()
    if wanted:
        provider, _sep, instance = wanted.partition(":")
        endpoints = [endpoint for endpoint in endpoints if endpoint == (provider.upper(), instance or "default")]
        if not endpoints:
            return _json_error("invalid_request", 400)
    undo = payload.get("undo") is True
    rows = profile_history.rows_for_keys(index, keys)
    signatures: list[dict[str, Any]] = []
    changed: list[str] = []
    for row in rows:
        gaps = profile_history._row_gaps(row, endpoints)
        if not gaps:
            continue
        changed.append(str(row.get("key") or ""))
        title = issue_title(row, str(row.get("key") or ""))
        signatures.extend({"signature": signature, "title": title, "reason": "hub_missing", "source": f"hub:{feature}"}
                          for signature in profile_history.review_signatures(row, feature, gaps))
    before = profile_history.reviewed_state()[1]
    store = ReviewedIssueStore()
    try:
        if undo:
            store.unreview_items(row["signature"] for row in signatures)
        else:
            store.review_items(signatures)
    except (OSError, sqlite3.Error):
        return _json_error("review_failed", 500)
    if changed:
        profile_history.refresh_acknowledged(index, changed, before, {row["signature"] for row in signatures}, undo)
        CACHE.drop({"/api/profile/history", "/api/profile/ratings", "/api/profile/watchlist"},
                   lambda arguments: profile_history.normalize_source(arguments.get("source")) != "scrobble")
    return JSONResponse({"ok": True, "count": len(changed)}, headers={"Cache-Control": "no-store"})


@router.get("/watchlist")
@background_view
def api_profile_watchlist(
    request: Request,
    media_type: str = Query("all", alias="type"),
    provider: str = Query(""),
    coverage: str = Query("all"),
    missing: str = Query("", max_length=160),
    sort: str = Query("", max_length=20),
    search: str = Query(""),
    month: str = Query(""),
    display_tz: str = Query("UTC", max_length=128),
    page: int = Query(1, ge=1),
    page_size: int = Query(48, ge=1, le=profile_history.PAGE_SIZE_MAX),
    include_keys: bool = Query(False),
    user_profile: str = Query(""),
    tracker_status: str = Query("", max_length=20),
    tracker_tag: str = Query("", max_length=40),
    tracker_instance: str = Query("", max_length=64),
    download: str = Query("", max_length=20),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    if uid != ADMIN_USER_ID and not clean_managed_permissions(user.get("permissions")).get("watchlist"):
        return _json_error("Watchlist access required", 403)
    from services.request_servers import library

    viewer = request_user(request)
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    payload = build_profile_history_payload(
        cfg,
        profile_id=profile_id,
        source="watchlist",
        media_type=media_type,
        provider=provider,
        coverage=coverage,
        missing=missing,
        sort=sort,
        search=search,
        month=month,
        display_tz=display_tz,
        page=page,
        page_size=page_size,
        include_keys=include_keys,
        keep=library.matcher(cfg, viewer, download, hub_tracker.note_matcher(cfg, request, user_profile, tracker_status, tracker_tag, tracker_instance)),
    )
    library.attach(cfg, viewer, payload.get("items") or [])
    payload["cw_tracker"] = hub_tracker.attach_notes(cfg, request, payload.get("items") or [], user_profile, tracker_instance)
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@router.get("/ratings")
@background_view
def api_profile_ratings(
    request: Request,
    media_type: str = Query("all", alias="type"),
    provider: str = Query(""),
    coverage: str = Query("all"),
    missing: str = Query("", max_length=160),
    sort: str = Query("", max_length=20),
    rating: str = Query(""),
    search: str = Query(""),
    month: str = Query(""),
    display_tz: str = Query("UTC", max_length=128),
    page: int = Query(1, ge=1),
    page_size: int = Query(48, ge=1, le=profile_history.PAGE_SIZE_MAX),
    user_profile: str = Query(""),
    include_keys: bool = Query(False),
    tracker_status: str = Query("", max_length=20),
    tracker_tag: str = Query("", max_length=40),
    tracker_instance: str = Query("", max_length=64),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    payload = build_profile_history_payload(
        cfg,
        profile_id=profile_id,
        source="ratings",
        media_type=media_type,
        provider=provider,
        coverage=coverage,
        missing=missing,
        sort=sort,
        rating=rating,
        search=search,
        month=month,
        display_tz=display_tz,
        page=page,
        page_size=page_size,
        include_keys=include_keys,
        keep=hub_tracker.note_matcher(cfg, request, user_profile, tracker_status, tracker_tag, tracker_instance),
    )
    payload["cw_tracker"] = hub_tracker.attach_notes(cfg, request, payload.get("items") or [], user_profile, tracker_instance)
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


def _compare_scope(request: Request, source: Any, user_profile: str, *, change: bool = False) -> tuple[Any, str, str, str] | JSONResponse:
    from services import compare_store, hub_compare

    if change and not _origin_allowed(request):
        return _origin_blocked_response()
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    owner = _shelf_owner(ctx)
    watchlist = uid == ADMIN_USER_ID or bool(clean_managed_permissions(user.get("permissions")).get("watchlist"))
    wanted = str(source or "").strip().lower()
    if not wanted and not change:
        wanted = compare_store.load(owner)["source"]
        if wanted == "watchlist" and not watchlist:
            wanted = "history"
    if wanted not in hub_compare.SOURCES:
        return _json_error("invalid_request", 400)
    if wanted == "watchlist" and not watchlist:
        return _json_error("Watchlist access required", 403)
    return ctx, wanted, str(effective_user_profile_id(cfg, token, user_profile) or "").strip(), owner


def _compare_index(cfg: dict[str, Any], profile_id: str, source: str) -> tuple[Any, str, bool]:
    from services import hub_compare

    if source == "collection":
        key = collection_cache_fingerprint()
        index = _collection_index(_collection_state, cfg, profile_id, key, settle=True)
        return index, repr((key, index.built_at)), not collection_index_ready(profile_id)
    index, version = _profile_history_index(cfg, profile_id, hub_compare.SOURCES[source])
    return index, f"{version}|{profile_history.review_revision()}", version.startswith("settling:")


def _compare_names(cfg: dict[str, Any], rows: list[dict[str, Any]]) -> None:
    for row in rows:
        provider, instance = row["provider"], row["instance"]
        label = instance_display_label(cfg, provider, instance)
        if not label:
            label = sanitize_instance_label((get_provider_block(cfg, provider.lower(), instance) or {}).get("label"))
        if label:
            row["label"] = label


def _compare_refs(value: str) -> list[str]:
    return [part for part in str(value or "").split(",") if part.strip()]


@router.get("/compare")
def api_profile_compare(
    request: Request,
    source: str = Query("", max_length=16),
    accounts: str = Query("", max_length=2000),
    media_type: str = Query("all", alias="type", max_length=16),
    show: str = Query("", max_length=16),
    kind: str = Query("", max_length=16),
    missing: str = Query("", max_length=160),
    search: str = Query("", max_length=200),
    sort: str = Query("", max_length=16),
    page: int = Query(1, ge=1),
    page_size: int = Query(48, ge=1, le=120),
    include_keys: bool = Query(False),
    known: str = Query("", max_length=64),
    view: str = Query("", max_length=16),
    user_profile: str = Query(""),
) -> JSONResponse:
    from services import compare_store, hub_compare

    scope = _compare_scope(request, source, user_profile)
    if isinstance(scope, JSONResponse):
        return scope
    ctx, wanted, profile_id, owner = scope
    cfg = ctx[0]
    index, stamp, settling = _compare_index(cfg, profile_id, wanted)
    settings = compare_store.load(owner)
    version = hashlib.sha256(repr((stamp, compare_store.stamp(owner))).encode()).hexdigest()[:32]
    if known and known == version:
        return JSONResponse({"ok": True, "not_modified": True, "settling": settling}, headers={"Cache-Control": "no-store"})
    refs = _compare_refs(accounts) or (settings["sides"] if (view or settings["view"]) == "slider" else [])
    show = show or settings["show"]
    payload = hub_compare.build_page(
        index, cfg, wanted, profile_id, settings, accounts=refs, media_type=media_type, show=show, kind=kind, missing=missing,
        search=search, sort=sort or settings["sort"], page=page, page_size=page_size, include_keys=include_keys,
    )
    if wanted != "collection":
        _fill_history_tmdb(cfg, payload["items"])
    _compare_names(cfg, [*payload["endpoints"], *payload["accounts"]])
    payload.update(settings=settings, show=show, version=version, settling=settling, can_write=managed_user_can_write(ctx[4]))
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@router.get("/compare/title")
def api_profile_compare_title(
    request: Request, key: str = Query(..., max_length=400), source: str = Query("history", max_length=16),
    accounts: str = Query("", max_length=2000), user_profile: str = Query(""),
) -> JSONResponse:
    from services import compare_store, hub_compare

    scope = _compare_scope(request, source, user_profile)
    if isinstance(scope, JSONResponse):
        return scope
    ctx, wanted, profile_id, owner = scope
    index, _stamp, _settling = _compare_index(ctx[0], profile_id, wanted)
    payload = hub_compare.build_title(index, ctx[0], wanted, profile_id, compare_store.load(owner), key, accounts=_compare_refs(accounts))
    if payload is None:
        return _json_error("not_found", 404)
    _compare_names(ctx[0], payload["accounts"])
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@router.get("/compare/match")
def api_profile_compare_match(
    request: Request, source: str = Query("history", max_length=16), accounts: str = Query("", max_length=2000),
    media_type: str = Query("all", alias="type", max_length=16), user_profile: str = Query(""),
) -> JSONResponse:
    from services import compare_store, hub_compare

    scope = _compare_scope(request, source, user_profile)
    if isinstance(scope, JSONResponse):
        return scope
    ctx, wanted, profile_id, owner = scope
    index, _stamp, _settling = _compare_index(ctx[0], profile_id, wanted)
    payload = hub_compare.build_match(index, ctx[0], wanted, profile_id, compare_store.load(owner), accounts=_compare_refs(accounts), media_type=media_type)
    _compare_names(ctx[0], [ref for pair in payload["pairs"] for ref in (pair["left"], pair["right"])])
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


def _compare_keys(payload: dict[str, Any], name: str = "keys") -> list[str] | None:
    keys = payload.get(name)
    if not isinstance(keys, list) or not 1 <= len(keys) <= profile_history.SELECTION_MAX:
        return None
    return keys if all(isinstance(key, str) and 0 < len(key) <= 400 for key in keys) else None


@router.post("/compare/rows")
def api_profile_compare_rows(request: Request, payload: dict[str, Any] = Body(...), user_profile: str = Query("")) -> JSONResponse:
    from services import compare_store, hub_compare

    scope = _compare_scope(request, payload.get("source"), user_profile, change=True)
    if isinstance(scope, JSONResponse):
        return scope
    ctx, wanted, profile_id, owner = scope
    keys, accounts, shown = _compare_keys(payload), payload.get("accounts"), payload.get("shown") or []
    if keys is None or not isinstance(accounts, list) or not 1 <= len(accounts) <= 24 or not isinstance(shown, list) or len(shown) > 24:
        return _json_error("invalid_request", 400)
    review = payload.get("review") is True
    index, _stamp, _settling = _compare_index(ctx[0], profile_id, wanted)
    found, total = hub_compare.missing_keys(index, wanted, profile_id, keys, accounts, shown=shown,
                                            servers=not review and compare_store.load(owner)["servers"])
    if wanted == "collection":
        entries = [_collection_selection_entry(row) for _pos, row in index.store.rows_for_keys(found)]
    else:
        entries = [profile_history.selection_entry(row) for row in profile_history.rows_for_keys(index, found)
                   if not review or row.get("_coverage_comparable", True)]
        total -= len(found) - len(entries)
    return JSONResponse({"ok": True, "entries": entries, "total": total}, headers={"Cache-Control": "no-store"})


@router.put("/compare/settings")
def api_profile_compare_settings(request: Request, payload: dict[str, Any] = Body(...)) -> JSONResponse:
    from services import compare_store

    scope = _compare_scope(request, "history", "", change=True)
    if isinstance(scope, JSONResponse):
        return scope
    return JSONResponse({"ok": True, "settings": compare_store.update(scope[3], payload)}, headers={"Cache-Control": "no-store"})


@router.post("/compare/left-out")
def api_profile_compare_left_out(request: Request, payload: dict[str, Any] = Body(...), user_profile: str = Query("")) -> JSONResponse:
    from services import compare_store, hub_compare

    scope = _compare_scope(request, payload.get("source") or "history", user_profile, change=True)
    if isinstance(scope, JSONResponse):
        return scope
    ctx, wanted, profile_id, owner = scope
    if "put_back" in payload:
        keys = _compare_keys(payload, "put_back")
        if keys is None:
            return _json_error("invalid_request", 400)
        return JSONResponse({"ok": True, "count": compare_store.put_back(owner, keys)}, headers={"Cache-Control": "no-store"})
    keys = _compare_keys(payload)
    if keys is None:
        return _json_error("invalid_request", 400)
    index, _stamp, _settling = _compare_index(ctx[0], profile_id, wanted)
    try:
        added = compare_store.leave_out(owner, hub_compare.title_items(index, wanted, profile_id, keys))
    except compare_store.CompareError:
        return _json_error("too_many_titles", 400)
    return JSONResponse({"ok": True, "count": len(added), "keys": added}, headers={"Cache-Control": "no-store"})


_DISCOVER_LOCK = threading.Lock()
_DISCOVER_TOKEN = re.compile(r"(movie|show):[1-9][0-9]{0,9}")


def _discover_scope(request: Request, user_profile: str) -> tuple[dict[str, Any], str, bool] | JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    watchlist = uid == ADMIN_USER_ID or bool(clean_managed_permissions(user.get("permissions")).get("watchlist"))
    return cfg, str(effective_user_profile_id(cfg, token, user_profile) or "").strip(), watchlist


def _discover_owner(profile_id: str) -> str:
    return profile_id or DEFAULT_OVERVIEW_SCOPE


def _discover_key(cfg: dict[str, Any]) -> bool:
    return bool(str((cfg.get("tmdb") or {}).get("api_key") or "").strip())


def _discover_known(cfg: dict[str, Any], profile_id: str, sources: tuple[str, ...]) -> Callable[[list[str]], set[str]]:
    from services import recommendations

    found = [index for index in (_search_history_index(cfg, profile_id, source) for source in sources) if index is not None]
    return lambda tokens: {token for index in found for token in recommendations.known_tokens(profile_history._store(index), tokens)}


@router.get("/discover")
def api_profile_discover(request: Request, user_profile: str = Query("")) -> JSONResponse:
    from cw_platform.local_db import discover as discover_store
    from services import hub_discover

    scope = _discover_scope(request, user_profile)
    if isinstance(scope, JSONResponse):
        return scope
    cfg, profile_id, watchlist = scope
    if not _discover_key(cfg):
        return JSONResponse({"ok": True, "available": False}, headers={"Cache-Control": "no-store"})
    hidden = discover_store.hidden(CONFIG_DIR, _discover_owner(profile_id))
    with hub_discover.Feed(cfg, hub_discover.today()) as feed:
        body = hub_discover.lists(feed, {item["token"] for item in hidden}, _discover_known(cfg, profile_id, ("synced", "scrobble")))
    for kind in ("movie", "show"):
        rows = [item for items in body.values() for item in items if item["type"] == kind]
        marks = build_title_marks(cfg, profile_id, kind, list(dict.fromkeys(int(item["tmdb"]) for item in rows)), watchlist=watchlist) if rows else {}
        for item in rows:
            found = marks.get(item["tmdb"]) or {}
            item.update({name: True for name, key in (("watched", "history"), ("listed", "watchlist")) if found.get(key)})
    return JSONResponse({"ok": True, "available": True, **body, "hidden": len(hidden)}, headers={"Cache-Control": "no-store"})


@router.get("/discover/picks")
def api_profile_discover_picks(request: Request, refresh: bool = Query(False), user_profile: str = Query("")) -> JSONResponse:
    from cw_platform.local_db import discover as discover_store
    from services import hub_discover, recommendations
    from services.request_servers import marks as title_marks

    scope = _discover_scope(request, user_profile)
    if isinstance(scope, JSONResponse):
        return scope
    cfg, profile_id, watchlist = scope
    if not _discover_key(cfg):
        return JSONResponse({"ok": True, "available": False}, headers={"Cache-Control": "no-store"})
    hidden = {item["token"] for item in discover_store.hidden(CONFIG_DIR, _discover_owner(profile_id))}
    with hub_discover.Feed(cfg, hub_discover.today()) as feed:
        fresh, stamp = feed.fresh()
        sources = ("synced", "scrobble", "ratings", *(("watchlist",) if watchlist else ()))

        parts = (hub_discover.SCHEMA, feed.today.isoformat(), feed.language, stamp, sorted(hidden), watchlist, title_marks.signal(cfg, profile_id))
        wanted = hashlib.sha256(repr(parts).encode()).hexdigest()

        def reply(body: dict[str, Any], stale: bool) -> JSONResponse:
            gone = hidden | _discover_known(cfg, profile_id, sources)(hub_discover.tokens(body)) if stale else set()
            return JSONResponse({"ok": True, "available": True, **hub_discover.without(body, gone), "stale": stale}, headers={"Cache-Control": "no-store"})

        saved = discover_store.saved(CONFIG_DIR, profile_id)
        if saved and (saved[0] == wanted or not refresh or not any(fresh.values())):
            return reply(saved[1], saved[0] != wanted)
        if not any(fresh.values()):
            return reply({"personal": False, "new": [], "linked": []}, False)
        with _DISCOVER_LOCK:
            saved = discover_store.saved(CONFIG_DIR, profile_id)
            if saved and saved[0] == wanted:
                return reply(saved[1], False)
            plays = ("synced", "scrobble")
            found = {source: _profile_history_index(cfg, profile_id, source, remember=source in plays, settle=source in plays) for source in sources}
            stores = {source: profile_history._store(index) for source, (index, _version) in found.items()}
            history = stores["synced"] if hub_discover.titles(stores["synced"]) else stores["scrobble"]
            now = time.time()
            liked = recommendations.tastes(history, now, ratings=stores["ratings"], watchlist=stores.get("watchlist"), dropped=set(title_marks.dropped_tokens(cfg, profile_id)))
            body = hub_discover.picks(feed, fresh, liked, now, hidden=hidden,
                                      known=lambda tokens: {token for store in stores.values() for token in recommendations.known_tokens(store, tokens)})
            settling = any(version.startswith("settling:") for _index, version in found.values())
            discover_store.save(CONFIG_DIR, profile_id, "" if settling else wanted, body)
        return reply(body, False)


@router.get("/discover/hidden")
def api_profile_discover_hidden(request: Request, user_profile: str = Query("")) -> JSONResponse:
    from cw_platform.local_db import discover as discover_store

    scope = _discover_scope(request, user_profile)
    if isinstance(scope, JSONResponse):
        return scope
    items = [{"type": item["token"].partition(":")[0], "tmdb": item["token"].partition(":")[2], "title": item["title"], "year": item["year"]}
             for item in discover_store.hidden(CONFIG_DIR, _discover_owner(scope[1]))]
    return JSONResponse({"ok": True, "items": items}, headers={"Cache-Control": "no-store"})


@router.post("/discover/hidden")
def api_profile_discover_hide(request: Request, payload: dict[str, Any] = Body(...), user_profile: str = Query("")) -> JSONResponse:
    from cw_platform.local_db import discover as discover_store

    if not _origin_allowed(request):
        return _origin_blocked_response()
    scope, own = _discover_scope(request, user_profile), _discover_scope(request, "")
    if isinstance(scope, JSONResponse):
        return scope
    if isinstance(own, JSONResponse) or _discover_owner(scope[1]) != _discover_owner(own[1]):
        return _json_error("profile_scope_denied", 403)
    token = f"{payload.get('type')}:{payload.get('tmdb')}"
    if not _DISCOVER_TOKEN.fullmatch(token) or not isinstance(payload.get("hidden"), bool):
        return _json_error("invalid_request", 400)
    year = payload.get("year")
    title = " ".join(str(payload.get("title") or "").split())[:200]
    discover_store.set_hidden(CONFIG_DIR, _discover_owner(scope[1]), token, payload["hidden"], title, year if isinstance(year, int) and not isinstance(year, bool) else 0)
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})


_SEARCH_SOURCES = (("synced", "history"), ("watchlist", "watchlist"), ("ratings", "ratings"))
_SEARCH_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl")


def _search_tokens(hit: dict[str, Any]) -> set[str]:
    kind = hit["kind"]
    ids = hit["ids"]
    tokens = {f"{kind}:{key}:{str(ids[key]).strip().lower()}" for key in _SEARCH_ID_KEYS if ids.get(key) not in (None, "", 0)}
    title = re.sub(r"[^a-z0-9]+", " ", hit["title"].lower()).strip()
    if title:
        tokens.add(f"{kind}:title:{title}:{hit['year'] or ''}")
    return tokens


def _search_link_type(tab: str, hit: dict[str, Any]) -> str:
    if hit["kind"] == "movie":
        return "movie"
    if tab == "collection":
        return ""
    if tab == "history":
        return "show"
    if tab == "watchlist" and hit["type"] in ("show", "anime"):
        return hit["type"]
    return ""


def _search_place(title: str, needle: str) -> int:
    text = title.lower()
    return 0 if text.startswith(needle) else 1 if needle in text else 2


_SEARCH_KIND_WORDS = {"movie": "movie", "movies": "movie", "film": "movie", "films": "movie", "show": "show", "shows": "show", "series": "show", "tv": "show"}
_SEARCH_ID_URLS = (
    (re.compile(r"themoviedb\.org/(movie|tv)/(\d+)"), "tmdb"),
    (re.compile(r"simkl\.com/(movies|tv|anime)/(\d+)"), "simkl"),
)
_SEARCH_ID_TEXT = re.compile(r"(tmdb|tvdb|imdb|trakt|simkl|mal|anilist|kitsu)\s*[:=#]\s*([a-z0-9]+)")
_SEARCH_IMDB = re.compile(r"(?<![a-z0-9])(tt\d{5,10})(?![0-9])")
_SEARCH_FILTER_LIMIT = 200


def _search_id_needles(text: str) -> tuple[list[str], str] | None:
    raw = text.strip().lower()
    for pattern, name in _SEARCH_ID_URLS:
        found = pattern.search(raw)
        if found:
            return [f"{name}:{found.group(2)}"], "movie" if found.group(1) in ("movie", "movies") else "show"
    found = _SEARCH_IMDB.search(raw)
    if found:
        return [f"imdb:{found.group(1)}"], ""
    found = _SEARCH_ID_TEXT.fullmatch(raw)
    return ([f"{found.group(1)}:{found.group(2)}"], "") if found else None


def _search_filters(text: str) -> tuple[str, dict[str, Any]]:
    rest: list[str] = []
    found: dict[str, Any] = {}
    for word in text.split():
        if word in _SEARCH_KIND_WORDS and "kind" not in found:
            found["kind"] = _SEARCH_KIND_WORDS[word]
        elif re.fullmatch(r"(?:19|20)\d\d", word) and "year" not in found:
            found["year"] = int(word)
        elif word in ("rated", "unrated") and "rated" not in found and "min" not in found:
            found["rated"] = word == "rated"
        elif re.fullmatch(r"(?:10|[1-9])\+", word) and "min" not in found and found.get("rated") is not False:
            found["min"] = int(word[:-1])
            found["rated"] = True
        else:
            rest.append(word)
    return " ".join(rest), found


def _search_keeps(entry: dict[str, Any], filters: dict[str, Any]) -> bool:
    words = set(re.split(r"[^a-z0-9]+", entry["title"].lower()))
    wanted = filters.get("kind")
    if wanted and entry["kind"] != wanted and not any(_SEARCH_KIND_WORDS.get(word) == wanted for word in words):
        return False
    year = filters.get("year")
    if year is not None and str(entry.get("year") or "")[:4] != str(year) and str(year) not in words:
        return False
    rating = next((source.get("rating") for source in entry["sources"] if source["tab"] == "ratings"), None)
    rated = any(source["tab"] == "ratings" for source in entry["sources"])
    if "rated" in filters and rated != filters["rated"]:
        return False
    if "min" in filters:
        try:
            return rating is not None and float(rating) >= filters["min"]
        except (TypeError, ValueError):
            return False
    return True


def _search_merge(
    cfg: dict[str, Any], profile_id: str, watchlist_allowed: bool, needle: str,
    find: Callable[[Any, bool], list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    titles: list[dict[str, Any]] = []
    owners: dict[str, dict[str, Any]] = {}
    for source, tab in (*_SEARCH_SOURCES, ("collection", "collection")):
        if source == "watchlist" and not watchlist_allowed:
            continue
        try:
            if source == "collection":
                collection = _collection_ready(cfg, profile_id)
                hits = find(collection, True) if collection is not None else []
            else:
                index = _search_history_index(cfg, profile_id, source)
                hits = find(index, False) if index is not None else []
        except Exception:
            continue
        for order, hit in enumerate(hits):
            tokens = _search_tokens(hit)
            entry = next((owners[token] for token in tokens if token in owners), None)
            if entry is None:
                entry = {
                    "kind": hit["kind"], "title": hit["title"], "year": hit["year"], "tmdb": hit["tmdb"] or hit["ids"].get("tmdb"),
                    "place": (_search_place(hit["title"], needle), order), "sources": [],
                }
                titles.append(entry)
            elif not entry["tmdb"]:
                entry["tmdb"] = hit["tmdb"] or hit["ids"].get("tmdb")
            for token in tokens:
                owners.setdefault(token, entry)
            if all(found["tab"] != tab for found in entry["sources"]):
                mark: dict[str, Any] = {"tab": tab, "type": _search_link_type(tab, hit), "count": hit["count"]}
                if hit["rating"] is not None:
                    mark["rating"] = hit["rating"]
                entry["sources"].append(mark)
    titles.sort(key=lambda entry: entry["place"])
    return titles


def _search_title_key(entry: dict[str, Any]) -> str:
    return f"{entry['kind']}:{entry['tmdb']}" if entry.get("tmdb") else f"{entry['kind']}:{entry['title'].lower()}:{entry.get('year') or ''}"


@router.get("/search")
def api_profile_search(
    request: Request,
    q: str = Query("", max_length=300),
    limit: int = Query(8, ge=1, le=20),
    user_profile: str = Query(""),
    kind: str = Query("", max_length=8),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, uid, _raw, user, token = ctx
    needle = q.strip().lower()
    if len(needle) < 2:
        return JSONResponse({"ok": True, "items": []}, headers={"Cache-Control": "no-store"})
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    watchlist_allowed = uid == ADMIN_USER_ID or bool(clean_managed_permissions(user.get("permissions")).get("watchlist"))
    kind = kind if kind in ("movie", "show") else ""
    ids = _search_id_needles(needle)
    if ids is not None:
        needles, id_kind = ids
        wanted = id_kind or kind

        def by_id(source: Any, collection: bool) -> list[dict[str, Any]]:
            return source.search_ids(needles, limit, kind=wanted) if collection else profile_history.search_ids(source, needles, limit, kind=wanted)

        found = _search_merge(cfg, profile_id, watchlist_allowed, "", by_id)
        items = [{key: value for key, value in entry.items() if key != "place"} for entry in found[:limit]]
        return JSONResponse({"ok": True, "items": items, "match": "id"}, headers={"Cache-Control": "no-store"})

    def by_title(text: str, wanted: str, count: int, browse: bool = False) -> Callable[[Any, bool], list[dict[str, Any]]]:
        def find(source: Any, collection: bool) -> list[dict[str, Any]]:
            if collection:
                return source.search_titles(text, count, kind=wanted, browse=browse)
            return profile_history.search_titles(source, text, count, kind=wanted, browse=browse)
        return find

    found = _search_merge(cfg, profile_id, watchlist_allowed, needle, by_title(needle, kind, limit))
    rest, filters = _search_filters(needle)
    if filters:
        seen = {_search_title_key(entry) for entry in found}
        narrowed = _search_merge(cfg, profile_id, watchlist_allowed, rest, by_title(rest, kind, _SEARCH_FILTER_LIMIT, browse=True))
        found = found + [entry for entry in narrowed if _search_title_key(entry) not in seen and _search_keeps(entry, filters)]
    items = [{key: value for key, value in entry.items() if key != "place"} for entry in found[:limit]]
    return JSONResponse({"ok": True, "items": items}, headers={"Cache-Control": "no-store"})


@router.get("/search/recent")
def api_profile_search_recent(
    request: Request,
    limit: int = Query(5, ge=1, le=10),
    user_profile: str = Query(""),
) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, _a, _uid, _raw, _user, token = ctx
    profile_id = str(effective_user_profile_id(cfg, token, user_profile) or "").strip()
    try:
        index = _search_history_index(cfg, profile_id, "synced")
        hits = profile_history.recent_titles(index, limit) if index is not None else []
    except Exception:
        hits = []
    items = []
    for hit in hits:
        item: dict[str, Any] = {
            "kind": hit["kind"], "title": hit["title"], "year": hit["year"], "tmdb": hit["tmdb"] or hit["ids"].get("tmdb"),
            "sources": [{"tab": "history", "type": _search_link_type("history", hit), "count": hit["count"]}],
        }
        if hit.get("view"):
            item["view"] = hit["view"]
        items.append(item)
    try:
        instance = hub_tracker.tracker_instance(cfg, request, user_profile)
        tracker = instance if hub_tracker.tracker_store(cfg, instance) is not None else ""
    except Exception:
        tracker = ""
    return JSONResponse({"ok": True, "items": items, "tracker": tracker}, headers={"Cache-Control": "no-store"})


@router.get("")
def api_profile_get(request: Request) -> JSONResponse:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    cfg, a, uid, raw, _user, token = ctx
    user = _public_profile(cfg, a, uid, raw, token)
    return JSONResponse({"ok": True, "user": user, "layout": resolved_layout(user["preferences"].get("layout"))}, headers={"Cache-Control": "no-store"})


@router.post("")
def api_profile_update(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str]:
        if "display_name" in (payload or {}):
            raw["display_name"] = _clean_display_name(payload.get("display_name"), str(raw.get("username") or "User"))
        if "preferences" in (payload or {}):
            current = clean_user_preferences(raw.get("preferences"))
            incoming = (payload or {}).get("preferences")
            merged = dict(current)
            if isinstance(incoming, dict):
                for key in ("playing_card", "quick_add", "timezone", "time_format", "date_format", "week_start", "media_card", "language", "theme", "start_page", *WIDGET_DISPLAY_KEYS):
                    if key in incoming:
                        merged[key] = bool(incoming[key]) if key in {"playing_card", "quick_add"} else incoming[key]
                if "layout" in incoming:
                    merged["layout"] = merge_layout(current.get("layout"), incoming["layout"])
            raw["preferences"] = clean_user_preferences(merged)
            if user.get("is_admin") and isinstance(incoming, dict) and "media_card" in incoming:
                cfg.setdefault("ui", {})["media_card"] = "compact" if incoming["media_card"] == "compact" else "full"
        return a, uid, raw, user, token

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token) = updated
    _audit(request, "profile_updated", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} updated their profile")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token), "layout": resolved_layout(raw.get("preferences", {}).get("layout"))}, headers={"Cache-Control": "no-store"})


@router.get("/avatar")
def api_profile_avatar(request: Request) -> Response:
    ctx = _profile_context(request)
    if isinstance(ctx, JSONResponse):
        return ctx
    _cfg, _a, _uid, raw, _user, _token = ctx
    return _avatar_response(raw)


@router.get("/avatar/{user_id}")
def api_profile_avatar_for_user(request: Request, user_id: str) -> Response:
    cfg = load_config() or {}
    token = request.cookies.get(COOKIE_NAME)
    user = current_user(cfg, token)
    if not user:
        return _json_error("Unauthorized", 401)
    wanted = _normalize_app_user_id(user_id)
    current = _normalize_app_user_id(user.get("id"))
    if not wanted:
        return _json_error("User not found", 404)
    if not user.get("is_admin") and current != wanted:
        return _json_error("Unauthorized", 403)
    a = _cfg_auth(cfg)
    if wanted == ADMIN_USER_ID:
        if not user.get("is_admin"):
            return _json_error("Unauthorized", 403)
        return _avatar_response(a)
    raw = _cfg_users(a).get(wanted)
    if not isinstance(raw, dict):
        return _json_error("User not found", 404)
    return _avatar_response(raw)


@router.post("/avatar")
def api_profile_avatar_save(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    preflight = _profile_context(request)
    if isinstance(preflight, JSONResponse):
        return preflight
    if not _origin_allowed(request):
        return _origin_blocked_response()
    decoded = _decode_avatar(payload or {})
    if isinstance(decoded, JSONResponse):
        return decoded
    data, content_type = decoded
    ext = AVATAR_TYPES[content_type][0]
    filename = f"{secrets.token_hex(16)}{ext}"
    path = _avatar_dir() / filename
    path.write_bytes(data)

    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str, Any]:
        old = raw.get("avatar")
        raw["avatar"] = {"file": filename, "content_type": content_type, "updated_at": int(time.time() * 1000)}
        return a, uid, raw, user, token, old

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        try:
            path.unlink(missing_ok=True)
        except Exception:
            pass
        return updated
    cfg, (a, uid, raw, user, token, old) = updated
    if isinstance(old, dict):
        old_path = _avatar_path(old.get("file"))
        if old_path and old_path != path:
            _remove_avatar_file(old_path)
    _audit(request, "profile_avatar_updated", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} updated their profile picture")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token)}, headers={"Cache-Control": "no-store"})


@router.delete("/avatar")
def api_profile_avatar_delete(request: Request) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str, Any]:
        avatar = raw.get("avatar")
        raw.pop("avatar", None)
        return a, uid, raw, user, token, avatar

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token, avatar) = updated
    if isinstance(avatar, dict):
        path = _avatar_path(avatar.get("file"))
        if path:
            _remove_avatar_file(path)
    _audit(request, "profile_avatar_removed", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} removed their profile picture")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token)}, headers={"Cache-Control": "no-store"})


@router.post("/password")
def api_profile_password(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str] | JSONResponse:
        current_password = str((payload or {}).get("current_password") or "")
        new_password = str((payload or {}).get("new_password") or "")
        pwd = _account_password(a, uid, raw)
        if not isinstance(pwd, dict) or not _password_matches(pwd, current_password):
            return _json_error("Current password is incorrect", 400)
        if len(new_password) < MIN_PASSWORD_LENGTH:
            return _json_error(f"Password must be at least {MIN_PASSWORD_LENGTH} characters", 400)
        if uid == ADMIN_USER_ID:
            a["password"] = _password_hash(new_password)
        else:
            raw["password"] = _password_hash(new_password)
        _clear_user_sessions_except(cfg, uid, token)
        return a, uid, raw, user, token

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token) = updated
    _audit(request, "profile_password_changed", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} changed their password")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token)}, headers={"Cache-Control": "no-store"})


@router.post("/totp/setup")
def api_profile_totp_setup(request: Request) -> JSONResponse:
    secret = _totp_new_secret()

    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[str, dict[str, Any], str, dict[str, Any], dict[str, Any]]:
        t = _totp_record_for_user(a, user)
        t["pending_secret"] = secret
        t["pending_created_at"] = int(time.time())
        return uid, user, str(user.get("username") or ""), t, raw

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    _cfg, (uid, user, username, t, _raw) = updated
    uri = _totp_uri(username, secret)
    _audit(request, "profile_totp_setup", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} started two-factor setup")
    return JSONResponse({"ok": True, "secret": secret, "otpauth_url": uri, "qr_svg": _qr_svg(uri), "totp": _totp_public(t)}, headers={"Cache-Control": "no-store"})


@router.post("/totp/verify")
def api_profile_totp_verify(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str, list[str]] | JSONResponse:
        t = _totp_record_for_user(a, user)
        pending = str(t.get("pending_secret") or "").strip()
        if not pending:
            return _json_error("No setup pending", 400)
        if not _totp_verify(pending, (payload or {}).get("code") or (payload or {}).get("totp_code")):
            return _json_error("Invalid verification code", 400)
        t["secret"] = pending
        t["enabled"] = True
        t.pop("pending_secret", None)
        t.pop("pending_created_at", None)
        codes = _generate_recovery_codes(raw)
        _clear_user_sessions_except(cfg, uid, token)
        return a, uid, raw, user, token, codes

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token, codes) = updated
    _audit(request, "profile_totp_enabled", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} enabled two-factor authentication")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token), "recovery_codes": codes}, headers={"Cache-Control": "no-store"})


@router.post("/totp/disable")
def api_profile_totp_disable(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str] | JSONResponse:
        current_password = str((payload or {}).get("current_password") or "")
        pwd = _account_password(a, uid, raw)
        if not isinstance(pwd, dict) or not _password_matches(pwd, current_password):
            return _json_error("Current password is incorrect", 400)
        t = _totp_record_for_user(a, user)
        t["enabled"] = False
        t["secret"] = ""
        t.pop("pending_secret", None)
        t.pop("pending_created_at", None)
        raw.pop("recovery_codes", None)
        _clear_user_sessions_except(cfg, uid, token)
        return a, uid, raw, user, token

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token) = updated
    _audit(request, "profile_totp_disabled", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} disabled two-factor authentication")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token)}, headers={"Cache-Control": "no-store"})


@router.post("/recovery-codes")
def api_profile_recovery_codes(request: Request, payload: dict[str, Any] = Body(default_factory=dict)) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str, list[str]] | JSONResponse:
        current_password = str((payload or {}).get("current_password") or "")
        pwd = _account_password(a, uid, raw)
        if not isinstance(pwd, dict) or not _password_matches(pwd, current_password):
            return _json_error("Current password is incorrect", 400)
        if not _totp_enabled(raw.get("totp")):
            return _json_error("Two-factor authentication is not enabled", 400)
        codes = _generate_recovery_codes(raw)
        return a, uid, raw, user, token, codes

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token, codes) = updated
    _audit(request, "profile_recovery_codes_generated", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} generated recovery codes")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token), "recovery_codes": codes}, headers={"Cache-Control": "no-store"})


@router.post("/sessions/revoke-others")
def api_profile_revoke_other_sessions(request: Request) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str]:
        _clear_user_sessions_except(cfg, uid, token)
        return a, uid, raw, user, token

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token) = updated
    _audit(request, "profile_sessions_revoked", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} revoked other sessions")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token)}, headers={"Cache-Control": "no-store"})


@router.delete("/sessions/{session_id}")
def api_profile_revoke_session(request: Request, session_id: str) -> JSONResponse:
    def _mutate(cfg: dict[str, Any], a: dict[str, Any], uid: str, raw: dict[str, Any], user: dict[str, Any], token: str) -> tuple[dict[str, Any], str, dict[str, Any], dict[str, Any], str] | JSONResponse:
        wanted = str(session_id or "").strip()
        current, _others = _public_session_state(a, token)
        if current and str(current.get("id") or "") == wanted:
            return _json_error("Use logout to end the current session", 400)
        sessions = _prune_sessions(_iter_sessions(a))
        kept: list[dict[str, Any]] = []
        deleted = False
        for session in sessions:
            same_session = str(session.get("id") or "").strip() == wanted
            same_user = _normalize_app_user_id(session.get("user_id")) == uid
            if same_session and same_user:
                deleted = True
                continue
            kept.append(session)
        if not deleted:
            return _json_error("Session not found", 404)
        a["sessions"] = kept
        _sync_legacy_session(a, kept)
        return a, uid, raw, user, token

    updated = _profile_write(request, _mutate)
    if isinstance(updated, JSONResponse):
        return updated
    cfg, (a, uid, raw, user, token) = updated
    _audit(request, "profile_session_revoked", actor=user, target_type=_target_type(uid), target_id=uid, message=f"{user.get('username') or 'User'} revoked a session")
    return JSONResponse({"ok": True, "user": _public_profile(cfg, a, uid, raw, token)}, headers={"Cache-Control": "no-store"})


def _qr_svg(value: str) -> str:
    try:
        import qrcode
        from qrcode.constants import ERROR_CORRECT_M
        import qrcode.image.svg

        qr = qrcode.QRCode(error_correction=ERROR_CORRECT_M, border=4, box_size=10)
        qr.add_data(str(value or ""))
        qr.make(fit=True)
        img = qr.make_image(image_factory=qrcode.image.svg.SvgPathImage)
        return img.to_string(encoding="unicode")
    except Exception:
        return ""
