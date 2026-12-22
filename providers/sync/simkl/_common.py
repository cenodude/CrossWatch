# SIMKL Module for common functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from cw_platform import capture_mode
from cw_platform import config_base
from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.simkl_http import token_key
from cw_platform.config_base import state_dir as cw_state_dir

START_OF_TIME_ISO = "1900-01-01T00:00:00Z"
DEFAULT_DATE_FROM = START_OF_TIME_ISO

SIMKL_BASE = "https://api.simkl.com"
URL_USER_SETTINGS = f"{SIMKL_BASE}/users/settings"
REWATCH_ACCOUNT_TYPES = frozenset({"pro", "vip"})
_SETTINGS_TTL = 300.0
_SETTINGS_MEMO: dict[str, tuple[float, dict[str, Any]]] = {}
_SETTINGS_LOCKS: dict[tuple[str, str], Any] = {}
_SETTINGS_GUARD = threading.Lock()


def account_settings_lock(key: str) -> Any:
    with _SETTINGS_GUARD:
        return _SETTINGS_LOCKS.setdefault((str(_state_dir()), key), threading.RLock())


def account_settings_ttl() -> float:
    try:
        return float(os.getenv("CW_SIMKL_ACCOUNT_TTL") or "3600")
    except Exception:
        return 3600.0


def account_cache_key(token: Any) -> str:
    return token_key(token)


def _account_cache_path(key: str) -> Path:
    return _state_dir() / f"simkl.account.{key}.json"


def account_settings_cached(key: str, max_age: float) -> dict[str, Any] | None:
    if not key or max_age <= 0:
        return None
    try:
        raw = json.loads(_account_cache_path(key).read_text("utf-8"))
    except Exception:
        return None
    if not isinstance(raw, Mapping):
        return None
    try:
        age = time.time() - float(raw.get("ts") or 0.0)
    except (TypeError, ValueError):
        return None
    data = raw.get("data")
    if age > max_age or not isinstance(data, str):
        return None
    try:
        cipher = config_base._get_cipher(create=False)
        if cipher is None:
            return None
        decoded = json.loads(cipher.decrypt(data.encode("ascii")))
    except Exception:
        return None
    return dict(decoded) if isinstance(decoded, Mapping) else None


def account_settings_store(key: str, data: Mapping[str, Any] | None) -> None:
    if not key or not isinstance(data, Mapping):
        return
    _SETTINGS_MEMO[key] = (time.time(), dict(data))
    path = _account_cache_path(key)
    try:
        with config_base._CONFIG_LOCK:
            cipher = config_base._get_cipher(create=True)
        if cipher is None:
            return
        encrypted = cipher.encrypt(json.dumps(dict(data)).encode("utf-8")).decode("ascii")
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_text(json.dumps({"ts": time.time(), "data": encrypted}), "utf-8")
        os.replace(tmp, path)
    except Exception:
        pass


class SIMKLFetchError(RuntimeError):
    """Raised when a SIMKL read cannot produce a good snapshot"""


class SIMKLQuotaError(SIMKLFetchError):
    cw_no_retry = True

    def __init__(self, until: float):
        self.until = float(until)
        super().__init__(f"SIMKL daily request limit reached, resets at {quota_reset_label(self.until)}")


_QUOTA_BLOCKS: dict[str, float] = {}
_QUOTA_LOCK = threading.Lock()
QUOTA_LOW_WATERMARK = 50


def quota_account_key(block: Mapping[str, Any] | None) -> str:
    blk = block if isinstance(block, Mapping) else {}
    seed = str(blk.get("access_token") or blk.get("refresh_token") or "").strip()
    return token_key(seed)


def _next_eastern_midnight(now: float) -> float:
    try:
        from zoneinfo import ZoneInfo

        tz = ZoneInfo("America/New_York")
        local = datetime.fromtimestamp(now, tz)
        nxt = (local + timedelta(days=1)).replace(hour=0, minute=0, second=5, microsecond=0)
        return nxt.timestamp()
    except Exception:
        return now + 3600.0


def block_quota(key: str, retry_after: Any = None) -> float:
    now = time.time()
    try:
        secs = float(retry_after)
    except (TypeError, ValueError):
        secs = 0.0
    until = now + secs if secs > 0 else _next_eastern_midnight(now)
    if key:
        with _QUOTA_LOCK:
            _QUOTA_BLOCKS[key] = max(until, _QUOTA_BLOCKS.get(key, 0.0))
    return until


def quota_blocked_until(key: str) -> float:
    if not key:
        return 0.0
    with _QUOTA_LOCK:
        until = _QUOTA_BLOCKS.get(key, 0.0)
        if until and until <= time.time():
            _QUOTA_BLOCKS.pop(key, None)
            return 0.0
        return until


_QUOTA_SEEN: dict[str, tuple[float, int | None, int | None]] = {}


def _int_or_none(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def record_quota(key: str, headers: Mapping[str, Any] | None) -> None:
    if not key or not headers:
        hdrs: Mapping[str, Any] = {}
    else:
        hdrs = {str(k).lower(): v for k, v in headers.items()}
    remaining = _int_or_none(hdrs.get("x-ratelimit-remaining"))
    if not key or remaining is None:
        return
    observation = (time.time(), _int_or_none(hdrs.get("x-ratelimit-limit")), remaining)
    from cw_platform.connection_status import worker_request

    if worker_request:
        worker_request("simkl_quota", key, observation)
    observe_quota(key, observation)


def observe_quota(key: str, observation: tuple[float, int | None, int | None]) -> None:
    with _QUOTA_LOCK:
        if key in _QUOTA_SEEN and _QUOTA_SEEN[key][0] >= observation[0]:
            return
        _QUOTA_SEEN[key] = observation
    from cw_platform.connection_status import bust_status

    bust_status()


def latest_quota(key: str) -> dict[str, Any]:
    if not key:
        return {}
    with _QUOTA_LOCK:
        seen = _QUOTA_SEEN.get(key)
    blocked = quota_blocked_until(key)
    if not seen and not blocked:
        return {}
    now = time.time()
    seen_at, limit, remaining = seen if seen else (0.0, None, None)
    resets_at = blocked or _next_eastern_midnight(seen_at or now)
    if seen and not blocked and resets_at <= now:
        return {"daily_quota_expired": True}
    out: dict[str, Any] = {
        "daily_limit": limit,
        "daily_remaining": 0 if blocked else remaining,
        "daily_resets_at": int(resets_at),
        "daily_resets_label": quota_reset_label(resets_at),
    }
    if seen_at:
        out["daily_seen_at"] = int(seen_at)
    return out


def quota_reset_label(until: float) -> str:
    try:
        return datetime.fromtimestamp(float(until)).astimezone().strftime("%Y-%m-%d %H:%M %Z").strip()
    except Exception:
        return "later"


def write_lock_held(resp: Any) -> bool:
    if getattr(resp, "status_code", 0) != 400:
        return False
    try:
        body = resp.json()
    except Exception:
        return False
    return isinstance(body, Mapping) and body.get("error") == "RATE_LIMIT"


_ALL_ITEMS_TYPES = ("movies", "shows", "anime")
_ALL_ITEMS_STATUSES = {
    "movies": ("plantowatch", "completed", "dropped"),
    "shows": ("watching", "plantowatch", "hold", "completed", "dropped"),
    "anime": ("watching", "plantowatch", "hold", "completed", "dropped"),
}


class _MergedItemsResponse:
    status_code = 200
    ok = True

    def __init__(self, body: dict[str, Any], headers: Any) -> None:
        self._body = body
        self.headers = headers if headers is not None else {}
        self.text = json.dumps(body)

    def json(self) -> dict[str, Any]:
        return self._body

    def raise_for_status(self) -> None:
        return None


def too_many_items(resp: Any) -> bool:
    if getattr(resp, "status_code", 0) != 400:
        return False
    try:
        body = resp.json()
    except Exception:
        return False
    return isinstance(body, Mapping) and body.get("error") == "max_items"


def get_all_items(session: Any, url: str, *, headers: Mapping[str, Any], params: Mapping[str, Any], timeout: float) -> Any:
    resp = session.get(url, headers=headers, params=params, timeout=timeout)
    if not too_many_items(resp):
        return resp
    parts: list[Any] = []
    for kind in _ALL_ITEMS_TYPES:
        part = session.get(f"{url}/{kind}", headers=headers, params=params, timeout=timeout)
        if too_many_items(part):
            for status in _ALL_ITEMS_STATUSES[kind]:
                piece = session.get(f"{url}/{kind}/{status}", headers=headers, params=params, timeout=timeout)
                if not piece.ok:
                    return piece
                parts.append(piece)
        elif not part.ok:
            return part
        else:
            parts.append(part)
    merged: dict[str, Any] = {}
    for part in parts:
        body = part.json() if (part.text or "").strip() else None
        if body is None:
            continue
        if not isinstance(body, Mapping):
            return part
        for bucket, rows in body.items():
            if isinstance(rows, list):
                merged.setdefault(bucket, []).extend(rows)
            else:
                merged.setdefault(bucket, rows)
    return _MergedItemsResponse(merged, getattr(parts[-1], "headers", None) if parts else getattr(resp, "headers", None))


def is_user_limit_response(resp: Any) -> bool:
    if getattr(resp, "status_code", 0) != 429:
        return False
    try:
        body = resp.json()
    except Exception:
        body = None
    if isinstance(body, Mapping):
        return str(body.get("error") or "").strip().lower() == "user_limit_exceeded"
    return "user_limit_exceeded" in str(getattr(resp, "text", "") or "")


def simkl_user_agent() -> str:
    return http_user_agent("SIMKL", override_env="CW_SIMKL_UA")


def simkl_app_version() -> str:
    return app_version()


def simkl_api_params(api_key: Any, **extra: Any) -> dict[str, Any]:
    params: dict[str, Any] = {
        "client_id": str(api_key or "").strip(),
        "app-name": "crosswatch",
        "app-version": simkl_app_version(),
    }
    params.update({k: v for k, v in extra.items() if v is not None})
    return params


def simkl_api_params_from_headers(headers: Mapping[str, Any], **extra: Any) -> dict[str, Any]:
    return simkl_api_params((headers or {}).get("simkl-api-key"), **extra)

STATE_DIR: Path | None = None


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR


def _pair_scope() -> str | None:
    for k in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        v = os.getenv(k)
        if v and str(v).strip():
            return str(v).strip()
    return None




def _is_capture_mode() -> bool:
    return capture_mode.active("SIMKL")


def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def state_file(name: str) -> Path:
    scope = _pair_scope()
    safe = _safe_scope(scope) if scope else "unscoped"
    p = Path(name)
    if p.suffix:
        return _state_dir() / f"{p.stem}.{safe}{p.suffix}"
    return _state_dir() / f"{name}.{safe}"


def scoped_state_path(name: str) -> Path:
    return state_file(name)


def _watermark_path() -> Path:
    return state_file("simkl.watermarks.json")


def _legacy_path(path: Path) -> Path | None:
    parts = path.stem.split(".")
    if len(parts) < 2:
        return None
    legacy_name = ".".join(parts[:-1]) + path.suffix
    legacy = path.with_name(legacy_name)
    return None if legacy == path else legacy


def _migrate_legacy_json(path: Path) -> None:
    if str(_pair_scope() or "").startswith("cw2_"):
        return
    if path.exists():
        return
    if _is_capture_mode() or _pair_scope() is None:
        return
    legacy = _legacy_path(path)
    if not legacy or not legacy.exists():
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_bytes(legacy.read_bytes())
        os.replace(tmp, path)
    except Exception:
        pass


def _read_json(path: Path, *, strict: bool = False) -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    _migrate_legacy_json(path)
    try:
        return json.loads(path.read_text("utf-8"))
    except FileNotFoundError:
        return {}
    except Exception as exc:
        if strict:
            raise SIMKLFetchError(f"state file unreadable: {path.name}") from exc
        return {}


def _write_json(path: Path, data: Mapping[str, Any]) -> bool:
    if _is_capture_mode() or _pair_scope() is None:
        return True
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True), "utf-8")
        os.replace(tmp, path)
    except Exception:
        return False
    return True


def load_watermarks() -> dict[str, str]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    data = _read_json(_watermark_path())
    return {k: str(v) for k, v in (data or {}).items() if isinstance(v, str) and v.strip()}


def save_watermark(feature: str, iso_ts: str) -> None:
    if _pair_scope() is None:
        return
    if (_pair_scope() or "").startswith("health:"):
        return
    data = load_watermarks()
    data[feature] = iso_ts
    _write_json(_watermark_path(), data)


def get_watermark(feature: str) -> str | None:
    return load_watermarks().get(feature)


def update_watermark_if_new(feature: str, iso_ts: str | None) -> str | None:
    if not _iso_ok(iso_ts):
        return get_watermark(feature)
    current = get_watermark(feature)
    new = _max_iso(current, iso_ts)
    if new and new != current:
        save_watermark(feature, new)
    return new


def normalize_flat_watermarks() -> None:
    p = _watermark_path()
    raw = _read_json(p)
    if not isinstance(raw, dict) or not raw:
        return
    data: dict[str, Any] = {str(k): v for k, v in raw.items() if isinstance(k, str)}
    changed = False

    def _fold(base_key: str, prefix: str) -> None:
        nonlocal changed
        candidates: list[str] = []
        for k, v in list(data.items()):
            if not k.startswith(prefix):
                continue
            if _iso_ok(v):
                candidates.append(_iso_z(str(v)))
            data.pop(k, None)
            changed = True
        if _iso_ok(data.get(base_key)):
            return
        if candidates:
            data[base_key] = max(candidates)
            changed = True

    _fold("watchlist", "watchlist:")
    _fold("watchlist_removed", "watchlist_removed:")
    _fold("ratings", "ratings:")
    _fold("history", "history:")

    if changed:
        _write_json(p, data)


def coalesce_date_from(
    feature: str,
    cfg_date_from: str | None = None,
    *,
    hard_default: str = START_OF_TIME_ISO,
) -> str:
    env_any = os.getenv("SIMKL_DATE_FROM")
    env_feature = os.getenv(f"SIMKL_{feature.upper()}_DATE_FROM")
    for candidate in (get_watermark(feature), env_feature, env_any, cfg_date_from, hard_default):
        if _iso_ok(candidate):
            return _iso_z(candidate)
    return hard_default


def _iso_ok(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except Exception:
        return False


def _iso_z(value: str | None) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid ISO timestamp")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _max_iso(a: str | None, b: str | None) -> str | None:
    if not _iso_ok(a):
        return _iso_z(b) if _iso_ok(b) else None
    if not _iso_ok(b):
        return _iso_z(a)
    a_z = _iso_z(a)
    b_z = _iso_z(b)
    dt_a = datetime.fromisoformat(a_z.replace("Z", "+00:00"))
    dt_b = datetime.fromisoformat(b_z.replace("Z", "+00:00"))
    return _iso_z(a if dt_a >= dt_b else b)


def build_headers(cfg: Mapping[str, Any], *, force_refresh: bool = False) -> dict[str, str]:
    target = cfg.get("simkl") or cfg
    api_key = str(target.get("api_key") or target.get("client_id") or "").strip()
    token = str(target.get("access_token") or "").strip()
    headers: dict[str, str] = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": simkl_user_agent(),
        "simkl-api-key": api_key,
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if force_refresh:
        headers["Cache-Control"] = "no-cache"
        headers.pop("If-None-Match", None)
    return headers


def adapter_headers(adapter: Any, *, force_refresh: bool = False) -> dict[str, str]:
    return build_headers(
        {"simkl": {"api_key": adapter.cfg.api_key, "access_token": adapter.cfg.access_token}},
        force_refresh=force_refresh,
    )


def load_json_state(path: str | Path, *, strict: bool = False) -> dict[str, Any]:
    p = Path(path)
    return _read_json(p, strict=strict)


def save_json_state(path: str | Path, data: Mapping[str, Any]) -> bool:
    p = Path(path)
    return _write_json(p, data)


_SLUG_SMALL_WORDS = {
    "a", "an", "and", "as", "at", "but", "by", "for", "in",
    "nor", "of", "on", "or", "per", "the", "to", "vs", "via", "with",
}


def slug_to_title(slug: str | None) -> str:
    s = (slug or "").strip().strip("/").replace("_", "-")
    if not s:
        return ""
    parts = [p for p in s.split("-") if p]
    out: list[str] = []
    for i, part in enumerate(parts):
        word = part.lower()
        if i and word in _SLUG_SMALL_WORDS:
            out.append(word)
        else:
            out.append(word[:1].upper() + word[1:])
    return " ".join(out)


_ANIME_TVDB_MAP_MEMO: dict[str, str] | None = None
_ANIME_TVDB_MAP_TTL_SEC = 24 * 3600
_ANIME_TVDB_MAP_DATE_FROM = START_OF_TIME_ISO


def anime_tvdb_map_path() -> Path:
    return state_file("simkl.anime.tvdb_map.json")


def load_anime_tvdb_map() -> tuple[dict[str, str], int]:
    if _is_capture_mode():
        return {}, 0
    try:
        raw = load_json_state(anime_tvdb_map_path())
        mp = dict(raw.get("map") or {})
        updated = int(raw.get("updated_at") or 0)
        return {str(k): str(v) for k, v in mp.items() if k and v}, updated
    except Exception:
        return {}, 0


def save_anime_tvdb_map(mp: Mapping[str, str]) -> None:
    if _is_capture_mode():
        return
    save_json_state(
        anime_tvdb_map_path(),
        {"updated_at": int(time.time()), "map": dict(mp)},
    )


def cache_anime_mappings(rows: Iterable[Mapping[str, Any]]) -> None:
    """Merge TVDB mappings learned from a normal anime snapshot into the local cache."""
    rows_list = [row for row in rows if isinstance(row, Mapping)]
    if not rows_list:
        return

    tvdb_map, _updated = load_anime_tvdb_map()
    observed_tvdb = False

    for row in rows_list:
        show = row.get("show") if isinstance(row.get("show"), Mapping) else row
        ids = dict(show.get("ids") or {}) if isinstance(show, Mapping) else {}
        simkl_id = str(ids.get("simkl") or ids.get("simkl_id") or "").strip()
        tvdb = str(ids.get("tvdb") or "").strip()
        observed_tvdb = observed_tvdb or bool(tvdb)
        for key in ("simkl", "tmdb", "imdb"):
            value = str(ids.get(key) or "").strip()
            if not value:
                continue
            token = f"{key}:{value}"
            if tvdb and tvdb_map.get(token) != tvdb:
                tvdb_map[token] = tvdb

    if observed_tvdb:
        global _ANIME_TVDB_MAP_MEMO
        _ANIME_TVDB_MAP_MEMO = dict(tvdb_map)
        save_anime_tvdb_map(tvdb_map)


def ensure_anime_tvdb_map(
    adapter: Any,
    *,
    fetch_rows: Callable[[], Iterable[Mapping[str, Any]]],
) -> dict[str, str]:
    global _ANIME_TVDB_MAP_MEMO
    if _ANIME_TVDB_MAP_MEMO is not None:
        return _ANIME_TVDB_MAP_MEMO

    mp, updated = load_anime_tvdb_map()
    if mp and updated and (time.time() - updated) < _ANIME_TVDB_MAP_TTL_SEC:
        _ANIME_TVDB_MAP_MEMO = mp
        return mp

    try:
        rows = list(fetch_rows() or [])
    except Exception:
        _ANIME_TVDB_MAP_MEMO = mp
        return mp

    built: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        show = row.get("show") if isinstance(row.get("show"), Mapping) else row
        ids = dict(show.get("ids") or {}) if isinstance(show, Mapping) else {}
        tvdb = str(ids.get("tvdb") or "").strip()
        if not tvdb:
            continue
        for key in ("tmdb", "imdb", "simkl"):
            value = str(ids.get(key) or "").strip()
            if value:
                built[f"{key}:{value}"] = tvdb
    if built:
        mp = built
        save_anime_tvdb_map(mp)
    _ANIME_TVDB_MAP_MEMO = mp
    return mp


def maybe_map_tvdb_ids(
    adapter: Any,
    ids: Mapping[str, Any],
    *,
    fetch_rows: Callable[[], Iterable[Mapping[str, Any]]],
) -> dict[str, str]:
    out = {k: str(v) for k, v in dict(ids).items() if v}
    if out.get("tvdb"):
        return out
    if not any(out.get(k) for k in ("tmdb", "imdb", "simkl")):
        return out
    mp = ensure_anime_tvdb_map(adapter, fetch_rows=fetch_rows)
    for key in ("tmdb", "imdb", "simkl"):
        value = out.get(key)
        if not value:
            continue
        tvdb = mp.get(f"{key}:{value}")
        if tvdb:
            out["tvdb"] = tvdb
            break
    return out


def sync_date_from(
    feature: str,
    *,
    cfg_date_from: str | None = None,
    shadow_has_data: bool = False,
) -> str | None:
    wm = get_watermark(feature)
    if wm:
        return coalesce_date_from(feature, cfg_date_from=cfg_date_from)
    env_any = os.getenv("SIMKL_DATE_FROM")
    env_feature = os.getenv(f"SIMKL_{feature.upper()}_DATE_FROM")
    for candidate in (env_feature, env_any, cfg_date_from):
        if _iso_ok(candidate):
            return _iso_z(candidate)
    return START_OF_TIME_ISO if shadow_has_data else None


_ACT_MEMO: dict[str, tuple[float, dict[str, Any], dict[str, Any]]] = {}


def memoize_activities(
    data: Mapping[str, Any] | None,
    rate: Mapping[str, Any] | None = None,
    *,
    token: str = "",
) -> None:
    global _ACT_MEMO
    if not isinstance(data, Mapping):
        return
    try:
        cached = dict(data)
    except Exception:
        return
    try:
        cached_rate = dict(rate or {})
    except Exception:
        cached_rate = {}
    _ACT_MEMO[account_cache_key(token)] = (time.time(), cached, cached_rate)


def fetch_activities(
    session: Any,
    headers: Mapping[str, str | bytes],
    *,
    timeout: float = 8.0,
    force: bool = False,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    global _ACT_MEMO
    now = time.time()
    key = account_cache_key(headers.get("Authorization"))
    ts, cached, rate_cached = _ACT_MEMO.get(key, (0.0, None, {}))
    if not force and cached is not None and (now - ts) < 10.0:
        return cached, rate_cached

    url = "https://api.simkl.com/sync/activities"
    rate: dict[str, Any] = {}
    try:
        resp = session.get(
            url,
            headers=dict(headers),
            params=simkl_api_params_from_headers(headers),
            timeout=timeout,
        )
        rate = parse_rate_limit(resp.headers)
        if 200 <= resp.status_code < 300:
            data = resp.json() if (resp.text or "").strip() else {}
            if isinstance(data, Mapping):
                out = dict(data)
                _ACT_MEMO[key] = (now, out, rate)
                return out, rate
        return None, rate
    except Exception:
        return None, rate


_GATED_READ_MAX_IDLE_S = 14 * 86400
_GATED_READ_OVERLAP_S = 60
_GATED_READ_BUCKETS = ("movies", "shows", "anime")


def _gated_read_path(name: str, key: str) -> Path:
    return _state_dir() / f"simkl.{name}.{key}.json"


def _full_read_markers(acts: Mapping[str, Any]) -> dict[str, str]:
    return {f"{kind}.{field}": str(block.get(field) or "") for kind, block in acts.items() if isinstance(block, Mapping)
            for field in ("removed_from_list", "rated_at")}


def _marker_time(marker: Any) -> datetime | None:
    try:
        when = datetime.fromisoformat(str(marker or "").strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return when.astimezone(timezone.utc) if when.tzinfo is not None else None


def _delta_since(marker: Any) -> str | None:
    when = _marker_time(marker)
    return (when - timedelta(seconds=_GATED_READ_OVERLAP_S)).strftime("%Y-%m-%dT%H:%M:%SZ") if when else None


def _settled(marker: Any) -> bool:
    when = _marker_time(marker)
    return when is not None and (datetime.now(timezone.utc) - when).total_seconds() >= _GATED_READ_OVERLAP_S


def _row_identity(row: Any) -> tuple[str, Any] | None:
    if not isinstance(row, Mapping):
        return None
    for kind in ("movie", "show"):
        media = row.get(kind)
        ids = media.get("ids") if isinstance(media, Mapping) else None
        if isinstance(ids, Mapping) and ids.get("simkl") is not None:
            return kind, ids["simkl"]
    return None


def _merge_delta(data: Mapping[str, Any], delta: Mapping[str, Any]) -> dict[str, Any] | None:
    changed: dict[tuple[str, Any], tuple[str, Any]] = {}
    for bucket in _GATED_READ_BUCKETS:
        rows = delta.get(bucket)
        if rows is None:
            continue
        if not isinstance(rows, list):
            return None
        for row in rows:
            identity = _row_identity(row)
            if identity is None:
                return None
            changed[identity] = (bucket, row)
    merged = dict(data)
    for bucket in _GATED_READ_BUCKETS:
        rows = data.get(bucket)
        if rows is not None and not isinstance(rows, list):
            return None
        kept = [row for row in rows or [] if _row_identity(row) not in changed]
        kept.extend(row for target, row in changed.values() if target == bucket)
        if kept or bucket in data:
            merged[bucket] = kept
    return merged


def _store_gated_read(name: str, path: Path, payload: Mapping[str, Any]) -> None:
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), "utf-8")
        os.replace(tmp, path)
        _prune_gated_reads(name, path)
    except Exception:
        tmp.unlink(missing_ok=True)


def _load_gated_read(path: Path) -> dict[str, Any] | None:
    try:
        cached = json.loads(path.read_text("utf-8"))
    except Exception:
        return None
    return cached if isinstance(cached, dict) and isinstance(cached.get("data"), Mapping) else None


def activity_gated_read(
    session: Any,
    headers: Mapping[str, Any],
    name: str,
    fetch: Callable[[str | None], Any],
    *,
    timeout: float = 8.0,
    valid: Callable[[Any], bool] = lambda data: data is not None,
) -> Any:
    key = account_cache_key(headers.get("Authorization"))
    acts, _rate = fetch_activities(session, headers, timeout=timeout, force=True) if key else (None, {})
    acts = acts if isinstance(acts, Mapping) else {}
    marker = str(acts.get("all") or "").strip()
    if not (key and marker):
        return fetch(None)
    path = _gated_read_path(name, key)
    cached = _load_gated_read(path)
    removed = _full_read_markers(acts)
    if cached is not None and cached.get("marker") == marker and cached.get("settled") and not cached.get("stale"):
        try:
            os.utime(path)
        except OSError:
            pass
        return cached["data"]
    since = _delta_since(cached.get("marker")) if cached is not None and cached.get("removed") == removed else None
    if since and cached is not None:
        delta = fetch(since)
        if not (valid(delta) and isinstance(delta, Mapping)):
            return delta
        merged = _merge_delta(cached["data"], delta)
        if merged is not None and valid(merged):
            _store_gated_read(name, path, {"marker": marker, "removed": removed, "settled": _settled(marker), "data": merged})
            return merged
    data = fetch(None)
    if valid(data) and isinstance(data, Mapping):
        _store_gated_read(name, path, {"marker": marker, "removed": removed, "settled": _settled(marker), "data": data})
    return data


def _prune_gated_reads(name: str, keep: Path) -> None:
    cutoff = time.time() - _GATED_READ_MAX_IDLE_S
    for other in keep.parent.glob(f"simkl.{name}.*.json"):
        try:
            if other != keep and other.stat().st_mtime < cutoff:
                other.unlink()
        except OSError:
            pass


def expire_activity_gated_read(headers: Mapping[str, Any], name: str) -> None:
    key = account_cache_key(headers.get("Authorization"))
    if not key:
        return
    path = _gated_read_path(name, key)
    cached = _load_gated_read(path)
    if cached is not None:
        _store_gated_read(name, path, {**cached, "stale": True})


def reset_user_settings_memo() -> None:
    global _SETTINGS_MEMO
    _SETTINGS_MEMO.clear()


def refresh_user_settings_from_activities(
    session: Any,
    headers: Mapping[str, str | bytes],
    activities: Mapping[str, Any] | None,
    *,
    timeout: float = 15.0,
) -> dict[str, Any] | None:
    with account_settings_lock(account_cache_key(headers.get("Authorization"))):
        latest = extract_latest_ts(activities or {}, (("settings", "all"),))
        max_age = float("inf")
        if latest:
            changed_at = datetime.fromisoformat(latest.replace("Z", "+00:00")).timestamp()
            max_age = max(0.0, time.time() - changed_at)
        cached = account_settings_cached(account_cache_key(headers.get("Authorization")), max_age)
        if cached is not None:
            return cached
        return fetch_user_settings(session, headers, timeout=timeout, force_refresh=True)


def fetch_user_settings(
    session: Any,
    headers: Mapping[str, str | bytes],
    *,
    timeout: float = 15.0,
    force_refresh: bool = False,
) -> dict[str, Any] | None:
    global _SETTINGS_MEMO
    with account_settings_lock(account_cache_key(headers.get("Authorization"))):
        now = time.time()
        key = account_cache_key((headers or {}).get("Authorization"))
        ts, cached = _SETTINGS_MEMO.get(key, (0.0, None))
        if cached is not None and not force_refresh and (now - ts) < _SETTINGS_TTL:
            return cached
        if not force_refresh:
            shared = account_settings_cached(key, float("inf"))
            if shared is not None:
                _SETTINGS_MEMO[key] = (now, shared)
                return shared
        try:
            resp = session.get(
                URL_USER_SETTINGS,
                headers=dict(headers),
                params=simkl_api_params_from_headers(headers),
                timeout=timeout,
            )
            if not (200 <= int(getattr(resp, "status_code", 0) or 0) < 300):
                return None
            data = resp.json()
        except Exception:
            return None
        if not isinstance(data, Mapping):
            return None
        out = dict(data)
        _SETTINGS_MEMO[key] = (now, out)
        account_settings_store(key, out)
        return out


def account_type(session: Any, headers: Mapping[str, str], *, timeout: float = 15.0) -> str:
    settings = fetch_user_settings(session, headers, timeout=timeout)
    if not isinstance(settings, Mapping):
        return ""
    account = settings.get("account")
    if not isinstance(account, Mapping):
        return ""
    return str(account.get("type") or "").strip().lower()


def rewatches_allowed(session: Any, headers: Mapping[str, str], *, timeout: float = 15.0) -> bool:
    return account_type(session, headers, timeout=timeout) in REWATCH_ACCOUNT_TYPES


def parse_rate_limit(headers: Mapping[str, str]) -> dict[str, Any]:
    def _to_int(value: str | None) -> int | None:
        try:
            return int(value) if value is not None else None
        except Exception:
            return None

    return {
        "limit": _to_int(headers.get("X-RateLimit-Limit") or headers.get("RateLimit-Limit") or headers.get("Ratelimit-Limit")),
        "remaining": _to_int(headers.get("X-RateLimit-Remaining") or headers.get("RateLimit-Remaining") or headers.get("Ratelimit-Remaining")),
        "reset_ts": _to_int(headers.get("X-RateLimit-Reset") or headers.get("RateLimit-Reset") or headers.get("Ratelimit-Reset")),
    }


def extract_latest_ts(activities: Mapping[str, Any], paths: Iterable[Sequence[str]]) -> str | None:
    latest: str | None = None
    for path in paths or []:
        current: Any = activities
        ok = True
        for key in path:
            if isinstance(current, Mapping) and key in current:
                current = current[key]
            else:
                ok = False
                break
        if ok and isinstance(current, str) and _iso_ok(current):
            latest = _max_iso(latest, current)
    return latest


def _fix_imdb(ids: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = dict(ids or {})
    imdb = out.get("imdb")
    if imdb:
        value = str(imdb).strip()
        if value and not value.startswith("tt"):
            digits = "".join(ch for ch in value if ch.isdigit())
            if digits:
                out["imdb"] = f"tt{digits}"
    return out


def _is_null_envelope(row: Any) -> bool:
    return isinstance(row, Mapping) and row.get("type") == "null" and row.get("body") is None


def _pick_payload(row: Mapping[str, Any]) -> Mapping[str, Any]:
    if not isinstance(row, Mapping) or _is_null_envelope(row):
        return {}
    row_type = str(row.get("type") or "").lower()
    if row_type and isinstance(row.get(row_type), Mapping):
        return row[row_type]
    for key in ("item", "entry", "media"):
        if isinstance(row.get(key), Mapping):
            return row[key]
    for key in ("movie", "show", "anime", "episode", "season"):
        if isinstance(row.get(key), Mapping):
            return row[key]
    if "ids" in row or "title" in row:
        return row
    return {}


def normalize(obj: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(obj, Mapping):
        return id_minimal({})
    payload = _pick_payload(obj)
    obj_type = str(obj.get("type") or "").lower()
    if not obj_type:
        for key in ("movie", "show", "anime"):
            if isinstance(obj.get(key), Mapping) or isinstance(
                payload.get(key) if isinstance(payload, Mapping) else None,
                Mapping,
            ):
                obj_type = key
                break

    if obj_type == "episode":
        ids = _fix_imdb((payload.get("ids") if isinstance(payload, Mapping) else None) or obj.get("ids") or {})
        show_ids_raw = obj.get("show_ids")
        show_ids = _fix_imdb(show_ids_raw) if isinstance(show_ids_raw, Mapping) else {}

        def _to_int(v: Any) -> int | None:
            try:
                return int(v)
            except Exception:
                return None

        raw_season = obj.get("season") if obj.get("season") is not None else obj.get("season_number")
        raw_episode = obj.get("episode") if obj.get("episode") is not None else obj.get("episode_number")
        base = {
            "type": "episode",
            "title": (payload.get("title") if isinstance(payload, Mapping) else None) or obj.get("title"),
            "year": (payload.get("year") if isinstance(payload, Mapping) else None) or obj.get("year"),
            "ids": {k: v for k, v in ids.items() if v},
            "season": _to_int(raw_season),
            "episode": _to_int(raw_episode),
            "show_ids": {k: v for k, v in show_ids.items() if v},
        }
        return id_minimal(base)

    if obj_type == "season":
        ids = _fix_imdb((payload.get("ids") if isinstance(payload, Mapping) else None) or obj.get("ids") or {})
        show_ids_raw = obj.get("show_ids")
        show_ids = _fix_imdb(show_ids_raw) if isinstance(show_ids_raw, Mapping) else {}

        def _to_int(v: Any) -> int | None:
            try:
                return int(v)
            except Exception:
                return None

        base = {
            "type": "season",
            "title": (payload.get("title") if isinstance(payload, Mapping) else None) or obj.get("title"),
            "year": (payload.get("year") if isinstance(payload, Mapping) else None) or obj.get("year"),
            "ids": {k: v for k, v in ids.items() if v},
            "season": _to_int(next((v for v in (obj.get("season"), obj.get("season_number"), obj.get("number")) if v is not None), None)),
            "series_title": obj.get("series_title"),
            "show_ids": {k: v for k, v in show_ids.items() if v},
        }
        return id_minimal(base)

    if obj_type not in ("movie", "show", "anime"):
        return id_minimal({})

    ids = _fix_imdb(payload.get("ids") or {})
    base = {
        "type": obj_type,
        "title": payload.get("title") or obj.get("title"),
        "year": payload.get("year") or obj.get("year"),
        "ids": {k: v for k, v in ids.items() if v},
    }
    if "part" in obj:
        base["part"] = obj.get("part")
    return id_minimal(base)


def key_of(item: Mapping[str, Any]) -> str:
    if not isinstance(item, Mapping):
        return ""

    typ = str(item.get("type") or "").lower()
    if typ == "episode":

        def _to_int(v: Any) -> int | None:
            try:
                return int(v)
            except Exception:
                return None

        raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
        raw_episode = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
        if raw_episode is None:
            raw_episode = item.get("number")
        s_num = _to_int(raw_season)
        e_num = _to_int(raw_episode)

        show_ids_raw = item.get("show_ids")
        show_ids = dict(show_ids_raw) if isinstance(show_ids_raw, Mapping) else {}
        if not show_ids:
            ids_raw = item.get("ids")
            ids = dict(ids_raw) if isinstance(ids_raw, Mapping) else {}
            show_ids = {k: ids[k] for k in ("tmdb", "imdb", "tvdb", "simkl") if ids.get(k)}

        if show_ids and s_num is not None and s_num >= 0 and e_num is not None and e_num > 0:
            show_key = (canonical_key(id_minimal({"type": "show", "ids": _fix_imdb(show_ids)})) or "").removesuffix("#show")
            if show_key:
                return f"{show_key}#s{s_num:02d}e{e_num:02d}"

    if typ == "season":

        def _to_int(v: Any) -> int | None:
            try:
                return int(v)
            except Exception:
                return None

        raw_season = item.get("season") if item.get("season") is not None else item.get("season_number")
        if raw_season is None:
            raw_season = item.get("number")
        s_num = _to_int(raw_season)

        show_ids_raw = item.get("show_ids")
        show_ids = dict(show_ids_raw) if isinstance(show_ids_raw, Mapping) else {}
        if not show_ids:
            ids_raw = item.get("ids")
            ids = dict(ids_raw) if isinstance(ids_raw, Mapping) else {}
            show_ids = {k: ids[k] for k in ("tmdb", "imdb", "tvdb", "simkl") if ids.get(k)}

        if show_ids and s_num is not None and s_num >= 0:
            show_key = (canonical_key(id_minimal({"type": "show", "ids": _fix_imdb(show_ids)})) or "").removesuffix("#show")
            if show_key:
                return f"{show_key}#season:{s_num}"

    k = canonical_key(normalize(item))
    return k or ""


__all__ = [
    "START_OF_TIME_ISO",
    "DEFAULT_DATE_FROM",
    "STATE_DIR",
    "state_file",
    "scoped_state_path",
    "load_watermarks",
    "save_watermark",
    "get_watermark",
    "update_watermark_if_new",
    "coalesce_date_from",
    "sync_date_from",
    "build_headers",
    "adapter_headers",
    "load_json_state",
    "save_json_state",
    "slug_to_title",
    "simkl_app_version",
    "simkl_api_params",
    "simkl_api_params_from_headers",
    "anime_tvdb_map_path",
    "load_anime_tvdb_map",
    "save_anime_tvdb_map",
    "cache_anime_mappings",
    "ensure_anime_tvdb_map",
    "maybe_map_tvdb_ids",
    "fetch_activities",
    "activity_gated_read",
    "get_all_items",
    "too_many_items",
    "write_lock_held",
    "expire_activity_gated_read",
    "memoize_activities",
    "parse_rate_limit",
    "extract_latest_ts",
    "canonical_key",
    "id_minimal",
    "key_of",
    "normalize",
    "normalize_flat_watermarks",
]
