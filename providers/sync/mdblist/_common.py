# /providers/sync/mdblist/_common.py
# Shared helpers for MDBList sync modules
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, TypeGuard

from cw_platform import capture_mode
from cw_platform.run_control import raise_if_cancelled
from cw_platform.config_base import state_dir as cw_state_dir

import requests

from .._log import log as cw_log
from .._pagination import PageGuard
from ._auth import is_configured as auth_configured
from ._auth import request_with_auth as mdblist_request_with_auth

STATE_DIR: Path | None = None


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR


WATERMARK_PATH = Path("mdblist.watermarks.json")
START_OF_TIME_ISO = "1900-01-01T00:00:00Z"
APP_NAME = "CrossWatch"
SCROBBLE_PAUSE_PATH = "/v2/scrobble/pause"
SHOW_BATCH_LIMIT = 200


class MDBListFetchError(RuntimeError):
    pass


class CursorPager:
    def __init__(self, limit: int):
        self.limit = max(1, min(int(limit), 1000))
        self.pages = 0
        self.cursor: str | None = None
        self.seen: set[str] = set()

    def params(self) -> dict[str, Any]:
        raise_if_cancelled()
        params: dict[str, Any] = {"limit": self.limit}
        if self.cursor is not None:
            params["cursor"] = self.cursor
        return params

    def advance(self, data: Any, response: Any) -> bool:
        if not isinstance(data, (Mapping, list)):
            raise MDBListFetchError("Invalid MDBList page response")
        pagination = data.get("pagination") if isinstance(data, Mapping) else None
        pagination = pagination if isinstance(pagination, Mapping) else {}
        headers = {str(k).lower(): v for k, v in (getattr(response, "headers", None) or {}).items()}
        cursor = pagination.get("next_cursor") or (data.get("next_cursor") if isinstance(data, Mapping) else None) or headers.get("x-next-cursor")
        has_more = pagination.get("has_more", headers.get("x-has-more"))
        self.pages += 1
        if has_more is not None and str(has_more).lower() in ("false", "0", "no"):
            return False
        if not cursor:
            if str(has_more).lower() in ("true", "1", "yes"):
                raise MDBListFetchError("MDBList page has more items but no next cursor")
            return False
        if not isinstance(cursor, str) or cursor in self.seen:
            raise MDBListFetchError("MDBList returned an invalid or repeated cursor")
        self.seen.add(cursor)
        self.cursor = cursor
        return True


def require_page(data: Any, what: str) -> None:
    if isinstance(data, list):
        return
    names = ("movies", "shows", "seasons", "episodes")
    if not isinstance(data, Mapping) or not any(name in data for name in names):
        raise MDBListFetchError(f"Invalid MDBList {what} response")
    if any(not isinstance(data[name], list) for name in names if name in data):
        raise MDBListFetchError(f"Invalid MDBList {what} rows")


def status_pages(client: Any, path: str, **params: Any) -> list[tuple[str, Mapping[str, Any]]]:
    pager = CursorPager(1000)
    guard = PageGuard(MDBListFetchError, "mdblist_status_repeated_page")
    result: list[tuple[str, Mapping[str, Any]]] = []
    expected = None
    while True:
        response = client.get("https://api.mdblist.com" + path, params={**params, **pager.params()})
        response.raise_for_status()
        data = response.json()
        require_page(data, "status")
        pagination = data.get("pagination") if isinstance(data, Mapping) else None
        if not isinstance(pagination, Mapping) or not any(k in pagination for k in ("has_more", "next_cursor")):
            raise MDBListFetchError("mdblist_status_missing_pagination")
        if "total" in pagination:
            total = pagination["total"]
            if type(total) is not int or total < 0 or (expected is not None and total != expected):
                raise MDBListFetchError("mdblist_status_changed_total")
            expected = total
        rows = [(bucket, row) for bucket in ("movies", "shows", "seasons", "episodes") for row in data.get(bucket, [])]
        if any(not isinstance(row, Mapping) for _, row in rows):
            raise MDBListFetchError("mdblist_status_invalid_row")
        guard.check(rows)
        more = pager.advance(data, response)
        if not rows and (more or pager.pages > 1):
            raise MDBListFetchError("mdblist_status_empty_page")
        result.extend(rows)
        if not more:
            if expected is not None and len(result) != expected:
                raise MDBListFetchError("mdblist_status_incomplete_read")
            return result




def _pair_scope() -> str | None:
    for k in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        v = os.getenv(k)
        if v and str(v).strip():
            return str(v).strip()
    return None




def _is_capture_mode() -> bool:
    return capture_mode.active("MDBLIST")


def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def _scoped_watermark_path(path: Path) -> Path:
    if path != WATERMARK_PATH:
        return path
    scope = _pair_scope()
    safe = _safe_scope(scope) if scope else "unscoped"
    return _state_dir() / f"mdblist.watermarks.{safe}.json"


def state_file(name: str) -> Path:
    scope = _pair_scope()
    safe = _safe_scope(scope) if scope else "unscoped"
    p = Path(name)
    if p.suffix:
        return _state_dir() / f"{p.stem}.{safe}{p.suffix}"
    return _state_dir() / f"{name}.{safe}"



def make_logger(tag: str) -> Callable[[str], None]:
    # Back-compat helper. Prefer using cw_log directly with structured fields.
    def _log(msg: str) -> None:
        cw_log("MDBLIST", tag, "debug", msg)
    return _log


def cfg_section(adapter: Any) -> Mapping[str, Any]:
    cfg = getattr(adapter, "config", {}) or {}
    if isinstance(cfg, dict) and isinstance(cfg.get("mdblist"), dict):
        return cfg["mdblist"]
    try:
        runtime_cfg = getattr(getattr(adapter, "cfg", None), "config", {}) or {}
        if isinstance(runtime_cfg, dict) and isinstance(runtime_cfg.get("mdblist"), dict):
            return runtime_cfg["mdblist"]
    except Exception:
        pass
    return {}


def instance_id(adapter: Any) -> str | None:
    inst = getattr(adapter, "instance_id", None)
    if inst:
        return str(inst)
    return None


def has_auth(data: Mapping[str, Any]) -> bool:
    return auth_configured(data)


def mdblist_request(adapter: Any, method: str, url: str, **kwargs: Any):
    cfg = getattr(adapter, "config", None) or getattr(adapter, "raw_cfg", None) or {}
    client = getattr(adapter, "client", None)
    session = getattr(client, "session", None) or requests.Session()
    timeout = kwargs.pop("timeout", getattr(getattr(adapter, "cfg", None), "timeout", 10.0))
    retries = kwargs.pop("max_retries", getattr(getattr(adapter, "cfg", None), "max_retries", 3))
    return mdblist_request_with_auth(
        session,
        method,
        url,
        cfg=cfg,
        instance_id=instance_id(adapter),
        timeout=timeout,
        max_retries=retries,
        **kwargs,
    )


def cfg_int(data: Mapping[str, Any], key: str, default: int) -> int:
    raw = data.get(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except Exception:
        return default


def cfg_bool(data: Mapping[str, Any], key: str, default: bool) -> bool:
    raw = data.get(key, default)
    if isinstance(raw, bool):
        return raw
    s = str(raw).strip().lower()
    if s in ("1", "true", "yes", "on"):
        return True
    if s in ("0", "false", "no", "off"):
        return False
    return default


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


def read_json(path: Path) -> dict[str, Any]:
    if _is_capture_mode():
        return {}
    _migrate_legacy_json(path)
    try:
        return json.loads(path.read_text("utf-8") or "{}")
    except Exception:
        return {}


def write_json(path: Path, data: Mapping[str, Any], *, indent: int | None = None, sort_keys: bool = True) -> None:
    if _is_capture_mode():
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        if indent is None:
            tmp.write_text(
                json.dumps(dict(data), ensure_ascii=False, separators=(",", ":"), sort_keys=sort_keys),
                "utf-8",
            )
        else:
            tmp.write_text(
                json.dumps(dict(data), ensure_ascii=False, indent=indent, sort_keys=sort_keys),
                "utf-8",
            )
        os.replace(tmp, path)
    except Exception:
        pass


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso_ok(value: Any) -> TypeGuard[str]:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except Exception:
        return False


def iso_z(value: str) -> str:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def as_epoch(iso: str) -> int | None:
    try:
        return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


ACTIVITY_SETTLE_SECONDS = 120
ACTIVITY_CACHE_VERSION = 2
PLAYS_SETTLE_SECONDS = 900
PLAY_CACHES = ("mdblist_history.events", "mdblist_status.lists")
PLAYS_REMOVED = "mdblist.plays_removed"


def account_scope(adapter: Any) -> str:
    cfg = cfg_section(adapter)
    account = next((str(cfg.get(k)) for k in ("user_id", "username", "api_key", "access_token") if cfg.get(k)), "")
    instance = str(getattr(adapter, "instance_id", None) or "default")
    return hashlib.sha256(json.dumps([instance, account]).encode("utf-8")).hexdigest()[:20]


def account_state_file(adapter: Any, prefix: str) -> Path:
    return state_file(f"{prefix}.{account_scope(adapter)}.json")


def activity_stamps(acts: Any, names: tuple[str, ...] | None = None) -> dict[str, Any] | None:
    if not isinstance(acts, Mapping):
        return None
    stamps = {str(k): v for k, v in acts.items() if k != "server_time" and (names is None or k in names)}
    return stamps if any(iso_ok(v) for v in stamps.values()) else None


def activity_settled(acts: Mapping[str, Any], stamps: Mapping[str, Any]) -> bool:
    server = acts.get("server_time")
    now = as_epoch(iso_z(server)) if iso_ok(server) else None
    now = int(time.time()) if now is None else now
    newest = max((as_epoch(iso_z(v)) or 0 for v in stamps.values() if iso_ok(v)), default=0)
    return now - newest >= ACTIVITY_SETTLE_SECONDS


def load_activity_cache(adapter: Any, path: Path, stamps: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if not stamps:
        return None
    doc = read_json(path)
    if not isinstance(doc, Mapping) or doc.get("version") != ACTIVITY_CACHE_VERSION or doc.get("settled") is not True or doc.get("stamps") != dict(stamps):
        return None
    if not _read_after_removals(adapter, doc.get("read_at")):
        return None
    data = doc.get("data")
    return dict(data) if isinstance(data, Mapping) else None


def save_activity_cache(path: Path, acts: Mapping[str, Any], stamps: Mapping[str, Any] | None, data: Mapping[str, Any],
                        *, read_at: float) -> None:
    if not stamps:
        return
    write_json(path, {"version": ACTIVITY_CACHE_VERSION, "stamps": dict(stamps), "read_at": read_at,
                      "settled": activity_settled(acts, stamps), "data": dict(data)})


def _plays_removed_path(adapter: Any) -> Path:
    return _state_dir() / f"{PLAYS_REMOVED}.{_safe_scope(instance_id(adapter) or 'default')}.json"


def _plays_removed_at(adapter: Any) -> float | None:
    path = _plays_removed_path(adapter)
    try:
        try:
            return float(json.loads(path.read_text("utf-8"))["at"])
        except (ValueError, KeyError, TypeError):
            return path.stat().st_mtime
    except FileNotFoundError:
        return None


def _read_after_removals(adapter: Any, read_at: Any) -> bool:
    try:
        removed_at = _plays_removed_at(adapter)
    except OSError:
        return False
    return removed_at is None or (isinstance(read_at, (int, float)) and read_at - removed_at >= PLAYS_SETTLE_SECONDS)


def forget_plays(adapter: Any) -> None:
    path = _plays_removed_path(adapter)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps({"at": time.time()}), "utf-8")
        os.replace(tmp, path)
    except OSError as exc:
        cw_log("MDBLIST", "state", "warn", "plays_removed_save_failed", error_type=type(exc).__name__)
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
    account = account_scope(adapter)
    for cached in [found for prefix in PLAY_CACHES for found in _state_dir().glob(f"{prefix}.{account}.*.json")]:
        try:
            cached.unlink(missing_ok=True)
        except OSError as exc:
            cw_log("MDBLIST", "state", "warn", "plays_cache_delete_failed", error_type=type(exc).__name__)


@contextmanager
def removing_plays(adapter: Any) -> Iterator[None]:
    forget_plays(adapter)
    try:
        yield
    finally:
        forget_plays(adapter)


def drop_activity_cache(path: Path) -> None:
    if _is_capture_mode():
        return
    try:
        path.unlink(missing_ok=True)
    except Exception:
        pass


def as_iso(ts: int) -> str:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    dt = epoch + timedelta(seconds=int(ts))
    return dt.isoformat().replace("+00:00", "Z")


def max_iso(a: str | None, b: str | None) -> str | None:
    if not iso_ok(a):
        return iso_z(b) if iso_ok(b) else None
    if not iso_ok(b):
        return iso_z(a)
    az = iso_z(a)
    bz = iso_z(b)
    ta = datetime.fromisoformat(az.replace("Z", "+00:00"))
    tb = datetime.fromisoformat(bz.replace("Z", "+00:00"))
    return az if ta >= tb else bz


def pad_since_iso(iso_ts: str, *, seconds: int = 2) -> str:
    ts = as_epoch(iso_ts)
    if ts is None:
        return iso_ts
    return as_iso(ts - max(0, int(seconds)))


def get_watermark(feature: str, *, path: Path = WATERMARK_PATH) -> str | None:
    p = _scoped_watermark_path(path)
    data = read_json(p)
    v = data.get(feature)
    return iso_z(v) if iso_ok(v) else None


def save_watermark(feature: str, iso_ts: str, *, path: Path = WATERMARK_PATH) -> None:
    p = _scoped_watermark_path(path)
    data = read_json(p)
    data[feature] = iso_z(iso_ts)
    write_json(p, data)


def update_watermark_if_new(feature: str, iso_ts: str | None, *, path: Path = WATERMARK_PATH) -> str | None:
    if not iso_ok(iso_ts):
        return get_watermark(feature, path=path)
    current = get_watermark(feature, path=path)
    new = max_iso(current, iso_ts)
    if new and new != current:
        save_watermark(feature, new, path=path)
    return new


def coalesce_since(
    feature: str,
    cfg_since: str | None = None,
    *,
    env_any: str | None = None,
    start: str = START_OF_TIME_ISO,
    watermark_path: Path = WATERMARK_PATH,
) -> str:
    env_feature = os.getenv(f"MDBLIST_{feature.upper()}_SINCE")
    env_any_val = os.getenv(env_any) if env_any else None
    for candidate in (get_watermark(feature, path=watermark_path), env_feature, env_any_val, cfg_since, start):
        if iso_ok(candidate):
            return iso_z(candidate)
    return start


__all__ = [
    "STATE_DIR",
    "WATERMARK_PATH",
    "state_file",
    "START_OF_TIME_ISO",
    "make_logger",
    "cfg_section",
    "cfg_int",
    "cfg_bool",
    "read_json",
    "write_json",
    "now_iso",
    "iso_ok",
    "iso_z",
    "as_epoch",
    "as_iso",
    "max_iso",
    "pad_since_iso",
    "get_watermark",
    "save_watermark",
    "update_watermark_if_new",
    "coalesce_since",
]
