# /providers/sync/plex/_common.py
# Plex Module for common utilities
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform import capture_mode
from cw_platform.path_matching import media_paths

import json
import hashlib
import os
import re
import shutil
import tempfile
import time
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
from contextvars import ContextVar
from datetime import datetime, timezone
import unicodedata
import uuid
import socket
import xml.etree.ElementTree as ET
from pathlib import Path
from threading import RLock, local
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import urlsplit, quote

from .._pagination import PageGuard
from cw_platform.run_control import SyncCancelled, raise_if_cancelled
from .._log import log as cw_log
from cw_platform.app_version import app_version, user_agent as http_user_agent
from cw_platform.log_context import log_run_id
from cw_platform.memory_release import register_cache
from cw_platform.id_map import ids_from
from cw_platform.config_base import state_dir as cw_state_dir

import plexapi
import requests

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
    return capture_mode.active("PLEX")


def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def scope_safe() -> str:
    scope = _pair_scope()
    return _safe_scope(scope) if scope else "unscoped"


def state_file(name: str) -> Path:
    safe = scope_safe()
    p = Path(name)
    scoped = _state_dir() / (f"{p.stem}.{safe}{p.suffix}" if p.suffix else f"{name}.{safe}")
    legacy = _state_dir() / (f"{p.stem}{p.suffix}" if p.suffix else name)
    if not str(_pair_scope() or "").startswith("cw2_") and (not _is_capture_mode()) and (not scoped.exists()) and legacy.exists():
        try:
            _state_dir().mkdir(parents=True, exist_ok=True)
            shutil.copy2(legacy, scoped)
        except Exception:
            pass
    return scoped


def read_json(path: Path) -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    try:
        return json.loads(path.read_text("utf-8") or "{}")
    except Exception:
        return {}


def global_state_read(name: str) -> dict[str, Any]:
    if _is_capture_mode():
        return {}
    try:
        data = json.loads((_state_dir() / name).read_text("utf-8") or "{}")
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def global_state_write(name: str, data: Mapping[str, Any]) -> bool:
    if _is_capture_mode():
        return False
    tmp = None
    try:
        _state_dir().mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=_state_dir(), prefix=name + ".",
                                         suffix=".tmp", delete=False) as handle:
            tmp = handle.name
            json.dump(dict(data), handle, separators=(",", ":"))
        os.replace(tmp, _state_dir() / name)
        tmp = None
        return True
    except OSError:
        return False
    finally:
        if tmp:
            try:
                os.unlink(tmp)
            except OSError:
                pass


def write_json(
    path: Path,
    data: Mapping[str, Any],
    *,
    indent: int | None = None,
    sort_keys: bool = True,
    separators: tuple[str, str] | None = (",", ":"),
) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_text(
            json.dumps(
                dict(data),
                ensure_ascii=False,
                indent=indent,
                sort_keys=sort_keys,
                separators=separators,
            ),
            "utf-8",
        )
        os.replace(tmp, path)
    except Exception:
        pass


try:
    from cw_platform.id_map import canonical_key, minimal as id_minimal, ids_from_guid
except ImportError:
    from _id_map import minimal as id_minimal, ids_from_guid  # type: ignore

_PLEX_CTX: dict[str, Any] = {"baseurl": None, "token": None, "account_token": None, "session": None}
_SCOPED_PLEX_CTX: ContextVar[dict[str, Any] | None] = ContextVar("plex_context", default=None)


def plex_context() -> dict[str, Any]:
    scoped = _SCOPED_PLEX_CTX.get()
    return scoped if scoped is not None else _PLEX_CTX


@contextmanager
def isolated_plex_context():
    token = _SCOPED_PLEX_CTX.set({"baseurl": None, "token": None, "account_token": None, "session": None})
    try:
        yield
    finally:
        _SCOPED_PLEX_CTX.reset(token)


def configure_plex_context(
    *,
    baseurl: str | None,
    token: str | None,
    account_token: str | None = None,
    session: requests.Session | None = None,
) -> None:
    context = plex_context()
    context["baseurl"] = baseurl.rstrip("/") if isinstance(baseurl, str) else None
    context["token"] = token or None
    context["session"] = session
    if account_token is not None:
        context["account_token"] = account_token or None


DISCOVER = "https://discover.provider.plex.tv"
METADATA = "https://metadata.provider.plex.tv"


class PlexRateLimited(RuntimeError):
    pass


_CLOUD_LOCK = RLock()
_CLOUD_BLOCKED_UNTIL = 0.0
_CLOUD_LAST_WAIT = 0.0
_CLOUD_WAIT: ContextVar[tuple[float, Callable[[float], None] | None, Callable[[], None] | None]] = ContextVar(
    "plex_cloud_wait", default=(300.0, None, None))


@contextmanager
def cloud_wait_budget(seconds: float, *, on_wait: Callable[[float], None] | None = None,
                      cancel: Callable[[], None] | None = None):
    token = _CLOUD_WAIT.set((float(seconds), on_wait, cancel))
    try:
        yield
    finally:
        _CLOUD_WAIT.reset(token)


def _retry_after(response: requests.Response) -> float:
    try:
        value = float(response.headers.get("Retry-After") or 60)
    except (TypeError, ValueError):
        value = 60.0
    return max(1.0, value)


def cloud_get(url: str, **kwargs: Any) -> requests.Response:
    global _CLOUD_BLOCKED_UNTIL, _CLOUD_LAST_WAIT
    budget, on_wait, cancel = _CLOUD_WAIT.get()
    waited = 0.0
    while True:
        with _CLOUD_LOCK:
            delay = _CLOUD_BLOCKED_UNTIL - time.time()
        if delay > 0:
            if waited + delay > budget:
                raise PlexRateLimited("Plex is rate limiting requests; retry in a few minutes")
            if on_wait:
                on_wait(delay)
            end = time.time() + delay
            while time.time() < end:
                (cancel or raise_if_cancelled)()
                time.sleep(min(1.0, max(0.0, end - time.time())))
            waited += delay
            continue
        response = requests.get(url, **kwargs)
        if response.status_code != 429:
            with _CLOUD_LOCK:
                _CLOUD_LAST_WAIT = 0.0
            return response
        delay = _retry_after(response)
        with _CLOUD_LOCK:
            if _CLOUD_BLOCKED_UNTIL <= time.time():
                if _CLOUD_LAST_WAIT and time.time() - _CLOUD_BLOCKED_UNTIL < 600:
                    delay = max(delay, min(300.0, _CLOUD_LAST_WAIT * 1.5))
                _CLOUD_LAST_WAIT = delay
                _CLOUD_BLOCKED_UNTIL = time.time() + delay
            delay = _CLOUD_BLOCKED_UNTIL - time.time()
        _warn("cloud_rate_limited", host=urlsplit(url).netloc, wait_s=round(delay))


_CLIENT_ID_LOCK: RLock = RLock()
_CLIENT_ID_CACHE: str | None = None


def stable_client_id() -> str:
    global _CLIENT_ID_CACHE
    for k in ("CW_PLEX_CID", "PLEX_CLIENT_IDENTIFIER", "X_PLEX_CLIENT_IDENTIFIER"):
        v = os.environ.get(k)
        if v and v.strip():
            return v.strip()

    base_state_dir = str(_state_dir())
    cid_dir = os.path.join(base_state_dir, "id")
    try:
        os.makedirs(cid_dir, exist_ok=True)
    except Exception:
        pass

    cid_path = os.path.join(cid_dir, "plex_client_id.txt")
    legacy_path = os.path.join(base_state_dir, "plex_client_id.txt")
    with _CLIENT_ID_LOCK:
        if _CLIENT_ID_CACHE:
            return _CLIENT_ID_CACHE
        try:
            if os.path.isfile(cid_path):
                existing = (Path(cid_path).read_text("utf-8") or "").strip()
                if existing:
                    _CLIENT_ID_CACHE = existing
                    return existing
            if os.path.isfile(legacy_path):
                legacy = (Path(legacy_path).read_text("utf-8") or "").strip()
                if legacy:
                    try:
                        Path(cid_path).write_text(legacy, "utf-8")
                        try:
                            os.remove(legacy_path)
                        except Exception:
                            pass
                    except Exception:
                        pass
                    _CLIENT_ID_CACHE = legacy
                    return legacy
            new_id = f"crosswatch-{uuid.uuid4().hex[:16]}"
            Path(cid_path).write_text(new_id, "utf-8")
            _CLIENT_ID_CACHE = new_id
            return new_id
        except Exception:
            host = socket.gethostname() or "host"
            cid = f"crosswatch-{host}"
            _CLIENT_ID_CACHE = cid
            return cid


def _apply_plexapi_identity(client_id: str) -> None:
    plexapi.BASE_HEADERS.update(
        {
            "X-Plex-Client-Identifier": client_id,
            "X-Plex-Product": "CrossWatch",
            "X-Plex-Platform": "CrossWatch",
            "X-Plex-Version": app_version(),
            "X-Plex-Device": "CrossWatch",
            "X-Plex-Device-Name": "CrossWatch",
        }
    )


CLIENT_ID = stable_client_id()
_apply_plexapi_identity(CLIENT_ID)

def set_client_id(value: str | None) -> str:
    global _CLIENT_ID_CACHE, CLIENT_ID
    cid = str(value or "").strip() or stable_client_id()
    with _CLIENT_ID_LOCK:
        _CLIENT_ID_CACHE = cid
        CLIENT_ID = cid
    for k in ("CW_PLEX_CID", "PLEX_CLIENT_IDENTIFIER", "X_PLEX_CLIENT_IDENTIFIER"):
        os.environ[k] = cid
    _apply_plexapi_identity(cid)
    return cid

def make_logger(feature: str):
    feat = str(feature or "common")
    def dbg(event: str, **fields: Any) -> None:
        cw_log("PLEX", feat, "debug", event, **fields)
    def info(event: str, **fields: Any) -> None:
        cw_log("PLEX", feat, "info", event, **fields)
    def warn(event: str, **fields: Any) -> None:
        cw_log("PLEX", feat, "warn", event, **fields)
    def error(event: str, **fields: Any) -> None:
        cw_log("PLEX", feat, "error", event, **fields)
    def log(msg: str) -> None:
        dbg(msg)
    return dbg, info, warn, error, log


# Meta enrichment log control
_META_LOG_LOCK: RLock = RLock()
_META_ENRICH_COUNTS: dict[str, int] = {}
_META_ENRICH_SHOWN: int = 0
_META_ENRICH_SUPPRESSED: int = 0
_META_ENRICH_LAST_FLUSH: float = time.monotonic()


def _meta_enrich_log_mode() -> str:
    v = str(os.getenv("CW_PLEX_META_ENRICH_LOG") or "").strip().lower()
    return v or "summary"

def _meta_enrich_detail_limit() -> int:
    try:
        return max(0, int(os.getenv("CW_PLEX_META_ENRICH_DETAIL_LIMIT") or "25"))
    except Exception:
        return 25

def _meta_enrich_flush_interval() -> float:
    try:
        return max(0.0, float(os.getenv("CW_PLEX_META_ENRICH_FLUSH_S") or "30"))
    except Exception:
        return 30.0

def _meta_enrich_record(action: str) -> None:
    with _META_LOG_LOCK:
        _META_ENRICH_COUNTS[action] = _META_ENRICH_COUNTS.get(action, 0) + 1

def _meta_enrich_note_shown() -> None:
    global _META_ENRICH_SHOWN
    with _META_LOG_LOCK:
        _META_ENRICH_SHOWN += 1

def _meta_enrich_note_suppressed() -> None:
    global _META_ENRICH_SUPPRESSED
    with _META_LOG_LOCK:
        _META_ENRICH_SUPPRESSED += 1

def _meta_enrich_maybe_flush(*, level: str = "debug") -> dict[str, Any] | None:
    global _META_ENRICH_LAST_FLUSH, _META_ENRICH_SHOWN, _META_ENRICH_SUPPRESSED
    interval = _meta_enrich_flush_interval()
    if interval <= 0:
        return None
    now = time.monotonic()
    with _META_LOG_LOCK:
        if not _META_ENRICH_COUNTS:
            _META_ENRICH_LAST_FLUSH = now
            return None
        if (now - _META_ENRICH_LAST_FLUSH) < interval:
            return None
        counts = dict(_META_ENRICH_COUNTS)
        suppressed = int(_META_ENRICH_SUPPRESSED)
        shown = int(_META_ENRICH_SHOWN)
        _META_ENRICH_COUNTS.clear()
        _META_ENRICH_SHOWN = 0
        _META_ENRICH_SUPPRESSED = 0
        _META_ENRICH_LAST_FLUSH = now
    return {
        "feature": "common",
        "event": "meta_enrich",
        "action": "summary",
        "level": level,
        "counts": counts,
        "shown": shown,
        "suppressed": suppressed,
    }

def emit(evt: dict[str, Any], *, default_feature: str = "common") -> None:
    try:
        feat = str(evt.get("feature") or default_feature)
        event = str(evt.get("event") or "event")
        action = evt.get("action")
        fields = {k: v for k, v in evt.items() if k not in {"feature", "event", "action", "level"}}
        if action is not None:
            fields["action"] = action

        if event == "meta_enrich":
            act = str(action or "event")
            if act != "summary":
                _meta_enrich_record(act)
                mode = _meta_enrich_log_mode()

                if mode == "off":
                    _meta_enrich_note_suppressed()
                    summ = _meta_enrich_maybe_flush()
                    if summ:
                        s_feat = str(summ.get("feature") or default_feature)
                        s_event = str(summ.get("event") or "event")
                        s_action = summ.get("action")
                        s_fields = {k: v for k, v in summ.items() if k not in {"feature", "event", "action", "level"}}
                        if s_action is not None:
                            s_fields["action"] = s_action
                        s_level = str(summ.get("level") or "debug")
                        cw_log("PLEX", s_feat, s_level, s_event, **s_fields)
                    return

                if mode == "summary":
                    _meta_enrich_note_suppressed()
                    summ = _meta_enrich_maybe_flush()
                    if summ:
                        s_feat = str(summ.get("feature") or default_feature)
                        s_event = str(summ.get("event") or "event")
                        s_action = summ.get("action")
                        s_fields = {k: v for k, v in summ.items() if k not in {"feature", "event", "action", "level"}}
                        if s_action is not None:
                            s_fields["action"] = s_action
                        s_level = str(summ.get("level") or "debug")
                        cw_log("PLEX", s_feat, s_level, s_event, **s_fields)
                    return

                if mode == "detail":
                    global _META_ENRICH_SHOWN, _META_ENRICH_SUPPRESSED
                    limit = _meta_enrich_detail_limit()
                    # Rate-limit detail lines per flush interval.
                    with _META_LOG_LOCK:
                        if _META_ENRICH_SHOWN >= limit:
                            _META_ENRICH_SUPPRESSED += 1
                            summ = _meta_enrich_maybe_flush()
                            if summ:
                                s_feat = str(summ.get("feature") or default_feature)
                                s_event = str(summ.get("event") or "event")
                                s_action = summ.get("action")
                                s_fields = {k: v for k, v in summ.items() if k not in {"feature", "event", "action", "level"}}
                                if s_action is not None:
                                    s_fields["action"] = s_action
                                s_level = str(summ.get("level") or "debug")
                                cw_log("PLEX", s_feat, s_level, s_event, **s_fields)
                            return
                        _META_ENRICH_SHOWN += 1
                else:
                    _meta_enrich_note_shown()

        level = str(evt.get("level") or "").strip().lower()
        if level not in ("debug", "info", "warn", "error"):
            if event == "meta_enrich" and str(action or "").endswith("_miss"):
                level = "warn"
            else:
                level = "debug" if event in ("meta_enrich", "hydrate") else "info"

        cw_log("PLEX", feat, level, event, **fields)
    except Exception:
        pass


def _plex_cfg(adapter: Any) -> Mapping[str, Any]:
    cfg = getattr(adapter, "config", {}) or {}
    return cfg.get("plex", {}) if isinstance(cfg, dict) else {}


def plex_cfg_get(adapter: Any, key: str, default: Any = None) -> Any:
    cfg = _plex_cfg(adapter)
    value = cfg.get(key, default) if isinstance(cfg, Mapping) else default
    return default if value is None else value


def plex_feature_cfg(adapter: Any, feature: str) -> Mapping[str, Any]:
    cfg = _plex_cfg(adapter)
    value = cfg.get(str(feature or "").strip()) if isinstance(cfg, Mapping) else {}
    return value if isinstance(value, Mapping) else {}


def plex_feature_library_ids(adapter: Any, feature: str) -> set[str]:
    try:
        cfg = plex_feature_cfg(adapter, feature)
        arr = cfg.get("libraries") or []
        return {str(int(x)) for x in arr if str(x).strip()}
    except Exception:
        return set()


def plex_worker_count(adapter: Any, cfg_key: str, env_key: str, default: int) -> int:
    try:
        workers = int(plex_cfg_get(adapter, cfg_key, 0) or 0)
    except Exception:
        workers = 0
    if workers <= 0:
        try:
            workers = int(os.environ.get(env_key, str(default)))
        except Exception:
            workers = default
    return max(1, min(workers, 64))


def active_pms_token(source: Any) -> str | None:
    candidates: list[Any] = []
    seen: set[int] = set()

    def add(obj: Any) -> None:
        if obj is None:
            return
        marker = id(obj)
        if marker in seen:
            return
        seen.add(marker)
        candidates.append(obj)

    add(getattr(getattr(source, "client", None), "server", None))
    add(getattr(source, "server", None))
    add(source)
    add(getattr(source, "client", None))
    add(getattr(source, "cfg", None))
    add(getattr(getattr(source, "client", None), "cfg", None))

    for obj in candidates:
        try:
            ses = getattr(obj, "session", None) or getattr(obj, "_session", None)
            headers = getattr(ses, "headers", None) or {}
            tok = headers.get("X-Plex-Token")
            if tok and str(tok).strip():
                return str(tok).strip()
        except Exception:
            pass

        for attr in ("token", "_token"):
            try:
                tok = getattr(obj, attr, None)
            except Exception:
                tok = None
            if tok and str(tok).strip():
                return str(tok).strip()

        try:
            cfg = getattr(obj, "cfg", None)
            tok = getattr(cfg, "token", None) if cfg is not None else None
            if tok and str(tok).strip():
                return str(tok).strip()
        except Exception:
            pass

    return None


def active_cloud_token(source: Any) -> str | None:
    for obj in (source, getattr(source, "client", None)):
        try:
            if bool(getattr(obj, "_cloud_token_suppressed", False)):
                return None
        except Exception:
            pass
        try:
            tok = getattr(obj, "cloud_token", None)
            if tok and str(tok).strip():
                return str(tok).strip()
        except Exception:
            pass
    for obj in (source, getattr(source, "client", None)):
        cfg = getattr(obj, "cfg", None)
        token = getattr(cfg, "token", None)
        if token and str(token).strip():
            return str(token).strip()
    return active_pms_token(source)


_dbg, _info, _warn, _error, _log = make_logger("common")


def _emit(evt: dict[str, Any]) -> None:
    emit(evt, default_feature="common")

def plex_headers(
    token: str,
    *,
    product: str = "CrossWatch",
    platform: str = "CrossWatch",
    version: str | None = None,
    client_id: str | None = None,
    accept: str = "application/json, application/xml;q=0.9, */*;q=0.5",
    user_agent: str | None = None,
) -> dict[str, str]:
    cid = str(client_id or CLIENT_ID or "").strip() or stable_client_id()
    version_s = str(version or app_version()).strip()
    headers = {
        "X-Plex-Product": product,
        "X-Plex-Platform": platform,
        "X-Plex-Version": version_s,
        "X-Plex-Client-Identifier": cid,
        "X-Plex-Token": token,
        "Accept": accept,
    }
    ua = str(user_agent or http_user_agent("Plex", override_env="CW_PLEX_UA")).strip()
    if ua:
        headers["User-Agent"] = ua
    return headers

def _safe_int(v: Any) -> int | None:
    try:
        if v is None:
            return None
        s = str(v).strip()
        return int(s) if s else None
    except Exception:
        return None


def _as_base_url(srv: Any) -> str | None:
    if not srv:
        return None

    def _root(u: str) -> str | None:
        try:
            p = urlsplit(u)
        except Exception:
            return None
        if not p.scheme or not p.netloc:
            return None
        return f"{p.scheme}://{p.netloc}"

    for attr in ("baseurl", "_baseurl", "serverUrl", "_serverUrl"):
        v = getattr(srv, attr, None)
        if isinstance(v, str):
            out = _root(v)
            if out:
                return out

    u = getattr(srv, "url", None)
    if callable(u):
        for key in ("/", ""):
            try:
                v = u(key, includeToken=False)
            except TypeError:
                try:
                    v = u(key)
                except Exception:
                    v = None
            except Exception:
                v = None
            if isinstance(v, str):
                out = _root(v)
                if out:
                    return out
    return None


def type_of(obj: Any) -> str:
    t = (getattr(obj, "type", None) or "").lower()
    return t if t in ("movie", "show", "season", "episode") else "movie"


def ids_from_obj(obj: Any) -> dict[str, str]:
    ids: dict[str, str] = {}
    rk = getattr(obj, "ratingKey", None)
    if rk is not None:
        ids["plex"] = str(rk)
    g = getattr(obj, "guid", None)
    if g:
        ids.update(ids_from_guid(str(g)))
    for gg in (getattr(obj, "guids", []) or []):
        val = getattr(gg, "id", None)
        if val:
            ids.update(ids_from_guid(str(val)))
    return {k: v for k, v in ids.items() if v and str(v).strip().lower() not in ("none", "null")}


def show_ids_hint(obj: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    gp = getattr(obj, "grandparentGuid", None)
    if gp:
        out.update(ids_from_guid(str(gp)))
    gp_rk = getattr(obj, "grandparentRatingKey", None)
    if gp_rk:
        out["plex"] = str(gp_rk)
    return {k: v for k, v in out.items() if v}


_LOOKUP_SCOPE: ContextVar[tuple[Any, ...] | None] = ContextVar("plex_lookup_scope", default=None)
_LOOKUP_CACHE = local()


@contextmanager
def guid_lookup_scope(key: tuple[Any, ...]):
    token = _LOOKUP_SCOPE.set(key)
    try:
        yield
    finally:
        _LOOKUP_SCOPE.reset(token)


def _guid_query_cache() -> dict[str, str | None]:
    key = _LOOKUP_SCOPE.get()
    if key is None:
        return {}
    entry = getattr(_LOOKUP_CACHE, "entry", None)
    if entry is None or entry[0] != key or (not log_run_id.get() and time.monotonic() - entry[1] >= 300):
        entry = (key, time.monotonic(), {})
        _LOOKUP_CACHE.entry = entry
    return entry[2]


def server_find_rating_key_by_guid(srv: Any, guids: Iterable[str]) -> str | None:
    candidates = list(dict.fromkeys(str(g) for g in (guids or []) if g))
    cache = _guid_query_cache()
    queried: set[str] = set()
    # PlexAPI XML query path
    try:
        for g in candidates:
            if g in cache:
                if cache[g]:
                    return cache[g]
                queried.add(g)
                continue
            try:
                qg = quote(str(g), safe="")
                root = srv.query(  # type: ignore[attr-defined]
                    f"/library/all?guid={qg}&X-Plex-Container-Start=0&X-Plex-Container-Size=1"
                )
                # A valid empty response is a completed lookup. Raw HTTP is
                # only needed if PlexAPI could not query or parse this GUID.
                if root is not None and getattr(root, "tag", None) == "MediaContainer":
                    queried.add(g)
                el = None
                try:
                    el = root.find(".//*[@ratingKey]") if root is not None else None
                except Exception:
                    el = None
                if el is not None:
                    a = getattr(el, "attrib", {}) or {}
                    rk = a.get("ratingKey") or a.get("ratingkey")
                    if rk:
                        cache[g] = str(rk)
                        return str(rk)
                if g in queried and root is not None and not list(root) and root.get("size") == "0":
                    cache[g] = None
            except Exception:
                continue
    except Exception:
        pass

    # Raw HTTP fallback
    base = _as_base_url(srv)
    tok = getattr(srv, "token", None) or getattr(srv, "_token", None) or ""
    ses = getattr(srv, "_session", None)
    if not (base and ses):
        return None

    hdrs = dict(getattr(ses, "headers", {}) or {})
    hdrs.update(plex_headers(tok, accept="application/xml, application/json;q=0.9,*/*;q=0.5"))

    for g in candidates:
        if g in queried:
            continue
        try:
            r = ses.get(
                f"{base}/library/all",
                params={"guid": g, "X-Plex-Container-Start": 0, "X-Plex-Container-Size": 1},
                headers=hdrs,
                timeout=8,
            )
            if not r.ok:
                continue

            ct = (r.headers.get("Content-Type", "") or "").lower()

            # JSON path
            if "json" in ct:
                j = r.json()
                container = j.get("MediaContainer") if isinstance(j, Mapping) else None
                if not isinstance(container, Mapping):
                    continue
                md = container.get("Metadata") or []
                if md and isinstance(md, list):
                    rk = md[0].get("ratingKey") or md[0].get("ratingkey")
                    if rk:
                        cache[g] = str(rk)
                        return str(rk)
                if not md and (container.get("size") == 0 or container.get("Metadata") == []):
                    cache[g] = None
                continue

            # XML path
            try:
                root = ET.fromstring(r.text or "")
            except Exception:
                continue

            el = root.find(".//*[@ratingKey]")
            if el is not None:
                rk = (el.attrib or {}).get("ratingKey") or (el.attrib or {}).get("ratingkey")
                if rk:
                    cache[g] = str(rk)
                    return str(rk)
            if root.tag == "MediaContainer" and not list(root) and root.get("size") == "0":
                cache[g] = None
        except Exception:
            pass
    return None


_FBGUID_MEMO: dict[str, Any] = {}
_FBGUID_MEMO_PATH: Path | None = None
_FBGUID_NOHIT = "__NOHIT__"
def _fbguid_cache_path() -> Path:
    return state_file("plex_fallback_memo.json")



def _fb_key_from_row(row: Any) -> str:
    def g(obj: Any, *names: str) -> str:
        for n in names:
            v = getattr(obj, n, None)
            if v:
                return str(v).strip().lower()
        if isinstance(obj, dict):
            for n in names:
                v = obj.get(n)
                if v:
                    return str(v).strip().lower()
        return ""

    t = g(row, "type")
    g0 = g(row, "guid")
    gp = g(row, "parentGuid")
    gg = g(row, "grandparentGuid")
    gprk = g(row, "grandparentRatingKey")
    if not t and isinstance(row, dict):
        t = str(row.get("type", "")).lower()
    if not g0 and isinstance(row, dict):
        g0 = str(row.get("guid", "")).lower()
    if not gp and isinstance(row, dict):
        gp = str(row.get("parentGuid", "")).lower()
    if not gg and isinstance(row, dict):
        gg = str(row.get("grandparentGuid", "")).lower()
    if isinstance(row, dict):
        title = str(row.get("grandparentTitle") or row.get("title") or "").strip().lower()
        year = row.get("year")
    else:
        title = (getattr(row, "grandparentTitle", None) or getattr(row, "title", None) or "")
        title = str(title).strip().lower()
        year = getattr(row, "year", None)
    try:
        yv = _year_from_any(year)
        ys = str(yv or "")
    except Exception:
        ys = ""
    if t == "episode":
        s = g(row, "parentIndex")
        e = g(row, "index")
        show_id = gprk or gg or gp or g0 or ""
        parts = ["k2", "ep", show_id, f"s{s}" if s else "", f"e{e}" if e else ""]
        if not show_id:
            parts += [title, ys]
        return "|".join([p for p in parts if p])
    parts = ["k2", (t or "item"), g0, title, ys]
    return "|".join([p for p in parts if p])


def _fb_cache_load() -> dict[str, Any]:
    global _FBGUID_MEMO_PATH, _FBGUID_MEMO_DIRTY
    path = _fbguid_cache_path()
    if path != _FBGUID_MEMO_PATH:
        if _FBGUID_MEMO_DIRTY and _FBGUID_MEMO_PATH is not None:
            _fb_cache_save()
        _FBGUID_MEMO.clear()
        _FBGUID_MEMO_DIRTY = False
        _FBGUID_MEMO_PATH = path
    if _FBGUID_MEMO:
        return _FBGUID_MEMO
    try:
        data = read_json(path)
        if isinstance(data, dict):
            _FBGUID_MEMO.update(data)
    except Exception:
        pass
    return _FBGUID_MEMO


def _fb_cache_save() -> None:
    try:
        write_json(_FBGUID_MEMO_PATH or _fbguid_cache_path(), _FBGUID_MEMO, indent=0, sort_keys=False, separators=(",", ":"))
    except Exception:
        pass

_FBGUID_MEMO_DIRTY: bool = False

def _fb_cache_flush() -> None:
    global _FBGUID_MEMO_DIRTY
    cloud_ids_flush()
    _ids_flush()
    if not _FBGUID_MEMO_DIRTY:
        return
    _fb_cache_save()
    _FBGUID_MEMO_DIRTY = False

_SHOW_PMS_GUID_CACHE: dict[str, dict[str, str]] = {}
_EP_SHOW_IDS_CACHE: dict[str, dict[str, str]] = {}

def _metadata_cache_key(rating_key: str, token: str | None = None, base: str | None = None) -> str:
    identity = [scope_safe(), base or plex_context().get("baseurl"), token or plex_context().get("token"), plex_context().get("account_token"), getattr(plex_context().get("session"), "verify", True)]
    digest = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    return f"{digest}:{rating_key}"


def _metadata_request(base: str, rating_key: str, token: str, *, session: Any = None, timeout: int = 10) -> requests.Response:
    cloud = base.rstrip("/") == METADATA
    source = "meta" if cloud else "pms"
    if not cloud and session is None and base.rstrip("/") == plex_context().get("baseurl"):
        session = plex_context().get("session")
    get = cloud_get if cloud else (requests.get if session is None else session.get)
    try:
        response = get(
            f"{base.rstrip('/')}/library/metadata/{rating_key}",
            headers=plex_headers(token), params={"includeGuids": 1}, timeout=timeout,
            verify=True if cloud else getattr(session, "verify", True),
        )
    except requests.RequestException as exc:
        _warn("hydrate_request_failed", rk=rating_key, source=source, error_type=type(exc).__name__)
        raise
    if not response.ok:
        log = _dbg if response.status_code == 404 else _warn
        log("hydrate_miss", rk=rating_key, source=source, status=response.status_code)
    return response


def _hydrate_show_ids_from_episode_rk(token: str | None, episode_rk: str | None) -> dict[str, str]:
    if not token or not episode_rk:
        return {}
    rk = str(episode_rk).strip()
    if not rk:
        return {}
    key = _metadata_cache_key(rk, token)
    _ids_load(key)

    with _HYDRATE_LOCK:
        hit = _EP_SHOW_IDS_CACHE.get(key)
    if hit is not None:
        return dict(hit)

    base = str(plex_context().get("baseurl") or "").strip().rstrip("/")

    def _parse(r: requests.Response) -> dict[str, str] | None:
        ctype = (r.headers.get("content-type") or "").lower()
        if "application/json" in ctype:
            data = r.json() or {}
            mc = data.get("MediaContainer") or data
        else:
            mc = (_xml_to_container(r.text or "") or {}).get("MediaContainer") or {}
        md = mc.get("Metadata") or []
        if not (isinstance(md, list) and md and isinstance(md[0], Mapping)):
            return None
        md0 = md[0]
        gp_guid = md0.get("grandparentGuid") or md0.get("grandparent_guid")
        gp_rk = md0.get("grandparentRatingKey") or md0.get("grandparent_rating_key")
        out: dict[str, str] = {}
        if gp_guid:
            out.update({k: v for k, v in ids_from_guid(str(gp_guid)).items() if v})
        if gp_rk:
            out["plex"] = str(gp_rk)
            extra = hydrate_external_ids(token, str(gp_rk))
            if extra:
                out.update({k: v for k, v in extra.items() if v})
            with _HYDRATE_LOCK:
                parent_failed["value"] = ("items", _metadata_cache_key(str(gp_rk), token)) in _HYDRATE_FAILED
        return {k: v for k, v in out.items() if v}

    bases: list[str] = []
    if base:
        bases.append(base)
    bases.append(METADATA)
    parent_failed = {"value": False}

    for target in bases:
        try:
            request_token = str(plex_context().get("account_token") or token) if target == METADATA else token
            r = _metadata_request(target, rk, request_token)
            if not r.ok:
                continue
            ids = _parse(r)
            if ids is None:
                continue
            _ids_put("episodes", key, dict(ids), ok=not parent_failed["value"])
            return dict(ids)
        except (PlexRateLimited, InterruptedError):
            raise
        except Exception:
            continue

    _ids_put("episodes", key, {}, ok=False)
    return {}


def _hydrate_show_ids_from_pms(obj: Any) -> dict[str, str]:
    rk = getattr(obj, "grandparentRatingKey", None)
    if not rk:
        return {}
    rk = str(rk)
    srv = getattr(obj, "_server", None)
    key = _metadata_cache_key(rk, getattr(srv, "token", None) or getattr(srv, "_token", None), _as_base_url(srv))
    _ids_load(key)
    with _HYDRATE_LOCK:
        hit = _SHOW_PMS_GUID_CACHE.get(key)
    if hit is not None:
        return hit
    base = _as_base_url(srv) or plex_context()["baseurl"]
    token = getattr(srv, "token", None) or getattr(srv, "_token", None) or plex_context()["token"]
    if not base or not token:
        _ids_put("shows", key, {}, ok=False)
        return {}
    try:
        r = _metadata_request(base, rk, token, session=getattr(srv, "_session", None), timeout=8)
        ids: dict[str, str] = {}
        found = False
        if r.ok:
            ctype = (r.headers.get("content-type") or "").lower()
            if "application/json" in ctype:
                data = r.json()
                mc = data.get("MediaContainer") or data
            else:
                mc = _xml_to_container(r.text or "").get("MediaContainer") or {}
            md = mc.get("Metadata") or []
            found = bool(md and isinstance(md, list) and isinstance(md[0], Mapping))
            for gg in (md[0].get("Guid") or []) if found else []:
                gid = gg.get("id")
                if gid:
                    ids.update(ids_from_guid(str(gid)))
        ids = {k: v for k, v in ids.items() if v}
        _ids_put("shows", key, ids, ok=found)
        return ids
    except Exception as e:
        _warn("hydrate_show_pms_failed", rk=rk, error=str(e))
        _ids_put("shows", key, {}, ok=False)
        return {}


_GUID_CACHE: dict[str, dict[str, str]] = {}
_HYDRATE_404: set[str] = set()
_HYDRATE_LOCK: RLock = RLock()
_CLOUD_IDS_NAME = "plex_cloud_ids.json"
_CLOUD_IDS_VERSION = 1
_CLOUD_IDS_SAVE_EVERY = 15
_CLOUD_IDS: dict[str, dict[str, Any]] | None = None
_CLOUD_IDS_DIRTY = False
_CLOUD_IDS_SAVED = 0.0


def _cloud_ids_valid(entry: Any) -> bool:
    return isinstance(entry, dict) and isinstance(entry.get("at"), (int, float)) and isinstance(entry.get("ids"), dict)


def _cloud_ids_entries() -> dict[str, dict[str, Any]]:
    global _CLOUD_IDS
    if _CLOUD_IDS is None:
        data = global_state_read(_CLOUD_IDS_NAME)
        items = data.get("items") if data.get("version") == _CLOUD_IDS_VERSION else None
        _CLOUD_IDS = {str(k): v for k, v in items.items() if _cloud_ids_valid(v)} if isinstance(items, dict) else {}
    return _CLOUD_IDS


def cloud_ids_get(rating_key: str) -> dict[str, str] | None:
    if _is_capture_mode():
        return None
    with _HYDRATE_LOCK:
        entry = _cloud_ids_entries().get(rating_key)
        return {str(k): str(v) for k, v in entry["ids"].items()} if entry and _cloud_ids_valid(entry) else None


def cloud_ids_put(rating_key: str, ids: Mapping[str, Any]) -> None:
    global _CLOUD_IDS_DIRTY
    if _is_capture_mode():
        return
    with _HYDRATE_LOCK:
        _cloud_ids_entries()[rating_key] = {"at": time.time(), "ids": {str(k): str(v) for k, v in ids.items() if v}}
        _CLOUD_IDS_DIRTY = True
    cloud_ids_flush(force=False)


def cloud_ids_flush(*, force: bool = True) -> None:
    global _CLOUD_IDS_DIRTY, _CLOUD_IDS_SAVED
    with _HYDRATE_LOCK:
        if not _CLOUD_IDS_DIRTY or _CLOUD_IDS is None:
            return
        if not force and time.time() - _CLOUD_IDS_SAVED < _CLOUD_IDS_SAVE_EVERY:
            return
        now = time.time()
        data = {"version": _CLOUD_IDS_VERSION, "items": {k: v for k, v in _CLOUD_IDS.items() if _cloud_ids_valid(v)}}
        _CLOUD_IDS_DIRTY = False
        _CLOUD_IDS_SAVED = now
    global_state_write(_CLOUD_IDS_NAME, data)


_IDS_NAME = "plex_ids.json"
_IDS_VERSION = 1
_IDS_TABLES = ("items", "shows", "episodes")
_IDS_LOADED = False
_IDS_DIRTY = False
_IDS_CLEARED = False
_IDS_GROUPS: set[str] = set()
_IDS_GROUP_SCOPES: dict[str, str] = {}
_IDS_FORGOTTEN: set[str] = set()
_HYDRATE_FAILED: set[tuple[str, str]] = set()


def _ids_caches() -> dict[str, dict[str, dict[str, str]]]:
    return {"items": _GUID_CACHE, "shows": _SHOW_PMS_GUID_CACHE, "episodes": _EP_SHOW_IDS_CACHE}


def _ids_group(key: str) -> str:
    return str(key).split(":", 1)[0]


def _ids_stale(table: str, key: str, ids: Any = None) -> bool:
    if not _IDS_FORGOTTEN:
        return False
    if str(key).rsplit(":", 1)[-1] in _IDS_FORGOTTEN:
        return True
    return table == "episodes" and isinstance(ids, Mapping) and str(ids.get("plex") or "") in _IDS_FORGOTTEN


def _ids_changed() -> None:
    global _IDS_DIRTY
    _IDS_DIRTY = True


def _ids_failed(table: str, key: str) -> None:
    with _HYDRATE_LOCK:
        _HYDRATE_FAILED.add((table, key))


def _ids_put(table: str, key: str, ids: dict[str, str], *, ok: bool) -> None:
    with _HYDRATE_LOCK:
        _ids_caches()[table][key] = ids
        if ok and not _is_capture_mode():
            _IDS_GROUP_SCOPES.setdefault(_ids_group(key), scope_safe())
            _ids_changed()
        else:
            _HYDRATE_FAILED.add((table, key))


def _ids_read() -> dict[str, Any] | None:
    try:
        text = (_state_dir() / _IDS_NAME).read_text("utf-8")
    except FileNotFoundError:
        return {}
    except OSError:
        return None
    try:
        data = json.loads(text or "{}")
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _ids_load(key: str | None = None) -> bool:
    global _IDS_LOADED
    if _is_capture_mode():
        return False
    group = _ids_group(key) if key else None
    if _IDS_LOADED and (group is None or group in _IDS_GROUPS):
        return True
    with _HYDRATE_LOCK:
        if _IDS_LOADED and (group is None or group in _IDS_GROUPS):
            return True
        data = _ids_read()
        if data is None:
            return False
        valid = data.get("version") == _IDS_VERSION
        if not _IDS_LOADED:
            _IDS_LOADED = True
            if valid:
                stamps: dict[tuple[str, str, int], tuple[int, dict[str, int]]] = {}
                for row in data.get("stamps") or []:
                    try:
                        base, section, plex_type, at, ahead = row
                        stamps[(str(base), str(section), int(plex_type))] = (int(at), {str(k): int(v) for k, v in dict(ahead).items()})
                    except Exception:
                        continue
                with _ID_SWEEP_LOCK:
                    _ID_SWEEP_STAMPS.update(stamps)
        if group is None:
            return True
        _IDS_GROUPS.add(group)
        _IDS_GROUP_SCOPES[group] = scope_safe()
        if not valid or _IDS_CLEARED:
            return True
        for table, cache in _ids_caches().items():
            rows = data.get(table)
            for row_key, ids in (rows.items() if isinstance(rows, dict) else ()):
                row_key = str(row_key)
                if _ids_group(row_key) == group and isinstance(ids, dict) and not _ids_stale(table, row_key, ids):
                    if row_key not in cache or (table, row_key) in _HYDRATE_FAILED:
                        cache[row_key] = {str(k): str(v) for k, v in ids.items()}
                        _HYDRATE_FAILED.discard((table, row_key))
        _HYDRATE_404.update(k for k in data.get("missing") or []
                            if isinstance(k, str) and _ids_group(k) == group and not _ids_stale("items", k))
        return True


def _ids_flush() -> bool:
    global _IDS_DIRTY
    with _HYDRATE_LOCK:
        if not _IDS_DIRTY:
            return True
        if _is_capture_mode() or not _ids_load():
            return False
        stored = {} if _IDS_CLEARED else _ids_read()
        if stored is None:
            return False
        stored = stored if stored.get("version") == _IDS_VERSION else {}
        missing = {k for k in stored.get("missing") or []
                   if isinstance(k, str) and _ids_group(k) not in _IDS_GROUPS and not _ids_stale("items", k)}
        data: dict[str, Any] = {"version": _IDS_VERSION, "missing": sorted(missing | _HYDRATE_404)}
        for table, cache in _ids_caches().items():
            rows = stored.get(table)
            kept = {str(k): ids for k, ids in (rows.items() if isinstance(rows, dict) else ())
                    if _ids_group(str(k)) not in _IDS_GROUPS and isinstance(ids, dict) and not _ids_stale(table, str(k), ids)}
            kept.update({key: ids for key, ids in cache.items()
                         if (table, key) not in _HYDRATE_FAILED and not (table == "items" and key in _HYDRATE_404)})
            data[table] = kept
        stored_groups = stored.get("groups")
        groups = {str(g): str(sc) for g, sc in (stored_groups.items() if isinstance(stored_groups, dict) else ())
                  if str(g) not in _IDS_GROUPS}
        groups.update(_IDS_GROUP_SCOPES)
        present = {_ids_group(k) for table in _IDS_TABLES for k in data[table]} | {_ids_group(k) for k in data["missing"]}
        data["groups"] = {g: sc for g, sc in groups.items() if g in present}
        with _ID_SWEEP_LOCK:
            data["stamps"] = [[base, section, plex_type, at, dict(ahead)]
                              for (base, section, plex_type), (at, ahead) in _ID_SWEEP_STAMPS.items()]
        if not global_state_write(_IDS_NAME, data):
            return False
        _IDS_DIRTY = False
        return True


def forget_pair_ids(scopes: Iterable[str]) -> int:
    wanted = {_safe_scope(str(scope)) for scope in scopes if str(scope or "").strip()}
    if not wanted or _is_capture_mode():
        return 0
    with _HYDRATE_LOCK:
        data = _ids_read()
        if data is None:
            raise RuntimeError("plex_ids_unreadable")
        valid = data.get("version") == _IDS_VERSION
        raw_groups = data.get("groups")
        stored_groups: dict[str, Any] = raw_groups if valid and isinstance(raw_groups, dict) else {}
        drop = {str(g) for g, sc in stored_groups.items() if str(sc) in wanted}
        drop |= {g for g, sc in _IDS_GROUP_SCOPES.items() if sc in wanted}
        if not drop:
            return 0
        removed: set[tuple[str, str]] = set()
        for table, cache in _ids_caches().items():
            for key in [k for k in cache if _ids_group(k) in drop]:
                cache.pop(key, None)
                removed.add((table, key))
        _HYDRATE_404.difference_update({k for k in _HYDRATE_404 if _ids_group(k) in drop})
        _HYDRATE_FAILED.difference_update({e for e in _HYDRATE_FAILED if _ids_group(e[1]) in drop})
        for group in drop:
            _IDS_GROUP_SCOPES.pop(group, None)
            _IDS_GROUPS.discard(group)
        if not valid:
            return len(removed)
        for table in _IDS_TABLES:
            rows = data.get(table)
            if isinstance(rows, dict):
                removed.update((table, str(k)) for k in rows if _ids_group(str(k)) in drop)
                data[table] = {k: v for k, v in rows.items() if _ids_group(str(k)) not in drop}
        data["missing"] = [k for k in data.get("missing") or [] if isinstance(k, str) and _ids_group(k) not in drop]
        data["groups"] = {g: sc for g, sc in stored_groups.items() if str(g) not in drop}
        if not global_state_write(_IDS_NAME, data):
            raise RuntimeError("plex_ids_unwritable")
    return len(removed)


def _drop_id_state() -> None:
    global _IDS_LOADED, _IDS_DIRTY, _IDS_CLEARED
    for cache in _ids_caches().values():
        cache.clear()
    _HYDRATE_404.clear()
    _HYDRATE_FAILED.clear()
    with _ID_SWEEP_LOCK:
        _ID_SWEEP_STAMPS.clear()
    _IDS_GROUPS.clear()
    _IDS_GROUP_SCOPES.clear()
    _IDS_FORGOTTEN.clear()
    _IDS_LOADED = False
    _IDS_DIRTY = False
    _IDS_CLEARED = False


def _release_id_files() -> None:
    global _CLOUD_IDS, _FBGUID_MEMO_PATH
    _fb_cache_flush()
    with _HYDRATE_LOCK:
        if not _CLOUD_IDS_DIRTY:
            _CLOUD_IDS = None
        _SHOW_EPISODE_CACHE.clear()
        if not _ids_flush():
            _warn("id_file_save_failed")
        else:
            _drop_id_state()
    if not _FBGUID_MEMO_DIRTY:
        _FBGUID_MEMO.clear()
        _FBGUID_MEMO_PATH = None


def discard_id_files(*, save_dirty: bool = True) -> None:
    global _CLOUD_IDS, _CLOUD_IDS_DIRTY, _FBGUID_MEMO_PATH, _FBGUID_MEMO_DIRTY
    with _HYDRATE_LOCK:
        _CLOUD_IDS = None
        _CLOUD_IDS_DIRTY = False
        _SHOW_EPISODE_CACHE.clear()
        _drop_id_state()
        if save_dirty and _FBGUID_MEMO_DIRTY:
            _fb_cache_save()
        _FBGUID_MEMO.clear()
        _FBGUID_MEMO_PATH = None
        _FBGUID_MEMO_DIRTY = False


register_cache("plex_id_files", _release_id_files, discard_id_files, after_worker=lambda: discard_id_files(save_dirty=False))


def release_id_files_when_idle() -> None:
    try:
        from api.syncAPI import _is_sync_running

        if _is_sync_running():
            return
    except Exception:
        pass
    _release_id_files()


def _xml_to_container(xml_text: str) -> Mapping[str, Any]:
    def _meta_row(elem: ET.Element) -> dict[str, Any]:
        a = elem.attrib
        return {
            "type": a.get("type"),
            "title": a.get("title"),
            "year": _safe_int(a.get("year")),
            "viewCount": _safe_int(a.get("viewCount")),
            "viewedAt": _safe_int(a.get("viewedAt")),
            "lastViewedAt": _safe_int(a.get("lastViewedAt")),
            "addedAt": _safe_int(a.get("addedAt")),
            "updatedAt": _safe_int(a.get("updatedAt")),
            "originallyAvailableAt": a.get("originallyAvailableAt"),
            "guid": a.get("guid"),
            "ratingKey": a.get("ratingKey"),
            "parentGuid": a.get("parentGuid"),
            "parentRatingKey": a.get("parentRatingKey"),
            "parentTitle": a.get("parentTitle"),
            "grandparentGuid": a.get("grandparentGuid"),
            "grandparentRatingKey": a.get("grandparentRatingKey"),
            "grandparentTitle": a.get("grandparentTitle"),
            "index": _safe_int(a.get("index")),
            "parentIndex": _safe_int(a.get("parentIndex")),
            "librarySectionID": _safe_int(
                a.get("librarySectionID")
                or a.get("sectionID")
                or a.get("librarySectionId")
                or a.get("sectionId")
            ),
            "userRating": a.get("userRating"),
            "lastRatedAt": a.get("lastRatedAt"),
            "Guid": [{"id": (g.attrib.get("id") or "")} for g in elem.findall("./Guid") if g.attrib.get("id")],
        }

    root = ET.fromstring(xml_text)
    mc = root if root.tag.endswith("MediaContainer") else root.find(".//MediaContainer")
    if mc is None:
        raise ValueError("plex_xml_missing_media_container")

    out_mc: dict[str, Any] = {}
    for k in ("totalSize", "size", "offset"):
        if k in mc.attrib:
            out_mc[k] = _safe_int(mc.attrib.get(k))

    rows: list[Mapping[str, Any]] = []
    for elem in list(mc):
        if getattr(elem, "tag", "") == "SearchResults":
            continue
        a = getattr(elem, "attrib", {}) or {}
        if not a:
            continue
        if not (a.get("ratingKey") or a.get("guid") or a.get("type")):
            continue
        rows.append(_meta_row(elem))

    sr_list: list[Mapping[str, Any]] = []
    for sr in mc.findall("./SearchResults"):
        sr_obj: dict[str, Any] = {
            "id": sr.attrib.get("id"),
            "title": sr.attrib.get("title"),
            "size": _safe_int(sr.attrib.get("size")),
            "SearchResult": [],
        }
        for it in sr.findall("./SearchResult"):
            md = it.find("./Metadata")
            if md is not None:
                sr_obj["SearchResult"].append({"Metadata": _meta_row(md)})
                continue
            md_attr = it.attrib.get("Metadata")
            if md_attr and md_attr != "[object Object]":
                sr_obj["SearchResult"].append({"Metadata": {"title": md_attr}})
        sr_list.append(sr_obj)

    out_mc["Metadata"] = rows
    out_mc["SearchResults"] = sr_list
    return {"MediaContainer": out_mc}


_PRIME_BATCH_SIZE = 100
_EXTERNAL_ID_KEYS = ("tmdb", "imdb", "tvdb")


def _response_metadata_rows(r: requests.Response) -> list[Mapping[str, Any]]:
    ctype = (r.headers.get("content-type") or "").lower()
    if "application/json" in ctype:
        data = r.json() or {}
        mc = data.get("MediaContainer") or data
    else:
        mc = (_xml_to_container(r.text or "") or {}).get("MediaContainer") or {}
    md = mc.get("Metadata") or []
    return [row for row in md if isinstance(row, Mapping)] if isinstance(md, list) else []


def _row_guid_ids(row: Mapping[str, Any]) -> dict[str, str]:
    ids: dict[str, str] = {}
    for gg in row.get("Guid") or []:
        gid = gg.get("id") if isinstance(gg, Mapping) else None
        if gid:
            ids.update(ids_from_guid(str(gid)))
    return {k: v for k, v in ids.items() if v}


def _row_hydration_keys(row: Mapping[str, Any], hydrate_item_ids: bool) -> list[str]:
    keys: list[str] = []
    ids = ids_from_discover_row(row)
    if hydrate_item_ids and not any(k in ids for k in _EXTERNAL_ID_KEYS) and row.get("ratingKey"):
        keys.append(str(row["ratingKey"]))
    if str(row.get("type") or "movie").lower() in ("season", "episode") and row.get("grandparentRatingKey"):
        gp = row.get("grandparentGuid")
        show_ids = {k: v for k, v in ids_from_guid(str(gp)).items() if v} if gp else {}
        if not any(show_ids.get(k) for k in _EXTERNAL_ID_KEYS):
            keys.append(str(row["grandparentRatingKey"]))
    return keys


def prime_external_ids(token: str | None, rows: Iterable[Mapping[str, Any]], *, hydrate_item_ids: bool = True) -> None:
    base = str(plex_context().get("baseurl") or "").strip().rstrip("/")
    if not token or not base:
        return
    wanted: dict[str, str] = {}
    _ids_load(_metadata_cache_key("", token))
    try:
        with _HYDRATE_LOCK:
            for row in rows:
                for rk in _row_hydration_keys(row, hydrate_item_ids):
                    rk = rk.strip()
                    if not rk.isdigit() or rk in wanted:
                        continue
                    key = _metadata_cache_key(rk, token)
                    if key not in _GUID_CACHE and key not in _HYDRATE_404:
                        wanted[rk] = key
    except Exception:
        return
    keys = list(wanted)
    for start in range(0, len(keys), _PRIME_BATCH_SIZE):
        chunk = keys[start:start + _PRIME_BATCH_SIZE]
        try:
            r = _metadata_request(base, ",".join(chunk), token)
            if r.status_code == 401:
                return
            if not r.ok:
                continue
            found: dict[str, dict[str, str]] = {}
            for row in _response_metadata_rows(r):
                rk = str(row.get("ratingKey") or "")
                if rk in chunk and rk not in found:
                    found[rk] = _row_guid_ids(row)
        except (PlexRateLimited, InterruptedError):
            raise
        except Exception:
            continue
        with _HYDRATE_LOCK:
            for rk, ids in found.items():
                if wanted[rk] not in _GUID_CACHE:
                    _ids_put("items", wanted[rk], ids, ok=True)


_ID_SWEEP_LOCK = RLock()
_ID_SWEEP_STAMPS: dict[tuple[str, str, int], tuple[int, dict[str, int]]] = {}
_ID_SWEEP_RUNS: dict[tuple[str, str, int], Any] = {}
_ID_SWEEP_PAGE = 200
_ID_SWEEP_FIRST_PAGE = 10


def _clear_cached_ids() -> None:
    global _IDS_CLEARED
    with _HYDRATE_LOCK:
        _IDS_CLEARED = True
        _GUID_CACHE.clear()
        _HYDRATE_404.clear()
        _HYDRATE_FAILED.clear()
        _SHOW_PMS_GUID_CACHE.clear()
        _EP_SHOW_IDS_CACHE.clear()
        _ids_changed()


def _forget_cached_ids(changed: set[str]) -> None:
    def stale(key: str) -> bool:
        return key.rsplit(":", 1)[-1] in changed

    with _HYDRATE_LOCK:
        _IDS_FORGOTTEN.update(changed)
        for cache in (_GUID_CACHE, _SHOW_PMS_GUID_CACHE):
            for key in [k for k in list(cache) if stale(k)]:
                cache.pop(key, None)
        for key in [k for k in list(_HYDRATE_404) if stale(k)]:
            _HYDRATE_404.discard(key)
        for key, ids in list(_EP_SHOW_IDS_CACHE.items()):
            if stale(key) or str((ids or {}).get("plex") or "") in changed:
                _EP_SHOW_IDS_CACHE.pop(key, None)
        for entry in [e for e in _HYDRATE_FAILED if stale(e[1])]:
            _HYDRATE_FAILED.discard(entry)
        _ids_changed()


def _server_time(r: Any) -> int:
    try:
        return int(parsedate_to_datetime(str(r.headers.get("Date"))).timestamp())
    except Exception:
        return int(time.time())


def _sweep_page(r: Any) -> tuple[list[tuple[str, int]], int | None, int | None]:
    ctype = (r.headers.get("content-type") or "").lower()
    if "application/json" in ctype:
        data = r.json()
        mc = data.get("MediaContainer") if isinstance(data, Mapping) else None
    else:
        mc = (_xml_to_container(r.text or "") or {}).get("MediaContainer")
    if not isinstance(mc, Mapping):
        raise RuntimeError("plex_id_sweep_bad_page")
    md = mc.get("Metadata")
    if md is None:
        md = []
    if not isinstance(md, list):
        raise RuntimeError("plex_id_sweep_bad_page")
    rows: list[tuple[str, int]] = []
    for row in md:
        rk = str(row.get("ratingKey") or "").strip() if isinstance(row, Mapping) else ""
        updated = (_safe_int(row.get("updatedAt")) or _safe_int(row.get("addedAt"))) if rk else None
        if not updated:
            raise RuntimeError("plex_id_sweep_bad_row")
        rows.append((rk, updated))
    return rows, _safe_int(mc.get("totalSize")), _safe_int(mc.get("size"))


def _updated_since(session: Any, base: str, headers: Mapping[str, str], section_id: str, plex_type: int,
                   stamp: tuple[int, Mapping[str, int]] | None) -> tuple[tuple[int, dict[str, int]], set[str]]:
    changed: set[str] = set()
    ahead: dict[str, int] = {}
    now: int | None = None
    start = 0
    size = min(_ID_SWEEP_FIRST_PAGE, _ID_SWEEP_PAGE)
    while True:
        r = session.get(f"{base}/library/sections/{section_id}/all", headers=headers, timeout=20, params={
            "type": plex_type, "sort": "updatedAt:desc",
            "X-Plex-Container-Start": start, "X-Plex-Container-Size": size,
        })
        if not getattr(r, "ok", False):
            raise RuntimeError(f"plex_id_sweep_http_{getattr(r, 'status_code', 0)}")
        if now is None:
            now = _server_time(r)
        rows, total, declared = _sweep_page(r)
        if declared is not None and declared != len(rows):
            raise RuntimeError("plex_id_sweep_bad_page")
        if total is not None and len(rows) < min(size, max(0, total - start)):
            raise RuntimeError("plex_id_sweep_short_page")
        for rk, updated in rows:
            if updated < (stamp[0] if stamp is not None else now):
                return (now, ahead), changed
            if updated >= now:
                ahead[rk] = updated
            if stamp is not None and stamp[1].get(rk) != updated:
                changed.add(rk)
        if len(rows) < size:
            return (now, ahead), changed
        start += len(rows)
        size = min(size * 2, _ID_SWEEP_PAGE)


def forget_changed_ids(base: str | None, token: str | None, session: Any,
                       sections: Iterable[tuple[str, Iterable[int]]]) -> None:
    base = str(base or "").strip().rstrip("/")
    if not (base and token and session):
        return
    if _is_capture_mode():
        return
    run = log_run_id.get()
    if not _ids_load():
        _dbg("id_sweep_skipped", reason="id_file_unreadable")
        return
    headers = dict(plex_headers(token))
    headers["Accept"] = "application/json"
    changed = 0
    for section_id, types in sections:
        for plex_type in types:
            key = (base, str(section_id), int(plex_type))
            with _ID_SWEEP_LOCK:
                if run and _ID_SWEEP_RUNS.get(key) == run:
                    continue
                stamp = _ID_SWEEP_STAMPS.get(key)
            try:
                newest, rks = _updated_since(session, base, headers, str(section_id), int(plex_type), stamp)
            except Exception as exc:
                _dbg("id_sweep_failed", section_id=section_id, plex_type=plex_type, error_type=type(exc).__name__)
                continue
            with _HYDRATE_LOCK:
                if not _ids_load():
                    continue
                with _ID_SWEEP_LOCK:
                    if stamp is None and _ID_SWEEP_STAMPS.get(key) is not None:
                        continue
                if stamp is None:
                    _clear_cached_ids()
                elif rks:
                    _forget_cached_ids(rks)
                changed += len(rks)
                with _ID_SWEEP_LOCK:
                    current = _ID_SWEEP_STAMPS.get(key)
                    if current is None or newest[0] >= current[0]:
                        _ID_SWEEP_STAMPS[key] = newest
                    _ID_SWEEP_RUNS[key] = run
                _ids_changed()
    if changed:
        _dbg("id_sweep_forgot", count=changed)


def hydrate_external_ids(token: str | None, rating_key: str | None) -> dict[str, str]:
    if not token or not rating_key:
        return {}
    rk = str(rating_key).strip()
    if not rk:
        return {}
    key = _metadata_cache_key(rk, token)
    _ids_load(key)
    with _HYDRATE_LOCK:
        if key in _GUID_CACHE:
            return _GUID_CACHE[key]
        if key in _HYDRATE_404:
            return {}

    cloud_token = str(plex_context().get("account_token") or "").strip() or token
    base = str(plex_context().get("baseurl") or "").strip().rstrip("/")

    meta_status: int | None = None
    pms_missing = not base
    last_err: str | None = None

    def _parse_response(r: requests.Response) -> dict[str, str] | None:
        ctype = (r.headers.get("content-type") or "").lower()
        ids: dict[str, str] = {}
        if "application/json" in ctype:
            data = r.json()
            mc = data.get("MediaContainer") or data
            md = mc.get("Metadata") or []
            if not (md and isinstance(md, list)):
                return None
            for gg in md[0].get("Guid") or []:
                gid = gg.get("id")
                if gid:
                    ids.update(ids_from_guid(str(gid)))
        else:
            cont = _xml_to_container(r.text or "")
            mc = cont.get("MediaContainer") or {}
            md = mc.get("Metadata") or []
            if not (md and isinstance(md, list)):
                return None
            for gg in md[0].get("Guid") or []:
                gid = gg.get("id")
                if gid:
                    ids.update(ids_from_guid(str(gid)))
        return {k: v for k, v in ids.items() if v}

    bases: list[tuple[str, str]] = []
    if base:
        bases.append((base, "pms"))
    bases.append((METADATA, "meta"))

    for target, kind in bases:
        try:
            if kind == "meta":
                stored = cloud_ids_get(rk)
                if stored is not None and (stored or pms_missing):
                    with _HYDRATE_LOCK:
                        if not stored:
                            _HYDRATE_404.add(key)
                        _ids_put("items", key, stored, ok=True)
                    return stored
                if stored is not None:
                    continue
            r = _metadata_request(target, rk, cloud_token if kind == "meta" else token)
            if kind == "meta":
                meta_status = r.status_code
                if r.status_code == 404:
                    cloud_ids_put(rk, {})
            elif r.status_code == 404:
                pms_missing = True
            if r.status_code == 401:
                raise RuntimeError("Unauthorized (bad Plex token)")
            if not r.ok:
                continue
            ids = _parse_response(r)
            if ids is None:
                continue
            if kind == "meta":
                cloud_ids_put(rk, ids)
            _ids_put("items", key, ids, ok=True)
            return ids
        except (PlexRateLimited, InterruptedError):
            raise
        except Exception as e:
            last_err = str(e)
            continue

    if meta_status == 404 and pms_missing:
        with _HYDRATE_LOCK:
            if not _is_capture_mode():
                _HYDRATE_404.add(key)
            _ids_put("items", key, {}, ok=True)
        return {}

    with _HYDRATE_LOCK:
        _GUID_CACHE[key] = {}
        _ids_failed("items", key)
    if last_err:
        _warn("hydrate_failed", rk=rk, error=last_err, meta_status=meta_status)
    return {}

def normalize(obj: Any) -> dict[str, Any]:
    t = type_of(obj)
    ids = ids_from_obj(obj)
    base: dict[str, Any] = {
        "type": t,
        "title": getattr(obj, "title", None),
        "year": getattr(obj, "year", None),
        "ids": ids,
        "guid": getattr(obj, "guid", None),
        "media_paths": media_paths(obj),
    }
    lid = _safe_int(
        getattr(obj, "librarySectionID", None)
        or getattr(obj, "sectionID", None)
        or getattr(obj, "librarySectionId", None)
        or getattr(obj, "sectionId", None)
    )
    if lid is not None:
        base["library_id"] = lid
    if t in ("season", "episode"):
        sid = show_ids_hint(obj)
        if sid:
            base["show_ids"] = sid

        def has_ext(m: Any) -> bool:
            return bool(isinstance(m, dict) and any(m.get(k) for k in ("tmdb", "imdb", "tvdb")))

        if not has_ext(base.get("show_ids")):
            extra = _hydrate_show_ids_from_pms(obj)
            if extra:
                base.setdefault("show_ids", {}).update(extra)
        if not has_ext(base.get("show_ids")):
            srv = getattr(obj, "_server", None)
            token = getattr(srv, "_token", None) or getattr(srv, "token", None) or plex_context()["token"]
            gp_rk = getattr(obj, "grandparentRatingKey", None)
            if token and gp_rk:
                extra2 = hydrate_external_ids(token, str(gp_rk))
                if extra2:
                    base.setdefault("show_ids", {}).update(extra2)
    if t == "season":
        base["season"] = _safe_int(getattr(obj, "index", None))
    if t == "episode":
        base["season"] = _safe_int(
            getattr(obj, "seasonNumber", None) if hasattr(obj, "seasonNumber") else getattr(obj, "parentIndex", None)
        )
        base["episode"] = _safe_int(getattr(obj, "index", None))
        base["series_title"] = getattr(obj, "grandparentTitle", None)
    keep_show_ids = base.get("show_ids") if t in ("season", "episode") else None
    res = id_minimal(base)
    if keep_show_ids:
        res["show_ids"] = keep_show_ids
    if "library_id" in base:
        res["library_id"] = base["library_id"]
    return res


def ids_from_discover_row(row: Mapping[str, Any]) -> dict[str, str]:
    ids: dict[str, str] = {}
    g = row.get("guid")
    if g:
        ids.update(ids_from_guid(str(g)))
    for gg in row.get("Guid") or []:
        try:
            gid = gg.get("id") or gg.get("Id") or gg.get("ID")
            if gid:
                ids.update(ids_from_guid(str(gid)))
        except Exception:
            continue
    rk = row.get("ratingKey")
    if rk:
        ids["plex"] = str(rk)
    return {k: v for k, v in ids.items() if v and str(v).strip().lower() not in ("none", "null")}


def normalize_discover_row(
    row: Mapping[str, Any],
    *,
    token: str | None = None,
    hydrate_item_ids: bool = True,
) -> dict[str, Any]:
    if token is None:
        token = plex_context()["token"]
    t = (row.get("type") or "movie").lower()
    ids = ids_from_discover_row(row)
    if hydrate_item_ids and not any(k in ids for k in ("tmdb", "imdb", "tvdb")) and token:
        rk = row.get("ratingKey")
        ids.update(hydrate_external_ids(token, str(rk) if rk else None))
        ids = {k: v for k, v in ids.items() if v}
    base: dict[str, Any] = {
        "type": t,
        "title": row.get("title"),
        "year": row.get("year"),
        "guid": row.get("guid"),
        "media_paths": media_paths(row),
        "ids": ids,
    }
    lid = (
        row.get("library_id")
        or row.get("librarySectionID")
        or row.get("sectionID")
        or row.get("librarySectionId")
        or row.get("sectionId")
    )
    if lid is not None:
        lid_i = _safe_int(lid)
        if lid_i is not None:
            base["library_id"] = lid_i
    if t in ("season", "episode"):
        gp = row.get("grandparentGuid")
        gp_rk = row.get("grandparentRatingKey")
        if gp:
            base["show_ids"] = {k: v for k, v in ids_from_guid(str(gp)).items() if v}
        if gp_rk:
            base.setdefault("show_ids", {})
            base["show_ids"]["plex"] = str(gp_rk)
        if token and not any(base.get("show_ids", {}).get(k) for k in ("tmdb", "imdb", "tvdb")):
            extra2 = hydrate_external_ids(token, str(gp_rk) if gp_rk else None)
            if extra2:
                base.setdefault("show_ids", {})
                base["show_ids"].update(extra2)
    if t == "season":
        base["season"] = _safe_int(row.get("index"))
    if t == "episode":
        base["season"] = _safe_int(row.get("parentIndex"))
        base["episode"] = _safe_int(row.get("index"))
        base["series_title"] = row.get("grandparentTitle")
    keep_show_ids = base.get("show_ids") if t in ("season", "episode") else None
    res = id_minimal(base)
    if keep_show_ids:
        res["show_ids"] = keep_show_ids
    if "library_id" in base:
        res["library_id"] = base["library_id"]
    return res


def sort_guid_candidates(guids: list[str], *, priority: list[str] | None = None) -> list[str]:
    if not guids:
        return []

    if priority:
        pri = [str(p).strip().lower() for p in priority if str(p).strip()]
        if not pri:
            pri = []

        def score(g: str) -> tuple[int, int]:
            s = g.lower()
            for i, p in enumerate(pri):
                if p == "tmdb" and (s.startswith("tmdb://") or s.startswith("themoviedb://") or s.startswith("com.plexapp.agents.themoviedb://")):
                    return (i, len(s))
                if p == "imdb" and (s.startswith("imdb://") or s.startswith("com.plexapp.agents.imdb://")):
                    return (i, len(s))
                if p == "tvdb" and (s.startswith("tvdb://") or s.startswith("com.plexapp.agents.thetvdb://")):
                    return (i, len(s))
                if p == "agent:themoviedb:en" and s.startswith("com.plexapp.agents.themoviedb://") and "?lang=en" in s:
                    return (i, len(s))
                if p == "agent:themoviedb" and s.startswith("com.plexapp.agents.themoviedb://"):
                    return (i, len(s))
                if p == "agent:imdb" and s.startswith("com.plexapp.agents.imdb://"):
                    return (i, len(s))
                if p == "agent:tvdb" and s.startswith("com.plexapp.agents.thetvdb://"):
                    return (i, len(s))
            return (99, len(s))

        return sorted(list(guids), key=score)

    pri: list[str] = []
    rest = list(guids)

    def pick(prefix: str, contains: Any | None = None) -> list[str]:
        out = [g for g in rest if (g.startswith(prefix) if contains is None else contains(g))]
        for g in out:
            rest.remove(g)
        return out

    # Prefer TMDB first (including common Plex agent GUID variants), then IMDb, then TVDB.
    pri += pick("tmdb://")
    pri += pick("themoviedb://")
    pri += pick("", contains=lambda g: g.startswith("com.plexapp.agents.themoviedb://") and "?lang=en" in g)
    pri += pick("", contains=lambda g: g.startswith("com.plexapp.agents.themoviedb://") and "?lang=en-US" in g)
    pri += pick("com.plexapp.agents.themoviedb://")
    pri += pick("imdb://")
    pri += pick("com.plexapp.agents.imdb://")
    pri += pick("tvdb://")
    pri += pick("", contains=lambda g: g.startswith("com.plexapp.agents.thetvdb://") and "?lang=en" in g)
    pri += pick("", contains=lambda g: g.startswith("com.plexapp.agents.thetvdb://") and "?lang=en-US" in g)
    pri += pick("com.plexapp.agents.thetvdb://")
    return pri + rest

def candidate_guids_from_ids(it: Mapping[str, Any], *, include_raw_ids: bool = False) -> list[str]:
    ids = it.get("ids") or {}
    ids = ids if isinstance(ids, dict) else {}
    out: list[str] = []

    def add(v: str | None) -> None:
        if v and v not in out:
            out.append(v)

    imdb = ids.get("imdb")
    tmdb = ids.get("tmdb")
    tvdb = ids.get("tvdb")
    if tmdb:
        add(f"tmdb://{tmdb}")
        add(f"themoviedb://{tmdb}")
        add(f"com.plexapp.agents.themoviedb://{tmdb}?lang=en")
        add(f"com.plexapp.agents.themoviedb://{tmdb}?lang=en-US")
        add(f"com.plexapp.agents.themoviedb://{tmdb}")
        if include_raw_ids:
            add(str(tmdb))
    if imdb:
        add(f"imdb://{imdb}")
        add(f"com.plexapp.agents.imdb://{imdb}")
        if include_raw_ids:
            add(str(imdb))
    if tvdb:
        add(f"tvdb://{tvdb}")
        add(f"com.plexapp.agents.thetvdb://{tvdb}")
        add(f"com.plexapp.agents.thetvdb://{tvdb}?lang=en")
        add(f"com.plexapp.agents.thetvdb://{tvdb}?lang=en-US")
        if include_raw_ids:
            add(str(tvdb))

    g = it.get("guid")
    if g:
        add(str(g))
    return out


def has_external_ids(ids: Mapping[str, Any]) -> bool:
    try:
        return any(str(ids.get(k) or "").strip() for k in ("tmdb", "imdb", "tvdb"))
    except Exception:
        return False


def extract_show_ids(item: Mapping[str, Any]) -> dict[str, Any]:
    value = item.get("show_ids")
    if isinstance(value, Mapping):
        return dict(value)
    show = item.get("show") or item.get("series") or item.get("grandparent")
    if isinstance(show, Mapping):
        ids = show.get("ids")
        if isinstance(ids, Mapping):
            return dict(ids)
    return {}


def object_type(obj: Any) -> str:
    return (getattr(obj, "type", "") or "").lower()


def section_allowed(obj: Any, allow: set[str]) -> bool:
    if not allow:
        return True
    sid = str(getattr(obj, "librarySectionID", "") or getattr(obj, "sectionID", "") or "").strip()
    return sid in allow


def native_item_matches(obj: Any, item: Mapping[str, Any]) -> bool:
    kind = str(item.get("type") or "movie").lower()
    kind = "episode" if kind == "anime" else kind
    if object_type(obj) != kind:
        return False
    namespaces = ("tmdb", "imdb", "tvdb", "mal", "anilist")

    def matches(wanted: Mapping[str, Any], actual: Mapping[str, Any]) -> bool:
        for key in namespaces:
            want, have = str(wanted.get(key) or "").strip().lower(), str(actual.get(key) or "").strip().lower()
            if want and have and (want == have or (want.isdigit() and have.isdigit() and int(want) == int(have))):
                return True
        return False

    try:
        if kind in ("episode", "season"):
            season = item.get("season") if item.get("season") is not None else item.get("season_number")
            episode = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
            if season is not None and int(getattr(obj, "parentIndex" if kind == "episode" else "index", -1)) != int(season):
                return False
            if kind == "episode" and episode is not None and int(getattr(obj, "index", -1)) != int(episode):
                return False
        ids = ids_from(item)
        if any(ids.get(key) for key in namespaces) and not matches(ids, ids_from_obj(obj)):
            return False
        if kind in ("episode", "season"):
            show_ids = extract_show_ids(item)
            if any(show_ids.get(key) for key in namespaces) and not matches(show_ids, ids_from_obj(obj.show())):
                return False
        return True
    except Exception:
        return False


def item_guid_candidates(ids: Mapping[str, Any], show_ids: Mapping[str, Any], item: Mapping[str, Any]) -> list[str]:
    out: list[str] = []
    for g in candidate_guids_from_ids({"ids": ids, "guid": item.get("guid")}) or []:
        if g and g not in out:
            out.append(g)
    for g in candidate_guids_from_ids({"ids": show_ids, "guid": item.get("show_guid") or item.get("grandparentGuid")}) or []:
        if g and g not in out:
            out.append(g)
    for key in ("plex_guid", "grandparentGuid", "show_guid"):
        g = item.get(key)
        if g and str(g) not in out:
            out.append(str(g))
    return sort_guid_candidates(out)


def resolve_obj_by_guids(srv: Any, guids: list[str], allow: set[str], accept: set[str]) -> Any | None:
    if not guids:
        return None
    rk = server_find_rating_key_by_guid(srv, guids)
    if not rk:
        return None
    try:
        obj = srv.fetchItem(int(rk))
    except Exception:
        obj = None
    if not obj:
        return None
    if accept and object_type(obj) not in accept:
        return None
    if not section_allowed(obj, allow):
        return None
    return obj


def season_rating_key_from_show(show_obj: Any, season: Any) -> str | None:
    try:
        try:
            target = int(season) if season is not None else None
        except Exception:
            target = season
        if target is None:
            return None
        try:
            seasons = show_obj.seasons() or []
        except Exception:
            seasons = []
        for sn in seasons:
            try:
                idx = getattr(sn, "index", None)
                if idx is not None and int(idx) == int(target):
                    rk = getattr(sn, "ratingKey", None)
                    return str(rk) if rk else None
            except Exception:
                continue
    except Exception:
        pass
    return None


_SHOW_EPISODE_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_SHOW_EPISODE_CACHE_MAX = 256


def _show_episode_cache_entry(show_obj: Any) -> dict[str, Any]:
    rk = getattr(show_obj, "ratingKey", None)
    owner = _LOOKUP_SCOPE.get()
    run = log_run_id.get()
    key = None
    if rk and (owner or run):
        srv = getattr(show_obj, "_server", None) or getattr(show_obj, "server", None)
        sid = getattr(srv, "machineIdentifier", None) or _as_base_url(srv) or ""
        key = (owner, run, _pair_scope(),
               _metadata_cache_key(f"{sid}:{rk}", getattr(srv, "_token", None), _as_base_url(srv)))
    if key:
        entry = _SHOW_EPISODE_CACHE.get(key)
        if entry is not None:
            return entry
    entry = {"api": None, "children": None, "leaves": None}
    if key:
        while len(_SHOW_EPISODE_CACHE) >= _SHOW_EPISODE_CACHE_MAX:
            try:
                _SHOW_EPISODE_CACHE.pop(next(iter(_SHOW_EPISODE_CACHE)))
            except StopIteration:
                break
        _SHOW_EPISODE_CACHE[key] = entry
    return entry


def episode_rating_key_from_show(show_obj: Any, season: Any, episode: Any) -> str | None:
    entry = _show_episode_cache_entry(show_obj)

    api_rows: list[tuple[Any, Any, Any, str]] | None = entry["api"]
    if api_rows is None:
        rows: list[tuple[Any, Any, Any, str]] = []
        try:
            for ep in (show_obj.episodes() or []):
                try:
                    rk = getattr(ep, "ratingKey", None)
                    if rk:
                        rows.append((
                            getattr(ep, "parentIndex", None),
                            getattr(ep, "seasonNumber", None),
                            getattr(ep, "index", None),
                            str(rk),
                        ))
                except Exception:
                    continue
        except Exception:
            rows = []
        else:
            entry["api"] = rows
        api_rows = rows

    for parent_index, season_number, index, rk in api_rows:
        season_ok = season is None or parent_index == season or season_number == season
        episode_ok = episode is None or index == episode
        if season_ok and episode_ok:
            return rk

    srv = getattr(show_obj, "_server", None) or getattr(show_obj, "server", None)
    obj_id = getattr(show_obj, "ratingKey", None)
    if not (srv and obj_id and hasattr(srv, "_session")):
        return None

    def _rows(path: str) -> list[tuple[str, str, str]] | None:
        out: list[tuple[str, str, str]] = []
        start = 0
        guard = PageGuard(RuntimeError, "plex_episode_lookup_repeated_page")
        try:
            while True:
                raise_if_cancelled()
                resp = srv._session.get(
                    srv.url(path),
                    params={"X-Plex-Container-Start": start, "X-Plex-Container-Size": 5000},
                    timeout=12,
                )
                if not resp.ok:
                    return None
                root = ET.fromstring(resp.text or "")
                entries = list(root)
                guard.check([dict(entry.attrib) for entry in entries])
                for ep in root.findall(".//Video"):
                    rk = ep.attrib.get("ratingKey")
                    if rk:
                        out.append((ep.attrib.get("parentIndex", "0") or "0", ep.attrib.get("index", "0") or "0", str(rk)))
                total = _safe_int(root.attrib.get("totalSize"))
                start += len(entries)
                if not entries and total is not None and start < total:
                    return None
                if not entries or (total is not None and start >= total) or (total is None and len(entries) < 5000):
                    return out
        except SyncCancelled:
            raise
        except Exception:
            return None

    for source, path in (("children", f"/library/metadata/{obj_id}/children"), ("leaves", f"/library/metadata/{obj_id}/allLeaves")):
        cached = entry[source]
        if cached is None:
            cached = _rows(path)
            if cached is not None:
                entry[source] = cached
        for parent_index, index, rk in (cached or ()):
            try:
                season_ok = season is None or int(parent_index) == int(season)
                episode_ok = episode is None or int(index) == int(episode)
            except Exception:
                continue
            if season_ok and episode_ok:
                return rk
    return None

def _iso8601_any(v: Any) -> str | None:
    try:
        if v is None:
            return None
        s = str(v).strip()
        if not s:
            return None
        if s.isdigit():
            ts = int(s)
            if len(s) >= 13:
                ts //= 1000
            return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(ts))
        if "T" in s:
            return s if s.endswith("Z") else s + "Z"
        return None
    except Exception:
        return None


def _watched_at_from_row(row: Any) -> str | None:
    v = _row_get(
        row,
        "viewedAt",
        "viewed_at",
        "lastViewedAt",
        "last_viewed_at",
        "watchedAt",
        "watched_at",
        "originallyWatchedAt",
        "originally_watched_at",
    )
    return _iso8601_any(v)


def _year_from_any(v: Any) -> int | None:
    try:
        if isinstance(v, int):
            return v
        s = str(v or "").strip()
        if not s:
            return None
        if s.isdigit() and len(s) in (4, 8):
            return int(s[:4])
        return int(s[:4]) if len(s) >= 4 and s[:4].isdigit() else None
    except Exception:
        return None


def _row_get(row: Any, *names: str) -> Any:
    for n in names:
        if isinstance(row, Mapping) and n in row:
            return row.get(n)
        if hasattr(row, n):
            return getattr(row, n)
    return None


def ids_from_history_row(row: Any) -> dict[str, str]:
    ids: dict[str, str] = {}
    rk = _row_get(row, "ratingKey", "key")
    if rk is not None:
        ids["plex"] = str(rk)
    for n in ("guid", "grandparentGuid", "parentGuid"):
        g = _row_get(row, n)
        if g:
            ids.update(ids_from_guid(str(g)))
    try:
        gg = _row_get(row, "Guid") or []
        if isinstance(gg, list):
            for it in gg:
                gid = (it.get("id") if isinstance(it, Mapping) else None) or getattr(it, "id", None)
                if gid:
                    ids.update(ids_from_guid(str(gid)))
    except Exception:
        pass
    return {k: v for k, v in ids.items() if v and str(v).strip().lower() not in ("none", "null")}


_has_ext_ids = has_external_ids


def _build_minimal_from_row(row: Any, ids: Mapping[str, Any]) -> dict[str, Any]:
    kind = str((_row_get(row, "type") or "movie")).lower()
    is_ep = kind == "episode"
    title = _row_get(row, "grandparentTitle") if is_ep else _row_get(row, "title") or _row_get(row, "originalTitle")
    year = (
        _row_get(row, "year")
        or _row_get(row, "originallyAvailableAt")
        or _row_get(row, "originally_available_at")
        or _row_get(row, "grandparentYear")
    )
    base: dict[str, Any] = {
        "type": "episode" if is_ep else "movie",
        "title": title,
        "year": _year_from_any(year),
        "guid": _row_get(row, "guid") or _row_get(row, "grandparentGuid") or _row_get(row, "parentGuid"),
        "ids": dict(ids or {}),
    }
    wa = _watched_at_from_row(row)
    if wa:
        base["watched_at"] = wa
    if is_ep:
        base["series_title"] = (
            _row_get(row, "grandparentTitle") or _row_get(row, "title") or _row_get(row, "parentTitle")
        )
        season = _row_get(row, "parentIndex")
        base["season"] = _safe_int(season if season is not None else _row_get(row, "seasonNumber"))
        base["episode"] = _safe_int(_row_get(row, "index"))
        gp = _row_get(row, "grandparentGuid")
        gp_rk = _row_get(row, "grandparentRatingKey")
        sids: dict[str, Any] = {}
        if gp:
            sids.update({k: v for k, v in ids_from_guid(str(gp)).items() if v})
        if gp_rk:
            sids["plex"] = str(gp_rk)
        if not sids and base.get("season") is not None and base.get("episode") is not None:
            ext = {k: v for k, v in (base.get("ids") or {}).items() if k in ("tmdb", "imdb", "tvdb") and v}
            if ext:
                sids.update(ext)
        if sids:
            base["show_ids"] = sids
    res = id_minimal(base)
    if "show_ids" in base:
        res["show_ids"] = base["show_ids"]
    if "watched_at" in base:
        res["watched_at"] = base["watched_at"]
    if is_ep:
        if base.get("season") is not None:
            res["season"] = base["season"]
        if base.get("episode") is not None:
            res["episode"] = base["episode"]
        if base.get("series_title"):
            res["series_title"] = base["series_title"]
    return res


def _discover_search_title(
    token: str | None,
    title: str,
    kind: str,
    year: int | None,
    limit: int = 15,
    season: int | None = None,
    episode: int | None = None,
    check_cancel: Callable[[], None] | None = None,
) -> Mapping[str, Any] | None:
    try:
        if not title or not token:
            return None
        num_to_word = {
            "1": "one",
            "2": "two",
            "3": "three",
            "4": "four",
            "5": "five",
            "6": "six",
            "7": "seven",
            "8": "eight",
            "9": "nine",
        }
        word_to_num = {v: k for k, v in num_to_word.items()}

        def _strip_accents(s: str) -> str:
            return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))

        def _remove_parens(s: str) -> str:
            return re.sub(r"\([^)]*\)", " ", s)

        def _fold(s: str) -> str:
            s = _remove_parens(s)
            s = _strip_accents(s)
            s = re.sub(r"[^\w\s&]", " ", s)
            s = re.sub(r"\s+", " ", s).strip()
            return s

        def _to_words_1_9(s: str) -> str:
            return re.sub(
                r"\b([1-9])\b",
                lambda m: num_to_word.get(m.group(1), m.group(1)),
                s,
                flags=re.IGNORECASE,
            )

        def _to_digits_1_9(s: str) -> str:
            return re.sub(
                r"\b(one|two|three|four|five|six|seven|eight|nine)\b",
                lambda m: word_to_num.get(m.group(0).lower(), m.group(0)),
                s,
                flags=re.IGNORECASE,
            )

        def _and_amp_variants(s: str) -> list[str]:
            vs = [s]
            s1 = re.sub(r"\s*&\s*", " and ", s)
            if s1 != s:
                vs.append(re.sub(r"\s+", " ", s1).strip())
            s2 = re.sub(r"\band\b", "&", s, flags=re.IGNORECASE)
            if s2 != s:
                vs.append(re.sub(r"\s+", " ", s2).strip())
            return vs

        def _digit_word_variants(s: str) -> list[str]:
            vs = [s]
            sw = _to_words_1_9(s)
            if sw != s:
                vs.append(sw)
            sd = _to_digits_1_9(s)
            if sd != s:
                vs.append(sd)
            return list(dict.fromkeys(vs))

        def _variants(s: str) -> list[str]:
            base = (s or "").strip()
            pool = [base]
            no_parens = _remove_parens(base)
            if no_parens and no_parens != base:
                pool.append(re.sub(r"\s+", " ", no_parens).strip())
            pool = sum([_and_amp_variants(x) for x in pool], [])
            pool = sum([_digit_word_variants(x) for x in pool], [])
            folded = [_fold(x) for x in pool]
            pool += folded
            cut: list[str] = []
            for x in pool:
                p = re.split(r"[:\-–(]", x, 1)[0].strip()
                if p and p not in pool:
                    cut.append(p)
            pool += cut
            if year:
                for x in list(pool):
                    if len(x) < 64:
                        pool.append(f"{x} {year}")
            out: list[str] = []
            seen: set[str] = set()
            for x in pool:
                y = re.sub(r"\s+", " ", x).strip()
                if y and y not in seen:
                    seen.add(y)
                    out.append(y)
            return out

        def _collect_rows(j: Mapping[str, Any]) -> list[Mapping[str, Any]]:
            rows: list[Mapping[str, Any]] = []
            mc = j.get("MediaContainer") or {}
            for bucket in mc.get("SearchResults") or []:
                for item in bucket.get("SearchResult") or []:
                    md = item.get("Metadata")
                    if isinstance(md, Mapping):
                        rows.append(md)
                    elif isinstance(md, list):
                        rows.extend([x for x in md if isinstance(x, Mapping)])
            for hub in mc.get("Hub") or []:
                for md in hub.get("Metadata") or []:
                    if isinstance(md, Mapping):
                        rows.append(md)
            mds = mc.get("Metadata")
            if isinstance(mds, list):
                rows.extend([x for x in mds if isinstance(x, Mapping)])
            elif isinstance(mds, Mapping):
                rows.append(mds)
            return rows

        def _hdrs() -> dict[str, str]:
            lang = os.environ.get("CW_PLEX_LANG") or "en-US,en;q=0.9"
            h = dict(plex_headers(token))
            h["Accept"] = "application/json"
            h["Accept-Language"] = lang
            h.setdefault("X-Plex-Product", "Plex Web")
            h.setdefault("X-Plex-Platform", "Web")
            return h

        def _search_v2_all(q: str, types: list[str]) -> list[Mapping[str, Any]]:
            rows: list[Mapping[str, Any]] = []
            base_params = {
                "query": q,
                "limit": max(50, int(limit)),
                "searchProviders": "discover",
                "includeMetadata": 1,
                "includeExternalMedia": 1,
            }
            combos = [t for t in types if t] + [""]
            for st in combos:
                if check_cancel:
                    check_cancel()
                params = dict(base_params)
                if st:
                    params["searchTypes"] = st
                try:
                    r = cloud_get(
                        f"{DISCOVER}/library/search",
                        headers=_hdrs(),
                        params=params,
                        timeout=7,
                    )
                    if r.ok and "json" in (r.headers.get("content-type", "").lower()):
                        rows2 = _collect_rows(r.json())
                        if rows2:
                            rows.extend(rows2)
                except (PlexRateLimited, InterruptedError):
                    raise
                except Exception:
                    continue
            return rows

        def _search_v1(q: str) -> list[Mapping[str, Any]]:
            try:
                params = {"query": q, "limit": max(50, int(limit)), "includeMeta": 1}
                r = cloud_get(
                    f"{DISCOVER}/hubs/search",
                    headers=_hdrs(),
                    params=params,
                    timeout=7,
                )
                if r.ok and "json" in (r.headers.get("content-type", "").lower()):
                    return _collect_rows(r.json())
            except (PlexRateLimited, InterruptedError):
                raise
            except Exception:
                pass
            return []

        def _search_metadata_provider(q: str) -> list[Mapping[str, Any]]:
            try:
                params = {"title": q, "type": 1 if kind == "movie" else 2, "includeGuids": 1}
                if kind == "movie" and year is not None:
                    params["year"] = year
                r = cloud_get(
                    f"{METADATA}/library/metadata/matches",
                    headers=_hdrs(),
                    params=params,
                    timeout=7,
                )
                if r.ok and "json" in (r.headers.get("content-type", "").lower()):
                    return _collect_rows(r.json())
            except (PlexRateLimited, InterruptedError):
                raise
            except Exception:
                pass
            return []

        def _search_all(q: str) -> list[Mapping[str, Any]]:
            if kind == "movie":
                types = ["movies", "movie"]
                rows = _search_v2_all(q, types)
                if rows:
                    return rows
                rows = _search_v1(q)
                if rows:
                    return rows
                return _search_metadata_provider(q)
            types = ["episodes", "episode", "shows", "show", "series", "tv"]
            rows = _search_v2_all(q, types)
            if rows:
                return rows
            rows = _search_v1(q)
            if rows:
                return rows
            return _search_metadata_provider(q)

        def _titles_key(a: str) -> str:
            s = _remove_parens(a)
            s = _fold(s)
            s = re.sub(r"\s*&\s*", " and ", s, flags=re.IGNORECASE)
            s = _to_words_1_9(s)
            s = re.sub(r"\W+", " ", s).strip().lower()
            return re.sub(r"\s+", " ", s)

        def _titles_equal(a: str, b: str) -> bool:
            return _titles_key(a) == _titles_key(b)

        def _score(md: Mapping[str, Any]) -> int:
            s = 0
            t = (md.get("type") or "").lower()
            if kind == "episode":
                if t == "episode":
                    s += 8
                elif t in ("show", "series"):
                    s += 6
            else:
                if t == "movie":
                    s += 8
            mt = (md.get("grandparentTitle") if t == "episode" else (md.get("title") or "")) or ""
            if _titles_equal(mt, title):
                s += 8
            y = _year_from_any(md.get("year"))
            if kind == "movie":
                if year and y and abs(y - year) <= 1:
                    s += 2
            elif kind == "episode" and t == "episode":
                if year and y and abs(y - year) <= 1:
                    s += 2
            if kind == "episode" and t == "episode":
                si = md.get("parentIndex")
                ei = md.get("index")
                if season is not None and si == season:
                    s += 2
                if episode is not None and ei == episode:
                    s += 2
            return s

        best: Mapping[str, Any] | None = None
        best_sc = -1
        best_t: str | None = None
        tried: set[str] = set()
        for q in _variants(title):
            if check_cancel:
                check_cancel()
            if q in tried:
                continue
            tried.add(q)
            rows = _search_all(q)
            for md in rows:
                sc = _score(md)
                if sc > best_sc:
                    best = md
                    best_sc = sc
                    best_t = (md.get("type") or "").lower()
            if best_sc >= (12 if kind == "movie" else 12):
                break
        if not best:
            return None
        mt = (best.get("grandparentTitle") if best_t == "episode" else (best.get("title") or "")) or ""
        if not _titles_equal(mt, title):
            return None
        if year is not None:
            yb = _year_from_any(best.get("year"))
            if kind == "movie":
                if yb is not None and abs(yb - year) > 1:
                    return None
            elif kind == "episode" and best_t == "episode":
                if yb is not None and abs(yb - year) > 1:
                    return None
        return best
    except (InterruptedError, PlexRateLimited):
        raise
    except Exception:
        return None


def _without_show_ids(item: dict[str, Any]) -> dict[str, Any]:
    if str(item.get("type") or "").lower() != "episode" or not isinstance(item.get("ids"), Mapping):
        return item
    found = item.get("show_ids")
    show_ids = found if isinstance(found, Mapping) else {}
    item["ids"] = {
        k: v for k, v in item["ids"].items()
        if not (k in ("tmdb", "imdb", "tvdb") and v and str(show_ids.get(k) or "") == str(v))
        and not (k == "guid" and str(v).lower().startswith("plex://show/"))
    }
    return item


def minimal_from_history_row(
    row: Any,
    *,
    token: str | None = None,
    allow_discover: bool = False,
    memo: dict[str, Any] | None = None,
    check_cancel: Callable[[], None] | None = None,
) -> dict[str, Any] | None:
    global _FBGUID_MEMO_DIRTY
    key = _metadata_cache_key(_fb_key_from_row(row), token)
    persistent = memo is None
    memo = _fb_cache_load() if persistent else memo
    hit = memo.get(key, None)
    if hit == _FBGUID_NOHIT and (not allow_discover or not persistent):
        return None
    if isinstance(hit, dict) and hit:
        return _without_show_ids(dict(hit))
    ids = ids_from_history_row(row)
    kind = str((_row_get(row, "type") or "movie")).lower()
    m = _build_minimal_from_row(row, ids)
    if not _has_ext_ids(m.get("ids", {})):
        rk = m.get("ids", {}).get("plex")
        tok = token or plex_context()["token"]
        if rk and tok:
            _emit(
                {
                    "feature": "common",
                    "event": "meta_enrich",
                    "action": "enrich_by_rk_try",
                    "rk": str(rk),
                }
            )
            extra = hydrate_external_ids(tok, str(rk))
            _emit(
                {
                    "feature": "common",
                    "event": "meta_enrich",
                    "action": "enrich_by_rk_ok" if extra else "enrich_by_rk_miss",
                    "rk": str(rk),
                }
            )
            if extra:
                m["ids"].update({k: v for k, v in extra.items() if v})
                
    if kind == "episode" and not _has_ext_ids(m.get("show_ids", {})):
        tok = token or plex_context()["token"]
        gp_rk = _row_get(row, "grandparentRatingKey")
        if tok and gp_rk:
            _emit(
                {
                    "feature": "common",
                    "event": "meta_enrich",
                    "action": "enrich_show_by_rk_try",
                    "rk": str(gp_rk),
                }
            )
            extra2 = hydrate_external_ids(tok, str(gp_rk))
            _emit(
                {
                    "feature": "common",
                    "event": "meta_enrich",
                    "action": "enrich_show_by_rk_ok" if extra2 else "enrich_show_by_rk_miss",
                    "rk": str(gp_rk),
                }
            )
            if extra2:
                m.setdefault("show_ids", {}).update({k: v for k, v in extra2.items() if v})
                
        # Plex history rows lack grandparentRatingKey
        if not _has_ext_ids(m.get("show_ids", {})):
            ep_rk = str((m.get("ids") or {}).get("plex") or "").strip()
            if tok and ep_rk:
                extra3 = _hydrate_show_ids_from_episode_rk(tok, ep_rk)
                if extra3:
                    m.setdefault("show_ids", {}).update({k: v for k, v in extra3.items() if v})
                    
    if not _has_ext_ids(m.get("ids", {})) and allow_discover:
        tok = token or plex_context()["token"]
        title = m.get("series_title") if kind == "episode" else m.get("title")
        year = m.get("year")
        _emit(
            {
                "feature": "common",
                "event": "fallback_guid",
                "action": "discover_try",
                "title": str(title or ""),
                "kind": kind,
                "year": year,
            }
        )
        md = _discover_search_title(
            tok,
            str(title or ""),
            kind,
            year,
            season=m.get("season"),
            episode=m.get("episode"),
            check_cancel=check_cancel,
        )
        _emit(
            {
                "feature": "common",
                "event": "fallback_guid",
                "action": "discover_ok" if md else "discover_miss",
                "title": str(title or ""),
                "kind": kind,
                "year": year,
            }
        )
        if md:
            nd = normalize_discover_row(md, token=tok)

            def _pairs(d: Mapping[str, Any] | None) -> set[tuple[str, str]]:
                return {(k, v) for (k, v) in (d or {}).items() if k in ("tmdb", "imdb", "tvdb") and v}

            show_row = kind == "episode" and str(nd.get("type") or "").lower() != "episode"
            if show_row:
                nd = dict(nd)
                if str(nd.get("type") or "").lower() in ("show", "series"):
                    nd["show_ids"] = {**{k: v for k, v in (nd.get("ids") or {}).items() if k in ("tmdb", "imdb", "tvdb")},
                                      **(nd.get("show_ids") or {})}
                nd["ids"] = {}
            cur_ids = _pairs(m.get("ids"))
            new_ids = _pairs(nd.get("ids"))
            overlap_ok = not cur_ids or not new_ids or bool(cur_ids & new_ids)
            if kind == "episode":
                cur_sid = _pairs(m.get("show_ids"))
                new_sid = _pairs(nd.get("show_ids"))
                if cur_sid and new_sid and not (cur_sid & new_sid):
                    overlap_ok = False
            has_ext = _has_ext_ids(nd.get("ids", {})) or (kind == "episode" and _has_ext_ids(nd.get("show_ids", {})))

            if overlap_ok and has_ext:
                if _has_ext_ids(nd.get("ids", {})):
                    nd_ids = {k: v for k, v in (nd.get("ids", {}) or {}).items() if v}
                    m["ids"].update(nd_ids)
                    if kind == "episode" and not _has_ext_ids(m.get("show_ids", {})) and not _has_ext_ids(nd.get("show_ids", {})):
                        m.setdefault("show_ids", {}).update({k: v for k, v in nd_ids.items() if k in ("tmdb", "imdb", "tvdb")})

                if kind == "episode" and _has_ext_ids(nd.get("show_ids", {})):
                    m.setdefault("show_ids", {}).update({k: v for k, v in (nd.get("show_ids", {}) or {}).items() if v})

                if kind == "episode":
                    if m.get("season") is None:
                        m["season"] = nd.get("season")
                    if m.get("episode") is None:
                        m["episode"] = nd.get("episode")
                    if not m.get("series_title"):
                        m["series_title"] = nd.get("series_title") or nd.get("title")
                if not m.get("title") and nd.get("title"):
                    m["title"] = nd["title"]
                    
    if not (m.get("title") or m.get("series_title")):
        if allow_discover:
            memo[key] = _FBGUID_NOHIT
            _FBGUID_MEMO_DIRTY = _FBGUID_MEMO_DIRTY or persistent
        return None

    if not _has_ext_ids(m.get("ids", {})) and not _has_ext_ids(m.get("show_ids", {})):
        if allow_discover:
            memo[key] = _FBGUID_NOHIT
            _FBGUID_MEMO_DIRTY = _FBGUID_MEMO_DIRTY or persistent
        return None
    memo[key] = dict(m)
    _FBGUID_MEMO_DIRTY = _FBGUID_MEMO_DIRTY or persistent
    return m


def home_scope_enter(adapter: Any) -> tuple[bool, bool, int | None, str | None]:
    cli = getattr(adapter, "client", None)
    if not cli:
        return False, False, None, None

    desired_aid = getattr(cli, "selected_account_id", None)
    desired_uname = getattr(cli, "selected_username", None)
    active_aid = getattr(cli, "user_account_id", None)
    active_uname = getattr(cli, "user_username", None)

    def _same_user(aid1: Any, uname1: Any, aid2: Any, uname2: Any) -> bool:
        try:
            if aid1 is not None and aid2 is not None and int(aid1) == int(aid2):
                return True
        except Exception:
            pass
        if uname1 and uname2 and str(uname1).strip().lower() == str(uname2).strip().lower():
            return True
        return False

    need = bool(desired_aid or desired_uname) and not _same_user(desired_aid, desired_uname, active_aid, active_uname)

    try:
        sel_aid = int(desired_aid) if desired_aid is not None else None
    except Exception:
        sel_aid = None
    try:
        sel_uname = (str(desired_uname).strip() or None) if desired_uname is not None else None
    except Exception:
        sel_uname = None

    if not need:
        return False, False, sel_aid, sel_uname

    can_home = False
    try:
        can_home = bool(getattr(cli, "can_home_switch")())
    except Exception:
        can_home = False

    ok = False
    if can_home:
        pin = (getattr(getattr(cli, "cfg", None), "home_pin", None) or "").strip() or None
        try:
            ok = bool(
                getattr(cli, "enter_home_user_scope")(
                    target_username=(str(desired_uname).strip() if desired_uname else None),
                    target_account_id=(int(desired_aid) if desired_aid is not None else None),
                    pin=pin,
                )
            )
        except Exception:
            ok = False

    if not ok:
        try:
            ok = bool(
                getattr(cli, "enter_shared_user_scope")(
                    target_username=(str(desired_uname).strip() if desired_uname else None),
                    target_account_id=(int(desired_aid) if desired_aid is not None else None),
                )
            )
        except Exception:
            ok = False

    if not ok:
        _warn("user_scope_not_applied", selected=(desired_aid or desired_uname))
    return True, ok, sel_aid, sel_uname


def home_scope_exit(adapter: Any, did_switch: bool) -> None:
    if not did_switch:
        return
    if getattr(adapter, "_cw_home_scope_sticky", False):
        return
    cli = getattr(adapter, "client", None)
    if not cli:
        return
    try:
        getattr(cli, "exit_home_user_scope")()
    except Exception:
        pass


def home_scope_selected_label(sel_aid: Any, sel_uname: Any) -> str:
    v = sel_aid if sel_aid is not None else sel_uname
    return str(v or "").strip() or "selected user"


def raise_home_scope_not_applied(feature: str, sel_aid: Any, sel_uname: Any) -> None:
    selected = home_scope_selected_label(sel_aid, sel_uname)
    _warn("home_scope_blocked", target_feature=str(feature or ""), selected=selected)
    raise RuntimeError(f"Plex selected user scope could not be applied for {feature}: {selected}")


def unresolved_home_scope_not_applied(items: Iterable[Mapping[str, Any]] | None, sel_aid: Any, sel_uname: Any) -> list[dict[str, Any]]:
    from cw_platform.id_map import minimal as id_minimal

    selected = home_scope_selected_label(sel_aid, sel_uname)
    out: list[dict[str, Any]] = []
    for item in items or []:
        try:
            minimal = id_minimal(item)
        except Exception:
            minimal = dict(item or {})
        out.append({"item": minimal, "hint": "home_scope_not_applied", "selected": selected})
    return out


def as_epoch(v: Any) -> int | None:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        n = int(v)
        return n // 1000 if n >= 10**12 else n
    if isinstance(v, datetime):
        return int(v.timestamp())
    if isinstance(v, str):
        s = v.strip()
        if s.isdigit():
            try:
                n = int(s)
                return n // 1000 if len(s) >= 13 else n
            except Exception:
                return None
        try:
            return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
        except Exception:
            return None
    return None


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def iso_from_epoch(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat().replace("+00:00", "Z")


def episode_code(season: Any, episode: Any) -> str | None:
    try:
        s = int(season or 0)
        e = int(episode or 0)
    except Exception:
        return None
    if s <= 0 or e <= 0:
        return None
    return f"S{s:02d}E{e:02d}"


def force_episode_title(row: dict[str, Any]) -> None:
    if (row.get("type") or "").lower() != "episode":
        return
    code = episode_code(row.get("season"), row.get("episode"))
    if code:
        row["title"] = code



def key_of(obj: Any) -> str:
    try:
        return canonical_key(normalize(obj))
    except Exception:
        pass
    try:
        if isinstance(obj, Mapping):
            return canonical_key(id_minimal(obj))
    except Exception:
        pass
    try:
        if isinstance(obj, Mapping):
            return canonical_key(obj)
    except Exception:
        pass
    return ""


def _fetch_section_guid_rows(srv: Any, section_id: str, plex_type: int, *, check_cancel=None, strict: bool = False, extra_params: Mapping[str, Any] | None = None) -> tuple[list[Mapping[str, Any]], int]:
    base = _as_base_url(srv)
    ses = getattr(srv, "_session", None)
    token = getattr(srv, "token", None) or getattr(srv, "_token", None) or ""
    if not (base and ses and token and section_id):
        raise RuntimeError("plex_guid_index_server_unavailable")

    headers = dict(getattr(ses, "headers", {}) or {})
    headers.update(plex_headers(token))
    headers["Accept"] = "application/json"

    page_size = 1000
    out: list[Mapping[str, Any]] = []
    seen_pages: set[tuple[str, ...]] = set()
    start = 0
    made = 0
    expected_total: int | None = None

    while True:
        if check_cancel:
            check_cancel()
        params = {
            "type": plex_type,
            "includeGuids": 1,
            "X-Plex-Container-Start": start,
            "X-Plex-Container-Size": page_size,
            **dict(extra_params or {}),
        }
        try:
            r = ses.get(f"{base}/library/sections/{section_id}/all", params=params, headers=headers, timeout=20)
        except Exception as exc:
            raise RuntimeError("plex_guid_index_request_failed") from exc
        made += 1
        if not getattr(r, "ok", False):
            raise RuntimeError(f"plex_guid_index_http_{getattr(r, 'status_code', 0)}")
        try:
            ctype = (r.headers.get("content-type") or "").lower()
            data = (r.json() or {}) if "application/json" in ctype else _xml_to_container(r.text or "")
            mc = data.get("MediaContainer") or {}
            metadata = mc.get("Metadata")
            if strict:
                if metadata is None and (mc.get("size") == 0 or mc.get("totalSize") == 0):
                    metadata = []
                if not isinstance(metadata, list) or any(not isinstance(x, Mapping) or not x.get("ratingKey") for x in metadata):
                    raise ValueError("Incomplete Plex library metadata")
            rows = [x for x in (metadata or []) if isinstance(x, Mapping)]
            total = mc.get("totalSize")
            total_i = int(total) if total is not None else None
        except Exception as exc:
            raise RuntimeError("plex_guid_index_parse_failed") from exc
        if total_i is not None:
            if expected_total is not None and total_i != expected_total:
                raise RuntimeError(f"plex_guid_index_total_changed:{expected_total}->{total_i}")
            expected_total = total_i
        total_i = expected_total
        if not rows:
            if total_i is not None and start < total_i:
                raise RuntimeError("plex_guid_index_incomplete_page")
            break
        signature = tuple(str(row.get("ratingKey") or row.get("key") or "") for row in rows)
        if signature in seen_pages:
            raise RuntimeError("plex_guid_index_repeated_page")
        seen_pages.add(signature)
        out.extend(rows)
        start += len(rows)
        if total_i is not None and start >= total_i:
            break
        if total_i is None and len(rows) < page_size:
            break

    return out, made
