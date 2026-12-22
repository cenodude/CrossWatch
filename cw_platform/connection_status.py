# cw_platform/connection_status.py
# CrossWatch - Persistent provider connection state shared by probes and syncs
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Mapping

from cw_platform.config_base import CONFIG_BASE
from cw_platform.modules_registry import PROVIDER_CONNECTION_FIELDS, provider_names
from cw_platform.provider_instances import provider_key

_GUARD = threading.Lock()
worker_request: Callable[..., Any] | None = None
_LOCKS: dict[str, Any] = {}
_BOOT_ID = os.getenv("CW_SYNC_BOOT_ID") or secrets.token_hex(16)
_REVISION = [0]
_PRUNE_AGE = 7 * 24 * 60 * 60
_PRUNE_EVERY = 6 * 60 * 60
_LAST_PRUNE = [0.0]
_FIELDS = (
    "account_token", "access_token", "token", "api_key", "api_token", "key", "auth_key", "authKey",
    "client_id", "session_id", "server", "server_url", "base_url", "url", "root_dir",
    "profile_id", "stremio_profile_id", "user_id", "username", "password", "webhook_url",
    "auth_method", "verify_ssl", "api_prefix",
)


def _name(provider: str) -> str:
    requested = provider_key(provider)
    if requested == "tmdb_sync":
        requested = "tmdb"
    for name in provider_names(upper=False):
        if name == requested and re.fullmatch(r"[a-z][a-z0-9_]*", name):
            return name
    raise ValueError("Unsupported connection status provider")


def identity(provider: str, cfg: Mapping[str, Any]) -> str:
    name = _name(provider)
    block = (cfg.get("tmdb_sync") if name in {"tmdb", "tmdb_sync"} else None) or cfg.get(name) or cfg.get(str(provider).upper()) or {}
    auth = (cfg.get("auth") or {}).get(name) or {}
    groups = PROVIDER_CONNECTION_FIELDS.get(name, tuple((field,) for field in _FIELDS))
    values: dict[str, Any] = {}
    for aliases in groups:
        value = None
        for field in aliases:
            candidate = block.get(field, auth.get(field))
            if isinstance(candidate, str) and field != "password":
                candidate = candidate.strip()
            if candidate is not None and candidate != "":
                value = candidate
                break
        values[aliases[0]] = value
    digest = hashlib.sha256(json.dumps(values, sort_keys=True, default=str).encode()).hexdigest()
    return f"{name}.{digest}"


def _root() -> Path:
    return CONFIG_BASE() / "state" / "connections"


def lock_for(provider: str, cfg: Mapping[str, Any]) -> Any:
    key = str(_root() / identity(provider, cfg))
    with _GUARD:
        return _LOCKS.setdefault(key, threading.RLock())


def _read(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text("utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _write(path: Path, data: Mapping[str, Any]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
        temp.write_text(json.dumps(dict(data)), "utf-8")
        os.replace(temp, path)
    except OSError:
        pass


def read(provider: str, cfg: Mapping[str, Any]) -> dict[str, Any]:
    with lock_for(provider, cfg):
        return peek(provider, cfg)


def peek(provider: str, cfg: Mapping[str, Any]) -> dict[str, Any]:
    data = _read(_root() / f"{identity(provider, cfg)}.json")
    invalidated = _read(_root() / f"{_name(provider)}.invalidated.json").get("ts", 0)
    if float(data.get("checked_at") or 0) < float(invalidated):
        return {}
    return data


def update(provider: str, cfg: Mapping[str, Any], **fields: Any) -> None:
    from cw_platform.local_db.operation_lock import exclusive_operation

    with lock_for(provider, cfg), exclusive_operation(kind=f"status-{_name(provider)}", wait=True):
        path = _root() / f"{identity(provider, cfg)}.json"
        data = _read(path)
        was_failed = data.get("connected") is False
        data.update(fields)
        if fields.get("connected") is False:
            if not was_failed or not data.get("failed_since"):
                data["failed_since"] = time.time()
        elif "connected" in fields:
            data.pop("failed_since", None)
        if "checked_at" in fields:
            data["boot_id"] = _BOOT_ID
        _write(path, data)
    bust_status()
    now = time.time()
    with _GUARD:
        due = now - _LAST_PRUNE[0] >= _PRUNE_EVERY
        if due:
            _LAST_PRUNE[0] = now
    if due:
        prune(now)


def prune(now: float | None = None) -> int:
    now = time.time() if now is None else now
    removed = 0
    try:
        entries = list(os.scandir(_root()))
    except OSError:
        return 0
    for entry in entries:
        name = entry.name
        if name.endswith(".invalidated.json") or not name.endswith((".json", ".tmp")):
            continue
        try:
            if not entry.is_file() or now - entry.stat().st_mtime <= _PRUNE_AGE:
                continue
            if name.endswith(".json") and _read(Path(entry.path)).get("connected") is False:
                continue
            os.unlink(entry.path)
            removed += 1
        except OSError:
            continue
    return removed


def checked_this_boot(data: Mapping[str, Any]) -> bool:
    return data.get("boot_id") == _BOOT_ID


def revision() -> int:
    return _REVISION[0]


def bust_status() -> None:
    with _GUARD:
        _REVISION[0] += 1
    probes = sys.modules.get("api.probesAPI")
    if probes is not None:
        probes.STATUS_CACHE["ts"] = 0.0
        probes.STATUS_CACHE["data"] = None
        probes.STATUS_SCOPE_CACHE.clear()


def invalidate(provider: str) -> None:
    _write(_root() / f"{_name(provider)}.invalidated.json", {"ts": time.time()})
    bust_status()


def record_health(provider: str, cfg: Mapping[str, Any], health: Mapping[str, Any]) -> None:
    if "ok" not in health or provider_key(provider) in {"simkl", "crosswatch"}:
        return
    status = str(health.get("status") or "").lower()
    details = str(health.get("details") or "")
    if status == "cancelled" or any(word in details.lower() for word in ("daily_limit", "quota", "rate limit")):
        return
    update(provider, cfg, connected=bool(health["ok"]), reason="" if health["ok"] else details or status,
           checked_at=time.time())


def record_response(provider: str, cfg: Mapping[str, Any], status: int) -> None:
    if status == 401 or 200 <= status < 300:
        update(provider, cfg, connected=status != 401,
               reason="unauthorized" if status == 401 else "", checked_at=time.time())
