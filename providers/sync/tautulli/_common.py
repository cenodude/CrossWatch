# /providers/sync/tautulli/_common.py
# Tautulli Module shared helpers
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any, Callable, Mapping

from cw_platform import capture_mode
from cw_platform.config_base import state_dir as cw_state_dir
from .._log import log as cw_log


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
    return capture_mode.active("TAUTULLI")

def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def state_file(name: str) -> Path:
    scope = _pair_scope()
    if not scope:
        return _state_dir() / name
    safe = _safe_scope(scope)
    p = Path(name)

    if p.suffix:
        scoped = _state_dir() / f"{p.stem}.{safe}{p.suffix}"
        legacy = _state_dir() / f"{p.stem}{p.suffix}"
    else:
        scoped = _state_dir() / f"{name}.{safe}"
        legacy = _state_dir() / name

    # Auto-migrate legacy state to scoped file
    if not str(_pair_scope() or "").startswith("cw2_") and (not _is_capture_mode()) and (not scoped.exists()) and legacy.exists():
        try:
            _state_dir().mkdir(parents=True, exist_ok=True)
            shutil.copy2(legacy, scoped)
        except Exception:
            pass

    return scoped


def state_writable() -> bool:
    return not _is_capture_mode() and _pair_scope() is not None


def read_json(path: Path) -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    try:
        return json.loads(path.read_text("utf-8") or "{}")
    except Exception:
        return {}


def write_json(path: Path, data: Mapping[str, Any], *, indent: int | None = None, sort_keys: bool = True) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_text(json.dumps(dict(data), ensure_ascii=False, indent=indent, separators=(",", ":") if indent is None else None, sort_keys=sort_keys), "utf-8")
        os.replace(tmp, path)
    except Exception:
        pass


def make_logger(tag: str) -> Callable[..., None]:
    def _log(msg: str, *, level: str = "debug", **fields: Any) -> None:
        cw_log("TAUTULLI", str(tag), str(level), str(msg), **fields)

    return _log
