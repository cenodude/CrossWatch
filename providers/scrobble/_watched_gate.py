# providers/scrobble/_watched_gate.py
# CrossWatch - shared scrobble watched-gate policy
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
from importlib import import_module
from typing import Any, TypedDict

DEFAULT_RECOMMENDED = 90.0


class WatchPolicy(TypedDict):
    provider_min: float | None
    minimum: float
    recommended: float | None


def resolve_stop_action(progress: float, watched_at: float, provider_min: float | None = None) -> str:
    try:
        if provider_min is not None and float(progress) < float(provider_min):
            return "stop"
        return "stop" if float(progress) >= float(watched_at) else "pause"
    except (TypeError, ValueError):
        return "stop"


def _percent(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, min(100.0, number)) if number == number else None


def _declared(sink: str) -> Mapping[str, Any]:
    try:
        module = import_module(f"providers.sync._mod_{sink.upper()}")
        caps = module.OPS.capabilities() or {}
        block = ((caps.get("progress") or {}).get("completion_policy") or {}).get("stop_scrobble")
        if isinstance(block, Mapping):
            return block
    except Exception:
        pass
    try:
        block = getattr(import_module(f"providers.scrobble.{sink}.sink"), "STOP_SCROBBLE", None)
        if isinstance(block, Mapping):
            return block
    except Exception:
        pass
    return {}


@lru_cache(maxsize=64)
def scrobble_watch_maximum(sink: str) -> float | None:
    name = str(sink or "").strip().lower()
    return _percent((_declared(name) if name.isidentifier() else {}).get("max_percent"))


@lru_cache(maxsize=64)
def scrobble_watch_policy(sink: str) -> WatchPolicy:
    name = str(sink or "").strip().lower()
    block = _declared(name) if name.isidentifier() else {}
    marks = _percent(block.get("marks_watched_percent"))
    follows = _percent(block.get("follows_threshold_from"))
    fixed = None if follows is not None else marks
    minimum = follows if follows is not None else (marks if marks is not None else 0.0)
    recommended = _percent(block.get("recommended_percent"))
    return {
        "provider_min": fixed,
        "minimum": minimum,
        "recommended": recommended if recommended is not None else max(minimum, DEFAULT_RECOMMENDED) if block else None,
    }
