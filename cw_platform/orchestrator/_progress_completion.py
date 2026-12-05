# cw_platform/orchestrator/_progress_completion.py
# Progress completion policy helpers for provider-aware planning.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def _as_float(value: Any) -> float | None:
    try:
        if value is None or isinstance(value, bool):
            return None
        out = float(value)
        if out == out:
            return out
    except Exception:
        return None
    return None


def _as_int(value: Any) -> int | None:
    try:
        if value is None or isinstance(value, bool):
            return None
        return int(float(value))
    except Exception:
        return None


def progress_caps_from_ops(ops: Any) -> Mapping[str, Any]:
    try:
        caps = ops.capabilities() or {}
    except Exception:
        return {}
    if not isinstance(caps, Mapping):
        return {}
    progress = caps.get("progress")
    return progress if isinstance(progress, Mapping) else {}


def single_resume_per_show(ops: Any) -> bool:
    return progress_caps_from_ops(ops).get("single_resume_per_show") is True


def _show_tokens(item: Any) -> set[str]:
    if not isinstance(item, Mapping) or str(item.get("type") or "").strip().lower() != "episode":
        return set()
    show_ids = item.get("show_ids")
    if not isinstance(show_ids, Mapping):
        return set()
    return {f"{k}:{str(v).strip().lower()}" for k, v in show_ids.items() if k in ("tmdb", "imdb", "tvdb") and str(v or "").strip()}


def show_group_ids(items: list[Any]) -> list[int | None]:
    parent: dict[int, int] = {}
    owner: dict[str, int] = {}

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for i, item in enumerate(items):
        tokens = _show_tokens(item)
        if not tokens:
            continue
        parent[i] = i
        for token in tokens:
            if token in owner:
                parent[find(i)] = find(owner[token])
            else:
                owner[token] = i
    return [find(i) if i in parent else None for i in range(len(items))]


def resume_moved_keys(prev_idx: Mapping[str, Any], missing: Any, cur_idx: Mapping[str, Any]) -> set[str]:
    current: set[str] = set()
    for item in (cur_idx or {}).values():
        current |= _show_tokens(item)
    if not current:
        return set()
    return {str(k) for k in (missing or ()) if _show_tokens((prev_idx or {}).get(k)) & current}


def progress_write_completion_policy(progress_caps: Mapping[str, Any] | None) -> dict[str, Any]:
    caps = progress_caps if isinstance(progress_caps, Mapping) else {}
    raw = caps.get("completion_policy")
    policy = raw if isinstance(raw, Mapping) else {}
    write_raw = policy.get("progress_write")
    write = write_raw if isinstance(write_raw, Mapping) else {}

    percent = (
        _as_float(write.get("percent"))
        or _as_float(write.get("auto_completes_at_percent"))
        or _as_float(write.get("default_percent"))
        or _as_float(caps.get("server_completion_percent"))
    )
    min_duration = _as_int(write.get("min_duration_seconds") or write.get("minDurationSeconds"))

    mode = str(write.get("mode") or "").strip().lower()
    if not mode and percent is not None:
        mode = "auto_complete"

    if percent is None or mode in {"", "none", "stop_only", "stop_scrobble"}:
        return {}

    out: dict[str, Any] = {
        "mode": mode,
        "percent": max(0.0, min(100.0, float(percent))),
    }
    if min_duration is not None and min_duration > 0:
        out["min_duration_seconds"] = int(min_duration)
    setting = str(write.get("setting") or "").strip()
    if setting:
        out["setting"] = setting
    return out


def fcfg_for_progress_target(
    fcfg: Mapping[str, Any] | None,
    target_ops: Any = None,
    *,
    target_caps: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    out = dict(fcfg or {})
    caps = target_caps if isinstance(target_caps, Mapping) else progress_caps_from_ops(target_ops)
    if caps.get("single_resume_per_show") is True:
        out["target_single_resume_per_show"] = True
    policy = progress_write_completion_policy(caps)
    percent = _as_float(policy.get("percent"))
    if percent is None:
        return out

    configured = _as_float(out.get("max_percent") or out.get("maxPercent"))
    out["max_percent"] = min(float(configured), percent) if configured is not None else percent
    min_duration = _as_int(policy.get("min_duration_seconds"))
    if min_duration is not None and min_duration > 0:
        out["max_percent_min_duration_seconds"] = int(min_duration)
    out["target_progress_completion_policy"] = policy
    return out
