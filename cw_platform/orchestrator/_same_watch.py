# cw_platform/orchestrator/_same_watch.py
# History plays a destination counts as one watch: within its rewatch window of a play it already holds.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from providers.scrobble.routes import REWATCH_WINDOW_HOURS, tracker_rewatch_window_hours

from ..history_events import history_sync_key
from ._pair_skips import Skip, previous_skips

REASON = "rewatch_window"


def window_hours(provider: Any, cfg: Any = None) -> int:
    base = str(provider or "").split("@", 1)[0].strip().upper()
    return tracker_rewatch_window_hours(cfg) if base == "CROSSWATCH" else REWATCH_WINDOW_HOURS


def _key(item: Any) -> str:
    try:
        return str(history_sync_key(item, event_mode=True) or "") if isinstance(item, Mapping) else ""
    except Exception:
        return ""


def same_watch_marks(skipped: Iterable[tuple[Any, str]]) -> dict[str, Skip]:
    return {key: ("", REASON) for item, _ in skipped if (key := _key(item))}


def split_same_watch(ctx: Any, ops: Any, cfg: Any, feature: str, items: list[Any], *, event_mode: bool,
                     call: Callable[..., Any], provider: str, instance: str,
                     prefilter: Callable[..., list[Any]]) -> tuple[list[Any], list[tuple[Any, str]]]:
    hook = getattr(ops, "same_watch_adds", None)
    if feature != "history" or not event_mode or not items or not callable(hook):
        return prefilter(ops, cfg, feature, items), []
    try:
        kept, merged = call(lambda view: hook(view, items, feature=feature), cfg)
    except Exception as exc:
        ctx.emit("debug", msg="history.same_watch_failed", dst=provider, error=str(exc)[:200])
        return prefilter(ops, cfg, feature, items), []
    if not merged:
        return list(kept), []
    skipped = [(item, REASON) for item in merged]
    known = previous_skips(ctx.state_store, feature, (provider, instance))
    fresh = [dict(item) for item in merged if known.get(_key(item), ("", ""))[1] != REASON]
    label = provider if instance in ("", "default", None) else f"{provider}@{instance}"
    plays = "play" if len(merged) == 1 else "plays"
    hours = window_hours(provider)
    span = f"{hours} hour" if hours == 1 else f"{hours} hours"
    ctx.emit_info(f"[i] History to {label}: {len(merged)} {plays} not added, same watch within {span} of a play {label} already has")
    ctx.emit("debug", msg="history.same_watch_skipped", feature=feature, dst=provider, skipped=len(merged), new=len(fresh))
    for start in range(0, len(fresh), 100):
        batch = fresh[start:start + 100]
        ctx.emit("history:skipped", feature=feature, provider=provider, destination_instance=instance,
                 op="add", reason=REASON, count=len(batch), items=batch, rewatch_window_hours=hours)
    return list(kept), skipped
