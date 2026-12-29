# cw_platform/orchestrator/_watched_titles.py
# CrossWatch - Watchlist adds a destination already has as watched, where an add would take the watch away
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from ..id_map import canonical_key
from ._pair_skips import Skip, previous_skips

REASON = "already_watched"


def _key(item: Any) -> str:
    try:
        return str(canonical_key(item) or "") if isinstance(item, Mapping) else ""
    except Exception:
        return ""


def watched_title_marks(skipped: Iterable[tuple[Any, str]]) -> dict[str, Skip]:
    return {key: ("", REASON) for item, _ in skipped if (key := _key(item))}


def split_watched_titles(ctx: Any, ops: Any, cfg: Any, feature: str, items: list[Any], *,
                         call: Callable[..., Any], provider: str, instance: str) -> tuple[list[Any], list[tuple[Any, str]]]:
    hook = getattr(ops, "watched_watchlist_adds", None)
    if feature != "watchlist" or not items or not callable(hook):
        return items, []
    try:
        kept, watched = call(lambda view: hook(view, items), cfg)
    except Exception as exc:
        ctx.emit("debug", msg="watchlist.watched_check_failed", dst=provider, error=str(exc)[:200])
        return items, []
    if not watched:
        return list(kept), []
    known = previous_skips(ctx.state_store, feature, (provider, instance))
    fresh = [dict(item) for item in watched if known.get(_key(item), ("", ""))[1] != REASON]
    label = provider if instance in ("", "default", None) else f"{provider}@{instance}"
    titles = "title" if len(watched) == 1 else "titles"
    ctx.emit_info(f"[i] Watchlist to {label}: {len(watched)} {titles} not added, already watched on {label}")
    ctx.emit("debug", msg="watchlist.watched_skipped", feature=feature, dst=provider, skipped=len(watched), new=len(fresh))
    for start in range(0, len(fresh), 100):
        batch = fresh[start:start + 100]
        ctx.emit("watchlist:skipped", feature=feature, provider=provider, destination_instance=instance,
                 op="add", reason=REASON, count=len(batch), items=batch)
    return list(kept), [(item, REASON) for item in watched]
