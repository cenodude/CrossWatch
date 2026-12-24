# providers/sync/bingebase/_history.py
# CrossWatch - BingeBase plays from the change feed copy, play adds and removals
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from cw_platform.history_dates import unknown_watch
from cw_platform.history_events import history_epoch_from_item, history_epoch_from_value, history_sync_key, minimal_history_item
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result

from ._common import (
    HISTORY_BATCH_SIZE, PROVIDER, BingeBaseSyncError, collect_payloads, feed_snapshot, media_ids, post_items, row_item,
    rows, target_payload, title_item, write_result,
)
from ._common import watched_at as watched_stamp


def _dated(item: dict[str, Any], stamp: Any) -> dict[str, Any]:
    if history_epoch_from_value(stamp) is None:
        return unknown_watch(item)
    out = dict(item)
    out.update(watched=True, watched_at=stamp)
    return out


def _add(out: dict[str, dict[str, Any]], item: dict[str, Any], event_mode: bool) -> None:
    item = minimal_history_item(item, event_mode=event_mode)
    key = history_sync_key(item, item.get("_cw_event_key"), event_mode=event_mode)
    if key in out:
        if not event_mode:
            previous = history_epoch_from_value(out[key].get("watched_at")) or 0
            if (history_epoch_from_value(item.get("watched_at")) or 0) > previous:
                out[key] = item
            return
        key = f"{key}~{item.get('_bingebase_play_id') or len(out)}"
        if key in out:
            raise BingeBaseSyncError("duplicate_history_identity")
        item["_cw_event_key"] = key
    out[key] = item


def plays(store: Mapping[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows(store, "history"):
        if row.get("type") not in ("movie", "episode"):
            continue
        try:
            item = _dated(row_item(row), row.get("watched_at"))
        except BingeBaseSyncError as exc:
            log(PROVIDER, "history", "warn", "row_skipped", reason=exc.reason)
            continue
        if row.get("play_id"):
            item["_bingebase_play_id"] = str(row["play_id"])
        out.append(item)
    return out


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    event_mode = bool(adapter.config.get("_cw_history_rewatches"))
    out: dict[str, dict[str, Any]] = {}
    for item in plays(feed_snapshot(adapter, force=force)):
        _add(out, item, event_mode)
    log(PROVIDER, "history", "info", "index_done", count=len(out), rewatches=event_mode)
    return out


def _key(adapter: Any, item: Mapping[str, Any]) -> str:
    return history_sync_key(item, item.get("_cw_event_key"), event_mode=bool(adapter.config.get("_cw_history_rewatches")))


def _add_payload(item: Mapping[str, Any]) -> dict[str, Any]:
    payload = target_payload(item, kinds=("movie", "episode"))
    if item.get("_cw_episode_group") and payload["type"] == "episode":
        payload["numbering"] = "tvdb"
    payload["watched_at"] = watched_stamp(item)
    return payload


def _remove_payload(item: Mapping[str, Any], *, one_play: bool) -> dict[str, Any]:
    play_id = str(item.get("_bingebase_play_id") or "").strip()
    if one_play and play_id:
        return {"play_id": play_id}
    return target_payload(item, kinds=("movie", "episode"))


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    rows_out, unresolved = collect_payloads("history", items, lambda item: _key(adapter, item), _add_payload)
    if dry_run or not rows_out:
        return build_op_result(ok=not unresolved, count=len(rows_out) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    answers = post_items(adapter, "/sync/history", rows_out, "history", batch_size=HISTORY_BATCH_SIZE)
    merged = sum(1 for answer in answers.values() if answer.get("status") == "existing")
    if merged:
        log(PROVIDER, "history", "info", "plays_already_there", count=merged)
    confirmed, unresolved = write_result("history", answers, unresolved, op="add")
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    one_play = bool(adapter.config.get("_cw_history_rewatches"))
    rows_out, unresolved = collect_payloads("history", items, lambda item: _key(adapter, item),
                                            lambda item: _remove_payload(item, one_play=one_play))
    if dry_run or not rows_out:
        return build_op_result(ok=not unresolved, count=len(rows_out) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    confirmed, unresolved = write_result("history", post_items(adapter, "/sync/history/remove", rows_out, "history",
                                                               batch_size=HISTORY_BATCH_SIZE), unresolved, op="remove")
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def dropped_show_tokens(adapter: Any) -> set[str]:
    tokens: set[str] = set()
    for row in rows(feed_snapshot(adapter), "status"):
        if row.get("type") != "show" or row.get("status") != "dropped":
            continue
        try:
            item = title_item(row.get("show"), "show")
        except BingeBaseSyncError:
            continue
        tokens.add(canonical_key(item))
        tokens.update(f"{source}:{str(value).lower()}" for source, value in item["ids"].items())
    return tokens


def _window_tokens(item: Mapping[str, Any]) -> set[str]:
    if item.get("type") == "movie":
        return {f"movie|{source}:{value}" for source, value in media_ids(item.get("ids")).items()}
    season, number = item.get("season"), item.get("episode")
    if item.get("type") != "episode" or season is None or number is None:
        return set()
    return {f"episode|{source}:{value}#{season}x{number}" for source, value in media_ids(item.get("show_ids")).items()}


def same_watch_adds(adapter: Any, items: Sequence[Mapping[str, Any]], window: int) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    if window <= 0 or not items:
        return list(items), []
    stored: dict[str, list[int]] = {}
    for row in plays(feed_snapshot(adapter)):
        epoch = history_epoch_from_item(row)
        if epoch is not None:
            for token in _window_tokens(row):
                stored.setdefault(token, []).append(epoch)
    merged: set[int] = set()
    order = sorted(range(len(items)), key=lambda n: (history_epoch_from_item(items[n]) if isinstance(items[n], Mapping) else None) or 0)
    for position in order:
        item = items[position]
        epoch = history_epoch_from_item(item) if isinstance(item, Mapping) else None
        if epoch is None:
            continue
        tokens = _window_tokens(id_minimal(item))
        if any(abs(epoch - other) < window for token in tokens for other in stored.get(token, ())):
            merged.add(position)
        else:
            for token in tokens:
                stored.setdefault(token, []).append(epoch)
    if not merged:
        return list(items), []
    return ([item for n, item in enumerate(items) if n not in merged],
            [item for n, item in enumerate(items) if n in merged])
