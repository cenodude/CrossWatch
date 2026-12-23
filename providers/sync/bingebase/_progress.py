# providers/sync/bingebase/_progress.py
# CrossWatch - BingeBase resume points read on a playback token change and batch writes (PRO)
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

from cw_platform import bingebase_http as bb_http
from cw_platform.id_map import canonical_key
from cw_platform.interactive_reads import retained_read
from cw_platform.log_context import log_run_id
from providers.sync._log import log
from providers.sync._mod_common import build_op_result, with_skipped_keys
from providers.sync._progress_policy import as_epoch

from . import _common
from ._common import (
    PROVIDER, BingeBaseSyncError, add_index_item, body_of, feed_lock, feed_snapshot, forget_playback, int_value,
    post_items, reason_code, row_item, save_snapshot, target_payload,
)

PLAYBACK_PATH = "/sync/playback"
POSITION_TOLERANCE_S = 1
SKIP_REASONS = ("watched_since", "past_watched_threshold", "barely_started", "now_playing", "newer_position_stored", "pushed_out")


_PLAN_LOCK = threading.Lock()
_PLAN_RUNS: dict[str, tuple[str, str]] = {}


def pro_account(adapter: Any) -> bool:
    cached = adapter.__dict__.get("_bingebase_plan")
    identity, run = _common.feed_identity(adapter), log_run_id.get()
    if cached is None and run:
        with _PLAN_LOCK:
            seen = _PLAN_RUNS.get(identity)
        if seen and seen[0] == run:
            cached = seen[1]
    if cached is None:
        try:
            me = body_of(_common.request(adapter, "GET", "/me"))
            plan = me.get("plan") if isinstance(me, Mapping) else None
            cached = str((plan or {}).get("tier") or "").lower() if isinstance(plan, Mapping) else ""
        except BingeBaseSyncError as exc:
            log(PROVIDER, "progress", "debug", "plan_check_failed", reason=exc.reason)
            cached = ""
        if run:
            with _PLAN_LOCK:
                _PLAN_RUNS[identity] = (run, cached)
    adapter.__dict__["_bingebase_plan"] = cached
    return cached == "pro"


def pro_required_cached(adapter: Any) -> bool:
    with feed_lock(adapter):
        cache = _common._read_store(_common.feed_path(adapter)).get("playback")
    return bool(isinstance(cache, Mapping) and cache.get("pro_required"))


def _read_points(adapter: Any, cache: Mapping[str, Any]) -> dict[str, Any] | None:
    headers = {"If-None-Match": cache["etag"]} if cache.get("etag") and isinstance(cache.get("rows"), list) else None
    try:
        response = _common.request(adapter, "GET", PLAYBACK_PATH, params={"limit": 1000}, headers=headers)
    except BingeBaseSyncError as exc:
        if exc.status_code == 403 and exc.reason == "premium_required":
            return {"rows": [], "pro_required": True}
        raise
    if int(getattr(response, "status_code", 0) or 0) == 304:
        return {"rows": list(cache.get("rows") or []), "etag": cache.get("etag")}
    page = body_of(response)
    items = page.get("items") if isinstance(page, Mapping) else None
    if not isinstance(items, list) or page.get("complete") is False:
        raise BingeBaseSyncError("invalid_page", detail=PLAYBACK_PATH)
    etag = bb_http.header(getattr(response, "headers", None), "ETag")
    return {"rows": [row for row in items if isinstance(row, dict)], "etag": etag or cache.get("etag")}


def playback_rows(adapter: Any, *, force: bool = False) -> tuple[list[Mapping[str, Any]], bool]:
    with feed_lock(adapter):
        store = feed_snapshot(adapter, force=force)
        cache = store.get("playback") if isinstance(store.get("playback"), dict) else {}
        token = (store.get("seen") or {}).get("playback")
        if cache.get("pro_required") and not pro_account(adapter):
            return [], True
        if token and cache.get("token") == token and isinstance(cache.get("rows"), list) and not cache.get("pro_required"):
            return cache["rows"], False
        fresh = _read_points(adapter, cache)
        if fresh is None:
            return [], False
        fresh["token"] = token
        store["playback"] = fresh
        save_snapshot(adapter, store)
        log(PROVIDER, "progress", "info", "playback_read", count=len(fresh["rows"]), pro_required=fresh.get("pro_required") or None)
        return fresh["rows"], bool(fresh.get("pro_required"))


def points_index(rows: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row.get("type") not in ("movie", "episode"):
            continue
        try:
            item = row_item(row)
        except BingeBaseSyncError:
            continue
        percent = row.get("progress")
        if not isinstance(percent, (int, float)) or isinstance(percent, bool) or not 0 < percent < 100:
            continue
        position, duration = int_value(row.get("position_seconds"), 0), int_value(row.get("duration_seconds"), 0)
        if position > 0:
            item["progress_ms"] = position * 1000
        if duration > 0:
            item["duration_ms"] = duration * 1000
        item.update(progress_percent=float(percent), progress_at=row.get("paused_at"))
        if row.get("playback_id"):
            item["_bingebase_playback_id"] = str(row["playback_id"])
        key = canonical_key(item)
        previous = out.get(key)
        if previous is None:
            try:
                add_index_item(out, "progress", item)
            except BingeBaseSyncError:
                continue
        elif (as_epoch(item.get("progress_at")) or 0) > (as_epoch(previous.get("progress_at")) or 0):
            out[key] = item
    return out


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    rows, pro_required = playback_rows(adapter, force=force)
    if pro_required:
        raise BingeBaseSyncError("pro_required", status=403, message="BingeBase resume points need a PRO account")
    out = points_index(rows)
    log(PROVIDER, "progress", "info", "index_done", count=len(out))
    return out


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _point_payload(item: Mapping[str, Any], source_ts: float) -> dict[str, Any]:
    payload = target_payload(item, kinds=("movie", "episode"))
    position, duration = int_value(item.get("progress_ms"), 0), int_value(item.get("duration_ms"), 0)
    percent = item.get("progress_percent")
    if 0 < position < duration:
        payload.update(progress=round(position * 100 / duration, 1), position_seconds=position // 1000,
                       duration_seconds=max(1, duration // 1000))
    elif isinstance(percent, (int, float)) and not isinstance(percent, bool) and 0 < percent < 100:
        payload["progress"] = round(float(percent), 1)
        if duration > 0:
            payload["duration_seconds"] = max(1, duration // 1000)
    else:
        raise BingeBaseSyncError("invalid_progress")
    payload["paused_at"] = _iso(source_ts)
    return payload


def _unchanged(item: Mapping[str, Any], target: Mapping[str, Any] | None) -> bool:
    if target is None:
        return False
    position = int_value(item.get("progress_ms"), 0)
    if position > 0 and int_value(target.get("progress_ms"), 0) > 0:
        return abs(position - int_value(target.get("progress_ms"), 0)) <= POSITION_TOLERANCE_S * 1000
    percent = item.get("progress_percent")
    return isinstance(percent, (int, float)) and abs(float(percent) - float(target.get("progress_percent") or 0)) <= 0.1


def _answers(answers: Mapping[str, Mapping[str, Any]], confirmed: list[str], unresolved: list[dict[str, Any]],
             results: list[dict[str, Any]], *, op: str) -> None:
    for key, answer in answers.items():
        status, reason = answer.get("status"), str(answer.get("reason") or "")
        if status in ("added", "updated", "existing", "removed") or (op == "remove" and status == "not_found"):
            confirmed.append(key)
        elif status == "skipped" and reason in SKIP_REASONS:
            results.append({"status": "skipped", "reason": reason_code(reason), "canonical_key": key})
        else:
            unresolved.append(_common.unresolved_row(key, answer))


def _result(op: str, confirmed: list[str], unresolved: list[dict[str, Any]], results: list[dict[str, Any]]) -> dict[str, Any]:
    log(PROVIDER, "progress", "info", "write_done", op=op, applied=len(confirmed), unresolved=len(unresolved), skipped=len(results) or None)
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed, unresolved=unresolved,
                           unresolved_keys=[row["key"] for row in unresolved], results=results, skipped=len(results))


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    rows, pro_required = playback_rows(adapter)
    current = points_index(rows)
    payloads: list[tuple[str, dict[str, Any]]] = []
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    for item in items:
        key = canonical_key(item)
        source_ts = as_epoch(item.get("progress_at") or item.get("updated_at"))
        if source_ts is None:
            results.append({"status": "skipped", "reason": "missing_source_timestamp", "canonical_key": key})
            continue
        if _unchanged(item, current.get(key)):
            results.append({"status": "skipped", "reason": "progress_unchanged", "canonical_key": key})
            continue
        if pro_required:
            unresolved.append({"key": key, "reason": "bingebase_pro_required"})
            continue
        try:
            payloads.append((key, _point_payload(item, source_ts)))
        except BingeBaseSyncError as exc:
            unresolved.append({"key": key, "reason": reason_code(exc.reason) if exc.reason != "invalid_progress" else "invalid_progress"})
    if dry_run or not payloads:
        return with_skipped_keys(build_op_result(ok=not unresolved, count=len(payloads) if dry_run else 0, unresolved=unresolved,
                                                 unresolved_keys=[row["key"] for row in unresolved], results=results,
                                                 skipped=len(results), dry_run=dry_run or None), dry_run=dry_run)
    confirmed: list[str] = []
    _answers(post_items(adapter, PLAYBACK_PATH, payloads, "progress"), confirmed, unresolved, results, op="add")
    forget_playback(adapter)
    return with_skipped_keys(_result("add", confirmed, unresolved, results))


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    rows, _ = playback_rows(adapter)
    current = points_index(rows)
    payloads: list[tuple[str, dict[str, Any]]] = []
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    for item in items:
        key = canonical_key(item)
        target = current.get(key)
        if target is None:
            confirmed.append(key)
            continue
        playback_id = str(target.get("_bingebase_playback_id") or "")
        if playback_id:
            payloads.append((key, {"playback_id": playback_id}))
            continue
        try:
            payloads.append((key, target_payload(target, kinds=("movie", "episode"))))
        except BingeBaseSyncError as exc:
            unresolved.append({"key": key, "reason": reason_code(exc.reason)})
    if dry_run or not payloads:
        return build_op_result(ok=not unresolved, count=len(payloads) if dry_run else len(confirmed),
                               confirmed_keys=None if dry_run else confirmed, unresolved=unresolved,
                               unresolved_keys=[row["key"] for row in unresolved], dry_run=dry_run or None)
    results: list[dict[str, Any]] = []
    _answers(post_items(adapter, f"{PLAYBACK_PATH}/remove", payloads, "progress"), confirmed, unresolved, results, op="remove")
    forget_playback(adapter)
    return _result("remove", confirmed, unresolved, results)
