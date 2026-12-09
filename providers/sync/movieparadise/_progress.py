# providers/sync/movieparadise/_progress.py
# CrossWatch - Movie Paradise resume points from the change feed copy and Premium resume point writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import threading
import time
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

from cw_platform import movieparadise_http as mp_http
from cw_platform.id_map import canonical_key
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result, with_skipped_keys
from providers.sync._progress_policy import as_epoch

from ._common import (
    PROVIDER, MovieParadiseSyncError, add_index_item, body_of, child_item, feed_lock, feed_snapshot, int_value, item_reason,
    media_ids, media_item, post_items, reason_code, target_payload, title_ref, titles,
)
from . import _common
from ._history import _is_claimed, _plays_for, _state_for, _title_lookup

UNKNOWN_RUNTIME_MS = 3 * 3600 * 1000
POSITION_TOLERANCE_MS = 1000
REFUSAL_MEMORY = 5000
SKIP_REASONS = ("finished", "newer_position", "dropped", "cleared", "before_connect")
REMEMBERED = ("finished", "newer_position", "cleared", "before_connect")
EPISODE_NAME_TTL_S = 12 * 3600
EPISODE_NAME_SEASONS = 256
EPISODE_NAME_RETRY_S = 300
_EPISODE_NAMES: OrderedDict[tuple[str, int], tuple[float, dict[int, str]]] = OrderedDict()
_EPISODE_NAMES_LOCK = threading.Lock()
_EPISODE_NAMES_PAUSE = {"until": 0.0}


def point_item(media: Mapping[str, Any], point: Mapping[str, Any]) -> dict[str, Any] | None:
    kind = point.get("type")
    if kind == "movie":
        item = media_item(media)
        return item if item["type"] == "movie" else None
    episode = point.get("episode")
    if kind != "episode" or not isinstance(episode, Mapping):
        return None
    return child_item(media, "episode", int_value(episode.get("season")), int_value(episode.get("number")), episode.get("ids"))


def point_percent(point: Mapping[str, Any]) -> float | None:
    value = point.get("progress")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 100:
        return float(value)
    position, duration = int_value(point.get("position_ms")), int_value(point.get("duration_ms"))
    return round(position * 100 / duration, 1) if duration > 0 and position >= 0 else None


def points_index(store: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for media, state in titles(store):
        for point in state.get("playback") or []:
            if not isinstance(point, Mapping):
                continue
            item = point_item(media, point)
            percent = point_percent(point)
            if item is None or percent is None or not 0 < percent < 100:
                continue
            position, duration = int_value(point.get("position_ms")), int_value(point.get("duration_ms"))
            if position > 0:
                item["progress_ms"] = position
            if duration > 0:
                item["duration_ms"] = duration
            item.update(progress_percent=percent, progress_at=point.get("event_at"),
                        _movieparadise_paused_at=point.get("event_at"), _movieparadise_position_ms=max(position, 0))
            if point.get("id"):
                item["_movieparadise_point_id"] = str(point["id"])
            if point.get("source"):
                item["_movieparadise_source"] = str(point["source"])
            previous = out.get(canonical_key(item))
            if previous is None:
                add_index_item(out, "progress", item)
            elif (as_epoch(item["progress_at"]) or 0) > (as_epoch(previous.get("progress_at")) or 0):
                out[canonical_key(item)] = item
    return out


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    out = points_index(feed_snapshot(adapter, force=force))
    log(PROVIDER, "progress", "info", "index_done", count=len(out))
    return out


def _tokens(item: Mapping[str, Any]) -> set[str]:
    ids = media_ids(item.get("ids"))
    if item.get("type") == "movie":
        return {f"movie:{source}:{value}" for source, value in ids.items()}
    show = media_ids(item.get("show_ids"))
    out = {f"episode:{source}:{value}" for source, value in ids.items() if show.get(source) != value}
    season, number = int_value(item.get("season")), int_value(item.get("episode"))
    if season >= 0 and number >= 0:
        out |= {f"show:{source}:{value}:{season}:{number}" for source, value in show.items()}
    return out


def _matcher(current: Mapping[str, dict[str, Any]]) -> Any:
    by_token: dict[str, dict[str, Any]] = {}
    for item in current.values():
        for token in _tokens(item):
            by_token.setdefault(token, item)

    def match(item: Mapping[str, Any]) -> dict[str, Any] | None:
        hit = current.get(canonical_key(item))
        if hit is not None:
            return hit
        return next((by_token[token] for token in sorted(_tokens(item)) if token in by_token), None)

    return match


def _runtime_ms(adapter: Any, item: Mapping[str, Any]) -> int:
    cache: dict[str, Any] = adapter.__dict__.setdefault("_movieparadise_runtimes", {})
    try:
        if item.get("type") == "movie":
            ref = title_ref(item.get("ids"), "movie", item.get("_movieparadise_media_id"))
            if ref not in cache:
                body = body_of(_common.request(adapter, "GET", f"/v1/titles/{quote(ref, safe=':')}"))
                media = body.get("media") if isinstance(body, Mapping) and isinstance(body.get("media"), Mapping) else body
                cache[ref] = int_value((media or {}).get("runtime"), 0) if isinstance(media, Mapping) else 0
            return cache[ref] * 60000
        ref = title_ref(item.get("show_ids"), "show", item.get("_movieparadise_media_id"))
        season, number = int_value(item.get("season")), int_value(item.get("episode"))
        key = f"{ref}#{season}"
        if key not in cache:
            body = body_of(_common.request(adapter, "GET", f"/v1/titles/{quote(ref, safe=':')}/episodes", params={"season": season}))
            rows = body.get("items") if isinstance(body, Mapping) else None
            cache[key] = {int_value(row.get("number")): int_value(row.get("runtime"), 0)
                          for row in rows or [] if isinstance(row, Mapping)}
        return cache[key].get(number, 0) * 60000
    except MovieParadiseSyncError as exc:
        if exc.reason == "rate_limited" or exc.status_code in (429, 503) or exc.reason == "request_failed":
            raise
        log(PROVIDER, "progress", "debug", "runtime_lookup_failed", reason=exc.reason)
        return 0


def episode_name(adapter: Any, item: Mapping[str, Any]) -> str:
    if item.get("type") != "episode":
        return ""
    try:
        ref = title_ref(item.get("show_ids"), "show", item.get("_movieparadise_media_id"))
    except MovieParadiseSyncError:
        return ""
    key = (ref, int_value(item.get("season")))
    now = time.time()
    with _EPISODE_NAMES_LOCK:
        hit = _EPISODE_NAMES.get(key)
        paused = now < _EPISODE_NAMES_PAUSE["until"]
    if hit is None or now - hit[0] > EPISODE_NAME_TTL_S:
        if paused:
            return ""
        try:
            body = body_of(_common.request(adapter, "GET", f"/v1/titles/{quote(ref, safe=':')}/episodes", params={"season": key[1]}))
            rows = body.get("items") if isinstance(body, Mapping) else None
            names = {int_value(row.get("number")): str(row.get("name") or "").strip() for row in rows or [] if isinstance(row, Mapping)}
            hit = (now, names)
        except MovieParadiseSyncError as exc:
            log(PROVIDER, "progress", "debug", "episode_names_failed", reason=exc.reason)
            hit = (now - EPISODE_NAME_TTL_S + EPISODE_NAME_RETRY_S, {})
            if exc.reason in ("rate_limited", "request_failed") or exc.status_code in (429, 503):
                with _EPISODE_NAMES_LOCK:
                    _EPISODE_NAMES_PAUSE["until"] = now + EPISODE_NAME_RETRY_S
        with _EPISODE_NAMES_LOCK:
            _EPISODE_NAMES[key] = hit
            _EPISODE_NAMES.move_to_end(key)
            while len(_EPISODE_NAMES) > EPISODE_NAME_SEASONS:
                _EPISODE_NAMES.popitem(last=False)
    return hit[1].get(int_value(item.get("episode")), "")


def _percent(item: Mapping[str, Any]) -> float | None:
    percent = item.get("progress_percent")
    if not isinstance(percent, (int, float)) or isinstance(percent, bool) or not 0 < percent < 100:
        return None
    return float(percent)


def _position(adapter: Any, item: Mapping[str, Any], target: Mapping[str, Any] | None, *, lookup: bool) -> tuple[int, int]:
    duration = int_value(item.get("duration_ms"), 0) or int_value((target or {}).get("duration_ms"), 0)
    position = int_value(item.get("progress_ms"), 0)
    if position > 0:
        return position, duration
    percent = _percent(item)
    if percent is None:
        return 0, duration
    duration = duration or (_runtime_ms(adapter, item) if lookup else 0)
    return (round(duration * percent / 100), duration) if duration > 0 else (0, 0)


def free_account(adapter: Any) -> bool:
    key = _common.account_key(adapter)
    limits = mp_http.quota(key).get("limits")
    if not isinstance(limits, Mapping):
        try:
            mp_http.record_capabilities(key, body_of(_common.request(adapter, "GET", "/v1/capabilities")))
        except MovieParadiseSyncError as exc:
            log(PROVIDER, "progress", "debug", "capabilities_failed", reason=exc.reason)
            return False
        limits = mp_http.quota(key).get("limits")
    return isinstance(limits, Mapping) and limits.get("tier") == "free"


def _last_play(state: Mapping[str, Any] | None, item: Mapping[str, Any]) -> float | None:
    if state is None:
        return None
    if item.get("type") == "episode" and _is_claimed(state, item):
        return float("inf")
    stamps = [as_epoch(play.get("watched_at")) for play in _plays_for(state, item)]
    return max((stamp for stamp in stamps if stamp is not None), default=None)


def _newest_point(state: Mapping[str, Any] | None) -> float | None:
    stamps = [as_epoch(point.get("event_at")) for point in (state or {}).get("playback") or [] if isinstance(point, Mapping)]
    return max((stamp for stamp in stamps if stamp is not None), default=None)


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _dropped(state: Mapping[str, Any] | None) -> bool:
    library = (state or {}).get("library")
    return isinstance(library, Mapping) and library.get("status") == "dropped"


def _memory_path(adapter: Any) -> Path:
    return _common.feed_path(adapter).with_suffix(".refused.json")


def _refusals(adapter: Any) -> dict[str, list[Any]]:
    try:
        data = json.loads(_memory_path(adapter).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    return {key: value for key, value in data.items() if isinstance(value, list) and len(value) == 2
            and isinstance(value[0], (int, float)) and value[1] in REMEMBERED}


def _remember(adapter: Any, refused: Mapping[str, tuple[float, str]]) -> None:
    if not refused:
        return
    with feed_lock(adapter):
        memory = _refusals(adapter)
        for key, (stamp, reason) in refused.items():
            if stamp >= memory.get(key, [0, ""])[0]:
                memory[key] = [stamp, reason]
        kept = sorted(memory.items(), key=lambda pair: pair[1][0])[-REFUSAL_MEMORY:]
        _common._save_store(_memory_path(adapter), dict(kept))


def _answer_rows(answers: Mapping[str, Mapping[str, Any]], confirmed: list[str], unresolved: list[dict[str, Any]],
                 results: list[dict[str, Any]]) -> dict[str, str]:
    refused: dict[str, str] = {}
    for key, answer in answers.items():
        reason = str(answer.get("reason") or "")
        if answer.get("status") in ("ok", "already"):
            confirmed.append(key)
        elif answer.get("status") == "conflict" and reason in SKIP_REASONS:
            results.append({"status": "skipped", "reason": f"movieparadise_{reason}", "canonical_key": key})
            refused[key] = reason
        else:
            row = {"key": key, "reason": str(answer.get("cw_reason") or item_reason(answer))}
            if answer.get("message"):
                row["message"] = answer["message"]
            unresolved.append(row)
    return refused


def _result(op: str, confirmed: list[str], unresolved: list[dict[str, Any]], results: list[dict[str, Any]]) -> dict[str, Any]:
    log(PROVIDER, "progress", "info", "write_done", op=op, applied=len(confirmed), unresolved=len(unresolved), skipped=len(results) or None)
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed, unresolved=unresolved,
                           unresolved_keys=[row["key"] for row in unresolved], results=results, skipped=len(results))


def _skip_reason(item: Mapping[str, Any], key: str, source_ts: float, position: int, target: Mapping[str, Any] | None,
                 state: Mapping[str, Any] | None, last_play: float | None, memory: Mapping[str, list[Any]]) -> str:
    if target is not None:
        percent = _percent(item)
        if position > 0 and abs(position - int_value(target.get("progress_ms"), 0)) <= POSITION_TOLERANCE_MS:
            return "progress_unchanged"
        if position <= 0 and percent is not None and abs(percent - float(target.get("progress_percent") or 0)) <= 0.1:
            return "progress_unchanged"
    known = memory.get(key)
    if known is not None and source_ts <= known[0]:
        return f"movieparadise_{known[1]}"
    newest = _newest_point(state)
    if newest is not None and newest >= source_ts:
        return "movieparadise_newer_position"
    if _dropped(state):
        return "movieparadise_dropped"
    if last_play is not None and source_ts <= last_play:
        return "movieparadise_finished"
    return ""


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    store = feed_snapshot(adapter)
    match, lookup = _matcher(points_index(store)), _title_lookup(store)
    memory = _refusals(adapter)
    free = free_account(adapter)
    rows: list[tuple[str, dict[str, Any]]] = []
    stamps: dict[str, float] = {}
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    now = time.time()
    for item in items:
        key = canonical_key(item)
        if item.get("type") not in ("movie", "episode"):
            unresolved.append({"key": key, "reason": "unsupported_type"})
            continue
        source_ts = as_epoch(item.get("progress_at") or item.get("updated_at"))
        if source_ts is None:
            results.append({"status": "skipped", "reason": "missing_source_timestamp", "canonical_key": key})
            continue
        target = match(item)
        state = _state_for(lookup, item)
        position, duration = _position(adapter, item, target, lookup=False)
        last_play = _last_play(state, item)
        skip = _skip_reason(item, key, source_ts, position, target, state, last_play, memory)
        if skip:
            results.append({"status": "skipped", "reason": skip, "canonical_key": key})
            continue
        if free:
            unresolved.append({"key": key, "reason": "movieparadise_premium_required"})
            continue
        if position <= 0:
            position, duration = _position(adapter, item, target, lookup=True)
        if last_play is not None and source_ts <= last_play + (duration or UNKNOWN_RUNTIME_MS) / 1000:
            results.append({"status": "skipped", "reason": "movieparadise_finished", "canonical_key": key})
            continue
        if not 0 < position < (duration or position + 1):
            unresolved.append({"key": key, "reason": "invalid_progress" if duration else "missing_duration"})
            continue
        try:
            payload = target_payload(item, kinds=("movie", "episode"))
        except MovieParadiseSyncError as exc:
            unresolved.append({"key": key, "reason": reason_code(exc.reason)})
            continue
        stamps[key] = min(source_ts, now)
        payload.update(position_ms=position, paused_at=_iso(stamps[key]))
        rows.append((key, payload))
    if dry_run or not rows:
        return with_skipped_keys(build_op_result(ok=not unresolved, count=len(rows) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[row["key"] for row in unresolved], results=results,
                               skipped=len(results), dry_run=dry_run or None), dry_run=dry_run)
    confirmed: list[str] = []
    refused = _answer_rows(post_items(adapter, "/v1/sync/playback", rows, "progress"), confirmed, unresolved, results)
    _remember(adapter, {key: (stamps[key], reason) for key, reason in refused.items() if reason in REMEMBERED})
    return with_skipped_keys(_result("add", confirmed, unresolved, results))


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    match = _matcher(points_index(feed_snapshot(adapter)))
    rows: list[tuple[str, dict[str, Any]]] = []
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    for item in items:
        key = canonical_key(item)
        target = match(item)
        if target is None:
            confirmed.append(key)
            continue
        try:
            payload = target_payload(target, kinds=("movie", "episode"))
        except MovieParadiseSyncError as exc:
            unresolved.append({"key": key, "reason": reason_code(exc.reason)})
            continue
        payload.update(position_ms=int_value(target.get("_movieparadise_position_ms"), 0),
                       paused_at=target.get("_movieparadise_paused_at"))
        rows.append((key, payload))
    if dry_run or not rows:
        return build_op_result(ok=not unresolved, count=len(rows) if dry_run else len(confirmed),
                               confirmed_keys=None if dry_run else confirmed, unresolved=unresolved,
                               unresolved_keys=[row["key"] for row in unresolved], dry_run=dry_run or None)
    results: list[dict[str, Any]] = []
    _answer_rows(post_items(adapter, "/v1/sync/playback/remove", rows, "progress"), confirmed, unresolved, results)
    return _result("remove", confirmed, unresolved, results)
