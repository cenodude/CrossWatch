# providers/sync/nuvio/_progress.py
# CrossWatch Nuvio progress functions
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.interactive_reads import accepted_result, replaying, replace_retained

import re
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from cw_platform.id_map import minimal as id_minimal

from providers.sync._log import log as cw_log
from providers.sync._progress_policy import decide_progress_write, progress_materially_equal, select_progress_record
from providers.sync._tmdb_lookup import TmdbLookupUnavailable, tmdb_id_for, tmdb_runtime
from providers.sync.stremio._common import read_progress

from ._common import (
    NuvioAuthError,
    NuvioProfileUnavailable,
    NuvioTokenRefreshError,
    canonical_item_key,
    enrich_external_ids,
    epoch_ms,
    ids_for_content_id,
    iso_from_epoch_ms,
    make_item,
    metadata_title_for_content_id,
    payload_item_key,
    positive_int,
    progress_key,
    pull_watch_progress_rows,
    resolve_content_id_for_item,
    resolve_episode,
    rpc,
    selected_profile_id,
    to_int,
    unresolved_result_keys,
)

MAX_SIGNED_64_BIT_INT = (2**63) - 1
WATCHED_FROM_PERCENT = 90


def _info(event: str, **fields: Any) -> None:
    cw_log("NUVIO", "progress", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("NUVIO", "progress", "warn", event, **fields)


def _progress_percent(position: int, duration: int) -> float | None:
    if position < 0 or duration <= 0:
        return None
    return round((float(position) / float(duration)) * 100.0, 3)


def _progress_ms(item: Mapping[str, Any]) -> int | None:
    for key in ("progress_ms", "progressMs", "position", "position_ms", "positionMs", "viewOffset", "progress"):
        number = to_int(item.get(key))
        if number is not None:
            return number
    return None


def _duration_ms(item: Mapping[str, Any]) -> int | None:
    for key in ("duration_ms", "durationMs", "duration", "runtime_ms", "runtimeMs"):
        number = positive_int(item.get(key))
        if number is not None:
            return number
    return None


def _duration_ms_for_write(item: Mapping[str, Any]) -> tuple[int | None, str | None]:
    duration = _duration_ms(item)
    if duration is None:
        return None, "nuvio_duration_missing"
    if duration > MAX_SIGNED_64_BIT_INT:
        return None, "nuvio_duration_invalid"
    return duration, None


def _progress_percent_value(item: Mapping[str, Any]) -> float | None:
    for key in ("progress_percent", "progressPercent", "percent", "position_percent", "resume_percent"):
        try:
            value = item.get(key)
            if value is None or isinstance(value, bool):
                continue
            percent = float(value)
            if percent == percent:
                return max(0.0, min(100.0, percent))
        except Exception:
            continue
    return None


def _progress_ms_for_write(item: Mapping[str, Any], duration_ms: int | None) -> int | None:
    position = _progress_ms(item)
    if position is not None:
        return position
    percent = _progress_percent_value(item)
    if percent is None or duration_ms is None or duration_ms <= 0:
        return None
    return int(round((percent / 100.0) * float(duration_ms)))


def _is_episode_code(value: Any) -> bool:
    return bool(re.fullmatch(r"S\d{1,3}E\d{1,4}", str(value or "").strip(), re.I))


def _item_from_row(adapter: Any, row: Mapping[str, Any]) -> tuple[str | None, dict[str, Any] | None, str | None]:
    ctype = str(row.get("content_type") or "").strip().lower()
    title = str(row.get("title") or row.get("name") or "").strip()
    if ctype in {"series", "show"} and (not title or _is_episode_code(title)):
        title = metadata_title_for_content_id(adapter, row.get("content_id"), "tv")
    base = make_item(
        content_id=row.get("content_id"),
        content_type=ctype,
        season=row.get("season"),
        episode=row.get("episode"),
        title=title,
        year=row.get("year"),
    )
    position = to_int(row.get("position"))
    duration = positive_int(row.get("duration"))
    last_watched = epoch_ms(row.get("last_watched"))
    progress_at = iso_from_epoch_ms(last_watched)
    video_id = str(row.get("video_id") or "").strip()
    content_id = str(row.get("content_id") or "").strip()
    if not base or position is None or position < 0 or duration is None or last_watched is None or progress_at is None or not video_id:
        return None, None, "nuvio_progress_invalid"

    item = dict(base)
    item.update(
        {
            "progress_ms": int(position),
            "duration_ms": int(duration),
            "progress_at": progress_at,
            "progress_percent": _progress_percent(int(position), int(duration)),
            "progress_key": str(row.get("progress_key") or progress_key(item) or "").strip(),
            "_nuvio_content_id": content_id,
            "_nuvio_video_id": video_id,
            "_nuvio_profile_id": row.get("profile_id"),
            "_nuvio_last_watched": int(last_watched),
        }
    )
    item = enrich_external_ids(adapter, item, entity="tv" if ctype in {"series", "show"} else "movie")
    key = canonical_item_key(item)
    if not key or key == "unknown:":
        return None, None, "nuvio_id_missing"
    return key, item, None


def build_index(adapter: Any, *, reporting: bool = False) -> dict[str, dict[str, Any]]:
    rows = pull_watch_progress_rows(adapter)
    out: dict[str, dict[str, Any]] = {}
    skipped = 0
    tick = read_progress(adapter, "progress", len(rows), enabled=reporting)
    for done, row in enumerate(rows):
        tick(done)
        key, item, reason = _item_from_row(adapter, row)
        if not key or not item:
            if reason:
                skipped += 1
                _warn("row_skipped", reason=reason)
            continue
        chosen, _action = select_progress_record(out.get(key), item)
        out[key] = chosen
    tick(len(rows))
    _info("index_done", count=len(out), rows=len(rows), skipped=skipped)
    return out


def sync_index(adapter: Any) -> dict[str, dict[str, Any]]:
    from ._history import add_tmdb_ids

    index = build_index(adapter, reporting=True)
    add_tmdb_ids(adapter, index.values(), lambda _done: None, 0)
    out: dict[str, dict[str, Any]] = {}
    for item in index.values():
        key = canonical_item_key(item)
        out[key], _action = select_progress_record(out.get(key), item)
    return out


def _payload_for_item(adapter: Any, item: Mapping[str, Any], current_rows: Any = None) -> tuple[dict[str, Any] | None, str | None]:
    it = dict(item or {})
    mini = id_minimal(it)
    typ = str(mini.get("type") or it.get("type") or "").strip().lower()
    content_id = resolve_content_id_for_item(adapter, it)
    if not content_id:
        return None, "nuvio_id_missing"

    duration, reason = _duration_ms_for_write(mini) if isinstance(mini, Mapping) else (None, None)
    if duration is None and reason != "nuvio_duration_invalid":
        duration, reason = _duration_ms_for_write(it)
    if duration is None:
        return None, reason or "nuvio_duration_missing"

    position = _progress_ms_for_write(mini, duration) if isinstance(mini, Mapping) else None
    if position is None:
        position = _progress_ms_for_write(it, duration)
    if position is None or position < 0:
        mini_percent = _progress_percent_value(mini) if isinstance(mini, Mapping) else None
        return None, "nuvio_duration_missing" if mini_percent is not None or _progress_percent_value(it) is not None else "nuvio_progress_invalid"

    last_watched = epoch_ms(mini.get("progress_at") if isinstance(mini, Mapping) else None)
    if last_watched is None:
        last_watched = epoch_ms(it.get("progress_at") or it.get("last_watched") or it.get("lastViewedAt") or it.get("last_played"))
    if last_watched is None:
        return None, "nuvio_progress_invalid"

    if typ in {"episode", "episodes"}:
        resolved = resolve_episode(adapter, it, current_rows=current_rows)
        if not resolved.ok:
            return None, resolved.reason
        return {
            "content_id": resolved.content_id,
            "content_type": "series",
            "video_id": resolved.video_id,
            "season": resolved.destination_season,
            "episode": resolved.destination_episode,
            "position": int(position),
            "duration": int(duration),
            "last_watched": int(last_watched),
        }, None

    if typ not in {"movie", "movies"}:
        return None, "nuvio_id_missing"

    return {
        "content_id": content_id,
        "content_type": "movie",
        "video_id": content_id,
        "season": None,
        "episode": None,
        "position": int(position),
        "duration": int(duration),
        "last_watched": int(last_watched),
    }, None


def _with_runtime(adapter: Any, item: Mapping[str, Any], runtime: Callable[..., int | None], current: Mapping[str, Mapping[str, Any]]) -> dict[str, Any] | None:
    mini = id_minimal(item)
    episode = str(mini.get("type") or item.get("type") or "").strip().lower() in {"episode", "episodes"}
    entity = "tv" if episode else "movie"
    content_id = resolve_content_id_for_item(adapter, item)
    season, number = (mini.get("season"), mini.get("episode")) if episode else (None, None)
    place = {"content_id": content_id, "content_type": "series" if episode else "movie", "season": season, "episode": number}
    held = current.get(payload_item_key(place)) or current.get(canonical_item_key(item)) or {}
    duration = positive_int(held.get("duration_ms"))
    if duration is None:
        try:
            duration = runtime(entity, tmdb_id_for(adapter, ids_for_content_id(content_id), entity), season, number)
        except TmdbLookupUnavailable:
            return None
    position = _progress_ms_for_write(item, duration)
    if duration is None or position is None or position * 100 >= duration * WATCHED_FROM_PERCENT:
        return None
    return {**item, "duration_ms": duration}


def _unresolved(item: Mapping[str, Any], reason: str, key: str | None = None) -> dict[str, Any]:
    out = {"status": "unresolved", "reason": reason, "item": id_minimal(item)}
    if key:
        out["key"] = key
        out["canonical_key"] = key
    return out


def _confirmed_after_write(after: Mapping[str, Mapping[str, Any]], key: str, payload: Mapping[str, Any]) -> bool:
    row = after.get(key)
    return bool(
        isinstance(row, Mapping)
        and progress_materially_equal(payload.get("position"), payload.get("duration"), row.get("progress_ms"), row.get("duration_ms"))
        and (epoch_ms(row.get("progress_at")) or 0) >= (epoch_ms(payload.get("last_watched")) or 0)
    )


def _result(ok: bool, count: int, attempted: int, confirmed: list[str], unresolved: list[dict[str, Any]], results: list[dict[str, Any]], skipped: int, **extra: Any) -> dict[str, Any]:
    out = {
        "ok": bool(ok),
        "count": int(count),
        "attempted": int(attempted),
        "confirmed_keys": list(dict.fromkeys(k for k in confirmed if k)),
        "unresolved": unresolved,
        "unresolved_keys": unresolved_result_keys(unresolved),
        "results": results,
        "skipped": int(skipped),
        "errors": sum(1 for u in unresolved if str(u.get("status") or "") == "failed"),
    }
    out.update(extra)
    return out


def _write_failed_items(pending_items: list[dict[str, Any]], keys: list[str]) -> list[dict[str, Any]]:
    return [
        {"status": "failed", "reason": "nuvio_progress_write_failed", "item": id_minimal(item), "key": key, "canonical_key": key}
        for item, key in zip(pending_items, keys)
    ]


def _push_progress_entries(
    adapter: Any,
    entries: list[dict[str, Any]],
    keys: list[str],
    pending_items: list[dict[str, Any]],
    *,
    profile_id: int,
) -> list[dict[str, Any]]:
    if not entries:
        return []
    try:
        rpc(adapter, "sync_push_watch_progress", {"p_profile_id": profile_id, "p_entries": entries})
        return []
    except (NuvioAuthError, NuvioProfileUnavailable, NuvioTokenRefreshError):
        return _write_failed_items(pending_items, keys)
    except Exception:
        if len(entries) == 1:
            return _write_failed_items(pending_items, keys)
        mid = len(entries) // 2
        left = _push_progress_entries(adapter, entries[:mid], keys[:mid], pending_items[:mid], profile_id=profile_id)
        right = _push_progress_entries(adapter, entries[mid:], keys[mid:], pending_items[mid:], profile_id=profile_id)
        return left + right


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    src = [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]
    rows = pull_watch_progress_rows(adapter)
    current: dict[str, dict[str, Any]] = {}
    for row in rows:
        key, item, _reason = _item_from_row(adapter, row)
        if key and item:
            current[key] = item

    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    entries: list[dict[str, Any]] = []
    keys: list[str] = []
    verify_keys: list[str] = []
    pending_items: list[dict[str, Any]] = []
    skipped_keys: list[str] = []
    presence_confirmed_keys: list[str] = []
    confirmed_destinations: dict[str, dict[str, Any]] = {}
    skipped = 0
    runtime = tmdb_runtime(adapter)

    for item in src:
        key = canonical_item_key(item)
        payload, reason = _payload_for_item(adapter, item, current_rows=rows)
        if reason == "nuvio_duration_missing" and (filled := _with_runtime(adapter, item, runtime, current)) is not None:
            payload, reason = _payload_for_item(adapter, filled, current_rows=rows)
        if payload is None:
            entry = _unresolved(item, reason or "nuvio_progress_invalid", key)
            unresolved.append(entry)
            results.append(entry)
            continue
        verify_key = payload_item_key(payload) or key
        target = current.get(verify_key) or current.get(key)
        decision = decide_progress_write(
            active_session=False,
            source_timestamp=payload.get("last_watched"),
            target_timestamp=(target or {}).get("progress_at") if isinstance(target, Mapping) else None,
            source_progress_ms=payload.get("position"),
            source_duration_ms=payload.get("duration"),
            target_progress_ms=(target or {}).get("progress_ms") if isinstance(target, Mapping) else None,
            target_duration_ms=(target or {}).get("duration_ms") if isinstance(target, Mapping) else None,
            target_watched=False,
            same_origin=False,
            replay_enabled=True,
        )
        if not decision.apply:
            dest_key = verify_key if verify_key in current else key
            skipped += 1
            skipped_keys.append(key)
            if isinstance(target, Mapping):
                presence_confirmed_keys.append(key)
                confirmed_destinations[key] = {"key": dest_key, "item": dict(target), "status": "existing"}
            results.append({"status": "skipped", "reason": decision.reason, "item": id_minimal(item), "canonical_key": key})
            continue
        entries.append(payload)
        keys.append(key)
        verify_keys.append(verify_key)
        pending_items.append(item)
        results.append({"status": "pending" if not dry_run else "dry_run", "item": id_minimal(item), "canonical_key": key})

    if dry_run:
        return _result(
            len(unresolved) == 0,
            len(entries),
            len(entries),
            [],
            unresolved,
            results,
            skipped,
            skipped_keys=skipped_keys,
            presence_confirmed_keys=presence_confirmed_keys,
            confirmed_destinations=confirmed_destinations,
            dry_run=True,
        )

    write_failures: list[dict[str, Any]] = []
    if entries:
        write_failures = _push_progress_entries(adapter, entries, keys, pending_items, profile_id=selected_profile_id(adapter))
        unresolved.extend(write_failures)

    failed_keys = {str(row.get("key") or row.get("canonical_key") or "") for row in write_failures if isinstance(row, Mapping)}
    if replaying():
        accepted = []
        retained = {payload_item_key(row): dict(row) for row in rows}
        for key, verify_key, payload in zip(keys, verify_keys, entries):
            if key not in failed_keys:
                accepted.append(key)
                retained[verify_key] = dict(payload)
        replace_retained(pull_watch_progress_rows, list(retained.values()))
        return accepted_result(_result(not unresolved, len(accepted), len(entries), accepted, unresolved, results, skipped,
                                       skipped_keys=skipped_keys, presence_confirmed_keys=presence_confirmed_keys,
                                       confirmed_destinations=confirmed_destinations), accepted)

    after = build_index(adapter) if entries and len(write_failures) < len(entries) else current
    confirmed: list[str] = []
    for item, key, verify_key, payload in zip(pending_items, keys, verify_keys, entries):
        if key in failed_keys:
            continue
        if _confirmed_after_write(after, verify_key, payload):
            confirmed.append(key)
            confirmed_destinations[key] = {"key": verify_key, "item": dict(after.get(verify_key) or {}), "status": "added"}
        else:
            unresolved.append({"status": "failed", "reason": "nuvio_progress_verification_failed", "key": key, "canonical_key": key, "item": dict(after.get(verify_key) or id_minimal(item))})

    ok = len(unresolved) == 0
    _info("write_done", op="add", ok=ok, attempted=len(entries), confirmed=len(confirmed), skipped=skipped, unresolved=len(unresolved))
    return _result(
        ok,
        len(confirmed),
        len(entries),
        confirmed,
        unresolved,
        results,
        skipped,
        skipped_keys=skipped_keys,
        presence_confirmed_keys=presence_confirmed_keys,
        confirmed_destinations=confirmed_destinations,
    )


def _remote_key_for_item(adapter: Any, current: Mapping[str, Mapping[str, Any]], item: Mapping[str, Any]) -> tuple[str | None, str | None, str | None]:
    item_key = canonical_item_key(item)
    content_id = resolve_content_id_for_item(adapter, item)
    resolved_item = make_item(
        content_id=content_id,
        content_type="series" if str(item.get("type") or "").strip().lower() in {"episode", "episodes", "show", "series", "tv"} else "movie",
        season=item.get("season"),
        episode=item.get("episode"),
    ) if content_id else None
    verify_key = canonical_item_key(resolved_item or {}) or item_key
    row = current.get(verify_key) or current.get(item_key)
    if isinstance(row, Mapping):
        remote = progress_key(row)
        if remote:
            return remote, item_key, verify_key
    remote = progress_key(item)
    return remote, item_key, verify_key


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    src = [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]
    current = build_index(adapter)
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    remote_keys: list[str] = []
    item_keys: list[str] = []
    verify_keys: list[str] = []
    pending_items: list[dict[str, Any]] = []
    skipped = 0

    for item in src:
        remote_key, item_key, verify_key = _remote_key_for_item(adapter, current, item)
        if not remote_key:
            entry = _unresolved(item, "nuvio_video_id_missing", item_key)
            unresolved.append(entry)
            results.append(entry)
            continue
        if verify_key and verify_key not in current:
            skipped += 1
            results.append({"status": "skipped", "reason": "already_absent", "item": id_minimal(item), "canonical_key": item_key})
            continue
        remote_keys.append(remote_key)
        item_keys.append(item_key or "")
        verify_keys.append(verify_key or item_key or "")
        pending_items.append(item)
        results.append({"status": "pending" if not dry_run else "dry_run", "item": id_minimal(item), "canonical_key": item_key})

    if dry_run:
        return _result(len(unresolved) == 0, len(remote_keys), len(remote_keys), [], unresolved, results, skipped, dry_run=True)

    delete_failed = False
    if remote_keys:
        try:
            rpc(adapter, "sync_delete_watch_progress", {"p_profile_id": selected_profile_id(adapter), "p_keys": remote_keys})
        except Exception:
            delete_failed = True
            for item, key in zip(pending_items, item_keys):
                unresolved.append({"status": "failed", "reason": "nuvio_progress_delete_failed", "item": id_minimal(item), "key": key, "canonical_key": key})

    if replaying():
        accepted = [] if delete_failed else list(item_keys)
        removed = set() if delete_failed else set(verify_keys)
        retained = [row for row in pull_watch_progress_rows(adapter) if payload_item_key(row) not in removed]
        replace_retained(pull_watch_progress_rows, retained)
        return _result(not unresolved, len(accepted), len(remote_keys), accepted, unresolved, results, skipped)

    after = build_index(adapter) if remote_keys and not delete_failed else current
    confirmed: list[str] = []
    for item, item_key, verify_key in ([] if delete_failed else zip(pending_items, item_keys, verify_keys)):
        if item_key and verify_key not in after:
            confirmed.append(item_key)
        elif item_key:
            unresolved.append({"status": "failed", "reason": "nuvio_progress_verification_failed", "key": item_key, "canonical_key": item_key, "item": dict(after.get(verify_key) or id_minimal(item))})

    ok = len(unresolved) == 0
    _info("write_done", op="remove", ok=ok, attempted=len(remote_keys), confirmed=len(confirmed), skipped=skipped, unresolved=len(unresolved))
    return _result(ok, len(confirmed), len(remote_keys), confirmed, unresolved, results, skipped)
