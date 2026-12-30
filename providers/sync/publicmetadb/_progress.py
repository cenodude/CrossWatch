# /providers/sync/publicmetadb/_progress.py
# PUBLICMETADB Module for progress functions
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Callable, Iterable, Mapping

from cw_platform.id_map import canonical_key, minimal as id_minimal

from .._log import log as cw_log
from .._progress_policy import decide_progress_write, progress_ratio
from .._tmdb_lookup import tmdb_resolver, tmdb_runtime
from ._common import as_int, paged_items, read_json, state_file, tmdb_id_for_item, write_json


WATCHED_FROM_PERCENT = 80


def _dbg(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "progress", "debug", event, **fields)


def _info(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "progress", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "progress", "warn", event, **fields)


def _shadow_path():
    return state_file("publicmetadb_progress.shadow.json")


def _shadow_load() -> dict[str, Any]:
    doc = read_json(_shadow_path())
    if not isinstance(doc.get("items"), dict):
        doc["items"] = {}
    return doc


def _shadow_save(items: Mapping[str, Any]) -> None:
    write_json(_shadow_path(), {"items": dict(items)})


def _show_tmdb_for_item(item: Mapping[str, Any]) -> int | None:
    show_ids_obj = item.get("show_ids")
    show_ids: Mapping[str, Any] = show_ids_obj if isinstance(show_ids_obj, Mapping) else {}
    return as_int(show_ids.get("tmdb")) or tmdb_id_for_item(item)


def _progress_ms(item: Mapping[str, Any]) -> int | None:
    for key in ("progress_ms", "progressMs", "position_ms", "positionMs", "viewOffset"):
        n = as_int(item.get(key))
        if n is not None:
            return n
    return None


def _duration_ms(item: Mapping[str, Any]) -> int | None:
    for key in ("duration_ms", "durationMs", "runtime_ms", "runtimeMs", "duration", "runtime"):
        n = as_int(item.get(key))
        if n is not None and n > 0:
            return n
    return None


def _progress_percent(item: Mapping[str, Any]) -> float | None:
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
    pos_ms = _progress_ms(item) or as_int(item.get("progress"))
    if pos_ms is not None:
        return pos_ms
    percent = _progress_percent(item)
    if percent is None or duration_ms is None or duration_ms <= 0:
        return None
    return int(round((percent / 100.0) * float(duration_ms)))


def _resume_id(item: Mapping[str, Any]) -> str | None:
    rid = str(item.get("_publicmetadb_resume_id") or item.get("resume_id") or item.get("id") or "").strip()
    return rid or None


def _item_key(item: Mapping[str, Any]) -> str:
    return canonical_key(id_minimal(item))


def _to_minimal(row: Mapping[str, Any]) -> dict[str, Any] | None:
    tmdb = tmdb_id_for_item(row)
    if tmdb is None:
        return None

    pos_ms = _progress_ms(row)
    dur_ms = _duration_ms(row)
    if pos_ms is None and dur_ms:
        try:
            pct = float(str(row.get("progress")).strip())
            if pct > 0:
                pos_ms = int((pct / 100.0) * float(dur_ms))
        except Exception:
            pos_ms = None
    if pos_ms is None or pos_ms <= 0:
        return None

    media = str(row.get("media_type") or row.get("type") or "").strip().lower()
    if media in ("tv", "show", "series", "episode"):
        season = as_int(next((v for v in (row.get("season"), row.get("season_number")) if v is not None), None))
        episode = as_int(row.get("episode") or row.get("episode_number"))
        if season is None or episode is None:
            return None
        out: dict[str, Any] = {
            "type": "episode",
            "show_ids": {"tmdb": str(tmdb)},
            "season": season,
            "episode": episode,
            "progress_ms": int(pos_ms),
        }
        title = str(row.get("series_title") or row.get("show_title") or row.get("name") or "").strip()
        if title:
            out["series_title"] = title
    else:
        out = {"type": "movie", "ids": {"tmdb": str(tmdb)}, "progress_ms": int(pos_ms)}
        title = str(row.get("title") or row.get("name") or "").strip()
        if title:
            out["title"] = title
        year = row.get("year")
        if year is not None:
            out["year"] = year

    if dur_ms is not None:
        out["duration_ms"] = int(dur_ms)
        out["progress_percent"] = round(min(100.0, pos_ms / dur_ms * 100.0), 3)

    updated = row.get("updated") or row.get("updated_at") or row.get("progress_at") or row.get("last_played")
    if updated:
        out["progress_at"] = str(updated)

    rid = _resume_id(row)
    mini = id_minimal(out)
    if rid:
        mini["resume_id"] = rid
        mini["_publicmetadb_resume_id"] = rid
    return mini


def _fetch_all_items(adapter: Any) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    out: dict[str, dict[str, Any]] = {}
    remote_ids: dict[str, str] = {}
    per_page = 500

    for row in paged_items(adapter, "/api/external/resume", per_page=per_page, what="progress"):
        mini = _to_minimal(row)
        if not mini:
            continue
        key = _item_key(mini)
        out[key] = mini
        rid = _resume_id(mini) or str(row.get("id") or "").strip()
        if rid:
            remote_ids[key] = rid
    return out, remote_ids


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    items, remote_ids = _fetch_all_items(adapter)
    _shadow_save(remote_ids)
    _info("index_done", count=len(items))
    return items


def _payload_for_item(item: Mapping[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    mini = id_minimal(item)
    dur_ms = _duration_ms(mini) or _duration_ms(item)
    pos_ms = _progress_ms_for_write(mini, dur_ms) or _progress_ms_for_write(item, dur_ms)
    if pos_ms is None:
        return None, "missing_duration" if (_progress_percent(mini) is not None or _progress_percent(item) is not None) else "missing_progress"
    if pos_ms <= 0:
        return None, "zero_progress"
    if dur_ms is None:
        return None, "missing_duration"

    typ = str(mini.get("type") or item.get("type") or "").strip().lower()
    if typ == "episode":
        tmdb = _show_tmdb_for_item(mini) or _show_tmdb_for_item(item)
        season = as_int(mini.get("season") or item.get("season"))
        episode = as_int(mini.get("episode") or item.get("episode"))
        if tmdb is None or season is None or episode is None:
            return None, "missing_show_tmdb_or_episode_numbers"
        return {
            "tmdb_id": int(tmdb),
            "media_type": "tv",
            "season": int(season),
            "episode": int(episode),
            "position_ms": int(pos_ms),
            "runtime_ms": int(dur_ms),
        }, None

    if typ not in ("movie", "movies"):
        return None, "unsupported_progress_type"

    tmdb = tmdb_id_for_item(mini) or tmdb_id_for_item(item)
    if tmdb is None:
        return None, "missing_tmdb_id"
    return {
        "tmdb_id": int(tmdb),
        "media_type": "movie",
        "season": 0,
        "episode": 0,
        "position_ms": int(pos_ms),
        "runtime_ms": int(dur_ms),
    }, None


def _with_runtime(item: Mapping[str, Any], runtime: Callable[..., int | None], target: Mapping[str, Any] | None) -> dict[str, Any] | None:
    mini = id_minimal(item)
    duration = _duration_ms(target or {})
    if duration is None and str(mini.get("type") or item.get("type") or "").strip().lower() == "episode":
        duration = runtime("tv", _show_tmdb_for_item(mini) or _show_tmdb_for_item(item), mini.get("season"), mini.get("episode"))
    elif duration is None:
        duration = runtime("movie", tmdb_id_for_item(mini) or tmdb_id_for_item(item))
    position = _progress_ms_for_write(item, duration)
    if duration is None or position is None or position * 100 >= duration * WATCHED_FROM_PERCENT:
        return None
    return {**item, "duration_ms": duration}


def _held(item: Mapping[str, Any], payload: Mapping[str, Any], target: Mapping[str, Any] | None) -> bool:
    if target is None:
        return False
    position, length, there, there_length = payload["position_ms"], payload["runtime_ms"], target.get("progress_ms"), target.get("duration_ms")
    reason = decide_progress_write(
        active_session=False,
        source_timestamp=item.get("progress_at"),
        target_timestamp=target.get("progress_at"),
        source_progress_ms=position,
        source_duration_ms=length,
        target_progress_ms=there,
        target_duration_ms=there_length,
        target_watched=False,
        same_origin=False,
        replay_enabled=True,
    ).reason
    return reason == "progress_unchanged" or (reason == "target_newer" and (progress_ratio(position, length) or 0) < (progress_ratio(there, there_length) or 0))


RESUME_BATCH_MAX = 50


def _batch(adapter: Any, payloads: list[dict[str, Any]]) -> tuple[list[Mapping[str, Any]] | None, bool, int]:
    r = adapter.client.post("/api/external/resume/batch", json={"items": payloads})
    data = adapter.client.safe_json(r) if 200 <= r.status_code < 300 else None
    results = data.get("results") if isinstance(data, Mapping) else None
    if not isinstance(results, list) or len(results) != len(payloads) or not all(isinstance(row, Mapping) for row in results):
        refused = 400 <= r.status_code < 500 and r.status_code != 408
        _warn("batch_failed", status=r.status_code, refused=refused, body=(r.text or "")[:200])
        return None, refused, int(r.status_code)
    return results, False, int(r.status_code)


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items_list = list(items or [])
    shadow = _shadow_load()
    remote_ids: dict[str, str] = dict(shadow.get("items") or {})
    unresolved: list[dict[str, Any]] = []
    ok = 0

    resolve = tmdb_resolver(adapter)
    runtime = tmdb_runtime(adapter)
    held: dict[str, dict[str, Any]] | None = None
    unreadable = False
    skipped: list[str] = []
    pending: list[tuple[dict[str, Any], str, dict[str, Any]]] = []
    for raw in items_list:
        it = raw if _payload_for_item(raw)[0] is not None else resolve(raw)
        payload, hint = _payload_for_item(it)
        key = _item_key(id_minimal(it))
        if hint == "missing_duration":
            if held is None and not unreadable:
                try:
                    held = _fetch_all_items(adapter)[0]
                except Exception as exc:
                    unreadable = True
                    _warn("target_read_failed", error=str(exc)[:200])
            target = (held or {}).get(key)
            if unreadable:
                hint = "target_state_or_write_failed"
            elif (filled := _with_runtime(it, runtime, target)) is not None:
                payload, hint = _payload_for_item(filled)
            if payload is not None and _held(it, payload, target):
                skipped.append(_item_key(id_minimal(raw)))
                continue
        if payload is None:
            unresolved.append({"item": id_minimal(raw), "hint": hint or "unsupported_progress_item"})
            continue
        pending.append((id_minimal(raw), key, payload))

    single: list[tuple[dict[str, Any], str, dict[str, Any]]] = []
    batched = False
    if len(pending) > 1:
        for start in range(0, len(pending), RESUME_BATCH_MAX):
            chunk = pending[start:start + RESUME_BATCH_MAX]
            results, refused, status = _batch(adapter, [payload for _, _, payload in chunk])
            if results is None and refused:
                single.extend(chunk)
                continue
            batched = True
            if results is None:
                unresolved.extend({"item": orig, "hint": f"batch_uncertain:http:{status}"} for orig, _key, _payload in chunk)
                continue
            for (orig, key, _payload), result in zip(chunk, results):
                action = str(result.get("action") or "").strip().lower()
                if action in ("saved", "completed", "ignored"):
                    if action != "saved":
                        remote_ids.pop(key, None)
                    ok += 1
                else:
                    unresolved.append({"item": orig, "hint": f"batch_error:{str(result.get('error') or action or 'unknown')[:80]}"})
    else:
        single = pending

    for orig, key, payload in single:
        r = adapter.client.post("/api/external/resume", json=payload)
        if 200 <= r.status_code < 300:
            data = adapter.client.safe_json(r)
            item = data.get("item") if isinstance(data, Mapping) else None
            action = str(data.get("action") or "").strip().lower() if isinstance(data, Mapping) else ""
            if isinstance(item, Mapping):
                rid = str(item.get("id") or "").strip()
                if rid:
                    remote_ids[key] = rid
            elif action in ("completed", "ignored"):
                remote_ids.pop(key, None)
            ok += 1
        else:
            _warn("write_failed", op="add", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": orig, "hint": f"http:{r.status_code}"})

    if batched:
        try:
            _, remote_ids = _fetch_all_items(adapter)
        except Exception as exc:
            _warn("refresh_failed", error=str(exc)[:200])
    _shadow_save(remote_ids)
    setattr(adapter, "_publicmetadb_progress_skipped_keys", skipped)
    _info("write_done", op="add", applied=ok, unresolved=len(unresolved), skipped=len(skipped), batched=batched)
    return ok, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items_list = list(items or [])
    shadow = _shadow_load()
    remote_ids: dict[str, str] = dict(shadow.get("items") or {})
    if not remote_ids:
        _, remote_ids = _fetch_all_items(adapter)

    unresolved: list[dict[str, Any]] = []
    ok = 0
    for it in items_list:
        mini = id_minimal(it)
        key = _item_key(mini)
        resume_id = _resume_id(it) or _resume_id(mini) or str(remote_ids.get(key) or "").strip()
        if not resume_id:
            unresolved.append({"item": mini, "hint": "missing_remote_resume_id"})
            continue
        r = adapter.client.delete(f"/api/external/resume/{resume_id}")
        if 200 <= r.status_code < 300:
            remote_ids.pop(key, None)
            ok += 1
        else:
            _warn("write_failed", op="remove", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": mini, "hint": f"http:{r.status_code}"})

    _shadow_save(remote_ids)
    _info("write_done", op="remove", applied=ok, unresolved=len(unresolved))
    return ok, unresolved
