# /providers/sync/publicmetadb/_history.py
# PUBLICMETADB Module for history functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

from cw_platform import manual_mode
from cw_platform.history_dates import is_unknown_watch, unknown_watch
from cw_platform.history_events import history_epoch_from_item
from cw_platform.id_map import canonical_key, minimal as id_minimal

from .._log import log as cw_log
from .._tmdb_lookup import tmdb_resolver
from ._common import as_int, paged_items, read_json, state_file, tmdb_id_for_item, write_json


def _dbg(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "history", "debug", event, **fields)


def _info(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "history", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "history", "warn", event, **fields)


def _shadow_path():
    return state_file("publicmetadb_history.shadow.json")


def _shadow_load() -> dict[str, Any]:
    doc = {} if manual_mode.active("PUBLICMETADB") else read_json(_shadow_path())
    if not isinstance(doc.get("items"), dict):
        doc["items"] = {}
    return doc


def _shadow_save(items: Mapping[str, Any], plays: Mapping[str, Any] | None = None) -> None:
    if not manual_mode.active("PUBLICMETADB"):
        doc: dict[str, Any] = {"items": dict(items)}
        if plays is not None:
            doc["plays"] = dict(plays)
        write_json(_shadow_path(), doc)


def _iso_epoch(value: Any) -> int | None:
    if value is None:
        return None
    s = str(value).strip()
    if not s:
        return None
    try:
        if s.isdigit():
            n = int(s)
            return n // 1000 if len(s) >= 13 else n
        iso = s.replace("Z", "+00:00")
        tail = iso[10:] if len(iso) > 10 else ""
        if "T" in iso and "+" not in tail and "-" not in tail:
            iso = iso + "+00:00"
        return int(datetime.fromisoformat(iso).timestamp())
    except Exception:
        return None


def _iso_z(value: Any) -> str | None:
    epoch = _iso_epoch(value)
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _event_key(item: Mapping[str, Any]) -> str:
    mini = id_minimal(item)
    base = canonical_key(mini)
    watched_at = _iso_z(mini.get("watched_at") or item.get("watched_at") or item.get("last_watched_at"))
    if watched_at:
        return f"{base}@{_iso_epoch(watched_at)}"
    hist_id = str(item.get("history_id") or item.get("_publicmetadb_history_id") or "").strip()
    return f"{base}@id:{hist_id}" if hist_id else base


def _show_tmdb_for_item(item: Mapping[str, Any]) -> int | None:
    show_ids_obj = item.get("show_ids")
    show_ids: Mapping[str, Any] = show_ids_obj if isinstance(show_ids_obj, Mapping) else {}
    return as_int(show_ids.get("tmdb")) or tmdb_id_for_item(item)


def _history_id(item: Mapping[str, Any]) -> str | None:
    hid = str(item.get("_publicmetadb_history_id") or item.get("history_id") or "").strip()
    return hid or None


def _to_minimal(row: Mapping[str, Any]) -> dict[str, Any] | None:
    tmdb = tmdb_id_for_item(row)
    if tmdb is None:
        return None
    media = str(row.get("media_type") or row.get("type") or "").strip().lower()
    watched_at = _iso_z(row.get("watched_at") or row.get("watchedAt") or row.get("last_watched_at"))
    hist_id = str(row.get("id") or row.get("history_id") or "").strip()

    if media in ("tv", "show", "series", "episode"):
        season_raw = row.get("season") if row.get("season") is not None else row.get("season_number")
        episode_raw = row.get("episode") if row.get("episode") is not None else row.get("episode_number")
        season = as_int(season_raw)
        episode = as_int(episode_raw)
        if season is None or episode is None:
            return None
        out: dict[str, Any] = {
            "type": "episode",
            "show_ids": {"tmdb": str(tmdb)},
            "season": season,
            "episode": episode,
        }
        title = str(row.get("series_title") or row.get("show_title") or row.get("name") or "").strip()
        if title:
            out["series_title"] = title
    else:
        out = {"type": "movie", "ids": {"tmdb": str(tmdb)}}
        title = str(row.get("title") or row.get("name") or "").strip()
        if title:
            out["title"] = title
        year = row.get("year")
        if year is not None:
            out["year"] = year

    if watched_at:
        out["watched"] = True
        out["watched_at"] = watched_at
    elif "watched_at" in row and not row.get("watched_at"):
        out = unknown_watch(out)
    if hist_id:
        out["history_id"] = hist_id
        out["_publicmetadb_history_id"] = hist_id
    return id_minimal(out)


def _window_tokens(item: Mapping[str, Any]) -> set[str]:
    kind = str(item.get("type") or "").lower()
    if kind == "movie":
        tmdb = tmdb_id_for_item(item)
        return {f"movie|{tmdb}"} if tmdb is not None else set()
    show_ids = item.get("show_ids")
    show = as_int(show_ids.get("tmdb")) if isinstance(show_ids, Mapping) else None
    season, episode = as_int(item.get("season")), as_int(item.get("episode"))
    if kind != "episode" or show is None or season is None or episode is None:
        return set()
    return {f"episode|{show}#{season}x{episode}"}


def _plays_of(items: Mapping[str, Mapping[str, Any]]) -> dict[str, list[int]]:
    plays: dict[str, list[int]] = {}
    for row in items.values():
        epoch = history_epoch_from_item(row)
        if epoch is not None:
            for token in _window_tokens(row):
                plays.setdefault(token, []).append(epoch)
    return plays


def same_watch_adds(adapter: Any, items: Sequence[Mapping[str, Any]], window: int) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    if window <= 0 or not items:
        return list(items), []
    stored = _shadow_load().get("plays")
    if isinstance(stored, Mapping) and stored:
        plays = {str(token): [int(v) for v in values if isinstance(v, int)] for token, values in stored.items() if isinstance(values, list)}
    else:
        plays = _plays_of(_fetch_all_items(adapter)[0])
    merged: set[int] = set()
    for position in sorted(range(len(items)), key=lambda n: history_epoch_from_item(items[n]) or 0):
        item = items[position]
        epoch = history_epoch_from_item(item) if isinstance(item, Mapping) else None
        if epoch is None:
            continue
        tokens = _window_tokens(id_minimal(item))
        if any(abs(epoch - other) < window for token in tokens for other in plays.get(token, ())):
            merged.add(position)
        else:
            for token in tokens:
                plays.setdefault(token, []).append(epoch)
    if not merged:
        return list(items), []
    return ([item for n, item in enumerate(items) if n not in merged],
            [item for n, item in enumerate(items) if n in merged])


def _fetch_all_items(adapter: Any) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    out: dict[str, dict[str, Any]] = {}
    remote_ids: dict[str, str] = {}
    per_page = int(getattr(adapter.cfg, "history_per_page", 500) or 500)
    per_page = max(1, min(per_page, 500))

    for row in paged_items(adapter, "/api/external/watched", per_page=per_page, what="history"):
        mini = _to_minimal(row)
        if not mini:
            continue
        key = _event_key(mini)
        out[key] = mini
        rid = _history_id(mini) or str(row.get("id") or "").strip()
        if rid:
            remote_ids[key] = rid
    return out, remote_ids


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    items, remote_ids = _fetch_all_items(adapter)
    _shadow_save(remote_ids, _plays_of(items))
    _info("index_done", count=len(items))
    return items


def _payload_for_item(item: Mapping[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    mini = id_minimal(item)
    watched_at = _iso_z(mini.get("watched_at") or item.get("watched_at") or item.get("last_watched_at"))
    if not watched_at and not is_unknown_watch(item):
        return None, "missing_watched_at"
    typ = str(mini.get("type") or item.get("type") or "").strip().lower()
    if typ == "episode":
        tmdb = _show_tmdb_for_item(mini) or _show_tmdb_for_item(item)
        season_raw = mini.get("season") if mini.get("season") is not None else item.get("season")
        episode_raw = mini.get("episode") if mini.get("episode") is not None else item.get("episode")
        season = as_int(season_raw)
        episode = as_int(episode_raw)
        if tmdb is None or season is None or episode is None:
            return None, "missing_show_tmdb_or_episode_numbers"
        return {
            "tmdb_id": int(tmdb),
            "media_type": "tv",
            "season": int(season),
            "episode": int(episode),
            "watched_at": watched_at,
        }, None

    tmdb = tmdb_id_for_item(mini) or tmdb_id_for_item(item)
    if tmdb is None:
        return None, "missing_tmdb_id"
    return {"tmdb_id": int(tmdb), "media_type": "movie", "watched_at": watched_at}, None


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items_list = list(items or [])
    shadow = _shadow_load()
    remote_ids: dict[str, str] = dict(shadow.get("items") or {})
    if manual_mode.active("PUBLICMETADB"):
        _, remote_ids = _fetch_all_items(adapter)
    unresolved: list[dict[str, Any]] = []
    ok = 0

    resolve = tmdb_resolver(adapter)
    for raw in items_list:
        it = raw if _payload_for_item(raw)[0] is not None else resolve(raw)
        mini = id_minimal(it)
        orig = id_minimal(raw)
        undated = is_unknown_watch(raw)
        key = canonical_key(mini) if undated else _event_key(mini)
        if key in remote_ids or (undated and any(event.startswith(f"{key}@id:") for event in remote_ids)):
            continue
        payload, hint = _payload_for_item(it)
        if payload is None:
            unresolved.append({"item": orig, "hint": hint or "unsupported_history_item"})
            continue
        r = adapter.client.post("/api/external/watched", json=payload)
        if 200 <= r.status_code < 300:
            data = adapter.client.safe_json(r)
            item = data.get("item") if isinstance(data, Mapping) else None
            rid = str(item.get("id") or "").strip() if isinstance(item, Mapping) else ""
            if rid:
                remote_ids[f"{key}@id:{rid}" if undated else key] = rid
            ok += 1
        else:
            _warn("write_failed", op="add", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": orig, "hint": f"http:{r.status_code}"})
    _shadow_save(remote_ids, shadow.get("plays"))
    _info("write_done", op="add", applied=ok, unresolved=len(unresolved))
    return ok, unresolved


def _bulk_delete(adapter: Any, mini: Mapping[str, Any]) -> bool | None:
    typ = str(mini.get("type") or "").lower()
    if typ == "movie":
        params: dict[str, Any] = {"tmdb_id": tmdb_id_for_item(mini), "media_type": "movie"}
    elif typ == "episode":
        params = {"tmdb_id": _show_tmdb_for_item(mini), "media_type": "tv", "season": as_int(mini.get("season")), "episode": as_int(mini.get("episode"))}
    else:
        return None
    if any(value is None for value in params.values()):
        return None
    r = adapter.client.delete("/api/external/watched", params=params)
    if r.status_code in (404, 405):
        return None
    data = adapter.client.safe_json(r) if 200 <= r.status_code < 300 else None
    if isinstance(data, Mapping) and data.get("success") is True and isinstance(data.get("deleted"), int):
        return True
    _warn("write_failed", op="remove", status=r.status_code, body=(r.text or "")[:200])
    return False


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items_list = list(items or [])
    shadow = _shadow_load()
    remote_ids: dict[str, str] = dict(shadow.get("items") or {})
    current: dict[str, str] | None = None
    manual = manual_mode.active("PUBLICMETADB")
    if not remote_ids and not manual:
        _, remote_ids = _fetch_all_items(adapter)
        current = dict(remote_ids)

    unresolved: list[dict[str, Any]] = []
    ok = 0
    for it in items_list:
        mini = id_minimal(it)
        key = _event_key(mini)
        history_id = _history_id(it) or _history_id(mini) or str(remote_ids.get(key) or "").strip()
        title = key == canonical_key(mini) and key.startswith("tmdb:")
        if not history_id and manual and title:
            done = _bulk_delete(adapter, mini)
            if done is not None:
                if done:
                    remote_ids = {event: rid for event, rid in remote_ids.items() if event != key and not event.startswith(f"{key}@")}
                    ok += 1
                else:
                    unresolved.append({"item": mini, "hint": "bulk_delete_failed"})
                continue
        if not history_id and manual and current is None:
            _, current = _fetch_all_items(adapter)
            remote_ids.update(current)
            history_id = str(remote_ids.get(key) or "").strip()
        targets = {key: history_id} if history_id else {}
        if not targets and manual and title:
            if current is None:
                _, current = _fetch_all_items(adapter)
            targets = {event: rid for event, rid in current.items() if event == key or event.startswith(f"{key}@")}
            if not targets:
                ok += 1
                continue
        if not targets:
            unresolved.append({"item": mini, "hint": "missing_remote_history_id"})
            continue
        failed = 0
        for event, rid in targets.items():
            r = adapter.client.delete(f"/api/external/watched/{rid}")
            if 200 <= r.status_code < 300:
                remote_ids.pop(event, None)
            else:
                failed = int(r.status_code)
                _warn("write_failed", op="remove", status=r.status_code, body=(r.text or "")[:200])
        if failed:
            unresolved.append({"item": mini, "hint": f"http:{failed}"})
        else:
            ok += 1
    _shadow_save(remote_ids, shadow.get("plays"))
    _info("write_done", op="remove", applied=ok, unresolved=len(unresolved))
    return ok, unresolved
