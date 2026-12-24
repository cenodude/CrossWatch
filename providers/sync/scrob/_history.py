# /providers/sync/scrob/_history.py
# Scrob history sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Iterable, Mapping, Sequence

from cw_platform import manual_mode
from cw_platform.history_events import history_epoch_from_item
from cw_platform.history_dates import is_unknown_watch, unknown_watch
from cw_platform.id_map import canonical_key, minimal as id_minimal

from .._tmdb_lookup import tmdb_resolver
from ._common import (
    HISTORY_PAGE_MAX,
    WATCH_SOURCE,
    MEDIA_TYPE_EPISODE,
    MEDIA_TYPE_MOVIE,
    ScrobError,
    PATH_HISTORY,
    PATH_HISTORY_EVENT,
    PATH_HISTORY_EVENTS_DELETE,
    PATH_HISTORY_ITEM,
    PATH_HISTORY_ITEM_EVENTS,
    as_int,
    base_url,
    cfg_section,
    episode_lookup,
    epoch_of,
    error_of,
    history_rows,
    episode_tmdb_for_scrob,
    ids_for_scrob,
    iso_z,
    item_from_media,
    mapping,
    media_type_of,
    not_future,
    ok_status,
    positive_int,
    safe_json,
    scrob_request,
    season_episode_ids,
    show_ids_for_scrob,
    _dbg,
    _info,
    _warn,
)

FEATURE = "history"
BULK_DELETE_MAX = 1000

HISTORY_ID_FIELD = "_scrob_history_id"
MEDIA_ID_FIELD = "_scrob_media_id"


def _key_of(obj: Mapping[str, Any]) -> str:
    try:
        return str(canonical_key(id_minimal(obj)) or "").strip()
    except Exception:
        return ""


def _base_key(item: Mapping[str, Any]) -> str:
    if media_type_of(item) == MEDIA_TYPE_EPISODE and isinstance(item.get("show_ids"), Mapping):
        season = as_int(item.get("season"))
        episode = as_int(item.get("episode"))
        if item.get("show_ids") and season is not None and episode is not None:
            return _key_of(
                {
                    "type": MEDIA_TYPE_EPISODE,
                    "show_ids": item.get("show_ids"),
                    "season": season,
                    "episode": episode,
                }
            )
    return _key_of(item)


def _row_to_minimal(row: Mapping[str, Any]) -> dict[str, Any] | None:
    if not bool(row.get("completed", True)):
        return None
    media = mapping(row.get("media"))
    out = item_from_media(media)
    if not out:
        return None

    watched = iso_z(row.get("watched_at"))
    if watched:
        out["watched_at"] = watched
    else:
        out = unknown_watch(out)

    event_id = positive_int(row.get("id"))
    if event_id:
        out[HISTORY_ID_FIELD] = str(event_id)
    media_id = positive_int(media.get("id"))
    if media_id:
        out[MEDIA_ID_FIELD] = str(media_id)
    return out


def _event_key(item: Mapping[str, Any]) -> str:
    base = _base_key(item)
    if not base:
        return ""
    ts = epoch_of(item.get("watched_at"))
    if ts is not None:
        return f"{base}@{ts}"
    event_id = str(item.get(HISTORY_ID_FIELD) or "").strip()
    return f"{base}@id:{event_id}" if event_id else base


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    rows = history_rows(adapter, feature=FEATURE)
    collected, skipped = _index_rows(_row_to_minimal(row) for row in rows)
    _info(FEATURE, "index_done", count=len(collected), rows=len(rows), skipped=skipped)
    return collected


def _index_rows(items: Iterable[dict[str, Any] | None]) -> tuple[dict[str, dict[str, Any]], int]:
    collected: dict[str, dict[str, Any]] = {}
    skipped = 0
    for minimal in items:
        if not minimal:
            skipped += 1
            continue
        key = _event_key(minimal)
        if not key:
            skipped += 1
            continue
        if key in collected:
            event_id = str(minimal.get(HISTORY_ID_FIELD) or "").strip()
            key = f"{key}~h{event_id}" if event_id else f"{key}~dup"
            suffix = 2
            while key in collected:
                key = f"{key}{suffix}"
                suffix += 1
        collected[key] = minimal
    return collected, skipped


def _window_tokens(item: Mapping[str, Any]) -> set[str]:
    kind = media_type_of(item)
    if kind == MEDIA_TYPE_MOVIE:
        return {f"movie|{name}:{value}" for name, value in ids_for_scrob(item).items()}
    season, episode = as_int(item.get("season")), as_int(item.get("episode"))
    if kind != MEDIA_TYPE_EPISODE or season is None or episode is None:
        return set()
    return {f"episode|{name}:{value}#{season}x{episode}" for name, value in show_ids_for_scrob(item).items()}


def same_watch_adds(adapter: Any, items: Sequence[Mapping[str, Any]], window: int) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    if window <= 0 or not items:
        return list(items), []
    plays: dict[str, list[int]] = {}
    for row in build_index(adapter).values():
        epoch = history_epoch_from_item(row)
        if epoch is not None:
            for token in _window_tokens(row):
                plays.setdefault(token, []).append(epoch)
    merged: set[int] = set()
    for position in sorted(range(len(items)), key=lambda n: (history_epoch_from_item(items[n]) if isinstance(items[n], Mapping) else None) or 0):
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


def read_titles(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]] | None:
    out: dict[int, dict[str, Any]] = {}
    for wanted in items:
        kind = media_type_of(wanted)
        item = {field: wanted[field] for field in ("type", "ids", "show_ids", "season", "episode", "title", "year", "series_title") if wanted.get(field) is not None}
        params: dict[str, Any] = {"media_type": kind}
        if kind == MEDIA_TYPE_EPISODE:
            found = episode_lookup(adapter, wanted)
            if not found.get("media_id"):
                return None
            params["media_id"] = found["media_id"]
        elif kind == MEDIA_TYPE_MOVIE and ids_for_scrob(wanted).get("tmdb_id"):
            params["tmdb_id"] = ids_for_scrob(wanted)["tmdb_id"]
        else:
            return None
        resp = scrob_request(adapter, "GET", PATH_HISTORY_ITEM_EVENTS, params=params)
        events = mapping(safe_json(resp)).get("events") if ok_status(resp) else None
        if not isinstance(events, list):
            raise ScrobError("scrob_history_title_read_failed")
        for event in events:
            event_id = positive_int(mapping(event).get("id"))
            if not event_id:
                raise ScrobError("scrob_history_title_read_failed")
            watched = iso_z(event.get("watched_at"))
            row = {**item, "watched_at": watched} if watched else unknown_watch(item)
            row[HISTORY_ID_FIELD] = str(event_id)
            if params.get("media_id"):
                row[MEDIA_ID_FIELD] = str(params["media_id"])
            out[event_id] = row
    return _index_rows(out.values())[0]


def _payload_for(item: Mapping[str, Any]) -> dict[str, Any] | None:
    kind = media_type_of(item)
    payload: dict[str, Any] = {"completed": True}

    watched = not_future(iso_z(item.get("watched_at")))
    if watched or is_unknown_watch(item):
        payload["watched_at"] = watched

    if kind == MEDIA_TYPE_EPISODE:
        season = as_int(item.get("season"))
        episode = as_int(item.get("episode"))
        show_ids = show_ids_for_scrob(item)
        series_tmdb = positive_int(show_ids.get("tmdb_id"))
        if season is None or episode is None or episode < 1 or not series_tmdb:
            return None
        payload["media_type"] = MEDIA_TYPE_EPISODE
        payload["series_tmdb_id"] = series_tmdb
        payload["season_number"] = season
        payload["episode_number"] = episode
        series_tvdb = positive_int(show_ids.get("tvdb_id"))
        if series_tvdb:
            payload["series_tvdb_id"] = series_tvdb
        payload["tmdb_id"] = episode_tmdb_for_scrob(item) or 0
        return payload

    tmdb = positive_int(ids_for_scrob(item).get("tmdb_id"))
    if not tmdb:
        return None
    payload["media_type"] = "movie"
    payload["tmdb_id"] = tmdb
    return payload


_UNDATED_SERVERS: dict[str, bool] = {}
UNDATED_UNSUPPORTED = "scrob_undated_unsupported"


def _newest_rows(adapter: Any) -> list[Mapping[str, Any]]:
    resp = scrob_request(adapter, "GET", PATH_HISTORY, params={"page": 1, "page_size": HISTORY_PAGE_MAX})
    rows = mapping(safe_json(resp)).get("results") if ok_status(resp) else None
    if not isinstance(rows, list):
        raise ScrobError("scrob_history_undated_check_failed")
    return [row for row in rows if isinstance(row, Mapping)]


def _same_media(row: Mapping[str, Any], payload: Mapping[str, Any]) -> bool:
    media = mapping(row.get("media"))
    if payload["media_type"] == MEDIA_TYPE_EPISODE:
        return (as_int(media.get("show_tmdb_id")), as_int(media.get("season_number")), as_int(media.get("episode_number"))) == (
            payload["series_tmdb_id"], payload["season_number"], payload["episode_number"])
    return as_int(media.get("tmdb_id")) == payload["tmdb_id"]


def _post_undated(adapter: Any, payload: Mapping[str, Any]) -> Any:
    server = base_url(cfg_section(adapter) or {})
    if _UNDATED_SERVERS.get(server) is False:
        return None
    known = {row.get("id") for row in _newest_rows(adapter)} if server not in _UNDATED_SERVERS else None
    resp = scrob_request(adapter, "POST", PATH_HISTORY, json={**payload, "source": WATCH_SOURCE})
    if known is None or not ok_status(resp):
        return resp
    try:
        newest = _newest_rows(adapter)
    except ScrobError:
        return resp
    created = mapping(safe_json(resp)).get("id")
    added = [row for row in newest if row.get("id") not in known and _same_media(row, payload) and (created is None or row.get("id") == created)]
    if not added or any(not row.get("watched_at") for row in added):
        _UNDATED_SERVERS[server] = True
        return resp
    if len(added) > 1:
        return resp
    invented = added
    _UNDATED_SERVERS[server] = False
    for row in invented:
        _delete_event(adapter, str(row["id"]))
    _warn(FEATURE, "undated_unsupported", removed=len(invented))
    return None


def _write_key(item: Mapping[str, Any]) -> str:
    return str(item.get("_cw_event_key") or "").strip() or _base_key(item)


def _is_duplicate_watch(resp: Any) -> bool:
    if int(resp.status_code) != 409:
        return False
    detail = mapping(safe_json(resp)).get("detail")
    return isinstance(detail, Mapping) and detail.get("error") == "duplicate_watch"


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    confirmed: list[str] = []
    skipped_keys: list[str] = []
    unresolved_keys: list[str] = []
    unresolved: list[dict[str, Any]] = []
    planned = 0
    ok = True
    resolve = tmdb_resolver(adapter)
    seasons: dict[tuple[int, int], dict[int, int]] = {}

    for item in items or []:
        key = _write_key(item)
        payload = _payload_for(item) or _payload_for(resolve(item))
        if payload is None:
            if key:
                unresolved_keys.append(key)
                unresolved.append({"key": key, "status": "missing_supported_id", "reason": "missing_supported_id", "item": id_minimal(item)})
                _dbg(FEATURE, "item_unresolved_before_write", key=key)
            continue

        planned += 1
        if dry_run:
            confirmed.append(key)
            continue

        if payload.get("media_type") == MEDIA_TYPE_EPISODE and not payload.get("tmdb_id"):
            where = (payload["series_tmdb_id"], payload["season_number"])
            if where not in seasons:
                seasons[where] = season_episode_ids(adapter, *where)
            payload["tmdb_id"] = seasons[where].get(payload["episode_number"]) or 0
        undated = "watched_at" in payload and payload["watched_at"] is None
        resp = _post_undated(adapter, payload) if undated else scrob_request(adapter, "POST", PATH_HISTORY, json={**payload, "source": WATCH_SOURCE})
        if resp is None:
            unresolved_keys.append(key)
            unresolved.append({"key": key, "status": UNDATED_UNSUPPORTED, "reason": UNDATED_UNSUPPORTED, "item": id_minimal(item)})
            continue
        if ok_status(resp):
            confirmed.append(key)
            continue
        if _is_duplicate_watch(resp):
            skipped_keys.append(key)
            continue
        ok = False
        unresolved_keys.append(key)
        unresolved.append({"key": key, "status": f"http:{int(resp.status_code)}", "error": error_of(resp)})
        _warn(FEATURE, "history_add_failed", key=key, status=int(resp.status_code), error=error_of(resp))

    _dbg(FEATURE, "write_prepare", action="add", items=planned, skipped=len(unresolved_keys))
    _info(FEATURE, "write_done", action="add", confirmed=len(confirmed), duplicates=len(skipped_keys), unresolved=len(unresolved_keys), dry_run=bool(dry_run))
    return {
        "ok": ok,
        "count": len(confirmed),
        "confirmed_keys": confirmed,
        "skipped_keys": skipped_keys,
        "unresolved_keys": unresolved_keys,
        "deferred_keys": [],
        "unresolved": unresolved,
    }


def _delete_event(adapter: Any, event_id: str) -> tuple[bool, str]:
    resp = scrob_request(adapter, "DELETE", PATH_HISTORY_EVENT.format(event_id=event_id))
    code = int(resp.status_code)
    if ok_status(resp) or code == 404:
        return True, ""
    return False, error_of(resp) or f"http:{code}"


def _delete_item(adapter: Any, item: Mapping[str, Any]) -> tuple[bool, str]:
    kind = media_type_of(item)
    params: dict[str, Any] = {"media_type": kind}
    media_id = positive_int(item.get(MEDIA_ID_FIELD))
    if media_id:
        params["id"] = media_id
    else:
        tmdb = episode_tmdb_for_scrob(item) if kind == MEDIA_TYPE_EPISODE else positive_int(ids_for_scrob(item).get("tmdb_id"))
        found = episode_lookup(adapter, item) if kind == MEDIA_TYPE_EPISODE and not tmdb and manual_mode.active("SCROB") else {}
        if found.get("media_id"):
            params["id"] = found["media_id"]
        elif tmdb or found.get("tmdb_id"):
            params["tmdb_id"] = tmdb or found["tmdb_id"]
        else:
            return False, "missing_supported_id"
    resp = scrob_request(adapter, "DELETE", PATH_HISTORY_ITEM, params=params)
    code = int(resp.status_code)
    if ok_status(resp) or code == 404:
        return True, ""
    return False, error_of(resp) or f"http:{code}"


def _delete_events_bulk(adapter: Any, event_ids: list[int]) -> tuple[bool, str]:
    resp = scrob_request(adapter, "POST", PATH_HISTORY_EVENTS_DELETE, json={"ids": event_ids})
    if ok_status(resp):
        return True, ""
    code = int(resp.status_code)
    return False, "unsupported" if code in (404, 405) else (error_of(resp) or f"http:{code}")


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    confirmed: list[str] = []
    unresolved_keys: list[str] = []
    unresolved: list[dict[str, Any]] = []
    ok = True

    pending: list[tuple[str, Mapping[str, Any], str, int | None]] = []
    for item in items or []:
        key = _write_key(item)
        if not key:
            continue
        if dry_run:
            confirmed.append(key)
            continue
        raw_id = str(item.get(HISTORY_ID_FIELD) or "").strip()
        pending.append((key, item, raw_id, positive_int(raw_id) if raw_id else None))

    bulk_done: set[int] = set()
    event_ids = list(dict.fromkeys(event_id for _key, _item, _raw, event_id in pending if event_id))
    for start in range(0, len(event_ids), BULK_DELETE_MAX):
        chunk = event_ids[start:start + BULK_DELETE_MAX]
        done, reason = _delete_events_bulk(adapter, chunk)
        if done:
            bulk_done.update(chunk)
            continue
        _warn(FEATURE, "history_bulk_delete_failed", events=len(chunk), reason=reason)
        if reason == "unsupported":
            break

    for key, item, raw_id, event_id in pending:
        if event_id and event_id in bulk_done:
            done, reason = True, ""
        elif event_id:
            done, reason = _delete_event(adapter, str(event_id))
        elif raw_id:
            done, reason = False, "invalid_history_id"
        else:
            done, reason = _delete_item(adapter, item)

        if done:
            confirmed.append(key)
            continue
        ok = False
        unresolved_keys.append(key)
        unresolved.append({"key": key, "status": reason or "delete_failed"})
        _warn(FEATURE, "history_delete_failed", key=key, reason=reason)

    _info(FEATURE, "write_done", action="remove", confirmed=len(confirmed), unresolved=len(unresolved_keys), dry_run=bool(dry_run))
    return {
        "ok": ok,
        "count": len(confirmed),
        "confirmed_keys": confirmed,
        "unresolved_keys": unresolved_keys,
        "deferred_keys": [],
        "unresolved": unresolved,
    }
