# providers/sync/nuvio/_history.py
# CrossWatch Nuvio history functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.interactive_reads import accepted_result, replaying, replace_retained

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from cw_platform import manual_mode
from cw_platform.id_map import minimal as id_minimal

from providers.sync._log import log as cw_log
from providers.sync.stremio._common import imdb_id, read_cinemeta_entry, read_progress, update_cinemeta_entry
from providers.sync.stremio._history import cinemeta_refreshed, cinemeta_videos, tmdb_ids_for_record, verified_video_ids

from ._common import (
    canonical_item_key,
    enrich_external_ids,
    epoch_ms,
    iso_from_epoch_ms,
    item_alias_keys,
    make_item,
    metadata_title_for_content_id,
    payload_item_key,
    positive_int,
    season_int,
    pull_title_rows,
    pull_watched_rows,
    resolve_content_id_for_item,
    resolve_episode,
    rpc,
    selected_profile_id,
    unresolved_result_keys,
)


def _info(event: str, **fields: Any) -> None:
    cw_log("NUVIO", "history", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("NUVIO", "history", "warn", event, **fields)


def _is_episode_code(value: Any) -> bool:
    return bool(re.fullmatch(r"S\d{1,3}E\d{1,4}", str(value or "").strip(), re.I))


def _series_title_from_episode_label(value: Any) -> str:
    match = re.fullmatch(r"\s*(.+?)\s+-\s+S\d{1,3}E\d{1,4}\s*", str(value or "").strip(), re.I)
    return match.group(1).strip() if match else str(value or "").strip()


def _episode_title(item: Mapping[str, Any], season: Any, episode: Any) -> str:
    code = f"S{int(season):02d}E{int(episode):02d}" if season_int(season) is not None and positive_int(episode) else ""
    series = str(item.get("series_title") or item.get("show_title") or "").strip()
    title = str(item.get("title") or "").strip()
    if series:
        return f"{series} - {code}" if code else series
    return title or code


def _item_from_row(adapter: Any, row: Mapping[str, Any]) -> tuple[str | None, dict[str, Any] | None, str | None]:
    ctype = str(row.get("content_type") or "").strip().lower()
    title = str(row.get("title") or row.get("name") or "").strip()
    if ctype in {"series", "show"}:
        title = metadata_title_for_content_id(adapter, row.get("content_id"), "tv") if not title or _is_episode_code(title) else _series_title_from_episode_label(title)
    item = make_item(
        content_id=row.get("content_id"),
        content_type=ctype,
        season=row.get("season"),
        episode=row.get("episode"),
        title=title,
        year=row.get("year"),
    )
    watched_at = iso_from_epoch_ms(row.get("watched_at"))
    if not item or watched_at is None:
        return None, None, "nuvio_history_invalid"
    item["watched"] = True
    item["watched_at"] = watched_at
    item["_nuvio_content_id"] = str(row.get("content_id") or "").strip()
    item["_nuvio_profile_id"] = row.get("profile_id")
    item = enrich_external_ids(adapter, item, entity="tv" if ctype in {"series", "show"} else "movie")
    key = canonical_item_key(item)
    if not key or key == "unknown:":
        return None, None, "nuvio_id_missing"
    return key, item, None


def _index_rows(adapter: Any, rows: list[Mapping[str, Any]], tick: Callable[[int], None]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    skipped = 0
    for done, row in enumerate(rows):
        tick(done)
        key, item, reason = _item_from_row(adapter, row)
        if not key or not item:
            if reason:
                skipped += 1
                _warn("row_skipped", reason=reason)
            continue
        existing = out.get(key)
        if not existing or (epoch_ms(item.get("watched_at")) or 0) >= (epoch_ms(existing.get("watched_at")) or 0):
            out[key] = item
    _info("index_done", count=len(out), rows=len(rows), skipped=skipped)
    return out


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    return _index_rows(adapter, pull_watched_rows(adapter), lambda _done: None)


def _kind_of(item: Mapping[str, Any]) -> str | None:
    typ = str(item.get("type") or item.get("content_type") or "").strip().lower()
    if typ in {"movie", "movies"}:
        return "movie"
    return "tv" if typ in {"episode", "episodes", "series", "show"} else None


def _with_native_ids(item: Mapping[str, Any], native: Mapping[str, str]) -> dict[str, Any]:
    field = "show_ids" if item.get("type") == "episode" else "ids"
    return {**item, field: {**(item.get(field) or {}), **native}}


class _TitleRows:
    def __init__(self, adapter: Any, rows: Iterable[Mapping[str, Any]]) -> None:
        self._adapter = adapter
        self._exact: dict[tuple[Any, ...], int] = {}
        self._latest: dict[tuple[str, str], int] = {}
        self._native: dict[tuple[str, str], dict[str, str]] = {}
        self._imdb: dict[tuple[str, str], list[str]] = {}
        self._linked: set[tuple[str, str]] = set()
        self._verified: set[str] = set()
        for row in rows:
            kind, content_id = _kind_of(row), str(row.get("content_id") or "").strip()
            if not kind or not content_id:
                continue
            stamp = epoch_ms(row.get("watched_at")) or 0
            exact = (kind, content_id, *self._place(row))
            self._exact[exact] = max(stamp, self._exact.get(exact, 0))
            self._latest[kind, content_id] = max(stamp, self._latest.get((kind, content_id), 0))
        self._imdb_kinds = {kind for kind, content_id in self._latest if imdb_id(content_id)}

    def _link(self, kind: str, content_id: str, item: Mapping[str, Any]) -> None:
        if kind not in self._imdb_kinds or (kind, content_id) in self._linked:
            return
        self._linked.add((kind, content_id))
        ids = item.get("ids" if kind == "movie" else "show_ids")
        found = {imdb_id(content_id), imdb_id(ids.get("imdb")) if isinstance(ids, Mapping) else None}
        if not any(imdb and (kind, imdb) in self._latest for imdb in found):
            title = enrich_external_ids(self._adapter, {"type": "movie" if kind == "movie" else "show", "_nuvio_content_id": content_id}, entity=kind)
            found.add(imdb_id((title.get("ids") or {}).get("imdb")))
        for imdb in found:
            if not imdb or (kind, imdb) not in self._latest or (kind, imdb) in self._native:
                continue
            native = tmdb_ids_for_record(self._adapter, {"_id": imdb}, kind)
            if native.get("tmdb"):
                self._native[kind, imdb] = native
                self._imdb.setdefault((kind, f"tmdb:{native['tmdb']}"), []).append(imdb)

    @staticmethod
    def _place(row: Mapping[str, Any]) -> tuple[int | None, int | None]:
        return season_int(row.get("season")), positive_int(row.get("episode"))

    def _group(self, kind: str, content_id: str) -> list[str]:
        native = self._native.get((kind, content_id))
        tmdb = f"tmdb:{native['tmdb']}" if native else content_id
        return [tmdb, *self._imdb.get((kind, tmdb), [])]

    def _agrees(self, kind: str, content_id: str, row: Mapping[str, Any]) -> bool:
        season, episode = self._place(row)
        return kind == "movie" or not imdb_id(content_id) or f"{content_id}:{season}:{episode}" in self._verified

    def match(self, entries: Iterable[tuple[str | None, Mapping[str, Any], Mapping[str, Any]]]) -> None:
        wanted: dict[str, set[str]] = {}
        for kind, row, item in entries:
            if kind:
                self._link(kind, str(row["content_id"]), item)
            season, episode = self._place(row)
            if kind != "tv" or season is None or not episode:
                continue
            for content_id in self._group(kind, str(row["content_id"])):
                if imdb_id(content_id):
                    wanted.setdefault(content_id, set()).add(f"{content_id}:{season}:{episode}")
        for imdb, video_ids in wanted.items():
            native = self._native.get(("tv", imdb))
            if not native:
                continue
            try:
                self._verified |= verified_video_ids(self._adapter, native["tmdb"], _videos_covering(self._adapter, imdb, video_ids), video_ids, imdb)
            except Exception:
                continue

    def write_id(self, kind: str | None, row: Mapping[str, Any]) -> str:
        content_id = str(row["content_id"])
        if not kind or imdb_id(content_id):
            return content_id
        group = [member for member in self._group(kind, content_id) if self._agrees(kind, member, row)]
        exact = [(self._exact[key], member) for member in group if (key := (kind, member, *self._place(row))) in self._exact]
        if exact:
            return max(exact)[1]
        used = [(self._latest[kind, member], member) for member in self._group(kind, content_id) if (kind, member) in self._latest]
        latest = max(used)[1] if used else content_id
        return latest if latest in group else content_id

    def same_watch_ids(self, kind: str | None, row: Mapping[str, Any]) -> list[str]:
        content_id = str(row["content_id"])
        if not kind or not self._agrees(kind, content_id, row):
            return [content_id]
        return [content_id, *(member for member in self._group(kind, content_id) if member != content_id
                              and (kind, member, *self._place(row)) in self._exact and self._agrees(kind, member, row))]

    def synced(self, item: Mapping[str, Any]) -> dict[str, Any]:
        kind, content_id = _kind_of(item), str(item.get("_nuvio_content_id") or "")
        native = self._native.get((str(kind), content_id))
        return _with_native_ids(item, native) if native and kind and self._agrees(kind, content_id, item) else dict(item)


def _manual_rows(adapter: Any, items: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]] | None:
    if not manual_mode.active("NUVIO"):
        return None
    try:
        return pull_title_rows(adapter, [enrich_external_ids(adapter, item, entity=_kind_of(item) or "movie") for item in items])
    except Exception:
        _warn("title_read_failed")
        return None


def _current_index(adapter: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    rows = _manual_rows(adapter, items)
    return build_index(adapter) if rows is None else _index_rows(adapter, rows, lambda _done: None)


def _videos_covering(adapter: Any, imdb: str, watched: set[str]) -> list[Mapping[str, Any]]:
    videos = cinemeta_videos(adapter, imdb)
    missing = ",".join(sorted(watched - {str(video.get("id") or "").strip() for video in videos}))
    if not missing or read_cinemeta_entry(imdb).get("checked_missing") == missing:
        return videos
    videos = cinemeta_videos(adapter, imdb, fresh=True)
    if cinemeta_refreshed(adapter, imdb):
        update_cinemeta_entry(imdb, checked_missing=missing)
    return videos


def add_tmdb_ids(adapter: Any, items: Iterable[dict[str, Any]], tick: Callable[[int], None], start: int) -> None:
    titles: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        imdb = imdb_id(item.get("_nuvio_content_id"))
        if imdb and item.get("type") in {"movie", "show", "episode"}:
            titles.setdefault(imdb, []).append(item)
    setattr(adapter, "_stremio_tmdb_lookup_failed", False)
    for done, (imdb, rows) in enumerate(titles.items(), start):
        tick(done)
        movies = [item for item in rows if item["type"] == "movie"]
        shows = [item for item in rows if item["type"] == "show"]
        episodes = {f"{imdb}:{item['season']}:{item['episode']}": item for item in rows if item["type"] == "episode"}
        native = tmdb_ids_for_record(adapter, {"_id": imdb}, "movie" if movies else "tv")
        if not native:
            continue
        for item in movies + shows:
            item.update(_with_native_ids(item, native))
        if not episodes or movies:
            continue
        try:
            videos = _videos_covering(adapter, imdb, set(episodes))
        except Exception:
            continue
        for video_id in verified_video_ids(adapter, native.get("tmdb", ""), videos, set(episodes), imdb):
            item = episodes[video_id]
            item.update(_with_native_ids(item, native))


def sync_index(adapter: Any) -> dict[str, dict[str, Any]]:
    rows = pull_watched_rows(adapter)
    total = len(rows) + len({imdb for row in rows if (imdb := imdb_id(row.get("content_id")))})
    tick = read_progress(adapter, "history", total)
    index = _index_rows(adapter, rows, tick)
    add_tmdb_ids(adapter, index.values(), tick, len(rows))
    tick(total)
    out: dict[str, dict[str, Any]] = {}
    for item in index.values():
        key = canonical_item_key(item)
        existing = out.get(key)
        if not existing or (epoch_ms(item.get("watched_at")) or 0) >= (epoch_ms(existing.get("watched_at")) or 0):
            out[key] = item
    return out


def _current_row(current: Mapping[str, dict[str, Any]], item: Mapping[str, Any], *keys: str) -> dict[str, Any] | None:
    return next((current[key] for key in (*keys, *item_alias_keys(item)) if key in current), None)


def _payload_for_item(adapter: Any, item: Mapping[str, Any], current_rows: Any = None) -> tuple[dict[str, Any] | None, str | None]:
    it = dict(item or {})
    mini = id_minimal(it)
    typ = str(mini.get("type") or it.get("type") or "").strip().lower()
    content_id = resolve_content_id_for_item(adapter, it)
    watched_at = epoch_ms(mini.get("watched_at") if isinstance(mini, Mapping) else None)
    if watched_at is None:
        watched_at = epoch_ms(it.get("watched_at") or it.get("last_watched_at") or it.get("lastWatchedAt"))
    if not content_id:
        return None, "nuvio_id_missing"
    if watched_at is None:
        return None, "nuvio_history_write_failed"

    if typ in {"episode", "episodes"}:
        resolved = resolve_episode(adapter, it, current_rows=current_rows)
        if not resolved.ok:
            return None, resolved.reason
        return {
            "content_id": resolved.content_id,
            "content_type": "series",
            "title": _episode_title(it, resolved.destination_season, resolved.destination_episode),
            "season": resolved.destination_season,
            "episode": resolved.destination_episode,
            "watched_at": int(watched_at),
        }, None
    if typ not in {"movie", "movies"}:
        return None, "nuvio_id_missing"
    title = str(it.get("title") or "").strip()
    return {"content_id": content_id, "content_type": "movie", "title": title, "watched_at": int(watched_at)}, None


def _delete_key_for_item(adapter: Any, item: Mapping[str, Any]) -> dict[str, Any] | None:
    content_id = resolve_content_id_for_item(adapter, item)
    if not content_id:
        return None
    key: dict[str, Any] = {"content_id": content_id}
    season = season_int(item.get("season"))
    episode = positive_int(item.get("episode"))
    if season is not None and episode:
        key["season"] = season
        key["episode"] = episode
    return key


def _unresolved(item: Mapping[str, Any], reason: str, key: str | None = None) -> dict[str, Any]:
    out = {"status": "unresolved", "reason": reason, "item": id_minimal(item)}
    if key:
        out["key"] = key
        out["canonical_key"] = key
    return out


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


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    src = [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]
    title_rows = _manual_rows(adapter, src)
    rows = pull_watched_rows(adapter) if title_rows is None else title_rows
    current = _index_rows(adapter, rows, lambda _done: None)
    prepared = [(item, *_payload_for_item(adapter, item, current_rows=rows)) for item in src]
    titles = _TitleRows(adapter, rows) if prepared else None
    if titles:
        titles.match((_kind_of(payload), payload, item) for item, payload, _reason in prepared if payload)
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    payloads: list[dict[str, Any]] = []
    keys: list[str] = []
    verify_keys: list[str] = []
    pending_items: list[dict[str, Any]] = []
    skipped_keys: list[str] = []
    presence_confirmed_keys: list[str] = []
    confirmed_destinations: dict[str, dict[str, Any]] = {}
    skipped = 0

    for item, payload, reason in prepared:
        key = canonical_item_key(item)
        if payload is None or titles is None:
            entry = _unresolved(item, reason or "nuvio_history_write_failed", key)
            unresolved.append(entry)
            results.append(entry)
            continue
        payload["content_id"] = titles.write_id(_kind_of(payload), payload)
        verify_key = payload_item_key(payload) or key
        target = _current_row(current, item, verify_key, key)
        if target and (epoch_ms(target.get("watched_at")) or 0) >= int(payload.get("watched_at") or 0):
            existing = titles.synced(target)
            skipped += 1
            skipped_keys.append(key)
            presence_confirmed_keys.append(key)
            confirmed_destinations[key] = {"key": canonical_item_key(existing), "item": existing, "status": "existing"}
            results.append({"status": "skipped", "reason": "history_unchanged", "item": id_minimal(item), "canonical_key": key})
            continue
        payloads.append(payload)
        keys.append(key)
        verify_keys.append(verify_key)
        pending_items.append(item)
        results.append({"status": "pending" if not dry_run else "dry_run", "item": id_minimal(item), "canonical_key": key})

    if dry_run:
        return _result(
            len(unresolved) == 0,
            len(payloads),
            len(payloads),
            [],
            unresolved,
            results,
            skipped,
            skipped_keys=skipped_keys,
            presence_confirmed_keys=presence_confirmed_keys,
            confirmed_destinations=confirmed_destinations,
            dry_run=True,
        )

    failed = False
    if payloads:
        try:
            rpc(adapter, "sync_push_watched_items", {"p_profile_id": selected_profile_id(adapter), "p_items": payloads})
        except Exception:
            failed = True
            for item, key in zip(pending_items, keys):
                unresolved.append({"status": "failed", "reason": "nuvio_history_write_failed", "item": id_minimal(item), "key": key, "canonical_key": key})

    if replaying():
        accepted = []
        retained = {payload_item_key(row): dict(row) for row in rows}
        for key, verify_key, payload in zip(keys, verify_keys, payloads):
            if not failed:
                accepted.append(key)
                retained[verify_key] = dict(payload)
        replace_retained(pull_watched_rows, list(retained.values()))
        return accepted_result(_result(not unresolved, len(accepted), len(payloads), accepted, unresolved, results, skipped,
                                       skipped_keys=skipped_keys, presence_confirmed_keys=presence_confirmed_keys,
                                       confirmed_destinations=confirmed_destinations), accepted)

    after = _current_index(adapter, src) if payloads and not failed else current
    confirmed: list[str] = []
    for item, key, verify_key in ([] if failed else zip(pending_items, keys, verify_keys)):
        if verify_key in after:
            confirmed.append(key)
            written = titles.synced(after[verify_key]) if titles else dict(after[verify_key])
            confirmed_destinations[key] = {"key": canonical_item_key(written), "item": written, "status": "added"}
        else:
            unresolved.append({"status": "failed", "reason": "nuvio_history_verification_failed", "item": id_minimal(item), "key": key, "canonical_key": key})

    ok = len(unresolved) == 0
    _info("write_done", op="add", ok=ok, attempted=len(payloads), confirmed=len(confirmed), skipped=skipped, unresolved=len(unresolved))
    return _result(
        ok,
        len(confirmed),
        len(payloads),
        confirmed,
        unresolved,
        results,
        skipped,
        skipped_keys=skipped_keys,
        presence_confirmed_keys=presence_confirmed_keys,
        confirmed_destinations=confirmed_destinations,
    )


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    src = [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]
    title_rows = _manual_rows(adapter, src)
    rows = pull_watched_rows(adapter) if title_rows is None else title_rows
    current = _index_rows(adapter, rows, lambda _done: None)
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    keys_payload: list[dict[str, Any]] = []
    item_keys: list[str] = []
    verify_keys: list[list[str]] = []
    pending_items: list[dict[str, Any]] = []
    skipped = 0
    titles = _TitleRows(adapter, rows) if src else None
    prepared = [(item, _delete_key_for_item(adapter, _current_row(current, item, canonical_item_key(item)) or item)) for item in src]
    if titles:
        titles.match((_kind_of(item), payload, item) for item, payload in prepared if payload)

    for item, payload in prepared:
        item_key = canonical_item_key(item)
        if not payload or titles is None:
            entry = _unresolved(item, "nuvio_id_missing", item_key)
            unresolved.append(entry)
            results.append(entry)
            continue
        targets = {payload_item_key(target) or item_key: target
                   for content_id in titles.same_watch_ids(_kind_of(item), payload) if (target := {**payload, "content_id": content_id})}
        present = {verify_key: target for verify_key, target in targets.items() if verify_key in current}
        if not present:
            skipped += 1
            results.append({"status": "skipped", "reason": "already_absent", "item": id_minimal(item), "canonical_key": item_key})
            continue
        keys_payload.extend(present.values())
        item_keys.append(item_key)
        verify_keys.append(list(present))
        pending_items.append(item)
        results.append({"status": "pending" if not dry_run else "dry_run", "item": id_minimal(item), "canonical_key": item_key})

    if dry_run:
        return _result(len(unresolved) == 0, len(item_keys), len(item_keys), [], unresolved, results, skipped, dry_run=True)

    failed = False
    if keys_payload:
        try:
            rpc(adapter, "sync_delete_watched_items", {"p_profile_id": selected_profile_id(adapter), "p_keys": keys_payload})
        except Exception:
            failed = True
            for item, key in zip(pending_items, item_keys):
                unresolved.append({"status": "failed", "reason": "nuvio_history_write_failed", "item": id_minimal(item), "key": key, "canonical_key": key})

    if replaying():
        accepted = [] if failed else list(item_keys)
        removed = set() if failed else {verify_key for row_keys in verify_keys for verify_key in row_keys}
        retained = [row for row in pull_watched_rows(adapter) if payload_item_key(row) not in removed]
        replace_retained(pull_watched_rows, retained)
        return _result(not unresolved, len(accepted), len(item_keys), accepted, unresolved, results, skipped)

    after = _current_index(adapter, src) if keys_payload and not failed else current
    confirmed: list[str] = []
    for item, key, row_keys in ([] if failed else zip(pending_items, item_keys, verify_keys)):
        if key and not any(verify_key in after for verify_key in row_keys):
            confirmed.append(key)
        elif key:
            unresolved.append({"status": "failed", "reason": "nuvio_history_verification_failed", "item": id_minimal(item), "key": key, "canonical_key": key})

    ok = len(unresolved) == 0
    _info("write_done", op="remove", ok=ok, attempted=len(item_keys), confirmed=len(confirmed), skipped=skipped, unresolved=len(unresolved))
    return _result(ok, len(confirmed), len(item_keys), confirmed, unresolved, results, skipped)
