# providers/sync/stremio/_watchlist.py
# CrossWatch Stremio watchlist functions
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.id_map import ids_from, merge_ids, minimal as id_minimal
from providers.sync._mod_common import build_op_result, unresolved_keys

from ._common import (
    WRITE_CHUNK,
    pick_record,
    canonical_item_key,
    datastore_get,
    datastore_put,
    default_record,
    epoch_ms,
    imdb_id,
    imdb_ids_from_item,
    item_from_movie_record,
    item_from_series_record,
    iso_from_epoch_ms,
    native_record_ids,
    now_iso,
    poster_url_from_item,
    read_drop_summary,
    read_progress,
    record_id,
    record_read_drop,
    reset_read_drop_report,
    stremio_id_for_item,
    stremio_write_id_for_item,
    tmdb_metadata_provider,
)
from ._feed import library_records
from providers.sync._log import log as cw_log


def _image_url(detail: Mapping[str, Any], kind: str) -> str:
    images = detail.get("images")
    image_map = images if isinstance(images, Mapping) else {}
    rows = image_map.get(kind)
    if not isinstance(rows, list):
        return ""
    for row in rows:
        if isinstance(row, Mapping):
            url = str(row.get("url") or "").strip()
            if url:
                return url
    return ""

def _is_listed(record: Mapping[str, Any]) -> bool:
    return record.get("removed") is False and record.get("temp") is False


def _metadata_enriched(adapter: Any, item: Mapping[str, Any], typ: str, *, write: bool = False) -> dict[str, Any]:
    out = dict(item)
    stremio_id = stremio_id_for_item(out)
    ids = merge_ids(ids_from(out), imdb_ids_from_item(out))
    if stremio_id:
        if not str(out.get("poster") or out.get("poster_url") or "").strip():
            out["poster"] = poster_url_from_item(out, stremio_id)
        if (imdb_id(stremio_id) or not write) and str(ids.get("tmdb") or "").strip():
            return out
    provider = tmdb_metadata_provider(adapter)
    if provider is None:
        return out
    lookup = {k: str(ids.get(k) or "").strip() for k in ("tmdb", "imdb", "tvdb") if str(ids.get(k) or "").strip()}
    title = str(out.get("series_title") or out.get("show_title") or out.get("title") or "").strip()
    if title:
        lookup["title"] = title
    if out.get("year"):
        lookup["year"] = str(out.get("year"))
    if not lookup:
        return out
    entity = "tv" if typ in {"show", "series", "tv"} else "movie"
    try:
        detail = provider.fetch(entity=entity, ids=lookup, need={"poster": True, "backdrop": False, "ids": True})
    except Exception:
        return out
    if not isinstance(detail, Mapping) or (write and str(detail.get("type") or entity) != entity):
        return out
    detail_ids = detail.get("ids")
    ids_map: Mapping[str, Any] = detail_ids if isinstance(detail_ids, Mapping) else {}
    portable_ids: dict[str, Any] = {}
    tmdb = str(ids_map.get("tmdb") or "").strip()
    if tmdb:
        portable_ids["tmdb"] = tmdb
    found = imdb_id(ids_map.get("imdb"))
    if found:
        portable_ids["imdb"] = found
    tvdb = str(ids_map.get("tvdb") or "").strip()
    if tvdb:
        portable_ids["tvdb"] = tvdb
    if portable_ids:
        out_ids_raw = out.get("ids")
        out_ids: Mapping[str, Any] = out_ids_raw if isinstance(out_ids_raw, Mapping) else {}
        merged = dict(out_ids)
        for key, value in portable_ids.items():
            merged.setdefault(key, value)
        out["ids"] = merged
    if not str(out.get("title") or out.get("series_title") or "").strip() and str(detail.get("title") or "").strip():
        out["title"] = str(detail.get("title") or "").strip()
    if not str(out.get("poster") or out.get("poster_url") or "").strip():
        poster = poster_url_from_item(out, found or stremio_id) or _image_url(detail, "poster")
        if poster:
            out["poster"] = poster
    return out


def build_index(adapter: Any, **kwargs: Any) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    reset_read_drop_report(adapter, "watchlist")
    records = library_records(adapter)
    tick = read_progress(adapter, "watchlist", len(records))
    for done, record in enumerate(records):
        tick(done)
        if not _is_listed(record):
            continue
        typ = str(record.get("type") or "").strip().lower()
        if typ not in {"movie", "series", "show"}:
            continue
        ids, drop_reason = native_record_ids(adapter, record)
        if not ids:
            record_read_drop(adapter, "watchlist", record, drop_reason or "unsupported_stremio_id", requires_id="tmdb_api_key" if drop_reason == "bare_numeric_id_unverified" else "known_native_id")
            continue
        item = item_from_movie_record(record) if typ == "movie" else item_from_series_record(record)
        if item:
            item = _metadata_enriched(adapter, item, "show" if typ in {"series", "show"} else "movie")
            created = iso_from_epoch_ms(record.get("_ctime")) if (epoch_ms(record.get("_ctime")) or 0) > 0 else None
            if created:
                item["added_at"] = created
            out[canonical_item_key(item)] = item
    tick(len(records))
    summary = read_drop_summary(adapter, "watchlist")
    if int(summary.get("dropped") or 0):
        cw_log("STREMIO", "watchlist", "warn", "index_rows_dropped", indexed=len(out), **summary)
    return out


def _unresolved(item: Mapping[str, Any], reason: str, key: str | None = None) -> dict[str, Any]:
    out = {"status": "unresolved", "reason": reason, "item": id_minimal(item)}
    if key:
        out["key"] = key
        out["canonical_key"] = key
    return out


def _apply_membership(record: dict[str, Any], item: Mapping[str, Any], listed: bool) -> None:
    poster = poster_url_from_item(item, record.get("_id"))
    if poster and not str(record.get("poster") or "").strip():
        record["poster"] = poster
    record["removed"] = not listed
    record["temp"] = False
    record["_mtime"] = now_iso()


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, True, dry_run=dry_run)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, False, dry_run=dry_run)


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], listed: bool, *, dry_run: bool = False) -> dict[str, Any]:
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    attempted = 0
    planned: list[tuple[str, dict[str, Any], str, str, str | None]] = []

    def failed(key: str, item: Mapping[str, Any]) -> None:
        entry = {"status": "failed", "reason": "stremio_watchlist_write_failed", "item": id_minimal(item), "key": key, "canonical_key": key}
        unresolved.append(entry)
        results.append(entry)

    for raw in [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]:
        typ = str(id_minimal(raw).get("type") or raw.get("type") or "").strip().lower()
        raw_key = canonical_item_key(raw)
        if typ in {"episode", "episodes", "season", "seasons"}:
            entry = _unresolved(raw, "stremio_watchlist_type_unsupported", raw_key)
            unresolved.append(entry)
            results.append(entry)
            continue
        legacy_id = stremio_write_id_for_item(raw)
        item = _metadata_enriched(adapter, raw, typ, write=True)
        key = canonical_item_key(item)
        stremio_id = stremio_write_id_for_item(item)
        if not stremio_id or typ not in {"movie", "show", "series", "tv"}:
            entry = _unresolved(item, "stremio_id_missing", key)
            unresolved.append(entry)
            results.append(entry)
            continue
        attempted += 1
        if dry_run:
            confirmed.append(key)
            results.append({"status": "dry_run", "item": id_minimal(item), "canonical_key": key})
            continue
        planned.append((key, item, typ, stremio_id, legacy_id if legacy_id and legacy_id != stremio_id else None))

    for start in range(0, len(planned), WRITE_CHUNK):
        batch = planned[start:start + WRITE_CHUNK]
        ids = list(dict.fromkeys([row[3] for row in batch] + [row[4] for row in batch if row[4]]))
        try:
            current = datastore_get(adapter, ids=ids, all_records=False)
        except Exception:
            for key, item, *_rest in batch:
                failed(key, item)
            continue

        selected: dict[str, tuple[dict[str, Any], list[tuple[str, dict[str, Any]]]]] = {}
        for key, item, typ, stremio_id, legacy_id in batch:
            found = pick_record(current, stremio_id, legacy_id)
            if found is None and not listed:
                results.append({"status": "skipped", "reason": "already_absent", "item": id_minimal(item), "canonical_key": key})
                continue
            rid = record_id(found) if found else stremio_id
            if rid not in selected:
                record = found or default_record(stremio_id, "movie" if typ == "movie" else "series", item)
                if not isinstance(record.get("state"), dict):
                    record["state"] = {}
                selected[rid] = (record, [])
            record, applied = selected[rid]
            _apply_membership(record, item, listed)
            applied.append((key, item))

        written = list(selected.values())
        if written:
            try:
                datastore_put(adapter, [record for record, _ops in written])
            except Exception:
                retried = []
                for record, ops in written:
                    try:
                        datastore_put(adapter, [record])
                    except Exception:
                        for key, item in ops:
                            failed(key, item)
                        continue
                    retried.append((record, ops))
                written = retried
        for _record, ops in written:
            for key, item in ops:
                confirmed.append(key)
                results.append({"status": "applied", "item": id_minimal(item), "canonical_key": key})
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed, unresolved_keys=unresolved_keys(unresolved, canonical_item_key), unresolved=unresolved, results=results, attempted=attempted)
