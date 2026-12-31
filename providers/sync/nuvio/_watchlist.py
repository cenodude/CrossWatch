# providers/sync/nuvio/_watchlist.py
# CrossWatch Nuvio Library watchlist functions
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.interactive_reads import accepted_result, replaying, replace_retained

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.id_map import ids_from, minimal as id_minimal, unified_keys_from_ids

from providers.sync._log import log as cw_log
from providers.sync.stremio._common import read_progress

from ._common import canonical_item_key, enrich_external_ids, epoch_ms, iso_from_epoch_ms, item_alias_keys, library_lock, make_item, on_watchlist, payload_item_key, pull_library_rows, resolve_content_id_for_item, rpc, selected_profile_id, unresolved_result_keys

_METADATA_FIELDS = (
    "name",
    "poster",
    "poster_shape",
    "background",
    "description",
    "release_info",
    "imdb_rating",
    "genres",
    "addon_base_url",
    "added_at",
)
WRITE_BATCH = 500


def _info(event: str, **fields: Any) -> None:
    cw_log("NUVIO", "watchlist", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("NUVIO", "watchlist", "warn", event, **fields)


def _item_from_row(adapter: Any, row: Mapping[str, Any]) -> tuple[str | None, dict[str, Any] | None, str | None]:
    ctype = str(row.get("content_type") or "").strip().lower()
    if ctype not in {"movie", "series", "show"}:
        return None, None, "nuvio_id_missing"
    item = make_item(content_id=row.get("content_id"), content_type="series" if ctype in {"series", "show"} else "movie", title=row.get("name") or row.get("title"), year=row.get("release_info"))
    if not item:
        return None, None, "nuvio_id_missing"
    if item.get("type") == "episode":
        return None, None, "nuvio_id_missing"
    if ctype in {"series", "show"}:
        item["type"] = "show"
        item.pop("season", None)
        item.pop("episode", None)
    item["_nuvio_content_id"] = str(row.get("content_id") or "").strip()
    item["_nuvio_profile_id"] = row.get("profile_id")
    for field in _METADATA_FIELDS:
        if field in row:
            item[f"_nuvio_{field}"] = row.get(field)
    if (epoch_ms(row.get("added_at")) or 0) > 0:
        item["added_at"] = iso_from_epoch_ms(row.get("added_at"))
    item = enrich_external_ids(adapter, item, entity="tv" if item.get("type") == "show" else "movie")
    key = canonical_item_key(item)
    if not key or key == "unknown:":
        return None, None, "nuvio_id_missing"
    return key, item, None


def _remote_for_row(row: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for field in _METADATA_FIELDS:
        value = row.get(field)
        if value not in (None, ""):
            out[field] = value
    out["content_id"] = str(row.get("content_id") or "").strip()
    out["content_type"] = str(row.get("content_type") or "movie").strip().lower() or "movie"
    if not out.get("name"):
        out["name"] = str(row.get("title") or "Untitled").strip() or "Untitled"
    out["poster_shape"] = str(out.get("poster_shape") or "POSTER").strip().upper() or "POSTER"
    if not isinstance(out.get("genres"), list):
        out["genres"] = []
    return out


def _tmdb_metadata_api_key(adapter: Any) -> str:
    cfg = getattr(adapter, "config", {}) or {}
    if not isinstance(cfg, Mapping):
        return ""
    tmdb_obj = cfg.get("tmdb")
    tmdb: Mapping[str, Any] = tmdb_obj if isinstance(tmdb_obj, Mapping) else {}
    metadata_obj = cfg.get("metadata")
    metadata: Mapping[str, Any] = metadata_obj if isinstance(metadata_obj, Mapping) else {}
    return str(tmdb.get("api_key") or metadata.get("tmdb_api_key") or "").strip()


def _tmdb_metadata_locale(adapter: Any) -> str:
    cfg = getattr(adapter, "config", {}) or {}
    if not isinstance(cfg, Mapping):
        return "en-US"
    metadata_obj = cfg.get("metadata")
    metadata: Mapping[str, Any] = metadata_obj if isinstance(metadata_obj, Mapping) else {}
    ui_obj = cfg.get("ui")
    ui: Mapping[str, Any] = ui_obj if isinstance(ui_obj, Mapping) else {}
    return str(metadata.get("locale") or ui.get("locale") or "en-US").strip() or "en-US"


def _image_url(meta: Mapping[str, Any], kind: str) -> str:
    images_obj = meta.get("images")
    images: Mapping[str, Any] = images_obj if isinstance(images_obj, Mapping) else {}
    rows = images.get(kind)
    if not isinstance(rows, list):
        return ""
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        url = str(row.get("url") or "").strip()
        if url:
            return url
    return ""


def _tmdb_enrichment(adapter: Any, item: Mapping[str, Any], *, content_id: str, content_type: str) -> dict[str, Any]:
    if not content_id.startswith("tmdb:"):
        return {}
    tmdb_id = content_id.split(":", 1)[1].strip()
    if not tmdb_id.isdigit():
        return {}
    api_key = _tmdb_metadata_api_key(adapter)
    if not api_key:
        return {}

    locale = _tmdb_metadata_locale(adapter)
    ids = ids_from(item)
    try:
        from api.metaAPI import get_meta

        data = get_meta(
            api_key,
            "tv" if content_type == "series" else "movie",
            tmdb_id,
            ".cache",
            need={
                "title": True,
                "year": True,
                "overview": True,
                "genres": True,
                "poster": True,
                "backdrop": True,
            },
            locale=locale,
            title=str(item.get("title") or item.get("series_title") or item.get("name") or "").strip() or None,
            year=item.get("year") or item.get("series_year"),
            imdb_id=ids.get("imdb"),
            tvdb_id=ids.get("tvdb"),
        )
    except Exception as exc:
        _warn("tmdb_enrichment_failed", error_type=exc.__class__.__name__)
        return {}
    if not isinstance(data, Mapping):
        return {}

    out: dict[str, Any] = {}
    title = data.get("title")
    if title:
        out["name"] = str(title)
    poster = _image_url(data, "poster")
    if poster:
        out["poster"] = poster
    backdrop = _image_url(data, "backdrop")
    if backdrop:
        out["background"] = backdrop
    overview = str(data.get("overview") or "").strip()
    if overview:
        out["description"] = overview
    year = data.get("year")
    if year not in (None, ""):
        out["release_info"] = str(year)
    genres = [str(g) for g in (data.get("genres") or []) if str(g or "").strip()]
    if genres:
        out["genres"] = genres
    return out


def _remote_for_item(adapter: Any, item: Mapping[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    content_id = resolve_content_id_for_item(adapter, item)
    if not content_id:
        return None, "nuvio_id_missing"
    typ = str(item.get("type") or "").strip().lower()
    if typ in {"episode", "season"}:
        return None, "nuvio_id_missing"
    content_type = "series" if typ in {"show", "series", "tv"} else "movie"
    title = str(item.get("title") or item.get("series_title") or item.get("name") or "Untitled").strip() or "Untitled"
    out: dict[str, Any] = {
        "content_id": content_id,
        "content_type": content_type,
        "name": title,
        "poster_shape": "POSTER",
        "genres": [],
    }
    year = item.get("year") or item.get("series_year")
    if year not in (None, ""):
        out["release_info"] = str(year)
    added_at = epoch_ms(item.get("listed_at") or item.get("added_at") or item.get("watched_at"))
    if added_at is not None:
        out["added_at"] = int(added_at)
    enriched = _tmdb_enrichment(adapter, item, content_id=content_id, content_type=content_type)
    for key, value in enriched.items():
        if out.get(key) in (None, "", []) and value not in (None, "", []):
            out[key] = value
    return out, None


def _verify_key_for_item(adapter: Any, item: Mapping[str, Any]) -> str:
    content_id = resolve_content_id_for_item(adapter, item)
    if not content_id:
        return canonical_item_key(item)
    typ = str(item.get("type") or "").strip().lower()
    content_type = "series" if typ in {"show", "series", "tv"} else "movie"
    return payload_item_key({"content_id": content_id, "content_type": content_type}) or canonical_item_key(item)


def build_index(adapter: Any, *, reporting: bool = False) -> dict[str, dict[str, Any]]:
    rows = pull_library_rows(adapter)
    out: dict[str, dict[str, Any]] = {}
    skipped = 0
    other_status = 0
    tick = read_progress(adapter, "watchlist", len(rows), enabled=reporting)
    for done, row in enumerate(rows):
        tick(done)
        if not on_watchlist(row):
            other_status += 1
            continue
        key, item, reason = _item_from_row(adapter, row)
        if not key or not item:
            if reason:
                skipped += 1
                _warn("row_skipped", reason=reason)
            continue
        out[key] = item
    tick(len(rows))
    _info("index_done", count=len(out), rows=len(rows), skipped=skipped, other_status=other_status)
    return out


def sync_index(adapter: Any) -> dict[str, dict[str, Any]]:
    from ._history import add_tmdb_ids

    index = build_index(adapter, reporting=True)
    add_tmdb_ids(adapter, index.values(), lambda _done: None, 0)
    return {canonical_item_key(item): item for item in index.values()}


def _keyed_rows(adapter: Any, rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        key, _item, _reason = _item_from_row(adapter, row)
        if key and (key not in out or on_watchlist(row) and not on_watchlist(out[key])):
            out[key] = row
    return out


def _existing_row(keyed: Mapping[str, dict[str, Any]], item: Mapping[str, Any], *keys: str) -> dict[str, Any] | None:
    found = [keyed[key] for key in dict.fromkeys((*keys, *item_alias_keys(item))) if key in keyed]
    return next((row for row in found if on_watchlist(row)), found[0] if found else None)


def _with_imdb_id(adapter: Any, item: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    ids = dict(ids_from(item))
    if not ids.get("imdb"):
        entity = "movie" if payload["content_type"] == "movie" else "tv"
        found = enrich_external_ids(adapter, {"ids": ids, "_nuvio_content_id": payload["content_id"]}, entity=entity)
        ids = dict(found.get("ids") or {})
    return {"type": id_minimal(item).get("type"), "ids": ids}


def _push_rows(adapter: Any, rows: Mapping[tuple[str, str], Mapping[str, Any]]) -> set[tuple[str, str]]:
    failed: set[tuple[str, str]] = set()
    pending = list(rows)
    for start in range(0, len(pending), WRITE_BATCH):
        batch = pending[start:start + WRITE_BATCH]
        try:
            rpc(adapter, "sync_push_library_items", {"p_profile_id": selected_profile_id(adapter), "p_items": [dict(rows[key]) for key in batch]})
        except Exception as exc:
            _warn("write_failed", op="add", error_type=exc.__class__.__name__, count=len(batch))
            failed.update(batch)
    return failed


def _delete_rows(adapter: Any, keys: list[tuple[str, str]]) -> set[tuple[str, str]]:
    failed: set[tuple[str, str]] = set()
    for start in range(0, len(keys), WRITE_BATCH):
        batch = keys[start:start + WRITE_BATCH]
        try:
            rpc(adapter, "sync_delete_library_items", {
                "p_profile_id": selected_profile_id(adapter),
                "p_keys": [{"content_id": content_id, "content_type": content_type} for content_type, content_id in batch],
            })
        except Exception as exc:
            _warn("write_failed", op="remove", error_type=exc.__class__.__name__, count=len(batch))
            failed.update(batch)
    return failed


def _merge_metadata(existing: Mapping[str, Any] | None, incoming: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(existing or {})
    for key, value in incoming.items():
        if out.get(key) in (None, "", []) and value not in (None, "", []):
            out[key] = value
    if not out.get("name"):
        out["name"] = "Untitled"
    if not out.get("poster_shape"):
        out["poster_shape"] = "POSTER"
    if not isinstance(out.get("genres"), list):
        out["genres"] = []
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
    with library_lock(adapter):
        rows = [dict(row) for row in pull_library_rows(adapter)]
        keyed = _keyed_rows(adapter, rows)
        imdb_rows = any(str(row.get("content_id") or "").startswith("tt") for row in rows)
        unresolved: list[dict[str, Any]] = []
        results: list[dict[str, Any]] = []
        writes: dict[tuple[str, str], dict[str, Any]] = {}
        pending: list[tuple[dict[str, Any], str, str, tuple[str, str]]] = []
        created: set[tuple[str, str]] = set()
        confirmed_destinations: dict[str, dict[str, Any]] = {}

        for item in src:
            key = canonical_item_key(item)
            payload, reason = _remote_for_item(adapter, item)
            row = _existing_row(keyed, _with_imdb_id(adapter, item, payload) if imdb_rows else item, payload_item_key(payload), key) if payload else None
            if row is not None and not on_watchlist(row):
                payload, reason = None, "nuvio_other_library_status"
            if payload is None:
                entry = {"status": "unresolved", "reason": reason or "nuvio_id_missing", "item": id_minimal(item), "key": key, "canonical_key": key}
                unresolved.append(entry)
                results.append(entry)
                continue
            existing = _remote_for_row(row) if row is not None else None
            merged = _merge_metadata(existing, payload)
            identity = _library_row_identity(merged)
            verify_key = payload_item_key(merged) or key
            if row is None:
                row = {}
                rows.append(row)
                keyed[verify_key] = row
                created.add(identity)
            if existing != merged:
                row.update(merged)
                writes[identity] = merged
            pending.append((item, key, verify_key, identity))
            results.append({"status": "pending" if not dry_run else "dry_run", "item": id_minimal(item), "canonical_key": key})

        attempted = len(pending)
        if dry_run:
            return _result(len(unresolved) == 0, attempted, attempted, [], unresolved, results, 0, dry_run=True)
        failed = _push_rows(adapter, writes)
        for item, key, _verify_key, identity in pending:
            if identity in failed:
                unresolved.append({"status": "failed", "reason": "nuvio_library_write_failed", "item": id_minimal(item), "key": key, "canonical_key": key})
        sent = [entry for entry in pending if entry[3] not in failed]

        if replaying():
            accepted = [key for _item, key, _verify_key, _identity in sent]
            replace_retained(pull_library_rows, [row for row in rows if _library_row_identity(row) not in failed & created])
            return accepted_result(_result(not unresolved, len(accepted), attempted, accepted, unresolved, results, 0), accepted)

        after = build_index(adapter) if sent else {}
        confirmed = []
        for item, key, verify_key, identity in sent:
            if verify_key in after:
                confirmed.append(key)
                confirmed_destinations[key] = {
                    "key": verify_key,
                    "item": dict(after[verify_key]),
                    "status": "added" if identity in created else "existing",
                }
            else:
                unresolved.append({"status": "failed", "reason": "nuvio_library_verification_failed", "item": id_minimal(item), "key": key, "canonical_key": key})
        ok = len(unresolved) == 0
        _info("write_done", op="add", ok=ok, attempted=attempted, written=len(writes) - len(failed), confirmed=len(confirmed), unresolved=len(unresolved))
        return _result(ok, len(confirmed), attempted, confirmed, unresolved, results, 0, confirmed_destinations=confirmed_destinations)


def _library_row_identity(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row.get("content_type") or ""), str(row.get("content_id") or "")


def _removal_row_for_item(
    adapter: Any,
    item: Mapping[str, Any],
    current: Mapping[int, Mapping[str, Any]],
) -> tuple[int | None, str | None]:
    typ = id_minimal(item)["type"]
    wanted = unified_keys_from_ids(ids_from(item))
    if typ not in {"movie", "show"} or not wanted:
        return None, "nuvio_id_missing"
    candidates = {index: row for index, row in current.items() if row.get("type") == typ}
    native_id = str(item.get("_nuvio_content_id") or item.get("content_id") or "").strip()
    if native_id:
        native = [index for index, row in candidates.items() if row.get("_nuvio_content_id") == native_id]
        if native:
            return (native[0], None) if len(native) == 1 else (None, "nuvio_id_ambiguous")
    tokens = {index: unified_keys_from_ids(ids_from(row)) for index, row in candidates.items()}
    matches = [index for index, keys in tokens.items() if wanted & keys]
    if not matches:
        resolved = _verify_key_for_item(adapter, item)
        matches = [index for index, keys in tokens.items() if resolved in keys]
    if len(matches) > 1:
        return None, "nuvio_id_ambiguous"
    if not matches:
        return None, None
    matched = matches[0]
    wanted_ids = dict(token.split(":", 1) for token in wanted)
    matched_ids = dict(token.split(":", 1) for token in tokens[matched])
    if any(wanted_ids[name] != matched_ids[name] for name in wanted_ids.keys() & matched_ids.keys()):
        return None, "nuvio_id_conflict"
    return matched, None


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    src = [dict(x or {}) for x in items or [] if isinstance(x, Mapping)]
    with library_lock(adapter):
        rows = pull_library_rows(adapter)
        current: dict[int, dict[str, Any]] = {}
        for index, row in enumerate(rows):
            if not on_watchlist(row):
                continue
            _, parsed, _ = _item_from_row(adapter, row)
            if parsed:
                current[index] = parsed
        unresolved: list[dict[str, Any]] = []
        results: list[dict[str, Any]] = []
        attempted = 0
        skipped = 0
        pending_keys: list[str] = []
        verify_keys: list[tuple[str, str]] = []
        pending_items: list[dict[str, Any]] = []

        for item in src:
            key = canonical_item_key(item)
            if not key or key == "unknown:":
                entry = {"status": "unresolved", "reason": "nuvio_id_missing", "item": id_minimal(item), "key": key, "canonical_key": key}
                unresolved.append(entry)
                results.append(entry)
                continue
            row_index, reason = _removal_row_for_item(adapter, item, current)
            if reason:
                entry = {"status": "unresolved", "reason": reason, "item": id_minimal(item), "key": key, "canonical_key": key}
                unresolved.append(entry)
                results.append(entry)
                continue
            if row_index is None:
                skipped += 1
                results.append({"status": "skipped", "reason": "already_absent", "item": id_minimal(item), "canonical_key": key})
                continue
            attempted += 1
            verify_key = _library_row_identity(rows[row_index])
            current.pop(row_index, None)
            pending_keys.append(key)
            verify_keys.append(verify_key)
            pending_items.append(item)
            results.append({"status": "pending" if not dry_run else "dry_run", "item": id_minimal(item), "canonical_key": key})

        if dry_run:
            return _result(len(unresolved) == 0, attempted, attempted, [], unresolved, results, skipped, dry_run=True)
        failed = _delete_rows(adapter, verify_keys)
        for item, key, verify_key in zip(pending_items, pending_keys, verify_keys):
            if verify_key in failed:
                unresolved.append({"status": "failed", "reason": "nuvio_library_write_failed", "item": id_minimal(item), "key": key, "canonical_key": key})
        sent = [entry for entry in zip(pending_items, pending_keys, verify_keys) if entry[2] not in failed]

        if replaying():
            gone = {verify_key for _item, _key, verify_key in sent}
            replace_retained(pull_library_rows, [row for row in rows if _library_row_identity(row) not in gone])
            accepted = [key for _item, key, _verify_key in sent]
            return _result(not unresolved, len(accepted), attempted, accepted, unresolved, results, skipped)

        after = {_library_row_identity(row) for row in pull_library_rows(adapter)} if sent else set()
        confirmed: list[str] = []
        for item, key, verify_key in sent:
            if key and verify_key not in after:
                confirmed.append(key)
            else:
                unresolved.append({"status": "failed", "reason": "nuvio_library_verification_failed", "item": id_minimal(item), "key": key, "canonical_key": key})
        ok = len(unresolved) == 0
        _info("write_done", op="remove", ok=ok, attempted=attempted, confirmed=len(confirmed), skipped=skipped, unresolved=len(unresolved))
        return _result(ok, len(confirmed), attempted, confirmed, unresolved, results, skipped)
