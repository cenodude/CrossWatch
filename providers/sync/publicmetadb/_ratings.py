# /providers/sync/publicmetadb/_ratings.py
# PUBLICMETADB Module for ratings functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import time
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Mapping, Protocol, cast

from cw_platform import manual_mode
from cw_platform.id_map import canonical_key, minimal as id_minimal

from .._log import log as cw_log
from . import _common
from .._tmdb_lookup import tmdb_resolver
from ._common import as_int, cfg_section, media_type_for_item, read_json, state_file, tmdb_id_for_item, write_json


def _dbg(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "ratings", "debug", event, **fields)


def _info(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "ratings", "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log("PUBLICMETADB", "ratings", "warn", event, **fields)


class _ResponseLike(Protocol):
    status_code: int
    text: str


def _shadow_path():
    return state_file("publicmetadb_ratings.shadow.json")


def _quota_path():
    return state_file("publicmetadb_ratings.quota.json")


def _shadow_load() -> dict[str, Any]:
    doc = read_json(_shadow_path())
    if not isinstance(doc.get("items"), dict):
        doc["items"] = {}
    doc["items"] = {
        _item_key(rec["item"], label=rec.get("label")) if isinstance(rec, Mapping) and isinstance(rec.get("item"), Mapping) and rec["item"] else key: rec
        for key, rec in doc["items"].items()
    }
    return doc


def _shadow_save(items: Mapping[str, Any]) -> None:
    write_json(_shadow_path(), {"items": dict(items)})


@lru_cache(maxsize=32)
def _account_digest(api_key: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", api_key.encode("utf-8"), b"crosswatch/publicmetadb/account", 600_000).hex()[:16]


def _account_path(adapter: Any) -> Path:
    digest = _account_digest(str(cfg_section(adapter).get("api_key") or ""))
    return _common._state_dir() / f"publicmetadb_ratings.account.{digest}.json"


def _account_load(adapter: Any) -> dict[str, Any]:
    try:
        doc = json.loads(_account_path(adapter).read_text("utf-8"))
    except (OSError, ValueError):
        doc = {}
    items = doc.get("items") if isinstance(doc, dict) else None
    return {"contributor": str((doc if isinstance(doc, dict) else {}).get("contributor") or ""),
            "items": dict(items) if isinstance(items, dict) else {}}


def _account_save(adapter: Any, doc: Mapping[str, Any]) -> None:
    path = _account_path(adapter)
    tmp = path.with_name(f"{path.name}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps(dict(doc), ensure_ascii=False, separators=(",", ":"), sort_keys=True), "utf-8")
        tmp.replace(path)
    except OSError as e:
        _warn("account_state_write_failed", error=type(e).__name__)


def _quota_limit(adapter: Any, bucket: str) -> int:
    key = "ratings_update_per_hour" if bucket == "update" else "ratings_submit_per_hour"
    default = 100 if bucket == "update" else 200
    try:
        val = int(getattr(adapter.cfg, key, default) or default)
    except Exception:
        val = default
    ceiling = 100 if bucket == "update" else 200
    return max(1, min(val, ceiling))


def _quota_take(adapter: Any, bucket: str) -> bool:
    now = int(time.time())
    doc = read_json(_quota_path())
    if not isinstance(doc.get("buckets"), dict):
        doc["buckets"] = {}
    buckets: dict[str, Any] = dict(doc.get("buckets") or {})
    cur_obj = buckets.get(bucket)
    cur: Mapping[str, Any] = cur_obj if isinstance(cur_obj, Mapping) else {}
    start = int(cur.get("window_start") or now)
    count = int(cur.get("count") or 0)
    if now - start >= 3600:
        start = now
        count = 0
    limit = _quota_limit(adapter, bucket)
    if count >= limit:
        _warn("quota_limited", bucket=bucket, count=count, limit=limit)
        buckets[bucket] = {"window_start": start, "count": count, "limit": limit}
        write_json(_quota_path(), {"buckets": buckets})
        return False
    buckets[bucket] = {"window_start": start, "count": count + 1, "limit": limit}
    write_json(_quota_path(), {"buckets": buckets})
    return True


def _label(adapter: Any, item: Mapping[str, Any] | None = None) -> str:
    raw = (item or {}).get("label") or (item or {}).get("rating_label")
    if not raw:
        raw = cfg_section(adapter).get("ratings_label") or "Overall"
    label = str(raw or "").strip()
    return label or "Overall"


def _item_key(item: Mapping[str, Any], *, label: str | None = None) -> str:
    base = canonical_key(id_minimal(item))
    lab = str(label or item.get("label") or item.get("rating_label") or "Overall").strip().lower()
    return f"{base}#rating:{lab or 'overall'}"


def _show_tmdb_for_item(item: Mapping[str, Any]) -> int | None:
    show_ids_obj = item.get("show_ids")
    show_ids: Mapping[str, Any] = show_ids_obj if isinstance(show_ids_obj, Mapping) else {}
    return as_int(show_ids.get("tmdb")) or tmdb_id_for_item(item)


def _valid_rating(value: Any) -> int | None:
    try:
        n = float(str(value).strip())
    except Exception:
        return None
    if n > 10 and n <= 100:
        n = n / 10.0
    i = int(round(n))
    return i if 1 <= i <= 10 else None


def _score_from_rating(value: Any) -> int | None:
    rating = _valid_rating(value)
    if rating is None:
        return None
    return max(0, min(100, int(rating) * 10))


def _rating_from_score(value: Any) -> int | None:
    try:
        score = float(str(value).strip())
    except Exception:
        return None
    if score < 0 or score > 100:
        return None
    return max(1, min(10, int(round(score / 10.0))))


def _response_rating(item: Mapping[str, Any] | None, fallback: Any) -> int | None:
    if isinstance(item, Mapping):
        for key in ("score", "rating"):
            if item.get(key) is not None:
                rating = _rating_from_score(item.get(key))
                if rating is not None:
                    return rating
    return _valid_rating(fallback)


def _rating_id(item: Mapping[str, Any]) -> str | None:
    rid = str(item.get("_publicmetadb_rating_id") or item.get("rating_id") or "").strip()
    return rid or None


def _rows(data: Any) -> list[Any]:
    if isinstance(data, list):
        return data
    if not isinstance(data, Mapping):
        return []
    for key in ("items", "results", "data"):
        val = data.get(key)
        if isinstance(val, list):
            return val
    return []


def _to_minimal(row: Mapping[str, Any], *, episode_rating: bool) -> dict[str, Any] | None:
    tmdb = tmdb_id_for_item(row)
    rating = _response_rating(row, None)
    if tmdb is None or rating is None:
        return None
    label = str(row.get("label") or "Overall").strip() or "Overall"
    rid = str(row.get("id") or row.get("rating_id") or "").strip()

    if episode_rating:
        season = as_int(next((v for v in (row.get("season"), row.get("season_number")) if v is not None), None))
        episode = as_int(row.get("episode") or row.get("episode_number"))
        if season is None or episode is None:
            return None
        out: dict[str, Any] = {
            "type": "episode",
            "show_ids": {"tmdb": str(tmdb)},
            "season": season,
            "episode": episode,
            "rating": rating,
            "label": label,
        }
    else:
        media = str(row.get("media_type") or row.get("type") or "").strip().lower()
        typ = "show" if media == "tv" else "movie"
        out = {"type": typ, "ids": {"tmdb": str(tmdb)}, "rating": rating, "label": label}

    rated_at = row.get("rated_at") or row.get("created") or row.get("created_at")
    if rated_at:
        out["rated_at"] = str(rated_at)
    mini = id_minimal(out)
    if rid:
        mini["rating_id"] = rid
        mini["_publicmetadb_rating_id"] = rid
    mini["label"] = label
    return mini


def _remote_lookup_params(item: Mapping[str, Any]) -> tuple[str | None, dict[str, Any] | None]:
    mini = id_minimal(item)
    typ = str(mini.get("type") or item.get("type") or "").strip().lower()
    label = str(mini.get("label") or item.get("label") or "Overall").strip() or "Overall"
    if typ == "episode":
        tmdb = _show_tmdb_for_item(mini) or _show_tmdb_for_item(item)
        season = as_int(mini.get("season") or item.get("season"))
        episode = as_int(mini.get("episode") or item.get("episode"))
        if tmdb is None or season is None or episode is None:
            return None, None
        return (
            "/api/external/episode-ratings",
            {
                "tmdb_id": int(tmdb),
                "media_type": "tv",
                "season": int(season),
                "episode": int(episode),
                "label": label,
            },
        )

    tmdb = tmdb_id_for_item(mini) or tmdb_id_for_item(item)
    if tmdb is None:
        return None, None
    media = media_type_for_item(mini)
    if media not in ("movie", "tv"):
        media = "movie"
    return (
        "/api/external/ratings",
        {"tmdb_id": int(tmdb), "media_type": media, "label": label},
    )


def _title_rows(adapter: Any, item: Mapping[str, Any], label: str) -> list[Mapping[str, Any]]:
    path, params = _remote_lookup_params({**item, "label": label})
    if not path or not params:
        return []
    rows = [row for row in _rows(adapter.client.get_json(path, params=params)) if isinstance(row, Mapping)]
    return [row for row in rows if str(row.get("label") or "Overall").strip().lower() == label.lower()]


def _own_row(adapter: Any, item: Mapping[str, Any], label: str, account: dict[str, Any], *, conflict: bool = False) -> Mapping[str, Any] | None:
    rows = _title_rows(adapter, item, label)
    if conflict and len(rows) == 1 and not account["contributor"]:
        account["contributor"] = str(rows[0].get("contributor") or "")
        return rows[0]
    if not account["contributor"]:
        return None
    return next((row for row in rows if str(row.get("contributor") or "") == account["contributor"]), None)


def _learn_contributor(adapter: Any, item: Mapping[str, Any], label: str, rid: str, account: dict[str, Any]) -> None:
    if account["contributor"] or not rid:
        return
    for row in _title_rows(adapter, item, label):
        if str(row.get("id") or "") == rid:
            account["contributor"] = str(row.get("contributor") or "")
            return


def _rating_path(item: Mapping[str, Any]) -> str:
    return "/api/external/episode-ratings" if str(item.get("type") or "").lower() == "episode" else "/api/external/ratings"


def _refresh_shadow_entry(adapter: Any, entry: Mapping[str, Any]) -> dict[str, Any] | None:
    item_obj = entry.get("item")
    item: Mapping[str, Any] = item_obj if isinstance(item_obj, Mapping) else entry
    rid = str(entry.get("id") or item.get("_publicmetadb_rating_id") or item.get("rating_id") or "").strip()
    if not rid:
        return None
    path, params = _remote_lookup_params(item)
    if not path or not params:
        return None

    try:
        data = adapter.client.get_json(path, params=params)
    except Exception as e:
        _dbg("shadow_refresh_failed", error=f"{type(e).__name__}: {e}")
        return None

    episode_rating = path.endswith("/episode-ratings")
    for row in _rows(data):
        if not isinstance(row, Mapping):
            continue
        remote_id = str(row.get("id") or row.get("rating_id") or "").strip()
        if remote_id != rid:
            continue
        mini = _to_minimal(row, episode_rating=episode_rating)
        if not mini:
            return None
        label = str(mini.get("label") or item.get("label") or entry.get("label") or "Overall").strip() or "Overall"
        mini["label"] = label
        mini["rating_id"] = rid
        mini["_publicmetadb_rating_id"] = rid
        return {"id": rid, "label": label, "item": mini}
    return None


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    shadow = _shadow_load()
    raw: dict[str, Any] = dict(shadow.get("items") or {})
    out: dict[str, dict[str, Any]] = {}
    remote_ids: dict[str, Any] = {}
    for key, entry in raw.items():
        if isinstance(entry, Mapping):
            refreshed = _refresh_shadow_entry(adapter, entry)
            if isinstance(refreshed, Mapping):
                entry = refreshed
            item_obj = entry.get("item")
            item: Mapping[str, Any] = item_obj if isinstance(item_obj, Mapping) else entry
            mini = id_minimal(item)
            if "rating" not in mini:
                continue
            label = str(entry.get("label") or item.get("label") or "Overall").strip() or "Overall"
            mini["label"] = label
            rid = str(entry.get("id") or item.get("_publicmetadb_rating_id") or item.get("rating_id") or "").strip()
            if rid:
                mini["rating_id"] = rid
                mini["_publicmetadb_rating_id"] = rid
            k = _item_key(mini, label=label)
            out[k] = mini
            remote_ids[k] = {"id": rid, "label": label, "item": mini}
        elif isinstance(entry, str) and entry:
            remote_ids[str(key)] = {"id": entry, "label": "Overall", "item": {}}
    if remote_ids != raw:
        _shadow_save(remote_ids)
    _info("index_done", count=len(out), source="shadow")
    return out


def _payload_for_item(adapter: Any, item: Mapping[str, Any]) -> tuple[str | None, dict[str, Any] | None, str | None, str | None]:
    mini = id_minimal(item)
    rating = _score_from_rating(mini.get("rating") if "rating" in mini else item.get("rating"))
    if rating is None:
        return None, None, None, "missing_rating"
    label = _label(adapter, item)
    typ = str(mini.get("type") or item.get("type") or "").strip().lower()

    if typ == "episode":
        tmdb = _show_tmdb_for_item(mini) or _show_tmdb_for_item(item)
        season = as_int(mini.get("season") or item.get("season"))
        episode = as_int(mini.get("episode") or item.get("episode"))
        if tmdb is None or season is None or episode is None:
            return None, None, label, "missing_show_tmdb_or_episode_numbers"
        return (
            "/api/external/episode-ratings",
            {
                "tmdb_id": int(tmdb),
                "media_type": "tv",
                "season": int(season),
                "episode": int(episode),
                "score": rating,
                "label": label,
            },
            label,
            None,
        )

    tmdb = tmdb_id_for_item(mini) or tmdb_id_for_item(item)
    if tmdb is None:
        return None, None, label, "missing_tmdb_id"
    media = media_type_for_item(mini)
    if media not in ("movie", "tv"):
        media = "movie"
    return (
        "/api/external/ratings",
        {"tmdb_id": int(tmdb), "media_type": media, "score": rating, "label": label},
        label,
        None,
    )


def _accept_remote_item(
    item: Mapping[str, Any],
    mini: Mapping[str, Any],
    label: str | None,
    fallback: Any,
) -> tuple[str, dict[str, Any]]:
    rid = str(item.get("id") or item.get("rating_id") or "").strip()
    accepted = dict(mini)
    accepted["rating"] = _response_rating(item, fallback)
    accepted["label"] = label or "Overall"
    if rid:
        accepted["rating_id"] = rid
        accepted["_publicmetadb_rating_id"] = rid
    return rid, accepted


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items_list = list(items or [])
    manual = manual_mode.active("PUBLICMETADB")
    account = _account_load(adapter)
    remote_ids: dict[str, Any] = dict(account["items"] if manual else _shadow_load().get("items") or {})
    unresolved: list[dict[str, Any]] = []
    skipped_keys: list[str] = []
    ok = 0

    resolve = tmdb_resolver(adapter)
    for raw in items_list:
        it = raw if _payload_for_item(adapter, raw)[1] is not None else resolve(raw)
        mini = id_minimal(it)
        orig = id_minimal(raw)
        path, payload, label, hint = _payload_for_item(adapter, it)
        if payload is None or path is None:
            unresolved.append({"item": orig, "hint": hint or "unsupported_rating_item"})
            continue
        key = _item_key(mini, label=label)
        prior = remote_ids.get(key)
        prior_id = str(prior.get("id") or "").strip() if isinstance(prior, Mapping) else ""
        quota_bucket = "update" if prior_id else "submit"
        if not _quota_take(adapter, quota_bucket):
            unresolved.append({"item": orig, "hint": f"publicmetadb_hourly_rating_{quota_bucket}_limit"})
            continue
        if prior_id:
            old = cast(_ResponseLike, adapter.client.delete(f"{_rating_path(mini)}/{prior_id}"))
            if not (200 <= old.status_code < 300) and old.status_code != 404:
                _warn("write_failed", op="replace_delete_old", status=old.status_code, body=(old.text or "")[:200])
                unresolved.append({"item": orig, "hint": f"http:{old.status_code}:replace_delete_old"})
                continue
            remote_ids.pop(key, None)
        post = getattr(adapter.client, "post_once", None)
        send = post if callable(post) else adapter.client.post
        r = cast(_ResponseLike, send(path, json=payload))
        own: Mapping[str, Any] | None = None
        if r.status_code == 409 and manual:
            own = _own_row(adapter, mini, label or "Overall", account, conflict=True)
            if own is not None and _response_rating(own, None) != _response_rating(payload, payload.get("score")):
                removed = cast(_ResponseLike, adapter.client.delete(f"{_rating_path(mini)}/{own.get('id')}"))
                if 200 <= removed.status_code < 300:
                    r = cast(_ResponseLike, send(path, json=payload))
        if 200 <= r.status_code < 300:
            data = adapter.client.safe_json(r)
            item = data.get("item") if isinstance(data, Mapping) else None
            rid, accepted = _accept_remote_item(
                item if isinstance(item, Mapping) else {},
                mini,
                label,
                mini.get("rating") if "rating" in mini else it.get("rating"),
            )
            remote_ids[key] = {"id": rid, "label": label or "Overall", "item": accepted}
            if manual:
                _learn_contributor(adapter, mini, label or "Overall", rid, account)
            ok += 1
        elif r.status_code == 409:
            lookup_item = dict(mini)
            lookup_item["label"] = label or "Overall"
            lookup_path, lookup_params = _remote_lookup_params(lookup_item)
            found = None
            if lookup_path and lookup_params:
                data = {"items": [own] if own is not None else []} if manual else adapter.client.get_json(lookup_path, params=lookup_params)
                want = _response_rating(payload, payload.get("score"))
                for row in _rows(data):
                    if not isinstance(row, Mapping):
                        continue
                    if _response_rating(row, None) == want:
                        found = row
                        break
            if isinstance(found, Mapping):
                rid, accepted = _accept_remote_item(
                    found,
                    mini,
                    label,
                    mini.get("rating") if "rating" in mini else it.get("rating"),
                )
                remote_ids[key] = {"id": rid, "label": label or "Overall", "item": accepted}
                skipped_keys.append(canonical_key(orig))
            else:
                _warn("write_failed", op="add_conflict", status=r.status_code, body=(r.text or "")[:200])
                unresolved.append({"item": orig, "hint": "http:409"})
        else:
            _warn("write_failed", op="add", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": orig, "hint": f"http:{r.status_code}"})
    if manual:
        _account_save(adapter, {**account, "items": remote_ids})
    else:
        _shadow_save(remote_ids)
    try:
        adapter._publicmetadb_rating_skipped_keys = skipped_keys
    except Exception:
        pass
    _info("write_done", op="add", applied=ok, unresolved=len(unresolved))
    return ok, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    items_list = list(items or [])
    manual = manual_mode.active("PUBLICMETADB")
    account = _account_load(adapter)
    remote_ids: dict[str, Any] = dict(account["items"] if manual else _shadow_load().get("items") or {})
    unresolved: list[dict[str, Any]] = []
    ok = 0

    for it in items_list:
        mini = id_minimal(it)
        label = _label(adapter, it)
        key = _item_key(mini, label=label)
        entry = remote_ids.get(key)
        rating_id = _rating_id(it) or _rating_id(mini)
        if not rating_id and isinstance(entry, Mapping):
            rating_id = str(entry.get("id") or "").strip() or None
        if not rating_id and manual:
            rating_id = str((_own_row(adapter, mini, label, account) or {}).get("id") or "").strip() or None
        if not rating_id:
            unresolved.append({"item": mini, "hint": "missing_remote_rating_id"})
            continue
        r = cast(_ResponseLike, adapter.client.delete(f"{_rating_path(mini)}/{rating_id}"))
        if 200 <= r.status_code < 300 or (manual and r.status_code == 404):
            remote_ids.pop(key, None)
            ok += 1
        else:
            _warn("write_failed", op="remove", status=r.status_code, body=(r.text or "")[:200])
            unresolved.append({"item": mini, "hint": f"http:{r.status_code}"})
    if manual:
        _account_save(adapter, {**account, "items": remote_ids})
    else:
        _shadow_save(remote_ids)
    _info("write_done", op="remove", applied=ok, unresolved=len(unresolved))
    return ok, unresolved
