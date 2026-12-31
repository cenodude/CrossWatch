# /providers/sync/simkl/_watchlist.py
# SIMKL Module for watchlist sync
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
import os
import time
from typing import Any, Callable, Iterable, Mapping

from cw_platform.anime_mapping.service import mapped_or_default_media_type
from cw_platform.id_map import migrate_media_index, minimal as id_minimal

from .._log import log as cw_log
from ._common import (
    SIMKLFetchError,
    adapter_headers,
    get_all_items,
    coalesce_date_from,
    fetch_activities,
    get_watermark,
    load_json_state,
    normalize_flat_watermarks,
    simkl_api_params_from_headers,
    key_of as simkl_key_of,
    save_json_state,
    save_watermark,
    state_file,
    _is_capture_mode,
    _pair_scope,
)

BASE = "https://api.simkl.com"
URL_INDEX_ALL = f"{BASE}/sync/all-items"
URL_INDEX_BUCKET = f"{BASE}/sync/all-items/{{bucket}}/plantowatch"
URL_INDEX_STATUS = f"{BASE}/sync/all-items/{{bucket}}/{{status}}"
URL_ADD = f"{BASE}/sync/add-to-list"
URL_REMOVE = f"{BASE}/sync/history/remove"


def _unresolved_path():
    return state_file("simkl.watchlist.unresolved.json")


def _shadow_path():
    return state_file("simkl.watchlist.shadow.json")


def _history_cover_path():
    return state_file("simkl.watchlist.history_cover.json")


WATCHLIST_BUCKETS = ("movies", "shows", "anime")
_HISTORY_COVERING_STATUSES = {"completed", "watching"}
_LEAVING_WATCHLIST_STATUSES = ("completed", "watching", "hold", "dropped")



def _log(msg: str, *, level: str = "debug", **fields: Any) -> None:
    cw_log("SIMKL", "watchlist", level, msg, **fields)


def _dbg(event: str, **fields: Any) -> None:
    _log(event, level="debug", **fields)


def _info(event: str, **fields: Any) -> None:
    _log(event, level="info", **fields)


def _warn(event: str, **fields: Any) -> None:
    _log(event, level="warn", **fields)


def _load_unresolved() -> dict[str, Any]:
    return load_json_state(_unresolved_path())


def _save_unresolved(data: Mapping[str, Any]) -> None:
    if _is_capture_mode():
        return
    save_json_state(_unresolved_path(), data)


def _freeze(
    item: Mapping[str, Any],
    *,
    action: str,
    reasons: list[str],
    ids_sent: Mapping[str, Any],
) -> None:
    key = simkl_key_of(id_minimal(item))
    data = _load_unresolved()
    entry = data.get(key) or {
        "feature": "watchlist",
        "action": action,
        "first_seen": int(time.time()),
        "attempts": 0,
    }
    entry.update({"item": id_minimal(item), "last_attempt": int(time.time())})
    existing_reasons: list[str] = (
        list(entry.get("reasons", [])) if isinstance(entry.get("reasons"), list) else []
    )
    entry["reasons"] = sorted(set(existing_reasons) | set(reasons or []))
    entry["ids_sent"] = dict(ids_sent or {})
    entry["attempts"] = int(entry.get("attempts", 0)) + 1
    data[key] = entry
    _save_unresolved(data)


def _unfreeze_if_present(keys: Iterable[str]) -> None:
    data = _load_unresolved()
    changed = False
    for k in list(keys or []):
        if k in data:
            del data[k]
            changed = True
    if changed:
        _save_unresolved(data)



def _shadow_load() -> dict[str, Any]:
    if _is_capture_mode():
        return {"ts": None, "items": {}, "buckets_seen": {}}
    data = load_json_state(_shadow_path())
    if not isinstance(data, dict):
        return {"ts": None, "items": {}, "buckets_seen": {}}
    if "buckets_seen" not in data or not isinstance(data.get("buckets_seen"), dict):
        data["buckets_seen"] = {}
    if "items" not in data or not isinstance(data.get("items"), dict):
        data["items"] = {}
    data["items"] = migrate_media_index(data["items"])
    data.setdefault("ts", None)
    return data


def _shadow_save(
    ts: str | None,
    items: Mapping[str, Any],
    buckets_seen: Mapping[str, Any] | None = None,
) -> None:
    if _is_capture_mode():
        return
    save_json_state(
        _shadow_path(),
        {
            "ts": ts,
            "items": dict(items),
            "buckets_seen": dict(buckets_seen or {}),
        },
    )


def _shadow_age_seconds() -> float:
    try:
        return max(0.0, time.time() - _shadow_path().stat().st_mtime)
    except Exception:
        return 1e9


def _shadow_ttl_seconds() -> float:
    try:
        value = os.getenv("CW_SIMKL_SHADOW_TTL") or "21600"
        return float(value)
    except Exception:
        return 21600.0


def _history_cover_load() -> dict[str, dict[str, Any]]:
    if _is_capture_mode():
        return {}
    data = load_json_state(_history_cover_path(), strict=True)
    if not isinstance(data, Mapping):
        return {}
    items = data.get("items")
    if not isinstance(items, Mapping):
        return {}
    return {key: dict(row) for key, row in items.items() if isinstance(key, str) and isinstance(row, Mapping)}


def _cover_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {field: row[field] for field in ("type", "ids", "show_ids", "simkl_bucket") if row.get(field)}


def _history_cover_save(items: Mapping[str, Mapping[str, Any]]) -> bool:
    if _is_capture_mode():
        return True
    payload = {key: _cover_row(row) for key, row in items.items() if isinstance(key, str) and isinstance(row, Mapping)}
    return save_json_state(
        _history_cover_path(),
        {
            "schema": 1,
            "updated_at": time.time(),
            "items": payload,
        },
    )


_ALLOWED_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb")


def _ids_filter(ids_in: Mapping[str, Any]) -> dict[str, Any]:
    return {k: ids_in.get(k) for k in _ALLOWED_ID_KEYS if ids_in.get(k)}



_SLUG_SMALL_WORDS = {
    "a","an","and","as","at","but","by","for","in","nor","of","on","or","per","the","to","vs","via","with",
}

def _title_from_slug(slug: str) -> str | None:
    s = re.sub(r"[-_]+", " ", str(slug or "")).strip()
    if not s:
        return None
    words = [w for w in s.split(" ") if w]
    out: list[str] = []
    for i, w in enumerate(words):
        lw = w.lower()
        if i > 0 and lw in _SLUG_SMALL_WORDS:
            out.append(lw)
        else:
            out.append(lw[:1].upper() + lw[1:] if lw else lw)
    return " ".join(out) or None


def _anime_title_hint(ids_src: Any) -> str | None:
    if not isinstance(ids_src, Mapping):
        return None
    slug = ids_src.get("tvdbslug") or ids_src.get("trakttvslug") or ids_src.get("slug")
    return _title_from_slug(str(slug)) if slug else None


def _kind_group(item: Mapping[str, Any]) -> str:
    bucket = str(item.get("simkl_bucket") or "").strip().lower()
    if bucket == "movies":
        return "movies"
    if bucket in ("shows", "anime"):
        return "shows"
    media_type = mapped_or_default_media_type(item)
    return "movies" if media_type == "movie" else "shows"


def _sum_processed_from_body(body: Any) -> int:
    try:
        if not isinstance(body, dict):
            return 0
        total = 0
        for key in ("movies", "shows"):
            value = body.get(key)
            if isinstance(value, list):
                total += len(value)
            elif isinstance(value, int):
                total += value
        if total:
            return total
        for parent in ("added", "removed", "deleted"):
            sub = body.get(parent)
            if isinstance(sub, dict):
                subtotal = 0
                for key in ("movies", "shows"):
                    value = sub.get(key)
                    if isinstance(value, int):
                        subtotal += value
                    elif isinstance(value, list):
                        subtotal += len(value)
                if subtotal:
                    return subtotal
        return 0
    except Exception:
        return 0


def _rows_from_data(data: Any, bucket: str) -> list[Any]:
    if data is None:
        return []
    if isinstance(data, dict) and data.get("type") == "null" and data.get("body") is None:
        return []
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        if isinstance(data.get("items"), list):
            return data["items"]
        key = "movies" if bucket == "movies" else ("anime" if bucket == "anime" else "shows")
        arr = data.get(key)
        if isinstance(arr, list):
            return arr
    return []


def _normalize_row(bucket: str, row: Any) -> dict[str, Any]:
    anime_type: str | None = None

    if isinstance(row, Mapping):
        node_any = row.get("movie") or row.get("show") or row.get("anime") or row or {}
        node = node_any if isinstance(node_any, Mapping) else {}
        ids_src = node.get("ids") if isinstance(node.get("ids"), Mapping) else row
        ids = _ids_filter(dict(ids_src or {}))
        title = node.get("title")
        year = node.get("year")

        at = row.get("anime_type") or row.get("animeType") or node.get("anime_type") or node.get("animeType")
        if isinstance(at, str) and at.strip():
            anime_type = at.strip().lower()

        if bucket == "anime":
            hint = _anime_title_hint(ids_src)
            if hint:
                title = hint
    elif isinstance(row, (int, str)):
        ids = {"simkl": str(row)}
        title = None
        year = None
    else:
        ids = {}
        title = None
        year = None

    if bucket == "movies":
        media_type = "movie"
    elif bucket == "anime":
        media_type = "movie" if anime_type == "movie" else "show"
    else:
        media_type = "show"

    out: dict[str, Any] = {
        "type": media_type,
        "title": title,
        "year": year,
        "ids": ids,
        "simkl_bucket": bucket,
    }
    if bucket == "anime" and anime_type:
        out["anime_type"] = anime_type
    return out


def _watchlist_row(bucket: str, row: Any) -> dict[str, Any]:
    out = _normalize_row(bucket, row)
    if isinstance(row, Mapping) and row.get("added_to_watchlist_at"):
        out["added_at"] = str(row["added_to_watchlist_at"])
    return out


def _acts_get(data: Mapping[str, Any], *path: str) -> str | None:
    cur: Any = data
    for key in path:
        if isinstance(cur, Mapping) and key in cur:
            cur = cur[key]
        else:
            return None
    return str(cur) if isinstance(cur, str) else None


def _first(*values: str | None) -> str | None:
    for value in values:
        if value:
            return value
    return None


def _latest(*values: str | None) -> str | None:
    found = [v for v in values if isinstance(v, str) and v]
    return max(found) if found else None


def _status_ts(acts: Mapping[str, Any], *groups: str) -> str | None:
    return _latest(*(_acts_get(acts, group, status) for group in groups for status in _LEAVING_WATCHLIST_STATUSES))


def _bucket_ts(acts: Mapping[str, Any]) -> dict[str, dict[str, str | None]]:
    out: dict[str, dict[str, str | None]] = {
        "movies": {"ptw": None, "rm": None, "st": _status_ts(acts, "movies")},
        "shows": {"ptw": None, "rm": None, "st": _status_ts(acts, "shows", "tv_shows")},
        "anime": {"ptw": None, "rm": None, "st": _status_ts(acts, "anime")},
    }
    out["movies"]["ptw"] = _first(
        _acts_get(acts, "movies", "plantowatch"),
        _acts_get(acts, "movies", "all"),
    )
    out["movies"]["rm"] = _first(
        _acts_get(acts, "movies", "removed_from_list"),
        _acts_get(acts, "movies", "removed"),
    )
    out["shows"]["ptw"] = _first(
        _acts_get(acts, "shows", "plantowatch"),
        _acts_get(acts, "shows", "all"),
        _acts_get(acts, "tv_shows", "plantowatch"),
        _acts_get(acts, "watchlist", "shows"),
    )
    out["shows"]["rm"] = _first(
        _acts_get(acts, "shows", "removed_from_list"),
        _acts_get(acts, "shows", "removed"),
        _acts_get(acts, "tv_shows", "removed_from_list"),
        _acts_get(acts, "tv_shows", "removed"),
    )
    out["anime"]["ptw"] = _first(
        _acts_get(acts, "anime", "plantowatch"),
        _acts_get(acts, "anime", "all"),
        _acts_get(acts, "watchlist", "anime"),
    )
    out["anime"]["rm"] = _first(
        _acts_get(acts, "anime", "removed_from_list"),
        _acts_get(acts, "anime", "removed"),
    )
    return out


def _save_status_watermark(ts_map: Mapping[str, Mapping[str, str | None]]) -> None:
    latest = _latest(*(ts_map[bucket].get("st") for bucket in WATCHLIST_BUCKETS))
    if latest:
        save_watermark("watchlist_status", latest)


def _status_moved(ts_map: Mapping[str, Mapping[str, str | None]], status_wm: str | None) -> bool:
    return any(
        ts_map[bucket]["st"] and (not status_wm or str(ts_map[bucket]["st"]) > status_wm)
        for bucket in WATCHLIST_BUCKETS
    )


def _status_settled(adapter: Any) -> bool:
    try:
        acts, _rate = fetch_activities(adapter.client.session, _headers(adapter), timeout=adapter.cfg.timeout)
    except Exception:
        return False
    return acts is not None and not _status_moved(_bucket_ts(acts), get_watermark("watchlist_status"))


def _bucket_present(items: Mapping[str, Mapping[str, Any]], bucket: str) -> bool:
    for value in (items or {}).values():
        if isinstance(value, Mapping) and value.get("simkl_bucket") == bucket:
            return True
    return False


def _bucket_ready(
    items: Mapping[str, Mapping[str, Any]],
    bucket: str,
    buckets_seen: Mapping[str, Any],
) -> bool:
    if _bucket_present(items, bucket):
        return True
    return bool((buckets_seen or {}).get(bucket))


def _has_all_buckets(
    items: Mapping[str, Mapping[str, Any]],
    buckets_seen: Mapping[str, Any],
) -> bool:
    return all(_bucket_ready(items, bucket, buckets_seen) for bucket in WATCHLIST_BUCKETS)



def _headers(adapter: Any, *, force_refresh: bool = False) -> dict[str, str]:
    headers = adapter_headers(adapter, force_refresh=force_refresh)
    if force_refresh:
        headers.pop("If-None-Match", None)
        headers["Cache-Control"] = "no-cache"
    return headers


def _merge_upsert(dst: dict[str, dict[str, Any]], src: Mapping[str, Mapping[str, Any]]) -> None:
    for key, value in (src or {}).items():
        current = dict(dst.get(key) or {})
        title = current.get("title") or value.get("title")
        year = current.get("year") or value.get("year")
        ids_a = dict(current.get("ids") or {})
        ids_b = dict(value.get("ids") or {})
        ids = {**ids_a, **{k: v for k, v in ids_b.items() if v}}
        bucket = value.get("simkl_bucket") or current.get("simkl_bucket")
        media_type = value.get("type") or current.get("type")
        dst[key] = {
            "type": media_type,
            "title": title,
            "year": year,
            "ids": ids,
            "simkl_bucket": bucket,
        }
        if added := value.get("added_at") or current.get("added_at"):
            dst[key]["added_at"] = added


_SIG_ID_ORDER = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb")


def _id_sig(ids: Mapping[str, Any]) -> str:
    if not isinstance(ids, Mapping):
        return ""
    for k in _SIG_ID_ORDER:
        v = ids.get(k)
        if v:
            return f"{k}:{v}"
    return ""


def _sigs_from_write_resp(body: Any) -> dict[str, set[str]]:
    sigs: dict[str, set[str]] = {}
    if not isinstance(body, dict):
        return sigs

    def _collect(parent: Mapping[str, Any]) -> None:
        for bucket in ("movies", "shows"):
            value = parent.get(bucket)
            if isinstance(value, list):
                for item in value:
                    ids = _ids_filter((item.get("ids") or item) if isinstance(item, Mapping) else {})
                    sig = _id_sig(ids)
                    if sig:
                        sigs.setdefault(sig, set()).add(bucket)

    for top in ("added", "removed", "deleted"):
        section = body.get(top)
        if isinstance(section, Mapping):
            _collect(section)
    _collect(body)
    return sigs


def _confirmed_by_sig(sent: Iterable[tuple[str, str]], sigs: Mapping[str, set[str]]) -> list[bool]:
    rows = list(sent)
    groups: dict[str, set[str]] = {}
    for sig, group in rows:
        groups.setdefault(sig, set()).add(group)
    return [
        bool(sig) and sig in sigs and (group in sigs[sig] or not groups[sig] & sigs[sig])
        for sig, group in rows
    ]


def _confirmed_items(items: Iterable[Mapping[str, Any]], sigs: Mapping[str, set[str]]) -> list[Mapping[str, Any]]:
    rows = list(items)
    flags = _confirmed_by_sig([(_id_sig(_ids_filter(row.get("ids") or {})), _kind_group(row)) for row in rows], sigs)
    return [row for row, confirmed in zip(rows, flags) if confirmed]


def _base_key_token(value: Any) -> str:
    key = str(value or "").strip()
    if not key:
        return ""
    return key.split("@", 1)[0]


def _identity_tokens(item: Mapping[str, Any]) -> set[str]:
    tokens: set[str] = set()
    if not isinstance(item, Mapping):
        return tokens
    try:
        key = _base_key_token(simkl_key_of(item))
        if key:
            tokens.add(key)
    except Exception:
        pass

    for field in ("ids", "show_ids"):
        raw = item.get(field)
        if not isinstance(raw, Mapping):
            continue
        for ns in _ALLOWED_ID_KEYS:
            value = raw.get(ns)
            if value not in (None, ""):
                tokens.add(f"{ns}:{str(value).strip().lower()}")
    return tokens


_ANIME_ID_KEYS = ("mal", "anilist", "kitsu", "anidb")


def _title_ids(item: Mapping[str, Any]) -> Mapping[str, Any]:
    for field in ("show_ids", "ids"):
        raw = item.get(field)
        if isinstance(raw, Mapping) and raw:
            return raw
    return {}


def _is_other_title(item: Mapping[str, Any], covered: Mapping[str, Any]) -> bool:
    kinds = [str(row.get("type") or "").strip().lower() for row in (item, covered)]
    if not all(kinds) or (kinds[0] == "movie") == (kinds[1] == "movie"):
        return False
    ids = [_title_ids(row) for row in (item, covered)]
    buckets = [str(row.get("simkl_bucket") or "").strip().lower() for row in (item, covered)]
    if "anime" in (*kinds, *buckets) or buckets[1] not in ("movies", "shows"):
        return False
    if any(own.get(key) for own in ids for key in _ANIME_ID_KEYS):
        return False
    imdb = [str(own.get("imdb") or "").strip().lower() for own in ids]
    return all(imdb) and imdb[0] != imdb[1]


def _remember_status_history_rows(rows: Mapping[str, Mapping[str, Any]], *, replace: bool = False,
                                  released: Iterable[str] = ()) -> None:
    stored = {} if replace else _history_cover_load()
    before = dict(stored)
    stored.update({str(k): _cover_row(v) for k, v in rows.items() if isinstance(v, Mapping)})
    for key in released:
        stored.pop(key, None)
    if (replace or stored != before) and not _history_cover_save(stored):
        _warn("state_write_failed", file="history_cover")
        raise SIMKLFetchError("watchlist history cover could not be saved")


def split_history_covered(
    items: Iterable[Mapping[str, Any]],
) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    rows = list(items or [])
    wanted: dict[str, set[int]] = {}
    for index, item in enumerate(rows):
        for token in _identity_tokens(item):
            wanted.setdefault(token, set()).add(index)
    covered: set[int] = set()
    for row_key, row in _history_cover_load().items():
        tokens = _identity_tokens(row) | {_base_key_token(row_key)}
        hits = {index for token in tokens for index in wanted.get(token, ())} - covered
        covered |= {index for index in hits if not _is_other_title(rows[index], row)}
    return ([item for index, item in enumerate(rows) if index not in covered],
            [item for index, item in enumerate(rows) if index in covered])


def _mk_shadow_item(item: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    ids = _ids_filter(dict(item.get("ids") or {}))
    bucket = str(item.get("simkl_bucket") or "").strip().lower()
    if bucket not in {"movies", "shows", "anime"}:
        bucket = "movies" if str(item.get("type") or "").strip().lower() == "movie" else "shows"

    media_type = "movie" if str(item.get("type") or "").strip().lower() == "movie" else "show"
    m = {
        "type": media_type,
        "title": item.get("title"),
        "year": item.get("year"),
        "ids": ids,
        "simkl_bucket": bucket,
    }
    return simkl_key_of(m), m


def _shadow_add_items(items: Iterable[Mapping[str, Any]]) -> None:
    shadow = _shadow_load()
    current: dict[str, dict[str, Any]] = dict(shadow.get("items") or {})
    patch: dict[str, dict[str, Any]] = {}
    for item in items or []:
        key, mapped = _mk_shadow_item(item)
        patch[key] = mapped
    if patch:
        _merge_upsert(current, patch)
        _shadow_save(shadow.get("ts"), current, shadow.get("buckets_seen"))


def _shadow_remove_keys(keys: Iterable[str]) -> None:
    shadow = _shadow_load()
    current: dict[str, dict[str, Any]] = dict(shadow.get("items") or {})
    changed = False
    for key in list(keys or []):
        if key in current:
            del current[key]
            changed = True
    if changed:
        _shadow_save(shadow.get("ts"), current, shadow.get("buckets_seen"))



def _pull_bucket(
    adapter: Any,
    bucket: str,
    *,
    date_from: str | None,
    ids_only: bool,
    limit: int | None,
    force_refresh: bool = False,
) -> dict[str, dict[str, Any]]:
    session = adapter.client.session
    url = URL_INDEX_BUCKET.format(bucket=bucket)
    base_params: dict[str, Any] = {"extended": "ids_only" if ids_only else "full"}
    if bucket == "anime":
        base_params["extended"] = "full_anime_seasons"
    if not ids_only and bucket in ("shows", "anime"):
        base_params["episode_watched_at"] = "yes"
    if date_from:
        base_params["date_from"] = date_from

    def _do_fetch(
        url: str,
        params: dict[str, Any],
        force: bool,
    ) -> dict[str, dict[str, Any]]:
        headers = _headers(adapter, force_refresh=force)
        try:
            resp = session.get(
                url,
                headers=headers,
                params=simkl_api_params_from_headers(headers, **params),
                timeout=adapter.cfg.timeout,
            )
            if resp.status_code != 200:
                _warn("http_failed", op="index", bucket=bucket, method="GET", url=url, status=resp.status_code)
                raise SIMKLFetchError(f"watchlist bucket {bucket} request failed with HTTP {resp.status_code}")
            try:
                data = resp.json()
            except Exception as exc:
                _warn("http_failed", op="index", bucket=bucket, method="GET", url=url, reason="invalid_json")
                raise SIMKLFetchError(f"watchlist bucket {bucket} returned invalid JSON") from exc
            # SIMKL app IDs <= 58447 receive legacy JSON null for an empty
            # result; newer apps receive {}. Both must remain compatible.
            if data is None:
                _dbg(
                    "index_empty_response",
                    bucket=bucket,
                    shape="null",
                    compatibility="legacy",
                )
                return {}
            if not isinstance(data, (Mapping, list)):
                _warn("http_failed", op="index", bucket=bucket, method="GET", url=url, reason="invalid_response_shape")
                raise SIMKLFetchError(f"watchlist bucket {bucket} returned an invalid response shape")
            rows = _rows_from_data(data, bucket)
            if not rows:
                return {}
            count = 0
            out_local: dict[str, dict[str, Any]] = {}
            for row in rows:
                try:
                    mapped = _watchlist_row(bucket, row)
                    if not mapped.get("ids"):
                        continue
                    out_local[simkl_key_of(mapped)] = mapped
                    count += 1
                    if limit and count >= int(limit):
                        break
                except Exception:
                    continue
            return out_local
        except Exception as exc:
            if isinstance(exc, SIMKLFetchError):
                raise
            _warn("http_failed", op="index", bucket=bucket, method="GET", url=url, error=str(exc))
            raise SIMKLFetchError(f"watchlist bucket {bucket} request failed") from exc

    return _do_fetch(url, dict(base_params), force_refresh)


def _pull_all_watchlist(
    adapter: Any,
    *,
    date_from: str | None = None,
    limit: int | None,
    force_refresh: bool = False,
) -> dict[str, dict[str, Any]]:
    session = adapter.client.session
    headers = _headers(adapter, force_refresh=force_refresh)
    params: dict[str, Any] = {}
    if date_from:
        params["date_from"] = date_from

    try:
        resp = get_all_items(
            session,
            URL_INDEX_ALL,
            headers=headers,
            params=simkl_api_params_from_headers(headers, **params),
            timeout=adapter.cfg.timeout,
        )
        if resp.status_code != 200:
            _warn("http_failed", op="index", method="GET", url=URL_INDEX_ALL, status=resp.status_code)
            raise SIMKLFetchError(f"watchlist aggregate request failed with HTTP {resp.status_code}")
        try:
            data = resp.json()
        except Exception as exc:
            _warn("http_failed", op="index", method="GET", url=URL_INDEX_ALL, reason="invalid_json")
            raise SIMKLFetchError("watchlist aggregate returned invalid JSON") from exc
        # SIMKL app IDs <= 58447 receive legacy JSON null for an empty result;
        # newer apps receive {}. Both must remain compatible.
        if data is None:
            _dbg("index_empty_response", shape="null", compatibility="legacy")
            data = {}
        if not isinstance(data, Mapping):
            _warn("http_failed", op="index", method="GET", url=URL_INDEX_ALL, reason="invalid_response_shape")
            raise SIMKLFetchError("watchlist aggregate returned an invalid response shape")
    except Exception as exc:
        if isinstance(exc, SIMKLFetchError):
            raise
        _warn("http_failed", op="index", method="GET", url=URL_INDEX_ALL, error=str(exc))
        raise SIMKLFetchError("watchlist aggregate request failed") from exc

    out: dict[str, dict[str, Any]] = {}
    history_covered: dict[str, dict[str, Any]] = {}
    released: set[str] = set()
    count = 0
    for bucket in WATCHLIST_BUCKETS:
        for row in _rows_from_data(data, bucket):
            if isinstance(row, Mapping):
                status = str(row.get("status") or "").strip().lower()
                if status and status != "plantowatch":
                    try:
                        mapped_status = _normalize_row(bucket, row)
                    except Exception:
                        continue
                    if not mapped_status.get("ids"):
                        continue
                    if status in _HISTORY_COVERING_STATUSES:
                        history_covered[simkl_key_of(mapped_status)] = mapped_status
                    else:
                        released.add(simkl_key_of(mapped_status))
                    continue
            try:
                mapped = _watchlist_row(bucket, row)
            except Exception:
                continue
            if not mapped.get("ids"):
                continue
            out[simkl_key_of(mapped)] = mapped
            released.add(simkl_key_of(mapped))
            count += 1
            if limit and count >= int(limit):
                _remember_status_history_rows(history_covered, released=released)
                return out
    _remember_status_history_rows(history_covered, replace=not date_from, released=released)
    return out



def _build_index_live(adapter: Any, limit: int | None = None) -> dict[str, dict[str, Any]]:
    prog_mk = getattr(adapter, "progress_factory", None)
    prog: Any = prog_mk("watchlist") if callable(prog_mk) else None
    done = 0
    total_known = 0
    session = adapter.client.session
    headers = _headers(adapter)
    acts, _rate = fetch_activities(session, headers, timeout=adapter.cfg.timeout)
    ts_map = _bucket_ts(acts or {})
    normalize_flat_watermarks()

    def _composite_ts(tsm: Mapping[str, Mapping[str, str | None]]) -> str:
        def v(x: str | None) -> str:
            return x or "-"
        return "|".join(
            [
                f"m:{v(tsm['movies']['ptw'])}/{v(tsm['movies']['rm'])}/{v(tsm['movies']['st'])}",
                f"s:{v(tsm['shows']['ptw'])}/{v(tsm['shows']['rm'])}/{v(tsm['shows']['st'])}",
                f"a:{v(tsm['anime']['ptw'])}/{v(tsm['anime']['rm'])}/{v(tsm['anime']['st'])}",
            ]
        )

    comp_ts = _composite_ts(ts_map)

    if os.getenv("CW_SIMKL_WATCHLIST_CLEAR") == "1":
        for path in (_shadow_path(), _history_cover_path()):
            try:
                path.unlink(missing_ok=True)
            except Exception:
                pass

    shadow = _shadow_load()
    buckets_seen: dict[str, Any] = dict(shadow.get("buckets_seen") or {})
    raw_items = shadow.get("items") or {}
    items: dict[str, dict[str, Any]] = {}
    if isinstance(raw_items, Mapping):
        for key, value in raw_items.items():
            if not isinstance(key, str):
                continue
            if not isinstance(value, Mapping):
                continue
            if value.get("simkl_bucket") not in WATCHLIST_BUCKETS:
                continue
            items[key] = dict(value)

    if acts is not None and comp_ts and shadow.get("ts") == comp_ts and _has_all_buckets(items, buckets_seen):
        age = _shadow_age_seconds()
        ttl = _shadow_ttl_seconds()
        if age <= ttl:
            if prog:
                try:
                    total = len(items)
                    prog.tick(0, total=total, force=True)
                    prog.tick(total, total=total)
                except Exception:
                    pass
            _dbg("index_cache_hit", source="shadow", reason="activities_unchanged", count=len(items), age_s=int(age))
            _info("index_done", count=len(items), source="shadow")
            return items
        _dbg("index_reconcile", reason="shadow_stale", strategy="aggregate", age_s=int(age), ttl_s=int(ttl))
        fresh = _pull_all_watchlist(
            adapter,
            date_from=None,
            limit=limit,
            force_refresh=True,
        )
        items = dict(fresh)
        buckets_seen = {bucket: True for bucket in WATCHLIST_BUCKETS}
        total_known = len(items)
        done = len(items)
        _unfreeze_if_present(items.keys())
        _shadow_save(comp_ts, items, buckets_seen)
        if prog:
            try:
                prog.tick(0, total=done, force=True)
                prog.tick(done, total=done)
            except Exception:
                pass
        _info("index_done", count=len(items), source="aggregate")
        return items

    watchlist_wm = get_watermark("watchlist")
    removed_wm = get_watermark("watchlist_removed")
    status_wm = get_watermark("watchlist_status")
    shadow_complete = _has_all_buckets(items, buckets_seen)
    cold_start = not items and not any(bool(v) for v in (buckets_seen or {}).values())
    removal_changed = bool(
        removed_wm
        and any(
            isinstance(ts_map[bucket]["rm"], str) and str(ts_map[bucket]["rm"]) > removed_wm
            for bucket in WATCHLIST_BUCKETS
        )
    )
    needs_full_reconcile = (
        acts is None
        or cold_start
        or not watchlist_wm
        or not removed_wm
        or not shadow_complete
        or removal_changed
    )

    if needs_full_reconcile:
        reason = "cold_start"
        if acts is None:
            reason = "activities_unavailable"
        elif not cold_start:
            if removal_changed:
                reason = "removed_from_list_changed"
            elif not watchlist_wm or not removed_wm:
                reason = "missing_watermarks"
            elif not shadow_complete:
                reason = "partial_shadow"
        _dbg("index_reconcile", reason=reason, strategy="aggregate")
        fresh = _pull_all_watchlist(
            adapter,
            date_from=None,
            limit=limit,
            force_refresh=True,
        )
        items = dict(fresh)
        buckets_seen = {bucket: True for bucket in WATCHLIST_BUCKETS}
        total_known = len(items)
        done = len(items)
        _unfreeze_if_present(items.keys())
        _shadow_save(comp_ts, items, buckets_seen)

        candidates: list[str] = [
            t
            for t in (ts_map["movies"]["ptw"], ts_map["shows"]["ptw"], ts_map["anime"]["ptw"])
            if isinstance(t, str)
        ]
        if candidates:
            save_watermark("watchlist", max(candidates))

        rm_candidates: list[str] = [
            t
            for t in (ts_map["movies"]["rm"], ts_map["shows"]["rm"], ts_map["anime"]["rm"])
            if isinstance(t, str)
        ]
        if rm_candidates:
            save_watermark("watchlist_removed", max(rm_candidates))
        _save_status_watermark(ts_map)

        if prog:
            try:
                prog.tick(0, total=done, force=True)
                prog.tick(done, total=done)
            except Exception:
                pass
        _info("index_done", count=len(items), source="aggregate")
        return items

    force_present = (os.getenv("CW_SIMKL_FORCE_PRESENT") or "").strip().lower()
    force_all = force_present in ("1", "true", "all")
    if _status_moved(ts_map, status_wm):
        _pull_all_watchlist(adapter, date_from=status_wm, limit=None, force_refresh=True)

    for bucket in WATCHLIST_BUCKETS:
        have_bucket = _bucket_ready(items, bucket, buckets_seen)
        ptw_ts = ts_map[bucket]["ptw"]
        rm_ts = ts_map[bucket]["rm"]
        st_ts = ts_map[bucket]["st"]
        rm_key = "watchlist_removed"
        prev_rm = removed_wm
        rm_changed = bool(rm_ts and (not prev_rm or rm_ts > prev_rm))
        st_changed = bool(st_ts and (not status_wm or st_ts > status_wm))

        if force_all or force_present == bucket:
            _dbg("index_reconcile", bucket=bucket, reason="force_present", strategy="ids_only")
            df_force = coalesce_date_from(
                "watchlist",
                cfg_date_from="1970-01-01T00:00:00Z",
            )
            fresh = _pull_bucket(
                adapter,
                bucket,
                date_from=df_force,
                ids_only=True,
                limit=limit,
                force_refresh=True,
            )
            buckets_seen[bucket] = True
            _merge_upsert(items, fresh)
            buckets_seen[bucket] = True
            cnt = len(fresh)
            _dbg("index_reconcile", bucket=bucket, reason="force_present_done", strategy="ids_only", count=cnt)
            if cnt and prog:
                try:
                    total_known += cnt
                    done += cnt
                    prog.tick(done, total=total_known, force=(done == cnt))
                except Exception:
                    pass
            have_bucket = _bucket_ready(items, bucket, buckets_seen)

        elif rm_changed or st_changed:
            df_full = coalesce_date_from(
                "watchlist",
                cfg_date_from="1970-01-01T00:00:00Z",
            )
            fresh = _pull_bucket(
                adapter,
                bucket,
                date_from=None,
                ids_only=True,
                limit=limit,
                force_refresh=True,
            )
            drop = [
                key
                for key, value in items.items()
                if isinstance(value, Mapping) and value.get("simkl_bucket") == bucket and key not in fresh
            ]
            for key in drop:
                items.pop(key, None)
            buckets_seen[bucket] = True
            _merge_upsert(items, fresh)
            buckets_seen[bucket] = True
            cnt = len(fresh)
            _dbg("index_reconcile", bucket=bucket, reason="removed_from_list_changed" if rm_changed else "status_changed", strategy="ids_only", count=cnt)
            if cnt and prog:
                try:
                    total_known += cnt
                    done += cnt
                    prog.tick(done, total=total_known, force=(done == cnt))
                except Exception:
                    pass
            have_bucket = _bucket_ready(items, bucket, buckets_seen)

        df_key = "watchlist"
        date_from = coalesce_date_from(df_key)

        wm = watchlist_wm
        if ptw_ts and (wm is None or ptw_ts > wm):
            inc = _pull_bucket(
                adapter,
                bucket,
                date_from=date_from,
                ids_only=False,
                limit=limit,
                force_refresh=False,
            )
            buckets_seen[bucket] = True
            if not inc:
                _dbg("index_reconcile", bucket=bucket, reason="incremental_empty", strategy="ids_only")
                df_full = coalesce_date_from(
                    df_key,
                    cfg_date_from="1970-01-01T00:00:00Z",
                )
                inc = _pull_bucket(
                    adapter,
                    bucket,
                    date_from=df_full,
                    ids_only=True,
                    limit=limit,
                    force_refresh=True,
                )
                buckets_seen[bucket] = True

            _merge_upsert(items, inc)
            buckets_seen[bucket] = True
            _dbg("index_reconcile", bucket=bucket, reason="activity_delta", strategy="incremental", count=len(inc), date_from=date_from or "baseline")

            cnt = len(inc)
            if cnt and prog:
                try:
                    total_known += cnt
                    done += cnt
                    prog.tick(done, total=total_known, force=(done == cnt))
                except Exception:
                    pass
            have_bucket = _bucket_ready(items, bucket, buckets_seen)

        if not have_bucket:
            _dbg("index_reconcile", bucket=bucket, reason="missing_shadow_bucket", strategy="full")
            df_full = coalesce_date_from(
                "watchlist",
                cfg_date_from="1970-01-01T00:00:00Z",
            )
            snap = _pull_bucket(
                adapter,
                bucket,
                date_from=df_full,
                ids_only=False,
                limit=limit,
                force_refresh=True,
            )
            buckets_seen[bucket] = True
            if not snap:
                snap = _pull_bucket(
                    adapter,
                    bucket,
                    date_from=None,
                    ids_only=False,
                    limit=limit,
                    force_refresh=True,
                )
                buckets_seen[bucket] = True

            _merge_upsert(items, snap)
            buckets_seen[bucket] = True

            cnt = len(snap)
            if cnt and prog:
                try:
                    total_known += cnt
                    done += cnt
                    prog.tick(done, total=total_known, force=(done == cnt))
                except Exception:
                    pass
    _unfreeze_if_present(items.keys())
    _shadow_save(comp_ts, items, buckets_seen)

    candidates: list[str] = [
        t
        for t in (ts_map["movies"]["ptw"], ts_map["shows"]["ptw"], ts_map["anime"]["ptw"])
        if isinstance(t, str)
    ]
    if candidates:
        latest_any = max(candidates)
        save_watermark("watchlist", latest_any)

    rm_candidates: list[str] = [
        t
        for t in (ts_map["movies"]["rm"], ts_map["shows"]["rm"], ts_map["anime"]["rm"])
        if isinstance(t, str)
    ]
    if rm_candidates:
        latest_rm = max(rm_candidates)
        save_watermark("watchlist_removed", latest_rm)
    _save_status_watermark(ts_map)

    if prog:
        try:
            final_total = len(items)
            prog.tick(done, total=final_total, force=True)
        except Exception:
            pass

    _info("index_done", count=len(items), source="mixed")
    return items


def build_index(adapter: Any, limit: int | None = None) -> dict[str, dict[str, Any]]:
    shadow = _shadow_load()
    raw_items = shadow.get("items") or {}
    cached = (
        {
            str(key): dict(value)
            for key, value in raw_items.items()
            if isinstance(key, str) and isinstance(value, Mapping)
        }
        if isinstance(raw_items, Mapping)
        else {}
    )
    buckets_seen = shadow.get("buckets_seen") or {}

    try:
        return _build_index_live(adapter, limit=limit)
    except SIMKLFetchError:
        if not isinstance(buckets_seen, Mapping) or not _has_all_buckets(cached, buckets_seen):
            raise
        if not _status_settled(adapter):
            raise
        _warn("index_reconcile", reason="watchlist_fetch_failed", source="shadow_fallback")
        _info("index_done", count=len(cached), source="shadow_fallback")
        return cached


def _split_buckets(
    items: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    movies: list[dict[str, Any]] = []
    shows: list[dict[str, Any]] = []
    unresolved: list[dict[str, Any]] = []
    for item in items:
        ids = dict(item.get("ids") or {})
        body_ids = {k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v}
        if not body_ids:
            unresolved.append({"item": id_minimal(item), "hint": "missing_ids"})
            continue
        group = _kind_group(item)
        entry = {"ids": body_ids}
        if group == "movies":
            movies.append(entry)
        else:
            shows.append(entry)
    payload: dict[str, Any] = {}
    if movies:
        payload["movies"] = movies
    if shows:
        payload["shows"] = shows
    return payload, unresolved


_LIVE_MATCH_ID_KEYS = tuple(k for k in _ALLOWED_ID_KEYS if k != "trakt")


def _live_kind(item: Mapping[str, Any]) -> str:
    return "movie" if mapped_or_default_media_type(item) == "movie" else "show"


def _live_match_tokens(item: Mapping[str, Any]) -> set[str]:
    ids = item.get("ids")
    if not isinstance(ids, Mapping):
        return set()
    return {
        f"{ns}:{str(ids.get(ns)).strip().lower()}"
        for ns in _LIVE_MATCH_ID_KEYS
        if ids.get(ns) not in (None, "")
    }


def _live_status_tokens(adapter: Any, buckets: Iterable[str], status: str) -> dict[str, set[str]]:
    session = adapter.client.session
    headers = _headers(adapter, force_refresh=True)
    out: dict[str, set[str]] = {"movie": set(), "show": set()}
    for bucket in buckets:
        url = URL_INDEX_STATUS.format(bucket=bucket, status=status)
        extended = "full_anime_seasons" if bucket == "anime" else "ids_only"
        try:
            resp = session.get(
                url,
                headers=headers,
                params=simkl_api_params_from_headers(headers, extended=extended),
                timeout=adapter.cfg.timeout,
            )
        except Exception as exc:
            raise SIMKLFetchError(f"live {status} check for {bucket} failed") from exc
        if resp.status_code != 200:
            raise SIMKLFetchError(f"live {status} check for {bucket} failed with HTTP {resp.status_code}")
        try:
            data = resp.json() if str(resp.text or "").strip() else None
        except Exception as exc:
            raise SIMKLFetchError(f"live {status} check for {bucket} returned invalid JSON") from exc
        for row in _rows_from_data(data, bucket):
            mapped = _normalize_row(bucket, row)
            out[_live_kind(mapped)].update(_live_match_tokens(mapped))
    return out


def split_by_live_status(
    adapter: Any,
    rows: Iterable[Any],
    status: str = "plantowatch",
    item_of: Callable[[Any], Mapping[str, Any]] = lambda row: row,
) -> tuple[list[Any], list[Any], list[dict[str, Any]]]:
    present: list[Any] = []
    absent: list[Any] = []
    unresolved: list[dict[str, Any]] = []
    candidates: list[tuple[Any, str, set[str]]] = []
    buckets: set[str] = set()
    for row in rows or []:
        item = item_of(row)
        tokens = _live_match_tokens(item)
        if not tokens:
            unresolved.append({"item": id_minimal(item), "hint": f"{status}_unverified"})
            continue
        kind = _live_kind(item)
        buckets.update(("movies", "anime") if kind == "movie" else ("shows", "anime"))
        candidates.append((row, kind, tokens))
    if not candidates:
        return present, absent, unresolved
    try:
        live = _live_status_tokens(adapter, [b for b in WATCHLIST_BUCKETS if b in buckets], status)
    except SIMKLFetchError as exc:
        _warn("live_status_check_failed", status=status, error=str(exc), items=len(candidates))
        unresolved.extend({"item": id_minimal(item_of(row)), "hint": f"{status}_check_failed"} for row, _, _ in candidates)
        return [], [], unresolved
    for row, kind, tokens in candidates:
        (present if not tokens.isdisjoint(live[kind]) else absent).append(row)
    return present, absent, unresolved


def split_live_watched(
    adapter: Any,
    rows: Iterable[Any],
    item_of: Callable[[Any], Mapping[str, Any]] = lambda row: row,
) -> tuple[list[Any], list[Any], list[dict[str, Any]]]:
    watched, pending, unresolved = split_by_live_status(adapter, rows, "completed", item_of)
    movies = [row for row in pending if _live_kind(item_of(row)) == "movie"]
    shows = [row for row in pending if _live_kind(item_of(row)) != "movie"]
    started, shows, unchecked = split_by_live_status(adapter, shows, "watching", item_of)
    return [*movies, *shows], [*watched, *started], [*unresolved, *unchecked]


def _chunk_items(seq: list[Mapping[str, Any]], n: int) -> Iterable[list[Mapping[str, Any]]]:
    size = max(1, int(n or 1))
    for i in range(0, len(seq), size):
        yield seq[i : i + size]


def add(
    adapter: Any,
    items: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    session = adapter.client.session
    headers = _headers(adapter)
    items_list: list[Mapping[str, Any]] = list(items or [])
    if not items_list:
        _info("write_skipped", op="add", reason="empty_payload", unresolved=0)
        return {
            "ok": True,
            "count": 0,
            "unresolved": [],
            "confirmed_keys": [],
            "skipped_keys": [],
            "presence_confirmed_keys": [],
        }
    items_list, watched = split_history_covered(items_list)
    unresolved: list[dict[str, Any]] = []
    if items_list and not _pair_scope():
        items_list, live_watched, unresolved = split_live_watched(adapter, items_list)
        watched.extend(live_watched)
    skipped_keys = [str(key) for item in watched if (key := simkl_key_of(id_minimal(item)) or simkl_key_of(item))]
    if skipped_keys:
        _unfreeze_if_present(skipped_keys)
        _info("write_skipped", op="add", reason="history_covers_watchlist", skipped=len(skipped_keys))
    if not items_list:
        return {
            "ok": not unresolved,
            "count": 0,
            "unresolved": unresolved,
            "confirmed_keys": [],
            "skipped_keys": skipped_keys,
            "skipped_reasons": dict.fromkeys(skipped_keys, "already_watched"),
            "presence_confirmed_keys": [],
        }
    batch = 500
    ok = 0
    confirmed_keys: list[str] = []
    for part in _chunk_items(items_list, batch):
        raw_payload, part_unresolved = _split_buckets(part)
        unresolved.extend(part_unresolved)
        if not raw_payload:
            continue
        body: dict[str, Any] = {}
        movies_payload = raw_payload.get("movies")
        shows_payload = raw_payload.get("shows")
        if movies_payload:
            body["movies"] = [
                {"ids": entry["ids"], "to": "plantowatch"} for entry in movies_payload
            ]
        if shows_payload:
            body["shows"] = [
                {"ids": entry["ids"], "to": "plantowatch"} for entry in shows_payload
            ]
        try:
            resp = session.post(
                URL_ADD,
                headers=headers,
                params=simkl_api_params_from_headers(headers),
                json=body,
                timeout=adapter.cfg.timeout,
            )
            content_type = resp.headers.get("Content-Type", "")
            resp_body: Any = (
                resp.json()
                if resp.text and "application/json" in content_type
                else {}
            )
            if 200 <= resp.status_code < 300:
                processed = _sum_processed_from_body(resp_body)
                if processed == 0:
                    for item in part:
                        ids = dict(item.get("ids") or {})
                        body_ids = {
                            k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v
                        }
                        if body_ids:
                            _freeze(
                                item,
                                action="add",
                                reasons=["not_processed"],
                                ids_sent=body_ids,
                            )
                    _warn("write_failed", op="add", status=resp.status_code, reason="not_processed", body=str(resp_body)[:180])
                ok += int(processed)
                if processed > 0:
                    sigs = _sigs_from_write_resp(resp_body)
                    if sigs:
                        to_add = _confirmed_items(part, sigs)
                        for item in to_add:
                            confirmed_key = simkl_key_of(id_minimal(item)) or simkl_key_of(item)
                            if confirmed_key:
                                confirmed_keys.append(str(confirmed_key))
                        if to_add:
                            _shadow_add_items(to_add)
                    elif processed == len(part):
                        _shadow_add_items(part)
                        for item in part:
                            confirmed_key = simkl_key_of(id_minimal(item)) or simkl_key_of(item)
                            if confirmed_key:
                                confirmed_keys.append(str(confirmed_key))
                    _unfreeze_if_present([simkl_key_of(id_minimal(it)) for it in part])
            else:
                _warn("write_failed", op="add", status=resp.status_code, body=(resp.text or '')[:180])
                for item in part:
                    ids = dict(item.get("ids") or {})
                    body_ids = {
                        k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v
                    }
                    if body_ids:
                        unresolved.append(
                            {
                                "item": id_minimal(item),
                                "hint": f"add_failed:{resp.status_code}",
                            }
                        )
                        _freeze(
                            item,
                            action="add",
                            reasons=[f"write_failed:{resp.status_code}"],
                            ids_sent=body_ids,
                        )
        except Exception as exc:
            _warn("write_failed", op="add", error=str(exc))
            for item in part:
                ids = dict(item.get("ids") or {})
                body_ids = {k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v}
                if body_ids:
                    unresolved.append(
                        {"item": id_minimal(item), "hint": "add_exception"},
                    )
                    _freeze(
                        item,
                        action="add",
                        reasons=["exception"],
                        ids_sent=body_ids,
                    )
    if ok and not confirmed_keys:
        unresolved_keys = {
            str(u.get("key") or simkl_key_of(u.get("item") or {}))
            for u in unresolved
            if isinstance(u, Mapping)
        }
        for item in items_list:
            confirmed_key = simkl_key_of(id_minimal(item)) or simkl_key_of(item)
            if confirmed_key and confirmed_key not in unresolved_keys:
                confirmed_keys.append(str(confirmed_key))
    confirmed_keys = list(dict.fromkeys(confirmed_keys))
    _info("write_done", op="add", ok=bool(items_list) and len(unresolved) == 0 and ok == len(items_list), applied=ok, unresolved=len(unresolved), skipped=len(skipped_keys))
    return {
        "ok": len(unresolved) == 0 and ok == len(items_list),
        "count": len(confirmed_keys),
        "unresolved": unresolved,
        "confirmed_keys": confirmed_keys,
        "skipped_keys": skipped_keys,
        "skipped_reasons": dict.fromkeys(skipped_keys, "already_watched"),
        "presence_confirmed_keys": confirmed_keys,
    }


def remove(
    adapter: Any,
    items: Iterable[Mapping[str, Any]],
) -> tuple[int, list[dict[str, Any]]]:
    session = adapter.client.session
    headers = _headers(adapter)
    items_list: list[Mapping[str, Any]] = list(items or [])
    if not items_list:
        _info("write_skipped", op="remove", reason="empty_payload", unresolved=0)
        return 0, []
    requested = len(items_list)
    present, absent, unresolved = split_by_live_status(adapter, items_list)
    ok = len(absent)
    if absent:
        _shadow_remove_keys([_mk_shadow_item(item)[0] for item in absent])
        _unfreeze_if_present([simkl_key_of(id_minimal(it)) for it in absent])
        _info("write_skipped", op="remove", reason="not_on_simkl_watchlist", skipped=len(absent))
    items_list = present
    batch = 500
    for part in _chunk_items(items_list, batch):
        payload, part_unresolved = _split_buckets(part)
        unresolved.extend(part_unresolved)
        if not payload:
            continue
        try:
            resp = session.post(
                URL_REMOVE,
                headers=headers,
                params=simkl_api_params_from_headers(headers),
                json=payload,
                timeout=adapter.cfg.timeout,
            )
            content_type = resp.headers.get("Content-Type", "").lower()
            resp_body: Any = (
                resp.json()
                if resp.text and "application/json" in content_type
                else {}
            )
            if 200 <= resp.status_code < 300:
                processed = _sum_processed_from_body(resp_body)
                empty_success = not str(resp.text or "").strip()
                if processed == 0 and empty_success:
                    ok += len(part)
                    _shadow_remove_keys([_mk_shadow_item(item)[0] for item in part])
                    _unfreeze_if_present([simkl_key_of(id_minimal(it)) for it in part])
                    _dbg("write_assumed_success", op="remove", reason="empty_body", applied=len(part))
                else:
                    if processed == 0:
                        for item in part:
                            ids = dict(item.get("ids") or {})
                            body_ids = {
                                k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v
                            }
                            if body_ids:
                                unresolved.append(
                                    {"item": id_minimal(item), "hint": "not_removed"},
                                )
                                _freeze(
                                    item,
                                    action="remove",
                                    reasons=["not_processed"],
                                    ids_sent=body_ids,
                                )
                        _warn("write_failed", op="remove", status=resp.status_code, reason="not_processed", body=(str(resp_body)[:180] if resp_body else "empty"))
                    ok += int(processed)
                    if processed > 0:
                        sigs = _sigs_from_write_resp(resp_body)
                        if sigs:
                            rm_keys = [_mk_shadow_item(item)[0] for item in _confirmed_items(part, sigs)]
                            if rm_keys:
                                _shadow_remove_keys(rm_keys)
                        elif processed == len(part):
                            _shadow_remove_keys([_mk_shadow_item(item)[0] for item in part])
                        _unfreeze_if_present([simkl_key_of(id_minimal(it)) for it in part])
            else:
                _warn("write_failed", op="remove", status=resp.status_code, body=(resp.text or '')[:180])
                for item in part:
                    ids = dict(item.get("ids") or {})
                    body_ids = {
                        k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v
                    }
                    if body_ids:
                        unresolved.append(
                            {
                                "item": id_minimal(item),
                                "hint": f"remove_failed:{resp.status_code}",
                            }
                        )
                        _freeze(
                            item,
                            action="remove",
                            reasons=[f"write_failed:{resp.status_code}"],
                            ids_sent=body_ids,
                        )
        except Exception as exc:
            _warn("write_failed", op="remove", error=str(exc))
            for item in part:
                ids = dict(item.get("ids") or {})
                body_ids = {k: v for k, v in ids.items() if k in _ALLOWED_ID_KEYS and v}
                if body_ids:
                    unresolved.append(
                        {"item": id_minimal(item), "hint": "remove_exception"},
                    )
                    _freeze(
                        item,
                        action="remove",
                        reasons=["exception"],
                        ids_sent=body_ids,
                    )
    _info("write_done", op="remove", ok=len(unresolved) == 0 and ok == requested, applied=ok, unresolved=len(unresolved), skipped=len(absent))
    return ok, unresolved
