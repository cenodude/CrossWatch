# /providers/sync/jellyfin/_ratings.py
# JELLYFIN Module for ratings sync functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import time
from typing import Any, Iterable, Mapping

from cw_platform.id_map import canonical_key, migrate_media_records, minimal as id_minimal
from ._common import (
    state_file,
    jf_get_library_roots,
    jf_resolve_library_id,
    jf_scope_ratings,
    make_logger,
    normalize as jelly_normalize,
    _now_iso_z,
    _pair_scope,
    _is_capture_mode,
)
from ._routes import items as items_route, user_data as user_data_route, user_params

def _unresolved_path() -> str:
    return str(state_file("jellyfin_ratings.unresolved.json"))

def _shadow_path() -> str:
    return str(state_file("jellyfin_ratings.shadow.json"))


def _meta_path() -> str:
    return str(state_file("jellyfin_ratings.meta.json"))


def _meta_load() -> dict[str, dict[str, Any]]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    try:
        with open(_meta_path(), "r", encoding="utf-8") as f:
            raw = json.load(f) or {}
            out: dict[str, dict[str, Any]] = {}
            for k, v in (raw or {}).items():
                if isinstance(v, dict):
                    out[str(k)] = dict(v)
            return out
    except Exception:
        return {}


def _meta_save(meta: Mapping[str, Mapping[str, Any]]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        path = _meta_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass



# shadow 
def _legacy_shadow_keys(data: Mapping[str, Any]) -> set[str]:
    if not isinstance(data, Mapping):
        return set()
    if data.get("identity_schema") == 2:
        return {str(key) for key in data.get("legacy_keys", [])}
    items = data.get("items")
    rows = items if isinstance(items, Mapping) else data
    return {str(key) for key in rows if str(key).startswith("tmdb:") and str(key)[5:].isdigit()}


def _shadow_load(*, current_items: Mapping[str, Any] | None = None) -> dict[str, int]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    try:
        with open(_shadow_path(), "r", encoding="utf-8") as f:
            raw = json.load(f) or {}
        items = raw.get("items")
        rows = items if isinstance(items, dict) else raw
        out = {str(k): int(v) for k, v in rows.items()}
        legacy = _legacy_shadow_keys(raw)
        if current_items is not None and legacy:
            resolved = {key for key in legacy if key in current_items or f"{key}#show" in current_items}
            for key in resolved:
                if key not in current_items:
                    out.pop(key, None)
            _shadow_save(out, legacy_keys=legacy - resolved)
        return out
    except Exception:
        return {}


def _shadow_save(d: Mapping[str, int], *, legacy_keys: set[str] | None = None) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        path = _shadow_path()
        if legacy_keys is None:
            try:
                with open(path, "r", encoding="utf-8") as f:
                    previous = json.load(f) or {}
                legacy_keys = _legacy_shadow_keys(previous)
            except (OSError, ValueError, TypeError):
                legacy_keys = set()
        doc: dict[str, Any] = {"identity_schema": 2, "items": dict(d)}
        remaining = sorted(legacy_keys & d.keys())
        if remaining:
            doc["legacy_keys"] = remaining
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass


_dbg, _info, _warn = make_logger("ratings")


def _dbg_enabled() -> bool:
    if os.getenv("CW_DEBUG") or os.getenv("CW_JELLYFIN_DEBUG"):
        return True
    lvl = (os.getenv("CW_JELLYFIN_LOG_LEVEL") or os.getenv("CW_LOG_LEVEL") or "").strip().lower()
    return lvl in ("debug", "trace")


# unresolved store
_UNRES_CACHE: dict[str, dict[str, Any]] = {}
_UNRES_DIRTY: set[str] = set()


def _load() -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    path = _unresolved_path()
    cached = _UNRES_CACHE.get(path)
    if cached is None:
        try:
            with open(path, "r", encoding="utf-8") as f:
                cached = migrate_media_records(json.load(f) or {}, "hint")
        except Exception:
            cached = {}
        _UNRES_CACHE[path] = cached
    return cached


def _save(obj: Mapping[str, Any]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    path = _unresolved_path()
    if _UNRES_CACHE.get(path) is not obj:
        _UNRES_CACHE[path] = dict(obj)
    _UNRES_DIRTY.add(path)


def _flush() -> None:
    for path in sorted(_UNRES_DIRTY):
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(_UNRES_CACHE.get(path) or {}, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
            os.replace(tmp, path)
        except Exception:
            pass
    _UNRES_DIRTY.clear()


def _freeze(item: Mapping[str, Any], *, reason: str) -> None:
    key = canonical_key(item)
    data = _load()
    ent = data.get(key) or {"feature": "ratings", "attempts": 0}
    ent.update({"hint": id_minimal(item)})
    ent["attempts"] = int(ent.get("attempts", 0)) + 1
    ent["reason"] = reason
    data[key] = ent
    _save(data)


def _thaw_if_present(keys: Iterable[str]) -> None:
    data = _load()
    changed = False
    for k in list(keys or []):
        if k in data:
            data.pop(k, None)
            changed = True
    if changed:
        _save(data)


# cfg
def _limit(adapter: Any) -> int:
    cfg = getattr(adapter, "cfg", None)
    v = getattr(cfg, "ratings_query_page", None)
    if v is None:
        v = 500
    try:
        return max(50, int(v))
    except Exception:
        return 500


# http helpers
def _body_snip(r: Any, n: int = 240) -> str:
    try:
        t = r.text() if callable(getattr(r, "text", None)) else getattr(r, "text", "")
        if not t:
            return "no-body"
        return (t[:n] + "…") if len(t) > n else t
    except Exception:
        return "no-body"


# low-level write (numeric rating 0..10; accepts 0..5 upscale)
def _rate(http: Any, uid: str, item_id: str, rating: float | None) -> bool:
    try:
        payload: dict[str, Any] = {}
        if rating is None:
            payload["Rating"] = None
        else:
            r_val = float(rating)
            if 0.0 <= r_val <= 5.0:
                r_val *= 2.0
            r_val = max(0.0, min(10.0, r_val))
            payload["Rating"] = round(r_val, 1)

        r1 = http.post(user_data_route(item_id), params=user_params(uid), json=payload)
        ok = getattr(r1, "status_code", 0) in (200, 204)
        if ok:
            return True

        _warn("write_failed", op="rate", user_id=uid, item_id=item_id, status=getattr(r1, 'status_code', None), body=_body_snip(r1))
        return False
    except Exception as e:
        _warn("write_failed", op="rate", item_id=item_id, error=repr(e))
        return False


# index builder
def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    prog_mk = getattr(adapter, "progress_factory", None)
    prog: Any = prog_mk("ratings") if callable(prog_mk) else None

    http = adapter.client
    uid = adapter.cfg.user_id
    page = _limit(adapter)
    start = 0

    scope_params = jf_scope_ratings(adapter.cfg)
    scope_libs: list[str] = []
    if isinstance(scope_params, Mapping):
        pid = scope_params.get("ParentId")
        if pid:
            scope_libs = [str(pid)]
        else:
            anc = scope_params.get("ParentIds")
            if isinstance(anc, (list, tuple)):
                scope_libs = [str(x) for x in anc if x]

    roots = jf_get_library_roots(adapter)
    query_parents: list[str | None] = []
    query_parents.extend(sorted(scope_libs))
    if not query_parents:
        query_parents = [None]
    scope_index = 0
    seen_pages: set[tuple[str, ...]] = set()

    out: dict[str, dict[str, Any]] = {}
    total_seen = 0

    meta = _meta_load()
    meta_changed = False

    while True:
        params: dict[str, Any] = {
            "userId": uid,
            "recursive": True,
            "includeItemTypes": "Movie,Series,Episode",
            "collapseBoxSetItems": False,
            "enableUserData": True,
            "fields": (
                "ProviderIds,ProductionYear,UserData,UserRating,Type,"
                "IndexNumber,ParentIndexNumber,SeriesName,Name,"
                "ParentId,LibraryId,AncestorIds"
            ),
            "startIndex": start,
            "limit": page,
            "enableTotalRecordCount": True,
            "hasUserRating": True,
            "sortBy": "SortName",
            "sortOrder": "Ascending",
        }
        current_parent = query_parents[scope_index]
        if current_parent:
            params["ParentId"] = current_parent

        r = http.get(items_route(), params=user_params(uid, params))
        body = r.json() or {}
        rows = body.get("Items") or []
        signature = tuple(str(row.get("Id") or "") for row in rows if isinstance(row, Mapping))
        if rows and signature in seen_pages:
            rows = []
        seen_pages.add(signature)
        if not rows:
            scope_index += 1
            if scope_index >= len(query_parents):
                break
            start = 0
            seen_pages.clear()
            continue

        for row in rows:
            total_seen += 1
            ud = row.get("UserData") or {}

            rating_raw = row.get("UserRating")
            if rating_raw is None:
                rating_raw = ud.get("Rating")
            if rating_raw is None:
                continue

            try:
                rf = float(rating_raw)
            except Exception:
                continue

            if rf <= 0.0:
                continue

            try:
                m_norm = jelly_normalize(row)
                lib_id = current_parent or jf_resolve_library_id(row, roots, scope_libs, http)
                m = dict(m_norm)
                m["library_id"] = lib_id
                m["rating"] = round(rf, 1)

                if m.get("type") == "episode":
                    s = m.get("season")
                    e = m.get("episode")
                    try:
                        s_i = int(s) if s is not None else 0
                        e_i = int(e) if e is not None else 0
                    except Exception:
                        s_i = 0
                        e_i = 0
                    if not m.get("series_title"):
                        st = str(row.get("SeriesName") or "").strip()
                        if st:
                            m["series_title"] = st
                    if s_i > 0 and e_i > 0:
                        m["title"] = f"S{s_i:02d}E{e_i:02d}"

                k = canonical_key(m)
                prev = meta.get(k)
                cur_rating = m.get("rating")
                if not isinstance(prev, dict):
                    prev = {"rating": cur_rating, "rated_at": _now_iso_z()}
                    meta[k] = prev
                    meta_changed = True
                else:
                    if prev.get("rating") != cur_rating:
                        prev["rating"] = cur_rating
                        prev["rated_at"] = _now_iso_z()
                        meta_changed = True
                ra = prev.get("rated_at")
                if ra:
                    m["rated_at"] = str(ra)
                jf_new = str((m.get("ids") or {}).get("jellyfin") or row.get("Id") or "")

                prev = out.get(k)
                if not prev:
                    out[k] = m
                else:
                    jf_prev = str((prev.get("ids") or {}).get("jellyfin") or "")
                    if jf_new and jf_prev and jf_new < jf_prev:
                        out[k] = m
            except Exception:
                pass

        start += len(rows)
        if prog:
            try:
                prog.tick(total_seen, total=max(total_seen, start))
            except Exception:
                pass
        total = int(body.get("TotalRecordCount") or 0)
        if len(rows) < page or (total and start >= total):
            scope_index += 1
            if scope_index >= len(query_parents):
                break
            start = 0
            seen_pages.clear()

    if prog:
        try:
            prog.done(ok=True, total=len(out))
        except Exception:
            pass

    if _dbg_enabled():
        seen_libs: dict[str, int] = {}
        for m in out.values():
            lid = m.get("library_id") or "NONE"
            lid_s = str(lid)
            seen_libs[lid_s] = seen_libs.get(lid_s, 0) + 1
        _dbg("library_id_distribution", libs=seen_libs)

    shadow = _shadow_load(current_items=out)
    if shadow:
        added = 0
        for k in shadow.keys():
            if k not in out:
                if k not in out:
                    m_shadow: dict[str, Any] = {"shadow": True}
                    prev = meta.get(k)
                    if isinstance(prev, dict):
                        if prev.get("rating") is not None:
                            m_shadow["rating"] = prev.get("rating")
                        if prev.get("rated_at"):
                            m_shadow["rated_at"] = str(prev.get("rated_at"))
                    out[k] = m_shadow
                added += 1
        if added:
            _dbg("cache_merged", source="shadow", added=added)

    _thaw_if_present(out.keys())
    _flush()
    _info("index_done", count=len(out))
    if meta_changed:
        _meta_save(meta)
    return out


# writes
def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    http = adapter.client
    uid = adapter.cfg.user_id
    ok = 0
    unresolved: list[dict[str, Any]] = []
    shadow = _shadow_load()
    meta = _meta_load()
    meta_changed = False

    from ._common import resolve_item_id

    for it in items or []:
        base: dict[str, Any] = dict(it or {})
        base_ids_raw = base.get("ids")
        if isinstance(base_ids_raw, Mapping):
            base_ids: dict[str, Any] = dict(base_ids_raw)
        else:
            base_ids = {}
        has_ids = bool(base_ids) and any(v not in (None, "", 0) for v in base_ids.values())

        rating_raw = base.get("rating")
        if rating_raw is None:
            unresolved.append({"item": id_minimal(base), "hint": "invalid_rating"})
            _freeze(base, reason="invalid_rating")
            continue

        try:
            rf = float(rating_raw)
        except Exception:
            unresolved.append({"item": id_minimal(base), "hint": "invalid_rating"})
            _freeze(base, reason="invalid_rating")
            continue

        m = jelly_normalize(base) if not has_ids else base

        try:
            k = canonical_key(m) or canonical_key(base)
        except Exception:
            k = None
        if not k:
            unresolved.append({"item": id_minimal(base), "hint": "missing_ids_for_key"})
            _freeze(base, reason="missing_ids_for_key")
            continue

        iid = resolve_item_id(adapter, m)
        if not iid:
            unresolved.append({"item": id_minimal(m), "hint": "not_in_library"})
            _freeze(m, reason="resolve_failed")
            continue

        if _rate(http, uid, iid, rf):
            ok += 1
            shadow[k] = int(shadow.get(k, 0)) + 1
            ra = str(base.get("rated_at") or m.get("rated_at") or "") or _now_iso_z()
            cur = meta.get(k) if isinstance(meta.get(k), dict) else {}
            cur = dict(cur or {})
            cur["rating"] = round(rf, 1)
            cur["rated_at"] = ra
            meta[k] = cur
            meta_changed = True
            _thaw_if_present([k])
        else:
            unresolved.append({"item": id_minimal(m), "hint": "rate_failed"})
            _freeze(m, reason="write_failed")

    shadow = {k: v for k, v in shadow.items() if v > 0}
    _shadow_save(shadow)
    if meta_changed:
        _meta_save(meta)

    _info("write_done", op="add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    _flush()
    return ok, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    http = adapter.client
    uid = adapter.cfg.user_id
    ok = 0
    unresolved: list[dict[str, Any]] = []
    shadow = _shadow_load()
    meta = _meta_load()
    meta_changed = False

    from ._common import resolve_item_id

    for it in items or []:
        base: dict[str, Any] = dict(it or {})
        base_ids_raw = base.get("ids")
        if isinstance(base_ids_raw, Mapping):
            base_ids: dict[str, Any] = dict(base_ids_raw)
        else:
            base_ids = {}
        has_ids = bool(base_ids) and any(v not in (None, "", 0) for v in base_ids.values())

        m = jelly_normalize(base) if not has_ids else base

        try:
            k = canonical_key(m) or canonical_key(base)
        except Exception:
            k = None
        if not k:
            unresolved.append({"item": id_minimal(base), "hint": "missing_ids_for_key"})
            _freeze(base, reason="missing_ids_for_key")
            continue

        iid = resolve_item_id(adapter, m)
        if not iid:
            unresolved.append({"item": id_minimal(m), "hint": "not_in_library"})
            _freeze(m, reason="resolve_failed")
            continue

        if _rate(http, uid, iid, None):
            ok += 1
            if k in meta:
                meta.pop(k, None)
                meta_changed = True
            cur = int(shadow.get(k, 0))
            nxt = max(0, cur - 1)
            if nxt > 0:
                shadow[k] = nxt
            else:
                shadow.pop(k, None)
            _thaw_if_present([k])
        else:
            unresolved.append({"item": id_minimal(m), "hint": "clear_failed"})
            _freeze(m, reason="write_failed")

    shadow = {k: v for k, v in shadow.items() if v > 0}
    _shadow_save(shadow)
    if meta_changed:
        _meta_save(meta)

    _info("write_done", op="remove", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    _flush()
    return ok, unresolved
