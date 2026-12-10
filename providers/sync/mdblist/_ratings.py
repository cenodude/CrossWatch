# /providers/sync/mdblist/_ratings.py
# MDBList ratings sync module (activity-gated delta)
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import json
import re
import os
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Iterable, Mapping, TypeGuard

from cw_platform.id_map import canonical_key, minimal as id_minimal

from .._log import log as cw_log

from .._mod_common import request_with_retries

from ._common import (
    require_page,
    CursorPager,
    SHOW_BATCH_LIMIT,
    STATE_DIR,
    MDBListFetchError,
    state_file,
    as_epoch,
    as_iso,
    cfg_int,
    cfg_section,
    coalesce_since,
    get_watermark,
    has_auth,
    iso_ok,
    iso_z,
    mdblist_request,
    max_iso,
    now_iso,
    read_json,
    write_json,
    pad_since_iso,
    save_watermark,
    update_watermark_if_new,
    START_OF_TIME_ISO,
)
from ._progress import own_episode_ids


BASE = "https://api.mdblist.com"
URL_LIST = f"{BASE}/sync/ratings"
URL_UPSERT = f"{BASE}/sync/ratings"
URL_UNRATE = f"{BASE}/sync/ratings/remove"
URL_LAST_ACTIVITIES = f"{BASE}/sync/last_activities"


IMDB_RE = re.compile(r'^tt\d+$')

def _imdb_ok(value: object) -> str | None:
    if value is None:
        return None
    s = str(value).strip()
    if not s:
        return None
    return s if IMDB_RE.match(s) else None



def _dbg(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "ratings", "debug", msg, **fields)


def _info(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "ratings", "info", msg, **fields)


def _warn(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "ratings", "warn", msg, **fields)


def _error(msg: str, **fields: Any) -> None:
    cw_log("MDBLIST", "ratings", "error", msg, **fields)


def _log(msg: str, **fields: Any) -> None:
    _dbg(msg, **fields)


def _cache_path() -> Path:
    return state_file("mdblist_ratings.index.json")

_cfg = cfg_section
_cfg_int = cfg_int
_iso_ok = iso_ok
_iso_z = iso_z
_as_epoch = as_epoch
_as_iso = as_iso
_max_iso = max_iso
_pad_since_iso = pad_since_iso
_now_iso = now_iso


def _load_cache() -> dict[str, Any]:
    try:
        p = _cache_path()
        doc = read_json(p)
        if not isinstance(doc, dict):
            return {}
        items = dict(doc.get("items") or {})
        migrated, changed = _migrate_cache(items)
        if changed:
            _save_cache(migrated)
        return migrated
    except Exception:
        return {}


def _cache_version() -> int:
    doc = read_json(_cache_path())
    return 2 if isinstance(doc, dict) and doc.get("version") == 2 else 1


def _save_cache(items: Mapping[str, Any], *, precise: bool = False) -> None:
    try:
        doc = {"version": 2 if precise else _cache_version(), "generated_at": _now_iso(), "items": dict(items)}
        write_json(_cache_path(), doc)
    except Exception as e:
        _warn("cache_save_failed", error=str(e))


def _migrate_cache(items: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
    out: dict[str, Any] = {}
    changed = False
    for k, v in (items or {}).items():
        if not isinstance(v, Mapping):
            changed = True
            continue
        item = dict(v)
        ids = item.get("ids")
        if isinstance(ids, Mapping):
            ids2 = dict(ids)
            imdb_ok = _imdb_ok(ids2.get("imdb"))
            if imdb_ok:
                if str(ids2.get("imdb") or "") != imdb_ok:
                    ids2["imdb"] = imdb_ok
                    changed = True
            else:
                if "imdb" in ids2:
                    ids2.pop("imdb", None)
                    changed = True
            item["ids"] = ids2
        ek = _key_of(item)
        if not ek:
            changed = True
            continue
        if ek != str(k):
            changed = True
        cur = out.get(ek)
        if not cur:
            out[ek] = item
            continue
        r_new = str(item.get("rated_at") or "")
        r_old = str(cur.get("rated_at") or "")
        if r_new >= r_old:
            out[ek] = item
            changed = True
    if len(out) != len(items):
        changed = True
    return out, changed



def _fetch_last_activities(adapter: Any, *, apikey: str, timeout: float, retries: int) -> dict[str, Any] | None:
    client = getattr(adapter, "client", None)
    if client and hasattr(client, "last_activities"):
        try:
            data = client.last_activities()
            if isinstance(data, Mapping) and "error" not in data and "status" not in data:
                return dict(data)
        except Exception:
            pass
        return None
    try:
        r = mdblist_request(
            adapter,
            "GET",
            URL_LAST_ACTIVITIES,
            params={"apikey": apikey},
            timeout=timeout,
            max_retries=retries,
        )
        if 200 <= r.status_code < 300:
            data = r.json() if (r.text or "").strip() else {}
            return dict(data) if isinstance(data, Mapping) else None
    except Exception:
        return None
    return None


def _ids_for_mdblist(item: Mapping[str, Any]) -> dict[str, Any]:
    ids_raw: dict[str, Any] = dict(item.get("ids") or {})
    if not ids_raw:
        ids_raw = {
            "imdb": item.get("imdb") or item.get("imdb_id"),
            "tmdb": item.get("tmdb") or item.get("tmdb_id"),
            "tvdb": item.get("tvdb") or item.get("tvdb_id"),
            "trakt": item.get("trakt") or item.get("trakt_id"),
            "kitsu": item.get("kitsu") or item.get("kitsu_id"),
        }
    out: dict[str, Any] = {}
    imdb_val = _imdb_ok(ids_raw.get("imdb"))
    if imdb_val:
        out["imdb"] = imdb_val
    for key in ("tmdb", "tvdb", "trakt", "kitsu"):
        value = ids_raw.get(key)
        if value is None:
            continue
        try:
            out[key] = int(value)
        except Exception:
            continue
    return out


def _pick_kind(item: Mapping[str, Any]) -> str:
    t = str(item.get("type") or item.get("mediatype") or "").strip().lower()
    if t.endswith("s") and t in ("movies", "shows", "seasons", "episodes"):
        t = t[:-1]
    if t == "movie":
        return "movies"
    if t == "show":
        return "shows"
    if t == "season":
        return "seasons"
    if t == "episode":
        return "episodes"
    if str(item.get("movie") or "").lower() == "true":
        return "movies"
    if str(item.get("show") or "").lower() == "true":
        return "shows"
    return "movies"


def _type_norm(value: object) -> str:
    t = str(value or "").strip().lower()
    if t.endswith("s") and t in ("movies", "shows", "seasons", "episodes"):
        t = t[:-1]
    return t or "movie"



def _key_of(obj: Mapping[str, Any]) -> str:
    kind = str(obj.get("type") or "").lower()
    ids_src: Any = obj.get("ids") or obj
    if kind in ("season", "episode"):
        show_ids = obj.get("show_ids")
        if isinstance(show_ids, Mapping) and show_ids:
            ids_src = show_ids

    ids: dict[str, Any] = dict(ids_src or {})

    base = ""
    tmdb_val = ids.get("tmdb") or ids.get("tmdb_id")
    if tmdb_val is not None:
        try:
            base = f"tmdb:{int(tmdb_val)}"
        except Exception:
            base = ""

    if not base:
        imdb = _imdb_ok(ids.get("imdb") or ids.get("imdb_id")) or ""
        if imdb:
            base = f"imdb:{imdb}"

    if not base:
        trakt_val = ids.get("trakt") or ids.get("trakt_id")
        if trakt_val is not None:
            try:
                base = f"trakt:{int(trakt_val)}"
            except Exception:
                base = ""

    if not base:
        tvdb_val = ids.get("tvdb") or ids.get("tvdb_id")
        if tvdb_val is not None:
            try:
                base = f"tvdb:{int(tvdb_val)}"
            except Exception:
                base = ""

    if not base:
        kitsu_val = ids.get("kitsu") or ids.get("kitsu_id")
        if kitsu_val is not None:
            try:
                base = f"kitsu:{int(kitsu_val)}"
            except Exception:
                base = ""

    if kind in ("season", "episode") and not base:
        title = str(obj.get("series_title") or obj.get("title") or "").strip()
        year_val = obj.get("year")
        base = f"title:{title}|year:{year_val}" if title and year_val else ""

    if kind == "season":
        s = obj.get("season")
        if base and s is not None:
            return f"season:{base}:S{int(s)}"
        if base:
            return f"season:{base}"

    if kind == "episode":
        s = obj.get("season")
        e = obj.get("number")
        if e is None:
            e = obj.get("episode")
        if base and s is not None and e is not None:
            return f"episode:{base}:{int(s)}x{int(e)}"
        if base:
            return f"episode:{base}"

    if base:
        if base.startswith("tmdb:") and kind not in ("season", "episode"):
            return canonical_key({"type": kind, "ids": {"tmdb": base[5:]}})
        return base

    title = str(obj.get("title") or "").strip()
    year_val = obj.get("year")
    if title and year_val:
        return f"title:{title}|year:{year_val}"
    return f"obj:{hash(json.dumps(obj, sort_keys=True)) & 0xffffffff}"

def _valid_rating(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        rating = Decimal(str(value).strip())
        if not rating.is_finite() or not 1 <= rating <= 10:
            return None
        return float((rating * 2).quantize(Decimal("1"), rounding=ROUND_HALF_UP) / 2)
    except (InvalidOperation, ValueError, TypeError):
        return None


def _read_rating(row: Mapping[str, Any]) -> float | None:
    value = row.get("rating_precise")
    return _valid_rating(row.get("rating") if value is None else value)


def _journal_item(row: Mapping[str, Any]) -> dict[str, Any] | None:
    if str(row.get("category") or "").strip().lower() != "rated":
        return None
    typ = _type_norm(row.get("item_type"))
    ids = _ids_for_mdblist({"ids": row.get("ids") or {}})
    if not ids:
        return None
    out: dict[str, Any] = {"type": typ}
    if typ in ("season", "episode"):
        out["show_ids"] = ids
        out["ids"] = ids
        out["season"] = row.get("season")
        if typ == "episode":
            out["episode"] = row.get("episode")
    else:
        out["ids"] = ids
    rating = _read_rating(row)
    if rating is None:
        out["_removed"] = True
    else:
        out["rating"] = rating
    rated_at = row.get("value_at") or row.get("action_at")
    if _iso_ok(rated_at):
        out["rated_at"] = _iso_z(rated_at)
    return out


def _apply_journal_rows(
    cached: Mapping[str, Any],
    rows: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, Any], dict[str, int], str | None]:
    merged: dict[str, Any] = {
        str(k): dict(v) for k, v in (cached or {}).items() if isinstance(v, Mapping)
    }
    stats = {"added": 0, "removed": 0}
    latest_seen: str | None = None

    def _sort_key(row: Mapping[str, Any]) -> str:
        return str(row.get("action_at") or row.get("value_at") or "")

    def _merge_journal_item(prev: Mapping[str, Any] | None, cur: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(prev, Mapping):
            return dict(cur)

        out: dict[str, Any] = dict(prev)

        prev_ids = prev.get("ids") if isinstance(prev.get("ids"), Mapping) else {}
        cur_ids = cur.get("ids") if isinstance(cur.get("ids"), Mapping) else {}
        merged_ids: dict[str, Any] = dict(prev_ids or {})
        for ik, iv in (cur_ids or {}).items():
            if iv not in (None, ""):
                merged_ids[str(ik)] = iv
        if merged_ids:
            out["ids"] = merged_ids

        prev_show_ids = prev.get("show_ids") if isinstance(prev.get("show_ids"), Mapping) else {}
        cur_show_ids = cur.get("show_ids") if isinstance(cur.get("show_ids"), Mapping) else {}
        merged_show_ids: dict[str, Any] = dict(prev_show_ids or {})
        for ik, iv in (cur_show_ids or {}).items():
            if iv not in (None, ""):
                merged_show_ids[str(ik)] = iv
        if merged_show_ids:
            out["show_ids"] = merged_show_ids

        for fk, fv in cur.items():
            if fk in ("ids", "show_ids"):
                continue
            if fv is None:
                continue
            if isinstance(fv, str) and not fv.strip():
                continue
            out[fk] = fv

        return out

    for row in sorted((r for r in (rows or []) if isinstance(r, Mapping)), key=_sort_key):
        item = _journal_item(row)
        if not item:
            continue
        latest_seen = _max_iso(latest_seen, row.get("action_at") or row.get("value_at"))
        key = _key_of(item)
        if not key:
            continue
        if item.get("_removed") or item.get("rating") is None:
            if key in merged:
                merged.pop(key, None)
                stats["removed"] += 1
            continue
        merged[key] = _merge_journal_item(merged.get(key), item)
        stats["added"] += 1
    return merged, stats, latest_seen


def _partition_journal_rows(
    rows: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    remove_rows: list[dict[str, Any]] = []
    upsert_rows: list[dict[str, Any]] = []
    for row in rows or []:
        if not isinstance(row, Mapping):
            continue
        item = _journal_item(row)
        if not item:
            continue
        row_dict = dict(row)
        if item.get("_removed") or item.get("rating") is None:
            remove_rows.append(row_dict)
        else:
            upsert_rows.append(row_dict)
    return remove_rows, upsert_rows


def _row_movie(row: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        mv = row.get("movie") or {}
        ids = _ids_for_mdblist(mv.get("ids") or mv)
        if not ids:
            return None

        rating = _read_rating(row)
        rated_at = row.get("rated_at")

        out: dict[str, Any] = {"type": "movie", "ids": ids}
        if rating is None:
            out["_removed"] = True
        else:
            out["rating"] = rating
        if rated_at:
            out["rated_at"] = rated_at

        title = str(mv.get("title") or mv.get("name") or "").strip()
        y = mv.get("year") or mv.get("release_year")
        try:
            year = int(y) if y is not None else None
        except Exception:
            year = None
        if title:
            out["title"] = title
        if year:
            out["year"] = year
        return out
    except Exception:
        return None


def _row_show(row: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        sh = row.get("show") or {}
        ids = _ids_for_mdblist(sh.get("ids") or sh)
        if not ids:
            return None

        rating = _read_rating(row)
        rated_at = row.get("rated_at")

        out: dict[str, Any] = {"type": "show", "ids": ids}
        if rating is None:
            out["_removed"] = True
        else:
            out["rating"] = rating
        if rated_at:
            out["rated_at"] = rated_at

        title = str(sh.get("title") or sh.get("name") or "").strip()
        y = sh.get("year") or sh.get("first_air_year")
        if not y:
            fa = str(sh.get("first_air_date") or sh.get("first_aired") or "").strip()
            if len(fa) >= 4 and fa[:4].isdigit():
                y = int(fa[:4])
        try:
            year = int(y) if y is not None else None
        except Exception:
            year = None
        if title:
            out["title"] = title
        if year:
            out["year"] = year
        return out
    except Exception:
        return None


def _row_season(row: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        sv = row.get("season") or {}
        show = sv.get("show") or {}
        sh_ids = _ids_for_mdblist(show.get("ids") or show)
        ids = _ids_for_mdblist(sv.get("ids") or sv) or sh_ids
        if not ids:
            return None

        rating = _read_rating(row)
        rated_at = row.get("rated_at")

        out: dict[str, Any] = {"type": "season", "ids": ids, "season": sv.get("number")}
        if sh_ids:
            out["show_ids"] = sh_ids
        if rating is None:
            out["_removed"] = True
        else:
            out["rating"] = rating
        if rated_at:
            out["rated_at"] = rated_at

        show_title = str(show.get("title") or show.get("name") or "").strip()
        if show_title:
            out["series_title"] = show_title
            out["title"] = show_title

        y = show.get("year") or show.get("first_air_year")
        if not y:
            fa = str(show.get("first_air_date") or show.get("first_aired") or "").strip()
            if len(fa) >= 4 and fa[:4].isdigit():
                y = int(fa[:4])
        try:
            year = int(y) if y is not None else None
        except Exception:
            year = None
        if year:
            out["year"] = year
        return out
    except Exception:
        return None


def _row_episode(row: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        ev = row.get("episode") or {}
        show = ev.get("show") or {}
        sh_ids = _ids_for_mdblist(show.get("ids") or show)
        ids = _ids_for_mdblist(ev.get("ids") or ev) or sh_ids
        if not ids:
            return None

        rating = _read_rating(row)
        rated_at = row.get("rated_at")

        num = ev.get("number") if ev.get("number") is not None else ev.get("episode")
        out: dict[str, Any] = {
            "type": "episode",
            "ids": ids,
            "season": ev.get("season"),
            "episode": num,
        }
        if sh_ids:
            out["show_ids"] = sh_ids
        if rating is None:
            out["_removed"] = True
        else:
            out["rating"] = rating
        if rated_at:
            out["rated_at"] = rated_at

        show_title = str(show.get("title") or show.get("name") or "").strip()
        if show_title:
            out["series_title"] = show_title

        try:
            s = int(out.get("season") or 0)
            e = int(out.get("episode") or 0)
        except Exception:
            s = 0
            e = 0
        if s > 0 and e > 0:
            out["title"] = f"S{s:02d}E{e:02d}"
        elif show_title:
            out["title"] = show_title

        y = show.get("year") or show.get("first_air_year")
        if not y:
            fa = str(show.get("first_air_date") or show.get("first_aired") or "").strip()
            if len(fa) >= 4 and fa[:4].isdigit():
                y = int(fa[:4])
        try:
            year = int(y) if y is not None else None
        except Exception:
            year = None
        if year:
            out["year"] = year
        return out
    except Exception:
        return None


def build_index(
    adapter: Any,
    *,
    per_page: int = 1000,
) -> dict[str, dict[str, Any]]:
    cfg = _cfg(adapter)
    apikey = str(cfg.get("api_key") or "").strip()
    cached = _load_cache()

    if not has_auth(cfg):
        source = "cache" if cached else "empty"
        if cached:
            _dbg("index_cache_hit", source=source, reason="missing_auth", count=len(cached))
        else:
            _dbg("index_reconcile", reason="missing_auth", strategy="empty")
        _info("index_done", count=len(cached), source=source)
        return dict(cached) if cached else {}

    per_page = _cfg_int(cfg, "ratings_per_page", per_page)
    per_page = max(1, min(int(per_page), 1000))

    timeout = adapter.cfg.timeout
    retries = adapter.cfg.max_retries

    acts = _fetch_last_activities(adapter, apikey=apikey, timeout=timeout, retries=retries) or {}
    acts_ts_raw = acts.get("rated_at") if isinstance(acts, Mapping) else None
    acts_ts = _iso_z(acts_ts_raw) if _iso_ok(acts_ts_raw) else None
    journal_ts_raw = acts.get("journal_at") if isinstance(acts, Mapping) else None
    journal_ts = _iso_z(journal_ts_raw) if _iso_ok(journal_ts_raw) else None
    refresh_precision = _cache_version() < 2
    force_full = refresh_precision
    pending_removals = False

    wm = get_watermark("ratings")
    journal_wm = get_watermark("ratings_journal")
    if journal_ts and wm and journal_wm and not force_full:
        a = (_as_epoch(acts_ts) or 0) if acts_ts else 0
        b = _as_epoch(wm) or 0
        jn = _as_epoch(journal_ts) or 0
        jw = _as_epoch(journal_wm) or 0
        acts_unchanged = (not acts_ts) or (a <= b)
        if acts_unchanged and jn <= jw:
            _dbg("index_cache_hit", source="cache", reason="activities_unchanged", rated_at=acts_ts, journal_at=journal_ts, watermark=wm, journal_watermark=journal_wm, count=len(cached))
            _info("index_done", count=len(cached), source="cache")
            return dict(cached)
        if cached and jn > jw:
            journal_limit = max(50, min(per_page, 1000))
            journal = adapter.fetch_journal(since=journal_wm, limit=journal_limit, category="rated")
            journal_oldest = str(journal.get("journal_oldest_at") or "").strip()
            if journal.get("requires_full_sync") is True or (_iso_ok(journal_oldest) and (_as_epoch(journal_wm) or 0) < (_as_epoch(_iso_z(journal_oldest)) or 0)):
                _warn("index_reconcile", reason="journal_window_stale", strategy="full_replace", journal_oldest_at=journal_oldest, journal_watermark=journal_wm)
                force_full = True
            else:
                rows = journal.get("rows") if isinstance(journal.get("rows"), list) else []
                remove_rows, upsert_rows = _partition_journal_rows(rows)
                if remove_rows:
                    cached_after_remove, remove_stats, latest_remove_seen = _apply_journal_rows(cached, remove_rows)
                    cached = cached_after_remove
                    pending_removals = True
                else:
                    remove_stats = {"added": 0, "removed": 0}
                    latest_remove_seen = None

                if not upsert_rows:
                    if pending_removals:
                        _save_cache(cached)
                        update_watermark_if_new("ratings", _max_iso(latest_remove_seen, acts_ts))
                    update_watermark_if_new("ratings_journal", journal_ts)
                    _dbg("index_reconcile", reason="journal_applied", strategy="journal", rows=len(rows), added=remove_stats["added"], removed=remove_stats["removed"], rated_at=acts_ts or "-", journal_at=journal_ts, journal_watermark=journal_wm)
                    _info("index_done", count=len(cached), source="journal")
                    return dict(cached)

                _dbg(
                    "index_reconcile",
                    reason="journal_contains_upserts",
                    strategy="delta_after_journal",
                    rows=len(rows),
                    journal_removes=len(remove_rows),
                    journal_upserts=len(upsert_rows),
                    rated_at=acts_ts or "-",
                    journal_at=journal_ts,
                    journal_watermark=journal_wm,
                )

    if journal_ts and (not journal_wm) and cached:
        force_full = True

    if acts_ts and (not wm) and cached and not force_full:
        save_watermark("ratings", acts_ts)
        if journal_ts:
            save_watermark("ratings_journal", journal_ts)
        _dbg("index_cache_hit", source="cache", reason="baseline_watermark_set", watermark=acts_ts, count=len(cached))
        _info("index_done", count=len(cached), source="cache")
        return dict(cached)
    cfg_since = str(cfg.get("ratings_since") or "").strip() or None
    if force_full:
        env_since = str(os.getenv("MDBLIST_RATINGS_SINCE") or "").strip() or None
        since_base = cfg_since or env_since or START_OF_TIME_ISO
    else:
        since_base = coalesce_since("ratings", cfg_since, env_any="MDBLIST_RATINGS_SINCE")
    since_req = _pad_since_iso(since_base)

    sess = adapter.client.session
    out: dict[str, dict[str, Any]] = {}
    pager = CursorPager(per_page)
    latest_seen: str | None = None

    _dbg("index_reconcile", reason="delta_fetch", strategy="delta", since=since_req, per_page=per_page, timeout=timeout, retries=retries)
    while True:
        r = mdblist_request(
            adapter,
            "GET",
            URL_LIST,
            params={"apikey": apikey, **pager.params(), "since": since_req},
            timeout=timeout,
            max_retries=retries,
        )
        if r.status_code != 200:
            _warn("http_failed", op="index", method="GET", url=URL_LIST, status=r.status_code, page=pager.pages + 1, body=(r.text or '')[:160])
            raise MDBListFetchError("MDBList ratings snapshot incomplete")

        data = r.json() if (r.text or "").strip() else {}
        require_page(data, "ratings")
        more = pager.advance(data, r)
        movies = data.get("movies") or []
        shows = data.get("shows") or []
        seasons_top = data.get("seasons") or []
        episodes_top = data.get("episodes") or []

        minis: list[dict[str, Any]] = []
        for row in movies:
            m = _row_movie(row) if isinstance(row, Mapping) else None
            if m:
                minis.append(m)
        for row in shows:
            m = _row_show(row) if isinstance(row, Mapping) else None
            if m:
                minis.append(m)

            if isinstance(row, Mapping) and isinstance(row.get("seasons"), list):
                sh = row.get("show") or {}
                sh_ids_raw = sh.get("ids") or {}
                ids_sh = _ids_for_mdblist(sh)
                show_title = str(sh.get("title") or sh.get("name") or "").strip()
                y = sh.get("year") or sh.get("first_air_year")
                if not y:
                    fa = str(sh.get("first_air_date") or sh.get("first_aired") or "").strip()
                    if len(fa) >= 4 and fa[:4].isdigit():
                        y = int(fa[:4])
                try:
                    year = int(y) if y is not None else None
                except Exception:
                    year = None

                for sv in row.get("seasons") or []:
                    sr = _read_rating(sv)
                    sids = _ids_for_mdblist(sv)
                    ids_for_season = sids or ids_sh
                    if ids_for_season:
                        sm: dict[str, Any] = {
                            "type": "season",
                            "ids": ids_for_season,
                            "show_ids": ids_sh,
                            "season": sv.get("number"),
                        }
                        if sr is None:
                            sm["_removed"] = True
                        else:
                            sm["rating"] = sr
                        ra = sv.get("rated_at")
                        if ra:
                            sm["rated_at"] = ra
                        if show_title:
                            sm["series_title"] = show_title
                            sm["title"] = show_title
                        if year:
                            sm["year"] = year
                        minis.append(sm)

                    for ev in sv.get("episodes") or []:
                        er = _read_rating(ev)
                        eids = _ids_for_mdblist(ev)
                        ids_for_episode = eids or ids_sh
                        if not ids_for_episode:
                            continue
                        num = ev.get("number") if ev.get("number") is not None else ev.get("episode")
                        em: dict[str, Any] = {
                            "type": "episode",
                            "ids": ids_for_episode,
                            "show_ids": ids_sh,
                            "season": sv.get("number"),
                            "episode": num,
                        }
                        if er is None:
                            em["_removed"] = True
                        else:
                            em["rating"] = er
                        rae = ev.get("rated_at")
                        if rae:
                            em["rated_at"] = rae
                        if show_title:
                            em["series_title"] = show_title

                        try:
                            s_num = int(em.get("season") or 0)
                            e_num = int(em.get("episode") or 0)
                        except Exception:
                            s_num = 0
                            e_num = 0
                        if s_num > 0 and e_num > 0:
                            em["title"] = f"S{s_num:02d}E{e_num:02d}"
                        elif show_title:
                            em["title"] = show_title
                        if year:
                            em["year"] = year
                        minis.append(em)

        for row in seasons_top:
            m = _row_season(row) if isinstance(row, Mapping) else None
            if m:
                minis.append(m)
        for row in episodes_top:
            m = _row_episode(row) if isinstance(row, Mapping) else None
            if m:
                minis.append(m)

        for m in minis:
            k = _key_of(m)
            out[k] = m
            ra = m.get("rated_at")
            if _iso_ok(ra):
                latest_seen = _max_iso(latest_seen, ra)

        if not more:
            break
    if force_full and (out or refresh_precision):
        merged = {k: v for k, v in out.items() if not v.get("_removed") and v.get("rating") is not None}
        _save_cache(merged, precise=refresh_precision)
    else:
        merged = dict(cached)
        if out:
            for k, v in out.items():
                if v.get("_removed") or v.get("rating") is None:
                    merged.pop(k, None)
                else:
                    merged[k] = v
        if out or pending_removals:
            _save_cache(merged)

    update_watermark_if_new("ratings", _max_iso(latest_seen, acts_ts))
    if journal_ts:
        update_watermark_if_new("ratings_journal", journal_ts)

    _dbg("index_fetch_counts", count=len(out), latest_seen=latest_seen or "-", watermark=get_watermark("ratings") or "-", source="current")
    _info("index_done", count=len(merged), source="current")
    return merged


def _show_key(ids: Mapping[str, Any]) -> str:
    if ids.get("tmdb"):
        return canonical_key({"type": "show", "ids": {"tmdb": ids["tmdb"]}})
    if ids.get("imdb"):
        return f"imdb:{ids['imdb']}"
    if ids.get("trakt"):
        return f"trakt:{ids['trakt']}"
    if ids.get("tvdb"):
        return f"tvdb:{ids['tvdb']}"
    if ids.get("kitsu"):
        return f"kitsu:{ids['kitsu']}"
    return json.dumps(ids, sort_keys=True)


def _bucketize(
    items: Iterable[Mapping[str, Any]],
    *,
    unrate: bool = False,
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    body: dict[str, list[dict[str, Any]]] = {"movies": []}
    accepted: list[dict[str, Any]] = []

    shows_nested: dict[str, dict[str, Any]] = {}
    shows_plain: dict[str, dict[str, Any]] = {}
    seasons_index: dict[tuple[str, int], dict[str, Any]] = {}
    
    def _carry_meta(src: Mapping[str, Any], dst: dict[str, Any]) -> None:
        for k in ("title", "series_title", "year"):
            v = src.get(k)
            if v is None or v == "":
                continue
            if k == "year":
                try:
                    dst[k] = int(v)
                except Exception:
                    continue
            else:
                dst[k] = v

    def ensure_show_nested(ids: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        sk = _show_key(ids)
        grp = shows_nested.get(sk)
        if not grp:
            grp = {"ids": ids}
            shows_nested[sk] = grp
        return sk, grp

    def ensure_show_plain(ids: dict[str, Any]) -> dict[str, Any]:
        sk = _show_key(ids)
        grp = shows_plain.get(sk)
        if not grp:
            grp = {"ids": ids}
            shows_plain[sk] = grp
        return grp

    for item in items or []:
        kind = _pick_kind(item)

        if kind in ("seasons", "episodes"):
            ids = _ids_for_mdblist(item.get("show_ids") or {})
            if not ids:
                ids = _ids_for_mdblist(item)
            if not ids:
                continue
        else:
            ids = _ids_for_mdblist(item)
            if not ids:
                continue

        rating = _valid_rating(item.get("rating"))
        rated_at = item.get("rated_at")

        if kind == "movies":
            if rating is None and not unrate:
                continue
            obj: dict[str, Any] = {"ids": ids}
            if not unrate:
                obj["rating"] = rating
                if rated_at:
                    obj["rated_at"] = rated_at
            body["movies"].append(obj)

            acc: dict[str, Any] = {"type": "movie", "ids": ids}
            if not unrate:
                acc["rating"] = rating
                if rated_at:
                    acc["rated_at"] = rated_at
            _carry_meta(item, acc)
            accepted.append(acc)
            continue

        if kind == "shows":
            if rating is None and not unrate:
                continue
            grp_plain = ensure_show_plain(ids)
            if not unrate and rating is not None:
                grp_plain["rating"] = rating
                if rated_at:
                    grp_plain["rated_at"] = rated_at

            acc2: dict[str, Any] = {"type": "show", "ids": ids}
            if not unrate:
                acc2["rating"] = rating
                if rated_at:
                    acc2["rated_at"] = rated_at
            _carry_meta(item, acc2)
            accepted.append(acc2)
            continue

        if kind == "seasons":
            s_raw = next((v for v in (item.get("season"), item.get("number")) if v is not None), None)
            if s_raw is None:
                continue
            s = int(s_raw)

            sk, grp = ensure_show_nested(ids)
            sp: dict[str, Any] | None = seasons_index.get((sk, s))
            if sp is None:
                sp = {"number": s}
                seasons_index[(sk, s)] = sp
                seasons_list = grp.get("seasons")
                if not isinstance(seasons_list, list):
                    seasons_list = []
                    grp["seasons"] = seasons_list
                seasons_list.append(sp)

            if not unrate and rating is not None:
                sp["rating"] = rating
                if rated_at:
                    sp["rated_at"] = rated_at

            acc3: dict[str, Any] = {"type": "season", "ids": ids, "season": s}
            if not unrate:
                acc3["rating"] = rating
                if rated_at:
                    acc3["rated_at"] = rated_at
            if isinstance(item.get("show_ids"), Mapping):
                acc3["show_ids"] = _ids_for_mdblist(item.get("show_ids") or {}) or acc3.get("show_ids")
            _carry_meta(item, acc3)
            accepted.append(acc3)
            continue

        s_raw = item.get("season")
        e_raw = item.get("number") if item.get("number") is not None else item.get("episode")
        if s_raw is None or e_raw is None:
            continue

        sk, grp = ensure_show_nested(ids)
        s = int(s_raw)
        e = int(e_raw)

        sp2: dict[str, Any] | None = seasons_index.get((sk, s))
        if sp2 is None:
            sp2 = {"number": s}
            seasons_index[(sk, s)] = sp2
            seasons_list2 = grp.get("seasons")
            if not isinstance(seasons_list2, list):
                seasons_list2 = []
                grp["seasons"] = seasons_list2
            seasons_list2.append(sp2)

        ep: dict[str, Any] = {"number": e}
        own_ids = own_episode_ids(item.get("ids"), item.get("show_ids"), require_show=True)
        if own_ids:
            ep["ids"] = own_ids
        if not unrate and rating is not None:
            ep["rating"] = rating
            if rated_at:
                ep["rated_at"] = rated_at
        episodes_list = sp2.get("episodes")
        if not isinstance(episodes_list, list):
            episodes_list = []
            sp2["episodes"] = episodes_list
        episodes_list.append(ep)

        acc4: dict[str, Any] = {"type": "episode", "ids": ids, "season": s, "episode": e}
        if not unrate and rating is not None:
            acc4["rating"] = rating
            if rated_at:
                acc4["rated_at"] = rated_at
        if isinstance(item.get("show_ids"), Mapping):
            acc4["show_ids"] = _ids_for_mdblist(item.get("show_ids") or {}) or acc4.get("show_ids")
        _carry_meta(item, acc4)
        accepted.append(acc4)

    if shows_nested:
        for grp in shows_nested.values():
            seasons_list3 = grp.get("seasons")
            if isinstance(seasons_list3, list):
                grp["seasons"] = sorted(seasons_list3, key=lambda x: int(x.get("number") or 0))
                for sp3 in grp["seasons"]:
                    episodes_list3 = sp3.get("episodes")
                    if isinstance(episodes_list3, list):
                        sp3["episodes"] = sorted(episodes_list3, key=lambda x: int(x.get("number") or 0))
        body["shows_nested"] = list(shows_nested.values())

    if shows_plain:
        body["shows_plain"] = list(shows_plain.values())

    body = {k: v for k, v in body.items() if v}
    return body, accepted


def _chunk(seq: list[Any], n: int) -> Iterable[list[Any]]:
    n = max(1, int(n))
    for i in range(0, len(seq), n):
        yield seq[i : i + n]


def _write(
    adapter: Any,
    items: Iterable[Mapping[str, Any]],
    *,
    unrate: bool = False,
) -> tuple[int, list[dict[str, Any]]]:
    cfg = _cfg(adapter)
    apikey = str(cfg.get("api_key") or "").strip()
    items_list = list(items or [])
    if not has_auth(cfg):
        unresolved = [{"item": id_minimal(it), "hint": "missing_auth"} for it in items_list]
        _info("write_skipped", op="remove" if unrate else "add", reason="missing_auth", unresolved=len(unresolved))
        return 0, unresolved

    sess = adapter.client.session
    tmo = adapter.cfg.timeout
    rr = adapter.cfg.max_retries

    chunk_size = _cfg_int(cfg, "ratings_chunk_size", 25)
    delay_ms = _cfg_int(cfg, "ratings_write_delay_ms", 600)
    max_backoff_ms = _cfg_int(cfg, "ratings_max_backoff_ms", 8000)

    body, accepted = _bucketize(items_list, unrate=unrate)
    if not body:
        _info("write_skipped", op="remove" if unrate else "add", reason="empty_payload", unresolved=0)
        return 0, []

    ok = 0
    unresolved: list[dict[str, Any]] = []
    _dbg(
        "write_start",
        op="remove" if unrate else "add",
        movies=len(body.get("movies") or []),
        shows_nested=len(body.get("shows_nested") or []),
        shows_plain=len(body.get("shows_plain") or []),
        chunk_size=chunk_size,
    )

    stages: list[tuple[str, str]] = [
        ("movies", "movies"),
        ("shows_nested", "shows"),
        ("shows_plain", "shows"),
    ]

    for body_key, bucket in stages:
        rows = body.get(body_key) or []
        if not rows:
            continue

        stage = "" if body_key == bucket else body_key

        for part in _chunk(rows, min(chunk_size, SHOW_BATCH_LIMIT) if bucket == "shows" else chunk_size):
            payload = {bucket: part}
            url = URL_UNRATE if unrate else URL_UPSERT

            attempt = 0
            backoff = delay_ms

            while True:
                r = mdblist_request(
                    adapter,
                    "POST",
                    url,
                    params={"apikey": apikey},
                    json=payload,
                    timeout=tmo,
                    max_retries=rr,
                )

                if r.status_code in (200, 201, 204):
                    if r.status_code == 204 or not (r.text or "").strip():
                        d: dict[str, Any] = {}
                    else:
                        try:
                            d = r.json()
                        except Exception:
                            d = {}

                    kinds = ("movies", "shows", "seasons", "episodes")

                    if r.status_code == 204:
                        ok += len(part)
                    else:
                        if unrate:
                            removed = d.get("removed") or {}
                            n = sum(int(removed.get(k) or 0) for k in kinds) or len(part)
                            ok += n
                        else:
                            updated = d.get("updated") or {}
                            added = d.get("added") or {}
                            existing = d.get("existing") or {}
                            n = 0
                            n += sum(int(updated.get(k) or 0) for k in kinds)
                            n += sum(int(added.get(k) or 0) for k in kinds)
                            n += sum(int(existing.get(k) or 0) for k in kinds)
                            ok += n or len(part)

                    time.sleep(max(0.0, delay_ms / 1000.0))
                    break

                if r.status_code == 503:
                    _warn(
                        "rate_limit",
                        op="remove" if unrate else "add",
                        bucket=bucket,
                        stage=stage or bucket,
                        status=r.status_code,
                        attempt=attempt,
                        backoff_ms=backoff,
                        body=(r.text or '')[:180],
                    )
                    time.sleep(min(max_backoff_ms, backoff) / 1000.0)
                    attempt += 1
                    backoff = min(max_backoff_ms, int(backoff * 1.6) + 200)
                    if attempt <= 4:
                        continue

                _warn(
                    "write_failed",
                    op="remove" if unrate else "add",
                    bucket=bucket,
                    stage=stage or bucket,
                    status=r.status_code,
                    body=(r.text or '')[:200],
                )
                for x in part:
                    iid = x.get("ids") or {}
                    t = "show" if bucket == "shows" else "movie"
                    unresolved.append({"item": id_minimal({"type": t, "ids": iid}), "hint": f"http:{r.status_code}"})
                break

    if ok > 0 and not unresolved:
        cache = _load_cache()
        if unrate:
            for it in accepted:
                cache.pop(_key_of(it), None)
        else:
            for it in accepted:
                cache[_key_of(it)] = dict(it)
        _save_cache(cache)
        update_watermark_if_new("ratings", _now_iso())

    _info("write_done", op="remove" if unrate else "add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    return _write(adapter, items, unrate=False)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    return _write(adapter, items, unrate=True)
