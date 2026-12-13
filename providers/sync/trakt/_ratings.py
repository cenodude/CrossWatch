# /providers/sync/trakt/_ratings.py
# TRAKT Module for ratings sync functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from ._common import (
    status_hint,
    TraktPager,
    TraktPaginationError,
    ids_for_trakt,
    key_of,
    normalize_watchlist_row,
    pick_trakt_kind,
    scalar_ids,
    fetch_last_activities,
    update_watermarks_from_last_activities,
    state_file,
    _pair_scope,
    _is_capture_mode,
    _now_iso,
    _chunk,
    headers_for_adapter,
)
from cw_platform.id_map import migrate_media_index, minimal as id_minimal
from .._log import log as cw_log

BASE = "https://api.trakt.tv"
URL_RAT_MOV = f"{BASE}/sync/ratings/movies"
URL_RAT_SHO = f"{BASE}/sync/ratings/shows"
URL_RAT_SEA = f"{BASE}/sync/ratings/seasons"
URL_RAT_EPI = f"{BASE}/sync/ratings/episodes"
URL_UPSERT = f"{BASE}/sync/ratings"
URL_UNRATE = f"{BASE}/sync/ratings/remove"

def _cache_path() -> Path:
    return state_file("trakt_ratings.index.json")


_RETRYABLE_STATUS = {429, 500, 502, 503, 504}
_MAX_BACKOFF_SECONDS = 30
_MAX_PAGE_SIZE = 250
_PROVIDER = "TRAKT"
_FEATURE = "ratings"


def _dbg(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "debug", event, **fields)

def _info(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "info", event, **fields)

def _warn(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "warn", event, **fields)

def _error(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "error", event, **fields)



def _valid_rating(v: Any) -> int | None:
    try:
        i = int(str(v).strip())
        return i if 1 <= i <= 10 else None
    except Exception:
        return None


def _sleep_backoff(attempt: int, retry_after: str | None) -> None:
    ra = (retry_after or "").strip()
    if ra.isdigit():
        time.sleep(min(int(ra), _MAX_BACKOFF_SECONDS))
        return
    delay = min(2 ** max(attempt, 0), _MAX_BACKOFF_SECONDS)
    time.sleep(delay)



def _load_cache_doc() -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    try:
        p = _cache_path()
        if not p.exists():
            return {}
        doc = json.loads(p.read_text("utf-8") or "{}")
        if isinstance(doc, dict) and doc.get("schema") == 1:
            doc["items"] = migrate_media_index(doc.get("items"))
        return doc if isinstance(doc, dict) and doc.get("schema") == 1 else {}
    except Exception:
        return {}


def _save_cache_doc(items: Mapping[str, Any], wm: Mapping[str, Any]) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        p = _cache_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        doc = {"schema": 1, "generated_at": _now_iso(), "items": dict(items), "wm": dict(wm or {})}
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":"), sort_keys=True), "utf-8")
        os.replace(tmp, p)
    except Exception as e:
        _warn("cache_save_failed", cache="index", error=str(e))


def _extract_ratings_wm(acts: Mapping[str, Any]) -> dict[str, str]:
    def g(k: str) -> str:
        v = acts.get(k) or {}
        return str(v.get("rated_at") or "")

    return {"movies": g("movies"), "shows": g("shows"), "seasons": g("seasons"), "episodes": g("episodes")}


def _sanitize_ids_for_trakt(kind: str, ids: Mapping[str, Any]) -> dict[str, Any]:
    if kind == "seasons":
        allowed = ("tmdb", "imdb", "tvdb", "trakt")
    else:
        allowed = ("tmdb", "imdb", "tvdb", "trakt", "slug")
    out: dict[str, Any] = {}
    for k in allowed:
        v = ids.get(k)
        if v is None:
            continue
        s = str(v).strip()
        if not s:
            continue
        out[k] = s if k in {"imdb", "slug"} else (int(s) if s.isdigit() else None)
    return {k: v for k, v in out.items() if v is not None}


def _merge_by_canonical(dst: dict[str, Any], src: Iterable[Mapping[str, Any]]) -> None:
    def q(x: Mapping[str, Any]) -> tuple[int, str]:
        ids = x.get("ids") or {}
        score = sum(1 for k in ("trakt", "tmdb", "imdb", "tvdb") if ids.get(k))
        return score, str(x.get("rated_at") or "")

    def _merge_ids(a: Any, b: Any) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if isinstance(a, Mapping):
            out.update({str(k): v for k, v in a.items() if v not in (None, "")})
        if isinstance(b, Mapping):
            out.update({str(k): v for k, v in b.items() if v not in (None, "")})
        return out

    for m in src or []:
        k = key_of(m)
        cur = dst.get(k)
        if not cur:
            dst[k] = dict(m)
            continue

        merged = dict(cur)
        ids = _merge_ids(cur.get("ids"), m.get("ids"))
        if ids:
            merged["ids"] = ids
        show_ids = _merge_ids(cur.get("show_ids"), m.get("show_ids"))
        if show_ids:
            merged["show_ids"] = show_ids

        if m.get("rating") is not None:
            merged["rating"] = m.get("rating")
        ra_in = str(m.get("rated_at") or "")
        ra_cur = str(cur.get("rated_at") or "")
        if ra_in and (not ra_cur or ra_in >= ra_cur):
            merged["rated_at"] = ra_in

        if q(m) >= q(cur):
            for field, val in dict(m).items():
                if field in ("ids", "show_ids", "rating", "rated_at"):
                    continue
                if val not in (None, ""):
                    merged[field] = val

        dst[k] = merged


def _accepted_minimal_for_cache(
    t: str,
    ids: Mapping[str, Any],
    src: Mapping[str, Any],
    *,
    rating: int | None = None,
    rated_at: str | None = None,
) -> dict[str, Any]:
    m: dict[str, Any] = {"type": t, "ids": dict(ids)}
    if not ids:
        if src.get("title") is not None:
            m["title"] = src.get("title")
        if src.get("year") is not None:
            m["year"] = src.get("year")
    if rating is not None:
        m["rating"] = rating
    if rated_at:
        m["rated_at"] = rated_at

    keep_show_ids: dict[str, Any] | None = None
    show_ids = src.get("show_ids")
    if t in ("season", "episode") and isinstance(show_ids, Mapping) and show_ids:
        keep_show_ids = dict(show_ids)
        m["show_ids"] = keep_show_ids

    season = None
    if t in ("season", "episode"):
        season = src.get("season")
        if season is None:
            season = src.get("number")
        if season is not None:
            m["season"] = season

    ep = None
    if t == "episode":
        ep = src.get("episode")
        if ep is None:
            ep = src.get("number")
        if ep is not None:
            m["episode"] = ep

    res = id_minimal(m)
    if keep_show_ids:
        res["show_ids"] = keep_show_ids
    if season is not None and t in ("season", "episode"):
        res["season"] = season
    if ep is not None and t == "episode":
        res["episode"] = ep
    return res


def _fetch_bucket(
    sess: Any,
    headers: Mapping[str, Any],
    url: str,
    typ_hint: str,
    per_page: int,
    tmo: float,
    rr: int,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    pager = TraktPager("ratings")
    page = 1
    while True:
        for attempt in range(max(int(rr or 0), 0) + 1):
            try:
                r = sess.get(url, headers=headers, params={"page": page, "limit": per_page}, timeout=tmo)
                if r.status_code == 200:
                    rows = pager.read(r, page)
                    if not rows:
                        return out
                    for row in rows:
                        val = _valid_rating(row.get("rating"))
                        if not val:
                            continue
                        t = (row.get("type") or typ_hint).lower()
                        ra = row.get("rated_at") or row.get("user_rated_at")

                        if t == "movie" and isinstance(row.get("movie"), dict):
                            m = normalize_watchlist_row({"type": "movie", "movie": row["movie"]})
                        elif t == "show" and isinstance(row.get("show"), dict):
                            m = normalize_watchlist_row({"type": "show", "show": row["show"]})
                        elif t == "season" and isinstance(row.get("season"), dict):
                            se = row["season"]
                            show = row.get("show") or {}
                            show_ids = scalar_ids(show.get("ids"))
                            season_no = se.get("number")
                            m = id_minimal(
                                {
                                    "type": "season",
                                    "ids": scalar_ids(se.get("ids")),
                                    "show_ids": show_ids,
                                    "season": season_no,
                                    "series_title": show.get("title"),
                                    "title": show.get("title"),
                                }
                            )
                            if isinstance(show_ids, Mapping) and show_ids:
                                m["show_ids"] = dict(show_ids)
                            if season_no is not None:
                                m["season"] = season_no
                        elif t == "episode" and isinstance(row.get("episode"), dict):
                            ep = row["episode"]
                            show = row.get("show") or {}
                            show_ids = scalar_ids(show.get("ids"))
                            season_no = ep.get("season")
                            ep_no = ep.get("number")
                            m = id_minimal(
                                {
                                    "type": "episode",
                                    "ids": scalar_ids(ep.get("ids")),
                                    "show_ids": show_ids,
                                    "season": season_no,
                                    "episode": ep_no,
                                    "series_title": show.get("title"),
                                    "title": ep.get("title") or show.get("title"),
                                }
                            )
                            if isinstance(show_ids, Mapping) and show_ids:
                                m["show_ids"] = dict(show_ids)
                            if season_no is not None:
                                m["season"] = season_no
                            if ep_no is not None:
                                m["episode"] = ep_no
                        else:
                            continue

                        m["rating"] = val
                        if ra:
                            m["rated_at"] = ra
                        out.append(m)

                    if pager.last(r, page, rows):
                        return out
                    break

                if r.status_code in _RETRYABLE_STATUS and attempt < rr:
                    _warn("http_failed", op="index", url=url, page=page, status=r.status_code, attempt=attempt + 1, max_attempts=rr, retrying=True)
                    _sleep_backoff(attempt, r.headers.get("Retry-After"))
                    continue

                _warn("http_failed", op="index", url=url, page=page, status=r.status_code, body=((r.text or "")[:200]))
                pager.read(r, page)

            except TraktPaginationError:
                raise
            except Exception as e:
                if attempt < rr:
                    _warn("http_failed", op="index", url=url, page=page, error=str(e), attempt=attempt + 1, max_attempts=rr, retrying=True)
                    _sleep_backoff(attempt, None)
                    continue
                _warn("http_failed", op="index", url=url, page=page, error=str(e))
                raise TraktPaginationError(f"Trakt ratings request failed on page {page}") from e

        page += 1


def _dedupe_canonical(items: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    idx: dict[str, dict[str, Any]] = {}
    for m in items:
        k = key_of(m)
        cur = idx.get(k)
        if not cur:
            idx[k] = m
        else:
            if str(m.get("rated_at") or "") >= str(cur.get("rated_at") or ""):
                idx[k] = m
    return idx


def build_index(adapter: Any, *, per_page: int = 250) -> dict[str, dict[str, Any]]:
    per_page = int(getattr(adapter.cfg, "ratings_per_page", per_page) or per_page)
    per_page = max(1, min(per_page, _MAX_PAGE_SIZE))

    sess = adapter.client.session
    headers = headers_for_adapter(adapter)
    tmo = adapter.cfg.timeout
    rr = int(getattr(adapter.cfg, "max_retries", 3) or 3)

    doc = _load_cache_doc()
    cached_items = dict(doc.get("items") or {})
    cached_wm = dict(doc.get("wm") or {})

    acts = fetch_last_activities(sess, headers, timeout=tmo, max_retries=rr)
    update_watermarks_from_last_activities(acts)
    wm_remote = _extract_ratings_wm(acts or {}) if acts else None

    if wm_remote and cached_items:
        for k in ("movies", "shows", "seasons", "episodes"):
            if str(wm_remote.get(k, "")) > str(cached_wm.get(k, "")):
                break
        else:
            _dbg("index_cache_hit", reason="activities_unchanged", source="cache", count=len(cached_items))
            _info("index_done", count=len(cached_items), source="cache")
            return cached_items
    elif cached_items and not wm_remote:
        _dbg("index_cache_hit", reason="activities_unavailable", source="cache", count=len(cached_items))
        _info("index_done", count=len(cached_items), source="cache")
        return cached_items

    movies = _fetch_bucket(sess, headers, URL_RAT_MOV, "movie", per_page, tmo, rr)
    shows = _fetch_bucket(sess, headers, URL_RAT_SHO, "show", per_page, tmo, rr)
    seasons = _fetch_bucket(sess, headers, URL_RAT_SEA, "season", per_page, tmo, rr)
    episodes = _fetch_bucket(sess, headers, URL_RAT_EPI, "episode", per_page, tmo, rr)

    all_items = movies + shows + seasons + episodes
    _dbg("index_fetch_counts", count=len(all_items), movies=len(movies), shows=len(shows), seasons=len(seasons), episodes=len(episodes), source="current")
    idx = _dedupe_canonical(all_items)
    _info("index_done", count=len(idx), movies=len(movies), shows=len(shows), seasons=len(seasons), episodes=len(episodes), source="current")

    _save_cache_doc(idx, wm_remote or cached_wm)
    return idx


def _show_scope_ids(it: Mapping[str, Any]) -> dict[str, Any]:
    src = dict(it.get("show_ids") or {})
    out: dict[str, Any] = {}
    for k in ("trakt", "slug", "tmdb", "imdb", "tvdb"):
        v = src.get(k)
        if v is None:
            continue
        s = str(v).strip()
        if not s:
            continue
        if k in ("imdb", "slug"):
            out[k] = s
        else:
            out[k] = int(s) if s.isdigit() else None
    return {k: v for k, v in out.items() if v is not None}


def _show_key(ids: Mapping[str, Any]) -> str:
    return json.dumps(
        {k: ids.get(k) for k in ("trakt", "slug", "tmdb", "imdb", "tvdb") if ids.get(k)},
        sort_keys=True,
    )


def _own_child_ids(kind: str, ids: dict[str, Any], it: Mapping[str, Any]) -> dict[str, Any]:
    parent = _show_scope_ids(it)
    if kind == "seasons" and ids and parent and any(k in parent for k in ids) and all(str(parent.get(k)) == str(v) for k, v in ids.items() if k in parent):
        return {}
    return ids


def _as_number(value: Any) -> int | None:
    try:
        return None if value is None or isinstance(value, bool) else int(str(value).strip())
    except Exception:
        return None


def _coords(it: Mapping[str, Any]) -> tuple[int | None, int | None]:
    season = it.get("season") if it.get("season") is not None else it.get("season_number")
    episode = it.get("episode") if it.get("episode") is not None else it.get("episode_number")
    return _as_number(season), _as_number(episode)


def _unresolved(it: Mapping[str, Any], hint: str) -> dict[str, Any]:
    item = id_minimal(it)
    kind = str(it.get("type") or "").strip().lower()
    season, episode = _coords(it)
    if kind in {"season", "episode"} and season is not None and item.get("season") is None:
        item["season"] = season
    if kind == "episode" and episode is not None and item.get("episode") is None:
        item["episode"] = episode
    out: dict[str, Any] = {"item": item, "hint": hint}
    try:
        key = str(key_of(it) or "").strip()
    except Exception:
        key = ""
    if key:
        out["key"] = key
    return out


def _norm_ids(ids: Any) -> dict[str, str]:
    if not isinstance(ids, Mapping):
        return {}
    return {str(k): str(v).strip().lower() for k, v in ids.items() if v not in (None, "")}


def _ids_match(row_ids: Any, entry_ids: Any, *, exact: bool) -> bool:
    a, b = _norm_ids(row_ids), _norm_ids(entry_ids)
    if not a or not b:
        return False
    if exact:
        return a == b
    common = set(a) & set(b)
    return bool(common) and all(a[k] == b[k] for k in common)


def _title_match(row: Mapping[str, Any], entry: Mapping[str, Any]) -> bool:
    title = str(row.get("title") or "").strip().lower()
    return bool(title) and title == str(entry.get("title") or "").strip().lower() and str(row.get("year") or "") == str(entry.get("year") or "")


def _rows_for_entry(entry: Mapping[str, Any], rows: Sequence[Mapping[str, Any]]) -> list[int]:
    exact = [i for i, row in enumerate(rows) if _ids_match(row.get("ids"), entry.get("ids"), exact=True)]
    if exact:
        return exact
    if _norm_ids(entry.get("ids")):
        loose = [i for i, row in enumerate(rows) if _ids_match(row.get("ids"), entry.get("ids"), exact=False)]
    else:
        loose = [i for i, row in enumerate(rows) if not _norm_ids(row.get("ids")) and _title_match(row, entry)]
    return loose


def _entry_coords(entry: Mapping[str, Any]) -> set[tuple[int | None, int | None]]:
    out: set[tuple[int | None, int | None]] = set()
    for season in entry.get("seasons") or []:
        if not isinstance(season, Mapping):
            continue
        number = _as_number(season.get("number"))
        episodes = [e for e in (season.get("episodes") or []) if isinstance(e, Mapping)]
        if not episodes:
            out.add((number, None))
        out.update((number, _as_number(e.get("number"))) for e in episodes)
    return out


def _not_found_sources(
    resp: Any,
    bucket: str,
    part: list[tuple[dict[str, Any], list[Mapping[str, Any]]]],
    written: int,
) -> list[Mapping[str, Any]]:
    missing = resp.get("not_found") if isinstance(resp, Mapping) else None
    if not isinstance(missing, Mapping):
        return []
    groups = {k: [e for e in (missing.get(k) or []) if isinstance(e, Mapping)] for k in ("movies", "shows", "seasons", "episodes")}
    if not any(groups.values()):
        return []

    hit: list[Mapping[str, Any]] = []

    def mark(items: Iterable[Mapping[str, Any]]) -> None:
        for it in items:
            if not any(it is h for h in hit):
                hit.append(it)

    rows = [row for row, _src in part]
    entries = list(groups[bucket])
    if bucket == "shows":
        entries += [e for kind in ("seasons", "episodes") for e in groups[kind] if e.get("seasons")]
    unmatched = written <= 0 or any(groups[k] for k in groups if k != bucket and not (bucket == "shows" and k in ("seasons", "episodes")))
    for entry in entries:
        wanted = _entry_coords(entry)
        chosen = [it for i in _rows_for_entry(entry, rows) for it in part[i][1]
                  if not wanted or _coords(it) in wanted or (_coords(it)[0], None) in wanted]
        if not chosen:
            unmatched = True
        mark(chosen)
    if bucket == "shows" and any(not e.get("seasons") for k in ("seasons", "episodes") for e in groups[k]):
        unmatched = True

    if unmatched:
        mark(it for _row, src in part for it in src)
    return hit


def _bucketize_for_upsert(
    items: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    body, accepted, _sources, _dropped = _bucketize_rows(items)
    return body, [m for _src, m in accepted]


def _bucketize_rows(
    items: Iterable[Mapping[str, Any]],
) -> tuple[
    dict[str, list[dict[str, Any]]],
    list[tuple[Mapping[str, Any], dict[str, Any]]],
    dict[str, list[list[Mapping[str, Any]]]],
    list[tuple[Mapping[str, Any], str]],
]:
    body: dict[str, list[dict[str, Any]]] = {}
    sources: dict[str, list[list[Mapping[str, Any]]]] = {}
    accepted: list[tuple[Mapping[str, Any], dict[str, Any]]] = []
    dropped: list[tuple[Mapping[str, Any], str]] = []
    nested_shows: dict[tuple[str, str], dict[str, Any]] = {}

    def push(bucket: str, obj: dict[str, Any], src: Mapping[str, Any]) -> None:
        body.setdefault(bucket, []).append(obj)
        sources.setdefault(bucket, []).append([src])

    for it in items or []:
        rating = _valid_rating(it.get("rating"))
        if rating is None:
            dropped.append((it, "invalid_rating"))
            continue

        t_raw = str(it.get("type") or "").strip().lower()
        if t_raw not in {"movie", "show", "season", "episode", "series", "tv"}:
            dropped.append((it, "unsupported_type"))
            continue
        kind = (pick_trakt_kind(it) or "").lower()
        if kind not in {"movies", "shows", "seasons", "episodes"}:
            dropped.append((it, "unsupported_type"))
            continue

        ids = _sanitize_ids_for_trakt(kind, ids_for_trakt(it) or {})
        ids = _own_child_ids(kind, ids, it)
        obj: dict[str, Any]
        if ids:
            obj = {"ids": ids, "rating": rating}
        elif kind in {"episodes", "seasons"}:
            # Allow show-scoped episode ratings
            obj = {"rating": rating}
        elif kind in {"movies", "shows"} and it.get("title"):
            obj = {"title": it.get("title"), "rating": rating}
            if it.get("year") is not None:
                obj["year"] = it.get("year")
        else:
            dropped.append((it, "missing_ids"))
            continue
        ra = it.get("rated_at")
        if ra:
            obj["rated_at"] = ra

        if kind == "movies":
            push("movies", obj, it)
            t = "movie"
        elif kind == "shows":
            push("shows", obj, it)
            t = "show"
        elif kind == "seasons":
            if ids:
                push("seasons", obj, it)
            else:
                show_ids = _show_scope_ids(it)
                season_raw = it.get("season") if it.get("season") is not None else it.get("season_number")
                try:
                    season_i = int(str(season_raw))
                except Exception:
                    dropped.append((it, "invalid_season"))
                    continue
                if not show_ids:
                    dropped.append((it, "missing_ids"))
                    continue
                entry = nested_shows.setdefault((_show_key(show_ids), "season"), {"ids": show_ids, "seasons": {}, "src": []})
                entry["src"].append(it)
                season_entry = entry["seasons"].setdefault(season_i, {"number": season_i})
                season_entry["rating"] = rating
                if ra:
                    season_entry["rated_at"] = ra
            t = "season"
        elif kind == "episodes":
            season_no = it.get("season")
            if season_no is None:
                season_no = it.get("season_number")
            if season_no is None:
                season_no = it.get("number")
            episode_no = it.get("episode")
            if episode_no is None:
                episode_no = it.get("episode_number")

            show_ids = _show_scope_ids(it)
            show_scope_ok = bool(show_ids and season_no is not None and episode_no is not None)
            strong_ids = bool(ids and ("trakt" in ids or "tvdb" in ids))
            use_ids = bool(ids) and (strong_ids or not show_scope_ok)

            # Prefer show-scoped season/episode when only weak episode IDs
            if use_ids:
                push("episodes", obj, it)
            elif show_scope_ok:
                try:
                    season_i = int(str(season_no))
                    episode_i = int(str(episode_no))
                except Exception:
                    dropped.append((it, "invalid_episode"))
                    continue
                entry = nested_shows.setdefault((_show_key(show_ids), "episode"), {"ids": show_ids, "seasons": {}, "src": []})
                entry["src"].append(it)
                season_entry = entry["seasons"].setdefault(season_i, {"number": season_i, "episodes": []})
                ep_obj: dict[str, Any] = {"number": episode_i, "rating": rating}
                if ra:
                    ep_obj["rated_at"] = ra
                season_entry.setdefault("episodes", []).append(ep_obj)
            else:
                dropped.append((it, "missing_ids"))
                continue
            t = "episode"
        else:
            dropped.append((it, "unsupported_type"))
            continue

        accepted.append((it, _accepted_minimal_for_cache(t, ids, it, rating=rating, rated_at=str(ra) if ra else None)))

    for v in nested_shows.values():
        if not v.get("ids"):
            continue
        body.setdefault("shows", []).append({"ids": v["ids"], "seasons": list(v["seasons"].values())} if v.get("seasons") else {"ids": v["ids"]})
        sources.setdefault("shows", []).append(list(v["src"]))

    return body, accepted, sources, dropped


def _post_rows(
    sess: Any,
    url: str,
    headers: Mapping[str, Any],
    tmo: Any,
    chunk: int,
    op: str,
    body: Mapping[str, list[dict[str, Any]]],
    sources: Mapping[str, list[list[Mapping[str, Any]]]],
    counted: Callable[[Mapping[str, Any]], int],
) -> tuple[int, list[tuple[Mapping[str, Any], str]]]:
    ok_total = 0
    failed: list[tuple[Mapping[str, Any], str]] = []
    for bucket in ("movies", "shows", "seasons", "episodes"):
        rows = list(zip(body.get(bucket) or [], sources.get(bucket) or []))
        for part in _chunk(rows, chunk):
            r = sess.post(url, headers=headers, json={bucket: [row for row, _src in part]}, timeout=tmo)
            if r.status_code in (200, 201):
                d = r.json() or {}
                written = counted(d)
                ok_total += written
                failed.extend((it, "not_found") for it in _not_found_sources(d, bucket, part, written))
            else:
                _warn("write_failed", op=op, status=r.status_code, body=((r.text or "")[:200]))
                failed.extend((it, status_hint(r.status_code)) for _row, src in part for it in src)
    return ok_total, failed


def _bucket_total(block: Any) -> int:
    return sum(int(block.get(k) or 0) for k in ("movies", "shows", "seasons", "episodes")) if isinstance(block, Mapping) else 0


def _added_total(resp: Mapping[str, Any]) -> int:
    return _bucket_total(resp.get("added")) + _bucket_total(resp.get("updated"))


def _deleted_total(resp: Mapping[str, Any]) -> int:
    return _bucket_total(resp.get("deleted") or resp.get("removed"))


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    sess = adapter.client.session
    headers = headers_for_adapter(adapter)
    tmo = adapter.cfg.timeout

    body, accepted, sources, dropped = _bucketize_rows(items)
    unresolved = [_unresolved(it, hint) for it, hint in dropped]
    if not body:
        _info("write_skipped", op="add", reason="empty_payload", unresolved=len(unresolved))
        return 0, unresolved

    chunk = int(getattr(adapter.cfg, "ratings_chunk_size", 500) or 500)
    _dbg("write_prepare", op="add", movies=len(body.get("movies") or []), shows=len(body.get("shows") or []), seasons=len(body.get("seasons") or []), episodes=len(body.get("episodes") or []), chunk_size=chunk)

    ok_total, failed = _post_rows(sess, URL_UPSERT, headers, tmo, chunk, "add", body, sources, _added_total)
    unresolved.extend(_unresolved(it, hint) for it, hint in failed)
    had_failure = bool(failed)
    failed_ids = {id(it) for it, _hint in failed}

    if ok_total > 0:
        doc = _load_cache_doc()
        cache = dict(doc.get("items") or {})
        _merge_by_canonical(cache, [m for src, m in accepted if id(src) not in failed_ids])
        _save_cache_doc(cache, doc.get("wm") or {})

    _info("write_done", op="add", ok=(not had_failure and len(unresolved) == 0), applied=ok_total, unresolved=len(unresolved))
    return ok_total, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    sess = adapter.client.session
    headers = headers_for_adapter(adapter)
    tmo = adapter.cfg.timeout

    buckets: dict[str, list[dict[str, Any]]] = {}
    sources: dict[str, list[list[Mapping[str, Any]]]] = {}
    accepted_minimals: list[tuple[Mapping[str, Any], dict[str, Any]]] = []
    dropped: list[tuple[Mapping[str, Any], str]] = []
    nested: dict[tuple[str, str], dict[str, Any]] = {}

    def push(bucket: str, obj: dict[str, Any], src: list[Mapping[str, Any]]) -> None:
        buckets.setdefault(bucket, []).append(obj)
        sources.setdefault(bucket, []).append(src)

    def push_nested(it: Mapping[str, Any], scope: str) -> bool:
        show_ids = _show_scope_ids(it)
        season_raw = it.get("season") if it.get("season") is not None else it.get("season_number")
        episode_raw = it.get("episode") if it.get("episode") is not None else it.get("episode_number")
        try:
            season_i = int(str(season_raw))
            episode_i = int(str(episode_raw)) if scope == "episode" else None
        except Exception:
            return False
        if not show_ids:
            return False
        entry = nested.setdefault((_show_key(show_ids), scope), {"ids": show_ids, "seasons": {}, "src": []})
        entry["src"].append(it)
        season_entry = entry["seasons"].setdefault(season_i, {"number": season_i})
        if episode_i is not None:
            season_entry.setdefault("episodes", []).append({"number": episode_i})
        return True

    for it in items or []:
        t_raw = str(it.get("type") or "").strip().lower()
        if t_raw not in {"movie", "show", "season", "episode", "series", "tv"}:
            dropped.append((it, "unsupported_type"))
            continue
        kind = (pick_trakt_kind(it) or "").lower()
        if kind not in {"movies", "shows", "seasons", "episodes"}:
            dropped.append((it, "unsupported_type"))
            continue

        ids = _own_child_ids(kind, _sanitize_ids_for_trakt(kind, ids_for_trakt(it) or {}), it)
        if kind in {"movies", "shows"}:
            if ids:
                push(kind, {"ids": ids}, [it])
            elif it.get("title"):
                obj = {"title": it.get("title")}
                if it.get("year") is not None:
                    obj["year"] = it.get("year")
                push(kind, obj, [it])
            else:
                dropped.append((it, "missing_ids"))
                continue
            t = "movie" if kind == "movies" else "show"
        elif kind in {"seasons", "episodes"}:
            if ids:
                push(kind, {"ids": ids}, [it])
            elif not push_nested(it, "season" if kind == "seasons" else "episode"):
                dropped.append((it, "missing_ids"))
                continue
            t = "season" if kind == "seasons" else "episode"
        else:
            dropped.append((it, "unsupported_type"))
            continue

        accepted_minimals.append((it, _accepted_minimal_for_cache(t, ids, it)))

    for entry in nested.values():
        push("shows", {"ids": entry["ids"], "seasons": list(entry["seasons"].values())}, list(entry["src"]))

    unresolved = [_unresolved(it, hint) for it, hint in dropped]
    if not buckets:
        _info("write_skipped", op="remove", reason="empty_payload", unresolved=len(unresolved))
        return 0, unresolved

    chunk = int(getattr(adapter.cfg, "ratings_chunk_size", 500) or 500)
    ok_total, failed = _post_rows(sess, URL_UNRATE, headers, tmo, chunk, "remove", buckets, sources, _deleted_total)
    unresolved.extend(_unresolved(it, hint) for it, hint in failed)
    had_failure = bool(failed)
    failed_ids = {id(it) for it, _hint in failed}

    if ok_total > 0:
        doc = _load_cache_doc()
        cache = dict(doc.get("items") or {})
        for src, m in accepted_minimals:
            if id(src) not in failed_ids:
                cache.pop(key_of(m), None)
        _save_cache_doc(cache, doc.get("wm") or {})

    _info("write_done", op="remove", ok=(not had_failure and len(unresolved) == 0), applied=ok_total, unresolved=len(unresolved))
    return ok_total, unresolved
