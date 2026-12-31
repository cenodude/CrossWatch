# /providers/sync/anilist/_watchlist.py
# AniList watchlist sync functions
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations

import os
import re
import time
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

from pathlib import Path

from cw_platform import manual_mode
from cw_platform.id_map import migrate_media_key, minimal as id_minimal
from cw_platform.anime_mapping import AnimeMappingService
from cw_platform.anime_mapping.service import PAIR_FEATURE_OPTIONS_KEY, runtime_pair_feature_options

from ._common import read_json, state_file, write_json
from .._log import log as cw_log


def _dbg(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "watchlist", "debug", msg, **fields)

def _info(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "watchlist", "info", msg, **fields)

def _warn(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "watchlist", "warn", msg, **fields)

def _error(msg: str, **fields: Any) -> None:
    cw_log("ANILIST", "watchlist", "error", msg, **fields)

def _shadow_path() -> Path:
    return state_file("anilist_watchlist_shadow.json")


GQL_VIEWER = "query { Viewer { id name } }"

GQL_LIST = """
query ($userId: Int!, $type: MediaType!, $status: MediaListStatus!) {
  MediaListCollection(userId: $userId, type: $type, status: $status) {
    lists {
      entries {
        id
        status
        createdAt
        media {
          id
          idMal
          title { romaji english native }
          format
          seasonYear
          startDate { year }
        }
      }
    }
  }
}
""".strip()

GQL_LIST_FALLBACK = """
query ($userId: Int!, $type: MediaType!) {
  MediaListCollection(userId: $userId, type: $type) {
    lists {
      entries {
        id
        status
        createdAt
        media {
          id
          idMal
          title { romaji english native }
          format
          seasonYear
          startDate { year }
        }
      }
    }
  }
}
""".strip()

GQL_MEDIA_BY_MAL = """
query ($idMal: Int!, $type: MediaType!) {
  Media(idMal: $idMal, type: $type) { id idMal }
}
""".strip()

GQL_ENTRY_BY_MEDIA = """
query ($id: Int, $mediaId: Int, $userId: Int) {
  MediaList(id: $id, mediaId: $mediaId, userId: $userId) {
    id mediaId status progress repeat notes private
    score(format: POINT_100)
    startedAt { year }
    completedAt { year }
  }
}
""".strip()

GQL_SAVE_ENTRY = """
mutation ($mediaId: Int!, $status: MediaListStatus!) {
  SaveMediaListEntry(mediaId: $mediaId, status: $status) { id }
}
""".strip()

GQL_DELETE_ENTRY = """
mutation ($id: Int!) {
  DeleteMediaListEntry(id: $id) { deleted }
}
""".strip()

GQL_SEARCH = """
query ($search: String!, $page: Int = 1) {
  Page(page: $page, perPage: 10) {
    pageInfo { hasNextPage }
    media(search: $search, type: ANIME) {
      id
      idMal
      format
      seasonYear
      startDate { year }
      title { romaji english native }
    }
  }
}
""".strip()

_WS = re.compile(r"\s+")


def _shadow_load() -> dict[str, dict[str, Any]]:
    p = _shadow_path()
    data = read_json(p)
    if isinstance(data, dict) and data:
        out: dict[str, dict[str, Any]] = {}
        for key, entry in data.items():
            if not isinstance(entry, Mapping):
                continue
            current = str(key)
            current = migrate_media_key(current, {"type": entry.get("type"), "ids": entry.get("source_ids") or entry.get("ids") or {}})
            if current not in out or current == str(key):
                out[current] = dict(entry)
        return out
    return {}


def _shadow_save(d: Mapping[str, Any]) -> None:
    write_json(_shadow_path(), d)


def _pick_title(t: Mapping[str, Any] | None) -> str:
    if not isinstance(t, Mapping):
        return ""
    return str(t.get("english") or t.get("romaji") or t.get("native") or "").strip()


def _norm_title(s: str) -> str:
    s = (s or "").strip().lower()
    s = _WS.sub(" ", s)
    return s


def _to_int(v: Any) -> int | None:
    try:
        if v is None:
            return None
        if isinstance(v, bool):
            return None
        if isinstance(v, int):
            return int(v)
        s = str(v).strip()
        if not s:
            return None
        return int(float(s))
    except Exception:
        return None


def _anime_mapping_enabled(adapter: Any) -> bool:
    try:
        cfg = getattr(adapter, "raw_cfg", None)
        has_runtime_opts = isinstance(cfg, Mapping) and PAIR_FEATURE_OPTIONS_KEY in cfg
        opts = runtime_pair_feature_options(cfg if isinstance(cfg, Mapping) else {}, "watchlist")
        if has_runtime_opts and opts.get("use_anime_mapping") is False:
            return False
        block = cfg.get("anime_mapping") if isinstance(cfg, Mapping) else {}
        if not isinstance(block, Mapping):
            return False
        return bool(block.get("enabled", False))
    except Exception:
        return False


def _anime_mapping_ready(adapter: Any) -> bool:
    if not _anime_mapping_enabled(adapter):
        return False
    try:
        svc = AnimeMappingService(getattr(adapter, "raw_cfg", None))
        ready = bool(svc.ready())
        if not ready and not getattr(adapter, "_cw_anime_mapping_unavailable_logged", False):
            setattr(adapter, "_cw_anime_mapping_unavailable_logged", True)
            _warn("anime_mapping_unavailable", fallback="title_resolve")
        return ready
    except Exception as e:
        if not getattr(adapter, "_cw_anime_mapping_unavailable_logged", False):
            setattr(adapter, "_cw_anime_mapping_unavailable_logged", True)
            _warn("anime_mapping_unavailable", fallback="title_resolve", error_type=e.__class__.__name__)
        return False


def _anime_only_sync(adapter: Any) -> bool:
    try:
        cfg = getattr(adapter, "raw_cfg", None)
        if not (isinstance(cfg, Mapping) and PAIR_FEATURE_OPTIONS_KEY in cfg):
            return False
        opts = runtime_pair_feature_options(cfg if isinstance(cfg, Mapping) else {}, "watchlist")
        return bool(opts.get("anime_only_sync", False) and _anime_mapping_ready(adapter))
    except Exception:
        return False


def _has_anime_mapping_detail(item: Mapping[str, Any]) -> bool:
    detail = item.get("detail") if isinstance(item.get("detail"), Mapping) else {}
    amap = detail.get("anime_mapping") if isinstance(detail, Mapping) else {}
    return isinstance(amap, Mapping) and any(bool(v) for v in amap.values())


def _anime_enrich(adapter: Any, item: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(item or {})
    try:
        if not _anime_mapping_ready(adapter):
            return out
        svc = AnimeMappingService(getattr(adapter, "raw_cfg", None))
        enriched = svc.enrich_item(out)
        if isinstance(enriched, dict):
            ids0 = out.get("ids") if isinstance(out.get("ids"), Mapping) else {}
            ids1 = enriched.get("ids") if isinstance(enriched.get("ids"), Mapping) else {}
            if ids1 and dict(ids1) != dict(ids0 or {}):
                _dbg("mapping_enriched", ids_before=len(ids0 or {}), ids_after=len(ids1), title=str(out.get("title") or ""))
                enriched["_cw_anime_mapping"] = True
            return enriched
    except Exception as e:
        _dbg("mapping_enrich_failed", error_type=e.__class__.__name__)
    return out


def _tick(prog: Any, value: int, total: int | None = None, *, force: bool = False) -> None:
    if prog is None:
        return
    try:
        if total is not None:
            prog.tick(value, total=total, force=force)
        else:
            prog.tick(value)
    except Exception:
        pass


def _shadow_rev(shadow: Mapping[str, Any]) -> dict[int, str]:
    rev: dict[int, str] = {}
    for src_key, ent in (shadow or {}).items():
        if not src_key or not isinstance(ent, Mapping):
            continue
        aid = _to_int(ent.get("anilist_id"))
        if not aid or aid in rev:
            continue
        rev[aid] = str(src_key)
    return rev


def _score_candidate(
    *,
    want_title: str,
    want_year: int | None,
    want_kind: str,
    cand_title: str,
    cand_year: int | None,
    cand_format: str,
) -> int:
    wt = _norm_title(want_title)
    ct = _norm_title(cand_title)

    score = 0
    if wt and ct and wt == ct:
        score += 70
    elif wt and ct and (wt in ct or ct in wt):
        score += 20

    if want_year and cand_year:
        if want_year == cand_year:
            score += 30
        else:
            score -= 50

    k = (want_kind or "").lower()
    fmt = (cand_format or "").upper()

    if k == "movie":
        if fmt == "MOVIE":
            score += 5
    else:
        if fmt in ("TV", "TV_SHORT", "ONA", "OVA"):
            score += 5

    return score


def _resolve_media_id(adapter: Any, item: Mapping[str, Any]) -> tuple[int | None, dict[str, Any]]:
    item = _anime_enrich(adapter, item)
    ids = item.get("ids")
    ids = dict(ids) if isinstance(ids, Mapping) else {}
    mapped = bool(item.get("_cw_anime_mapping") or _has_anime_mapping_detail(item))

    mid = _to_int(ids.get("anilist"))
    if mid:
        _dbg(
            "resolve_hit",
            title=str(item.get("title") or ""),
            year=_to_int(item.get("year")),
            anilist_id=int(mid),
            method="direct_id",
            source="anime_mapping" if mapped else "item_ids",
        )
        return mid, {"anilist_id": int(mid)}

    mal = _to_int(ids.get("mal"))
    if mal:
        data = adapter.client.gql(
            GQL_MEDIA_BY_MAL,
            {"idMal": int(mal), "type": "ANIME"},
            feature="watchlist:resolve",
            tolerate_errors=True,
        )
        m = (data or {}).get("Media")
        if isinstance(m, Mapping):
            aid = _to_int(m.get("id"))
            if aid:
                meta: dict[str, Any] = {"anilist_id": int(aid)}
                mm = _to_int(m.get("idMal"))
                if mm:
                    meta["mal"] = int(mm)
                _dbg(
                    "resolve_hit",
                    title=str(item.get("title") or ""),
                    year=_to_int(item.get("year")),
                    anilist_id=int(aid),
                    mal=int(mal),
                    method="mal_lookup",
                    source="anime_mapping" if mapped else "item_ids",
                )
                return int(aid), meta

    if _anime_only_sync(adapter):
        _dbg(
            "resolve_miss",
            title=str(item.get("title") or ""),
            year=_to_int(item.get("year")),
            reason="anime_only_unmapped",
        )
        return None, {"anime_only_unmapped": True}

    title = str(item.get("title") or "").strip()
    if not title:
        return None, {}

    year = _to_int(item.get("year"))
    kind = str(item.get("type") or "").strip()

    q = adapter.client.gql(
        GQL_SEARCH,
        {"search": title, "page": 1},
        feature="watchlist:search",
        tolerate_errors=True,
    )
    page = (q or {}).get("Page")
    media = page.get("media") if isinstance(page, Mapping) else None
    if not isinstance(media, list) or not media:
        _dbg("resolve_miss", title=title, year=year, reason="no_results")
        return None, {}

    best_id: int | None = None
    best_meta: dict[str, Any] = {}
    best_score = -10_000

    for cand in media:
        if not isinstance(cand, Mapping):
            continue
        cid = _to_int(cand.get("id"))
        if not cid:
            continue

        ctitle = _pick_title(cand.get("title") if isinstance(cand.get("title"), Mapping) else None)
        if not ctitle:
            continue

        c_year = _to_int(cand.get("seasonYear"))
        if c_year is None:
            sd = cand.get("startDate")
            if isinstance(sd, Mapping):
                c_year = _to_int(sd.get("year"))

        c_fmt = str(cand.get("format") or "")
        score = _score_candidate(
            want_title=title,
            want_year=year,
            want_kind=kind,
            cand_title=ctitle,
            cand_year=c_year,
            cand_format=c_fmt,
        )

        if score > best_score:
            best_score = score
            best_id = int(cid)
            best_meta = {"anilist_id": int(cid)}
            cm = _to_int(cand.get("idMal"))
            if cm:
                best_meta["mal"] = int(cm)

    if best_id is None or best_score < 85:
        _dbg("resolve_miss", title=title, year=year, reason="low_score", best_score=int(best_score))
        return None, {}

    _dbg("resolve_hit", title=title, year=year, anilist_id=int(best_id), score=int(best_score))
    return best_id, best_meta


def _unresolved_item(m: Mapping[str, Any], reason: str) -> dict[str, Any]:
    out = dict(id_minimal(m))
    out["_cw_unresolved_reason"] = str(reason or "unknown")
    return out


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    prog_mk = getattr(adapter, "progress_factory", None)
    prog = prog_mk("watchlist") if callable(prog_mk) else None

    viewer = adapter.client.viewer()
    user_id = viewer.get("id") if isinstance(viewer, dict) else None
    if not user_id:
        raise RuntimeError("anilist_watchlist_missing_viewer")

    shadow = _shadow_load()
    rev = _shadow_rev(shadow)
    shadow_count = len(shadow)

    t0 = time.time()

    try:
        data = adapter.client.gql(
            GQL_LIST,
            {"userId": int(user_id), "type": "ANIME", "status": "PLANNING"},
            feature="watchlist:index",
        )
    except Exception as e:
        _warn("http_failed", op="build_index", source="planning_query", error_type=e.__class__.__name__, error=str(e), fallback="full_list")
        data = adapter.client.gql(
            GQL_LIST_FALLBACK,
            {"userId": int(user_id), "type": "ANIME"},
            feature="watchlist:index",
        )

    _dbg("index_fetch_counts", source="live", dur_ms=int((time.time() - t0) * 1000), shadow_entries=shadow_count)

    mlc = (data or {}).get("MediaListCollection")
    lists = mlc.get("lists") if isinstance(mlc, Mapping) else None
    if not isinstance(lists, list):
        raise RuntimeError("anilist_watchlist_invalid_list")

    out: dict[str, dict[str, Any]] = {}
    live_ids: set[int] = set()

    done = 0
    shadow_changed = False
    adopted = 0
    ignored = 0

    for lst in lists:
        if not isinstance(lst, Mapping):
            continue
        entries = lst.get("entries")
        if not isinstance(entries, list):
            continue

        for e in entries:
            if not isinstance(e, Mapping):
                continue
            if str(e.get("status") or "").upper() != "PLANNING":
                continue
            media = e.get("media")
            if not isinstance(media, Mapping):
                continue

            mid = _to_int(media.get("id"))
            if not mid:
                continue
            live_ids.add(int(mid))

            title = _pick_title(media.get("title") if isinstance(media.get("title"), Mapping) else None)
            if not title:
                continue

            year = _to_int(media.get("seasonYear"))
            if year is None:
                sd = media.get("startDate")
                if isinstance(sd, Mapping):
                    year = _to_int(sd.get("year"))

            mal = _to_int(media.get("idMal"))
            entry_id = _to_int(e.get("id"))

            ids: dict[str, Any] = {"anilist": int(mid)}
            if mal:
                ids["mal"] = int(mal)

            item = {
                "type": "anime",
                "title": title,
                "year": int(year or 0),
                "ids": ids,
                "anilist": {"list_entry_id": int(entry_id or 0), "status": "PLANNING"},
            }
            item = _anime_enrich(adapter, item)
            created = _to_int(e.get("createdAt")) or 0
            if created > 0:
                item["added_at"] = datetime.fromtimestamp(created, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

            src_key = rev.get(int(mid))
            if src_key:
                item["anilist"]["shadow"] = True
                item["anilist"]["shadow_source_key"] = src_key
                key = src_key

                ent = shadow.get(src_key)
                if isinstance(ent, Mapping):
                    src_ids = ent.get("source_ids")
                    if isinstance(src_ids, Mapping):
                        for ik, iv in src_ids.items():
                            if not ik or iv is None:
                                continue
                            k2 = str(ik).strip()
                            if not k2:
                                continue
                            sv = str(iv).strip()
                            if sv and k2 not in ids:
                                ids[k2] = sv

                if isinstance(ent, Mapping) and entry_id and _to_int(ent.get("list_entry_id")) != int(entry_id):
                    shadow[src_key] = dict(ent)
                    shadow[src_key]["list_entry_id"] = int(entry_id)
                    shadow[src_key]["updated_at"] = int(time.time())
                    shadow_changed = True
                adopted += 1
            else:
                key = adapter.key_of(item)

            if key:
                out[str(key)] = item

            done += 1
            if done % 250 == 0:
                _tick(prog, done)


    if shadow:
        for src_key, ent in (shadow or {}).items():
            if not src_key or not isinstance(ent, Mapping) or ent.get("ignored") is not True:
                continue
            if str(src_key) in out:
                continue
            ignored += 1
            src_ids = ent.get("source_ids")
            out[str(src_key)] = {
                "type": str(ent.get("type") or "unknown"),
                "title": str(ent.get("title") or ""),
                "year": int(_to_int(ent.get("year")) or 0),
                "ids": dict(src_ids) if isinstance(src_ids, Mapping) else {},
                "anilist": {"shadow": True, "ignored": True, "reason": str(ent.get("ignore_reason") or "ignored")},
            }

    if shadow:
        for k in list(shadow.keys()):
            ent = shadow.get(k)
            if not isinstance(ent, Mapping):
                shadow.pop(k, None)
                shadow_changed = True
                continue
            if ent.get("ignored") is True:
                continue
            aid = _to_int(ent.get("anilist_id"))
            if not aid or int(aid) not in live_ids:
                shadow.pop(k, None)
                shadow_changed = True

    if shadow_changed:
        _shadow_save(shadow)
        _dbg("cache_merged", source="shadow", mode="save")

    _tick(prog, done, force=True)
    if shadow_count:
        _dbg("cache_merged", source="shadow", entries=shadow_count, adopted=adopted, ignored=ignored)
    _info("index_done", count=len(out), adopted=adopted, ignored=ignored)
    return out


def _list_entry(adapter: Any, **lookup: int) -> Mapping[str, Any] | None:
    try:
        data = adapter.client.gql(GQL_ENTRY_BY_MEDIA, lookup, feature="watchlist:lookup", tolerate_errors=True)
    except Exception as exc:
        if getattr(exc, "status_code", None) == 404:
            return None
        raise
    entry = (data or {}).get("MediaList")
    return entry if isinstance(entry, Mapping) and _to_int(entry.get("id")) else None


def _has_list_data(entry: Mapping[str, Any]) -> bool:
    dates = [entry.get(name) for name in ("startedAt", "completedAt")]
    return any(entry.get(name) for name in ("progress", "score", "repeat", "notes", "private")) or any(
        isinstance(value, Mapping) and value.get("year") for value in dates)


def _keeps_status(entry: Mapping[str, Any]) -> bool:
    status = str(entry.get("status") or "").upper().strip()
    paused = status == "PAUSED" and not _to_int(entry.get("progress")) and manual_mode.active("ANILIST")
    return status != "PLANNING" and not paused


def add_detailed(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    lst = list(items or [])
    if not lst:
        return {"ok": True, "count": 0, "confirmed": 0, "confirmed_keys": [], "skipped_keys": [], "unresolved": []}

    prog_mk = getattr(adapter, "progress_factory", None)
    prog = prog_mk("watchlist", total=len(lst)) if callable(prog_mk) else None

    viewer = adapter.client.viewer()
    user_id = viewer.get("id") if isinstance(viewer, dict) else None

    shadow = _shadow_load()
    shadow_changed = False

    ok = 0
    unresolved: list[dict[str, Any]] = []
    confirmed_keys: list[str] = []
    skipped_keys: list[str] = []
    _seen_ok: set[str] = set()
    _seen_skip: set[str] = set()
    skipped = 0

    for i, it in enumerate(lst, start=1):
        enriched_item = _anime_enrich(adapter, it)
        mapped_item = bool(enriched_item.get("_cw_anime_mapping") or _has_anime_mapping_detail(enriched_item))
        m = id_minimal(enriched_item)
        if mapped_item:
            m["_cw_anime_mapping"] = True
        src_key = adapter.key_of(m) or ""
        ent = shadow.get(src_key) if src_key and isinstance(shadow, dict) else None


        if isinstance(ent, Mapping) and ent.get("ignored") is True:
            if src_key and src_key not in _seen_skip:
                skipped_keys.append(src_key)
                _seen_skip.add(src_key)
            skipped += 1
            _tick(prog, i, total=len(lst))
            continue

        if isinstance(ent, Mapping) and _to_int(ent.get("anilist_id")):
            mid = int(_to_int(ent.get("anilist_id")) or 0) or None
            meta: dict[str, Any] = {"anilist_id": int(mid)} if mid else {}
            if _to_int(ent.get("mal")):
                meta["mal"] = int(_to_int(ent.get("mal")) or 0)
        else:
            mid, meta = _resolve_media_id(adapter, m)

        if not mid:
            skip_reason = "anime_only_unmapped" if meta.get("anime_only_unmapped") else "not_anime_or_no_match"

            if src_key:
                ent2: dict[str, Any] = dict(shadow.get(src_key) or {})
                ent2["ignored"] = True
                ent2["ignore_reason"] = skip_reason
                ent2["type"] = str(m.get("type") or ent2.get("type") or "")
                src_ids = m.get("ids")
                if isinstance(src_ids, Mapping) and src_ids:
                    ent2["source_ids"] = {
                        str(k): str(v).strip()
                        for k, v in src_ids.items()
                        if k and v is not None and str(v).strip()
                    }
                ent2["title"] = str(m.get("title") or ent2.get("title") or "")
                ent2["year"] = int(_to_int(m.get("year")) or ent2.get("year") or 0)
                ent2["updated_at"] = int(time.time())
                shadow[src_key] = ent2
                shadow_changed = True
            _dbg("write_item_skipped", op="add", title=str(m.get('title') or ''), year=_to_int(m.get('year')), reason=skip_reason)
            if src_key and src_key not in _seen_skip:
                skipped_keys.append(src_key)
                _seen_skip.add(src_key)
            skipped += 1
            _tick(prog, i, total=len(lst))
            continue


        if user_id and src_key:
            try:
                ml = _list_entry(adapter, mediaId=int(mid), userId=int(user_id))
                if ml is not None:
                    if _keeps_status(ml):
                        unresolved.append(_unresolved_item(m, "existing_watch_status_preserved"))
                        _tick(prog, i, total=len(lst))
                        continue
                    entry_id0 = _to_int(ml.get("id"))
                    status0 = str(ml.get("status") or "").upper().strip()
                    if entry_id0 and status0 == "PLANNING":
                        ent2: dict[str, Any] = dict(shadow.get(src_key) or {})
                        ent2.pop("ignored", None)
                        ent2.pop("ignore_reason", None)
                        ent2["anilist_id"] = int(mid)
                        if _to_int(meta.get("mal")):
                            ent2["mal"] = int(_to_int(meta.get("mal")) or 0)
                        src_ids = m.get("ids")
                        if isinstance(src_ids, Mapping) and src_ids:
                            ent2["source_ids"] = {
                                str(k): str(v).strip()
                                for k, v in src_ids.items()
                                if k and v is not None and str(v).strip()
                            }
                        ent2["list_entry_id"] = int(entry_id0)
                        ent2["type"] = str(m.get("type") or ent2.get("type") or "")
                        ent2["title"] = str(m.get("title") or ent2.get("title") or "")
                        ent2["year"] = int(_to_int(m.get("year")) or ent2.get("year") or 0)
                        ent2["updated_at"] = int(time.time())
                        shadow[src_key] = ent2
                        shadow_changed = True
                        ok += 1
                        if src_key and src_key not in _seen_ok:
                            confirmed_keys.append(src_key)
                            _seen_ok.add(src_key)
                        _dbg("write_prepare", op="add", source="existing_entry", media_id=int(mid), src_key=str(src_key))
                        _tick(prog, i, total=len(lst))
                        continue
            except Exception as e:
                unresolved.append(_unresolved_item(m, f"lookup_failed:{e.__class__.__name__}"))
                _tick(prog, i, total=len(lst))
                continue

        try:
            res = adapter.client.gql(
                GQL_SAVE_ENTRY,
                {"mediaId": int(mid), "status": "PLANNING"},
                feature="watchlist:add",
                tolerate_errors=False,
            )
            entry = (res or {}).get("SaveMediaListEntry")
            entry_id = _to_int(entry.get("id") if isinstance(entry, Mapping) else None)

            ok += 1
            if src_key and src_key not in _seen_ok:
                confirmed_keys.append(src_key)
                _seen_ok.add(src_key)

            if src_key:
                ent2: dict[str, Any] = dict(shadow.get(src_key) or {})
                ent2.pop("ignored", None)
                ent2.pop("ignore_reason", None)
                ent2["anilist_id"] = int(mid)
                if "mal" in meta and _to_int(meta.get("mal")):
                    ent2["mal"] = int(meta["mal"])
                ent2["type"] = str(m.get("type") or ent2.get("type") or "")
                src_ids = m.get("ids")
                if isinstance(src_ids, Mapping) and src_ids:
                    ent2["source_ids"] = {
                        str(k): str(v).strip()
                        for k, v in src_ids.items()
                        if k and v is not None and str(v).strip()
                    }
                if entry_id:
                    ent2["list_entry_id"] = int(entry_id)
                ent2["title"] = str(m.get("title") or ent2.get("title") or "")
                ent2["year"] = int(_to_int(m.get("year")) or ent2.get("year") or 0)
                ent2["updated_at"] = int(time.time())
                shadow[src_key] = ent2
                shadow_changed = True
        except Exception as e:
            unresolved.append(_unresolved_item(m, f"add_failed:{e.__class__.__name__}"))

        _tick(prog, i, total=len(lst))

    if shadow_changed:
        _shadow_save(shadow)
        _dbg("cache_merged", source="shadow", mode="save")

    if unresolved:
        reasons: dict[str, int] = {}
        for u in unresolved:
            r = str(u.get("_cw_unresolved_reason") or "unknown")
            reasons[r] = reasons.get(r, 0) + 1
        _warn("write_failed", op="add", count=int(len(unresolved)), by_reason=",".join(f"{k}:{v}" for k, v in sorted(reasons.items())))

    _info("write_done", op="add", ok=len(unresolved) == 0, applied=int(ok), skipped=int(skipped), unresolved=len(unresolved))

    return {
        "ok": True,
        "count": int(ok),
        "confirmed": int(ok),
        "confirmed_keys": list(confirmed_keys),
        "skipped_keys": list(skipped_keys),
        "unresolved": list(unresolved),
    }


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    res = add_detailed(adapter, items)
    count = int((res or {}).get("confirmed", (res or {}).get("count", 0)) or 0)
    unresolved = (res or {}).get("unresolved") or []
    return count, list(unresolved) if isinstance(unresolved, list) else []


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    lst = list(items or [])
    if not lst:
        return 0, []

    prog_mk = getattr(adapter, "progress_factory", None)
    prog = prog_mk("watchlist", total=len(lst)) if callable(prog_mk) else None

    viewer = adapter.client.viewer()
    user_id = viewer.get("id") if isinstance(viewer, dict) else None
    if not user_id:
        _info("write_skipped", op="remove", reason="missing_viewer")
        return 0, [_unresolved_item(id_minimal(x), "missing_viewer") for x in lst]

    shadow = _shadow_load()
    shadow_changed = False

    ok = 0
    unresolved: list[dict[str, Any]] = []
    skipped = 0

    for i, it in enumerate(lst, start=1):
        enriched_item = _anime_enrich(adapter, it)
        mapped_item = bool(enriched_item.get("_cw_anime_mapping") or _has_anime_mapping_detail(enriched_item))
        m = id_minimal(enriched_item)
        if mapped_item:
            m["_cw_anime_mapping"] = True
        src_key = adapter.key_of(m) or ""
        ent = shadow.get(src_key) if src_key and isinstance(shadow.get(src_key), Mapping) else None
        if isinstance(ent, Mapping) and ent.get("ignored") is True:
            if src_key and src_key in shadow:
                shadow.pop(src_key, None)
                shadow_changed = True
            ok += 1
            skipped += 1
            _tick(prog, i, total=len(lst))
            continue

        entry_id = None
        aobj = m.get("anilist")
        if isinstance(aobj, Mapping):
            entry_id = _to_int(aobj.get("list_entry_id"))

        if entry_id is None and src_key and isinstance(shadow.get(src_key), Mapping):
            entry_id = _to_int(shadow[src_key].get("list_entry_id"))

        entry: Mapping[str, Any] | None = None
        try:
            if entry_id:
                entry = _list_entry(adapter, id=int(entry_id))
            if entry is None:
                mid, _meta = _resolve_media_id(adapter, m)
                if mid:
                    entry = _list_entry(adapter, mediaId=int(mid), userId=int(user_id))
        except Exception as e:
            unresolved.append(_unresolved_item(m, f"lookup_failed:{e.__class__.__name__}"))
            _tick(prog, i, total=len(lst))
            continue

        if entry is None and not entry_id:
            unresolved.append(_unresolved_item(m, "missing_list_entry_id"))
            _tick(prog, i, total=len(lst))
            continue

        if entry is None or str(entry.get("status") or "").upper().strip() != "PLANNING":
            ok += 1
            skipped += 1
            if src_key and src_key in shadow:
                shadow.pop(src_key, None)
                shadow_changed = True
            _tick(prog, i, total=len(lst))
            continue
        entry_id = _to_int(entry.get("id"))

        try:
            if entry_id is None:
                raise ValueError("missing_list_entry_id")
            if _has_list_data(entry):
                adapter.client.gql(GQL_SAVE_ENTRY, {"mediaId": int(entry["mediaId"]), "status": "PAUSED"},
                                   feature="watchlist:remove", tolerate_errors=False)
                ok += 1
                if src_key and src_key in shadow:
                    shadow.pop(src_key, None)
                    shadow_changed = True
                _tick(prog, i, total=len(lst))
                continue
            res = adapter.client.gql(
                GQL_DELETE_ENTRY,
                {"id": int(entry_id)},
                feature="watchlist:remove",
                tolerate_errors=False,
            )
            deleted = ((res or {}).get("DeleteMediaListEntry") or {}).get("deleted")
            if deleted is not True:
                unresolved.append(_unresolved_item(m, "delete_failed"))
            else:
                ok += 1
                if src_key and src_key in shadow:
                    shadow.pop(src_key, None)
                    shadow_changed = True
        except Exception as e:
            unresolved.append(_unresolved_item(m, f"remove_failed:{e.__class__.__name__}"))

        _tick(prog, i, total=len(lst))

    if shadow_changed:
        _shadow_save(shadow)
        _dbg("cache_merged", source="shadow", mode="save")

    if unresolved:
        reasons: dict[str, int] = {}
        for u in unresolved:
            r = str(u.get("_cw_unresolved_reason") or "unknown")
            reasons[r] = reasons.get(r, 0) + 1
        _warn("write_failed", op="remove", count=int(len(unresolved)), by_reason=",".join(f"{k}:{v}" for k, v in sorted(reasons.items())))

    _info("write_done", op="remove", ok=len(unresolved) == 0, applied=int(ok), skipped=int(skipped), unresolved=len(unresolved))

    return ok, unresolved
