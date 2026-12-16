# /providers/sync/plex/_ratings.py
# Plex Module for ratings synchronization
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from .._path_matching import path_fallback

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Lock
from typing import Any, Iterable, Mapping, cast

from ._common import (
    _fb_cache_flush,
    _as_base_url,
    _xml_to_container,
    active_pms_token,
    as_epoch as _as_epoch,
    configure_plex_context,
    episode_rating_key_from_show,
    force_episode_title as _force_episode_title,
    has_external_ids,
    home_scope_enter,
    home_scope_exit,
    item_guid_candidates,
    iso_from_epoch as _iso,
    minimal_from_history_row,
    normalize as plex_normalize,
    normalize_discover_row,
    prime_external_ids,
    forget_changed_ids,
    plex_cfg_get,
    plex_feature_library_ids,
    plex_headers,
    raise_home_scope_not_applied,
    server_find_rating_key_by_guid,
    plex_worker_count,
    season_rating_key_from_show,
    section_allowed,
    native_item_matches,
    unresolved_home_scope_not_applied,
    emit,
    make_logger,
)

from ._history import (
    _build_guid_index as _hist_build_guid_index,
    _pms_find_in_guid_index as _hist_find_in_guid_index,
)

from cw_platform import capture_mode
from cw_platform.id_map import canonical_key, minimal as id_minimal, ids_from

_dbg, _info, _warn, _error, _log = make_logger("ratings")


def _emit(evt: dict[str, Any]) -> None:
    emit(evt, default_feature="ratings")


def _preferred_pms_token(adapter: Any) -> tuple[str, str]:
    cli = getattr(adapter, "client", None)
    srv = getattr(cli, "server", None)

    for source, value in (
        ("active_pms_token", active_pms_token(adapter)),
        ("server._token", getattr(srv, "_token", None)),
        ("client._pms_token", getattr(cli, "_pms_token", None)),
        ("cfg.pms_token", getattr(getattr(cli, "cfg", None), "pms_token", None)),
    ):
        tok = str(value or "").strip()
        if tok:
            return tok, source
    return "", "none"


def _selected_account_id_for_query(adapter: Any) -> int:
    def _int_or_zero(v: Any) -> int:
        try:
            return int(v or 0)
        except Exception:
            return 0

    cfg_acct_id = _int_or_zero(plex_cfg_get(adapter, "account_id", 0))
    if not cfg_acct_id:
        cfg_acct_id = _int_or_zero(getattr(getattr(adapter, "cfg", None), "account_id", None))
    cli_acct_id = _int_or_zero(getattr(getattr(adapter, "client", None), "user_account_id", None))
    return cfg_acct_id or cli_acct_id


def _shared_user_scope_active(adapter: Any) -> bool:
    try:
        cli = getattr(adapter, "client", None)
        return str(getattr(cli, "_user_scope_kind", "") or "").strip().lower() == "shared" or bool(getattr(cli, "_cloud_token_suppressed", False))
    except Exception:
        return False

def _container_from_plex_response(resp: Any) -> Mapping[str, Any] | None:
    try:
        headers = getattr(resp, "headers", None) or {}
        ct = str(headers.get("Content-Type", "") or "").lower()
        if "json" in ct:
            try:
                data = resp.json()
            except Exception:
                data = json.loads(resp.text or "{}")
            return cast(Mapping[str, Any], data) if isinstance(data, dict) else None
        txt = str(getattr(resp, "text", "") or "")
        return cast(Mapping[str, Any], _xml_to_container(txt)) if txt else None
    except Exception:
        return None

def _norm_rating(v: Any) -> int | None:
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:
        return None
    if f < 0:
        return None

    i = int(f + 0.5)
    if i > 10:
        i = 10
    return i

@path_fallback("PLEX", "ratings")
def _resolve_rating_key(adapter: Any, it: Mapping[str, Any]) -> str | None:
    if not isinstance(it, Mapping):
        return None
    ids = ids_from(cast(Mapping[str, Any], it))
    show_ids: dict[str, Any] = {}
    try:
        raw_show_ids = it.get("show_ids") or {}
        if isinstance(raw_show_ids, Mapping):
            show_ids = ids_from({"ids": dict(raw_show_ids)})
    except Exception:
        show_ids = {}
    srv = getattr(getattr(adapter, "client", None), "server", None)
    if not srv:
        return None

    kind_raw = str(it.get("type") or "").strip().lower()
    kind = {"movies":"movie","shows":"show","series":"show","anime":"show","tv":"show","tv_shows":"show","tvshows":"show"}.get(kind_raw, kind_raw)
    if kind not in {"movie", "show", "season", "episode"}:
        return None

    is_episode = kind == "episode"
    is_season = kind == "season"
    is_show = kind == "show"
    is_movie = kind == "movie"

    def _otype(o: Any) -> str:
        return str(getattr(o, "type", "") or "").strip().lower()

    def _accept_obj(o: Any) -> bool:
        t = _otype(o)
        if is_movie:
            return t == "movie"
        if is_show:
            return t == "show"
        if is_season:
            return t in {"season", "show"}
        if is_episode:
            return t in {"episode", "show"}
        return False

    rk = ids.get("plex")
    allow = plex_feature_library_ids(adapter, "ratings")
    if rk:
        try:
            obj0 = srv.fetchItem(int(rk))
            if obj0 and section_allowed(obj0, allow) and native_item_matches(obj0, {**it, "type": kind}):
                return str(rk)
        except Exception:
            pass

    title = (it.get("title") or "").strip()
    series_title = (it.get("series_title") or "").strip()
    query_title = series_title if (is_episode or is_season) and series_title else title
    strict = bool(plex_cfg_get(adapter, "strict_id_matching", False))
    if not query_title and not ids and not show_ids:
        return None

    year = it.get("year")
    season = it.get("season") if it.get("season") is not None else it.get("season_number")
    episode = it.get("episode") if it.get("episode") is not None else it.get("episode_number")

    allow = plex_feature_library_ids(adapter, "ratings")
    sec_types = ("show",) if (is_episode or is_season or is_show) else ("movie",)

    hits: list[Any] = []

    if ids or (show_ids and (is_episode or is_season)):
        guids: list[str] = []
        try:
            guids = item_guid_candidates(ids, show_ids if (is_episode or is_season) else {}, it)
            rk_any = server_find_rating_key_by_guid(srv, guids)
        except Exception:
            rk_any = None
        if not rk_any and guids:
            try:
                _hist_build_guid_index(adapter, allow, feature="ratings")
                rk_any = _hist_find_in_guid_index("movie" if is_movie else "show", guids)
            except Exception:
                pass
        if rk_any:
            try:
                obj = srv.fetchItem(int(rk_any))
                if obj and _accept_obj(obj):
                    identity_ok = (_otype(obj) not in {"episode", "season"}
                                   or native_item_matches(obj, {**it, "type": kind}))
                    if section_allowed(obj, allow) and identity_ok:
                        hits.append(obj)
            except Exception:
                pass

    if not strict and query_title:
        for sec in adapter.libraries(types=sec_types) or []:
            sid = str(getattr(sec, "key", "")).strip()
            if allow and sid not in allow:
                continue
            try:
                found = sec.search(title=query_title) or []
                for o in found:
                    if _accept_obj(o):
                        hits.append(o)
            except Exception:
                continue

        if not hits:
            try:
                med = "episode" if is_episode else ("season" if is_season else ("show" if is_show else "movie"))
                hs = srv.search(query_title, mediatype=med) or []
                for o in hs:
                    if not _accept_obj(o):
                        continue
                    if not section_allowed(o, allow):
                        continue
                    hits.append(o)
            except Exception:
                pass

    if not hits:
        return None

    def _score(obj: Any) -> int:
        sc = 0
        try:
            if is_episode:
                ot = getattr(obj, "grandparentTitle", None) or ""
            elif is_season:
                ot = getattr(obj, "parentTitle", None) or getattr(obj, "grandparentTitle", None) or ""
            else:
                ot = getattr(obj, "title", None) or ""
            if ot.strip().lower() == query_title.lower():
                sc += 3
            if year is not None and getattr(obj, "year", None) == year:
                sc += 2
            if is_episode:
                s_ok = (season is None) or (
                    getattr(obj, "seasonNumber", None) == season or getattr(obj, "parentIndex", None) == season
                )
                e_ok = (episode is None) or (getattr(obj, "index", None) == episode)
                if s_ok and e_ok:
                    sc += 2
            if is_season:
                s_ok = (season is None) or (
                    getattr(obj, "index", None) == season or getattr(obj, "seasonNumber", None) == season
                )
                if s_ok:
                    sc += 2
            norm = plex_normalize(obj) or {}
            mids = norm.get("ids") or {}
            for k in ("tmdb", "imdb", "tvdb"):
                if k in mids and k in ids and mids[k] == ids[k]:
                    sc += 4
        except Exception:
            pass
        return sc

    if is_episode:
        ep_hits = [o for o in hits if _otype(o) == "episode"]
        if ep_hits:
            best_ep = max(ep_hits, key=_score)
            rk2 = getattr(best_ep, "ratingKey", None)
            return str(rk2) if rk2 else None
        show_hits = [o for o in hits if _otype(o) == "show"]
        for show in sorted(show_hits, key=_score, reverse=True):
            rk2 = episode_rating_key_from_show(show, season, episode)
            if rk2:
                return rk2
        return None

    if is_season:
        sn_hits = [o for o in hits if _otype(o) == "season"]
        if sn_hits:
            best_sn = max(sn_hits, key=_score)
            rk2 = getattr(best_sn, "ratingKey", None)
            return str(rk2) if rk2 else None
        show_hits = [o for o in hits if _otype(o) == "show"]
        for show in sorted(show_hits, key=_score, reverse=True):
            rk2 = season_rating_key_from_show(show, season)
            if rk2:
                return rk2
        return None

    if is_show:
        show_hits = [o for o in hits if _otype(o) == "show"]
        if not show_hits:
            return None
        best = max(show_hits, key=_score)
        rk2 = getattr(best, "ratingKey", None)
        return str(rk2) if rk2 else None

    mv_hits = [o for o in hits if _otype(o) == "movie"]
    if not mv_hits:
        return None
    best = max(mv_hits, key=_score)
    rk2 = getattr(best, "ratingKey", None)
    return str(rk2) if rk2 else None

def _rate(srv: Any, rating_key: Any, rating_1to10: int) -> bool:
    try:
        url = srv.url("/:/rate")
        params = {"key": int(rating_key), "identifier": "com.plexapp.plugins.library", "rating": int(rating_1to10)}
        r = srv._session.get(url, params=params, timeout=10)
        return r.ok
    except Exception:
        return False

def build_index(adapter: Any, limit: int | None = None) -> dict[str, dict[str, Any]]:
    need_scope, did_switch, sel_aid, sel_uname = home_scope_enter(adapter)
    try:
        if need_scope and not did_switch:
            raise_home_scope_not_applied("ratings", sel_aid, sel_uname)
        if _shared_user_scope_active(adapter):
            _warn(
                "index_skipped",
                reason="shared_user_ratings_unsupported",
                selected=(sel_aid or sel_uname),
            )
            raise RuntimeError("shared_user_ratings_unsupported")

        srv = getattr(getattr(adapter, "client", None), "server", None)
        if not srv:
            raise RuntimeError("PLEX server not bound")
    
        prog_mk = getattr(adapter, "progress_factory", None)
        prog: Any = prog_mk("ratings") if callable(prog_mk) else None
    
    
        base = _as_base_url(srv)
        if not base:
            base = str(getattr(srv, "baseurl", None) or getattr(srv, "_baseurl", None) or "").strip().rstrip("/")
    
        client = getattr(adapter, "client", None)
        ses = getattr(srv, "_session", None) or getattr(client, "session", None)

        tok = str(getattr(srv, "token", None) or getattr(srv, "_token", None) or "").strip()
        tok_source = "server.token"
        if not tok:
            tok = str(active_pms_token(srv) or "").strip()
            tok_source = "active_pms_token(srv)"
        if not tok:
            tok, tok_source = _preferred_pms_token(adapter)
        configure_plex_context(baseurl=base, token=tok, session=ses)

        if not (base and tok and ses):
            raise RuntimeError(f"PLEX ratings fast query unavailable (base={bool(base)} tok={bool(tok)} ses={bool(ses)})")
    
        hdrs = plex_headers(tok)
        tmo = float(plex_cfg_get(adapter, "timeout", 10) or 10)
        page_size = int(plex_cfg_get(adapter, "ratings_page_size", 120) or 120)
        page_size = max(10, min(page_size, 200))
        workers = plex_worker_count(adapter, "rating_workers", "CW_PLEX_RATING_WORKERS", 12)
        account_id = _selected_account_id_for_query(adapter)

        allow = plex_feature_library_ids(adapter, "ratings")
    
        out: dict[str, dict[str, Any]] = {}
        added = 0
        scanned = 0
        total = 0
        fb_try = 0
        fb_ok = 0
    
        if prog is not None:
            try:
                prog.tick(0, total=0, force=True)
            except Exception:
                pass
    
        # Plex library types: 1=movie, 2=show, 3=season, 4=episode
        type_hint = {1: "movie", 2: "show", 3: "season", 4: "episode"}

        show_ids_cache: dict[str, dict[str, Any]] = {}
        show_ids_lock = Lock()

        def _show_ids_for_rating_key(rk: Any) -> dict[str, Any]:
            rk_s = str(rk or "").strip()
            if not rk_s:
                return {}
            with show_ids_lock:
                if rk_s in show_ids_cache:
                    return dict(show_ids_cache[rk_s])
            try:
                obj = srv.fetchItem(int(rk_s))
            except Exception:
                with show_ids_lock:
                    show_ids_cache[rk_s] = {}
                return {}
    
            norm = plex_normalize(obj) or {}
            ids0 = dict((norm.get("ids") or {}) if isinstance(norm, Mapping) else {})
            guid = getattr(obj, "guid", None)
            try:
                if isinstance(guid, Mapping):
                    ids0.update(ids_from(cast(Mapping[str, Any], guid)) or {})
                elif isinstance(guid, str) and guid.strip():
                    ids0.update(ids_from({"guid": guid.strip()}) or {})
            except Exception:
                pass
    
            out_ids: dict[str, Any] = {}
            for k in ("tmdb", "imdb", "tvdb"):
                v = ids0.get(k)
                if v:
                    out_ids[k] = str(v)
            with show_ids_lock:
                show_ids_cache[rk_s] = dict(out_ids)
            return out_ids
    
        def _tick(force: bool = False) -> None:
            if prog is None:
                return
            try:
                prog.tick(scanned, total=max(total, scanned) if total else None, force=force)
            except Exception:
                pass
    
        section_specs: list[tuple[str, tuple[int, ...]]] = []
        try:
            for sec in adapter.libraries(types=("movie", "show")) or []:
                sid = str(getattr(sec, "key", "") or "").strip()
                if not sid:
                    continue
                if allow and sid not in allow:
                    continue
                stype = str(getattr(sec, "type", "") or "").strip().lower()
                if stype == "movie":
                    section_specs.append((sid, (1,)))
                elif stype == "show":
                    section_specs.append((sid, (2, 3, 4)))
        except Exception:
            section_specs = []

        forget_changed_ids(base, tok, ses, [(sid, (1,) if tnums == (1,) else (2, 4)) for sid, tnums in section_specs])

        def _iter_rating_rows(path: str, tnum: int, library_id: str | None = None) -> Iterable[Mapping[str, Any]]:
            nonlocal total
            start = 0
            expected_total: int | None = None
            seen_pages: set[tuple[str, ...]] = set()
            while True:
                params = {
                    "type": int(tnum),
                    "includeGuids": 1,
                    "includeUserState": 1,
                    "sort": "lastRatedAt:desc",
                    "X-Plex-Container-Start": start,
                    "X-Plex-Container-Size": page_size,
                    "userRating>>": 0,
                }
                if account_id:
                    params["accountID"] = int(account_id)
                r = ses.get(path, params=params, headers=hdrs, timeout=tmo)
                if not r.ok:
                    raise RuntimeError(f"PLEX ratings fast query failed (status={r.status_code})")

                cont = _container_from_plex_response(r)
                if not cont:
                    head = (r.text or "")[:140].replace("\n", " ")
                    raise RuntimeError(f"PLEX ratings fast query parse failed (ct={(r.headers or {}).get('Content-Type')}; head={head!r})")

                mc = cont.get("MediaContainer")
                if not isinstance(mc, Mapping):
                    raise RuntimeError("plex_ratings_invalid_response")
                try:
                    raw_total = mc.get("totalSize")
                    if raw_total is not None:
                        expected_total = int(str(raw_total))
                except Exception:
                    pass
                if start == 0:
                    try:
                        total += int(mc.get("totalSize") or 0)
                    except Exception:
                        pass
                    _tick(force=True)

                rows = mc.get("Metadata")
                if rows is None and (mc.get("size") == 0 or mc.get("totalSize") == 0):
                    rows = []
                if not isinstance(rows, list) or any(not isinstance(row, Mapping) or not row.get("ratingKey") for row in rows):
                    raise RuntimeError("plex_ratings_invalid_metadata")
                if not rows:
                    if expected_total is not None and start < expected_total:
                        raise RuntimeError("plex_ratings_incomplete_page")
                    break
                signature = tuple(str(row.get("ratingKey") or row.get("key") or "") for row in rows if isinstance(row, Mapping))
                if signature in seen_pages:
                    raise RuntimeError("plex_ratings_repeated_page")
                seen_pages.add(signature)
                for row in rows:
                    if isinstance(row, Mapping):
                        if library_id:
                            row = {**row, "librarySectionID": library_id}
                        yield cast(Mapping[str, Any], row)
                start += len(rows)
                if (len(rows) < page_size and expected_total is None) or (expected_total is not None and start >= expected_total):
                    break

        def _consume_rows(rows: list[Mapping[str, Any]], tnum: int) -> bool:
            nonlocal scanned, added, fb_try, fb_ok
            def _process_rating_row(row: Mapping[str, Any]) -> tuple[str, dict[str, Any], int, int] | None:
                # /library/all is global; enforce library allow-list here.
                sid = row.get("librarySectionID") or row.get("sectionID") or row.get("librarySectionId") or row.get("sectionId")
                sid_s = str(sid).strip() if sid is not None else ""
                if allow and sid_s and sid_s not in allow:
                    return None

                rating = _norm_rating(row.get("userRating"))
                if not rating or rating <= 0:
                    return None

                m = normalize_discover_row(row, token=tok) or {}
                if not m:
                    return None

                m = dict(m)
                m["rating"] = rating
                ts = _as_epoch(row.get("lastRatedAt"))
                if ts:
                    m["rated_at"] = _iso(ts)
                m["type"] = str(m.get("type") or type_hint.get(tnum) or "movie").lower()

                if m["type"] in ("season", "episode") and not m.get("show_ids"):
                    show_rk = row.get("parentRatingKey") if m["type"] == "season" else row.get("grandparentRatingKey")
                    if show_rk is None:
                        show_rk = row.get("grandparentRatingKey") or row.get("parentRatingKey")
                    show_ids = _show_ids_for_rating_key(show_rk)
                    if show_ids:
                        m["show_ids"] = show_ids
                        if show_ids.get("imdb"):
                            ids0 = dict(m.get("ids") or {})
                            ids0.setdefault("imdb", show_ids["imdb"])
                            m["ids"] = ids0

                fb_try_local = 0
                fb_ok_local = 0
                if not has_external_ids(m.get("ids") or {}):
                    fb_try_local += 1
                    try:
                        fb = minimal_from_history_row(row, token=tok, allow_discover=False)
                    except Exception:
                        fb = None
                    if isinstance(fb, Mapping):
                        ids_fb = dict(fb.get("ids") or {})
                        show_ids_fb = dict(fb.get("show_ids") or {})
                    else:
                        ids_fb = {}
                        show_ids_fb = {}
                    if ids_fb or show_ids_fb:
                        fb_ok_local += 1
                        ids0 = dict(m.get("ids") or {})
                        ids0.update({k: v for k, v in ids_fb.items() if v})
                        m["ids"] = ids0
                        if show_ids_fb:
                            si0 = dict(m.get("show_ids") or {})
                            si0.update({k: v for k, v in show_ids_fb.items() if v})
                            m["show_ids"] = si0
                _force_episode_title(m)

                k = canonical_key(m)
                if not k:
                    return None
                return k, m, fb_try_local, fb_ok_local

            prime_external_ids(tok, rows)
            if workers > 1 and len(rows) > 1:
                executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="plex-ratings")
                try:
                    result_iter = capture_mode.scoped_map(executor, _process_rating_row, rows)
                    for result in result_iter:
                        scanned += 1
                        if result:
                            k, m, fb_try_local, fb_ok_local = result
                            out[k] = m
                            added += 1
                            fb_try += fb_try_local
                            fb_ok += fb_ok_local
                            if limit is not None and added >= limit:
                                if prog is not None:
                                    try:
                                        prog.done(ok=True, total=max(total, scanned) if total else None)
                                    except Exception:
                                        pass
                                _info("index_done", count=len(out), added=added, scanned=scanned, fb_try=fb_try, fb_ok=fb_ok, workers=workers, truncated=True, limit=limit, account_id=account_id, token_source=tok_source)
                                return True
                        _tick()
                finally:
                    executor.shutdown(wait=True, cancel_futures=False)
            else:
                for row in rows:
                    scanned += 1
                    result = _process_rating_row(row)
                    if result:
                        k, m, fb_try_local, fb_ok_local = result
                        out[k] = m
                        added += 1
                        fb_try += fb_try_local
                        fb_ok += fb_ok_local
                        if limit is not None and added >= limit:
                            if prog is not None:
                                try:
                                    prog.done(ok=True, total=max(total, scanned) if total else None)
                                except Exception:
                                    pass
                            _info("index_done", count=len(out), added=added, scanned=scanned, fb_try=fb_try, fb_ok=fb_ok, workers=workers, truncated=True, limit=limit, account_id=account_id, token_source=tok_source)
                            return True
                    _tick()
            return False

        try:
            if allow:
                if not section_specs:
                    raise RuntimeError("plex_ratings_no_accessible_selected_libraries")
                for sid, tnums in section_specs:
                    for tnum in tnums:
                        rows = list(_iter_rating_rows(f"{base}/library/sections/{sid}/all", tnum, sid))
                        if _consume_rows(rows, tnum):
                            return out
            else:
                for tnum in (1, 2, 3, 4):
                    rows = list(_iter_rating_rows(f"{base}/library/all", tnum))
                    if _consume_rows(rows, tnum):
                        return out
        except RuntimeError as e:
            if allow:
                raise
            if "status=401" not in str(e) and "status=403" not in str(e):
                raise
            _warn("fast_query_fallback", mode="section_scan", reason=str(e))
            if not section_specs:
                raise

            total = 0
            if prog is not None:
                try:
                    prog.tick(0, total=0, force=True)
                except Exception:
                    pass
            for sid, tnums in section_specs:
                for tnum in tnums:
                    rows = list(_iter_rating_rows(f"{base}/library/sections/{sid}/all", tnum, sid))
                    if _consume_rows(rows, tnum):
                        return out
    
        if prog is not None:
            try:
                prog.done(ok=True, total=max(total, scanned) if total else None)
            except Exception:
                pass
    
        _info("index_done", count=len(out), added=added, scanned=scanned, fb_try=fb_try, fb_ok=fb_ok, workers=workers, account_id=account_id, token_source=tok_source)
        return out
    finally:
        _fb_cache_flush()
        home_scope_exit(adapter, did_switch)

def _get_existing_rating(srv: Any, rating_key: Any) -> int | None:
    try:
        it = srv.fetchItem(int(rating_key))
    except Exception:
        return None
    return _norm_rating(getattr(it, "userRating", None))

def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    need_scope, did_switch, sel_aid, sel_uname = home_scope_enter(adapter)
    try:
        srv = getattr(getattr(adapter, "client", None), "server", None)
        if not srv:
            unresolved: list[dict[str, Any]] = []
            for it in items or []:
                unresolved.append({"item": id_minimal(it), "hint": "no_plex_server"})
            _info("write_skipped", op="add", reason="no_server")
            return 0, unresolved

        if need_scope and not did_switch:
            unresolved = unresolved_home_scope_not_applied(items, sel_aid, sel_uname)
            _info("write_skipped", op="add", reason="home_scope_not_applied", selected=(sel_aid or sel_uname), unresolved=len(unresolved))
            return 0, unresolved
        if _shared_user_scope_active(adapter):
            unresolved: list[dict[str, Any]] = []
            for it in items or []:
                unresolved.append({"item": id_minimal(it), "hint": "shared_user_ratings_unsupported"})
            _warn("write_skipped", op="add", reason="shared_user_ratings_unsupported", selected=(sel_aid or sel_uname), unresolved=len(unresolved))
            return 0, unresolved

        ok = 0
        unresolved: list[dict[str, Any]] = []

        for it in items or []:
            rating = _norm_rating(it.get("rating"))
            if rating is None or rating <= 0:
                unresolved.append({"item": id_minimal(it), "hint": "missing_or_invalid_rating"})
                continue

            rk = _resolve_rating_key(adapter, it)
            if not rk:
                unresolved.append({"item": id_minimal(it), "hint": "not_in_library"})
                continue

            existing = _get_existing_rating(srv, rk)
            if existing is not None and existing == rating:
                _dbg("skip_same_rating", title=id_minimal(it).get("title"))
                continue

            if _rate(srv, rk, rating):
                ok += 1
            else:
                unresolved.append({"item": id_minimal(it), "hint": "rate_failed"})

        _info("write_done", op="add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
        return ok, unresolved


    finally:
        home_scope_exit(adapter, did_switch)
def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    need_scope, did_switch, sel_aid, sel_uname = home_scope_enter(adapter)
    try:
        srv = getattr(getattr(adapter, "client", None), "server", None)
        if not srv:
            unresolved: list[dict[str, Any]] = []
            for it in items or []:
                unresolved.append({"item": id_minimal(it), "hint": "no_plex_server"})
            _info("write_skipped", op="remove", reason="no_server")
            return 0, unresolved

        if need_scope and not did_switch:
            unresolved = unresolved_home_scope_not_applied(items, sel_aid, sel_uname)
            _info("write_skipped", op="remove", reason="home_scope_not_applied", selected=(sel_aid or sel_uname), unresolved=len(unresolved))
            return 0, unresolved
        if _shared_user_scope_active(adapter):
            unresolved: list[dict[str, Any]] = []
            for it in items or []:
                unresolved.append({"item": id_minimal(it), "hint": "shared_user_ratings_unsupported"})
            _warn("write_skipped", op="remove", reason="shared_user_ratings_unsupported", selected=(sel_aid or sel_uname), unresolved=len(unresolved))
            return 0, unresolved

        ok = 0
        unresolved: list[dict[str, Any]] = []

        for it in items or []:
            rk = _resolve_rating_key(adapter, it)
            if not rk:
                unresolved.append({"item": id_minimal(it), "hint": "not_in_library"})
                continue

            if _rate(srv, rk, 0):
                ok += 1
            else:
                unresolved.append({"item": id_minimal(it), "hint": "clear_failed"})

        _info("write_done", op="remove", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
        return ok, unresolved
    finally:
        home_scope_exit(adapter, did_switch)
