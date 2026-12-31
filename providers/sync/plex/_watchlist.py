# /providers/sync/plex/_watchlist.py
# Plex Module for watchlist synchronization
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import random
import time
from hashlib import sha256
from typing import Any, Iterable, Mapping

from ._common import (
    DISCOVER,
    METADATA,
    _is_capture_mode,
    _pair_scope,
    _plex_cfg,
    _xml_to_container,
    active_cloud_token,
    candidate_guids_from_ids,
    global_state_write,
    hydrate_external_ids,
    home_scope_enter,
    home_scope_exit,
    raise_home_scope_not_applied,
    ids_from_discover_row,
    iso_from_epoch,
    normalize_discover_row,
    plex_headers,
    read_json,
    sort_guid_candidates,
    state_file,
    unresolved_home_scope_not_applied,
    make_logger,
)


from cw_platform.id_map import canonical_key, minimal as id_minimal, ids_from_guid
from cw_platform.anime_mapping.service import mapped_or_default_media_type
from .. import _mod_common as mod_common
from ._history import _build_guid_index as _hist_build_guid_index, _pms_find_in_guid_index

_dbg, _info, _warn, _error, _log = make_logger("watchlist")

DATE_BATCH = 100
DATE_LIMIT = 32503680000

def _sleep_ms(ms: int) -> None:
    try:
        if ms and ms > 0:
            time.sleep(ms / 1000.0)
    except Exception:
        pass

def _cfg_int(d: Mapping[str, Any], key: str, default: int) -> int:
    try:
        return int(d.get(key, default))
    except Exception:
        return default

def _cfg_bool(d: Mapping[str, Any], key: str, default: bool) -> bool:
    v = d.get(key, default)
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "on"):
        return True
    if s in ("0", "false", "no", "off"):
        return False
    return default

def _cfg_list(d: Mapping[str, Any], key: str, default: list[str]) -> list[str]:
    v = d.get(key, default)
    if isinstance(v, list):
        return [str(x) for x in v]
    return list(default)

def _get_container(
    session: Any,
    url: str,
    token: str,
    *,
    timeout: float,
    retries: int,
    params: Mapping[str, Any] | None = None,
    accept_json: bool = False,
) -> Mapping[str, Any] | None:
    try:
        headers = plex_headers(token)
        if accept_json:
            headers = dict(headers)
            headers["Accept"] = "application/json"

        r = mod_common.request_with_retries(
            session,
            "GET",
            url,
            headers=headers,
            params=(params or {}),
            timeout=timeout,
            max_retries=int(retries),
        )

        ctype = (r.headers.get("content-type") or "").lower()
        body = r.text or ""

        if r.status_code == 401:
            raise RuntimeError("Unauthorized (bad Plex token)")

        if not r.ok:
            try:
                req_url = getattr(r.request, "url", url)
                raw_headers = dict(getattr(r.request, "headers", {}) or {})
                safe_headers: dict[str, str] = {}
                for k, v in raw_headers.items():
                    kl = k.lower()
                    if kl == "x-plex-token":
                        safe_headers[k] = f"<redacted:{str(v)[:5]}...>"
                    else:
                        safe_headers[k] = str(v)
                snippet = body.replace("\n", " ")[:300]
                _warn("http_failed", method="GET", url=req_url, status=r.status_code, ctype=(ctype or "n/a"), headers=safe_headers, body_snippet=snippet)
            except Exception:
                _warn("http_failed", method="GET", url=url, status=r.status_code)
            return None

        if "application/json" in ctype:
            try:
                return r.json()
            except Exception:
                _dbg("parse_failed", format="json", fallback="xml")

        if "xml" in ctype or body.lstrip().startswith("<"):
            try:
                return _xml_to_container(body)
            except Exception as e:
                _warn("parse_failed", format="xml", error=str(e))

        _warn("parse_failed", format="unknown", ctype=(ctype or "n/a"))
        return None
    except Exception as e:
        _warn("http_failed", method="GET", url=url, error=str(e))
        return None

def _iter_meta_rows(container: Mapping[str, Any] | None):
    if not container:
        return
    mc = container.get("MediaContainer") or container
    meta = mc.get("Metadata") if isinstance(mc, Mapping) else None
    if isinstance(meta, list):
        for row in meta:
            if isinstance(row, Mapping):
                yield row

def _iter_search_rows(container: Mapping[str, Any] | None):
    if not container:
        return
    mc = container.get("MediaContainer") or {}
    for sr in (mc.get("SearchResults") or []):
        for it in (sr.get("SearchResult") or []):
            md = it.get("Metadata")
            if isinstance(md, Mapping):
                yield md
            elif isinstance(md, list):
                for m in md:
                    if isinstance(m, Mapping):
                        yield m

# GUID proiority and sorting
def _guid_priority(cfg: Mapping[str, Any]) -> list[str]:
    return _cfg_list(
        cfg,
        "watchlist_guid_priority",
        ["tmdb", "imdb", "tvdb", "agent:themoviedb:en", "agent:themoviedb", "agent:imdb"],
    )

def _clean_query_tokens(*, title: str | None, year: int | None, slug: str | None) -> list[str]:
    out: list[str] = []

    def add(v: str | None) -> None:
        if not v:
            return
        q = str(v).strip()
        if q and q not in out:
            out.append(q)

    if title:
        add(title)
        if year:
            add(f"{title} {year}")
    if slug:
        add(slug.replace("-", " "))
    return out[:8]

def _has_anime_mapping(item: Mapping[str, Any]) -> bool:
    detail = item.get("detail") if isinstance(item.get("detail"), Mapping) else {}
    amap = detail.get("anime_mapping") if isinstance(detail, Mapping) else {}
    if not isinstance(amap, Mapping):
        return False
    return any(bool(v) for v in amap.values())

def _uses_anime_mapping_resolver(item: Mapping[str, Any]) -> bool:
    kind = str(item.get("type") or item.get("entity") or "").strip().lower()
    return kind == "anime" or _has_anime_mapping(item)

def _libtype_for_item(item: Mapping[str, Any]) -> str:
    kind = mapped_or_default_media_type(item)
    if kind == "show":
        return "show"
    if kind == "movie":
        return "movie"
    return "movie"

def _id_pairs_from_guid(g: str) -> set[tuple[str, str]]:
    s: set[tuple[str, str]] = set()
    try:
        for k, v in (ids_from_guid(g) or {}).items():
            if k in ("tmdb", "imdb", "tvdb") and v:
                s.add((k, str(v)))
    except Exception:
        pass
    return s

def _id_pairs_from_ids(ids: Mapping[str, Any] | None) -> set[tuple[str, str]]:
    if not isinstance(ids, Mapping):
        return set()
    return {(k, str(v)) for k, v in ids.items() if k in ("tmdb", "imdb", "tvdb") and v}

def _fmt_id_pairs(pairs: set[tuple[str, str]]) -> str:
    return ",".join(f"{k}:{v}" for k, v in sorted(pairs))

# ID resolver via METADATA.matches
def _metadata_match_by_ids(
    session: Any,
    token: str,
    ids: Mapping[str, Any],
    libtype: str,
    *,
    timeout: float,
    retries: int,
) -> str | None:
    order = [("tmdb", ids.get("tmdb")), ("imdb", ids.get("imdb")), ("tvdb", ids.get("tvdb"))]
    for key, val in order:
        v = str(val).strip() if val else ""
        if not v:
            continue
        cont = _get_container(
            session,
            f"{METADATA}/library/metadata/matches",
            token,
            timeout=timeout,
            retries=retries,
            params={"type": 1 if libtype == "movie" else 2, "guid": f"{key}://{v}", "includeGuids": 1},
            accept_json=True,
        )
        rows = list(_iter_meta_rows(cont))
        if not rows:
            _dbg("metadata_match_empty", key=key, id=v, libtype=libtype)
            continue
        found: set[str] = set()
        for row in rows:
            rk = str(row.get("ratingKey") or "")
            if rk and str(ids_from_discover_row(row).get(key) or "") == v:
                found.add(rk)
        if len(found) == 1:
            rk = found.pop()
            _dbg("resolve_rating_key", rating_key=rk, source="metadata_matches", key=key, matched_id=f"{key}:{v}")
            return rk
        _dbg("metadata_match_miss", key=key, id=v, libtype=libtype, rows=len(rows), matched=len(found))
    return None

# Fallback resolver via Discover search
def _discover_resolve_rating_key(
    session: Any,
    token: str,
    guid_candidates: list[str],
    *,
    libtype: str,
    item_ids: Mapping[str, Any] | None = None,
    title: str | None,
    year: int | None,
    slug: str | None,
    timeout: float,
    retries: int,
    query_limit: int,
    allow_title: bool,
    cfg: Mapping[str, Any],
    skip_metadata_match: bool = False,
) -> str | None:
    ids: dict[str, Any] = {}
    if isinstance(item_ids, Mapping):
        for k in ("tmdb", "imdb", "tvdb"):
            if item_ids.get(k):
                ids[k] = str(item_ids.get(k))
    for g in guid_candidates or []:
        try:
            for k, v in (ids_from_guid(g) or {}).items():
                if k in ("tmdb", "imdb", "tvdb") and v and k not in ids:
                    ids[k] = str(v)
        except Exception:
            pass

    use_match = _cfg_bool(cfg, "watchlist_use_metadata_match", True) and not skip_metadata_match
    if use_match and any(ids.get(k) for k in ("tmdb", "imdb", "tvdb")):
        rk0 = _metadata_match_by_ids(session, token, ids, libtype, timeout=timeout, retries=retries)
        if rk0:
            return rk0
    elif skip_metadata_match and any(ids.get(k) for k in ("tmdb", "imdb", "tvdb")):
        _dbg("metadata_match_skip", reason="anime_mapping", libtype=libtype, ids=_fmt_id_pairs(_id_pairs_from_ids(ids)))

    queries = _clean_query_tokens(
        title=(title if allow_title else None),
        year=(year if allow_title else None),
        slug=(slug if allow_title else None),
    )
    if not queries:
        return None

    pri = _guid_priority(cfg)
    targets = [(_g, _id_pairs_from_guid(_g)) for _g in sort_guid_candidates(guid_candidates or [], priority=pri)]
    target_pairs = _id_pairs_from_ids(ids)
    for _, pairs in targets:
        target_pairs |= pairs

    def matched_ids(rk: str, row: Mapping[str, Any]) -> set[tuple[str, str]]:
        row_ids = ids_from_discover_row(row) if isinstance(row, Mapping) else {}
        row_pairs = {(k, str(v)) for k, v in row_ids.items() if k in ("tmdb", "imdb", "tvdb")}
        g = row.get("guid")
        if g:
            row_pairs |= _id_pairs_from_guid(str(g))
        if row_pairs:
            return target_pairs & row_pairs
        ext = hydrate_external_ids(token, rk) or {}
        hyd_pairs = {(k, str(v)) for k, v in ext.items() if k in ("tmdb", "imdb", "tvdb")}
        return target_pairs & hyd_pairs

    params_common: dict[str, Any] = {
        "limit": 25,
        "searchTypes": "movies,tv",
        "searchProviders": "discover",
        "includeMetadata": 1,
    }

    consecutive_empty = 0
    for q in queries[: max(1, min(query_limit, 50))]:
        cont = _get_container(
            session,
            f"{DISCOVER}/library/search",
            token,
            timeout=timeout,
            retries=retries,
            params={**params_common, "query": q},
            accept_json=True,
        )
        if not cont:
            consecutive_empty += 1
            if consecutive_empty >= 3:
                break
            continue
        any_row = False
        for row in _iter_search_rows(cont):
            any_row = True
            rk = str(row.get("ratingKey") or "") if isinstance(row, Mapping) else ""
            if not rk:
                continue
            hit = matched_ids(rk, row)
            if hit:
                _dbg("resolve_rating_key", rating_key=rk, source="discover_search", query=q, matched_ids=_fmt_id_pairs(hit))
                return rk
        if not any_row:
            _dbg("discover_search_empty", query=q)
        _sleep_ms(random.randint(5, 40))
    return None

# Write
def _discover_write_by_rk(
    session: Any,
    token: str,
    rating_key: str,
    action: str,
    *,
    timeout: float,
    retries: int,
    delay_ms: int,
) -> tuple[bool, int, str, bool]:
    if not rating_key:
        return False, 0, "no-ratingKey", False
    path = "addToWatchlist" if action == "add" else "removeFromWatchlist"
    url = f"{DISCOVER}/actions/{path}"
    try:
        _sleep_ms(delay_ms)
        r = mod_common.request_with_retries(
            session,
            "PUT",
            url,
            headers=plex_headers(token),
            params={"ratingKey": rating_key},
            timeout=timeout,
            max_retries=int(retries),
        )
        status = r.status_code
        body = (r.text or "")[:240]
        already_ok = False
        if not (200 <= status < 300):
            lb = (body or "").lower()
            if action == "add" and (
                "already on the watchlist" in lb
                or "already added" in lb
                or status == 409
            ):
                already_ok = True
            if action == "remove" and (
                "not on the watchlist" in lb
                or "is not on the watchlist" in lb
                or status == 404
            ):
                already_ok = True
        ok = (200 <= status < 300) or already_ok
        transient = status in (408, 429, 500, 502, 503, 504)
        if status == 429:
            ra = r.headers.get("Retry-After")
            if ra:
                try:
                    wait = max(0.0, float(ra))
                    _warn("rate_limit", retry_after_s=wait)
                    time.sleep(min(wait, 5.0))
                except Exception:
                    pass
        _dbg("write_prepare", op=action, rating_key=rating_key, status=status, ok=ok, already_ok=already_ok, transient=transient, body_snippet=body)
        return ok, status, body, transient
    except Exception as e:
        return False, 0, str(e), True

def _pms_find_in_index(adapter: Any, libtype: str, guid_candidates: list[str], state: dict[str, bool]) -> Any | None:
    if state.get("failed"):
        return None
    try:
        _hist_build_guid_index(adapter, set(), feature="watchlist")
    except Exception as e:
        state["failed"] = True
        _warn("guid_index_build_failed", error=str(e))
        return None
    rk = _pms_find_in_guid_index(libtype, guid_candidates)
    server = getattr(getattr(adapter, "client", None), "server", None)
    if not rk or server is None:
        return None
    try:
        return server.fetchItem(int(rk))
    except Exception as e:
        _warn("pms_item_fetch_failed", rating_key=rk, error=str(e))
        return None

def _epoch(value: Any) -> int:
    try:
        stamp = int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0
    return stamp if 0 < stamp < DATE_LIMIT else 0

def _dates_owner(adapter: Any, token: str, switched: bool) -> str:
    client = getattr(adapter, "client", None)
    who = [getattr(client, "user_account_id", None), getattr(client, "user_username", None), None if switched else token]
    return sha256(json.dumps(who, default=str).encode()).hexdigest()

def _saved_dates(owner: str) -> tuple[dict[str, int], str]:
    data = read_json(state_file("plex_watchlist_dates.json"))
    dates = data.get("dates") if isinstance(data, Mapping) and data.get("owner") == owner else None
    if not isinstance(dates, Mapping):
        return {}, ""
    return {key: _epoch(value) for key, value in dates.items() if value == 0 or _epoch(value)}, str(data.get("order") or "")

def _save_dates(owner: str, dates: Mapping[str, int], order: str) -> None:
    if _pair_scope() is None or _is_capture_mode():
        return
    if not global_state_write(state_file("plex_watchlist_dates.json").name, {"owner": owner, "order": order, "dates": dates}):
        _warn("dates_save_failed")

def _dates_to_check(keys: list[str], dates: Mapping[str, int]) -> set[str]:
    newest = 0
    out: set[str] = set()
    for key in reversed(keys):
        stamp = dates.get(key, 0)
        if not stamp or stamp < newest:
            out.add(key)
        newest = max(newest, stamp)
    return out

def _read_dates(session: Any, token: str, keys: list[str], *, timeout: float) -> dict[str, int] | None:
    cont = _get_container(
        session,
        f"{DISCOVER}/library/metadata/{','.join(keys)}/userState",
        token,
        timeout=timeout,
        retries=1,
        accept_json=True,
    )
    mc = cont.get("MediaContainer") if isinstance(cont, Mapping) else None
    states = mc.get("UserState") if isinstance(mc, Mapping) else None
    if not isinstance(states, list):
        return None
    found = {str(row.get("ratingKey")): _epoch(row.get("watchlistedAt")) for row in states if isinstance(row, Mapping)}
    return {key: found.get(key, 0) for key in keys}

def _add_dates(adapter: Any, session: Any, token: str, listed: Mapping[str, dict[str, Any]], *, switched: bool, timeout: float) -> None:
    keys = list(listed)
    owner = _dates_owner(adapter, token, switched)
    order = sha256(",".join(keys).encode()).hexdigest()
    saved, saved_order = _saved_dates(owner)
    dates = {key: saved[key] for key in keys if key in saved}
    check = _dates_to_check(keys, dates) if order != saved_order else set()
    ask = [key for key in keys if key not in dates or key in check]
    complete = True
    for start in range(0, len(ask), DATE_BATCH):
        found = _read_dates(session, token, ask[start:start + DATE_BATCH], timeout=timeout)
        if found is None:
            complete = False
            break
        dates.update(found)
    if not complete:
        order = ""
    if dates != saved or order != saved_order:
        _save_dates(owner, dates, order)
    for key, stamp in dates.items():
        if stamp:
            listed[key]["added_at"] = iso_from_epoch(stamp)
    _dbg("dates_done", asked=len(ask), dated=sum(1 for stamp in dates.values() if stamp), complete=complete)

# Index build
def build_index(adapter: Any, *, dates: bool = True) -> dict[str, dict[str, Any]]:
    need_scope, did_switch, sel_aid, sel_uname = home_scope_enter(adapter)
    try:
        if need_scope and not did_switch:
            raise_home_scope_not_applied("watchlist", sel_aid, sel_uname)

        token = active_cloud_token(adapter)
        if not token:
            raise RuntimeError("Plex token is required for watchlist index")
    
        session = adapter.client.session
        timeout = float(getattr(adapter.cfg, "timeout", 12.0) or 12.0)
        retries = int(getattr(adapter.cfg, "max_retries", 3) or 3)
        cfg = dict(_plex_cfg(adapter))
    
        prog_mk = getattr(adapter, "progress_factory", None)
        prog: Any = prog_mk("watchlist") if callable(prog_mk) else None
    
        page_size = _cfg_int(cfg, "watchlist_page_size", 100)
        base_params: dict[str, Any] = {"includeCollections": 1, "includeExternalMedia": 1, "includeGuids": 1}
    
        out: dict[str, dict[str, Any]] = {}
        listed: dict[str, dict[str, Any]] = {}
        done = 0
        total: int | None = None
        start = 0
        raw = 0
        coll = 0
        typ: dict[str, int] = {}
        seen_pages: set[tuple[str, ...]] = set()
    
        while True:
            params = dict(base_params)
            params["X-Plex-Container-Start"] = start
            params["X-Plex-Container-Size"] = page_size
            cont = _get_container(
                session,
                f"{DISCOVER}/library/sections/watchlist/all",
                token,
                timeout=timeout,
                retries=retries,
                params=params,
                accept_json=True,
            )
    
            mc = (cont or {}).get("MediaContainer") if isinstance(cont, Mapping) else None
            if not isinstance(mc, Mapping):
                raise RuntimeError("plex_watchlist_invalid_response")
            raw_rows = mc.get("Metadata")
            if raw_rows is None and (mc.get("size") == 0 or mc.get("totalSize") == 0):
                raw_rows = []
            if not isinstance(raw_rows, list) or any(not isinstance(row, Mapping) for row in raw_rows):
                raise RuntimeError("plex_watchlist_invalid_metadata")
            if total is None:
                try:
                    t = mc.get("totalSize")
                    total = int(t) if t is not None and str(t).isdigit() else None
                except Exception:
                    total = None
    
            rows = list(_iter_meta_rows(cont))
            raw += len(rows)
    
            if prog is not None and start == 0:
                try:
                    prog.tick(0, total=(total if total is not None else 0), force=True)
                except Exception:
                    pass
    
            if not rows:
                if total is not None and start < total:
                    raise RuntimeError("plex_watchlist_incomplete_page")
                break
            signature = tuple(str(row.get("ratingKey") or row.get("key") or row.get("guid") or "") for row in rows)
            if signature in seen_pages:
                raise RuntimeError("plex_watchlist_repeated_page")
            seen_pages.add(signature)
    
            stop = False
            for row in rows:
                m = normalize_discover_row(row, token=token)
                k = canonical_key(m)
                if k in out:
                    coll += 1
                out[k] = m
                rating_key = str(row.get("ratingKey") or "")
                if rating_key.isalnum():
                    listed[rating_key] = m
                t = (m.get("type") or "movie").lower()
                typ[t] = typ.get(t, 0) + 1
                done += 1
                if prog is not None:
                    try:
                        prog.tick(done, total=(total if total is not None else done))
                    except Exception:
                        pass
                if total is not None and done >= total:
                    stop = True
                    break
    
            if stop:
                break
            start += len(rows)
            if (len(rows) < page_size and total is None) or (total is not None and start >= total):
                break
    
        if dates and listed:
            _add_dates(adapter, session, token, listed, switched=did_switch, timeout=timeout)

        _info("index_done", count=len(out), raw=raw, collections=coll, types=typ)
        return out
    finally:
        home_scope_exit(adapter, did_switch)

# Add
def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    need_scope, did_switch, sel_aid, sel_uname = home_scope_enter(adapter)
    try:
        if need_scope and not did_switch:
            unresolved = unresolved_home_scope_not_applied(items, sel_aid, sel_uname)
            _info("write_skipped", op="add", reason="home_scope_not_applied", selected=(sel_aid or sel_uname), unresolved=len(unresolved))
            return 0, unresolved

        token = active_cloud_token(adapter)
        if not token:
            raise RuntimeError("Plex token is required for watchlist writes")
    
        session = adapter.client.session
        acct = adapter.account()
        cfg = dict(_plex_cfg(adapter))
    
        allow_pms = _cfg_bool(cfg, "watchlist_allow_pms_fallback", False)
        pms_first = _cfg_bool(cfg, "watchlist_pms_first", False)
        pms_enabled = allow_pms or pms_first
        pms_state: dict[str, bool] = {}
    
        timeout = float(getattr(adapter.cfg, "timeout", 12.0) or 12.0)
        retries = int(getattr(adapter.cfg, "max_retries", 3) or 3)
    
        qlimit = _cfg_int(cfg, "watchlist_query_limit", 25)
        delay_ms = _cfg_int(cfg, "watchlist_write_delay_ms", 0)
        allow_title = _cfg_bool(cfg, "watchlist_title_query", True)
    
        ok = 0
        unresolved: list[dict[str, Any]] = []
        seen: set[str] = set()
    
        for it in items:
            ck = canonical_key(it)
            if ck in seen:
                continue
            seen.add(ck)

            guids = sort_guid_candidates(candidate_guids_from_ids(it, include_raw_ids=True), priority=_guid_priority(cfg))
            libtype = _libtype_for_item(it)
            title = it.get("title")
            year = it.get("year")
            slug = (it.get("ids") or {}).get("slug") if isinstance(it.get("ids"), dict) else None

            if not (guids or title or slug):
                unresolved.append({"item": id_minimal(it), "hint": "no_external_ids"})
                continue

            if pms_first and pms_enabled:
                chosen = _pms_find_in_index(adapter, libtype, guids, pms_state)
                if chosen:
                    try:
                        chosen.addToWatchlist(account=acct)
                        ok += 1
                        continue
                    except Exception as e:
                        msg = str(e).lower()
                        if "already on the watchlist" in msg:
                            ok += 1
                            continue
                        _warn("write_failed", op="add", target="pms", error=str(e))

            rk = _discover_resolve_rating_key(
                session,
                token,
                guids,
                libtype=libtype,
                item_ids=(it.get("ids") or {}),
                title=title,
                year=year,
                slug=slug,
                timeout=timeout,
                retries=retries,
                query_limit=qlimit,
                allow_title=allow_title,
                cfg=cfg,
                skip_metadata_match=_uses_anime_mapping_resolver(it),
            )

            if rk:
                ok_flag, status, body, transient = _discover_write_by_rk(
                    session,
                    token,
                    rk,
                    action="add",
                    timeout=timeout,
                    retries=retries,
                    delay_ms=delay_ms,
                )
                if ok_flag:
                    ok += 1
                    continue
                if transient:
                    unresolved.append({"item": id_minimal(it), "hint": f"discover_transient_{status}"})
                    continue
                _warn("write_failed", op="add", target="discover", rating_key=rk, status=status, body_snippet=body)

            if not pms_first and pms_enabled:
                chosen = _pms_find_in_index(adapter, libtype, guids, pms_state)
                if chosen:
                    try:
                        chosen.addToWatchlist(account=acct)
                        ok += 1
                        continue
                    except Exception as e:
                        msg = str(e).lower()
                        if "already on the watchlist" in msg:
                            ok += 1
                            continue
                        _warn("write_failed", op="add", target="pms", error=str(e))
                        unresolved.append({"item": id_minimal(it), "hint": "pms_transient"})
                        continue

            unresolved.append({"item": id_minimal(it), "hint": "discover+library failed"})

        _info("write_done", op="add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
        return ok, unresolved
    finally:
        home_scope_exit(adapter, did_switch)

# Remove
def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    need_scope, did_switch, sel_aid, sel_uname = home_scope_enter(adapter)
    try:
        if need_scope and not did_switch:
            unresolved = unresolved_home_scope_not_applied(items, sel_aid, sel_uname)
            _info("write_skipped", op="remove", reason="home_scope_not_applied", selected=(sel_aid or sel_uname), unresolved=len(unresolved))
            return 0, unresolved

        token = active_cloud_token(adapter)
        if not token:
            raise RuntimeError("Plex token is required for watchlist writes")
    
        session = adapter.client.session
        acct = adapter.account()
        cfg = dict(_plex_cfg(adapter))
    
        allow_pms = _cfg_bool(cfg, "watchlist_allow_pms_fallback", False)
        pms_first = _cfg_bool(cfg, "watchlist_pms_first", False)
        pms_enabled = allow_pms or pms_first
        pms_state: dict[str, bool] = {}
    
        timeout = float(getattr(adapter.cfg, "timeout", 12.0) or 12.0)
        retries = int(getattr(adapter.cfg, "max_retries", 3) or 3)
    
        qlimit = _cfg_int(cfg, "watchlist_query_limit", 25)
        delay_ms = _cfg_int(cfg, "watchlist_write_delay_ms", 0)
        allow_title = _cfg_bool(cfg, "watchlist_title_query", True)
    
        ok = 0
        unresolved: list[dict[str, Any]] = []
        seen: set[str] = set()
    
        for it in items:
            ck = canonical_key(it)
            if ck in seen:
                continue
            seen.add(ck)

            guids = sort_guid_candidates(candidate_guids_from_ids(it, include_raw_ids=True), priority=_guid_priority(cfg))
            libtype = _libtype_for_item(it)
            title = it.get("title")
            year = it.get("year")
            slug = (it.get("ids") or {}).get("slug") if isinstance(it.get("ids"), dict) else None

            if not (guids or title or slug):
                unresolved.append({"item": id_minimal(it), "hint": "no_external_ids"})
                continue

            if pms_first and pms_enabled:
                chosen = _pms_find_in_index(adapter, libtype, guids, pms_state)
                if chosen:
                    try:
                        chosen.removeFromWatchlist(account=acct)
                        ok += 1
                        continue
                    except Exception as e:
                        msg = str(e).lower()
                        if "not on the watchlist" in msg or "is not on the watchlist" in msg:
                            ok += 1
                            continue
                        _warn("write_failed", op="remove", target="pms", error=str(e))

            rk = _discover_resolve_rating_key(
                session,
                token,
                guids,
                libtype=libtype,
                item_ids=(it.get("ids") or {}),
                title=title,
                year=year,
                slug=slug,
                timeout=timeout,
                retries=retries,
                query_limit=qlimit,
                allow_title=allow_title,
                cfg=cfg,
                skip_metadata_match=_uses_anime_mapping_resolver(it),
            )

            if rk:
                ok_flag, status, body, transient = _discover_write_by_rk(
                    session,
                    token,
                    rk,
                    action="remove",
                    timeout=timeout,
                    retries=retries,
                    delay_ms=delay_ms,
                )
                if ok_flag:
                    ok += 1
                    continue
                if transient:
                    unresolved.append({"item": id_minimal(it), "hint": f"discover_transient_{status}"})
                    continue
                _warn("write_failed", op="remove", target="discover", rating_key=rk, status=status, body_snippet=body)

            if not pms_first and pms_enabled:
                chosen = _pms_find_in_index(adapter, libtype, guids, pms_state)
                if chosen:
                    try:
                        chosen.removeFromWatchlist(account=acct)
                        ok += 1
                        continue
                    except Exception as e:
                        msg = str(e).lower()
                        if "not on the watchlist" in msg or "is not on the watchlist" in msg:
                            ok += 1
                            continue
                        _warn("write_failed", op="remove", target="pms", error=str(e))
                        unresolved.append({"item": id_minimal(it), "hint": "pms_transient"})
                        continue

            unresolved.append({"item": id_minimal(it), "hint": "discover+library failed"})

        _info("write_done", op="remove", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
        return ok, unresolved
    finally:
        home_scope_exit(adapter, did_switch)
