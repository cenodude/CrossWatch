# /providers/sync/trakt/_watchlist.py
# TRAKT Module for watchlist sync functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os, json, time
from pathlib import Path
from typing import Any, Iterable, Mapping

from ._common import (
    status_hint,
    TraktPager,
    normalize_watchlist_row,
    key_of,
    ids_for_trakt,
    pick_trakt_kind,
    build_watchlist_body,
    fetch_last_activities,
    update_watermarks_from_last_activities,
    state_file,
    _pair_scope,
    _is_capture_mode,
    _now_iso,
    _chunk,
    _last_limit_path,
    _record_limit_error,
    headers_for_adapter,
    resolve_watchlist_limit,
)
from .._mod_common import request_with_retries
from cw_platform.id_map import migrate_media_index, minimal as id_minimal
from .._log import log as cw_log

BASE = "https://api.trakt.tv"
URL_ALL = f"{BASE}/sync/watchlist"
URL_REMOVE = f"{BASE}/sync/watchlist/remove"

def _shadow_path() -> Path:
    return state_file("trakt_watchlist.shadow.json")





_PROVIDER = "TRAKT"
_FEATURE = "watchlist"


def _int_or_str(v: object) -> int | str | None:
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    return int(s) if s.isdigit() else s


def _dbg(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "debug", event, **fields)

def _info(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "info", event, **fields)

def _warn(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "warn", event, **fields)

def _error(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "error", event, **fields)



# Config helpers
def _cfg(adapter: Any) -> Mapping[str, Any]:
    c = getattr(adapter, "config", {}) or {}
    if isinstance(c, dict) and isinstance(c.get("trakt"), dict):
        return c["trakt"]
    cfg_obj = getattr(adapter, "cfg", None)
    if cfg_obj:
        try:
            maybe = getattr(cfg_obj, "config", {}) or {}
            if isinstance(maybe, dict) and isinstance(maybe.get("trakt"), dict):
                return maybe["trakt"]
        except Exception:
            pass
    return {}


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

# Trakt watchlist size (free vs VIP limit helper)
def _current_watchlist_size() -> int:
    sh = _shadow_load()
    return len(sh.get("items") or {})

# Progress helpers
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


# Shadow cache
def _shadow_load() -> dict[str, Any]:
    if _is_capture_mode() or _pair_scope() is None:
        return {"etag": None, "ts": 0, "items": {}}
    p = _shadow_path()
    try:
        doc = json.loads(p.read_text("utf-8"))
        if isinstance(doc, dict) and doc.get("schema") == 1:
            doc["items"] = migrate_media_index(doc.get("items"))
            return doc
        return {"etag": None, "ts": 0, "items": {}}
    except Exception:
        return {"etag": None, "ts": 0, "items": {}}


def _shadow_save(etag: str | None, items: Mapping[str, Any], stamps: list[Any] | None = None) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        _shadow_path().parent.mkdir(parents=True, exist_ok=True)
        tmp = _shadow_path().with_suffix(".tmp")
        payload: dict[str, Any] = {"schema": 1, "ts": int(time.time()), "items": dict(items), "stamps": stamps}
        if isinstance(etag, str) and etag.strip():
            payload["etag"] = etag
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False),
            "utf-8",
        )
        os.replace(tmp, _shadow_path())
    except Exception:
        pass


# Rate limit logging
def _log_rate_headers(resp: Any) -> None:
    try:
        r = resp.headers
        remain = r.get("X-RateLimit-Remaining")
        reset = r.get("X-RateLimit-Reset")
        raf = r.get("Retry-After")
        if remain or reset or raf:
            _dbg("rate_headers", remaining=_int_or_str(remain), reset_s=_int_or_str(reset), retry_after_s=_int_or_str(raf))
    except Exception:
        pass

# Index
def _shadow_forget_stamps() -> None:
    sh = _shadow_load()
    if not sh.pop("stamps", None):
        return
    try:
        tmp = _shadow_path().with_suffix(".tmp")
        tmp.write_text(json.dumps(sh, ensure_ascii=False), "utf-8")
        os.replace(tmp, _shadow_path())
    except Exception:
        pass


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    cfg = _cfg(adapter)
    use_etag = _cfg_bool(cfg, "watchlist_use_etag", True)
    ttl_h = _cfg_int(cfg, "watchlist_shadow_ttl_hours", 168)
    log_rates = _cfg_bool(cfg, "watchlist_log_rate_limits", True)

    prog_mk = getattr(adapter, "progress_factory", None)
    prog = prog_mk("watchlist") if callable(prog_mk) else None

    sess = adapter.client.session
    headers = headers_for_adapter(adapter)

    acts = fetch_last_activities(
        sess,
        headers,
        timeout=float(getattr(adapter.cfg, "timeout", 15.0) or 15.0),
        max_retries=int(getattr(adapter.cfg, "max_retries", 3) or 3),
    )
    update_watermarks_from_last_activities(acts)
    stamps = ([((acts.get("watchlist") or {}).get("updated_at"))]
              + [(acts.get(section) or {}).get("watchlisted_at") for section in ("movies", "shows", "seasons", "episodes")]
              if isinstance(acts, Mapping) else None)

    per_page = max(1, min(250, _cfg_int(cfg, "watchlist_per_page", 250)))

    sh = _shadow_load()
    if use_etag and stamps and any(stamps) and sh.get("stamps") == stamps and isinstance(sh.get("items"), Mapping):
        shadow_fresh = not (ttl_h > 0 and sh.get("ts")) or int(time.time()) - int(sh.get("ts", 0)) <= ttl_h * 3600
        if shadow_fresh:
            idx = dict(sh["items"])
            _dbg("index_cache_hit", reason="activities_unchanged", source="shadow", count=len(idx))
            _tick(prog, 0, total=len(idx), force=True)
            _tick(prog, len(idx), total=len(idx))
            _info("index_done", count=len(idx), source="shadow")
            return idx
    base_headers = dict(headers)
    if use_etag and sh.get("etag") and len(sh.get("items") or {}) < per_page:
        fresh = True
        if ttl_h > 0 and sh.get("ts"):
            age = int(time.time()) - int(sh.get("ts", 0))
            fresh = age <= ttl_h * 3600
        if fresh:
            headers["If-None-Match"] = sh["etag"]

    r = request_with_retries(
        sess,
        "GET",
        URL_ALL,
        headers=headers,
        params={"page": 1, "limit": per_page},
        timeout=adapter.cfg.timeout,
        max_retries=adapter.cfg.max_retries,
    )
    if log_rates:
        _log_rate_headers(r)
    etag = r.headers.get("ETag")

    if r.status_code == 304 and use_etag:
        _dbg("index_cache_hit", status=304, source="shadow")
        idx = dict(sh.get("items") or {})
        total = len(idx)
        _tick(prog, 0, total=total, force=True)
        _tick(prog, total, total=total)
        _info("index_done", count=len(idx), source="shadow")
        return idx

    if r.status_code != 200:
        _warn("http_failed", op="index", method="GET", url=URL_ALL, status=r.status_code)
        raise RuntimeError(f"trakt_watchlist_http_{r.status_code}")

    idx: dict[str, dict[str, Any]] = {}
    page = 1
    pager = TraktPager("watchlist")
    while True:
        rows = pager.read(r, page)
        for x in rows:
            if not isinstance(x, dict):
                continue
            m = normalize_watchlist_row(x)
            idx[key_of(m)] = m
        if not rows or pager.last(r, page, rows):
            break
        page += 1
        r = request_with_retries(
            sess,
            "GET",
            URL_ALL,
            headers=base_headers,
            params={"page": page, "limit": per_page},
            timeout=adapter.cfg.timeout,
            max_retries=adapter.cfg.max_retries,
        )
        if log_rates:
            _log_rate_headers(r)
        if r.status_code != 200:
            _warn("http_failed", op="index", method="GET", url=URL_ALL, page=page, status=r.status_code)
            raise RuntimeError(f"trakt_watchlist_http_{r.status_code}")

    if use_etag:
        _shadow_save(etag, idx, stamps)

    total = len(idx)
    _tick(prog, 0, total=total, force=True)
    _tick(prog, total, total=total)

    _info("index_done", count=len(idx), source="live", pages=page)
    return idx


# Writes
def _batch_payload(
    items: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for it in items or []:
        m = id_minimal(it)
        kind = pick_trakt_kind(m)
        ids = ids_for_trakt(m)
        show_ids = dict(m.get("show_ids") or {})
        season_no = m.get("season")
        if season_no is None:
            season_no = m.get("number")
        episode_no = m.get("episode")
        if episode_no is None:
            episode_no = m.get("episode_number")

        if kind in ("movies", "shows") and ids:
            accepted.append(m)
            continue
        if kind == "seasons" and (ids or (show_ids and season_no is not None)):
            accepted.append(m)
            continue
        if kind == "episodes" and (ids or (show_ids and season_no is not None and episode_no is not None)):
            accepted.append(m)
            continue

        rejected.append({"item": m, "hint": "missing ids" if not show_ids else "missing scope"})
    return accepted, rejected


def _record_not_found(
    not_found: Mapping[str, Any],
    *,
    action: str,
    unresolved: list[dict[str, Any]],
) -> None:
    def freeze_minimal(m: dict[str, Any], details: Mapping[str, Any] | None = None) -> None:
        unresolved.append({"item": m, "hint": "not_found"})

    for t in ("movies", "seasons", "episodes"):
        for obj in (not_found.get(t) or []):
            if not isinstance(obj, Mapping):
                continue
            ids = dict(obj.get("ids") or {})
            if t == "movies":
                m = id_minimal({"type": "movie", "ids": ids})
            elif t == "shows":
                m = id_minimal({"type": "show", "ids": ids})
            elif t == "seasons":
                m = id_minimal({"type": "season", "ids": ids})
            else:
                m = id_minimal({"type": "episode", "ids": ids})
            freeze_minimal(m, details={"ids": ids})

    for sh in (not_found.get("shows") or []):
        if not isinstance(sh, Mapping):
            continue
        show_ids = dict(sh.get("ids") or {})
        seasons = sh.get("seasons") or []
        if not seasons and show_ids:
            freeze_minimal(id_minimal({"type": "show", "ids": show_ids}), details={"ids": show_ids})
            continue
        for s in seasons:
            if not isinstance(s, Mapping):
                continue
            season_no = s.get("number")
            episodes = s.get("episodes") or []
            if season_no is None:
                continue
            if episodes:
                for ep in episodes:
                    if not isinstance(ep, Mapping):
                        continue
                    episode_no = ep.get("number")
                    if episode_no is None:
                        continue
                    m = id_minimal(
                        {
                            "type": "episode",
                            "show_ids": show_ids,
                            "season": int(season_no),
                            "episode": int(episode_no),
                        }
                    )
                    freeze_minimal(m)
            else:
                m = id_minimal({"type": "season", "show_ids": show_ids, "season": int(season_no)})
                freeze_minimal(m)



def _payload_from_accepted(accepted_slice: list[dict[str, Any]]) -> dict[str, Any]:
    return build_watchlist_body(accepted_slice)


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    cfg = _cfg(adapter)
    batch = _cfg_int(cfg, "watchlist_batch_size", 500)
    log_rates = _cfg_bool(cfg, "watchlist_log_rate_limits", True)

    wl_limit = resolve_watchlist_limit(adapter, cfg)
    current_count = _current_watchlist_size()
    capacity = None if wl_limit is None else max(0, wl_limit - current_count)

    sess = adapter.client.session
    headers = headers_for_adapter(adapter)

    accepted, unresolved = _batch_payload(items)
    if not accepted:
        _info("write_skipped", op="add", reason="empty_payload", unresolved=len(unresolved))
        return 0, unresolved

    if capacity is not None and capacity <= 0:
        for x in accepted:
            unresolved.append({"item": x, "hint": "trakt_limit"})
        _warn("account_limit", op="add", reason="watchlist_limit", limit=wl_limit, have=current_count)
        _info("write_done", op="add", ok=False, applied=0, unresolved=len(unresolved))
        return 0, unresolved

    if capacity is not None and capacity < len(accepted):
        keep = accepted[:capacity]
        rest = accepted[capacity:]
        for x in rest:
            unresolved.append({"item": x, "hint": "trakt_limit"})
        accepted = keep
        _dbg("write_prepare", op="add", reason="capacity_partial", capacity=capacity, skipped=len(rest))

    ok = 0
    
    for sl in _chunk(accepted, batch):
        payload = _payload_from_accepted(sl)
        if not payload:
            continue
        r = request_with_retries(
            sess,
            "POST",
            URL_ALL,
            headers=headers,
            json=payload,
            timeout=adapter.cfg.timeout,
            max_retries=adapter.cfg.max_retries,
        )
        if log_rates:
            _log_rate_headers(r)

        if r.status_code in (200, 201):
            d = r.json() if (r.text or "").strip() else {}
            added = d.get("added") or {}
            existing = d.get("existing") or {}
            ok += sum(int(added.get(k) or 0) for k in ("movies", "shows", "seasons", "episodes"))
            ok += sum(int(existing.get(k) or 0) for k in ("movies", "shows", "seasons", "episodes"))
            nf = d.get("not_found") or {}
            _record_not_found(nf, action="add", unresolved=unresolved)
        elif r.status_code == 420:
            upgrade_url = r.headers.get("X-Upgrade-URL")
            _warn("account_limit", op="add", status=420, upgrade_url=upgrade_url)
            _record_limit_error("watchlist")
            for x in sl:
                unresolved.append(
                    {
                        "item": x,
                        "hint": "trakt_limit",
                    }
                )
            break
        else:
            _warn("write_failed", op="add", status=r.status_code, body=((r.text or "")[:180]))
            for x in sl:
                unresolved.append({"item": x, "hint": status_hint(r.status_code)})
    if ok:
        _shadow_forget_stamps()
    _info("write_done", op="add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved

def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    cfg = _cfg(adapter)
    batch = _cfg_int(cfg, "watchlist_batch_size", 500)
    log_rates = _cfg_bool(cfg, "watchlist_log_rate_limits", True)

    sess = adapter.client.session
    headers = headers_for_adapter(adapter)

    accepted, unresolved = _batch_payload(items)
    if not accepted:
        _info("write_skipped", op="remove", reason="empty_payload", unresolved=len(unresolved))
        return 0, unresolved

    ok = 0
    for sl in _chunk(accepted, batch):
        payload = _payload_from_accepted(sl)
        if not payload:
            continue
        r = request_with_retries(
            sess,
            "POST",
            URL_REMOVE,
            headers=headers,
            json=payload,
            timeout=adapter.cfg.timeout,
            max_retries=adapter.cfg.max_retries,
        )
        if log_rates:
            _log_rate_headers(r)

        if r.status_code in (200, 201):
            d = r.json() if (r.text or "").strip() else {}
            deleted = d.get("deleted") or d.get("removed") or {}
            ok += sum(int(deleted.get(k) or 0) for k in ("movies", "shows", "seasons", "episodes"))
            nf = d.get("not_found") or {}
            _record_not_found(nf, action="remove", unresolved=unresolved)
        else:
            _warn("write_failed", op="remove", status=r.status_code, body=((r.text or "")[:180]))
            for x in sl:
                unresolved.append({"item": x, "hint": status_hint(r.status_code)})

    if ok:
        _shadow_forget_stamps()
    _info("write_done", op="remove", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved
