# /providers/sync/tmdb/_watchlist.py
# TMDb watchlist adapter
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from typing import Any, Iterable, Mapping

from cw_platform.id_map import minimal as id_minimal

from .._log import log as cw_log

from ._common import (
    account_rows,
    as_int,
    enrich_ids_dict,
    key_of,
    pick_watchlist_media_type,
    resolve_tmdb_id,
    unresolved_item,
    year_from_date,
)


def _info(msg: str, **fields: Any) -> None:
    cw_log("TMDB", "watchlist", "info", msg, **fields)


def _warn(msg: str, **fields: Any) -> None:
    cw_log("TMDB", "watchlist", "warn", msg, **fields)


def build_index(adapter: Any, **_kwargs: Any) -> dict[str, dict[str, Any]]:
    client = adapter.client
    account_id = client.account_id()
    prog = adapter.progress_factory("watchlist")
    out: dict[str, dict[str, Any]] = {}

    def pull(kind: str) -> None:
        for raw in account_rows(client, account_id, f"watchlist/{kind}", feature="watchlist", source=kind):
            tmdb_id = as_int(raw.get("id"))
            if tmdb_id is None:
                continue
            if kind == "movies":
                title = raw.get("title") or raw.get("original_title")
                year = year_from_date(raw.get("release_date"))
                item = {"type": "movie", "title": title, "year": year, "ids": {"tmdb": tmdb_id}}
                enrich_ids_dict(adapter, item["ids"], media_type="movie", tmdb_id=tmdb_id)
            else:
                title = raw.get("name") or raw.get("original_name")
                year = year_from_date(raw.get("first_air_date"))
                item = {"type": "show", "title": title, "year": year, "ids": {"tmdb": tmdb_id}}
                enrich_ids_dict(adapter, item["ids"], media_type="tv", tmdb_id=tmdb_id)
            mini = id_minimal(item)
            out[key_of(mini)] = mini
        prog.tick(len(out), total=None)

    pull("movies")
    pull("tv")
    prog.done(ok=True)
    _info("index_done", count=len(out), source="account")
    return out


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    client = adapter.client
    account_id = client.account_id()
    unresolved: list[dict[str, Any]] = []
    ok = 0
    for it in items or []:
        if not isinstance(it, Mapping):
            continue
        media_type = pick_watchlist_media_type(it)
        want = "tv" if media_type == "tv" else "movie"
        tid = resolve_tmdb_id(adapter, it, want=want)
        if tid is None:
            unresolved.append(unresolved_item(it, "missing_tmdb_id"))
            continue
        body = {"media_type": media_type, "media_id": int(tid), "watchlist": True}
        r = client.post(
            f"{client.BASE}/account/{account_id}/watchlist",
            params=client._user_params(),
            json=body,
        )
        if 200 <= r.status_code < 300:
            ok += 1
        else:
            _warn("write_failed", op="add", media_type=media_type, media_id=int(tid), status=r.status_code)
            unresolved.append(unresolved_item(it, f"http_{r.status_code}"))
    _info("write_done", op="add", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    client = adapter.client
    account_id = client.account_id()
    unresolved: list[dict[str, Any]] = []
    ok = 0
    for it in items or []:
        if not isinstance(it, Mapping):
            continue
        media_type = pick_watchlist_media_type(it)
        want = "tv" if media_type == "tv" else "movie"
        tid = resolve_tmdb_id(adapter, it, want=want)
        if tid is None:
            unresolved.append(unresolved_item(it, "missing_tmdb_id"))
            continue
        body = {"media_type": media_type, "media_id": int(tid), "watchlist": False}
        r = client.post(
            f"{client.BASE}/account/{account_id}/watchlist",
            params=client._user_params(),
            json=body,
        )
        if 200 <= r.status_code < 300:
            ok += 1
        else:
            _warn("write_failed", op="remove", media_type=media_type, media_id=int(tid), status=r.status_code)
            unresolved.append(unresolved_item(it, f"http_{r.status_code}"))
    _info("write_done", op="remove", ok=len(unresolved) == 0, applied=ok, unresolved=len(unresolved))
    return ok, unresolved
