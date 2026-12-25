# /providers/sync/silo/_ratings.py
# Silo ratings sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Iterable, Mapping
from urllib.parse import quote

from ._common import (
    FreshResolver,
    as_int,
    iso_z,
    key_of,
    library,
    minimal_for,
    pages,
    silo_request,
    unresolved_entry,
    with_paths,
    write_batches,
    _dbg,
    _info,
    _warn,
)

FEATURE = "ratings"


def silo_rating(rating: Any) -> int | None:
    try:
        value = float(rating)
    except Exception:
        return None
    if not value > 0:
        return None
    return max(1, min(10, int(value + 0.5)))


def build_index(adapter: Any) -> dict[str, dict[str, Any]]:
    rows = pages(adapter, "/ratings", feature=FEATURE) or []
    lib = library(adapter, feature=FEATURE, need=[str(row.get("item_id") or "") for row in rows])
    by_path = bool(getattr(adapter, "path_matching", False))
    collected: dict[str, dict[str, Any]] = {}
    by_cid: list[tuple[str, dict[str, Any]]] = []
    unmatched = 0
    for row in rows:
        cid = str(row.get("item_id") or "")
        value = as_int(row.get("rating"))
        item = minimal_for(lib, cid, by_path=by_path)
        if not item or not value or not 1 <= value <= 10 or item.get("type") == "episode":
            unmatched += 1
            continue
        item["rating"] = value
        rated = iso_z(row.get("rated_at"))
        if rated:
            item["rated_at"] = rated
        key = key_of(item)
        if key:
            collected[key] = item
            by_cid.append((cid, item))
    if by_path:
        found = len(collected)
        collected = with_paths(adapter, lib, collected, by_cid, feature=FEATURE)
        unmatched += found - len(collected)
    _info(FEATURE, "index_done", count=len(collected), rows=len(rows), unmatched=unmatched)
    return collected


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], *, clear: bool) -> dict[str, Any]:
    res = FreshResolver(adapter, FEATURE, scope=FEATURE)
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []

    wanted: dict[str, list[tuple[str, Mapping[str, Any]]]] = {}
    values: dict[str, int] = {}
    for item in items or []:
        key = key_of(item)
        if not key:
            continue
        cid, kind = res.resolve(item)
        if kind not in ("movie", "show"):
            unresolved.append(unresolved_entry(key, "unsupported_type", item))
            continue
        if not cid:
            _dbg(FEATURE, "item_unresolved_before_write", key=key, reason="not_in_library")
            unresolved.append(unresolved_entry(key, "not_in_library", item))
            continue
        if not clear:
            value = silo_rating(item.get("rating"))
            if value is None:
                unresolved.append(unresolved_entry(key, "invalid_rating", item))
                continue
            values[cid] = value
        wanted.setdefault(cid, []).append((key, item))

    def body(batch: list[str]) -> dict[str, Any]:
        return {"remove": batch} if clear else {"set": [{"item_id": cid, "rating": values[cid]} for cid in batch]}

    def single(cid: str) -> Any:
        path = f"/ratings/{quote(cid, safe='')}"
        return silo_request(adapter, "DELETE", path) if clear else silo_request(adapter, "PUT", path, json_body={"rating": values[cid]})

    for cid, status, problem in write_batches(adapter, list(wanted), "/ratings", body, single, feature=FEATURE):
        if status in (200, 204):
            confirmed.extend(key for key, _item in wanted[cid])
            continue
        _warn(FEATURE, "write_failed", action="remove" if clear else "add", status=status, problem=problem or None)
        unresolved.extend(unresolved_entry(key, f"http_{status}", item) for key, item in wanted[cid])

    _info(FEATURE, "write_done", action="remove" if clear else "add", confirmed=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "confirmed_keys": confirmed, "unresolved_keys": [u["key"] for u in unresolved], "unresolved": unresolved}


def add(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    return _write(adapter, items, clear=False)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    return _write(adapter, items, clear=True)
