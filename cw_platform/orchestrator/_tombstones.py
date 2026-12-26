# cw_platform/orchestrator/_tombstones.py
# tombstone (deleted item) management for orchestrator.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from collections.abc import Container, Iterable, Mapping, Sequence
from typing import Any, Callable, TypeVar, AbstractSet

from ..id_map import canonical_key, episode_own_ids, ID_KEYS, KIND_SCOPED_ID_KEYS, _norm_type
from ._anime_kinds import match_type
from ._state_store import StateStore

TItem = TypeVar("TItem", bound=Mapping[str, Any])


def media_tombstone_tokens(item: Mapping[str, Any], key: str | None = None) -> set[str]:
    kind = match_type(item)
    typ = "show" if kind == "anime" else kind
    tokens = {str(key or canonical_key(item))}
    ids = item.get("ids")
    if isinstance(ids, Mapping):
        if typ == "episode":
            show_ids = item.get("show_ids")
            ids = episode_own_ids(ids, show_ids if isinstance(show_ids, Mapping) else None)
        suffix = "#episode" if typ == "episode" else ""
        tokens.update(f"{str(k).lower()}:{str(v).strip().lower()}{suffix}" for k, v in ids.items() if v not in (None, ""))
    if typ in ("movie", "show"):
        tokens = {f"{token}#{typ}" if token.startswith("tmdb:") and token[5:].isdigit() else token for token in tokens}
        marks = ("movie", "show") if kind == "anime" else (typ,)
        tokens |= {f"{token}#{mark}" for token in tokens if _kind_scoped(token) for mark in marks}
    return tokens - {""}


def _kind_scoped(token: str) -> bool:
    name, _, value = token.partition(":")
    return name in KIND_SCOPED_ID_KEYS and bool(value) and "#" not in value


def other_kind_tokens(item: Mapping[str, Any], keys: Container[str]) -> set[str]:
    typ = match_type(item)
    if typ not in ("movie", "show"):
        return set()
    other = "show" if typ == "movie" else "movie"
    return {
        token for token in media_tombstone_tokens(item)
        if _kind_scoped(token) and f"{token}#{other}" in keys and f"{token}#{typ}" not in keys
    }


def pair_key(a: str, b: str) -> str:
    return "-".join(sorted([a.upper(), b.upper()]))

def add_keys_for_feature(
    store: StateStore,
    dbg: Callable[..., Any],
    feature: str,
    keys: Iterable[str],
    *,
    pair: str | None = None,
) -> int:
    tomb = store.load_tomb()
    raw = tomb.setdefault("keys", {})
    if not isinstance(raw, dict):
        raw = {}
        tomb["keys"] = raw

    ks: dict[str, Any] = raw
    now = int(time.time())
    added = 0

    if not pair:
        dbg("tombstones.marked", feature=feature, added=0, scope="none")
        return 0

    scope = str(pair).upper()
    prefix = f"{str(feature).lower()}:{scope}"

    for k in keys:
        nk = f"{prefix}|{k}"
        if nk not in ks:
            ks[nk] = now
            added += 1

    store.save_tomb(tomb)
    dbg(
        "tombstones.marked",
        feature=feature,
        added=added,
        pair=scope,
        scope="pair",
    )
    return added


def keys_for_feature(
    store: StateStore,
    feature: str,
    *,
    pair: str | None = None,
    include_global: bool = True,
    ttl_seconds: int | None = None,
    now: int | None = None,
) -> dict[str, int]:
    tomb = store.load_tomb()
    raw = tomb.get("keys") or {}
    if isinstance(raw, Mapping):
        ks_all: dict[str, int] = {
            str(k): int(v) for k, v in raw.items()
        }
    else:
        ks_all = {}

    if ttl_seconds is not None:
        current = int(time.time()) if now is None else now
        ks_all = {k: ts for k, ts in ks_all.items() if current - ts < ttl_seconds}

    out: dict[str, int] = {}

    def _collect(prefix: str) -> None:
        plen = len(prefix) + 1
        for k, ts in ks_all.items():
            if k.startswith(prefix + "|"):
                orig = k[plen:]
                out[orig] = int(ts)

    if pair:
        _collect(f"{str(feature).lower()}:{str(pair).upper()}")

    return out


def clear_items_for_feature(
    store: StateStore,
    dbg: Callable[..., Any],
    feature: str,
    items: Iterable[Mapping[str, Any]],
    *,
    pair: str | None = None,
) -> int:
    if not pair:
        return 0

    tomb = store.load_tomb()
    raw = tomb.get("keys") or {}
    if not isinstance(raw, Mapping):
        return 0

    ks: dict[str, Any] = dict(raw)
    scope = str(pair).upper()
    prefix = f"{str(feature).lower()}:{scope}|"

    tokens: set[str] = set()
    for item in items or []:
        if not isinstance(item, Mapping):
            continue
        try:
            ck = canonical_key(item)
            if ck:
                tokens.add(str(ck))
        except Exception:
            pass

        ids = item.get("ids") or {}
        if isinstance(ids, Mapping) and _norm_type(item.get("type")) != "episode":
            for idk in ID_KEYS:
                idv = ids.get(idk)
                if idv is None or str(idv).strip() == "":
                    continue
                tokens.add(f"{str(idk).lower()}:{str(idv).strip().lower()}")
        tokens.update(media_tombstone_tokens(item))

        typ = str(item.get("type") or "").lower()
        ttl = str(item.get("title") or "").strip().lower()
        yr = item.get("year") or ""
        if typ or ttl:
            tokens.add(f"{typ}|title:{ttl}|year:{yr}")

    if not tokens:
        return 0

    removed = 0
    for tok in tokens:
        k = f"{prefix}{tok}"
        if k in ks:
            ks.pop(k, None)
            removed += 1

    if removed:
        tomb["keys"] = ks
        store.save_tomb(tomb)
        dbg("tombstones.cleared", feature=feature, removed=removed, pair=scope, scope="pair")
    return removed


def prune(
    store: StateStore,
    dbg: Callable[..., Any],
    *,
    older_than_secs: int,
) -> int:
    tomb = store.load_tomb()
    raw = tomb.get("keys") or {}
    if not isinstance(raw, Mapping):
        return 0

    ks: dict[str, int] = {str(k): int(v) for k, v in raw.items()}
    if not ks:
        return 0

    now = int(time.time())
    keep: dict[str, int] = {
        k: int(v) for k, v in ks.items()
        if (now - int(v)) < older_than_secs
    }

    removed = len(ks) - len(keep)
    tomb["keys"] = keep
    tomb["pruned_at"] = now
    store.save_tomb(tomb)
    dbg("tombstones.pruned", removed=removed, kept=len(keep))
    return removed


def filter_with(
    store: StateStore,
    items: Sequence[TItem],
    extra_block: AbstractSet[str] | None = None,
    exact_block: AbstractSet[str] | None = None,
) -> list[TItem]:
    base_keys: set[str] = set(extra_block or [])
    exact_keys: set[str] = set(exact_block or [])
    if not base_keys and not exact_keys:
        return list(items or [])

    def _hit(keys: set[str], item: Mapping[str, Any]) -> bool:
        foreign = other_kind_tokens(item, keys)
        if foreign:
            keys = keys - foreign
        if keys & media_tombstone_tokens(item):
            return True
        ck = canonical_key(item)
        if ck in keys:
            return True

        ids = item.get("ids") or {}
        if isinstance(ids, Mapping) and _norm_type(item.get("type")) != "episode":
            for k in ID_KEYS:
                v = ids.get(k)
                if v is not None and f"{k}:{str(v).lower()}" in keys:
                    return True

        t = str(item.get("type") or "").lower()
        ttl = str(item.get("title") or "").strip().lower()
        yr = item.get("year") or ""
        token = f"{t}|title:{ttl}|year:{yr}"
        return token in keys

    return [it for it in items if not _hit(base_keys, it) and not _hit(exact_keys, it)]

def cascade_removals(
    store: StateStore,
    dbg: Callable[..., Any],
    *,
    feature: str,
    removed_keys: Iterable[str],
    pair: str | None = None,
) -> dict[str, int]:
    added = add_keys_for_feature(store, dbg, feature, removed_keys, pair=pair)
    return {"tombstones_added": added}
