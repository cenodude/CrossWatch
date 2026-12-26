# cw_platform/orchestration/_pairs_blocklist.py
# Pairs blocklist handling for the orchestrator.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations
import re
from collections.abc import Iterable, Mapping, Set as AbstractSet
from typing import Any
from ..history_events import history_sync_key
from ..id_map import canonical_key, ID_KEYS, _norm_type
from ._tombstones import keys_for_feature, filter_with, media_tombstone_tokens, other_kind_tokens
from ._reviewed import reviewed_keys

try:
    from ._unresolved import load_unresolved_keys  # type: ignore
except Exception:  # pragma: no cover
    def load_unresolved_keys(
        dst: str,
        feature: str | None = None,
        *,
        cross_features: bool = True,
        instance: str | None = None,
    ) -> set[str]:
        return set()

try:
    from ._blackbox import load_blackbox_keys  # type: ignore
except Exception:  # pragma: no cover
    def load_blackbox_keys(
        dst: str,
        feature: str,
        pair: str | None = None,
        instance: str | None = None,
    ) -> set[str]:
        return set()

_BARE_TMDB_KEY = re.compile(r"tmdb:\d+", re.IGNORECASE)


def _typed_item_keys(keys: Iterable[str]) -> set[str]:
    return {f"{key}#movie" if _BARE_TMDB_KEY.fullmatch(str(key)) else str(key) for key in keys or []}


def _breakdown(
    state_store,
    dst: str,
    feature: str,
    *,
    pair_key: str | None,
    cross_feature_unresolved: bool,
    instance: str | None = None,
) -> tuple[set[str], set[str], set[str], set[str]]:
    global_tomb: set[str] = set()

    try:
        pmap = keys_for_feature(state_store, feature, pair=pair_key) or {}
        pair_tomb: set[str] = set(pmap.keys()) if isinstance(pmap, Mapping) else set()
    except Exception:
        pair_tomb = set()

    try:
        unresolved = set(load_unresolved_keys(dst, feature, cross_features=cross_feature_unresolved, instance=instance) or [])
    except Exception:
        unresolved = set()

    try:
        blackbox = _typed_item_keys(load_blackbox_keys(dst, feature, pair=pair_key, instance=instance) or [])
    except Exception:
        blackbox = set()

    return global_tomb, pair_tomb, unresolved, blackbox

def blocked_keys_for_destination(
    state_store,
    dst: str,
    feature: str,
    *,
    pair_key: str | None = None,
    cross_feature_unresolved: bool = True,
    instance: str | None = None,
) -> set[str]:
    g_tomb, p_tomb, _unr, bb = _breakdown(
        state_store, dst, feature,
        pair_key=pair_key,
        cross_feature_unresolved=cross_feature_unresolved, instance=instance,
    )
    return g_tomb | p_tomb | bb

def _ts_epoch(v: Any) -> int | None:
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    if s.isdigit():
        try:
            n = int(s)
            return n // 1000 if len(s) >= 13 else n
        except Exception:
            return None
    try:
        from datetime import datetime, timezone
        return int(
            datetime.fromisoformat(s.replace("Z", "+00:00"))
            .astimezone(timezone.utc)
            .timestamp()
        )
    except Exception:
        return None

def _history_is_blocked_by_tomb(item: dict[str, Any], tomb_ts: Mapping[str, int]) -> bool:
    # Allow re-add if the item has a newer watched_at than the tombstone timestamp.
    watched_ts = _ts_epoch(item.get("watched_at"))
    tokens: list[str] = list(media_tombstone_tokens(item))
    try:
        ck = canonical_key(item)
        if ck:
            tokens.append(ck)
    except Exception:
        pass

    ids = item.get("ids") or {}
    if isinstance(ids, Mapping) and _norm_type(item.get("type")) != "episode":
        for k in ID_KEYS:
            v = ids.get(k)
            if v is None or str(v).strip() == "":
                continue
            tokens.append(f"{str(k).lower()}:{str(v).lower()}")

    t = str(item.get("type") or "").lower()
    ttl = str(item.get("title") or "").strip().lower()
    yr = item.get("year") or ""
    tokens.append(f"{t}|title:{ttl}|year:{yr}")

    foreign = other_kind_tokens(item, tomb_ts)
    hit_ts: int | None = None
    for tok in tokens:
        if tok in foreign:
            continue
        ts = tomb_ts.get(tok)
        if ts is None:
            continue
        ts_i = int(ts)
        hit_ts = ts_i if hit_ts is None else max(hit_ts, ts_i)

    if hit_ts is None:
        return False

    if watched_ts is not None and int(watched_ts) >= int(hit_ts):
        return False

    return True


def _ratings_is_blocked_by_tomb(item: dict[str, Any], tomb_ts: Mapping[str, int]) -> bool:
    # Allow re-add if the item has a newer rated_at than the tombstone timestamp.
    rated_ts = _ts_epoch(item.get("rated_at"))
    tokens: list[str] = list(media_tombstone_tokens(item))
    try:
        ck = canonical_key(item)
        if ck:
            tokens.append(ck)
    except Exception:
        pass

    ids = item.get("ids") or {}
    if isinstance(ids, Mapping) and _norm_type(item.get("type")) != "episode":
        for k in ID_KEYS:
            v = ids.get(k)
            if v is None or str(v).strip() == "":
                continue
            tokens.append(f"{str(k).lower()}:{str(v).lower()}")

    t = str(item.get("type") or "").lower()
    ttl = str(item.get("title") or "").strip().lower()
    yr = item.get("year") or ""
    tokens.append(f"{t}|title:{ttl}|year:{yr}")

    foreign = other_kind_tokens(item, tomb_ts)
    hit_ts: int | None = None
    for tok in tokens:
        if tok in foreign:
            continue
        ts = tomb_ts.get(tok)
        if ts is None:
            continue
        ts_i = int(ts)
        hit_ts = ts_i if hit_ts is None else max(hit_ts, ts_i)

    if hit_ts is None:
        return False

    if rated_ts is not None and int(rated_ts) >= int(hit_ts):
        return False

    return True

def apply_blocklist(
    state_store,
    items: Iterable[dict[str, Any]],
    *,
    dst: str,
    feature: str,
    pair_key: str | None = None,
    cross_feature_unresolved: bool = True,
    ignore_pair_tomb: bool = False,
    tomb_ttl_seconds: int | None = None,
    now: int | None = None,
    observed_tombstones: Mapping[str, int] | None = None,
    released_tombstones: AbstractSet[str] = frozenset(),
    emit=None,
    instance: str | None = None,
) -> list[dict[str, Any]]:
    global_tomb: set[str] = set()

    try:
        pmap_raw = keys_for_feature(state_store, feature, pair=pair_key, ttl_seconds=tomb_ttl_seconds, now=now) or {}
        pmap: dict[str, int] = {str(k): int(v) for k, v in (pmap_raw or {}).items()} if isinstance(pmap_raw, Mapping) else {}
        for key, timestamp in (observed_tombstones or {}).items():
            pmap.setdefault(key, timestamp)
        if released_tombstones:
            pmap = {key: timestamp for key, timestamp in pmap.items() if key not in released_tombstones}
        pair_tomb: set[str] = set(pmap.keys())
    except Exception:
        pmap = {}
        pair_tomb = set()

    try:
        unresolved = set(load_unresolved_keys(dst, feature, cross_features=cross_feature_unresolved, instance=instance) or [])
    except Exception:
        unresolved = set()

    try:
        blackbox = _typed_item_keys(load_blackbox_keys(dst, feature, pair=pair_key, instance=instance) or [])
    except Exception:
        blackbox = set()

    pair_tomb_eff: set[str] = set() if ignore_pair_tomb else set(pair_tomb)
    bl = global_tomb | pair_tomb_eff | blackbox

    items_in = list(items or [])
    input_count = len(items_in)
    feature_norm = str(feature or "").lower()

    def _filter_hard(items_src: list[dict[str, Any]], keys: set[str]) -> list[dict[str, Any]]:
        if feature_norm != "history" or not keys:
            return filter_with(state_store, items_src, extra_block=keys) if keys else list(items_src)
        out: list[dict[str, Any]] = []
        for it in items_src:
            if isinstance(it, Mapping) and (it.get("_cw_rewatch_sync") is True or it.get("_cw_event_key")):
                if history_sync_key(it, event_mode=True) in keys:
                    continue
                out.append(it)
                continue
            if filter_with(state_store, [it], extra_block=keys):
                out.append(it)
        return out

    def _emit_counts(result_list: list[dict[str, Any]]) -> None:
        if emit is None:
            return
        try:
            kept_bb = _filter_hard(items_in, blackbox) if blackbox else items_in
            blocked_items: list[dict[str, Any]] = []
            if blackbox:
                kept_ids = {id(x) for x in kept_bb}
                for it in items_in:
                    if id(it) in kept_ids:
                        continue
                    try:
                        viewing = feature_norm == "history" and isinstance(it, Mapping) and (it.get("_cw_rewatch_sync") is True or it.get("_cw_event_key"))
                        ck = history_sync_key(it, event_mode=True) if viewing else canonical_key(it)
                    except Exception:
                        ck = ""
                    if ck:
                        blocked_items.append({"key": ck, "item": it})
            aliases = {id(row): {row["key"], *([history_sync_key(row["item"], event_mode=True)] if feature_norm == "history" else [])}
                       for row in blocked_items}
            known = reviewed_keys(feature, dst, instance, {k for keys in aliases.values() for k in keys if k})
            reviewed_rows = [row for row in blocked_items if known and aliases[id(row)] & known]
            reviewed_ids = {id(row) for row in reviewed_rows}
            blocked_items = [row for row in blocked_items if id(row) not in reviewed_ids]
            emit(
                "debug",
                msg="blocked.counts",
                destination_instance=instance,
                feature=feature,
                dst=dst,
                pair=pair_key,
                blocked_global_tomb=0,
                blocked_pair_tomb=len(pair_tomb_eff),
                blocked_unresolved=len(unresolved),
                blocked_blackbox=max(0, input_count - len(kept_bb) - len(reviewed_rows)),
                blocked_total=max(0, input_count - len(result_list) - len(reviewed_rows)),
                blackbox_items=blocked_items,
            )
        except Exception:
            pass

    if not items_in or not bl:
        _emit_counts(items_in)
        return items_in

    if feature_norm not in {"history", "ratings"}:
        result = filter_with(state_store, items_in, extra_block=global_tomb | pair_tomb_eff, exact_block=blackbox)
        _emit_counts(result)
        return result

    hard = global_tomb | blackbox
    filtered = _filter_hard(items_in, hard) if hard else items_in

    if ignore_pair_tomb or not pair_tomb_eff:
        _emit_counts(filtered)
        return filtered

    out: list[dict[str, Any]] = []
    for it in filtered:
        try:
            blocked = (
                _history_is_blocked_by_tomb(it, pmap)
                if feature_norm == "history"
                else _ratings_is_blocked_by_tomb(it, pmap)
            )
            if blocked:
                continue
        except Exception:
            try:
                if filter_with(state_store, [it], extra_block=pair_tomb_eff) == []:
                    continue
            except Exception:
                pass
        out.append(it)
    _emit_counts(out)
    return out
