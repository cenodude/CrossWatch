# cw_platform/orchestrator/_history_redates.py
# CrossWatch - rewatch-mode watch date corrections
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from copy import deepcopy
from typing import Any

from cw_platform.history_events import history_epoch_from_item

REDATE_FIELD = "_cw_redate_from"


def history_redates_supported(ops: Any) -> bool:
    try:
        caps = ops.capabilities() or {}
    except Exception:
        return False
    hist = caps.get("history") if isinstance(caps, Mapping) else None
    return isinstance(hist, Mapping) and bool(hist.get("edit_dates"))


def pair_history_redates(
    adds: list[dict[str, Any]],
    removes: list[dict[str, Any]],
    typed_tokens: Callable[[Mapping[str, Any]], set[str]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    if not adds or not removes:
        return adds, [], removes

    def dated(items: list[dict[str, Any]]) -> list[tuple[int, int, str, set[str]]]:
        out: list[tuple[int, int, str, set[str]]] = []
        for index, item in enumerate(items):
            epoch = history_epoch_from_item(item)
            tokens = set(typed_tokens(item) or ())
            if epoch is not None and tokens:
                out.append((epoch, index, str(item.get("type") or "").lower(), tokens))
        return sorted(out, key=lambda row: (row[0], row[1]))

    candidates = dated(adds)
    paired_adds: set[int] = set()
    paired_removes: set[int] = set()
    updates: list[dict[str, Any]] = []
    for remove_epoch, remove_index, remove_type, remove_tokens in dated(removes):
        matches = [(abs(add_epoch - remove_epoch), add_epoch, add_index) for add_epoch, add_index, add_type, add_tokens in candidates
                   if add_index not in paired_adds and add_type == remove_type and add_tokens & remove_tokens]
        if not matches:
            continue
        add_index = min(matches)[2]
        update = dict(adds[add_index])
        update[REDATE_FIELD] = dict(removes[remove_index])
        updates.append(update)
        paired_adds.add(add_index)
        paired_removes.add(remove_index)
    if not updates:
        return adds, [], removes
    return (
        [item for i, item in enumerate(adds) if i not in paired_adds],
        updates,
        [item for i, item in enumerate(removes) if i not in paired_removes],
    )


def redate_target_keys(planned: Iterable[Mapping[str, Any]], key_of: Callable[[Mapping[str, Any]], str]) -> set[str]:
    keys: set[str] = set()
    for item in planned:
        old = item.get(REDATE_FIELD)
        if isinstance(old, Mapping):
            keys.update(str(key) for key in (old.get("_cw_event_key"), key_of(old)) if key)
    return keys


def retain_unconfirmed_redates(
    planned: Iterable[Mapping[str, Any]],
    confirmed_keys: Iterable[Any],
    previous: Mapping[str, Any],
    current: dict[str, Any],
    find: Callable[[Mapping[str, Any], Mapping[str, Any]], Mapping[str, Any] | None],
    key_of: Callable[[Mapping[str, Any]], str],
) -> int:
    confirmed = {str(key) for key in confirmed_keys or () if key}
    retained = 0
    for item in planned:
        old = item.get(REDATE_FIELD)
        if not isinstance(old, Mapping) or str(item.get("_cw_event_key") or key_of(item) or "") in confirmed:
            continue
        match = find(previous, old)
        key = str(match.get("_cw_event_key") or key_of(match) or "") if isinstance(match, Mapping) else ""
        if key and key in previous and key not in current:
            current[key] = deepcopy(previous[key])
            retained += 1
    return retained


def apply_confirmed_redates(
    idx: dict[str, Any],
    updates: Iterable[Mapping[str, Any]],
    confirmed_keys: Iterable[Any],
    key_of: Callable[[Mapping[str, Any]], str],
) -> int:
    confirmed = {str(key) for key in confirmed_keys or () if key}
    written = 0
    for item in updates:
        old = item.get(REDATE_FIELD)
        if not isinstance(old, Mapping):
            continue
        new = {k: v for k, v in item.items() if k != REDATE_FIELD}
        key = str(new.get("_cw_event_key") or key_of(new) or "")
        if not key or key not in confirmed:
            continue
        old_key = str(old.get("_cw_event_key") or key_of(old) or "")
        if old_key and old_key != key:
            idx.pop(old_key, None)
        idx[key] = new
        written += 1
    return written
