# /services/hub_fix_match.py
# CrossWatch - Fix the match of a Hub title on one account
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from typing import Any

from fastapi import HTTPException
from fastapi.responses import JSONResponse

from cw_platform.history_events import is_history_event_key
from cw_platform.provider_instances import normalize_instance_id
from services.editor_origin import _group_kind, _plain_keys
from services.state_corrections import apply_corrections

FEATURES = ("history", "ratings", "watchlist", "collection")


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _provider_items(provider: str, instance: str, feature: str) -> dict[str, Any]:
    from cw_platform.config_base import CONFIG
    from cw_platform.orchestrator._state_store import StateStore

    state = apply_corrections(StateStore(CONFIG).load_state_features({feature}, include_sync_users=True) or {}, {feature})
    providers = state.get("providers") if isinstance(state, Mapping) else None
    node = next((value for key, value in (providers or {}).items() if str(key).upper() == provider), None)
    if not isinstance(node, Mapping):
        return {}
    if instance != "default":
        node = next((value for key, value in (node.get("instances") or {}).items() if normalize_instance_id(key) == instance), None)
        if not isinstance(node, Mapping):
            return {}
    items = _map(_map(node.get(feature)).get("baseline")).get("items")
    return dict(items) if isinstance(items, Mapping) else {}


def records(provider: str, instance: str, feature: str, original: Mapping[str, Any], items: Mapping[str, Any] | None = None) -> list[tuple[str, dict[str, Any]]]:
    wanted = _plain_keys(original)
    if not wanted:
        return []
    kind = _group_kind(original)
    return [
        (str(key), dict(item))
        for key, item in (_provider_items(provider, instance, feature) if items is None else items).items()
        if isinstance(item, Mapping) and _group_kind(item) == kind and wanted & _plain_keys(item)
    ]


def _check(cfg: Mapping[str, Any], request: Any, provider: str, instance: str, feature: str) -> None:
    from api.editorAPI import _require_instance_scope

    if feature not in FEATURES:
        raise HTTPException(400, "Unknown feature")
    _require_instance_scope(dict(cfg), request, provider, instance)


def _int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def tracker_records(request: Any, instance: str, feature: str, original: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    from api.trackerAPI import _store

    _, _, store = _store(instance, request)
    kind = str(original.get("type") or "").lower()
    child = kind in ("episode", "season")
    ids = original.get("show_ids") if child else original.get("ids")
    ids = ids if isinstance(ids, Mapping) else {}
    show = child or kind in ("show", "anime")
    title = str(original.get("series_title") if child else original.get("title") or "")
    rows = store.related(show=show, tmdb=str(ids.get("tmdb") or ""), imdb="" if show else str(ids.get("imdb") or ""), title="" if ids else title, feature=feature)
    out = []
    for _, key, item in rows:
        if not isinstance(item, Mapping) or str(item.get("type") or "").lower() != kind:
            continue
        if child and (_int(item.get("season")) != _int(original.get("season")) or (kind == "episode" and _int(item.get("episode")) != _int(original.get("episode")))):
            continue
        out.append((str(key), dict(item)))
    return out


def _tracker_save(request: Any, instance: str, feature: str, found: list[tuple[str, dict[str, Any]]], corrected: Mapping[str, Any]) -> dict[str, Any] | JSONResponse:
    from api.trackerAPI import tracker_edit_title, tracker_replace

    key, item = found[0]
    same_spot = str(corrected.get("type") or "") == str(item.get("type") or "") and all(
        _int(corrected.get(field)) == _int(item.get(field)) for field in ("season", "episode") if item.get(field) is not None)
    if same_spot:
        result = tracker_edit_title(request, {"provider_instance": instance, "feature": feature, "key": key, "item": dict(corrected)})
    else:
        result = tracker_replace(request, {"provider_instance": instance, "feature": feature, "key": key, "item": dict(corrected)})
    if isinstance(result, JSONResponse):
        return result
    return {"ok": True, "count": int((result or {}).get("count") or len(found)), "applied": True}


def locate(cfg: Mapping[str, Any], request: Any, provider: str, instance: str, feature: str, original: Mapping[str, Any]) -> dict[str, Any]:
    _check(cfg, request, provider, instance, feature)
    found = tracker_records(request, instance, feature, original) if provider == "CROSSWATCH" else records(provider, instance, feature, original)
    if not found:
        raise HTTPException(404, "not_found")
    found.sort(key=lambda row: str(row[1].get("watched_at") or ""), reverse=True)
    key, item = found[0]
    return {"ok": True, "key": key, "item": item, "count": len(found), "pairs": _pairs(cfg, request, provider, instance, feature)}


def _pairs(cfg: Mapping[str, Any], request: Any, provider: str, instance: str, feature: str) -> list[dict[str, Any]]:
    from services.editor_mapping import mapping_pairs

    if provider == "CROSSWATCH":
        return []
    return [{"id": str(pair["id"]), "name": str(pair.get("name") or ""),
             "source": {"provider": str(pair.get("source") or "").upper(), "instance": normalize_instance_id(pair.get("source_instance"))},
             "target": {"provider": str(pair.get("target") or "").upper(), "instance": normalize_instance_id(pair.get("target_instance"))}}
            for pair in mapping_pairs(dict(cfg), request, provider, instance, feature)]


def _corrections(provider: str, instance: str, feature: str, original: Mapping[str, Any], corrected: Mapping[str, Any], items: Mapping[str, Any] | None = None) -> tuple[dict[str, Any], list[str], dict[str, Any], int]:
    from api.editorAPI import _editor_item_key
    from api.interactiveSyncAPI import prepare_mapping
    from services.saved_mappings import mapping_details

    found = records(provider, instance, feature, original, items)
    if not found:
        raise HTTPException(404, "not_found")
    adds: dict[str, Any] = {}
    blocks: list[str] = []
    mappings: dict[str, Any] = {}
    now = int(time.time())
    found.sort(key=lambda row: str(row[1].get("watched_at") or ""))
    for key, item in found:
        new_key, new_item, new_blocks = prepare_mapping({"key": key, "item": item}, dict(corrected))
        if feature == "history" and is_history_event_key(key):
            new_key = _editor_item_key("history", f"{new_key}@{key.split('@', 1)[1]}", new_item)
        adds[new_key] = new_item
        blocks.extend(block for block in new_blocks if block not in blocks)
        mappings[new_key] = dict(original_key=key, original=mapping_details(item), saved_at=now, origin="hub")
    return adds, blocks, mappings, len(found)


def save(cfg: Mapping[str, Any], request: Any, provider: str, instance: str, feature: str, original: Mapping[str, Any], corrected: Mapping[str, Any], pair_id: str = "") -> dict[str, Any] | JSONResponse:
    from api.editorAPI import _save_policy_manual_batch
    from services.editor_mapping import require_mapping_pair

    _check(cfg, request, provider, instance, feature)
    if pair_id and provider != "CROSSWATCH":
        require_mapping_pair(dict(cfg), request, pair_id, provider, instance, feature)
    else:
        pair_id = ""
    if provider == "CROSSWATCH":
        found = tracker_records(request, instance, feature, original)
        if not found:
            raise HTTPException(404, "not_found")
        return _tracker_save(request, instance, feature, found, corrected)
    adds, blocks, mappings, count = _corrections(provider, instance, feature, original, corrected)
    _save_policy_manual_batch([(feature, provider, adds, blocks, instance)], mappings={(feature, provider, instance): mappings}, pair_id=pair_id)
    return {"ok": True, "count": count, "applied": True}


def save_for_target(cfg: Mapping[str, Any], request: Any, provider: str, instance: str, feature: str, changes: Sequence[tuple[Mapping[str, Any], Mapping[str, Any]]]) -> dict[str, Any]:
    from api.editorAPI import _save_policy_manual_batch
    from services.editor_mapping import mapping_pairs

    _check(cfg, request, provider, instance, feature)
    here = (provider, instance)
    saved: list[str] = []
    loaded: dict[tuple[str, str], dict[str, Any]] = {}
    for pair in mapping_pairs(dict(cfg), request, provider, instance, feature):
        if pair.get("enabled") is False:
            continue
        source = (str(pair.get("source") or "").upper(), normalize_instance_id(pair.get("source_instance")))
        target = (str(pair.get("target") or "").upper(), normalize_instance_id(pair.get("target_instance")))
        two_way = "two" in str(pair.get("mode") or "").lower()
        other = source if target == here else target if two_way and source == here else None
        if not other or other == here or other[0] == "CROSSWATCH":
            continue
        if other not in loaded:
            loaded[other] = _provider_items(other[0], other[1], feature)
        adds: dict[str, Any] = {}
        blocks: list[str] = []
        mappings: dict[str, Any] = {}
        for original, corrected in changes:
            try:
                more_adds, more_blocks, more_mappings, _count = _corrections(other[0], other[1], feature, original, corrected, loaded[other])
            except HTTPException as error:
                if error.status_code in (400, 404):
                    continue
                raise
            adds.update(more_adds)
            blocks.extend(block for block in more_blocks if block not in blocks)
            mappings.update(more_mappings)
        if adds:
            _save_policy_manual_batch([(feature, other[0], adds, blocks, other[1])], mappings={(feature, other[0], other[1]): mappings}, pair_id=str(pair["id"]))
            saved.append(str(pair.get("name") or f"{source[0]} → {target[0]}"))
    return {"ok": True, "pairs": saved}
