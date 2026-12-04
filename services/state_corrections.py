# /services/state_corrections.py
# CrossWatch - Saved corrections applied to stored provider data
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.orchestrator._pairs_utils import filter_manual_block, manual_policy, merge_manual_adds
from cw_platform.provider_instances import normalize_instance_id


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _nodes(provider_node: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    out: list[tuple[str, dict[str, Any]]] = [("default", provider_node)] if isinstance(provider_node, dict) else []
    instances = provider_node.get("instances") if isinstance(provider_node, Mapping) else None
    if isinstance(instances, Mapping):
        out.extend((str(key), node) for key, node in instances.items() if isinstance(node, dict) and normalize_instance_id(key) != "default")
    return out


def _corrected(items: Mapping[str, Any], adds: Mapping[str, Any], blocks: set[str]) -> dict[str, Any]:
    merged = merge_manual_adds(dict(items), adds)
    if not blocks:
        return merged
    return {
        key: item for key, item in merged.items()
        if key in adds or (str(key).lower() not in blocks and (not isinstance(item, Mapping) or filter_manual_block([dict(item)], blocks)))
    }


def apply_corrections(state: Any, features: Iterable[str]) -> Any:
    providers = state.get("providers") if isinstance(state, dict) else None
    if not isinstance(providers, dict):
        return state
    wanted = [str(feature).strip().lower() for feature in features if str(feature).strip()]
    out = {**state, "providers": {}}
    for provider, provider_node in providers.items():
        if not isinstance(provider_node, dict):
            out["providers"][provider] = provider_node
            continue
        copied = dict(provider_node)
        if isinstance(provider_node.get("instances"), Mapping):
            copied["instances"] = dict(provider_node["instances"])
        for instance, node in _nodes(provider_node):
            target = copied if instance == "default" else dict(node)
            changed = False
            for feature in wanted:
                adds, blocks = manual_policy(state, str(provider), feature, instance)
                if not adds and not blocks:
                    continue
                feature_node = _map(node.get(feature))
                baseline = _map(feature_node.get("baseline"))
                items = _map(baseline.get("items"))
                if not items:
                    continue
                target[feature] = {**feature_node, "baseline": {**baseline, "items": _corrected(items, adds, blocks)}}
                changed = True
            if changed and instance != "default":
                copied["instances"][instance] = target
        out["providers"][provider] = copied
    return out
