# /services/hub_accounts.py
# CrossWatch - Accounts each Hub tab includes
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.provider_instances import get_provider_block, list_instance_ids, normalize_instance_id, provider_display_key, sanitize_instance_label

FEATURES = ("history", "ratings", "watchlist", "collection")
_NONE = {"__NONE__": ["__NONE__"]}


def _ref(provider: Any, instance: Any) -> tuple[str, str]:
    return provider_display_key(provider), normalize_instance_id(instance)


def excluded(cfg: Mapping[str, Any], feature: str) -> set[tuple[str, str]]:
    hub = cfg.get("hub")
    table = hub.get("excluded") if isinstance(hub, Mapping) else None
    raw = table.get(feature) if isinstance(table, Mapping) else None
    out: set[tuple[str, str]] = set()
    for value in raw if isinstance(raw, list) else []:
        provider, _, instance = str(value or "").partition(":")
        if provider.strip():
            out.add(_ref(provider, instance or "default"))
    return out


def signature(cfg: Mapping[str, Any], feature: str) -> tuple[str, ...]:
    return tuple(sorted(f"{provider}:{instance}" for provider, instance in excluded(cfg, feature)))


def _state_refs(state: Any, feature: str) -> set[tuple[str, str]]:
    providers = state.get("providers") if isinstance(state, Mapping) else None
    out: set[tuple[str, str]] = set()
    for provider, node in (providers or {}).items() if isinstance(providers, Mapping) else ():
        if not isinstance(node, Mapping):
            continue
        if _has_items(node, feature):
            out.add(_ref(provider, "default"))
        instances = node.get("instances")
        for instance, sub in (instances or {}).items() if isinstance(instances, Mapping) else ():
            if isinstance(sub, Mapping) and _has_items(sub, feature):
                out.add(_ref(provider, instance))
    return out


def _has_items(node: Mapping[str, Any], feature: str) -> bool:
    block = node.get(feature)
    baseline = block.get("baseline") if isinstance(block, Mapping) else None
    items = baseline.get("items") if isinstance(baseline, Mapping) else None
    return isinstance(items, Mapping) and bool(items)


def _configured(cfg: Mapping[str, Any]) -> set[tuple[str, str]]:
    from cw_platform.modules_registry import provider_names

    out: set[tuple[str, str]] = set()
    for provider in provider_names():
        for instance in list_instance_ids(cfg, provider) or ["default"]:
            out.add(_ref(provider, instance))
    return out


def _allowed(user_filter: Mapping[str, Any] | None) -> set[tuple[str, str]] | None:
    if not isinstance(user_filter, Mapping) or not user_filter:
        return None
    out: set[tuple[str, str]] = set()
    for provider, instances in user_filter.items():
        for instance in instances if isinstance(instances, (list, tuple, set)) else [instances]:
            out.add(_ref(provider, instance))
    return out


def scope(cfg: Mapping[str, Any], user_filter: Mapping[str, Any] | None, feature: str, state: Any = None) -> Any:
    gone = excluded(cfg, feature)
    if not gone:
        return user_filter
    allowed = _allowed(user_filter)
    refs = allowed if allowed is not None else _configured(cfg) | _state_refs(state, feature)
    kept: dict[str, list[str]] = {}
    for provider, instance in sorted(refs - gone):
        kept.setdefault(provider, []).append(instance)
    return kept or dict(_NONE)


def accounts(cfg: Mapping[str, Any], user_filter: Mapping[str, Any] | None, feature: str, state: Any, extra: Iterable[tuple[str, str]] = ()) -> list[dict[str, Any]]:
    gone = excluded(cfg, feature)
    refs = _state_refs(state, feature) | set(extra)
    allowed = _allowed(user_filter)
    if allowed is not None:
        refs &= allowed
    rows = []
    for provider, instance in sorted(refs):
        label = sanitize_instance_label((get_provider_block(cfg, provider.lower(), instance) or {}).get("label")) if instance != "default" else ""
        rows.append({"provider": provider, "instance": instance, "label": label or instance, "included": (provider, instance) not in gone})
    return rows


def save(cfg: dict[str, Any], user_filter: Mapping[str, Any] | None, feature: str, visible: Iterable[tuple[str, str]], wanted: Iterable[Any]) -> None:
    shown = {_ref(provider, instance) for provider, instance in visible}
    allowed = _allowed(user_filter)
    if allowed is not None:
        shown &= allowed
    keep = excluded(cfg, feature) - shown
    for value in wanted:
        provider, _, instance = str(value or "").partition(":")
        ref = _ref(provider, instance or "default")
        if ref in shown:
            keep.add(ref)
    hub = cfg.setdefault("hub", {})
    if not isinstance(hub, dict):
        hub = cfg["hub"] = {}
    table = hub.setdefault("excluded", {})
    if not isinstance(table, dict):
        table = hub["excluded"] = {}
    if keep:
        table[feature] = sorted(f"{provider}:{instance}" for provider, instance in keep)
    else:
        table.pop(feature, None)
