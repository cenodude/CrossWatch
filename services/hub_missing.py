# /services/hub_missing.py
# CrossWatch - Which missing titles each Hub tab counts per account
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from cw_platform.provider_instances import normalize_instance_id, provider_display_key

FEATURES = ("history", "ratings", "watchlist")
SERVERS = frozenset({"PLEX", "EMBY", "JELLYFIN", "KODI", "SILO", "TOFA"})
Endpoint = tuple[str, str]


def _ref(provider: Any, instance: Any) -> Endpoint:
    return provider_display_key(provider), normalize_instance_id(instance)


def default(provider: Any) -> bool:
    return provider_display_key(provider) not in SERVERS


def _choices(cfg: Mapping[str, Any], feature: str) -> dict[Endpoint, bool]:
    hub = cfg.get("hub")
    table = hub.get("count_missing") if isinstance(hub, Mapping) else None
    raw = table.get(feature) if isinstance(table, Mapping) else None
    out: dict[Endpoint, bool] = {}
    for value, on in raw.items() if isinstance(raw, Mapping) else ():
        provider, _, instance = str(value or "").partition(":")
        if provider.strip() and isinstance(on, bool):
            out[_ref(provider, instance or "default")] = on
    return out


def counts_all(cfg: Mapping[str, Any], feature: str, provider: Any, instance: Any) -> bool:
    if feature not in FEATURES:
        return True
    return _choices(cfg, feature).get(_ref(provider, instance), default(provider))


def save(cfg: dict[str, Any], feature: str, visible: Iterable[tuple[str, str]], wanted: Iterable[Any]) -> None:
    if feature not in FEATURES:
        return
    shown = {_ref(provider, instance) for provider, instance in visible}
    on: set[Endpoint] = set()
    for value in wanted:
        provider, _, instance = str(value or "").partition(":")
        ref = _ref(provider, instance or "default")
        if ref in shown:
            on.add(ref)
    choices = {ref: value for ref, value in _choices(cfg, feature).items() if ref not in shown}
    for ref in shown:
        if (ref in on) != default(ref[0]):
            choices[ref] = ref in on
    hub = cfg.setdefault("hub", {})
    if not isinstance(hub, dict):
        hub = cfg["hub"] = {}
    table = hub.setdefault("count_missing", {})
    if not isinstance(table, dict):
        table = hub["count_missing"] = {}
    if choices:
        table[feature] = {f"{provider}:{instance}": value for (provider, instance), value in sorted(choices.items())}
    else:
        table.pop(feature, None)


def _routes(cfg: Mapping[str, Any], feature: str) -> list[tuple[str, tuple[Endpoint, ...]]]:
    from cw_platform.orchestrator._pairs import _feature_list_for_pair, expand_sync_user_pairs
    from cw_platform.pair_scope import pair_feature_scope
    from cw_platform.value_coercion import coerce_bool

    pairs = [pair for pair in expand_sync_user_pairs(cfg) if coerce_bool(pair.get("enabled", True), True)]
    out: list[tuple[str, tuple[Endpoint, ...]]] = []
    for index, pair in enumerate(pairs, 1):
        if feature not in _feature_list_for_pair(pair):
            continue
        src = _ref(pair.get("source"), pair.get("source_instance"))
        dst = _ref(pair.get("target"), pair.get("target_instance"))
        if src == dst:
            continue
        two_way = str(pair.get("mode") or "one-way").lower().strip() == "two-way"
        out.append((pair_feature_scope(cfg, pair, feature, index), (dst, src) if two_way else (dst,)))
    return out


def signature(cfg: Mapping[str, Any], feature: str, base: str | Path) -> tuple[Any, ...]:
    if feature not in FEATURES:
        return ()
    from cw_platform.local_db import pair_skips

    try:
        routes = _routes(cfg, feature)
    except Exception:
        routes = []
    choices = tuple(sorted(f"{provider}:{instance}={value}" for (provider, instance), value in _choices(cfg, feature).items()))
    scopes = tuple(sorted({scope for scope, _ in routes}))
    try:
        stamp = pair_skips.stamp(base, scopes)
    except Exception:
        stamp = (0, 0)
    return choices, scopes, stamp


def rules(cfg: Mapping[str, Any], feature: str, endpoints: Iterable[Endpoint], base: str | Path) -> dict[Endpoint, frozenset[str] | None]:
    limited = [_ref(provider, instance) for provider, instance in endpoints if not counts_all(cfg, feature, provider, instance)]
    if not limited:
        return {}
    from cw_platform.orchestrator._pair_skips import endpoint_token, load_library_absent

    try:
        routes = _routes(cfg, feature)
    except Exception:
        return {}
    written = {endpoint for _, ends in routes for endpoint in ends}
    scopes = [(scope, feature) for scope, ends in routes if any(endpoint in limited for endpoint in ends)]
    try:
        absent = load_library_absent(base, scopes) if scopes else {}
    except Exception:
        absent = {}
    out: dict[Endpoint, frozenset[str] | None] = {}
    for endpoint in limited:
        if endpoint not in written:
            out[endpoint] = None
        elif absent.get(endpoint_token(*endpoint)):
            out[endpoint] = frozenset(absent[endpoint_token(*endpoint)])
    return out
