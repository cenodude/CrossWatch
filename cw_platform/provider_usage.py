# cw_platform/provider_usage.py
# CrossWatch - Central usage detection for provider profiles referenced by sync, scrobbling, scheduling and playlists.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from cw_platform.modules_registry import provider_display_label
from cw_platform.provider_instances import get_instance_block, list_instance_ids, normalize_instance_id, provider_key, split_sync_user_id
from cw_platform.value_coercion import coerce_bool

__all__ = [
    "find_provider_usage",
    "find_pair_schedule_usage",
    "pair_conflict_payload",
    "provider_in_use",
    "usage_conflict_payload",
    "describe_usage",
    "webhook_source_enabled",
    "provider_label",
    "WEBHOOK_SOURCE_PROVIDERS",
]

WEBHOOK_SOURCE_PROVIDERS: tuple[str, ...] = ("plex", "jellyfin", "emby")

def _dict(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _sync_user_label(provider: str, instance: str) -> str:
    ref = split_sync_user_id(instance)
    if ref is None:
        return ""
    try:
        from cw_platform.config_base import load_config

        username = str(get_instance_block(load_config() or {}, provider_key(provider), instance).get("username") or "").strip()
    except Exception:
        username = ""
    return f"{_label(provider, ref[0])} · {username or ref[1]}"


def _label(provider: str, instance: str) -> str:
    key = provider_key(provider)
    name = provider_display_label(key)
    inst = normalize_instance_id(instance)
    if inst == "default":
        return name
    return _sync_user_label(key, inst) or f"{name} {inst}"


def provider_label(provider: str, instance: Any = "default") -> str:
    return _label(provider, instance)


def _raw_routes(cfg: Mapping[str, Any]) -> list[Any]:
    routes = _dict(_dict(_dict(cfg).get("scrobble")).get("watch")).get("routes")
    return list(routes) if isinstance(routes, list) else []


def _watcher_usage(cfg: Mapping[str, Any], provider: str, instance: str) -> list[dict[str, Any]]:
    from providers.scrobble.routes import normalize_route

    out: list[dict[str, Any]] = []
    for index, raw in enumerate(_raw_routes(cfg)):
        if not isinstance(raw, dict):
            continue
        route = normalize_route(raw, f"R{index + 1}")
        route_id = str(route.get("id") or "").strip()
        enabled = bool(route.get("enabled"))
        for role, prov_field, inst_field in (
            ("provider", "provider", "provider_instance"),
            ("sink", "sink", "sink_instance"),
        ):
            if provider_key(str(route.get(prov_field) or "")) != provider:
                continue
            if normalize_instance_id(route.get(inst_field)) != instance:
                continue
            out.append(
                {
                    "feature": "watcher",
                    "role": role,
                    "route_id": route_id,
                    "enabled": enabled,
                    "label": f"Watcher route {route_id}" if route_id else "Watcher route",
                }
            )
    return out


def webhook_source_enabled(cfg: Mapping[str, Any], provider: str, instance: Any = "default") -> bool:
    prov = provider_key(provider)
    inst = normalize_instance_id(instance)
    wh = _dict(_dict(_dict(cfg).get("scrobble")).get("webhook"))

    profile_node = _dict(_dict(_dict(wh.get("profiles")).get(prov)).get(inst))
    if "enabled" in profile_node:
        return coerce_bool(profile_node.get("enabled"))

    if inst == "default":
        provider_node = _dict(_dict(wh.get("providers")).get(prov))
        if "enabled" in provider_node:
            return coerce_bool(provider_node.get("enabled"))

    return True


def _enabled_webhook_sources(cfg: Mapping[str, Any]) -> list[tuple[str, str]]:
    from providers.scrobble.sources import scrobble_sources

    if not scrobble_sources(cfg).get("webhook"):
        return []

    out: list[tuple[str, str]] = []
    for prov in WEBHOOK_SOURCE_PROVIDERS:
        try:
            instances = list_instance_ids(cfg, prov)
        except Exception:
            instances = ["default"]
        for raw_inst in instances:
            inst = normalize_instance_id(raw_inst)
            if webhook_source_enabled(cfg, prov, inst):
                out.append((prov, inst))
    return out


def _webhook_usage(cfg: Mapping[str, Any], provider: str, instance: str) -> list[dict[str, Any]]:
    from providers.scrobble.routes import ROUTE_SINKS
    from providers.webhooks.config import webhook_settings, webhook_sink_instance, webhook_sinks

    out: list[dict[str, Any]] = []
    for source_prov, source_inst in _enabled_webhook_sources(cfg):
        if source_prov == provider and source_inst == instance:
            out.append(
                {
                    "feature": "webhook",
                    "role": "provider",
                    "provider": source_prov,
                    "instance": source_inst,
                    "enabled": True,
                    "label": f"{_label(source_prov, source_inst)} webhook",
                }
            )
            continue

        if provider not in ROUTE_SINKS:
            continue

        settings = webhook_settings(cfg, source_prov, source_inst)
        for sink in webhook_sinks(cfg, source_prov, source_inst):
            if provider_key(sink) != provider:
                continue
            if normalize_instance_id(webhook_sink_instance(settings, sink)) != instance:
                continue
            out.append(
                {
                    "feature": "webhook",
                    "role": "sink",
                    "provider": source_prov,
                    "instance": source_inst,
                    "sink": provider,
                    "sink_instance": instance,
                    "enabled": True,
                    "label": f"{_label(source_prov, source_inst)} webhook",
                }
            )
    return out


def _pair_id(pair: Mapping[str, Any], index: int) -> str:
    raw = str(pair.get("id") or pair.get("pair_id") or pair.get("name") or "").strip()
    return raw or f"pair-{index + 1}"


def _pair_usage(cfg: Mapping[str, Any], provider: str, instance: str) -> list[dict[str, Any]]:
    pairs = cfg.get("pairs")
    if not isinstance(pairs, list):
        return []

    out: list[dict[str, Any]] = []
    for index, pair_raw in enumerate(pairs):
        if not isinstance(pair_raw, Mapping):
            continue
        pair = dict(pair_raw)
        pair_id = _pair_id(pair, index)
        enabled = coerce_bool(pair.get("enabled", True))
        for role, prov_field, inst_fields in (
            ("source", "source", ("source_instance", "src_instance")),
            ("target", "target", ("target_instance", "dst_instance")),
        ):
            if provider_key(str(pair.get(prov_field) or "")) != provider:
                continue
            raw_inst = next((pair.get(field) for field in inst_fields if field in pair), None)
            if normalize_instance_id(raw_inst) != instance:
                continue
            out.append(
                {
                    "feature": "sync_pair",
                    "role": role,
                    "pair_id": pair_id,
                    "enabled": enabled,
                    "label": f"Sync pair {pair_id}",
                }
            )
    return out


def _capture_usage(cfg: Mapping[str, Any], provider: str, instance: str) -> list[dict[str, Any]]:
    advanced = _dict(_dict(cfg.get("scheduling")).get("advanced"))
    jobs = advanced.get("capture_jobs") or advanced.get("captureJobs")
    if not isinstance(jobs, list):
        return []

    plan_enabled = coerce_bool(advanced.get("enabled"))
    out: list[dict[str, Any]] = []
    for index, job in enumerate(jobs):
        if not isinstance(job, Mapping) or provider_key(str(job.get("provider") or "")) != provider:
            continue
        if normalize_instance_id(job.get("instance") or job.get("instance_id") or job.get("profile")) != instance:
            continue
        out.append(
            {
                "feature": "capture",
                "role": "source",
                "job_id": str(job.get("id") or "").strip(),
                "number": index + 1,
                "enabled": plan_enabled and coerce_bool(job.get("active"), True),
                "label": f"Capture schedule {index + 1}",
            }
        )
    return out


def _playlist_usage(cfg: Mapping[str, Any], provider: str, instance: str) -> list[dict[str, Any]]:
    endpoints = _dict(cfg.get("playlists")).get("endpoints")
    if not isinstance(endpoints, list):
        return []

    names = [
        str(ep.get("name") or ep.get("playlist_name") or ep.get("id") or "").strip()
        for ep in endpoints
        if isinstance(ep, Mapping)
        and provider_key(str(ep.get("provider") or "")) == provider
        and normalize_instance_id(ep.get("instance")) == instance
    ]
    if not names:
        return []
    return [
        {
            "feature": "playlist",
            "role": "endpoint",
            "count": len(names),
            "name": names[0] if len(names) == 1 else "",
            "enabled": True,
            "label": "Playlist endpoint" if len(names) == 1 else f"{len(names)} playlist endpoints",
        }
    ]


def find_provider_usage(
    cfg: dict[str, Any],
    provider: str,
    instance_id: str = "default",
) -> list[dict[str, Any]]:
    prov = provider_key(provider)
    if not prov:
        return []
    inst = normalize_instance_id(instance_id)
    cfg_map = cfg if isinstance(cfg, Mapping) else {}

    usages: list[dict[str, Any]] = []
    usages.extend(_pair_usage(cfg_map, prov, inst))
    usages.extend(_watcher_usage(cfg_map, prov, inst))
    usages.extend(_webhook_usage(cfg_map, prov, inst))
    usages.extend(_capture_usage(cfg_map, prov, inst))
    usages.extend(_playlist_usage(cfg_map, prov, inst))
    return usages


def find_pair_schedule_usage(cfg: Mapping[str, Any], pair_id: Any) -> list[dict[str, Any]]:
    wanted = str(pair_id or "").strip()
    advanced = _dict(_dict(_dict(cfg).get("scheduling")).get("advanced"))
    if not wanted or not advanced:
        return []
    plan_enabled = coerce_bool(advanced.get("enabled"))
    out: list[dict[str, Any]] = []

    def rows(*keys: str) -> list[tuple[int, dict[str, Any]]]:
        raw = next((advanced[key] for key in keys if advanced.get(key)), [])
        return [(index + 1, dict(row)) for index, row in enumerate(raw) if isinstance(row, Mapping)] if isinstance(raw, list) else []

    def add(kind: str, number: int, active: bool, label: str) -> None:
        out.append({"feature": kind, "number": number, "enabled": plan_enabled and active, "label": f"{label} {number}"})

    for number, job in rows("jobs"):
        if str(job.get("pair_id") or "").strip() == wanted:
            add("timed_step", number, coerce_bool(job.get("active"), True), "Timed step")
    for number, workflow in rows("workflows"):
        steps = workflow.get("steps")
        used = [step for step in steps if isinstance(step, Mapping) and str(step.get("pair_id") or "").strip() == wanted] if isinstance(steps, list) else []
        if used:
            active = coerce_bool(workflow.get("active"), True) and any(coerce_bool(step.get("active"), True) for step in used)
            add("workflow", number, active, "Workflow")
    for number, rule in rows("event_rules", "eventRules"):
        action = _dict(rule.get("action"))
        if str(action.get("pair_id") or action.get("pairId") or rule.get("pair_id") or "").strip() == wanted:
            add("event_trigger", number, coerce_bool(rule.get("active"), True), "Event trigger")
    return out


def pair_conflict_payload(pair_id: Any, usages: list[dict[str, Any]]) -> dict[str, Any]:
    details = ", ".join(f"{u['label']}{'' if u.get('enabled') else ' (disabled)'}" for u in usages)
    return {
        "ok": False,
        "error": "pair_in_use",
        "pair_id": str(pair_id or ""),
        "usages": usages,
        "message": f"Cannot delete this pair because the scheduler uses it: {details}. Remove it from the advanced scheduler first.",
    }


def provider_in_use(cfg: dict[str, Any], provider: str, instance_id: str = "default") -> bool:
    return bool(find_provider_usage(cfg, provider, instance_id))


def describe_usage(usage: Mapping[str, Any]) -> str:
    feature = str(usage.get("feature") or "").strip().lower()
    role = str(usage.get("role") or "").strip().lower()
    if feature == "sync_pair":
        pair_id = str(usage.get("pair_id") or "").strip()
        where = f"Sync pair {pair_id}" if pair_id else "a sync pair"
        side = "source" if role == "source" else "target"
        state = "" if usage.get("enabled") else " (disabled)"
        return f"{where} ({side}){state}"
    if feature == "watcher":
        route_id = str(usage.get("route_id") or "").strip()
        where = f"Watcher route {route_id}" if route_id else "a Watcher route"
        side = "source" if role == "provider" else "sink"
        state = "" if usage.get("enabled") else " (disabled)"
        return f"{where} ({side}){state}"
    if feature == "webhook":
        source = _label(str(usage.get("provider") or ""), str(usage.get("instance") or "default"))
        if role == "sink":
            return f"{source} webhook (destination)"
        return f"{source} webhook (source)"
    if feature == "capture":
        state = "" if usage.get("enabled") else " (disabled)"
        return f"{usage.get('label') or 'a capture schedule'}{state}"
    if feature == "playlist":
        name = str(usage.get("name") or "").strip()
        return f"Playlist endpoint {name}" if name else str(usage.get("label") or "a playlist endpoint")
    return str(usage.get("label") or "an unknown configuration")


def usage_conflict_payload(
    provider: str,
    instance_id: str,
    usages: list[dict[str, Any]],
) -> dict[str, Any]:
    prov = provider_key(provider)
    inst = normalize_instance_id(instance_id)
    details = [describe_usage(u) for u in usages]
    subject = _label(prov, inst)
    message = (
        f"Cannot delete {subject} because it is used by {', '.join(details)}. "
        "Remove this instance from Sync pairs, Watcher, Webhooks, Scheduler, or Playlists first."
        if details
        else f"Cannot delete {subject}."
    )
    return {
        "ok": False,
        "error": "provider_in_use",
        "provider": prov,
        "instance": inst,
        "usages": usages,
        "message": message,
    }
