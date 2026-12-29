# cw_platform/playlists_runner.py
# CrossWatch - Playlist endpoints, mapping profiles and one-way sync runner
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from _logging import redact_share_tokens

from .config_base import CONFIG_BASE
from .id_map import _norm_type, any_key_overlap, canonical_key, ids_from, typed_keys_for_item, unified_keys_from_ids
from .playlists import (
    BUILTIN_RULESETS,
    BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID,
    PlaylistAuthError,
    PlaylistItem,
    PlaylistResource,
    PlaylistSnapshot,
    PlaylistUnavailableError,
    is_named_playlist_id,
    is_write_only_playlist,
    builtin_rulesets,
    normalize_ruleset,
    resolve_create_privacy,
    supports_playlists,
    validate_ruleset,
)
from .provider_instances import build_provider_config_view, normalize_instance_id
from .run_control import finish_before_cancel
from .interactive_reads import read_once, replaying
from .playlist_exclusions import ListIgnores

MEMBERSHIP_ADD_ONLY = "add_only"
MEMBERSHIP_MANAGED_ONLY = "managed_only"
MEMBERSHIP_MIRROR = "mirror"
_MEMBERSHIP = {MEMBERSHIP_ADD_ONLY, MEMBERSHIP_MANAGED_ONLY, MEMBERSHIP_MIRROR}

ORDER_IGNORE = "ignore"
ORDER_PRESERVE = "preserve"
_ORDER = {ORDER_IGNORE, ORDER_PRESERVE}

ENDPOINT_PREFIX = "EP"
MAPPING_PREFIX = "MAP"
RULESET_PREFIX = "RULE"


class PlaylistRunError(RuntimeError):
    pass


def _state_path() -> Path:
    return Path(CONFIG_BASE()) / ".cw_state" / "playlists_state.json"


def _load_all_state() -> dict[str, Any]:
    p = _state_path()
    try:
        data = json.loads(p.read_text("utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_all_state(data: Mapping[str, Any]) -> None:
    p = _state_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(dict(data), ensure_ascii=False, indent=2, sort_keys=True), "utf-8")
        tmp.replace(p)
    except Exception:
        pass


def next_id(items: Sequence[Mapping[str, Any]], prefix: str) -> str:
    nums: list[int] = []
    for it in items or []:
        raw = str((it or {}).get("id") or "")
        if raw.upper().startswith(f"{prefix}-"):
            tail = raw.split("-", 1)[1]
            if tail.isdigit():
                nums.append(int(tail))
    n = (max(nums) + 1) if nums else 1
    return f"{prefix}-{n:02d}"


def pl_root(cfg: Mapping[str, Any], *, create: bool = False) -> dict[str, Any]:
    root = cfg.get("playlists") if isinstance(cfg, Mapping) else None
    if not isinstance(root, dict):
        if not create or not isinstance(cfg, dict):
            return {"endpoints": [], "mappings": [], "rulesets": []}
        root = {"endpoints": [], "mappings": [], "rulesets": []}
        cfg["playlists"] = root
    if not isinstance(root.get("endpoints"), list):
        root["endpoints"] = []
    if not isinstance(root.get("mappings"), list):
        root["mappings"] = []
    if not isinstance(root.get("rulesets"), list):
        root["rulesets"] = []
    return root


def list_builtin_rulesets() -> list[dict[str, Any]]:
    return builtin_rulesets()


def list_custom_rulesets(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in pl_root(cfg).get("rulesets", []):
        if isinstance(r, Mapping):
            ok, _why, clean = validate_ruleset(r)
            if ok and clean:
                clean["built_in"] = False
                out.append(clean)
    return out


def list_rulesets(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    custom = {r["id"]: r for r in list_custom_rulesets(cfg)}
    out = list_builtin_rulesets()
    out.extend(custom[k] for k in sorted(custom))
    return out


def get_ruleset(cfg: Mapping[str, Any], ruleset_id: Any) -> dict[str, Any] | None:
    rid = str(ruleset_id or "").strip()
    if not rid:
        return None
    if rid in BUILTIN_RULESETS:
        return normalize_ruleset(BUILTIN_RULESETS[rid], built_in=True)
    for r in list_custom_rulesets(cfg):
        if r.get("id") == rid:
            return r
    return None


def list_endpoints(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [dict(e) for e in pl_root(cfg).get("endpoints", []) if isinstance(e, Mapping)]


def get_endpoint(cfg: Mapping[str, Any], endpoint_id: Any) -> dict[str, Any] | None:
    eid = str(endpoint_id or "").strip()
    if not eid:
        return None
    for e in pl_root(cfg).get("endpoints", []):
        if isinstance(e, Mapping) and str(e.get("id") or "") == eid:
            return dict(e)
    return None


def list_mapping_profiles(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [dict(m) for m in pl_root(cfg).get("mappings", []) if isinstance(m, Mapping)]


def get_mapping_profile(cfg: Mapping[str, Any], mapping_id: Any) -> dict[str, Any] | None:
    mid = str(mapping_id or "").strip()
    if not mid:
        return None
    for m in pl_root(cfg).get("mappings", []):
        if isinstance(m, Mapping) and str(m.get("id") or "") == mid:
            return dict(m)
    return None


def _endpoint_view(ep: Mapping[str, Any]) -> dict[str, Any]:
    out = {
        "provider": str(ep.get("provider") or "").strip().upper(),
        "instance": normalize_instance_id(ep.get("instance")),
        "playlist_id": str(ep.get("playlist_id") or "").strip(),
        "playlist_name": ep.get("playlist_name") or ep.get("name"),
        "endpoint_id": str(ep.get("id") or "").strip(),
    }
    pending = ep.get("pending_create")
    if not out["playlist_id"] and isinstance(pending, Mapping) and str(pending.get("name") or "").strip():
        out["pending_create"] = dict(pending)
    return out


def _target_ids(profile: Mapping[str, Any]) -> list[str]:
    raw = profile.get("target_endpoints")
    out: list[str] = []
    if isinstance(raw, list):
        for x in raw:
            s = str((x or {}).get("id") if isinstance(x, Mapping) else x).strip()
            if s and s not in out:
                out.append(s)
    return out


def _norm_membership_val(v: Any) -> str:
    s = str(v or "").strip().lower()
    return s if s in _MEMBERSHIP else MEMBERSHIP_MANAGED_ONLY


def _norm_order_val(v: Any) -> str:
    s = str(v or "").strip().lower()
    return s if s in _ORDER else ORDER_IGNORE


def resolve_mapping(cfg: Mapping[str, Any], profile: Mapping[str, Any]) -> dict[str, Any] | None:
    se = get_endpoint(cfg, profile.get("source_endpoint"))
    target_ids = _target_ids(profile)
    target_eps = [get_endpoint(cfg, tid) for tid in target_ids]
    targets = [e for e in target_eps if e]
    if not se or not targets or len(targets) != len(target_ids):
        return None
    te = targets[0]
    return {
        "id": str(profile.get("id") or "").strip(),
        "name": profile.get("name") or profile.get("id"),
        "source_endpoint": str(profile.get("source_endpoint") or "").strip(),
        "target_endpoints": [str(e.get("id") or "").strip() for e in targets],
        "source": _endpoint_view(se),
        "target": _endpoint_view(te),
        "targets": [_endpoint_view(e) for e in targets],
        "ruleset_id": str(profile.get("ruleset_id") or "").strip(),
        "membership": _norm_membership_val(profile.get("membership")),
        "order": _norm_order_val(profile.get("order")),
        "enabled": bool(profile.get("enabled", True)),
        "allow_mass_delete": bool(profile.get("allow_mass_delete", True)),
    }


def resolve_mapping_by_id(cfg: Mapping[str, Any], mapping_id: Any) -> dict[str, Any] | None:
    profile = get_mapping_profile(cfg, mapping_id)
    return resolve_mapping(cfg, profile) if profile else None


def _pair_id(pair: Mapping[str, Any]) -> str:
    return str(pair.get("id") or pair.get("pair_id") or "").strip() or "pair"


def _pair_providers(pair: Mapping[str, Any]) -> tuple[str, str, str, str]:
    src = str(pair.get("src") or pair.get("source") or "").strip().upper()
    dst = str(pair.get("dst") or pair.get("target") or "").strip().upper()
    src_inst = normalize_instance_id(pair.get("src_instance") or pair.get("source_instance"))
    dst_inst = normalize_instance_id(pair.get("dst_instance") or pair.get("target_instance"))
    return src, src_inst, dst, dst_inst


def _pair_mode(pair: Mapping[str, Any]) -> str:
    return "two-way" if "two" in str(pair.get("mode") or "one-way").strip().lower() else "one-way"


def pair_mapping_ids(pair: Mapping[str, Any]) -> list[str]:
    feats = pair.get("features") if isinstance(pair, Mapping) else None
    pl = feats.get("playlists") if isinstance(feats, Mapping) else None
    ids = pl.get("mappings") if isinstance(pl, Mapping) else None
    out: list[str] = []
    for x in ids or []:
        s = str(x).strip() if not isinstance(x, Mapping) else str(x.get("id") or "").strip()
        if s and s not in out:
            out.append(s)
    return out


def _mapping_targets(mapping: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    raw = mapping.get("targets")
    if not isinstance(raw, list):
        return []
    return [t for t in raw if isinstance(t, Mapping)]


def mapping_compatible_with_pair(resolved: Mapping[str, Any], pair: Mapping[str, Any]) -> bool:
    src, src_inst, dst, dst_inst = _pair_providers(pair)
    s = (resolved["source"]["provider"], resolved["source"]["instance"])
    targets = _mapping_targets(resolved)
    target_pairs = {(str(t.get("provider") or ""), str(t.get("instance") or "")) for t in targets if isinstance(t, Mapping)}
    if _pair_mode(pair) == "two-way":
        return (s == (src, src_inst) and target_pairs == {(dst, dst_inst)}) or (s == (dst, dst_inst) and target_pairs == {(src, src_inst)})
    return s == (src, src_inst) and target_pairs == {(dst, dst_inst)}


def resolve_pair_mappings(cfg: Mapping[str, Any], pair: Mapping[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for mid in pair_mapping_ids(pair):
        resolved = resolve_mapping_by_id(cfg, mid)
        if not resolved or not resolved.get("enabled", True):
            continue
        if not mapping_compatible_with_pair(resolved, pair):
            continue
        out.append(resolved)
    return out


def scope_key(mapping: Mapping[str, Any]) -> str:
    s = mapping.get("source") or {}
    targets = _mapping_targets(mapping)
    target_parts: list[str] = []
    for t in targets:
        target_parts.append("/".join([
            str(t.get("endpoint_id") or ""),
            str(t.get("provider") or ""),
            str(t.get("instance") or ""),
            str(t.get("playlist_id") or ""),
        ]))
    parts = [
        str(mapping.get("id") or ""),
        str(mapping.get("ruleset_id") or ""),
        str(s.get("provider") or ""),
        str(s.get("instance") or ""),
        str(s.get("playlist_id") or ""),
        ",".join(target_parts),
    ]
    return "|".join(parts)


def load_baseline(mapping: Mapping[str, Any]) -> set[str]:
    entry = _load_all_state().get(scope_key(mapping)) or {}
    managed = entry.get("managed") if isinstance(entry, Mapping) else None
    return {str(k) for k in (managed or []) if str(k).strip()}


def _typed_baseline(baseline: set[str], items: Mapping[str, Any]) -> set[str]:
    typed = {f"{key}#show" if key not in items and f"{key}#show" in items else key for key in baseline}
    missing = {key for key in typed if key not in items}
    if not missing:
        return typed
    aliased: dict[str, set[str]] = {}
    for dst_key, item in items.items():
        if not isinstance(item, PlaylistItem):
            continue
        for alias in _kind_aliases(item) & missing:
            aliased.setdefault(alias, set()).add(dst_key)
    return (typed - set(aliased)) | {dst_key for keys in aliased.values() for dst_key in keys}


def known_items(mapping: Mapping[str, Any]) -> list[PlaylistItem]:
    known = _state_entry(mapping).get("known")
    rows = known.get("items") if isinstance(known, Mapping) else None
    return [PlaylistItem(key=str(key), item=dict(row.get("item") or {}), provider_media_id=row.get("id"))
            for key, row in (rows or {}).items() if isinstance(row, Mapping)]


def _shared_ids(cfg: Mapping[str, Any], mapping: Mapping[str, Any]) -> set[str]:
    own = scope_key(mapping)
    target = mapping.get("target") or {}
    place = (str(target.get("provider") or "").upper(), normalize_instance_id(target.get("instance")), str(target.get("playlist_id") or ""))
    out: set[str] = set()
    for profile in list_mapping_profiles(cfg):
        other = resolve_mapping(cfg, profile)
        if not other or not other["enabled"] or scope_key(other) == own:
            continue
        there = other["target"]
        if (str(there.get("provider") or "").upper(), normalize_instance_id(there.get("instance")), str(there.get("playlist_id") or "")) != place:
            continue
        managed = load_baseline(other)
        out |= {str(it.provider_media_id) for it in known_items(other) if it.key in managed and it.provider_media_id}
    return out


def _known_state(items: Mapping[str, PlaylistItem], checkpoint: str | None) -> dict[str, Any]:
    return {"checkpoint": checkpoint, "items": {key: {"item": dict(it.item or {}), "id": it.provider_media_id} for key, it in items.items()}}


def save_baseline(mapping: Mapping[str, Any], managed: set[str], *, meta: Mapping[str, Any] | None = None, known: Mapping[str, Any] | None = None) -> None:
    data = _load_all_state()
    key = scope_key(mapping)
    raw_entry = data.get(key)
    entry = raw_entry if isinstance(raw_entry, dict) else {}
    entry["managed"] = sorted(managed)
    entry["updated_at"] = int(time.time())
    entry["meta"] = dict(meta or {})
    if known is not None:
        entry["known"] = dict(known)
    data[key] = entry
    _save_all_state(data)


def delete_baseline(mapping: Mapping[str, Any]) -> bool:
    data = _load_all_state()
    key = scope_key(mapping)
    if key in data:
        data.pop(key, None)
        _save_all_state(data)
        return True
    return False


def store_result(mapping: Mapping[str, Any], result: Mapping[str, Any]) -> None:
    data = _load_all_state()
    key = scope_key(mapping)
    raw = data.get(key)
    entry: dict[str, Any] = raw if isinstance(raw, dict) else {}
    entry["last_result"] = dict(result)
    data[key] = entry
    _save_all_state(data)


def load_result(mapping: Mapping[str, Any]) -> dict[str, Any] | None:
    entry = _load_all_state().get(scope_key(mapping)) or {}
    res = entry.get("last_result") if isinstance(entry, Mapping) else None
    return dict(res) if isinstance(res, Mapping) else None


def clear_result(mapping: Mapping[str, Any]) -> bool:
    data = _load_all_state()
    key = scope_key(mapping)
    entry = data.get(key)
    if isinstance(entry, dict) and "last_result" in entry:
        entry.pop("last_result", None)
        data[key] = entry
        _save_all_state(data)
        return True
    return False


def prune_baselines(valid_keys: set[str]) -> int:
    data = _load_all_state()
    removed = 0
    for key in list(data.keys()):
        if key not in valid_keys:
            data.pop(key, None)
            removed += 1
    if removed:
        _save_all_state(data)
    return removed


@dataclass
class PlaylistPlan:
    membership: str
    order: str
    source_count: int = 0
    target_count: int = 0
    resolved_count: int = 0
    unresolved_count: int = 0
    additions: list[str] = field(default_factory=list)
    removals: list[str] = field(default_factory=list)
    reorder_count: int = 0
    manual_affected: bool = False
    excluded_count: int = 0
    warnings: list[str] = field(default_factory=list)
    add_items: list[dict[str, Any]] = field(default_factory=list)
    remove_items: list[dict[str, Any]] = field(default_factory=list)
    target_order: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "membership": self.membership,
            "order": self.order,
            "source_count": self.source_count,
            "target_count": self.target_count,
            "resolved_count": self.resolved_count,
            "unresolved_count": self.unresolved_count,
            "additions": list(self.additions),
            "removals": list(self.removals),
            "planned_additions": len(self.additions),
            "planned_removals": len(self.removals),
            "reorder_count": self.reorder_count,
            "manual_affected": self.manual_affected,
            "excluded_count": self.excluded_count,
            "warnings": list(self.warnings),
        }


def _providers() -> dict[str, Any]:
    from .orchestrator._providers import load_sync_providers

    return load_sync_providers()


def _playlist_provider(ops):
    name = getattr(ops, "name", None)
    return name() if callable(name) else getattr(ops, "_name", type(ops).__name__)


def _read_playlist(ops, cfg, playlist_id, instance):
    return read_once(["playlist", _playlist_provider(ops), instance, playlist_id],
                     lambda: ops.get_playlist_snapshot(cfg, playlist_id, instance=instance))


def _read_source_playlist(ops, cfg, playlist_id, instance):
    snap = _read_playlist(ops, cfg, playlist_id, instance)
    if isinstance(snap, PlaylistSnapshot) and (snap.resource.extra or {}).get("absent"):
        raise PlaylistUnavailableError(f"source playlist not found: {snap.resource.name}")
    return snap


def _read_known(ops: Any, cfg: Mapping[str, Any], mapping: Mapping[str, Any], playlist_id: str, instance: str) -> PlaylistSnapshot:
    known = _state_entry(mapping).get("known")
    checkpoint = known.get("checkpoint") if isinstance(known, Mapping) else None
    return read_once(["playlist_known", _playlist_provider(ops), instance, playlist_id, scope_key(mapping)],
                     lambda: ops.check_playlist_items(cfg, playlist_id, known_items(mapping), checkpoint=checkpoint, instance=instance))


def _known_checkpoint(ops: Any, cfg: Mapping[str, Any], playlist_id: str, instance: str) -> str | None:
    try:
        with finish_before_cancel():
            return ops.check_playlist_items(cfg, playlist_id, [], instance=instance).checkpoint
    except Exception:
        return None


def _find_resource(ops: Any, cfg: Mapping[str, Any], instance: str, playlist_id: str):
    try:
        for res in read_once(["playlist_resources", _playlist_provider(ops), instance],
                             lambda: list(ops.list_playlist_resources(cfg, instance=instance) or [])):
            if res.id == playlist_id or res.name == playlist_id:
                return res
    except PlaylistAuthError:
        raise
    except Exception:
        return None
    return None


def _merge_warnings(target: dict[str, Any] | list[str], *sources: Any) -> None:
    warnings = target if isinstance(target, list) else target.setdefault("warnings", [])
    if not isinstance(warnings, list):
        return
    seen = {str(x) for x in warnings}
    for source in sources:
        raw = source
        if isinstance(source, PlaylistResource):
            extra = source.extra or {}
            raw = list(extra.get("warnings") or [])
            if extra.get("remove_warning"):
                raw.append(extra.get("remove_warning"))
        elif isinstance(source, Mapping):
            raw = source.get("warnings") or []
        if isinstance(raw, str):
            values = [raw]
        elif isinstance(raw, Iterable):
            values = list(raw)
        else:
            values = []
        for value in values:
            text = str(value or "").strip()
            if text and text not in seen:
                warnings.append(text)
                seen.add(text)


def _state_entry(mapping: Mapping[str, Any]) -> dict[str, Any]:
    raw = _load_all_state().get(scope_key(mapping))
    return dict(raw) if isinstance(raw, Mapping) else {}


def _save_state_entry(mapping: Mapping[str, Any], entry: Mapping[str, Any]) -> None:
    data = _load_all_state()
    data[scope_key(mapping)] = dict(entry)
    _save_all_state(data)


def _ops_cfg(providers: Mapping[str, Any], cfg: Mapping[str, Any], endpoint: Mapping[str, Any]) -> tuple[Any, dict[str, Any], str, str, str]:
    provider = str(endpoint.get("provider") or "").strip().upper()
    inst = normalize_instance_id(endpoint.get("instance"))
    playlist_id = str(endpoint.get("playlist_id") or "").strip()
    ops = providers.get(provider)
    if not ops or not supports_playlists(ops):
        raise PlaylistRunError(f"provider {provider or '?'} does not support playlists")
    return ops, build_provider_config_view(cfg, provider, inst), inst, provider, playlist_id


def _snapshot_endpoint(providers: Mapping[str, Any], cfg: Mapping[str, Any], endpoint: Mapping[str, Any], *, review_pending: bool = False, read: Callable[..., Any] = _read_playlist) -> tuple[PlaylistSnapshot, Any, Mapping[str, Any], str]:
    ops, view, inst, provider, playlist_id = _ops_cfg(providers, cfg, endpoint)
    if not playlist_id and review_pending and isinstance(endpoint.get("pending_create"), Mapping):
        _find_resource(ops, view, inst, "")
        resource = PlaylistResource(provider=provider, id="pending", instance=inst,
                                    name=str(endpoint["pending_create"].get("name") or "New playlist"), can_add=True)
        return PlaylistSnapshot(resource=resource), ops, view, inst
    if not playlist_id:
        raise PlaylistRunError("playlist id missing")
    snap = read(ops, view, playlist_id, inst)
    if not isinstance(snap, PlaylistSnapshot):
        raise PlaylistRunError(f"{provider} returned an invalid playlist snapshot")
    return snap, ops, view, inst


_CREATE_SEED_LIMIT = 25


def _persist_endpoint_playlist_id(cfg: Mapping[str, Any], endpoint_id: str, playlist_id: str, playlist_name: str) -> bool:
    eid = str(endpoint_id or "").strip()
    if not eid:
        return False

    def _apply(root_cfg: Any) -> bool:
        found = False
        for ep in pl_root(root_cfg, create=True).get("endpoints", []):
            if isinstance(ep, dict) and str(ep.get("id") or "") == eid:
                ep["playlist_id"] = playlist_id
                if playlist_name and not str(ep.get("playlist_name") or "").strip():
                    ep["playlist_name"] = playlist_name
                ep.pop("pending_create", None)
                found = True
        return found

    stored = False
    try:
        from .config_base import update_config

        _unused, stored = update_config(_apply)
    except Exception:
        stored = False
    if isinstance(cfg, dict):
        try:
            stored = _apply(cfg) or stored
        except Exception:
            pass
    return bool(stored)


def _apply_new_playlist_id(mapping: Mapping[str, Any], endpoint_id: str, playlist_id: str, playlist_name: str) -> None:
    views: list[Any] = [mapping.get("source"), mapping.get("target")]
    views.extend(_mapping_targets(mapping))
    for view in views:
        if not isinstance(view, dict):
            continue
        if str(view.get("endpoint_id") or "") != str(endpoint_id):
            continue
        view["playlist_id"] = playlist_id
        if playlist_name and not str(view.get("playlist_name") or "").strip():
            view["playlist_name"] = playlist_name
        view.pop("pending_create", None)


def _materialize_pending(
    providers: Mapping[str, Any],
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    endpoint: Mapping[str, Any],
    source_items: Sequence[PlaylistItem],
    *,
    materialize: bool,
) -> tuple[str, set[str]]:
    pending = endpoint.get("pending_create") if isinstance(endpoint, Mapping) else None
    if not isinstance(pending, Mapping):
        return "", set()
    name = str(pending.get("name") or endpoint.get("playlist_name") or "").strip()
    if not name:
        raise PlaylistRunError("pending target playlist has no name")
    if not materialize:
        raise PlaylistRunError(f"target playlist '{name}' is created on the first run")

    ops, view, inst, provider, _unused = _ops_cfg(providers, cfg, endpoint)
    seed_items = [it for it in (source_items or []) if it.key][:_CREATE_SEED_LIMIT]
    if not seed_items:
        raise PlaylistRunError(f"{provider} cannot create '{name}' from an empty source playlist")

    try:
        privacy = resolve_create_privacy(ops, pending.get("privacy"), pending.get("media_type"))
    except ValueError as e:
        raise PlaylistRunError(f"{provider} {e}") from e
    res = ops.create_playlist(
        view,
        name,
        media_type=pending.get("media_type"),
        items=[dict(it.item or {}) for it in seed_items],
        instance=inst,
        **({"privacy": privacy} if privacy else {}),
    )
    new_id = str(getattr(res, "id", "") or "").strip()
    if not new_id:
        raise PlaylistRunError(f"{provider} did not return an id for the new playlist '{name}'")
    new_name = str(getattr(res, "name", "") or name)
    endpoint_id = str(endpoint.get("endpoint_id") or "")
    _apply_new_playlist_id(mapping, endpoint_id, new_id, new_name)
    if not _persist_endpoint_playlist_id(cfg, endpoint_id, new_id, new_name):
        raise PlaylistRunError(f"created '{name}' but could not store its id on endpoint {endpoint_id or '?'}")
    refused = set((getattr(res, "extra", None) or {}).get("seed_unresolved_keys") or ())
    return new_id, {it.key for it in seed_items if it.key not in refused}


def _without_ignored(ignored: ListIgnores, snapshot: PlaylistSnapshot) -> tuple[PlaylistSnapshot, dict[str, PlaylistItem]]:
    kept: list[PlaylistItem] = []
    left_out: dict[str, PlaylistItem] = {}
    for it in snapshot.items:
        if ignored.rules(it.item):
            if it.key:
                left_out.setdefault(it.key, it)
        else:
            kept.append(it)
    if not left_out:
        return snapshot, left_out
    return PlaylistSnapshot(resource=snapshot.resource, items=kept, checkpoint=snapshot.checkpoint), left_out


def _keeping_places(order: list[str], current: list[str], fixed: Mapping[str, Any]) -> list[str]:
    if not any(key in fixed for key in current):
        return order
    moving = iter(order)
    placed = [key if key in fixed else next(moving, None) for key in current]
    return [key for key in placed if key is not None] + list(moving)


def _ignored_entries(ignored: ListIgnores, adds: Iterable[PlaylistItem], removes: Iterable[PlaylistItem]) -> list[tuple[str, Any, Any]]:
    return [(operation, dict(it.item), ignored.rules.rule_for(it.item)) for operation, items in (("add", adds), ("remove", removes)) for it in items]


def _unique_snapshot_items(snapshot: PlaylistSnapshot) -> tuple[list[PlaylistItem], dict[str, PlaylistItem]]:
    ordered: list[PlaylistItem] = []
    by_key: dict[str, PlaylistItem] = {}
    for it in snapshot.items:
        if not it.key or it.key in by_key:
            continue
        by_key[it.key] = it
        ordered.append(it)
    return ordered, by_key


def _playlist_item_keys(item: PlaylistItem) -> set[str]:
    keys = {str(item.key or "").strip().lower()} if item.key else set()
    media = item.item if isinstance(item.item, Mapping) else {}
    try:
        keys.update(typed_keys_for_item(media))
    except Exception:
        pass
    typ = _norm_type(media.get("type"))
    if typ == "episode":
        keys = {k if "#" in k or "|" in k else f"{k}#episode" for k in keys}
    if typ in ("season", "episode") and isinstance(media.get("show_ids"), Mapping):
        base = canonical_key(media)
        frag = base[base.find("#"):] if "#" in base else ""
        if frag.startswith(("#season:", "#s")):
            keys.update(f"{key}{frag}".lower() for key in unified_keys_from_ids(ids_from({"ids": media.get("show_ids")})))
    return {k for k in keys if k}


_SHARED_ID_KEYS = frozenset({"tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb"})


def _key_groups(key: str) -> set[str]:
    base, _, frag = key.partition("#")
    if base.partition(":")[0] not in _SHARED_ID_KEYS:
        return set()
    if not frag:
        return {"movie"} if base.startswith("tmdb:") else {"movie", "show"}
    if frag == "show":
        return {"show"}
    if frag.startswith("part:"):
        return {"movie"}
    if frag.startswith("season:"):
        return {"season"}
    if frag == "episode" or re.fullmatch(r"s\d+e\d+", frag):
        return {"episode"}
    return set()


def _item_group(item: PlaylistItem) -> str:
    media = item.item if isinstance(item.item, Mapping) else {}
    typ = _norm_type(media.get("type"))
    return "show" if typ == "anime" else typ


def _kind_aliases(item: PlaylistItem) -> set[str]:
    group = _item_group(item)
    return {a for a in _playlist_item_keys(item) if "|" not in a and group in _key_groups(a)}


def _alias_owners(pairs: Iterable[tuple[str, PlaylistItem]]) -> dict[tuple[str, str], str | None]:
    owners: dict[tuple[str, str], str | None] = {}
    for key, item in pairs:
        group = _item_group(item)
        own = str(key).lower()
        for alias in _kind_aliases(item) | ({own} if group in _key_groups(own) else set()):
            owner = owners.get((group, alias), key)
            owners[(group, alias)] = key if owner == key else None
    return owners


def _matching_key(item: PlaylistItem | None, owners: Mapping[tuple[str, str], str | None]) -> str | None:
    if item is None:
        return None
    group = _item_group(item)
    found = {owners[(group, a)] for a in _kind_aliases(item) if (group, a) in owners}
    if len(found) != 1 or None in found:
        return None
    return next(iter(found))


def _keys_in_target(keys: Sequence[str], src_by_key: Mapping[str, PlaylistItem], dst_by_key: Mapping[str, PlaylistItem]) -> list[str]:
    owners: dict[tuple[str, str], str | None] | None = None
    out: list[str] = []
    produced_by: dict[str, str] = {}
    for key in keys:
        found = key
        if key not in dst_by_key and key in src_by_key:
            if owners is None:
                owners = _alias_owners(dst_by_key.items())
            found = _matching_key(src_by_key[key], owners) or key
        if produced_by.setdefault(found, key) != key:
            continue
        out.append(found)
    return out


def _align_targets_to_source(agg: dict[str, Any], source_by_key: Mapping[str, PlaylistItem]) -> None:
    owners = _alias_owners(source_by_key.items())
    current_logical: dict[str, PlaylistItem] = agg["logical"]
    current_physical: dict[str, list[dict[str, Any]]] = agg["physical"]
    rename: dict[str, str] = {}
    for key, item in current_logical.items():
        if key in source_by_key:
            continue
        match = _matching_key(item, owners)
        if match:
            rename[key] = match
    agg["renamed"] = rename
    if not rename:
        return
    logical: dict[str, PlaylistItem] = {}
    physical: dict[str, list[dict[str, Any]]] = {}
    for key, item in current_logical.items():
        logical.setdefault(rename.get(key, key), item)
    for key, locs in current_physical.items():
        physical.setdefault(rename.get(key, key), []).extend(locs)
    listed = {str(row.get("key")) for row in agg["duplicates"]}
    for key in set(rename.values()):
        locs = physical.get(key) or []
        if len(locs) > 1 and key not in listed:
            agg["duplicates"].append({"key": key, "endpoints": [x["endpoint_id"] for x in locs]})
    agg["logical"], agg["physical"] = logical, physical


def _saved_key_translator(source_by_key: Mapping[str, PlaylistItem], physical: Mapping[str, list[dict[str, Any]]],
                          saved: Mapping[str, Mapping[str, Any]]) -> Callable[[str], str]:
    current = set(source_by_key) | set(physical)
    pairs: list[tuple[str, PlaylistItem]] = list(source_by_key.items())
    pairs.extend((key, loc["item"]) for key, locs in physical.items() for loc in locs if isinstance(loc.get("item"), PlaylistItem))
    owners = _alias_owners(pairs)

    def translate(key: str) -> str:
        if key in current:
            return key
        alias = str(key).lower()
        groups = _key_groups(alias)
        row = saved.get(key)
        item = row.get("item") if isinstance(row, Mapping) else None
        typ = _norm_type(item.get("type")) if isinstance(item, Mapping) and item.get("type") else ""
        if typ:
            groups &= {"show" if typ == "anime" else typ}
        elif "#" not in alias and not alias.startswith("imdb:"):
            return key
        found = {owners[(g, alias)] for g in groups if (g, alias) in owners}
        if len(found) != 1 or None in found:
            return key
        return next(iter(found)) or key

    return translate


def _snapshot_key_union(items: Iterable[PlaylistItem]) -> set[str]:
    out: set[str] = set()
    for item in items:
        out.update(_playlist_item_keys(item))
    return out


def _assignment_map(entry: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    raw = entry.get("assignments") if isinstance(entry, Mapping) else None
    return {str(k): dict(v) for k, v in (raw or {}).items() if isinstance(v, Mapping)}


def _aggregate_targets(
    providers: Mapping[str, Any],
    cfg: Mapping[str, Any],
    targets: Sequence[Mapping[str, Any]],
    *,
    review_pending: bool = False,
) -> dict[str, Any]:
    logical: dict[str, PlaylistItem] = {}
    physical: dict[str, list[dict[str, Any]]] = {}
    per_target: dict[str, dict[str, Any]] = {}
    target_ctx: dict[str, dict[str, Any]] = {}
    duplicates: list[dict[str, Any]] = []
    warnings: list[str] = []
    for pos, target in enumerate(targets):
        endpoint_id = str(target.get("endpoint_id") or "").strip()
        snap, ops, view, inst = _snapshot_endpoint(providers, cfg, target, review_pending=review_pending)
        resource = snap.resource
        _merge_warnings(warnings, resource)
        if resource.is_smart:
            raise PlaylistRunError(f"target {endpoint_id} is a smart playlist and cannot be written")
        if not (resource.can_add or resource.can_remove):
            raise PlaylistRunError(f"target {endpoint_id} is read only")
        ordered, by_key = _unique_snapshot_items(snap)
        per_target[endpoint_id] = {
            "endpoint_id": endpoint_id,
            "provider": target.get("provider"),
            "instance": target.get("instance"),
            "playlist_id": target.get("playlist_id"),
            "playlist_name": target.get("playlist_name"),
            "current_count": len(snap.items),
            "logical_count": len(by_key),
            "available_capacity": 0,
            "planned_additions": 0,
            "planned_removals": 0,
        }
        target_ctx[endpoint_id] = {"ops": ops, "cfg": view, "instance": inst, "playlist_id": target.get("playlist_id")}
        for it in ordered:
            loc = {"endpoint_id": endpoint_id, "order": pos, "item": it}
            physical.setdefault(it.key, []).append(loc)
            if it.key not in logical:
                logical[it.key] = it
            else:
                duplicates.append({"key": it.key, "endpoints": [x["endpoint_id"] for x in physical[it.key]]})
    return {"logical": logical, "physical": physical, "per_target": per_target, "target_ctx": target_ctx, "duplicates": duplicates, "warnings": warnings}


def _source_resource_writable(providers: Mapping[str, Any], cfg: Mapping[str, Any], source: Mapping[str, Any]) -> bool:
    ops, view, inst, _provider, playlist_id = _ops_cfg(providers, cfg, source)
    res = _find_resource(ops, view, inst, playlist_id)
    if res is None and is_named_playlist_id(playlist_id):
        res = _read_playlist(ops, view, playlist_id, inst).resource
    return bool(res and not res.is_smart and res.can_add and res.can_remove)


def _ruleset_for_mapping(cfg: Mapping[str, Any], mapping: Mapping[str, Any]) -> dict[str, Any] | None:
    rid = str(mapping.get("ruleset_id") or "").strip()
    return get_ruleset(cfg, rid) if rid else None


def _first_physical_endpoint(physical: Mapping[str, list[dict[str, Any]]], key: str) -> str | None:
    locs = physical.get(key) or []
    if not locs:
        return None
    return str(sorted(locs, key=lambda x: int(x.get("order") or 0))[0].get("endpoint_id") or "") or None


def _plan_ruleset(
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    *,
    providers: Mapping[str, Any] | None = None,
    materialize: bool = False,
    review_pending: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    providers = providers or _providers()
    ruleset = _ruleset_for_mapping(cfg, mapping)
    if not ruleset:
        raise PlaylistRunError("ruleset not found")
    if ruleset["read_mode"] != "aggregate" or ruleset["write_mode"] != "partition":
        raise PlaylistRunError("ruleset mode is not supported by this engine")
    targets = _mapping_targets(mapping)
    if len(targets) < 1:
        raise PlaylistRunError("at least one target endpoint is required")
    if len(targets) > int(ruleset["maximum_targets"]):
        raise PlaylistRunError("too many target endpoints for ruleset")
    endpoint_ids = [str(t.get("endpoint_id") or "").strip() for t in targets if isinstance(t, Mapping)]
    if len(endpoint_ids) != len(set(endpoint_ids)):
        raise PlaylistRunError("duplicate target endpoints are not allowed")
    source = mapping.get("source") or {}
    source_snap, source_ops, source_cfg, source_inst = _snapshot_endpoint(providers, cfg, source, read=_read_source_playlist)
    if ruleset["direction"] == "bidirectional" and not _source_resource_writable(providers, cfg, source):
        raise PlaylistRunError("source endpoint must support add and remove for bidirectional rulesets")
    ignored = ListIgnores(cfg, mapping)
    source_snap, ignored_source = _without_ignored(ignored, source_snap)
    source_items, source_by_key = _unique_snapshot_items(source_snap)
    source_keys = [it.key for it in source_items]
    source_set = set(source_by_key)
    for tgt in targets:
        if isinstance(tgt, Mapping) and tgt.get("pending_create") and not review_pending:
            _materialize_pending(providers, cfg, mapping, tgt, source_items, materialize=materialize)
    agg = _aggregate_targets(providers, cfg, targets, review_pending=review_pending)
    _align_targets_to_source(agg, source_by_key)
    warnings: list[str] = list(agg.get("warnings") or [])
    if ruleset["direction"] == "bidirectional":
        _merge_warnings(warnings, source_snap.resource)
    target_by_key: dict[str, PlaylistItem] = dict(agg["logical"])
    target_set = set(target_by_key)
    physical = agg["physical"]
    entry = _state_entry(mapping)
    saved_assignments = _assignment_map(entry)
    translate = _saved_key_translator(source_by_key, physical, saved_assignments)
    assignments: dict[str, dict[str, Any]] = {}
    for saved_key, row in sorted(saved_assignments.items(), key=lambda kv: translate(kv[0]) != kv[0]):
        assignments.setdefault(translate(saved_key), row)
    initialized = bool(entry.get("last_success"))
    prev_source = {translate(str(k)) for k in ((entry.get("last_success") or {}).get("source_keys") or [])}
    prev_target = {translate(str(k)) for k in ((entry.get("last_success") or {}).get("target_keys") or [])}
    ignored_target = {k: it for k, it in target_by_key.items() if ignored.rules(it.item)}
    known_items = {**{k: v.get("item") for k, v in assignments.items()}, **{k: it.item for k, it in (*source_by_key.items(), *target_by_key.items())}}
    released = {k for k in prev_source | prev_target if ignored.released(known_items.get(k))}
    prev_source, prev_target = prev_source - released, prev_target - released
    managed = {k for k, v in assignments.items() if v.get("managed", True)}
    if not initialized:
        managed = set(source_set)
    add_to_source: set[str] = set()
    remove_from_source: set[str] = set()
    add_to_target: set[str] = set()
    remove_from_target: set[str] = set()
    if initialized:
        add_to_target |= source_set - prev_source
        remove_from_target |= {k for k in (prev_source - source_set) if k in managed}
        add_to_source |= target_set - prev_target
        remove_from_source |= {k for k in (prev_target - target_set) if k in managed}
    else:
        add_to_target |= source_set - target_set
    target_history = set(target_set)
    ignored_removals = {**{k: ignored_target[k] for k in remove_from_target if k in ignored_target},
                        **{k: ignored_source[k] for k in remove_from_source if k in ignored_source}}
    add_to_source -= ignored_target.keys()
    remove_from_source -= ignored_source.keys()
    remove_from_target -= ignored_target.keys()
    target_history -= ignored_target.keys()
    add_to_source -= source_set
    final_source = (source_set | add_to_source) - remove_from_source
    final_managed = (managed | source_set | add_to_source | add_to_target) - remove_from_source - remove_from_target
    per_target = {k: dict(v) for k, v in agg["per_target"].items()}
    capacity = int(ruleset["per_endpoint_capacity"])
    aggregate_capacity = int(ruleset["aggregate_capacity"])
    for eid, row in per_target.items():
        row["available_capacity"] = max(0, capacity - int(row.get("current_count") or 0))
    target_additions: dict[str, list[str]] = {eid: [] for eid in endpoint_ids}
    target_removals: dict[str, list[str]] = {eid: [] for eid in endpoint_ids}
    assignment_target: dict[str, str] = {}
    for key in sorted(final_managed):
        current_eid = _first_physical_endpoint(physical, key)
        previous_eid = str((assignments.get(key) or {}).get("endpoint_id") or "")
        if current_eid:
            assignment_target[key] = current_eid
        elif previous_eid in per_target:
            assignment_target[key] = previous_eid
    for key in sorted(remove_from_target):
        eid = _first_physical_endpoint(physical, key) or str((assignments.get(key) or {}).get("endpoint_id") or "")
        if eid in target_removals:
            target_removals[eid].append(key)
    planned_counts = {eid: int(per_target[eid].get("current_count") or 0) - len(target_removals[eid]) for eid in endpoint_ids}
    for key in source_keys:
        if key not in final_managed or key in target_set:
            continue
        eid = assignment_target.get(key)
        if eid in planned_counts and planned_counts[eid] < capacity:
            pass
        else:
            eid = ""
            for candidate in endpoint_ids:
                if planned_counts[candidate] < capacity:
                    eid = candidate
                    break
        if eid:
            assignment_target[key] = eid
            target_additions[eid].append(key)
            planned_counts[eid] += 1
    overflow_keys = [k for k in source_keys if k in final_managed and k not in target_set and k not in assignment_target]
    total_capacity = min(aggregate_capacity, capacity * len(endpoint_ids))
    final_target_logical_count = len((target_set | set(add_to_target) | add_to_source) - remove_from_target - remove_from_source)
    overflow_count = len(overflow_keys)
    if final_target_logical_count > total_capacity:
        overflow_count = max(overflow_count, final_target_logical_count - total_capacity)
    for eid in endpoint_ids:
        per_target[eid]["planned_additions"] = len(target_additions[eid])
        per_target[eid]["planned_removals"] = len(target_removals[eid])
    unmanaged = target_set - final_managed
    plan = {
        "ruleset_id": ruleset["id"],
        "ruleset": ruleset,
        "blocked": overflow_count > 0,
        "capacity_error": overflow_count > 0,
        "logical_source_count": len(source_set),
        "logical_aggregated_target_count": len(target_set),
        "source_count": len(source_set),
        "target_count": len(target_set),
        "managed_target_count": len(target_set & final_managed),
        "unmanaged_target_count": len(unmanaged),
        "total_capacity": total_capacity,
        "available_capacity": sum(int(per_target[eid]["available_capacity"]) for eid in endpoint_ids),
        "overflow_count": overflow_count,
        "planned_additions": sum(len(v) for v in target_additions.values()) + len(add_to_source),
        "planned_removals": sum(len(v) for v in target_removals.values()) + len(remove_from_source),
        "duplicates": agg["duplicates"],
        "excluded_count": len(ignored_source.keys() | ignored_target.keys()),
        "unresolved": [],
        "unresolved_count": 0,
        "per_target": [per_target[eid] for eid in endpoint_ids],
        "warnings": warnings,
        "initial": not initialized,
        "membership": ruleset["membership"],
        "order": ruleset["order"],
    }
    ctx = {
        "ignored": ignored,
        "ignored_entries": _ignored_entries(ignored, (it for k, it in ignored_source.items() if k not in ignored_target and k not in ignored_removals),
                                            ignored_removals.values()),
        "source_ops": source_ops,
        "source_cfg": source_cfg,
        "source_inst": source_inst,
        "source_playlist_id": source.get("playlist_id"),
        "source_by_key": source_by_key,
        "target_by_key": target_by_key,
        "target_ctx": agg["target_ctx"],
        "physical": physical,
        "assignments": assignments,
        "assignment_target": assignment_target,
        "target_additions": target_additions,
        "target_removals": target_removals,
        "add_to_source": add_to_source,
        "remove_from_source": remove_from_source,
        "final_managed": final_managed,
        "final_source": final_source,
        "source_keys": source_keys,
        "target_keys": sorted(target_history),
        "ruleset": ruleset,
        "state_entry": entry,
        "endpoint_ids": endpoint_ids,
        "renamed": agg.get("renamed") or {},
    }
    return plan, ctx


def preview_ruleset_mapping(
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    *,
    providers: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    plan, _ctx = _plan_ruleset(cfg, mapping, providers=providers)
    return plan


def build_plan(
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    *,
    providers: Mapping[str, Any] | None = None,
    materialize: bool = False,
    review_pending: bool = False,
) -> tuple[PlaylistPlan, dict[str, Any]]:
    providers = providers or _providers()
    source = mapping.get("source") or {}
    target = mapping.get("target") or {}
    src = str(source.get("provider") or "").strip().upper()
    dst = str(target.get("provider") or "").strip().upper()
    src_inst = normalize_instance_id(source.get("instance"))
    dst_inst = normalize_instance_id(target.get("instance"))
    src_pl = str(source.get("playlist_id") or "").strip()
    dst_pl = str(target.get("playlist_id") or "").strip()
    membership = _norm_membership_val(mapping.get("membership"))
    order = _norm_order_val(mapping.get("order"))

    plan = PlaylistPlan(membership=membership, order=order)

    src_ops = providers.get(src)
    dst_ops = providers.get(dst)
    if not src_ops or not supports_playlists(src_ops):
        raise PlaylistRunError(f"source provider {src or '?'} does not support playlists")
    if not dst_ops or not supports_playlists(dst_ops):
        raise PlaylistRunError(f"target provider {dst or '?'} does not support playlists")
    if not src_pl:
        raise PlaylistRunError("mapping source playlist id missing")

    src_cfg = build_provider_config_view(cfg, src, src_inst)
    dst_cfg = build_provider_config_view(cfg, dst, dst_inst)

    src_snap: PlaylistSnapshot = _read_source_playlist(src_ops, src_cfg, src_pl, src_inst)
    ignored = ListIgnores(cfg, mapping)
    raw_src = src_snap
    src_snap, ignored_src = _without_ignored(ignored, src_snap)

    seeded_keys: set[str] = set()
    pending_review = review_pending and not dst_pl and isinstance(target.get("pending_create"), Mapping)
    if pending_review:
        _find_resource(dst_ops, dst_cfg, dst_inst, "")
    if not dst_pl and not pending_review:
        dst_pl, seeded_keys = _materialize_pending(
            providers, cfg, mapping, target, src_snap.items, materialize=materialize
        )
        dst_cfg = build_provider_config_view(cfg, dst, dst_inst)
    if not dst_pl and not pending_review:
        raise PlaylistRunError("mapping target playlist id missing")

    dst_resource = PlaylistResource(provider=dst, id="pending", name=str((target.get("pending_create") or {}).get("name") or "New playlist"), instance=dst_inst, can_add=True) if pending_review else None
    known_snap: PlaylistSnapshot | None = None
    pending_type = str((target.get("pending_create") or {}).get("media_type") or "") if pending_review else ""
    if is_write_only_playlist(dst_ops, dst_pl or f"{pending_type}:"):
        if membership == MEMBERSHIP_MIRROR:
            raise PlaylistRunError("exact copy is not available for this destination")
        if not pending_review:
            known_snap = _read_known(dst_ops, dst_cfg, mapping, dst_pl, dst_inst)
            dst_resource = known_snap.resource
    if dst_resource is None:
        dst_resource = _find_resource(dst_ops, dst_cfg, dst_inst, dst_pl)
    if dst_resource is None and is_named_playlist_id(dst_pl):
        dst_resource = _read_playlist(dst_ops, dst_cfg, dst_pl, dst_inst).resource
    if dst_resource is None:
        raise PlaylistUnavailableError(f"target playlist not found: {redact_share_tokens(dst_pl)}")
    if dst_resource.is_smart:
        raise PlaylistRunError("target playlist is a smart playlist and cannot be written")
    if not (dst_resource.can_add or dst_resource.can_remove):
        raise PlaylistRunError("target playlist is read only")
    _merge_warnings(plan.warnings, dst_resource)

    dst_snap: PlaylistSnapshot = known_snap or (PlaylistSnapshot(resource=dst_resource) if pending_review else _read_playlist(dst_ops, dst_cfg, dst_pl, dst_inst))

    src_by_key = src_snap.by_key()
    dst_by_key = dst_snap.by_key()
    src_keys = list(src_snap.ordered_keys())
    src_set = set(src_by_key.keys())
    dst_set = set(dst_by_key.keys())
    src_aliases = _snapshot_key_union(src_by_key.values())
    dst_aliases = _snapshot_key_union(dst_by_key.values())
    baseline = _typed_baseline(load_baseline(mapping), dst_by_key)
    ignored_dst = {k: it for k, it in dst_by_key.items() if ignored.rules(it.item)}
    held = {k for k, it in dst_by_key.items() if ignored.held(it.item)}
    if held & baseline:
        raw_aliases = _snapshot_key_union(raw_src.by_key().values())
        baseline -= {k for k in held if not any_key_overlap(_playlist_item_keys(dst_by_key[k]), raw_aliases)}

    plan.source_count = len(src_set)
    plan.target_count = len(dst_set)
    plan.excluded_count = len(ignored_src.keys() | ignored_dst.keys())

    additions = [k for k in src_keys if not any_key_overlap(_playlist_item_keys(src_by_key[k]), dst_aliases)]

    removals: list[str] = []
    if membership == MEMBERSHIP_MANAGED_ONLY:
        removals = sorted(k for k in (baseline & dst_set) if k in dst_by_key and not any_key_overlap(_playlist_item_keys(dst_by_key[k]), src_aliases))
    elif membership == MEMBERSHIP_MIRROR:
        removals = sorted(k for k in dst_set if k in dst_by_key and not any_key_overlap(_playlist_item_keys(dst_by_key[k]), src_aliases))

    ignored_removals = [dst_by_key[k] for k in removals if k in ignored_dst]
    removals = [k for k in removals if k not in held]

    shared_ids = _shared_ids(cfg, mapping) if known_snap else set()
    released = {k for k in removals if dst_by_key[k].provider_media_id in shared_ids}
    removals = [k for k in removals if k not in released]

    plan.additions = additions
    plan.removals = removals
    plan.resolved_count = len(additions)
    plan.manual_affected = bool(set(removals) - baseline)

    plan.add_items = [dict(src_by_key[k].item) for k in additions if k in src_by_key]
    plan.remove_items = [dict(dst_by_key[k].item) for k in removals if k in dst_by_key]

    if order == ORDER_PRESERVE:
        projected = (dst_set | set(additions)) - set(removals)
        target_order = [k for k in _keys_in_target(src_keys, src_by_key, dst_by_key) if k in projected]
        current_order = [k for k in dst_snap.ordered_keys() if k in projected]
        target_order = _keeping_places(target_order, current_order, ignored_dst)
        plan.target_order = target_order
        if not dst_resource.can_reorder:
            plan.warnings.append("target playlist does not support reordering")
        elif target_order != current_order:
            plan.reorder_count = len(target_order)

    ctx = {
        "src": src,
        "src_inst": src_inst,
        "dst": dst,
        "dst_inst": dst_inst,
        "src_pl": src_pl,
        "dst_pl": dst_pl,
        "src_ops": src_ops,
        "dst_ops": dst_ops,
        "src_cfg": src_cfg,
        "dst_cfg": dst_cfg,
        "dst_resource": dst_resource,
        "baseline": baseline,
        "ignored": ignored,
        "ignored_entries": _ignored_entries(ignored, (it for it in ignored_src.values() if not any_key_overlap(_playlist_item_keys(it), dst_aliases)), ignored_removals),
        "dst_set": dst_set,
        "dst_by_key": dst_by_key,
        "dst_checkpoint": dst_snap.checkpoint,
        "src_set": src_set,
        "src_keys": src_keys,
        "src_by_key": src_by_key,
        "src_aliases": src_aliases,
        "shared_ids": shared_ids,
        "released_keys": released,
        "dst_keys": dst_snap.ordered_keys(),
        "seeded_keys": {k for k in seeded_keys if k in dst_set},
        "pending_review": pending_review,
    }
    return plan, ctx


def preview_mapping(
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    *,
    providers: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if mapping.get("ruleset_id"):
        return preview_ruleset_mapping(cfg, mapping, providers=providers)
    plan, _ctx = build_plan(cfg, mapping, providers=providers)
    return plan.to_dict()


def _item_dict_from_sources(key: str, *sources: Mapping[str, Any]) -> dict[str, Any]:
    for src in sources:
        val = src.get(key) if isinstance(src, Mapping) else None
        if isinstance(val, PlaylistItem):
            return dict(val.item or {})
        if isinstance(val, Mapping):
            item = val.get("item")
            return dict(item if isinstance(item, Mapping) else val)
    return {"key": key}


def _apply_ruleset_mapping(
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    *,
    dry_run: bool = False,
    providers: Mapping[str, Any] | None = None,
    emit: Callable[..., None] | None = None,
    interactive: Any = None,
) -> dict[str, Any]:
    plan, ctx = _plan_ruleset(cfg, mapping, providers=providers, materialize=not dry_run and interactive is None, review_pending=interactive is not None)
    mapping_id = str(mapping.get("id") or "")
    result: dict[str, Any] = {
        "ok": not bool(plan.get("blocked")),
        "mapping_id": mapping_id,
        "ruleset_id": plan.get("ruleset_id"),
        "dry_run": bool(dry_run),
        "capacity_error": bool(plan.get("capacity_error")),
        "overflow_count": int(plan.get("overflow_count") or 0),
        "planned_additions": int(plan.get("planned_additions") or 0),
        "planned_removals": int(plan.get("planned_removals") or 0),
        "added": 0,
        "removed": 0,
        "reordered": 0,
        "unresolved": [],
        "warnings": list(plan.get("warnings") or []),
        "per_target": list(plan.get("per_target") or []),
        "logical_source_count": int(plan.get("logical_source_count") or 0),
        "logical_aggregated_target_count": int(plan.get("logical_aggregated_target_count") or 0),
        "managed_target_count": int(plan.get("managed_target_count") or 0),
        "unmanaged_target_count": int(plan.get("unmanaged_target_count") or 0),
        "total_capacity": int(plan.get("total_capacity") or 0),
        "available_capacity": int(plan.get("available_capacity") or 0),
        "duplicates": list(plan.get("duplicates") or []),
    }
    if plan.get("blocked"):
        result["error"] = "capacity exceeded"
        result["unresolved_count"] = 0
        result["finished_at"] = int(time.time())
        if not dry_run:
            store_result(mapping, result)
        _emit(emit, "playlist:capacity", mapping=mapping_id, ruleset=plan.get("ruleset_id"), overflow=result["overflow_count"])
        return result
    if interactive is not None and ctx["ignored_entries"]:
        first = (plan.get("per_target") or [{}])[0]
        interactive.ignored_items("playlists", str(first.get("provider") or "").upper(), normalize_instance_id(first.get("instance")), ctx["ignored_entries"],
                                  source=str((mapping.get("source") or {}).get("provider") or "").upper(), source_instance=ctx["source_inst"], scope=mapping_id,
                                  destination_label=str(first.get("playlist_name") or ""))
    if interactive is not None:
        source = mapping.get("source") or {}
        target_meta = {str(t["endpoint_id"]): t for t in plan.get("per_target", [])}
        for field_name, operation in (("target_additions", "add"), ("target_removals", "remove")):
            for eid, keys in ctx[field_name].items():
                meta = target_meta[eid]
                batch = [_item_dict_from_sources(k, ctx["source_by_key"], ctx["target_by_key"], ctx["assignments"]) for k in keys]
                kept = interactive.filter("playlists", str(meta["provider"]).upper(), normalize_instance_id(meta.get("instance")), operation, batch,
                                          source=str(source.get("provider") or "").upper(), source_instance=ctx["source_inst"], scope=f"{mapping_id}:{eid}",
                                          destination_label=str(meta.get("playlist_name") or eid) + (" (create playlist)" if not meta.get("playlist_id") else ""))
                ctx[field_name][eid] = [canonical_key(it) for it in kept]
        for field_name, operation in (("add_to_source", "add"), ("remove_from_source", "remove")):
            batch = [_item_dict_from_sources(k, ctx["source_by_key"], ctx["target_by_key"], ctx["assignments"]) for k in sorted(ctx[field_name])]
            kept = interactive.filter("playlists", str(source.get("provider") or "").upper(), ctx["source_inst"], operation, batch, scope=f"{mapping_id}:source")
            ctx[field_name] = {canonical_key(it) for it in kept}
        if not interactive.preview:
            target_keys = set(ctx["target_keys"])
            selected_additions = {k for keys in ctx["target_additions"].values() for k in keys}
            selected_removals = {k for keys in ctx["target_removals"].values() for k in keys}
            ctx["final_source"] = (set(ctx["source_keys"]) | ctx["add_to_source"]) - ctx["remove_from_source"]
            ctx["final_managed"] = (set(ctx["assignments"]) | selected_additions) & ((target_keys - selected_removals) | selected_additions)
            ctx["assignment_target"] = {k: v.get("endpoint_id") for k, v in ctx["assignments"].items()}
            for eid, keys in ctx["target_additions"].items():
                ctx["assignment_target"].update({k: eid for k in keys})
    if dry_run:
        result["added"] = int(plan.get("planned_additions") or 0)
        result["removed"] = int(plan.get("planned_removals") or 0)
        _emit(emit, "playlist:dry_run", mapping=mapping_id, additions=result["added"], removals=result["removed"])
        return result
    source_by_key = ctx["source_by_key"]
    target_by_key = ctx["target_by_key"]
    assignments = ctx["assignments"]
    if interactive is not None:
        for target in _mapping_targets(mapping):
            eid = str(target.get("endpoint_id") or "")
            keys = ctx["target_additions"].get(eid) or []
            if not keys or target.get("playlist_id") or not target.get("pending_create"):
                continue
            items = [_item_dict_from_sources(k, source_by_key, target_by_key, assignments) for k in keys]
            playlist_id, seeded = _materialize_pending(providers or _providers(), cfg, mapping, target,
                                                       [PlaylistItem.from_media(it) for it in items], materialize=True)
            ctx["target_ctx"][eid]["playlist_id"] = playlist_id
            ctx["target_additions"][eid] = [k for k in keys if k not in seeded]
            ctx["target_keys"] = list(set(ctx["target_keys"]) | seeded)
            result["added"] += len(seeded)
            _record_events(_event_rows(mapping_id=mapping_id, ctx={"src": ctx["ruleset"]["id"], "dst": eid, "dst_inst": ""}, operation="add", items=[it for it in items if canonical_key(it) in seeded]))
    applied_ok = True
    for eid, keys in ctx["target_removals"].items():
        if not keys:
            continue
        tctx = ctx["target_ctx"][eid]
        items = [_item_dict_from_sources(k, target_by_key, assignments) for k in keys]
        res = tctx["ops"].remove_playlist_items(tctx["cfg"], tctx["playlist_id"], items, instance=tctx["instance"]) or {}
        result["removed"] += int(res.get("count") or 0)
        result["unresolved"].extend(res.get("unresolved") or [])
        _merge_warnings(result, res)
        if res.get("capacity"):
            result["capacity_error"] = True
        if res.get("ok") is False:
            applied_ok = False
        _record_events(_event_rows(mapping_id=mapping_id, ctx={"src": ctx["ruleset"]["id"], "dst": eid, "dst_inst": ""}, operation="remove", items=items))
    for keyset, op_name in ((ctx["remove_from_source"], "remove"), (ctx["add_to_source"], "add")):
        if not keyset:
            continue
        items = [_item_dict_from_sources(k, source_by_key, target_by_key, assignments) for k in sorted(keyset)]
        if op_name == "remove":
            res = ctx["source_ops"].remove_playlist_items(ctx["source_cfg"], ctx["source_playlist_id"], items, instance=ctx["source_inst"]) or {}
            result["removed"] += int(res.get("count") or 0)
        else:
            res = ctx["source_ops"].add_playlist_items(ctx["source_cfg"], ctx["source_playlist_id"], items, instance=ctx["source_inst"]) or {}
            result["added"] += int(res.get("count") or 0)
        result["unresolved"].extend(res.get("unresolved") or [])
        _merge_warnings(result, res)
        if res.get("capacity"):
            result["capacity_error"] = True
        if res.get("ok") is False:
            applied_ok = False
        _record_events(_event_rows(mapping_id=mapping_id, ctx={"src": ctx["ruleset"]["id"], "dst": "source", "dst_inst": ""}, operation=op_name, items=items))
    for eid, keys in ctx["target_additions"].items():
        if not keys:
            continue
        tctx = ctx["target_ctx"][eid]
        items = [_item_dict_from_sources(k, source_by_key, target_by_key, assignments) for k in keys]
        res = tctx["ops"].add_playlist_items(tctx["cfg"], tctx["playlist_id"], items, instance=tctx["instance"]) or {}
        result["added"] += int(res.get("count") or 0)
        result["unresolved"].extend(res.get("unresolved") or [])
        _merge_warnings(result, res)
        if res.get("capacity"):
            result["capacity_error"] = True
        if res.get("ok") is False:
            applied_ok = False
        _record_events(_event_rows(mapping_id=mapping_id, ctx={"src": ctx["ruleset"]["id"], "dst": eid, "dst_inst": ""}, operation="add", items=items))
    result["unresolved_count"] = len(result["unresolved"])
    if result["unresolved_count"] or result["capacity_error"] or not applied_ok:
        result["ok"] = False
        result["finished_at"] = int(time.time())
        store_result(mapping, result)
        return result
    now = int(time.time())
    final_target_keys: set[str] = set(ctx["target_keys"])
    for keys in ctx["target_additions"].values():
        final_target_keys.update(keys)
    for keys in ctx["target_removals"].values():
        final_target_keys.difference_update(keys)
    final_target_keys.update(raw for raw, key in ctx["renamed"].items() if key in final_target_keys)
    next_assignments: dict[str, dict[str, Any]] = {}
    for key in sorted(ctx["final_managed"]):
        eid = str(ctx["assignment_target"].get(key) or _first_physical_endpoint(ctx["physical"], key) or "")
        if not eid:
            continue
        item = _item_dict_from_sources(key, source_by_key, target_by_key, assignments)
        next_assignments[key] = {
            "endpoint_id": eid,
            "managed": True,
            "previous_logical_source": key in ctx["final_source"],
            "previous_logical_target": key in final_target_keys,
            "previous_physical_target": eid,
            "item": item,
            "last_success": now,
        }
    entry = dict(ctx["state_entry"])
    entry["assignments"] = next_assignments
    entry["managed"] = sorted(next_assignments)
    entry["last_success"] = {
        "finished_at": now,
        "source_keys": sorted(ctx["final_source"]),
        "target_keys": sorted(final_target_keys),
        "ruleset_id": plan.get("ruleset_id"),
    }
    result["managed_count"] = len(next_assignments)
    result["finished_at"] = now
    entry["last_result"] = dict(result)
    _save_state_entry(mapping, entry)
    ctx["ignored"].settle()
    _emit(
        emit,
        "playlist:done",
        mapping=mapping_id,
        ruleset=plan.get("ruleset_id"),
        targets=len(ctx["endpoint_ids"]),
        added=result["added"],
        removed=result["removed"],
    )
    return result


def _emit(emit: Callable[..., None] | None, event: str, **fields: Any) -> None:
    if emit is None:
        return
    try:
        emit(event, **fields)
    except Exception:
        pass


def _record_events(rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        return
    try:
        from .event_archive import record_events

        record_events(rows)
    except Exception:
        pass


def _event_rows(
    *,
    mapping_id: str,
    ctx: Mapping[str, Any],
    operation: str,
    items: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    from .id_map import canonical_key

    now = int(time.time())
    run_id = str(ctx.get("run_id") or os.environ.get("CW_RUN_ID") or "").strip() or None
    rows: list[dict[str, Any]] = []
    for it in items or []:
        mt = str(it.get("type") or "").lower()
        media_type = "episode" if mt == "episode" else ("movie" if mt in ("movie", "") else mt)
        rows.append(
            {
                "domain": "sync",
                "created_at": now,
                "run_id": run_id,
                "event_type": f"playlist_{operation}",
                "severity": "info",
                "feature": "playlists",
                "operation": operation,
                "pair_key": mapping_id,
                "direction": "one_way",
                "source_provider": ctx.get("src"),
                "source_instance": ctx.get("src_inst"),
                "destination_provider": ctx.get("dst"),
                "destination_instance": ctx.get("dst_inst"),
                "item_key": canonical_key(it),
                "title": it.get("title"),
                "year": it.get("year"),
                "media_type": media_type,
                "season": it.get("season"),
                "episode": it.get("episode"),
                "detail": {"target_playlist": ctx.get("dst_pl"), "mapping": mapping_id},
            }
        )
    return rows


def _spotlight_items(items: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    from .id_map import canonical_key

    out: list[dict[str, Any]] = []
    for it in list(items or [])[:25]:
        out.append(
            {
                "key": canonical_key(it),
                "title": it.get("title") or it.get("name") or "",
                "type": it.get("type") or "",
                "year": it.get("year"),
                "season": it.get("season"),
                "episode": it.get("episode"),
            }
        )
    return out


def run_mapping(
    cfg: Mapping[str, Any],
    mapping: Mapping[str, Any],
    *,
    dry_run: bool = False,
    providers: Mapping[str, Any] | None = None,
    emit: Callable[..., None] | None = None,
    interactive: Any = None,
) -> dict[str, Any]:
    if mapping.get("ruleset_id"):
        return _apply_ruleset_mapping(cfg, mapping, dry_run=dry_run, providers=providers, emit=emit, interactive=interactive)
    plan, ctx = build_plan(cfg, mapping, providers=providers, materialize=not dry_run and interactive is None, review_pending=interactive is not None)

    dst_ops = ctx["dst_ops"]
    dst_cfg = ctx["dst_cfg"]
    dst_inst = ctx["dst_inst"]
    dst_pl = ctx["dst_pl"]
    baseline: set[str] = set(ctx["baseline"])
    mapping_id = str(mapping.get("id") or "")

    result: dict[str, Any] = {
        "ok": True,
        "mapping_id": mapping_id,
        "dry_run": bool(dry_run),
        "membership": plan.membership,
        "order": plan.order,
        "planned_additions": len(plan.additions),
        "planned_removals": len(plan.removals),
        "excluded_count": plan.excluded_count,
        "added": 0,
        "removed": 0,
        "reordered": 0,
        "unresolved": [],
        "warnings": list(plan.warnings),
        "manual_affected": plan.manual_affected,
    }

    remove_items = list(plan.remove_items)
    runtime = cfg.get("runtime") or {}
    min_prev = int(runtime.get("suspect_min_prev", 20) or 20)
    if (
        plan.membership in (MEMBERSHIP_MANAGED_ONLY, MEMBERSHIP_MIRROR)
        and remove_items
        and len(ctx["dst_set"]) >= min_prev
    ):
        allow_mass_delete = bool(mapping.get("allow_mass_delete", True))
        ratio = float(runtime.get("suspect_shrink_ratio", 0.10) or 0.10)
        try:
            from .orchestrator._pairs_massdelete import maybe_block_mass_delete

            guarded = maybe_block_mass_delete(
                remove_items,
                len(ctx["dst_set"]),
                allow_mass_delete=allow_mass_delete,
                suspect_ratio=ratio,
                emit=(lambda ev, **kw: _emit(emit, ev, **kw)),
                dbg=(lambda *a, **k: None),
                dst_name=str(ctx["dst"]),
                feature="playlists",
                dst_instance=str(ctx.get("dst_inst") or "default"),
                target=str(getattr(ctx.get("dst_resource"), "name", "") or ""),
            )
        except Exception:
            guarded = remove_items
        if len(guarded) != len(remove_items):
            result["warnings"].append("mass_delete_blocked")
        remove_items = guarded

    if interactive is not None:
        review_args = dict(source=ctx["src"], source_instance=ctx["src_inst"], scope=mapping_id,
                           destination_label=ctx["dst_resource"].name + (" (create playlist)" if ctx["pending_review"] else ""))
        interactive.ignored_items("playlists", ctx["dst"], dst_inst, ctx["ignored_entries"], **review_args)
        plan.add_items = interactive.filter("playlists", ctx["dst"], dst_inst, "add", plan.add_items, **review_args)
        remove_items = interactive.filter("playlists", ctx["dst"], dst_inst, "remove", remove_items, **review_args)
        if plan.reorder_count:
            reorder = {"type": "playlist", "title": "Reorder playlist", "ids": {"slug": dst_pl}, "target_order": plan.target_order,
                       "current_order": ctx["dst_keys"]}
            kept = interactive.filter("playlists", ctx["dst"], dst_inst, "update", [reorder], **review_args)
            if not kept:
                plan.reorder_count = 0

    applied_add_keys: set[str] = set(ctx.get("seeded_keys") or ())
    applied_remove_keys: set[str] = set(ctx["released_keys"])
    if applied_add_keys:
        result["created"] = True
        result["seeded"] = len(applied_add_keys)
        result["warnings"].append(f"created target playlist with {len(applied_add_keys)} seed item(s)")

    if dry_run:
        result["added"] = len(plan.add_items)
        result["removed"] = len(remove_items)
        result["reordered"] = plan.reorder_count
        _emit(emit, "playlist:dry_run", mapping=mapping_id, additions=result["added"], removals=result["removed"])
        return result

    from .id_map import canonical_key

    if ctx.get("pending_review"):
        if not plan.add_items:
            return result
        dst_pl, seeded = _materialize_pending(providers or _providers(), cfg, mapping, mapping.get("target") or {},
                                              [PlaylistItem.from_media(it) for it in plan.add_items], materialize=True)
        dst_cfg = build_provider_config_view(cfg, ctx["dst"], dst_inst)
        applied_add_keys |= seeded
        result["created"] = True
        result["added"] = len(seeded)
        ctx["dst_pl"] = dst_pl
        _record_events(_event_rows(mapping_id=mapping_id, ctx=ctx, operation="add", items=[it for it in plan.add_items if canonical_key(it) in seeded]))
        plan.add_items = [it for it in plan.add_items if canonical_key(it) not in seeded]

    known: dict[str, PlaylistItem] | None = dict(ctx["dst_by_key"]) if is_write_only_playlist(dst_ops, dst_pl) else None
    owned_ids = {it.provider_media_id for key, it in (known or {}).items() if key in baseline and it.provider_media_id} | ctx["shared_ids"]
    if known is not None:
        applied_add_keys |= {key for key, it in known.items() if it.provider_media_id in ctx["shared_ids"] and any_key_overlap(_playlist_item_keys(it), ctx["src_aliases"])}

    if plan.add_items:
        add_res = dst_ops.add_playlist_items(dst_cfg, dst_pl, plan.add_items, instance=dst_inst) or {}
        result["added"] += int(add_res.get("count") or 0)
        result["unresolved"].extend(add_res.get("unresolved") or [])
        _merge_warnings(result, add_res)
        confirmed = set(add_res.get("confirmed_keys") or [])
        if not confirmed and result["added"]:
            confirmed = {canonical_key(it) for it in plan.add_items}
        applied_add_keys |= confirmed
        if known is not None:
            item_ids = add_res.get("item_ids") or {}
            tagged = confirmed | set(add_res.get("present_keys") or [])
            applied_add_keys |= {key for key in tagged if item_ids.get(key) in owned_ids}
            for it in plan.add_items:
                key = canonical_key(it)
                if key in tagged:
                    known[key] = PlaylistItem(key=key, item=dict(it), provider_media_id=item_ids.get(key))
        if add_res.get("capacity"):
            result["warnings"].append(f"capacity:{add_res.get('capacity')}")
        added_items = [it for it in plan.add_items if canonical_key(it) in confirmed]
        _record_events(_event_rows(mapping_id=mapping_id, ctx=ctx, operation="add", items=added_items))
        if result["added"]:
            _emit(
                emit,
                "apply:add:done",
                feature="playlists",
                mapping=mapping_id,
                count=result["added"],
                result={"count": result["added"], "confirmed_keys": list(confirmed)},
                spotlight=_spotlight_items(added_items),
            )

    if remove_items and (applied_add_keys or known is not None):
        save_baseline(mapping, baseline | applied_add_keys, meta={"membership": plan.membership, "order": plan.order, "last_added": result["added"], "last_removed": 0},
                      known=None if known is None else _known_state(known, None))

    if known is not None and remove_items:
        leaving = {canonical_key(it) for it in remove_items}
        staying = {it.provider_media_id for key, it in known.items() if key not in leaving and it.provider_media_id}
        applied_remove_keys |= {key for key in leaving if key in known and known[key].provider_media_id in staying}
        remove_items = [it for it in remove_items if canonical_key(it) not in applied_remove_keys]

    if remove_items:
        rm_res = dst_ops.remove_playlist_items(dst_cfg, dst_pl, remove_items, instance=dst_inst) or {}
        result["removed"] = int(rm_res.get("count") or 0)
        result["unresolved"].extend(rm_res.get("unresolved") or [])
        _merge_warnings(result, rm_res)
        confirmed_rm = set(rm_res.get("confirmed_keys") or [])
        if not confirmed_rm and result["removed"]:
            confirmed_rm = {canonical_key(it) for it in remove_items}
        applied_remove_keys |= confirmed_rm
        removed_items = [it for it in remove_items if canonical_key(it) in confirmed_rm]
        _record_events(_event_rows(mapping_id=mapping_id, ctx=ctx, operation="remove", items=removed_items))
        if result["removed"]:
            _emit(
                emit,
                "apply:remove:done",
                feature="playlists",
                mapping=mapping_id,
                count=result["removed"],
                result={"count": result["removed"], "confirmed_keys": list(confirmed_rm)},
                spotlight=_spotlight_items(removed_items),
            )

    if plan.order == ORDER_PRESERVE and plan.reorder_count and plan.target_order:
        try:
            if replaying():
                present = (ctx["dst_set"] | applied_add_keys) - applied_remove_keys
                current_order = [k for k in ctx["dst_keys"] if k in present]
            else:
                dst_snap2 = dst_ops.get_playlist_snapshot(dst_cfg, dst_pl, instance=dst_inst)
                present = set(dst_snap2.by_key().keys())
                current_order = dst_snap2.ordered_keys()
                plan.target_order = _keys_in_target(plan.target_order, ctx["src_by_key"], dst_snap2.by_key())
        except Exception:
            present = set()
            current_order = []
        target_order = [k for k in plan.target_order if not present or k in present]
        if interactive is not None:
            target_order = [k for k in plan.target_order if k in present]
            ordered = set(target_order)
            if present:
                target_order.extend(k for k in current_order if k not in ordered)
        if ctx["dst_resource"].can_reorder and target_order:
            ro = dst_ops.reorder_playlist_items(dst_cfg, dst_pl, target_order, instance=dst_inst) or {}
            if replaying() and ro.get("ok") is False:
                if ro.get("error") == "playlist_item_ids_unavailable":
                    _merge_warnings(result, ["Playlist order was deferred because new entry IDs are unavailable. The next sync can apply the order."])
                    _emit(emit, "playlist:order:deferred", feature="playlists", dst=ctx["dst"], mapping=mapping_id)
                else:
                    result["ok"] = False
                    result["unresolved"].append({"reason": ro.get("error") or "playlist_order_unconfirmed"})
            result["reordered"] = int(ro.get("reordered") or ro.get("count") or 0)
            if result["reordered"]:
                _emit(
                    emit,
                    "apply:update:done",
                    feature="playlists",
                    mapping=mapping_id,
                    count=result["reordered"],
                    result={"count": result["reordered"]},
                )

    new_managed = (baseline | applied_add_keys) - applied_remove_keys
    if plan.membership == MEMBERSHIP_MIRROR:
        new_managed = (ctx["src_set"] & ((ctx["dst_set"] | applied_add_keys) - applied_remove_keys))
    known_state: dict[str, Any] | None = None
    if known is not None:
        known = {key: it for key, it in known.items() if key not in applied_remove_keys}
        wanted = [it for key, it in known.items() if key in ctx["dst_set"] and any_key_overlap(_playlist_item_keys(it), ctx["src_aliases"])]
        if wanted and interactive is None:
            kept = dst_ops.keep_playlist_items(dst_cfg, dst_pl, wanted, instance=dst_inst)
            result["added"] += int(kept.get("restored") or 0)
            known = {key: it for key, it in known.items() if key not in set(kept.get("gone_keys") or ())}
        changed = bool(result["added"] or result["removed"] or result["unresolved"])
        checkpoint = _known_checkpoint(dst_ops, dst_cfg, dst_pl, dst_inst) if changed else ctx["dst_checkpoint"]
        known_state = _known_state(known, checkpoint)
        new_managed &= set(known)
    save_baseline(
        mapping,
        new_managed,
        known=known_state,
        meta={
            "membership": plan.membership,
            "order": plan.order,
            "last_added": result["added"],
            "last_removed": result["removed"],
        },
    )
    ctx["ignored"].settle()
    result["managed_count"] = len(new_managed)
    result["unresolved_count"] = len(result["unresolved"])
    result["finished_at"] = int(time.time())
    store_result(mapping, result)
    _emit(
        emit,
        "playlist:done",
        mapping=mapping_id,
        added=result["added"],
        removed=result["removed"],
        reordered=result["reordered"],
    )
    return result
