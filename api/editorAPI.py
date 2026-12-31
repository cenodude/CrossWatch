# /api/editorAPI.py
# CrossWatch - Tracker editor API for history / ratings / watchlist / progress / collection
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Literal, Mapping, cast

from datetime import datetime, timezone
import io
import json
from pathlib import Path
import sqlite3

from fastapi import APIRouter, Body, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import JSONResponse, Response, StreamingResponse

from cw_platform.access_policy import managed_profile_instances, request_user, user_can_access_instance
from cw_platform.config_base import CONFIG as CONFIG_DIR, load_config
from cw_platform.history_events import base_key_from_history_event, history_epoch_from_item, history_event_key, history_sync_key, is_history_event_key, minimal_history_item
from cw_platform.id_map import canonical_key, merge_ids, minimal
from cw_platform.local_db import crosswatch_db_path, manual_policy as sqlite_manual_policy
from cw_platform.modules_registry import load_sync_ops, state_read_features, sync_provider_names
from cw_platform import manual_mode
from cw_platform.history_dates import adapter_flag, feature_flag, is_unknown_watch, observed_watch, split_unknown_dates, unknown_date_capabilities, watch_date_write
from cw_platform.orchestrator._applier import apply_add
from cw_platform.orchestrator._blackbox import clear_keys as clear_blackbox_keys
from cw_platform.orchestrator._history_rewatches import config_with_history_rewatches, history_rewatch_supported
from cw_platform.orchestrator._pairs_utils import _DECLARED_TYPE_ALIASES, declared_types_for
from cw_platform.orchestrator._unresolved import clear_unresolved_all_scopes
from cw_platform.orchestrator._snapshots import module_checkpoint
from cw_platform.orchestrator._state_store import StateStore
from cw_platform.playlists import PlaylistSnapshot, is_write_only_playlist, supports_playlists
from cw_platform.rating_scales import rating_scale, rating_supported
from cw_platform import playlists_runner
from cw_platform.tracker_store import record_changes
from providers.sync._mod_common import single_write
from cw_platform.provider_instances import (
    build_provider_config_view,
    get_provider_block,
    instance_display_label,
    list_instance_ids,
    normalize_instance_id,
    sanitize_instance_label,
)
from services import playlists as playlist_svc
from services.editor_mapping import MappingRequest as EditorMappingRequest, BlockRequest
from services.editor_origin import OriginRequest
from services.ignored_access import IgnoreRequest, UndoRequest
from services.mapping_transfer import RuleBatch, RuleIdentity
from services.episode_groups import GroupRequest
from services.episode_alignment import AlignmentRequest, ApplyRequest

from services.editor import (
    Kind,
)

router = APIRouter(prefix="/api/editor", tags=["editor"])

_STATE_BASE = Path(CONFIG_DIR)

@router.get("/episode-groups")
def api_episode_groups(request: Request):
    from services.episode_groups import list_groups
    return list_groups(request)


@router.post("/episode-groups")
def api_update_episode_group(payload: GroupRequest, request: Request):
    from services.episode_groups import update_group
    return update_group(payload, request)


@router.post("/episode-alignment")
def api_episode_alignment(payload: AlignmentRequest, request: Request):
    from services.episode_alignment import propose
    return propose(payload, request)


@router.post("/episode-alignment/apply")
def api_apply_episode_alignment(payload: ApplyRequest, request: Request):
    from services.episode_alignment import apply
    return apply(payload, request)


@router.post("/mapping")
def api_editor_mapping(payload: EditorMappingRequest, request: Request):
    from services.editor_mapping import handle_mapping
    return handle_mapping(payload, request)


@router.post("/origin")
def api_editor_origin(payload: OriginRequest, request: Request):
    from services.editor_origin import item_origin
    return item_origin(payload, request)


@router.get("/origin/accounts")
def api_editor_origin_accounts(request: Request):
    from services.editor_origin import fed_accounts
    return {"ok": True, "accounts": fed_accounts(load_config() or {}, request_user(request))}


@router.post("/mapping-block")
def api_editor_mapping_block(payload: BlockRequest, request: Request):
    from services.editor_mapping import update_block
    return update_block(payload, request)


@router.get("/ignored")
def api_editor_ignored(provider: str, request: Request, kind: str = "watchlist", provider_instance: str = "default", pair_id: str = "") -> dict[str, Any]:
    data = api_editor_get_state(kind=kind, provider=provider, provider_instance=provider_instance, pair_id=pair_id, request=request)
    return {"ok": True, "ignored": data.get("ignored") or {}}


@router.post("/ignored")
def api_editor_ignore(payload: IgnoreRequest, request: Request):
    from services.ignored_access import ignore_titles
    return ignore_titles(payload, request)


@router.post("/ignored/undo")
def api_editor_undo_ignore(payload: UndoRequest, request: Request):
    from services.ignored_access import undo_titles
    return undo_titles(payload, request)


@router.get("/mappings")
def api_saved_mappings(request: Request, q: str = Query(default="", max_length=256),
                       provider: str = "", instance: str = "", feature: str = "",
                       pair_id: str = "", entry_type: Literal["mapping", "block"] = "mapping",
                       offset: int = Query(default=0, ge=0), limit: int = Query(default=50, ge=1, le=100),
                       user_profile: str = Query(default="", max_length=64), rules_only: bool = False):
    from cw_platform.access_policy import profile_instances_map, profile_allows_instance, user_can_access_pair
    from cw_platform.provider_instances import normalize_overview_scope
    from services.saved_mappings import saved_corrections, saved_blocks

    cfg, user = load_config(), request_user(request)
    if user and not user.get("is_admin") and not (user.get("permissions") or {}).get("write"):
        raise HTTPException(403, "Write permission required")
    profile = normalize_overview_scope(user_profile)
    if user_profile.strip() and not profile:
        raise HTTPException(400, "Invalid profile")
    scope = profile_instances_map(cfg, profile) if profile else {}
    pairs = {str(p.get("id")): p for p in cfg.get("pairs", []) if user_can_access_pair(cfg, user, p)}

    def visible(name: str, account: str) -> bool:
        return user_can_access_instance(cfg, user, name, account) and (not profile or profile_allows_instance(scope, name, account))

    query = q.strip().casefold()
    ignored_total, ignored, ignored_accounts = 0, [], []
    if entry_type == "block":
        from services.ignored_access import saved_ignores
        ignored_total, ignored, ignored_accounts = saved_ignores(
            cfg, user, visible, pairs=pairs, profile=profile, provider=provider, instance=instance, pair_id=pair_id, feature=feature,
            text=query, offset=0 if rules_only else offset, limit=-1 if rules_only else limit)

    entries = saved_blocks if entry_type == "block" else saved_corrections
    rows = [row for row in entries(_load_policy())
            if visible(row["provider"], row["instance"]) and (not row["pair_id"] or row["pair_id"] in pairs)]
    for row in rows:
        pair = pairs.get(row["pair_id"]) or {}
        row["scope_label"] = str(pair.get("name") or pair.get("label") or
                                 f"{pair.get('source')} → {pair.get('target')}") if row["pair_id"] else "All pairs"
    sources = sorted({(row["provider"], row["instance"]) for row in rows} | set(ignored_accounts))
    rows = [row for row in rows if (not provider or str(row.get("provider") or "").casefold() == provider.casefold())
            and (not pair_id or row["pair_id"] == ("" if pair_id == "shared" else pair_id))
            and (not instance or row["instance"] == instance) and (not feature or row["feature"] == feature)
            and (not query or query in json.dumps(row, ensure_ascii=False).casefold())]
    rows.sort(key=lambda row: (-(row["saved_at"] or 0), row["provider"], row["instance"], row["feature"], row["key"]))
    if rules_only:
        return dict(ok=True, total=ignored_total + len(rows), rules=[dict(ignored_id=row["ignored_id"]) for row in ignored] + [dict(provider=row["provider"], instance=row["instance"], pair_id=row["pair_id"],
                                                          feature=row["feature"], key=row["key"], entry_type=entry_type) for row in rows])
    start = max(0, offset - ignored_total)
    page = [*ignored, *rows[start:start + limit - len(ignored)]]
    scopes: list[dict[str, str]] = []
    destination_only = False
    if entry_type == "block":
        from services.editor_mapping import block_accounts, block_has_no_effect, block_scopes
        from services.saved_mappings import mapping_details
        known = {(p.upper(), i) for p, i in sources}
        sources = sorted([*sources, *(block_accounts(cfg, visible) - known)])
        if provider and feature:
            scopes = block_scopes(cfg, request, provider, instance, feature)
            destination_only = block_has_no_effect(cfg, provider, instance, feature)
        details: dict[tuple[Kind, str, str], dict[str, Any]] = {}
        for row in page[len(ignored):]:
            if row["feature"] not in ("watchlist", "history", "ratings", "progress", "collection"):
                continue
            identity = (cast(Kind, row["feature"]), row["provider"], row["instance"])
            if identity not in details:
                details[identity] = _load_state_items(*identity)
            item = details[identity].get(row["key"])
            if not row["corrected"] and item:
                row["corrected"] = mapping_details(item)
    return dict(ok=True, items=page, total=ignored_total + len(rows), offset=offset, limit=limit,
                sources=[dict(provider=p, instance=i) for p, i in sources], block_scopes=scopes, destination_only=destination_only)


@router.post("/mappings/delete")
def api_delete_mapping(payload: RuleIdentity, request: Request):
    from services.mapping_transfer import delete_rule
    return delete_rule(request, payload)


@router.post("/mappings/delete-many")
def api_delete_mappings(payload: RuleBatch, request: Request):
    from services.mapping_transfer import delete_rules
    return delete_rules(request, payload)


@router.get("/mappings/export")
def api_export_mappings(request: Request, provider: str = "", instance: str = "", feature: str = "",
                        pair_id: str = "", user_profile: str = Query(default="", max_length=64)):
    from services.mapping_transfer import export_rules
    content = export_rules(request, provider=provider, instance=instance, feature=feature,
                           pair_id=pair_id, user_profile=user_profile)
    return Response(content, media_type="application/json", headers={
        "Content-Disposition": 'attachment; filename="crosswatch-mappings-blocks.json"', "Cache-Control": "no-store"})


@router.post("/mappings/import")
async def api_import_mappings(request: Request, file: UploadFile = File(...)):
    from pydantic import ValidationError
    from services.mapping_transfer import MAX_BYTES, RuleBundle, authorize_rules, import_rules
    authorize_rules(request, [])
    content = await file.read(MAX_BYTES + 1)
    if len(content) > MAX_BYTES:
        raise HTTPException(413, "Mapping file must be 20 MB or smaller")
    try:
        bundle = RuleBundle.model_validate_json(content)
    except ValidationError:
        raise HTTPException(400, "Invalid mapping file. Use a Title mappings JSON export (version 1 to 4).") from None
    return import_rules(request, bundle)


def _is_admin_request(request: Request | None) -> bool:
    user = request_user(request)
    return not user or bool(user.get("is_admin"))


def _require_instance_scope(cfg: Mapping[str, Any], request: Request | None, provider: Any, instance: Any) -> None:
    if not user_can_access_instance(cfg, request_user(request), provider, instance):
        raise HTTPException(status_code=403, detail="profile_scope_denied")


def _instance_for_request(cfg: Mapping[str, Any], request: Request | None, provider: Any, instance: Any) -> str:
    inst = normalize_instance_id(instance)
    if instance not in (None, ""):
        return inst
    user = request_user(request)
    if not user or bool(user.get("is_admin")):
        return inst
    allowed = managed_profile_instances(cfg, user).get(str(provider or "").strip().upper()) or []
    return normalize_instance_id(allowed[0]) if allowed else inst


def _filter_provider_names_for_request(cfg: Mapping[str, Any], request: Request | None, providers: list[str]) -> list[str]:
    user = request_user(request)
    if not user or bool(user.get("is_admin")):
        return providers
    allowed = set(managed_profile_instances(cfg, user).keys())
    return [provider for provider in providers if str(provider or "").strip().upper() in allowed]


def _filter_targets_for_request(cfg: Mapping[str, Any], request: Request | None, targets: list[dict[str, Any]]) -> list[dict[str, Any]]:
    user = request_user(request)
    if not user or bool(user.get("is_admin")):
        return targets
    return [
        target for target in targets
        if user_can_access_instance(cfg, user, target.get("provider"), target.get("instance") or "default")
    ]


def _instance_owner_labels(cfg: Mapping[str, Any], provider: Any, instance: Any) -> list[str]:
    try:
        from cw_platform.provider_instances import user_profiles_for_instance

        rows = user_profiles_for_instance(cfg, provider, instance)
    except Exception:
        return []
    labels = [str(row.get("label") or "").strip() for row in rows if isinstance(row, Mapping)]
    return sorted({label for label in labels if label})


def _shared_instance_note(cfg: Mapping[str, Any], provider: Any, instance: Any) -> dict[str, Any]:
    owners = _instance_owner_labels(cfg, provider, instance)
    return {"owners": owners, "shared": len(owners) > 1}


def _provider_instance_label(cfg: Mapping[str, Any], provider: str, instance: Any) -> str:
    inst = normalize_instance_id(instance)
    if inst != "default":
        return instance_display_label(cfg, provider, inst)
    block = get_provider_block(cfg, provider, inst)
    friendly = sanitize_instance_label(block.get("label") if isinstance(block, Mapping) else "")
    return friendly or ("Default" if inst == "default" else inst)

def _load_current_state_features(
    features: set[str] | list[str] | tuple[str, ...],
    scope: tuple[str, str] | None = None,
) -> dict[str, Any]:
    try:
        raw = StateStore(_STATE_BASE).load_state_features(features, scope=scope)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read state: {e}")
    return raw if isinstance(raw, dict) else {}


def _state_exists() -> bool:
    try:
        return crosswatch_db_path(_STATE_BASE).exists()
    except Exception:
        return False


def _state_mtime() -> int | None:
    try:
        p = crosswatch_db_path(_STATE_BASE)
        if p.exists():
            return int(p.stat().st_mtime)
    except Exception:
        pass
    return None


def _load_policy() -> dict[str, Any]:
    try:
        raw = sqlite_manual_policy.load_policy(_STATE_BASE)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read policy: {e}")
    if not isinstance(raw, dict):
        return {"version": 1, "providers": {}}
    prov = raw.get("providers")
    if not isinstance(prov, dict):
        raw["providers"] = {}
    if "version" not in raw:
        raw["version"] = 1
    return raw


def _save_policy(raw: dict[str, Any]) -> None:
    try:
        sqlite_manual_policy.save_policy(_STATE_BASE, raw)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to write policy: {e}")


def _policy_exists() -> bool:
    try:
        return sqlite_manual_policy.has_policy(_STATE_BASE)
    except Exception:
        return False


def _policy_mtime() -> int | None:
    try:
        return sqlite_manual_policy.policy_mtime(_STATE_BASE)
    except Exception:
        return None


def _policy_providers(raw: dict[str, Any]) -> list[str]:
    providers = raw.get("providers") or {}
    if not isinstance(providers, dict):
        return []
    return sorted([str(k) for k in providers.keys() if str(k).strip()])


def _union_providers(state_raw: dict[str, Any], policy_raw: dict[str, Any]) -> list[str]:
    a = _state_providers(state_raw)
    b = _policy_providers(policy_raw)
    for scoped in (policy_raw.get("pairs") or {}).values():
        b.extend(_policy_providers(scoped))
    seen: set[str] = set()
    out: list[str] = []
    for x in a + b:
        s = str(x).strip()
        if not s:
            continue
        sl = s.lower()
        if sl in seen:
            continue
        seen.add(sl)
        out.append(s)
    return out


def _merge_blocks(a: list[str], b: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for x in (a or []) + (b or []):
        s = str(x).strip()
        if not s:
            continue
        sl = s.lower()
        if sl in seen:
            continue
        seen.add(sl)
        out.append(s)
    return out



def _policy_provider_node(
    raw: dict[str, Any],
    provider: str,
    provider_instance: str | None = None,
) -> dict[str, Any] | None:
    providers = raw.get("providers") or {}
    if not isinstance(providers, dict):
        return None

    node = providers.get(provider)
    if not isinstance(node, dict):
        pl = str(provider).lower()
        for k, v in providers.items():
            if str(k).lower() == pl and isinstance(v, dict):
                node = v
                break
    if not isinstance(node, dict):
        return None

    inst = normalize_instance_id(provider_instance)
    if inst != "default":
        insts = node.get("instances") or {}
        if not isinstance(insts, dict):
            return None
        node = insts.get(inst)
        if not isinstance(node, dict):
            return None
    return node


def _load_policy_manual(
    kind: Kind,
    provider: str,
    provider_instance: str | None = None,
    raw_policy: dict[str, Any] | None = None,
    pair_id: str = "",
) -> tuple[dict[str, Any], list[str]]:
    raw = raw_policy if isinstance(raw_policy, dict) else _load_policy()
    if pair_id:
        raw = (raw.get("pairs") or {}).get(pair_id) or {}
    node = _policy_provider_node(raw, provider, provider_instance)
    if not isinstance(node, dict):
        return {}, []

    f = node.get(kind) or {}
    if not isinstance(f, dict):
        return {}, []

    blocks_raw = f.get("blocks") or []
    blocks: list[str] = []
    seen: set[str] = set()
    if isinstance(blocks_raw, (list, tuple, set)):
        for x in blocks_raw:
            s = str(x).strip()
            if not s:
                continue
            sl = s.lower()
            if sl in seen:
                continue
            seen.add(sl)
            blocks.append(s)
    elif isinstance(blocks_raw, dict):
        for k in blocks_raw.keys():
            s = str(k).strip()
            if not s:
                continue
            sl = s.lower()
            if sl in seen:
                continue
            seen.add(sl)
            blocks.append(s)

    adds_raw = f.get("adds") or {}
    adds_items: dict[str, Any] = {}
    if isinstance(adds_raw, dict):
        items = adds_raw.get("items") or {}
        if isinstance(items, dict):
            adds_items = {str(k): v for k, v in items.items()}
    return adds_items, blocks


def _save_policy_manual(
    kind: Kind,
    provider: str,
    adds_items: dict[str, Any],
    blocks: list[str],
    provider_instance: str | None = None,
    *,
    merge: bool = False,
) -> None:
    _save_policy_manual_batch([(kind, provider, adds_items, blocks, provider_instance)], merge=merge)


def _rekey_mapping_records(edits, mappings):
    out = {scope: dict(records) for scope, records in (mappings or {}).items()}
    for kind, provider, items, _blocks, instance in edits:
        records = out.get((kind, provider, normalize_instance_id(instance))) or {}
        for key in [key for key in items or {} if key in records]:
            saved_key = next(iter(_canonicalize_manual_items({key: items[key]}, kind)), key)
            if saved_key != key:
                records[saved_key] = records.pop(key)
    return out


def _save_policy_manual_batch(edits, *, merge=True, mappings=None, pair_id=""):
    from cw_platform.mapping_policy import update_mappings
    prepared = [(kind, provider, _canonicalize_manual_items(items, kind), blocks, normalize_instance_id(instance))
                for kind, provider, items, blocks, instance in edits]
    mappings = _rekey_mapping_records(edits, mappings)
    try:
        sqlite_manual_policy.update_policy(_STATE_BASE, lambda raw: update_mappings(
            raw, prepared, mappings=mappings, pair_id=pair_id, merge=merge))
    except HTTPException:
        raise
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to write policy: {e}")


def _policy_from_state() -> dict[str, Any]:
    return {"version": 1, "providers": {}}


def _merge_policy(into: dict[str, Any], src: dict[str, Any], mode: str) -> dict[str, Any]:
    if mode == "replace":
        base = {"version": 1, "providers": {}}
        prov = src.get("providers") if isinstance(src, dict) else None
        base["providers"] = prov if isinstance(prov, dict) else {}
        base["pairs"] = src.get("pairs") or {}
        return base

    out = into if isinstance(into, dict) else {"version": 1, "providers": {}}
    if "version" not in out:
        out["version"] = 1
    prov_out = out.get("providers")
    if not isinstance(prov_out, dict):
        prov_out = {}
        out["providers"] = prov_out

    for pair_id, policy in (src.get("pairs") or {}).items():
        if isinstance(policy, dict):
            pairs = out.setdefault("pairs", {})
            pairs[pair_id] = _merge_policy(pairs.get(pair_id) or {}, policy, "merge")
    if "episode_groups" in src:
        from cw_platform.episode_groups import validate_groups
        groups = {group["id"]: group for group in out.get("episode_groups") or []}
        groups.update({group["id"]: group for group in src["episode_groups"]})
        out["episode_groups"] = validate_groups(list(groups.values()))
    prov_in = src.get("providers") if isinstance(src, dict) else None
    if not isinstance(prov_in, dict):
        return out

    def _merge_feature_block(tgt: dict[str, Any], node: dict[str, Any]) -> None:
        for kind in ("watchlist", "history", "ratings", "progress", "collection"):
            f = node.get(kind)
            if not isinstance(f, dict):
                continue
            t = tgt.get(kind)
            if not isinstance(t, dict):
                t = {}
                tgt[kind] = t

            blocks_in = f.get("blocks") or []
            blocks_in_list: list[str] = []
            if isinstance(blocks_in, (list, tuple, set)):
                blocks_in_list = [str(x) for x in blocks_in]
            elif isinstance(blocks_in, dict):
                blocks_in_list = [str(x) for x in blocks_in.keys()]

            blocks_out = t.get("blocks") or []
            blocks_out_list: list[str] = []
            if isinstance(blocks_out, (list, tuple, set)):
                blocks_out_list = [str(x) for x in blocks_out]
            elif isinstance(blocks_out, dict):
                blocks_out_list = [str(x) for x in blocks_out.keys()]

            t["blocks"] = _merge_blocks(blocks_out_list, blocks_in_list)

            adds_in = f.get("adds") or {}
            items_in = adds_in.get("items") if isinstance(adds_in, dict) else None
            if isinstance(items_in, dict):
                adds_out = t.get("adds")
                if not isinstance(adds_out, dict):
                    adds_out = {}
                    t["adds"] = adds_out
                items_out = adds_out.get("items")
                if not isinstance(items_out, dict):
                    items_out = {}
                merged = _canonicalize_manual_items(dict(items_out), kind)
                for mk, mv in _canonicalize_manual_items({str(k): v for k, v in items_in.items()}, kind).items():
                    merged[mk] = _merge_manual_item(merged.get(mk), mv)
                adds_out["items"] = merged
            if isinstance(f.get("mappings"), dict):
                t["mappings"] = {**(t.get("mappings") or {}), **f["mappings"]}

    for p, node in prov_in.items():
        if not isinstance(node, dict):
            continue
        target = prov_out.get(p)
        if not isinstance(target, dict):
            target = {}
            prov_out[p] = target

        _merge_feature_block(target, node)

        insts_in = node.get("instances") or {}
        if not isinstance(insts_in, dict):
            continue

        insts_out = target.get("instances")
        if not isinstance(insts_out, dict):
            insts_out = {}
            target["instances"] = insts_out

        for inst_id, inst_node in insts_in.items():
            if not isinstance(inst_node, dict):
                continue
            tgt_inst = insts_out.get(inst_id)
            if not isinstance(tgt_inst, dict):
                tgt_inst = {}
                insts_out[inst_id] = tgt_inst
            _merge_feature_block(tgt_inst, inst_node)

    return out


def _mirror_policy_into_state(
    raw_state: dict[str, Any] | None = None,
    raw_policy: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    return raw_state if isinstance(raw_state, dict) else None

def _policy_stats(pol: dict[str, Any]) -> dict[str, int]:
    prov = pol.get("providers") or {}
    if not isinstance(prov, dict):
        return {"providers": 0, "blocks": 0, "adds": 0}
    pcount = 0
    bcount = 0
    acount = 0
    for _, node in prov.items():
        if not isinstance(node, dict):
            continue
        pcount += 1
        for kind in ("watchlist", "history", "ratings", "progress", "collection"):
            f = node.get(kind)
            if not isinstance(f, dict):
                continue
            blocks = f.get("blocks") or []
            if isinstance(blocks, (list, tuple, set)):
                bcount += len(list(blocks))
            elif isinstance(blocks, dict):
                bcount += len(list(blocks.keys()))
            adds = f.get("adds") or {}
            if isinstance(adds, dict):
                items = adds.get("items") or {}
                if isinstance(items, dict):
                    acount += len(items)
    return {"providers": pcount, "blocks": bcount, "adds": acount}

def _provider_configured(cfg: Mapping[str, Any], name: str) -> bool:
    try:
        ops = load_sync_ops(name)
    except Exception:
        return False
    if not ops or not hasattr(ops, "is_configured"):
        return False
    try:
        instances = list_instance_ids(cfg, name) or ["default"]
    except Exception:
        instances = ["default"]
    for inst in instances:
        try:
            if ops.is_configured(build_provider_config_view(cfg, name, inst)):
                return True
        except Exception:
            continue
    return False


def _always_listed_providers() -> list[str]:
    try:
        cfg = load_config() or {}
    except Exception:
        return []
    return [name for name in ("CROSSWATCH",) if _provider_configured(cfg, name)]


def _state_providers(raw: dict[str, Any]) -> list[str]:
    providers = raw.get("providers") or {}
    if not isinstance(providers, dict):
        return []
    return sorted([str(k) for k in providers.keys() if str(k).strip()])


def _state_provider_node(
    raw: dict[str, Any],
    provider: str,
    provider_instance: str | None = None,
) -> dict[str, Any] | None:
    providers = raw.get("providers") or {}
    if not isinstance(providers, dict):
        return None

    node = providers.get(provider)
    if not isinstance(node, dict):
        pl = str(provider).lower()
        for k, v in providers.items():
            if str(k).lower() == pl and isinstance(v, dict):
                node = v
                break
    if not isinstance(node, dict):
        return None

    inst = normalize_instance_id(provider_instance)
    if inst != "default":
        insts = node.get("instances") or {}
        if not isinstance(insts, dict):
            return None
        node = insts.get(inst)
        if not isinstance(node, dict):
            return None
    return node


def _load_state_items(
    kind: Kind,
    provider: str,
    provider_instance: str | None = None,
    raw_state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    raw = raw_state if isinstance(raw_state, dict) else _load_current_state_features({kind})
    node = _state_provider_node(raw, provider, provider_instance)
    items: Any = None
    if isinstance(node, dict):
        feature = node.get(kind)
        if isinstance(feature, dict):
            baseline = feature.get("baseline")
            if isinstance(baseline, dict):
                items = baseline.get("items")
    if isinstance(items, dict) and items:
        return items
    return _load_tracker_items(kind, provider, provider_instance)


def read_tracker_index(kind: str, provider_instance: str | None = None, *, rewatches: bool = True) -> dict[str, Any]:
    ops = load_sync_ops("CROSSWATCH")
    features = getattr(ops, "features", None)
    if not ops or callable(features) and not cast(Any, features() or {}).get(kind):
        raise RuntimeError("CrossWatch tracker is unavailable")
    cfg = load_config() or {}
    view = dict(build_provider_config_view(cfg, "CROSSWATCH", normalize_instance_id(provider_instance)))
    view["_cw_readonly"] = True
    if kind == "history" and rewatches:
        view["_cw_history_rewatches"] = True
    idx = ops.build_index(view, feature=kind) or {}
    if not isinstance(idx, Mapping):
        raise RuntimeError("CrossWatch tracker returned no usable inventory")
    return {str(key): dict(value) for key, value in idx.items() if isinstance(value, Mapping)}


def _load_tracker_items(kind: Kind, provider: str, provider_instance: str | None = None) -> dict[str, Any]:
    if str(provider or "").strip().upper() != "CROSSWATCH":
        return {}
    try:
        return read_tracker_index(kind, provider_instance)
    except Exception:
        return {}


def _save_state_items(kind: Kind, provider: str, items: dict[str, Any], provider_instance: str | None = None) -> None:
    StateStore(_STATE_BASE).save_feature_baseline(
        provider=provider,
        instance=normalize_instance_id(provider_instance),
        feature=kind,
        items=dict(items or {}),
    )


def _load_state_manual(
    kind: Kind,
    provider: str,
    provider_instance: str | None = None,
    raw_state: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    raw = raw_state if isinstance(raw_state, dict) else _load_current_state_features({kind})
    node = _state_provider_node(raw, provider, provider_instance)
    if not isinstance(node, dict):
        return {}, []

    manual = node.get("manual") or {}
    if not isinstance(manual, dict):
        return {}, []
    f = manual.get(kind) or {}
    if not isinstance(f, dict):
        return {}, []

    blocks_raw = f.get("blocks") or []
    blocks: list[str] = []
    seen: set[str] = set()
    if isinstance(blocks_raw, (list, tuple, set)):
        for x in blocks_raw:
            s = str(x).strip()
            if not s:
                continue
            sl = s.lower()
            if sl in seen:
                continue
            seen.add(sl)
            blocks.append(s)
    elif isinstance(blocks_raw, dict):
        for k in blocks_raw.keys():
            s = str(k).strip()
            if not s:
                continue
            sl = s.lower()
            if sl in seen:
                continue
            seen.add(sl)
            blocks.append(s)

    adds_raw = f.get("adds") or {}
    adds_items: dict[str, Any] = {}
    if isinstance(adds_raw, dict):
        items = adds_raw.get("items") or {}
        if isinstance(items, dict):
            adds_items = {str(k): v for k, v in items.items()}

    return adds_items, blocks


def _save_state_manual(
    kind: Kind,
    provider: str,
    adds_items: dict[str, Any],
    blocks: list[str],
    provider_instance: str | None = None,
) -> None:
    _save_policy_manual(kind, provider, adds_items, blocks, provider_instance)

def _normalize_kind(val: str | None) -> Kind:
    k = (val or "watchlist").strip().lower()
    if k not in ("watchlist", "history", "ratings", "progress", "collection"):
        raise HTTPException(status_code=400, detail=f"Unsupported kind: {k}")
    return k  # type: ignore[return-value]


def _playlist_endpoint(cfg: dict[str, Any], endpoint_id: str) -> dict[str, Any]:
    eid = str(endpoint_id or "").strip()
    if not eid:
        raise HTTPException(status_code=400, detail="Missing playlist endpoint")
    ep = playlists_runner.get_endpoint(cfg, eid)
    if not ep:
        raise HTTPException(status_code=404, detail="Playlist endpoint not found")
    provider = str(ep.get("provider") or "").strip().upper()
    ops = load_sync_ops(provider)
    if not ops or not supports_playlists(ops):
        raise HTTPException(status_code=400, detail=f"Provider not playlist-capable: {provider or '?'}")
    playlist_id = str(ep.get("playlist_id") or "").strip()
    if not playlist_id:
        raise HTTPException(status_code=400, detail="Playlist endpoint has no provider playlist id")
    if is_write_only_playlist(ops, playlist_id):
        raise HTTPException(status_code=400, detail="This list cannot be read, so it cannot be edited here")
    inst = normalize_instance_id(ep.get("instance"))
    view = build_provider_config_view(cfg, provider, inst)
    return {"endpoint": dict(ep), "provider": provider, "instance": inst, "playlist_id": playlist_id, "ops": ops, "view": view}


def _playlist_endpoint_rows(snap: PlaylistSnapshot) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item in snap.items or []:
        media = dict(item.item or {})
        try:
            media = minimal(media)
        except Exception:
            pass
        if item.playlist_item_id:
            media["_playlist_item_id"] = item.playlist_item_id
        if item.provider_media_id:
            media["_provider_media_id"] = item.provider_media_id
        if item.position is not None:
            media["_position"] = item.position
        key = str(item.key or canonical_key(media) or "").strip()
        if key:
            out[key] = media
    return out


def _playlist_resource_meta(resource: Any) -> dict[str, Any]:
    extra = getattr(resource, "extra", None)
    extra = extra if isinstance(extra, dict) else {}
    warnings = [str(w) for w in (extra.get("warnings") or []) if str(w).strip()]
    if extra.get("remove_warning"):
        warnings.append(str(extra.get("remove_warning")))
    seen: set[str] = set()
    warnings = [w for w in warnings if not (w in seen or seen.add(w))]
    return {
        "id": getattr(resource, "id", ""),
        "name": getattr(resource, "name", ""),
        "provider": getattr(resource, "provider", ""),
        "instance": getattr(resource, "instance", "default"),
        "kind": getattr(resource, "kind", ""),
        "can_read": bool(getattr(resource, "can_read", False)),
        "can_add": bool(getattr(resource, "can_add", False)),
        "can_remove": bool(getattr(resource, "can_remove", False)),
        "can_reorder": bool(getattr(resource, "can_reorder", False)),
        "smart": bool(getattr(resource, "is_smart", False)),
        "media_types": list(getattr(resource, "media_types", ()) or []),
        "warnings": warnings,
        "extra": dict(extra),
    }


def _playlist_clean_items(items_raw: Any) -> dict[str, dict[str, Any]]:
    items = _normalize_items(items_raw)
    out: dict[str, dict[str, Any]] = {}
    for key, raw in items.items():
        item = dict(raw) if isinstance(raw, dict) else {}
        try:
            clean = minimal(item)
        except Exception:
            clean = item
        final_key = str(canonical_key(clean) or key or "").strip()
        if final_key:
            out[final_key] = clean
    return out


def _merge_result_warnings(result: dict[str, Any], source: Any) -> None:
    raw = source.get("warnings") if isinstance(source, dict) else []
    values = [raw] if isinstance(raw, str) else list(raw or []) if isinstance(raw, list) else []
    warnings = result.setdefault("warnings", [])
    seen = {str(w) for w in warnings}
    for value in values:
        text = str(value or "").strip()
        if text and text not in seen:
            warnings.append(text)
            seen.add(text)


@router.get("/playlists/endpoints")
def api_editor_playlist_endpoints(request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config() or {}
    endpoints = _filter_targets_for_request(cfg, request, playlist_svc.list_endpoints(cfg))
    return {"ok": True, "endpoints": [ep for ep in endpoints if ep.get("can_read") is not False]}


@router.get("/playlists/{endpoint_id}")
def api_editor_playlist_endpoint(endpoint_id: str, request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config() or {}
    ctx = _playlist_endpoint(cfg, endpoint_id)
    _require_instance_scope(cfg, request, ctx["provider"], ctx["instance"])
    snap = ctx["ops"].get_playlist_snapshot(ctx["view"], ctx["playlist_id"], instance=ctx["instance"])
    if not isinstance(snap, PlaylistSnapshot):
        raise HTTPException(status_code=500, detail="Provider returned an invalid playlist snapshot")
    items = _playlist_endpoint_rows(snap)
    resource = _playlist_resource_meta(snap.resource)
    return {
        "ok": True,
        "kind": "playlist",
        "source": "playlist",
        "endpoint": ctx["endpoint"],
        "resource": resource,
        "ts": None,
        "checkpoint": snap.checkpoint,
        "count": len(items),
        "items": items,
        "original_keys": list(items.keys()),
    }


@router.post("/playlists/{endpoint_id}")
def api_editor_playlist_endpoint_save(endpoint_id: str, payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config() or {}
    ctx = _playlist_endpoint(cfg, endpoint_id)
    _require_instance_scope(cfg, request, ctx["provider"], ctx["instance"])
    snap = ctx["ops"].get_playlist_snapshot(ctx["view"], ctx["playlist_id"], instance=ctx["instance"])
    if not isinstance(snap, PlaylistSnapshot):
        raise HTTPException(status_code=500, detail="Provider returned an invalid playlist snapshot")
    resource = snap.resource
    if resource.is_smart:
        raise HTTPException(status_code=400, detail="Smart or read-only playlist endpoints cannot be edited")
    submitted = _playlist_clean_items(payload.get("items"))
    current = snap.by_key()
    current_keys = set(current.keys())
    desired_keys = list(submitted.keys())
    desired_set = set(desired_keys)
    add_keys = [k for k in desired_keys if k not in current_keys]
    remove_keys = [k for k in current_keys if k not in desired_set]
    if add_keys and not resource.can_add:
        raise HTTPException(status_code=400, detail="Playlist endpoint does not support adding items")
    if remove_keys and not resource.can_remove:
        raise HTTPException(status_code=400, detail="Playlist endpoint does not support removing items")
    result: dict[str, Any] = {
        "ok": True,
        "source": "playlist",
        "endpoint_id": endpoint_id,
        "planned_additions": len(add_keys),
        "planned_removals": len(remove_keys),
        "added": 0,
        "removed": 0,
        "reordered": 0,
        "unresolved": [],
        "warnings": list(_playlist_resource_meta(resource).get("warnings") or []),
    }
    if add_keys:
        add_res = ctx["ops"].add_playlist_items(ctx["view"], ctx["playlist_id"], [submitted[k] for k in add_keys], instance=ctx["instance"]) or {}
        result["added"] = int(add_res.get("count") or 0)
        result["unresolved"].extend(add_res.get("unresolved") or [])
        _merge_result_warnings(result, add_res)
    if remove_keys:
        remove_res = ctx["ops"].remove_playlist_items(ctx["view"], ctx["playlist_id"], [dict(current[k].item or {}) for k in remove_keys if k in current], instance=ctx["instance"]) or {}
        result["removed"] = int(remove_res.get("count") or 0)
        result["unresolved"].extend(remove_res.get("unresolved") or [])
        _merge_result_warnings(result, remove_res)
    final_order = [k for k in desired_keys if k in desired_set]
    current_order = [k for k in snap.ordered_keys() if k in desired_set]
    if resource.can_reorder and final_order and final_order != current_order:
        reorder_res = ctx["ops"].reorder_playlist_items(ctx["view"], ctx["playlist_id"], final_order, instance=ctx["instance"]) or {}
        result["reordered"] = int(reorder_res.get("reordered") or reorder_res.get("count") or 0)
        _merge_result_warnings(result, reorder_res)
    result["unresolved_count"] = len(result["unresolved"])
    result["ok"] = result["unresolved_count"] == 0
    return result

def _normalize_blocks(blocks_raw: Any) -> list[str]:
    keys: Any
    if isinstance(blocks_raw, dict):
        keys = blocks_raw.keys()
    elif isinstance(blocks_raw, (list, tuple, set)):
        keys = blocks_raw
    else:
        return []
    blocks: list[str] = []
    seen: set[str] = set()
    for x in keys:
        s = str(x).strip()
        if not s:
            continue
        sl = s.lower()
        if sl in seen:
            continue
        seen.add(sl)
        blocks.append(s)
    return blocks


@router.get("/merged")
def api_editor_merged(kind: str = "watchlist", request: Request = cast(Request, None)) -> dict[str, Any]:
    from services.editor_merged import merged_view
    return merged_view(kind, request)


@router.get("/state/providers")
def api_editor_state_providers(request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config() or {}
    state_providers = StateStore(_STATE_BASE).provider_names()
    raw_policy = _load_policy()
    providers = _union_providers({"providers": {name: {} for name in state_providers}}, raw_policy)
    known = {str(name).strip().lower() for name in providers}
    for name in _always_listed_providers():
        if name.lower() not in known:
            providers.append(name)
            known.add(name.lower())
    providers = [name for name in providers if _provider_configured(cfg, str(name).strip().upper())]
    providers = _filter_provider_names_for_request(cfg, request, providers)
    return {"providers": providers}


@router.get("/statuses")
def api_editor_statuses(provider: str, provider_instance: str | None = None, request: Request = cast(Request, None)) -> dict[str, Any]:
    from cw_platform.run_control import SyncCancelled
    from providers.sync._status_mapping import adapter_class

    cfg = load_config() or {}
    name = provider.strip().upper()
    inst = _instance_for_request(cfg, request, name, provider_instance)
    _require_instance_scope(cfg, request, name, inst)
    cls = adapter_class(name)
    if cls is None:
        return {"supported": False, "records": []}
    view = build_provider_config_view(cfg, name, inst)
    view["_cw_readonly"] = True
    view["_cw_provider_instance"] = inst
    instances = (cfg.get(name.lower()) or {}).get("instances")
    if instances:
        view[name.lower()] = {**view[name.lower()], "instances": instances}
    try:
        records = cls(view).read()
    except SyncCancelled:
        raise HTTPException(503, "Status lookup was interrupted. Refresh to retry.") from None
    except Exception:
        raise HTTPException(502, "Could not read provider statuses. Refresh to retry.") from None
    namespaces = {"tmdb", "imdb", "tvdb", "trakt", "simkl", "anilist", "mal", "kitsu", "anidb", "wetrakr"}
    return {"supported": True, "records": [
        {"media": record.media, "ids": {key: str(value) for key, value in (record.item.get("ids") or {}).items() if key in namespaces and value},
         "status": record.observation.status.value if record.observation.complete and record.observation.status else None}
        for record in records.values()
    ]}


@router.get("")
def api_editor_get_state(
    kind: str = "watchlist",
    snapshot: str | None = None,
    source: str = "state",
    provider: str | None = None,
    provider_instance: str | None = None,
    endpoint: str | None = None,
    pair_id: str = "",
    request: Request = cast(Request, None),
) -> dict[str, Any]:
    k = _normalize_kind(kind)
    src = (source or "state").strip().lower()
    if src in ("playlist", "playlists", "playlist-endpoint"):
        return api_editor_playlist_endpoint((endpoint or snapshot or "").strip(), request=request)

    from services.editor_mapping import require_mapping_pair, scope_options
    from services.episode_groups import editor_badges, editor_group_index
    cfg = load_config() or {}
    if src in ("state", "current"):
        raw_policy = _load_policy()
        chosen = (provider or "").strip()
        raw_state = None if chosen else _load_current_state_features({k})
        if raw_state is not None:
            providers = _filter_provider_names_for_request(cfg, request, [name for name in _union_providers(raw_state, raw_policy) if _provider_configured(cfg, str(name).strip().upper())])
            chosen = providers[0] if providers else ""
        if not chosen:
            return {
                "kind": k,
                "source": "state",
                "snapshot": None,
                "provider": None,
                "provider_instance": None,
                "ts": None,
                "count": 0,
                "items": {},
                "manual_adds": {},
                "manual_blocks": [],
            }

        inst = _instance_for_request(cfg, request, chosen, provider_instance)
        _require_instance_scope(cfg, request, chosen, inst)
        pair = require_mapping_pair(cfg, request, pair_id, chosen, inst, k)

        if pair:
            from cw_platform.pair_scope import pair_feature_scope
            from cw_platform.local_db import state as sqlite_state
            raw_state = sqlite_state.load_pair_state(_STATE_BASE, pair_feature_scope(cfg, pair, k, cfg["pairs"].index(pair) + 1), {k})
        elif raw_state is None:
            raw_state = _load_current_state_features({k}, (chosen, inst))
        items = _load_state_items(k, chosen, inst, raw_state=raw_state)
        inherited: dict[str, Any] = {}
        if pair_id:
            from cw_platform.mapping_policy import effective_policy
            effective = effective_policy(raw_policy, pair_id)
            effective_adds, effective_blocks = _load_policy_manual(k, chosen, inst, raw_policy=effective)
            own_adds, own_blocks = _load_policy_manual(k, chosen, inst, raw_policy=raw_policy, pair_id=pair_id)
            inherited = {key: item for key, item in effective_adds.items() if key not in own_adds}
            own_node = _policy_provider_node((raw_policy.get("pairs") or {}).get(pair_id) or {}, chosen, inst) or {}
            originals = {record.get("original_key") for record in (own_node.get(k, {}).get("mappings") or {}).values()}
            # Keep ordinary blocked rows editable. Mapping originals stay hidden;
            # their blocks are maintained with the saved correction itself.
            editable_blocks = set(own_blocks) - originals
            items = {key: item for key, item in {**items, **inherited}.items()
                     if key not in effective_blocks or key in editable_blocks}
        st_adds, st_blocks = _load_state_manual(k, chosen, inst, raw_state=raw_state) if raw_state and not pair_id else ({}, [])
        pol_adds, pol_blocks = _load_policy_manual(k, chosen, inst, raw_policy=raw_policy, pair_id=pair_id)

        manual_adds = dict(st_adds or {})
        manual_adds.update(dict(pol_adds or {}))
        manual_blocks = _merge_blocks(st_blocks or [], pol_blocks or [])
        from services.saved_mappings import correction_block_keys
        scoped_policy = (raw_policy.get("pairs") or {}).get(pair_id) or {} if pair_id else raw_policy
        scoped_node = _policy_provider_node(scoped_policy, chosen, inst) or {}
        automatic_blocks = correction_block_keys(scoped_node.get(k) or {})
        visible_keys = {key.lower() for key in [*items, *manual_adds]}
        manual_keys = {key.lower() for key in manual_adds}
        preserved_blocks = [key for key in manual_blocks if key.lower() not in automatic_blocks
                            and (key.lower() not in visible_keys or key.lower() in manual_keys)]

        ts = None
        try:
            if _state_exists():
                ts = _state_mtime()
            elif _policy_exists():
                ts = _policy_mtime()
        except Exception:
            ts = None
        from services.ignored_access import ignored_keys
        return {
            "kind": k,
            "source": "state",
            "snapshot": None,
            "provider": chosen,
            "ignored": ignored_keys(cfg, {**items, **manual_adds}, k, chosen, inst, pair_id),
            "rating_scale": rating_scale(chosen, build_provider_config_view(cfg, chosen, inst)) if k == "ratings" else None,
            "provider_instance": inst,
            "ts": ts,
            "count": len(items),
            "items": items,
            "manual_adds": manual_adds,
            "manual_blocks": manual_blocks,
            "preserved_blocks": preserved_blocks,
            "instance_sharing": _shared_instance_note(cfg, chosen, inst) if not pair_id else None,
            "pair_id": pair_id,
            "mapping_scopes": scope_options(cfg, request, chosen, inst, k),
            "mapping_origins": {**({key: "shared" for key in inherited} if pair_id else {}),
                                **{key: "pair" if pair_id else "shared" for key in manual_adds}},
            "episode_groups": editor_badges({**items, **manual_adds},
                editor_group_index(cfg, request, raw_policy, k, pair_id), [(chosen, inst)]),
        }
    if src in ("manual", "manual-overrides", "policy", "overrides"):
        raw_policy = _load_policy()
        chosen = (provider or "").strip()
        raw_state = None if chosen else _load_current_state_features({k})
        if raw_state is not None:
            providers = _filter_provider_names_for_request(cfg, request, [name for name in _union_providers(raw_state, raw_policy) if _provider_configured(cfg, str(name).strip().upper())])
            chosen = providers[0] if providers else ""
        if not chosen:
            return {
                "kind": k,
                "source": "manual",
                "snapshot": None,
                "provider": None,
                "provider_instance": None,
                "ts": None,
                "count": 0,
                "items": {},
                "manual_adds": {},
                "manual_blocks": [],
            }

        inst = _instance_for_request(cfg, request, chosen, provider_instance)
        _require_instance_scope(cfg, request, chosen, inst)
        pair = require_mapping_pair(cfg, request, pair_id, chosen, inst, k)
        if raw_state is None:
            raw_state = _load_current_state_features({k}, (chosen, inst))
        pol_adds, pol_blocks = _load_policy_manual(k, chosen, inst, raw_policy=raw_policy, pair_id=pair_id)
        if not pair_id and not pol_adds and not pol_blocks and raw_state:
            pol_adds, pol_blocks = _load_state_manual(k, chosen, inst, raw_state=raw_state)

        ts = None
        try:
            if _policy_exists():
                ts = _policy_mtime()
            elif _state_exists():
                ts = _state_mtime()
        except Exception:
            ts = None
        manual_adds = dict(pol_adds or {})
        manual_blocks = _normalize_blocks(pol_blocks or [])
        return {
            "kind": k,
            "source": "manual",
            "snapshot": None,
            "provider": chosen,
            "rating_scale": rating_scale(chosen, build_provider_config_view(cfg, chosen, inst)) if k == "ratings" else None,
            "provider_instance": inst,
            "ts": ts,
            "count": len(manual_adds),
            "items": manual_adds,
            "manual_adds": manual_adds,
            "manual_blocks": manual_blocks,
            "instance_sharing": _shared_instance_note(cfg, chosen, inst) if not pair_id else None,
            "pair_id": pair_id,
            "mapping_scopes": scope_options(cfg, request, chosen, inst, k),
            "mapping_origins": {key: "pair" if pair_id else "shared" for key in manual_adds},
            "episode_groups": editor_badges(manual_adds,
                editor_group_index(cfg, request, raw_policy, k, pair_id), [(chosen, inst)]),
        }
    raise HTTPException(status_code=400, detail=f"Unsupported source: {src}")

def _normalize_items(items: Any) -> dict[str, Any]:
    if isinstance(items, dict):
        return {str(k): v for k, v in items.items()}
    if isinstance(items, list):
        out: dict[str, Any] = {}
        for row in items:
            if not isinstance(row, dict):
                continue
            key = str(row.get("key") or "").strip()
            if not key:
                continue
            payload = {k: v for k, v in row.items() if k != "key"}
            out[key] = payload
        return out
    return {}


def _merge_manual_item(existing: Any, incoming: Any) -> dict[str, Any]:
    base = dict(existing) if isinstance(existing, dict) else {}
    nxt = dict(incoming) if isinstance(incoming, dict) else {}
    out = dict(base)
    for k, v in nxt.items():
        if k == "ids":
            continue
        if k not in out or out[k] in (None, "", [], {}):
            out[k] = v
    ids_existing = base.get("ids") if isinstance(base.get("ids"), dict) else {}
    ids_incoming = nxt.get("ids") if isinstance(nxt.get("ids"), dict) else {}
    ids_merged = merge_ids(ids_existing, ids_incoming)
    if ids_merged:
        out["ids"] = ids_merged
    return out


def _history_item_is_event(key: str, item: Mapping[str, Any]) -> bool:
    return is_history_event_key(key) or bool(item.get("_cw_rewatch_sync") is True or item.get("_cw_event_key"))


def _editor_item_key(feature: str, key: str, item: Mapping[str, Any]) -> str:
    if feature == "history" and _history_item_is_event(key, item):
        return history_sync_key(item, key, event_mode=True)
    try:
        return str(canonical_key(item) or key).strip().lower()
    except Exception:
        return str(key or "").strip().lower()


def _minimal_with_added(feature: str, item: Mapping[str, Any]) -> dict[str, Any]:
    out = minimal(item)
    if feature == "watchlist" and item.get("added_at"):
        out["added_at"] = str(item["added_at"])
    return out


def _editor_minimal_item(feature: str, key: str, item: Mapping[str, Any]) -> dict[str, Any]:
    if feature == "history" and _history_item_is_event(key, item):
        return minimal_history_item(item, key, event_mode=True)
    return _minimal_with_added(feature, item)


def _canonicalize_manual_items(items: dict[str, Any], feature: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for raw_key, raw_item in (items or {}).items():
        key = str(raw_key or "").strip()
        item = dict(raw_item) if isinstance(raw_item, dict) else {}
        final_key = _editor_item_key(feature, key, item)
        if not final_key:
            continue
        if final_key in out:
            out[final_key] = _merge_manual_item(out[final_key], item)
        else:
            out[final_key] = item
    return out


@router.post("")
def api_editor_save_state(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    kind = _normalize_kind(str(payload.get("kind") or "watchlist"))
    src = str(payload.get("source") or "state").strip().lower()
    items_raw = payload.get("items")
    items = _normalize_items(items_raw)
    if src in ("playlist", "playlists", "playlist-endpoint"):
        endpoint_id = str(payload.get("endpoint") or payload.get("snapshot") or "").strip()
        return api_editor_playlist_endpoint_save(endpoint_id, payload, request=request)

    if src in ("state", "current", "manual", "manual-overrides", "policy", "overrides"):
        cfg = load_config() or {}
        provider = str(payload.get("provider") or "").strip()
        if not provider:
            raise HTTPException(status_code=400, detail=f"Missing provider for source={src}")
        items = _canonicalize_manual_items(items, kind)

        inst = _instance_for_request(cfg, request, provider, payload.get("provider_instance"))
        _require_instance_scope(cfg, request, provider, inst)

        from services.editor_mapping import require_mapping_pair
        pair_id = str(payload.get("pair_id") or "")
        pair = require_mapping_pair(cfg, request, pair_id, provider, inst, kind)
        blocks = _normalize_blocks(payload.get("blocks"))

        from services.saved_mappings import mapping_details
        import time
        records = {}
        original_keys = payload.get("mapping_originals")
        if isinstance(original_keys, dict) and original_keys:
            baseline = _load_state_items(kind, provider, inst)
            if pair:
                from cw_platform.pair_scope import pair_feature_scope
                from cw_platform.local_db import state as sqlite_state
                raw_state = sqlite_state.load_pair_state(_STATE_BASE, pair_feature_scope(cfg, pair, kind, cfg["pairs"].index(pair) + 1), {kind})
                baseline = {**baseline, **_load_state_items(kind, provider, inst, raw_state=raw_state)}
            from cw_platform.mapping_policy import effective_policy
            previous, _ = _load_policy_manual(kind, provider, inst, raw_policy=effective_policy(_load_policy(), pair_id))
            for input_key, corrected in (payload.get("items") or {}).items():
                old_key = original_keys.get(input_key)
                original = previous.get(old_key) or baseline.get(old_key) if isinstance(old_key, str) else None
                if isinstance(original, dict) and isinstance(corrected, dict) and mapping_details(original) != mapping_details(corrected):
                    target = next(iter(_canonicalize_manual_items({input_key: corrected}, kind)), None)
                    if target:
                        records[target] = dict(original_key=old_key, original=mapping_details(original),
                                               saved_at=int(time.time()), origin="editor")
        _save_policy_manual_batch([(kind, provider, items, blocks, inst)], mappings={(kind, provider, inst): records}, pair_id=pair_id, merge=False)
        ts = None
        try:
            ts = _policy_mtime()
        except Exception:
            ts = None
        return {
            "ok": True,
            "kind": kind,
            "source": "manual" if src not in ("state", "current") else "state",
            "provider": provider,
            "provider_instance": inst,
            "count": len(items),
            "blocks": len(blocks),
            "ts": ts,
        }
    raise HTTPException(status_code=400, detail=f"Unsupported source: {src}")

@router.get("/state/manual/export")
def api_editor_state_manual_export(request: Request = cast(Request, None)) -> StreamingResponse:
    if not _is_admin_request(request):
        raise HTTPException(status_code=403, detail="profile_scope_denied")
    pol = {**_load_policy(), "media_identity": sqlite_manual_policy.MEDIA_IDENTITY}
    data = json.dumps(pol, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/json",
        headers={"Content-Disposition": "attachment; filename=crosswatch-state-policy.json"},
    )


@router.post("/state/manual/import")
async def api_editor_state_manual_import(
    mode: str = Query("merge"),
    file: UploadFile = File(...),
    request: Request = cast(Request, None),
) -> dict[str, Any]:
    if not _is_admin_request(request):
        raise HTTPException(status_code=403, detail="profile_scope_denied")
    payload = await file.read()
    try:
        incoming = json.loads(payload.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    if not isinstance(incoming, dict) or not isinstance(incoming.get("providers"), dict):
        raise HTTPException(status_code=400, detail="Invalid policy format")

    mode_n = str(mode or "merge").strip().lower()
    if mode_n not in ("merge", "replace"):
        raise HTTPException(status_code=400, detail="Invalid mode")
    if incoming.get("media_identity") != sqlite_manual_policy.MEDIA_IDENTITY:
        sqlite_manual_policy.migrate_media_policy(incoming)

    def _mutate(raw: dict[str, Any]) -> dict[str, Any]:
        merged = _merge_policy(raw, incoming, mode_n)
        raw.clear()
        raw.update(merged)
        return merged

    try:
        _raw, merged = sqlite_manual_policy.update_policy(_STATE_BASE, _mutate)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to write policy: {e}")

    stats = _policy_stats(merged)
    return {"ok": True, "mode": mode_n, **stats}

def _state_store() -> StateStore:
    return StateStore(_STATE_BASE)


def _editor_send_targets(cfg: dict[str, Any], feature: str) -> list[dict[str, Any]]:
    feat = str(feature or "").strip().lower()
    if feat == "rating":
        feat = "ratings"
    if feat not in {"watchlist", "history", "ratings", "progress", "collection"}:
        return []

    targets: list[dict[str, Any]] = []
    for provider in sync_provider_names(upper=True):
        ops = load_sync_ops(provider)
        if not ops or (feat == "collection" and _feature_write_blocked(ops, feat, "") == "read_only"):
            continue
        try:
            supported = dict(ops.features() or {})
        except Exception:
            supported = {}
        if not bool(supported.get(feat)):
            continue

        try:
            instances = list_instance_ids(cfg, provider)
        except Exception:
            instances = ["default"]

        for raw_instance in instances:
            instance = normalize_instance_id(raw_instance)
            cfg_view = build_provider_config_view(cfg, provider, instance)
            try:
                configured = bool(ops.is_configured(cfg_view))
            except Exception:
                configured = False
            if not configured:
                continue

            label = provider.title()
            try:
                label = str(ops.label() or label)
            except Exception:
                pass
            instance_label = _provider_instance_label(cfg, provider, instance)

            target = {
                "provider": provider,
                "instance": instance,
                "label": label,
                "instance_label": instance_label,
                "display": label if instance == "default" else f"{label} · {instance_label}",
                "feature": feat,
                "history_enabled": bool(supported.get("history")),
                "ratings_enabled": bool(supported.get("ratings")),
                "watchlist_enabled": bool(supported.get("watchlist")),
                "progress_enabled": bool(supported.get("progress")),
                "collection_enabled": bool(supported.get("collection")),
            }
            if feat == "history":
                target["rewatch_read"] = history_rewatch_supported(provider, ops, "read")
                target["rewatch_write"] = history_rewatch_supported(provider, ops, "write")
                target["first_watch_wipes"] = feature_flag(ops, "history", "first_watch_wipes_movie")
                target["rewatch_gate"] = _rewatch_account_gate(ops)
                target["undated_write"] = unknown_date_capabilities(ops)["write"]
                target["unknown_dates"] = unknown_date_capabilities(ops)
            if feat == "ratings":
                target["rating_scale"] = rating_scale(provider, cfg_view)
            targets.append(target)

    targets.sort(key=lambda item: (str(item.get("label") or "").lower(), str(item.get("instance") or "")))
    return targets


def _rewatch_send_item(item: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(item)
    if not out.get("watched_at") or is_history_event_key(out.get("_cw_event_key")):
        return out
    key = history_event_key(out)
    if is_history_event_key(key):
        out["_cw_event_key"] = key
        out["_cw_rewatch_sync"] = True
    return out


def _collapsed_rewatch_receipts(items: list[dict[str, Any]], result: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    keys = {str(k) for field in ("confirmed_keys", "accepted_keys", "presence_confirmed_keys", "live_confirmed_keys") for k in (result.get(field) or []) if k}
    newest: dict[str, dict[str, Any]] = {}
    for item in items:
        event_key = str(item.get("_cw_event_key") or "")
        base = base_key_from_history_event(event_key)
        if not is_history_event_key(event_key) or base not in keys:
            continue
        current = newest.get(base)
        if current is None or (history_epoch_from_item(item) or 0) >= (history_epoch_from_item(current) or 0):
            newest[base] = {k: v for k, v in item.items() if k not in {"_cw_event_key", "_cw_rewatch_sync"}}
    return newest


def _undated_history_item(item: Mapping[str, Any]) -> bool:
    return is_unknown_watch(item)


def _rewatch_account_gate(ops: Any) -> str:
    try:
        caps = ops.capabilities() or {}
    except Exception:
        return ""
    hist = caps.get("history") if isinstance(caps, Mapping) else None
    rewatches = hist.get("rewatches") if isinstance(hist, Mapping) else None
    gate = rewatches.get("account_gate") if isinstance(rewatches, Mapping) else None
    return gate if isinstance(gate, str) else ""


_ITEM_TYPE_KEYS = {"movie": "movies", "show": "shows", "tv": "shows", "anime": "shows", "season": "seasons", "episode": "episodes"}


def _feature_write_blocked(ops: Any, feature: str, media_type: str) -> str:
    try:
        caps = ops.capabilities() or {}
    except Exception:
        caps = {}
    fcaps = caps.get(feature) if isinstance(caps, Mapping) else None
    if not isinstance(fcaps, Mapping):
        return ""
    if fcaps.get("write") is False:
        return "read_only"
    types = fcaps.get("types")
    type_key = _ITEM_TYPE_KEYS.get(str(media_type or "").strip().lower())
    if type_key and isinstance(types, Mapping) and type_key in types and not types[type_key]:
        return "type_not_supported"
    return ""


def _pair_instances(cfg: Mapping[str, Any], feature: str) -> set[tuple[str, str]]:
    from cw_platform.orchestrator._pairs import _feature_list_for_pair

    out: set[tuple[str, str]] = set()
    for pair in cfg.get("pairs") or []:
        if not isinstance(pair, Mapping) or pair.get("enabled", True) is False:
            continue
        if feature not in _feature_list_for_pair(pair):
            continue
        for side in ("source", "target"):
            provider = str(pair.get(side) or "").strip().upper()
            if provider:
                out.add((provider, normalize_instance_id(pair.get(f"{side}_instance"))))
    return out


def _viewer_profile(cfg: Mapping[str, Any], request: Request | None, user_profile: str) -> str:
    from api.appAuthAPI import effective_request_profile_id

    return effective_request_profile_id(dict(cfg), request, user_profile) if request is not None else str(user_profile or "").strip()


def _profile_instances(cfg: Mapping[str, Any], profile: str) -> set[tuple[str, str]]:
    from cw_platform.provider_instances import instances_for_user_profile

    return {
        (str(provider or "").strip().upper(), normalize_instance_id(instance))
        for provider, instances in (instances_for_user_profile(cfg, profile) or {}).items()
        for instance in (instances if isinstance(instances, list) else [instances])
    }


def _owned_instances(cfg: Mapping[str, Any], request: Request | None, user_profile: str, feature: str) -> set[tuple[str, str]]:
    profile = _viewer_profile(cfg, request, user_profile)
    return _profile_instances(cfg, profile) if profile else _pair_instances(cfg, feature)


def _item_target_rows(
    cfg: Mapping[str, Any],
    request: Request | None,
    feature: str,
    media_type: str,
    anime: bool,
) -> list[tuple[dict[str, Any], str]]:
    paired = _pair_instances(cfg, feature)
    out: list[tuple[dict[str, Any], str]] = []
    for row in _filter_targets_for_request(cfg, request, _editor_send_targets(dict(cfg), feature)):
        ops = load_sync_ops(row["provider"])
        reason = _feature_write_blocked(ops, feature, media_type) if ops else "provider_unavailable"
        if not reason and not anime and adapter_flag(ops, "anime_only"):
            reason = "anime_only"
        dates = {"dated_write": watch_date_write(ops, media_type)} if feature == "history" else {}
        out.append(({**row, **dates, "in_pair": (row["provider"], row["instance"]) in paired}, reason))
    return out


def item_action_targets(
    cfg: Mapping[str, Any],
    request: Request | None,
    feature: str,
    *,
    media_type: str = "",
    anime: bool = False,
    user_profile: str = "",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    owned = _owned_instances(cfg, request, user_profile, feature)
    targets: list[dict[str, Any]] = []
    hidden: list[dict[str, Any]] = []
    for row, reason in _item_target_rows(cfg, request, feature, media_type, anime):
        if (row["provider"], row["instance"]) not in owned:
            continue
        if reason:
            hidden.append({key: row.get(key) for key in ("provider", "instance", "label", "instance_label", "display")} | {"reason": reason})
        else:
            targets.append(row)
    return targets, hidden


def item_action_others(
    cfg: Mapping[str, Any],
    request: Request | None,
    feature: str,
    *,
    media_type: str = "",
    anime: bool = False,
    user_profile: str = "",
) -> list[dict[str, Any]]:
    from cw_platform.provider_instances import user_profiles_for_instance

    if _viewer_profile(cfg, request, user_profile):
        return []
    return [
        row for row, reason in _item_target_rows(cfg, request, feature, media_type, anime)
        if not reason and not row["in_pair"] and not user_profiles_for_instance(cfg, row["provider"], row["instance"])
    ]


@router.get("/send/item-targets")
def api_editor_item_targets(
    kind: str = Query("watchlist"),
    media_type: str = Query("", max_length=20),
    anime: bool = Query(False),
    user_profile: str = Query("", max_length=120),
    request: Request = cast(Request, None),
) -> dict[str, Any]:
    cfg = load_config() or {}
    feature = _normalize_kind(kind)
    targets, hidden = item_action_targets(cfg, request, feature, media_type=media_type, anime=anime, user_profile=user_profile)
    others = item_action_others(cfg, request, feature, media_type=media_type, anime=anime, user_profile=user_profile)
    has_pair = bool(_pair_instances(cfg, feature) & _owned_instances(cfg, request, user_profile, feature))
    return {"ok": True, "kind": feature, "providers": targets, "hidden": hidden, "others": others, "has_pair": has_pair}


@router.get("/send/providers")
def api_editor_send_providers(kind: str = Query("watchlist"), request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config() or {}
    feature = _normalize_kind(kind)
    targets = _filter_targets_for_request(cfg, request, _editor_send_targets(cfg, feature))
    if feature == "history":
        targets = [_with_cloud_queue(target) for target in targets]
    return {"ok": True, "kind": feature, "providers": targets}


def _with_cloud_queue(target: dict[str, Any]) -> dict[str, Any]:
    from services import plex_cloud_worker

    if target.get("provider") != "PLEX":
        return target
    queue = plex_cloud_worker.manual_status(normalize_instance_id(target.get("instance") or "default"))
    return {**target, "cloud_queue": queue} if queue else target


@router.delete("/send/cloud-queue")
def api_editor_cancel_cloud_queue(instance: str = Query("default", max_length=120), request: Request = cast(Request, None)) -> dict[str, Any]:
    from services import plex_cloud_worker

    cfg = load_config() or {}
    target = {"provider": "PLEX", "instance": normalize_instance_id(instance or "default")}
    if not _filter_targets_for_request(cfg, request, [target]):
        raise HTTPException(status_code=404, detail="Provider profile not found")
    try:
        return {"ok": True, "removed": plex_cloud_worker.cancel_manual(target["instance"])}
    except (OSError, sqlite3.Error):
        return {"ok": False, "error": "cloud_queue_cancel_failed"}


def _split_queued(instance: str, result: dict[str, Any]) -> dict[str, Any]:
    queued = {str(key) for key, outcome in (result.get("cloud_outcomes") or {}).items() if outcome == "queued"}
    if not queued:
        return result
    from services import plex_cloud_worker

    return {
        **result,
        "skipped": max(0, int(result.get("skipped", 0) or 0) - len(queued)),
        "skipped_keys": [key for key in result.get("skipped_keys") or [] if key not in queued],
        "cloud_results": [row for row in result.get("cloud_results") or [] if row.get("outcome") != "queued"],
        "queued": len(queued),
        "queue_seconds": plex_cloud_worker.manual_status(instance).get("seconds", 0),
    }


def _trakt_keeps_one_play(cfg_view: Mapping[str, Any]) -> bool | None:
    from providers.sync._mod_TRAKT import TRAKTModule
    from providers.sync.trakt._common import watch_only_once

    return watch_only_once(TRAKTModule(cfg_view, connect=False))


@router.get("/send/history-notes")
def api_editor_history_notes(
    provider: str = Query(..., max_length=40),
    instance: str = Query("default", max_length=120),
    request: Request = cast(Request, None),
) -> dict[str, Any]:
    cfg = load_config() or {}
    prov = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance or "default")
    allowed = {(row["provider"], row["instance"]) for row in _filter_targets_for_request(cfg, request, _editor_send_targets(cfg, "history"))}
    if (prov, inst) not in allowed:
        raise HTTPException(status_code=404, detail="Provider profile not found")
    keeps_one_play: bool | None = None
    if prov == "TRAKT":
        try:
            keeps_one_play = _trakt_keeps_one_play(build_provider_config_view(cfg, prov, inst))
        except Exception:
            keeps_one_play = None
    return {"ok": True, "provider": prov, "instance": inst, "keeps_one_play": keeps_one_play}


SEND_MISSING_MAX = 1000


def _normalize_send_item(raw: Any, feature: str, *, operation: str = "add") -> dict[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    item = dict(raw)
    key = str(item.pop("key", "") or "").strip()
    if feature == "history" and is_history_event_key(key):
        item["_cw_event_key"] = key
        item["_cw_rewatch_sync"] = True
    ids = item.get("ids")
    if not isinstance(ids, dict):
        ids = {}
    ids = {str(k).lower(): v for k, v in ids.items() if v not in (None, "")}
    for id_key in ("imdb", "tmdb", "tvdb", "trakt", "simkl", "anilist", "mal"):
        val = item.get(id_key)
        if val not in (None, "") and id_key not in ids:
            ids[id_key] = val
        item.pop(id_key, None)
    if ids:
        item["ids"] = ids

    show_ids = item.get("show_ids")
    if isinstance(show_ids, dict):
        item["show_ids"] = {str(k).lower(): v for k, v in show_ids.items() if v not in (None, "")}

    typ = str(item.get("type") or "").strip().lower()
    if typ == "tv":
        typ = "show"
    if typ:
        item["type"] = typ

    title = str(item.get("title") or item.get("name") or item.get("series_title") or "").strip()
    if title:
        item["title"] = title

    if operation == "remove":
        item["key"] = key
    elif feature == "ratings":
        rating = item.get("rating", item.get("user_rating", item.get("score")))
        try:
            rating_i = float(str(rating).strip())
        except Exception:
            return None
        if isinstance(rating, bool) or not 0.5 <= rating_i <= 10 or not (rating_i * 2).is_integer():
            return None
        item["rating"] = int(rating_i) if rating_i.is_integer() else rating_i
    elif feature == "history":
        watched_at = item.get("watched_at") or item.get("last_watched_at")
        if not watched_at:
            if not _undated_history_item(item) or typ not in {"movie", "episode"}:
                return None
            item.pop("watched_at", None)
            item.pop("last_watched_at", None)
        else:
            item["watched_at"] = watched_at
    elif feature == "progress":
        has_progress = any(item.get(k) not in (None, "") for k in ("progress_ms", "progressMs", "progress", "progress_percent", "progressPercent"))
        if not has_progress:
            return None

    if not ids and not key and not title:
        return None
    return item


def _cloud_deferred(result: Mapping[str, Any]) -> set[str]:
    return {str(key) for key in result.get("deferred_keys") or []} & {str(key) for key in result.get("cloud_outcomes") or {}}


def _items_confirmed_by_send(feature: Kind, items: list[dict[str, Any]], result: Mapping[str, Any]) -> list[dict[str, Any]]:
    key_fields = (
        "confirmed_keys",
        "skipped_keys",
        "accepted_keys",
        "presence_confirmed_keys",
        "live_confirmed_keys",
        "accepted_not_seen_live_keys",
        "date_confirmed_keys",
    )
    keep: set[str] = set()
    for field in key_fields:
        values = result.get(field)
        if isinstance(values, list):
            keep.update(str(v) for v in values if v)
    cloud = set(result.get("cloud_confirmed_keys") or [])
    if keep or cloud:
        keep -= cloud | _cloud_deferred(result)
        out: list[dict[str, Any]] = []
        for item in items:
            key = _editor_item_key(feature, str(item.get("_cw_event_key") or ""), item)
            if key and key in keep:
                out.append(item)
        return out

    confirmed = int(result.get("confirmed", result.get("count", 0)) or 0)
    if confirmed <= 0:
        return []
    unresolved = {str(k) for k in result.get("unresolved_keys") or [] if k}
    left = [item for item in items if not unresolved & _send_item_keys(feature, item)]
    return left if confirmed >= len(left) else []


def _send_item_keys(feature: Kind, item: Mapping[str, Any]) -> set[str]:
    event = str(item.get("_cw_event_key") or "")
    keys = {event, _editor_item_key(feature, event, item)}
    try:
        keys.add(canonical_key(item) or "")
    except Exception:
        pass
    return {key for key in keys if key}


SEND_ISSUES_MAX = 50


def _unsupported_type_items(feature: Kind, ops: Any, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    allowed = declared_types_for(ops, "ratings") if feature == "ratings" and ops else None
    if allowed is None:
        return []
    out: list[dict[str, Any]] = []
    for item in items:
        kind = str(item.get("type") or "").strip().lower()
        if _DECLARED_TYPE_ALIASES.get(kind, kind) not in allowed:
            out.append(item)
    return out


def _saved_record_flags(feature: Kind, provider: str, instance: str, items: list[Any]) -> list[bool]:
    try:
        rows = _load_state_items(feature, provider, instance)
    except Exception:
        return [False] * len(items)
    wanted: dict[tuple[bool, str, str], set[int]] = {}
    for index, item in enumerate(items):
        movie = str(item.get("type") or "").lower() == "movie"
        for name, value in (item.get("ids") or {}).items():
            if name in {"tmdb", "imdb", "tvdb"} and value:
                wanted.setdefault((movie, name, str(value)), set()).add(index)
    found: set[int] = set()
    for row in rows.values():
        if not isinstance(row, Mapping):
            continue
        kind = str(row.get("type") or "").lower()
        ids = row.get("ids") if kind in {"movie", "show", "tv"} else row.get("show_ids")
        for name, value in (ids or {}).items():
            found |= wanted.get((kind == "movie", name, str(value)), set())
    return [index in found for index in range(len(items))]


def _watched_items(feature: Kind, ops: Any, provider: str, instance: str, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if feature != "watchlist" or not items or not feature_flag(ops, "watchlist", "excludes_watched"):
        return []
    return [item for item, watched in zip(items, _saved_record_flags("history", provider, instance, items)) if watched]


def _split_watched_skips(feature: Kind, items: list[dict[str, Any]], res: dict[str, Any]) -> tuple[dict[str, Any], list[tuple[Any, str]]]:
    keys = {str(key) for key, reason in (res.get("skipped_reasons") or {}).items() if reason == "already_watched"}
    watched = [item for item in items if _send_item_keys(feature, item) & keys] if feature == "watchlist" and keys else []
    if not watched:
        return res, []
    left = {**res, "skipped": max(0, int(res.get("skipped", 0) or 0) - len(watched)),
            "skipped_keys": [key for key in res.get("skipped_keys") or [] if str(key) not in keys]}
    return left, [(item, "already_watched") for item in watched]


def _send_issue(item: Mapping[str, Any], status: str, reason: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {"status": status, "reason": reason}
    for field in ("type", "title", "year", "season", "episode", "series_title", "show_title"):
        if item.get(field) not in (None, ""):
            out[field] = item.get(field)
    return out


def _send_issues(feature: Kind, items: list[dict[str, Any]], result: Mapping[str, Any], excluded: list[tuple[Any, Any]]) -> list[dict[str, Any]]:
    raw_details = result.get("failure_details")
    details: Mapping[str, Any] = raw_details if isinstance(raw_details, Mapping) else {}
    unresolved = {str(k) for k in result.get("unresolved_keys") or [] if k}
    skipped = {str(k) for k in result.get("skipped_keys") or [] if k}
    issues = [_send_issue(item, "excluded", str(reason or "")) for item, reason in excluded if isinstance(item, Mapping)]
    if not (details or unresolved or skipped):
        return issues[:SEND_ISSUES_MAX]
    for item in items:
        if len(issues) >= SEND_ISSUES_MAX:
            break
        keys = _send_item_keys(feature, item)
        failure = next((details[key] for key in keys if isinstance(details.get(key), Mapping)), None)
        if failure is not None or keys & unresolved:
            failure = failure or {}
            issues.append(_send_issue(item, "unresolved", str(failure.get("hint") or failure.get("reason") or "")))
        elif keys & skipped:
            issues.append(_send_issue(item, "skipped"))
    return issues


def _merge_sent_items_into_state(
    provider: str,
    instance: str,
    feature: Kind,
    items: list[dict[str, Any]],
    *,
    replace_bases: set[str] | None = None,
) -> None:
    if not items:
        return
    store = _state_store()
    inst = normalize_instance_id(instance)
    state = store.load_state_features({feature}, scope=(provider, inst)) or {}
    current = dict(_load_state_items(feature, provider, inst, raw_state=state))
    if replace_bases:
        current = {k: v for k, v in current.items() if base_key_from_history_event(k) not in replace_bases}

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for item in items:
        key = _editor_item_key(feature, str(item.get("_cw_event_key") or ""), item)
        if not key:
            continue
        known = current.get(str(key))
        try:
            current[str(key)] = _editor_minimal_item(feature, str(key), item)
        except Exception:
            current[str(key)] = dict(item)
        if feature == "watchlist":
            if known is None:
                current[str(key)].setdefault("added_at", now)
            elif known.get("added_at"):
                current[str(key)]["added_at"] = known["added_at"]

    try:
        import time as _t
        last_sync_epoch = int(_t.time())
    except Exception:
        last_sync_epoch = None
    store.save_feature_baseline(
        provider=provider,
        instance=inst,
        feature=feature,
        items=current,
        last_sync_epoch=last_sync_epoch,
    )


@router.post("/send/preview")
def api_editor_remove_preview(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    from services.editor_removal import preview_removal
    return preview_removal(payload, request)


def _emit_editor_operation(event: str, **data: Any) -> None:
    try:
        import crosswatch as CW  # type: ignore
        provider = data.get("dst") or data.get("provider") or ""
        instance = data.get("instance")
        label = f"{provider}[{instance}]" if instance else provider
        CW._append_log("SYNC", f"[EDITOR] {event} {label} {data.get('feature') or ''} count={data.get('count', data.get('attempted', ''))}")
    except Exception:
        pass


def _observed_items(
    ops: Any, provider: str, instance: str, items: list[dict[str, Any]], res: Mapping[str, Any], now: str,
) -> list[dict[str, Any]]:
    dated = {str(key) for key in res.get("date_confirmed_keys") or []}
    saved: Mapping[str, Any] | None = None
    out: list[dict[str, Any]] = []
    for item in items:
        seen = observed_watch(ops, item, now)
        if seen.get("watched_at") != item.get("watched_at"):
            key = _editor_item_key("history", "", item)
            if saved is None:
                saved = _load_state_items("history", provider, instance)
            known = (saved.get(key) or {}).get("watched_at")
            if key in dated:
                seen = dict(item)
            elif known and seen.get("watched_at"):
                seen["watched_at"] = known
        out.append(seen)
    return out


def _forget_cleared_watchlist(provider: str, instance: str, feature: Kind, items: list[dict[str, Any]]) -> None:
    from cw_platform.history_dates import watchlist_cleared_by
    from services.editor_removal import _prune_local

    ops = load_sync_ops(provider)
    gone: dict[str, dict[str, Any]] = {}
    for item in items:
        kind = str(item.get("type") or "").lower()
        if (feature == "ratings" and kind == "episode") or not watchlist_cleared_by(ops, feature, kind):
            continue
        row = {"type": "movie", "ids": dict(item.get("ids") or {})} if kind == "movie" else {
            "type": "show", "ids": dict(item.get("show_ids") or item.get("ids") or {})}
        gone[canonical_key(row)] = row
    if gone:
        _prune_local(provider, instance, "watchlist", list(gone.items()))


def _moved_off_watchlist(provider: str, instance: str, send_items: list[dict[str, Any]], res: Mapping[str, Any]) -> list[dict[str, Any]]:
    from cw_platform.history_dates import watchlist_cleared_by
    from services.editor_removal import _matches

    skipped = {str(key) for key in res.get("skipped_keys") or []} - _cloud_deferred(res)
    ops = load_sync_ops(provider)
    items = [item for item in send_items if item.get("type") == "movie" and canonical_key(item) in skipped
             and watchlist_cleared_by(ops, "history", "movie")]
    if not items:
        return []
    listed = _load_state_items("watchlist", provider, instance)
    return [item for item in items if any(_matches(canonical_key(item), item, key, row, same_account=True) for key, row in listed.items())]


def remember_sent_items(
    provider: str,
    instance: str,
    feature: Kind,
    send_items: list[dict[str, Any]],
    res: Mapping[str, Any],
    *,
    rewatch: bool = False,
) -> None:
    if not bool(res.get("ok", True)):
        return
    if int(res.get("confirmed", res.get("count", 0)) or 0) <= 0:
        try:
            moved = _moved_off_watchlist(provider, instance, send_items, res) if feature == "history" and not rewatch else []
            if moved:
                _merge_sent_items_into_state(provider, instance, feature, moved)
                _forget_cleared_watchlist(provider, instance, feature, moved)
        except Exception:
            pass
        return
    try:
        confirmed_items = _items_confirmed_by_send(feature, send_items, res)
        if rewatch:
            collapsed = _collapsed_rewatch_receipts([item for item in send_items if item not in confirmed_items], res)
            if collapsed:
                _merge_sent_items_into_state(provider, instance, feature, list(collapsed.values()), replace_bases=set(collapsed))
        if feature == "history":
            ops, now = load_sync_ops(provider), datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            confirmed_items = _observed_items(ops, provider, instance, confirmed_items, res, now)
        _merge_sent_items_into_state(provider, instance, feature, confirmed_items)
        _forget_cleared_watchlist(provider, instance, feature, confirmed_items)
    except Exception:
        pass
    confirmed_keys = [str(k) for k in (res.get("confirmed_keys") or []) if k]
    try:
        clear_blackbox_keys(provider, feature, confirmed_keys)
        clear_unresolved_all_scopes(provider, feature, confirmed_keys)
    except Exception:
        pass


@router.post("/send/missing")
def api_editor_send_missing(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    from services.copy_review import cleaned_episode_ids, possible_duplicates
    from services.editor_removal import presence_and_records, present_on_account

    feature = _normalize_kind(str(payload.get("kind") or "watchlist"))
    review = payload.get("review") is True
    raw_items = payload.get("items")
    if not isinstance(raw_items, list) or not raw_items:
        raise HTTPException(status_code=400, detail="No items selected")
    if len(raw_items) > SEND_MISSING_MAX:
        raise HTTPException(status_code=400, detail=f"Check at most {SEND_MISSING_MAX} items at once")
    selected_targets = payload.get("providers") or []
    if not isinstance(selected_targets, list) or not selected_targets:
        raise HTTPException(status_code=400, detail="No target providers selected")
    indexed = [(index, item) for index, item in ((index, _normalize_send_item(raw, feature)) for index, raw in enumerate(raw_items)) if item is not None]
    valid = {index for index, _ in indexed}
    invalid = [index for index in range(len(raw_items)) if index not in valid]
    cleaned = cleaned_episode_ids([item for _, item in indexed]) if review else {}
    cfg = load_config() or {}
    allowed = {
        (str(it.get("provider") or "").upper(), normalize_instance_id(it.get("instance") or "default"))
        for it in _filter_targets_for_request(cfg, request, _editor_send_targets(cfg, feature))
    }
    results: list[dict[str, Any]] = []
    for target_raw in selected_targets:
        if not isinstance(target_raw, Mapping):
            continue
        provider = str(target_raw.get("provider") or "").strip().upper()
        instance = normalize_instance_id(target_raw.get("instance") or "default")
        if (provider, instance) not in allowed:
            results.append({"provider": provider, "instance": instance, "ok": False, "error": "provider_not_allowed"})
            continue
        items = [item for _, item in indexed]
        try:
            if review:
                flags, records = presence_and_records(cfg, feature, provider, instance, items)
            else:
                flags, records = present_on_account(cfg, feature, provider, instance, items), {}
        except Exception:
            _emit_editor_operation("live_check_failed", dst=provider, instance=instance, feature=feature, count=len(indexed))
            results.append({"provider": provider, "instance": instance, "ok": False, "error": "live_check_failed"})
            continue
        missing = [index for (index, _), found in zip(indexed, flags) if not found]
        row: dict[str, Any] = {"provider": provider, "instance": instance, "ok": True, "missing": missing, "present": len(indexed) - len(missing)}
        if review:
            open_at = [at for at, found in enumerate(flags) if not found]
            duplicates: dict[int, dict[str, Any]] = {}
            if feature == "history":
                try:
                    duplicates = possible_duplicates(items, open_at, records)
                except Exception:
                    duplicates = {}
            row["cleaned"] = {str(indexed[at][0]): keys for at, keys in cleaned.items() if not flags[at]}
            row["duplicates"] = {str(indexed[at][0]): found for at, found in duplicates.items()}
            row["invalid"] = invalid
            if len(raw_items) > 1:
                from services.ignored_items import ignored_flags

                held = ignored_flags(_STATE_BASE, cfg, items, feature=feature, place=(provider, instance))
                row["ignored"] = [index for (index, _), found, hit in zip(indexed, flags, held) if hit and not found]
            if feature == "ratings":
                wrong = {id(item) for item in _unsupported_type_items(feature, load_sync_ops(provider), items)}
                row["unsupported"] = [index for index, item in indexed if id(item) in wrong]
        results.append(row)
    return {"ok": bool(results) and all(row["ok"] for row in results), "kind": feature, "checked": len(indexed), "results": results}


@router.post("/send")
def api_editor_send(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    from services import action_jobs

    started = action_jobs.start(request, payload, lambda body: api_editor_send(body, request), stale_views=True, audit="editor")
    if started is not None:
        return started
    operation = payload.get("operation", "add")
    if operation == "remove":
        from services.editor_removal import remove_direct, remove_selected
        if payload.get("direct") is True:
            return remove_direct(payload, request)
        return remove_selected(payload, request)
    if operation != "add":
        raise HTTPException(400, "Unknown provider operation")
    feature = _normalize_kind(str(payload.get("kind") or "watchlist"))
    raw_items = payload.get("items")
    items_in = list(raw_items.values()) if isinstance(raw_items, dict) else raw_items
    if not isinstance(items_in, list) or not items_in:
        raise HTTPException(status_code=400, detail="No items selected")

    items: list[dict[str, Any]] = []
    invalid = 0
    for raw in items_in:
        item = _normalize_send_item(raw, feature)
        if item is None:
            invalid += 1
            continue
        items.append(item)
    if not items:
        raise HTTPException(status_code=400, detail=f"No selected rows can be sent as {feature}")
    if payload.get("source") in ("hub", "editor"):
        from cw_platform.show_titles import fill_missing_show_titles

        items = fill_missing_show_titles(items)

    selected_targets = payload.get("providers") or []
    if not isinstance(selected_targets, list) or not selected_targets:
        raise HTTPException(status_code=400, detail="No target providers selected")

    dry_run = bool(payload.get("dry_run", False))
    rewatch = feature == "history" and payload.get("rewatch") is True
    cfg = load_config() or {}
    available = _filter_targets_for_request(cfg, request, _editor_send_targets(cfg, feature))
    target_map = {
        (str(it.get("provider") or "").upper(), normalize_instance_id(it.get("instance") or "default")): it
        for it in available
    }

    def _emit(event: str, **data: Any) -> None:
        _emit_editor_operation(event, **{**data, "feature": data.get("feature") or feature})

    identities: list[tuple[str, str]] = []
    for target_raw in selected_targets:
        if not isinstance(target_raw, Mapping):
            continue
        identity = (str(target_raw.get("provider") or "").strip().upper(),
                    normalize_instance_id(target_raw.get("instance") or target_raw.get("provider_instance") or "default"))
        if identity not in identities:
            identities.append(identity)

    def send_to(identity: tuple[str, str]) -> tuple[dict[str, Any], dict[str, int]]:
        provider, instance = identity
        if identity not in target_map:
            return {"provider": provider, "instance": instance, "ok": False, "error": "provider_not_allowed"}, {"errors": 1}

        ops = load_sync_ops(provider)
        if not ops:
            return {"provider": provider, "instance": instance, "ok": False, "error": "provider_unavailable"}, {"errors": 1}

        from copy import deepcopy

        account_items = deepcopy(items)
        eligible_items, unknown_skipped = split_unknown_dates(feature, ops, account_items, event_mode=rewatch,
            emit=_emit, provider=provider, instance=instance)
        for left_out, why in ((_unsupported_type_items(feature, ops, eligible_items), "unsupported_type"),
                              (_watched_items(feature, ops, provider, instance, eligible_items), "already_watched")):
            left_ids = {id(item) for item in left_out}
            eligible_items = [item for item in eligible_items if id(item) not in left_ids]
            unknown_skipped = [*unknown_skipped, *((item, why) for item in left_out)]
        if not eligible_items:
            return ({"provider": provider, "instance": instance, "ok": True,
                     "result": {"attempted": 0, "confirmed": 0, "skipped": len(unknown_skipped)},
                     "excluded": [{"item": item, "reason": reason} for item, reason in unknown_skipped],
                     "issues": _send_issues(feature, [], {}, list(unknown_skipped))},
                    {"skipped": len(unknown_skipped)})

        cfg_view = build_provider_config_view(cfg, provider, instance)
        rejected = [item for item in eligible_items if not rating_supported(provider, item.get("rating"), cfg_view)] if feature == "ratings" else []
        if len(rejected) == len(eligible_items):
            return ({"provider": provider, "instance": instance, "ok": False, "error": "unsupported_rating",
                     "rating_scale": rating_scale(provider, cfg_view), "rejected": rejected,
                     "result": {"errors": len(rejected), "confirmed": 0, "skipped": len(unknown_skipped)},
                     **({"issues": _send_issues(feature, [], {}, list(unknown_skipped))} if unknown_skipped else {})},
                    {"errors": len(rejected), "skipped": len(unknown_skipped)})
        if rewatch:
            if not history_rewatch_supported(provider, ops, "write"):
                return {"provider": provider, "instance": instance, "ok": False, "error": "rewatch_not_supported"}, {"skipped": len(items)}
            cfg_view = config_with_history_rewatches(cfg_view, True)
        send_items = [_rewatch_send_item(item) for item in eligible_items] if rewatch else eligible_items
        if rejected:
            send_items = [item for item in eligible_items if rating_supported(provider, item.get("rating"), cfg_view)]
        if provider == "PLEX" and feature == "history":
            cfg_view = deepcopy(cfg_view)
            cfg_view.setdefault("plex", {}).setdefault("history", {})["discover_fallback"] = payload.get("plex_discover_fallback") is True
            cfg_view["_cw_cloud_queue"] = instance
        if not dry_run:
            from services.editor_removal import forget_live_reads
            forget_live_reads(provider, instance, feature)
        try:
            with record_changes(), single_write(feature == "history"), manual_mode.manual(provider, instance, feature):
                res = apply_add(
                    dst_ops=ops,
                    cfg=cfg_view,
                    dst_name=provider,
                    feature=feature,
                    items=send_items,
                    dry_run=dry_run,
                    emit=_emit,
                    dbg=lambda *a, **k: None,
                    chunk_size=0,
                    chunk_pause_ms=0,
                )
        except Exception:
            return {"provider": provider, "instance": instance, "ok": False, "error": "send_failed"}, {"errors": 1}

        if not dry_run:
            res = _split_queued(instance, res)
            remember_sent_items(provider, instance, feature, send_items, res, rewatch=rewatch)
            res, watched_skips = _split_watched_skips(feature, send_items, res)
            unknown_skipped = [*unknown_skipped, *watched_skips]
        if rejected:
            res = {**res, "errors": int(res.get("errors", 0) or 0) + len(rejected), "ok": False}
        if unknown_skipped:
            res = {**res, "skipped": int(res.get("skipped", 0) or 0) + len(unknown_skipped)}
        entry = {"provider": provider, "instance": instance, "ok": bool(res.get("ok", True)), "result": res}
        if unknown_skipped:
            entry["excluded"] = [{"item": item, "reason": reason} for item, reason in unknown_skipped]
        issues = _send_issues(feature, send_items, res, list(unknown_skipped))
        if issues:
            entry["issues"] = issues
        if rejected:
            entry.update(error="unsupported_rating", rejected=rejected, rating_scale=rating_scale(provider, cfg_view))
        return entry, {key: int(res.get(key, 0) or 0) for key in ("attempted", "confirmed", "queued", "skipped", "unresolved", "errors")}

    from services.editor_removal import _by_account

    sent = _by_account(identities, send_to)
    results = [entry for entry, _ in sent]
    totals = {key: sum(int(counts.get(key, 0)) for _, counts in sent) for key in ("attempted", "confirmed", "queued", "skipped", "unresolved", "errors")}

    return {
        "ok": bool(results) and all(bool(r.get("ok")) for r in results),
        "kind": feature,
        "selected": len(items_in),
        "sent": len(items),
        "invalid": invalid,
        "dry_run": dry_run,
        "results": results,
        **totals,
    }


COPY_BATCH = 100
_COPY_FIELDS = ("confirmed", "queued", "skipped", "unresolved", "errors")


def _whole(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


@router.post("/send/copy")
def api_editor_send_copy(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    from services import action_jobs
    from services.editor_removal import _by_account

    started = action_jobs.start(request, payload, lambda body: api_editor_send_copy(body, request), stale_views=True, audit="editor")
    if started is not None:
        return started
    kind = _normalize_kind(str(payload.get("kind") or "watchlist"))
    plan: dict[tuple[str, str], Mapping[str, Any]] = {}
    for raw in payload.get("accounts") or []:
        if not isinstance(raw, Mapping):
            continue
        identity = (str(raw.get("provider") or "").strip().upper(), normalize_instance_id(raw.get("instance") or "default"))
        if identity[0] and identity not in plan:
            plan[identity] = raw
    if not plan:
        raise HTTPException(status_code=400, detail="No target providers selected")
    send_extra = {"plex_discover_fallback": kind == "history" and payload.get("plex_discover_fallback") is True,
                  "source": "hub" if payload.get("source") == "hub" else "editor"}

    def copy_one(identity: tuple[str, str]) -> dict[str, Any]:
        raw = plan[identity]
        target = {"provider": identity[0], "instance": identity[1]}
        counts = {name: _whole(raw.get(name)) for name in ("left_out", "duplicates_left", "ignored_left", "not_sent")}
        reviewed = _whole(raw.get("reviewed"))
        if raw.get("error"):
            return {**target, "ok": False, "error": str(raw.get("error"))[:80]}
        items = [item if isinstance(item, Mapping) else {} for item in raw.get("items") or []]
        if not items:
            return {**target, "ok": True, **counts, "sent": [], "result": {"confirmed": 0, "already_present": reviewed}}
        try:
            check = (api_editor_send_missing({"kind": kind, "items": items, "providers": [target]}, request).get("results") or [None])[0]
        except Exception:
            check = None
        if not isinstance(check, Mapping) or not check.get("ok"):
            error = "provider_not_allowed" if isinstance(check, Mapping) and check.get("error") == "provider_not_allowed" else "live_check_failed"
            return {**target, "ok": False, "error": error}
        todo = [index for index in check.get("missing") or [] if isinstance(index, int) and 0 <= index < len(items)]
        merged: dict[str, Any] = {**target, "ok": True, "unconfirmed": 0, "unsent": 0, **counts, "sent": [], "rejected": [], "issues": [],
                                  "result": {**dict.fromkeys(_COPY_FIELDS, 0), "already_present": reviewed + _whole(check.get("present")), "cloud_results": []}}
        failures = 0
        for at in range(0, len(todo), COPY_BATCH):
            action_jobs.account_step(identity, at, len(todo))
            chunk = todo[at:at + COPY_BATCH]
            try:
                data = api_editor_send({"kind": kind, "operation": "add", "providers": [target], "items": [items[index] for index in chunk], **send_extra}, request)
                found = data.get("results") if isinstance(data, Mapping) else None
                part: Mapping[str, Any] | None = (found[0] if isinstance(found, list) and found and isinstance(found[0], Mapping) else {})
            except Exception:
                part = None
            error = part.get("error") if part else None
            if error and error not in ("unsupported_rating", "send_failed"):
                merged.update(ok=False, error=error, unsent=len(todo) - at)
                break
            merged["sent"].extend(chunk)
            if not part or error == "send_failed":
                failures += 1
                merged["ok"] = False
                merged["unconfirmed"] += len(chunk)
                if failures >= 2:
                    merged["unsent"] = len(todo) - at - len(chunk)
                    break
                continue
            failures = 0
            raw = part.get("result")
            result: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
            found_issues = part.get("issues")
            for name in _COPY_FIELDS:
                merged["result"][name] += _whole(result.get(name))
            merged["result"]["queue_seconds"] = _whole(result.get("queue_seconds")) or merged["result"].get("queue_seconds", 0)
            merged["result"]["cloud_results"].extend(result.get("cloud_results") or [])
            merged["rejected"].extend(part.get("rejected") or [])
            merged["issues"].extend(found_issues if isinstance(found_issues, list) else [])
            if part.get("ok") is False:
                merged["ok"] = False
        action_jobs.account_step(identity, len(todo), len(todo))
        return merged

    results = _by_account(list(plan), copy_one)
    return {"ok": bool(results) and all(bool(row.get("ok")) for row in results), "kind": kind, "results": results}


@router.get("/jobs/{job_id}")
def api_editor_job(job_id: str, follow: bool = Query(False), away: bool = Query(False), request: Request = cast(Request, None)) -> JSONResponse:
    from services import action_jobs

    job = action_jobs.get(request, job_id[:64], follow=follow, away=away)
    if job is None:
        return JSONResponse({"ok": False, "error": "job_not_found"}, status_code=404, headers={"Cache-Control": "no-store"})
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@router.post("/jobs/{job_id}/stop")
def api_editor_job_stop(job_id: str, request: Request = cast(Request, None)) -> JSONResponse:
    from services import action_jobs

    if not action_jobs.stop(request, job_id[:64]):
        return JSONResponse({"ok": False, "error": "job_not_found"}, status_code=404, headers={"Cache-Control": "no-store"})
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})


def _rebuild_watchlist_wall(state: dict[str, Any]) -> None:
    providers = state.get("providers")
    if not isinstance(providers, dict):
        return

    wall: list[dict[str, Any]] = []

    def _collect_from(node: Any) -> None:
        if not isinstance(node, dict):
            return
        fentry = node.get("watchlist") or {}
        if not isinstance(fentry, dict):
            return
        base = ((fentry.get("baseline") or {}).get("items") or {})
        if not isinstance(base, dict):
            return
        for v in base.values():
            try:
                wall.append(minimal(v))
            except Exception:
                wall.append(dict(v) if isinstance(v, dict) else {"title": str(v)})

    for _, pnode in providers.items():
        _collect_from(pnode)
        insts = (pnode or {}).get("instances") if isinstance(pnode, dict) else None
        if isinstance(insts, dict):
            for _, inode in insts.items():
                _collect_from(inode)

    seen: set[str] = set()
    uniq: list[dict[str, Any]] = []
    for it in wall:
        try:
            k = canonical_key(it)
        except Exception:
            k = str(it.get("title") or "")
        if not k or k in seen:
            continue
        seen.add(k)
        uniq.append(it)
    state["wall"] = uniq


@router.get("/state/import/providers")
def api_editor_state_import_providers(request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config()
    out: list[dict[str, Any]] = []

    for name in sync_provider_names(upper=True):
        ops = load_sync_ops(name)
        if not ops:
            continue
        try:
            label = str(getattr(ops, "label", lambda: name)())
        except Exception:
            label = name
        feats = state_read_features(ops)
        try:
            inst_ids = list_instance_ids(cfg, name)
        except Exception:
            inst_ids = ["default"]
        user = request_user(request)
        if user and not bool(user.get("is_admin")):
            allowed = managed_profile_instances(cfg, user).get(str(name or "").strip().upper()) or []
            inst_ids = [inst for inst in inst_ids if normalize_instance_id(inst) in set(allowed)]
            if not inst_ids:
                continue

        configured = False
        if hasattr(ops, "is_configured"):
            for inst in inst_ids:
                try:
                    cfg_view = build_provider_config_view(cfg, name, inst)
                    configured = bool(ops.is_configured(cfg_view))
                except Exception:
                    configured = False
                if configured:
                    break
        else:
            configured = True

        out.append(
            {
                "name": name,
                "label": label or name,
                "configured": configured,
                "instances": [
                    {"id": normalize_instance_id(inst), "label": _provider_instance_label(cfg, name, inst)}
                    for inst in inst_ids
                ],
                "features": {
                    "watchlist": bool(feats.get("watchlist")),
                    "history": bool(feats.get("history")),
                    "ratings": bool(feats.get("ratings")),
                    "progress": bool(feats.get("progress")),
                    "collection": bool(feats.get("collection")),
                },
            }
        )

    out.sort(key=lambda x: (not x.get("configured"), x.get("name") or ""))
    return {"enabled": True, "providers": out}


@router.post("/state/import")
def api_editor_state_import(payload: dict[str, Any] = Body(...), request: Request = cast(Request, None)) -> dict[str, Any]:
    cfg = load_config()
    provider = str((payload or {}).get("provider") or "").strip().upper()
    provider_instance = _instance_for_request(cfg, request, provider, (payload or {}).get("provider_instance"))
    feats_in = (payload or {}).get("features")
    mode = str((payload or {}).get("mode") or "replace").strip().lower()
    dry_run = bool((payload or {}).get("dry_run") or False)

    if not provider:
        raise HTTPException(status_code=400, detail="Missing provider")
    if mode not in ("replace", "merge"):
        raise HTTPException(status_code=400, detail="Invalid mode")

    _require_instance_scope(cfg, request, provider, provider_instance)

    features: list[str]
    if isinstance(feats_in, list):
        features = [str(x).strip().lower() for x in feats_in if str(x).strip()]
    else:
        features = ["watchlist", "history", "ratings", "progress", "collection"]

    allowed = {"watchlist", "history", "ratings", "progress", "collection"}
    features = [f for f in features if f in allowed]
    if not features:
        raise HTTPException(status_code=400, detail="No features selected")

    cfg_view = build_provider_config_view(cfg, provider, provider_instance)

    ops = load_sync_ops(provider)
    if not ops:
        raise HTTPException(status_code=400, detail=f"Unknown provider: {provider}")

    if hasattr(ops, "is_configured"):
        try:
            if not ops.is_configured(cfg_view):
                raise HTTPException(status_code=400, detail=f"Provider not configured: {provider} ({provider_instance})")
        except HTTPException:
            raise
        except Exception:
            raise HTTPException(status_code=400, detail=f"Provider not configured: {provider} ({provider_instance})")

    feats_supported = state_read_features(ops)

    store = _state_store()
    state = store.load_state_features(set(features)) if not dry_run else {"providers": {}, "wall": [], "last_sync_epoch": None}

    providers_block = state.get("providers")
    if not isinstance(providers_block, dict):
        providers_block = {}
        state["providers"] = providers_block

    base_node = providers_block.setdefault(provider, {})
    if not isinstance(base_node, dict):
        base_node = {}
        providers_block[provider] = base_node

    if provider_instance == "default":
        prov_node = base_node
    else:
        insts = base_node.get("instances")
        if not isinstance(insts, dict):
            insts = {}
            base_node["instances"] = insts
        prov_node = insts.get(provider_instance)
        if not isinstance(prov_node, dict):
            prov_node = {}
            insts[provider_instance] = prov_node

    imported: dict[str, Any] = {
        "provider": provider,
        "provider_instance": provider_instance,
        "mode": mode,
        "dry_run": dry_run,
        "features": {},
    }

    import time as _t
    changed_blocks: dict[tuple[str, str, str], dict[str, Any]] = {}

    for feature in features:
        if not bool(feats_supported.get(feature)):
            imported["features"][feature] = {
                "ok": False,
                "skipped": True,
                "reason": "complete provider state unavailable",
            }
            continue

        t0 = _t.time()
        try:
            idx = dict(ops.build_index(cfg_view, feature=feature) or {})
        except Exception as e:
            imported["features"][feature] = {"ok": False, "error": str(e)}
            continue

        items_min: dict[str, Any] = {}
        for k, v in idx.items():
            try:
                items_min[str(k)] = _minimal_with_added(feature, v)
            except Exception:
                items_min[str(k)] = dict(v) if isinstance(v, dict) else {"title": str(v)}

        try:
            cp = module_checkpoint(ops, cfg_view, feature)
        except Exception:
            cp = None

        imported["features"][feature] = {
            "ok": True,
            "count": len(items_min),
            "checkpoint": cp,
            "elapsed_ms": int((_t.time() - t0) * 1000),
        }

        if dry_run:
            continue

        feat_node = prov_node.setdefault(feature, {})
        if not isinstance(feat_node, dict):
            feat_node = {}
            prov_node[feature] = feat_node

        base_feat = feat_node.setdefault("baseline", {})
        if not isinstance(base_feat, dict):
            base_feat = {}
            feat_node["baseline"] = base_feat

        if mode == "merge":
            cur = base_feat.get("items")
            cur_items = dict(cur) if isinstance(cur, dict) else {}
            for k, v in items_min.items():
                cur_items[k] = v
            base_feat["items"] = cur_items
        else:
            base_feat["items"] = items_min

        feat_node["checkpoint"] = cp
        changed_blocks[(provider, provider_instance, feature)] = feat_node

    if not dry_run:
        store.save_feature_blocks(changed_blocks, last_sync_epoch=int(_t.time()))

    return {"ok": True, **imported}
