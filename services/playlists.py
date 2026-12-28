# services/playlists.py
# CrossWatch - Playlist endpoints, mapping profiles and run service
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import json
import os
import re
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Mapping

from _logging import log as _cw_log
from cw_platform.config_base import CONFIG_BASE
from cw_platform.history_dates import adapter_flag
from cw_platform.id_map import any_key_overlap, typed_keys_for_item
from cw_platform.playlists import (
    BUILTIN_RULESETS,
    PlaylistResource,
    PlaylistAuthError,
    PlaylistItem,
    PlaylistLinkError,
    PlaylistPermissionError,
    PlaylistPlanError,
    PlaylistReadOnlyError,
    PlaylistSnapshot,
    PlaylistUnavailableError,
    PlaylistUnsupportedError,
    create_privacy_options,
    is_named_playlist_id,
    is_write_only_playlist,
    playlist_capabilities,
    resolve_create_privacy,
    supports_playlists,
    validate_ruleset,
)
from cw_platform.provider_instances import (
    build_provider_config_view,
    list_instance_ids,
    normalize_instance_id,
)
from cw_platform import playlist_exclusions as exclusions
from cw_platform import playlists_runner as runner

_MEMBERSHIP = {"add_only", "managed_only", "mirror"}
_ORDER = {"ignore", "preserve"}
_NAME_MAX = 10
_PLAYLIST_NAME_MAX = 20
_LABEL_NAME_MAX = 100
_SAFE_NAME_CHARS = " _.'-&()"


def _internal_playlist_error(action: str, exc: Exception, **extra: Any) -> dict[str, Any]:
    try:
        _cw_log(
            f"playlist {action} failed",
            level="ERROR",
            module="PLAYLISTS",
            extra={
                "action": action,
                "error_type": exc.__class__.__name__,
                **{k: v for k, v in extra.items() if v not in (None, "", [], {})},
            },
        )
    except Exception:
        pass
    return {"ok": False, "error": f"{action} failed"}


def _safe_name_error(name: Any, label: str, max_len: int) -> str:
    s = str(name or "").strip()
    if not s:
        return f"{label} required"
    if len(s) > max_len:
        return f"{label} must be {max_len} characters or fewer"
    if not s[0].isalnum():
        return f"{label} must start with a letter or number"
    if any(not (ch.isalnum() or ch in _SAFE_NAME_CHARS) for ch in s):
        return f"{label} contains unsupported characters"
    return ""


def _name_error(name: Any, label: str) -> str:
    return _safe_name_error(name, label, _NAME_MAX)


def _playlist_name_error(name: Any) -> str:
    return _safe_name_error(name, "new playlist name", _PLAYLIST_NAME_MAX)


def _new_list_name_error(name: Any, media_type: str) -> str:
    if media_type not in {"label", "tag"}:
        return _playlist_name_error(name)
    s = str(name or "").strip()
    if not s:
        return f"{media_type} name required"
    if len(s) > _LABEL_NAME_MAX:
        return f"{media_type} name must be {_LABEL_NAME_MAX} characters or fewer"
    if "|" in s or not s.isprintable():
        return f"{media_type} name contains unsupported characters"
    return ""


def _clean_target_ids(payload: Mapping[str, Any]) -> list[str]:
    raw = payload.get("target_endpoints")
    out: list[str] = []
    if isinstance(raw, list):
        for x in raw:
            s = str((x or {}).get("id") if isinstance(x, Mapping) else x).strip()
            if s and s not in out:
                out.append(s)
    return out



def _providers() -> dict[str, Any]:
    from cw_platform.orchestrator._providers import load_sync_providers

    return load_sync_providers()


def _label_for(ops: Any, provider: str) -> str:
    getter = getattr(ops, "label", None)
    if callable(getter):
        try:
            return str(getter())
        except Exception:
            pass
    return provider.title()


def _cfg_pairs(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    pairs = cfg.get("pairs")
    return [p for p in pairs if isinstance(p, dict)] if isinstance(pairs, list) else []


def _find_pair(cfg: Mapping[str, Any], pair_id: str) -> dict[str, Any] | None:
    pid = str(pair_id or "").strip()
    for p in _cfg_pairs(cfg):
        if str(p.get("id") or "") == pid:
            return p
    return None


# Providers / resources

def list_playlist_providers(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    provs = _providers()
    for name, ops in sorted(provs.items()):
        if not supports_playlists(ops):
            continue
        caps = playlist_capabilities(ops)
        label = _label_for(ops, name)
        is_conf = getattr(ops, "is_configured", None)
        pl_conf = getattr(ops, "playlists_configured", None)
        for inst in list_instance_ids(cfg, name):
            configured = True
            reason = ""
            try:
                view = build_provider_config_view(cfg, name, inst)
            except Exception:
                view = None
                configured = False
            if configured and callable(is_conf):
                try:
                    configured = bool(is_conf(view))
                except Exception:
                    configured = False
            if configured and callable(pl_conf):
                try:
                    ready = bool(pl_conf(view))
                except Exception:
                    ready = False
                if not ready:
                    configured = False
                    reason = "reconnect_required"
            row = {
                "provider": name,
                "instance": inst,
                "label": label,
                "configured": configured,
                "capabilities": caps,
                "create_endpoint_types": creatable_endpoint_types(ops),
            }
            if reason:
                row["reason"] = reason
            out.append(row)
    return out


def list_resources(cfg: Mapping[str, Any], provider: str, instance: str | None = None) -> dict[str, Any]:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    ops = _providers().get(name)
    if not ops or not supports_playlists(ops):
        return {"ok": False, "error": "provider not playlist-capable", "resources": []}
    try:
        view = build_provider_config_view(cfg, name, inst)
        resources = list(ops.list_playlist_resources(view, instance=inst) or [])
    except Exception as e:
        res = _internal_playlist_error("resource listing", e, provider=name, instance=inst)
        res["resources"] = []
        return res
    resources.extend(_saved_named_resources(cfg, name, inst, {r.id for r in resources}, ops))
    return {"ok": True, "provider": name, "instance": inst, "resources": [_resource_with_manage_flags(r, ops) for r in resources]}


def _named_resource(ep: Mapping[str, Any], provider: str, instance: str, playlist_id: str, ops: Any) -> PlaylistResource:
    return PlaylistResource(
        provider=provider,
        id=playlist_id,
        name=str(ep.get("playlist_name") or "") or playlist_id.partition(":")[2],
        instance=instance,
        can_read=not is_write_only_playlist(ops, playlist_id),
        can_add=bool(ep.get("can_add", True)),
        can_remove=bool(ep.get("can_remove", True)),
        media_types=tuple(ep.get("media_types") or ("movie", "show")),
        extra={"endpoint_type": playlist_id.partition(":")[0].lower(), "can_rename": False, "can_delete": False},
    )


def _saved_named_resources(cfg: Mapping[str, Any], provider: str, instance: str, listed: set[str], ops: Any) -> list[PlaylistResource]:
    out: dict[str, PlaylistResource] = {}
    for ep in runner.list_endpoints(cfg):
        playlist_id = str(ep.get("playlist_id") or "")
        if playlist_id in listed or not is_named_playlist_id(playlist_id):
            continue
        if str(ep.get("provider") or "").upper() != provider or normalize_instance_id(ep.get("instance")) != instance:
            continue
        out[playlist_id] = _named_resource(ep, provider, instance, playlist_id, ops)
    return list(out.values())


def _unavailable_error(exc: PlaylistUnavailableError, subject: str) -> dict[str, Any]:
    if isinstance(exc, PlaylistLinkError):
        return {"ok": False, "error": "That is not a list link this provider supports"}
    if isinstance(exc, PlaylistReadOnlyError):
        return {"ok": False, "error": f"{subject} is read only"}
    if isinstance(exc, PlaylistPlanError):
        return {"ok": False, "error": f"{subject} needs a paid plan on this provider"}
    if isinstance(exc, PlaylistAuthError):
        return {"ok": False, "error": f"{subject} cannot be read until you reconnect this provider"}
    if isinstance(exc, PlaylistPermissionError):
        return {"ok": False, "error": f"{subject} needs an admin connection on this provider"}
    return {"ok": False, "error": f"{subject} is private, deleted or no longer shared with you"}


def _resolve_resource(cfg: Mapping[str, Any], ops: Any, provider: str, instance: str, ref: str) -> PlaylistResource:
    resolver = getattr(ops, "resolve_playlist", None)
    if not callable(resolver):
        raise PlaylistLinkError("provider cannot resolve links")
    view = build_provider_config_view(cfg, provider, instance)
    res = resolver(view, ref, instance=instance)
    if not isinstance(res, PlaylistResource):
        raise PlaylistUnavailableError("list not found")
    return res


def resolve_provider_playlist(cfg: Mapping[str, Any], provider: str, instance: str | None, ref: Any) -> dict[str, Any]:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    raw = str(ref or "").strip()
    if not raw:
        return {"ok": False, "error": "list link required"}
    ops = _providers().get(name)
    if not ops or not supports_playlists(ops):
        return {"ok": False, "error": "provider not playlist-capable"}
    if not callable(getattr(ops, "resolve_playlist", None)):
        return {"ok": False, "error": "this provider cannot add lists by link"}
    try:
        res = _resolve_resource(cfg, ops, name, inst, raw)
    except PlaylistUnavailableError as e:
        return _unavailable_error(e, "That list")
    except Exception as e:
        return _internal_playlist_error("resolve", e, provider=name, instance=inst)
    return {"ok": True, "provider": name, "instance": inst, "resource": _resource_with_manage_flags(res, ops)}


def create_provider_playlist(
    cfg: Mapping[str, Any],
    provider: str,
    instance: str | None,
    playlist_name: Any,
    media_type: Any = None,
    privacy: Any = None,
) -> dict[str, Any]:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    ops = _providers().get(name)
    if not ops or not supports_playlists(ops):
        return {"ok": False, "error": "provider not playlist-capable"}
    create_name = str(playlist_name or "").strip()
    allowed_types = creatable_endpoint_types(ops)
    endpoint_type = str(media_type or allowed_types[0]).strip().lower()
    create_err = _new_list_name_error(create_name, endpoint_type)
    if create_err:
        return {"ok": False, "error": create_err}
    if endpoint_type not in allowed_types:
        label = " or ".join(allowed_types)
        return {"ok": False, "error": f"{name} can only create a {label}"}
    try:
        create_kwargs = _create_privacy_kwargs(ops, privacy, endpoint_type)
    except ValueError as e:
        return {"ok": False, "error": f"{name} {e}"}
    try:
        view = build_provider_config_view(cfg, name, inst)
        resource = ops.create_playlist(view, create_name, media_type=endpoint_type, instance=inst, **create_kwargs)
    except PlaylistPermissionError as e:
        return _unavailable_error(e, "Creating this list")
    except PlaylistUnsupportedError as e:
        return {"ok": False, "error": str(e)}
    except Exception as e:
        return _internal_playlist_error("create", e, provider=name, instance=inst, media_type=endpoint_type)
    if isinstance(resource, PlaylistResource):
        resource_data = resource.to_dict()
    elif isinstance(resource, Mapping):
        resource_data = dict(resource)
    else:
        resource_data = {"id": str(getattr(resource, "id", "") or ""), "name": str(getattr(resource, "name", create_name) or create_name)}
    resource_data.setdefault("provider", name)
    resource_data.setdefault("instance", inst)
    if isinstance(resource, (PlaylistResource, Mapping)):
        try:
            resource_data = _resource_with_manage_flags(PlaylistResource.from_dict(resource_data), ops)
        except Exception:
            resource_data = dict(resource_data)
    return {"ok": True, "provider": name, "instance": inst, "resource": resource_data}


def rename_provider_playlist(
    cfg: Mapping[str, Any],
    provider: str,
    instance: str | None,
    playlist_id: Any,
    playlist_name: Any,
) -> dict[str, Any]:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    ops = _providers().get(name)
    rename = getattr(ops, "rename_playlist", None) if ops else None
    if not ops or not supports_playlists(ops) or not callable(rename):
        return {"ok": False, "error": "provider playlist rename is not supported"}
    pid = str(playlist_id or "").strip()
    if not pid:
        return {"ok": False, "error": "playlist id required"}
    rename_name = str(playlist_name or "").strip()
    rename_err = _playlist_name_error(rename_name)
    if rename_err:
        return {"ok": False, "error": rename_err}
    try:
        view = build_provider_config_view(cfg, name, inst)
        current = _find_resource_data(ops, view, inst, pid)
        if not current:
            return {"ok": False, "error": "playlist not found"}
        if not current.get("can_rename"):
            return {"ok": False, "error": "selected playlist cannot be renamed"}
        resource = rename(view, pid, rename_name, instance=inst)
        if isinstance(resource, PlaylistResource):
            resource_data = _resource_with_manage_flags(resource, ops)
        elif isinstance(resource, Mapping):
            resource_data = _resource_with_manage_flags(PlaylistResource.from_dict(resource), ops)
        else:
            resource_data = _find_resource_data(ops, view, inst, pid) or dict(current)
            resource_data["name"] = rename_name
    except Exception as e:
        return _internal_playlist_error("rename", e, provider=name, instance=inst)
    return {"ok": True, "provider": name, "instance": inst, "resource": resource_data}


def delete_provider_playlist(
    cfg: Mapping[str, Any],
    provider: str,
    instance: str | None,
    playlist_id: Any,
) -> dict[str, Any]:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    ops = _providers().get(name)
    delete = getattr(ops, "delete_playlist", None) if ops else None
    if not ops or not supports_playlists(ops) or not callable(delete):
        return {"ok": False, "error": "provider playlist delete is not supported"}
    pid = str(playlist_id or "").strip()
    if not pid:
        return {"ok": False, "error": "playlist id required"}
    try:
        view = build_provider_config_view(cfg, name, inst)
        current = _find_resource_data(ops, view, inst, pid)
        if not current:
            return {"ok": False, "error": "playlist not found"}
        if not current.get("can_delete"):
            return {"ok": False, "error": "selected playlist cannot be deleted"}
        res = delete(view, pid, instance=inst)
    except Exception as e:
        return _internal_playlist_error("delete", e, provider=name, instance=inst)
    if isinstance(res, Mapping) and res.get("ok") is False:
        return {"ok": False, "error": str(res.get("error") or "delete failed")}
    if name == "CROSSWATCH":
        from services import published_lists

        published_lists.unpublish_list(inst, pid)
    return {"ok": True, "provider": name, "instance": inst, "playlist_id": pid}


def _resource_with_manage_flags(resource: PlaylistResource, ops: Any) -> dict[str, Any]:
    data = resource.to_dict()
    caps = playlist_capabilities(ops)
    can_manage = _resource_can_be_managed(data)
    raw_extra = data.get("extra")
    extra: Mapping[str, Any] = raw_extra if isinstance(raw_extra, Mapping) else {}
    endpoint_type = str(data.get("endpoint_type") or extra.get("endpoint_type") or "").strip().lower()
    delete_default = endpoint_type != "collection"
    data["can_rename"] = bool(can_manage and bool(extra.get("can_rename", True)) and callable(getattr(ops, "rename_playlist", None)) and caps.get("rename", True))
    data["can_delete"] = bool(can_manage and bool(extra.get("can_delete", delete_default)) and callable(getattr(ops, "delete_playlist", None)) and caps.get("delete", True))
    privacy_opts = create_privacy_options(ops, endpoint_type)
    privacy = _resource_privacy(extra, privacy_opts["values"]) if privacy_opts else ""
    if privacy:
        data["privacy"] = privacy
    data["can_edit_privacy"] = bool(
        privacy_opts
        and privacy_opts.get("editable")
        and can_manage
        and data.get("can_add")
        and extra.get("can_edit_privacy", True)
        and not extra.get("public_list")
        and endpoint_type not in _SHARED_ENDPOINT_TYPES
        and callable(getattr(ops, "update_playlist_privacy", None))
    )
    return data


_SHARED_ENDPOINT_TYPES = {"collaboration", "followed_list", "liked_list", "public_list", "share_link"}


def _resource_privacy(extra: Mapping[str, Any], values: list[str]) -> str:
    privacy = str(extra.get("privacy") or "").strip().lower()
    if privacy in values:
        return privacy
    if isinstance(extra.get("private"), bool):
        guess = "private" if extra["private"] else "public"
        return guess if guess in values else ""
    return ""


def update_provider_playlist_privacy(
    cfg: Mapping[str, Any],
    provider: str,
    instance: str | None,
    playlist_id: Any,
    privacy: Any,
) -> dict[str, Any]:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    ops = _providers().get(name)
    update = getattr(ops, "update_playlist_privacy", None) if ops else None
    if not ops or not supports_playlists(ops) or not callable(update):
        return {"ok": False, "error": "changing the privacy of this provider's lists is not supported"}
    pid = str(playlist_id or "").strip()
    if not pid:
        return {"ok": False, "error": "playlist id required"}
    wanted = str(privacy or "").strip().lower()
    try:
        view = build_provider_config_view(cfg, name, inst)
        current = _find_resource_data(ops, view, inst, pid)
        if not current:
            return {"ok": False, "error": "playlist not found"}
        if not current.get("can_edit_privacy"):
            return {"ok": False, "error": "the privacy of this list cannot be changed"}
        raw_extra = current.get("extra")
        extra: Mapping[str, Any] = raw_extra if isinstance(raw_extra, Mapping) else {}
        endpoint_type = str(current.get("endpoint_type") or extra.get("endpoint_type") or "").strip().lower()
        opts = create_privacy_options(ops, endpoint_type) or {"values": []}
        if wanted not in opts["values"]:
            return {"ok": False, "error": f"{name} privacy must be one of: {', '.join(opts['values'])}"}
        resource = update(view, pid, wanted, instance=inst)
        if isinstance(resource, PlaylistResource):
            resource_data = _resource_with_manage_flags(resource, ops)
        elif isinstance(resource, Mapping):
            resource_data = _resource_with_manage_flags(PlaylistResource.from_dict(resource), ops)
        else:
            resource_data = dict(current)
        resource_data["privacy"] = wanted
    except Exception as e:
        return _internal_playlist_error("privacy change", e, provider=name, instance=inst)
    return {"ok": True, "provider": name, "instance": inst, "resource": resource_data}


def _resource_can_be_managed(resource: Mapping[str, Any]) -> bool:
    raw_extra = resource.get("extra")
    extra: Mapping[str, Any] = raw_extra if isinstance(raw_extra, Mapping) else {}
    kind = str(resource.get("kind") or "").strip().lower()
    endpoint_type = str(resource.get("endpoint_type") or extra.get("endpoint_type") or "").strip().lower()
    source_kind = str(resource.get("source_kind") or extra.get("source_kind") or endpoint_type).strip().lower()
    if not str(resource.get("id") or "").strip():
        return False
    if bool(resource.get("smart")) or bool(resource.get("discovery")) or bool(resource.get("virtual")):
        return False
    if bool(extra.get("builtin")) or bool(extra.get("virtual")) or bool(extra.get("discovery")):
        return False
    return kind != "smart" and endpoint_type not in {"discovery", "watchlist"} and source_kind not in {"discovery", "watchlist"}


def _find_resource_data(ops: Any, view: Mapping[str, Any], instance: str, playlist_id: str) -> dict[str, Any] | None:
    for res in ops.list_playlist_resources(view, instance=instance) or []:
        raw_id = str((res.extra or {}).get("raw_id") or "").strip()
        if res.id == playlist_id or raw_id == playlist_id:
            return _resource_with_manage_flags(res, ops)
    return None


# Endpoints

def _clean_endpoint(payload: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": str(payload.get("id") or "").strip(),
        "name": str(payload.get("name") or "").strip(),
        "provider": str(payload.get("provider") or "").strip().upper(),
        "instance": normalize_instance_id(payload.get("instance")),
        "playlist_id": str(payload.get("playlist_id") or "").strip(),
        "playlist_name": str(payload.get("playlist_name") or "").strip(),
    }
    playlist_type = str(payload.get("playlist_type") or payload.get("endpoint_type") or "").strip().lower()
    if playlist_type:
        out["playlist_type"] = playlist_type
    media_types = payload.get("media_types")
    if isinstance(media_types, list):
        out["media_types"] = [str(x).strip().lower() for x in media_types if str(x).strip()]
    pending = _clean_pending_create(payload.get("pending_create"))
    if pending:
        out["pending_create"] = pending
    return out


def _clean_pending_create(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, Mapping):
        return None
    name = str(value.get("name") or "").strip()
    if not name:
        return None
    out = {"name": name, "media_type": str(value.get("media_type") or "playlist").strip().lower()}
    privacy = str(value.get("privacy") or "").strip().lower()
    if privacy:
        out["privacy"] = privacy
    return out


def _create_privacy_kwargs(ops: Any, value: Any, endpoint_type: Any) -> dict[str, Any]:
    privacy = resolve_create_privacy(ops, value, endpoint_type)
    return {"privacy": privacy} if privacy else {}


def creatable_endpoint_types(ops: Any) -> list[str]:
    caps = playlist_capabilities(ops)
    raw = caps.get("create_endpoint_types") or caps.get("endpoint_types") or ["playlist"]
    out: list[str] = []
    for x in raw if isinstance(raw, (list, tuple)) else [raw]:
        v = str(x or "").strip().lower()
        if v and v not in out:
            out.append(v)
    return out or ["playlist"]


def list_endpoints(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    provs = _providers()
    previews = _endpoint_previews()
    out: list[dict[str, Any]] = []
    for ep in runner.list_endpoints(cfg):
        ep = dict(ep)
        ep["provider_label"] = _label_for(provs.get(str(ep.get("provider") or "").upper()), str(ep.get("provider") or ""))
        preview = previews.get(str(ep.get("id") or ""))
        if isinstance(preview, Mapping) and not ep.get("missing") and all(str(preview.get(k) or "") == v for k, v in _endpoint_source(ep).items()):
            ep["preview"] = list(preview.get("items") or [])
        out.append(ep)
    return out


def provider_count_summary(cfg: Mapping[str, Any]) -> dict[str, Any]:
    counts: dict[str, int] = {}
    inst_counts: dict[str, dict[str, int]] = {}

    def add(provider: Any, instance: Any, count: Any) -> None:
        key = str(provider or "").strip().lower()
        if not key:
            return
        try:
            n = max(0, int(count or 0))
        except Exception:
            return
        inst = str(instance or "default").strip() or "default"
        counts[key] = max(int(counts.get(key) or 0), n)
        by_inst = inst_counts.setdefault(key, {})
        by_inst[inst] = max(int(by_inst.get(inst) or 0), n)

    for ep in list_endpoints(cfg):
        if not isinstance(ep, Mapping):
            continue
        raw_count = ep.get("item_count")
        if raw_count is None:
            continue
        add(ep.get("provider"), ep.get("instance"), raw_count)

    try:
        profiles = runner.list_mapping_profiles(cfg) or []
    except Exception:
        profiles = []

    for profile in profiles:
        if not isinstance(profile, Mapping):
            continue
        resolved = runner.resolve_mapping(cfg, profile)
        if not resolved:
            continue
        try:
            result = runner.load_result(resolved) or {}
        except Exception:
            result = {}
        if not isinstance(result, Mapping) or not result.get("finished_at"):
            continue
        targets = resolved.get("targets") if isinstance(resolved, Mapping) else None
        if not isinstance(targets, list) or not targets:
            continue
        per_target = result.get("per_target")
        if isinstance(per_target, list) and per_target:
            by_eid: dict[str, int] = {}
            for row in per_target:
                if not isinstance(row, Mapping):
                    continue
                eid = str(row.get("endpoint_id") or "").strip()
                if not eid:
                    continue
                count = int(row.get("current_count") or 0)
                count += int(row.get("planned_additions") or 0)
                count -= int(row.get("planned_removals") or 0)
                by_eid[eid] = max(0, count)
            for target in targets:
                if not isinstance(target, Mapping):
                    continue
                count = by_eid.get(str(target.get("endpoint_id") or "").strip())
                if count is not None:
                    add(target.get("provider"), target.get("instance"), count)
            continue
        count = int(result.get("managed_count") or result.get("target_count") or 0)
        if count <= 0:
            continue
        target = targets[0]
        if isinstance(target, Mapping):
            add(target.get("provider"), target.get("instance"), count)

    return {"providers": counts, "providers_instances": inst_counts}


def _endpoint_snapshot(cfg: Mapping[str, Any], provider: str, instance: str, playlist_id: str) -> tuple[Any, bool]:
    ops = _providers().get(str(provider or "").upper())
    if not ops or not supports_playlists(ops) or not playlist_id:
        return None, False
    try:
        view = build_provider_config_view(cfg, provider, instance)
        return ops.get_playlist_snapshot(view, playlist_id, instance=instance), False
    except (PlaylistAuthError, PlaylistPermissionError):
        return None, False
    except PlaylistUnavailableError:
        return None, True
    except Exception:
        return None, False


def _resource_meta_from(res: PlaylistResource) -> dict[str, Any]:
    extra = res.extra or {}
    out: dict[str, Any] = {
        "playlist_type": str(extra.get("endpoint_type") or res.kind or "").strip().lower(),
        "media_types": list(res.media_types or []),
        "source_kind": str(extra.get("source_kind") or extra.get("endpoint_type") or res.kind or "").strip().lower(),
        "smart": bool(res.is_smart),
        "discovery": bool(getattr(res, "is_discovery", False)),
        "virtual": bool(extra.get("virtual")),
        "can_read": bool(res.can_read),
        "can_add": bool(res.can_add),
        "can_remove": bool(res.can_remove),
        "can_reorder": bool(res.can_reorder),
        "destructive_remove": bool(extra.get("destructive_remove")),
        "remove_warning": str(extra.get("remove_warning") or "").strip(),
        "warnings": [str(w) for w in (extra.get("warnings") or []) if str(w).strip()],
        "privacy": _meta_privacy(extra),
    }
    return {k: v for k, v in out.items() if v not in ("", [], None)}


def _meta_privacy(extra: Mapping[str, Any]) -> str:
    privacy = str(extra.get("privacy") or "").strip().lower()
    if privacy:
        return privacy
    if isinstance(extra.get("private"), bool):
        return "private" if extra["private"] else "public"
    if str(extra.get("endpoint_type") or "").strip().lower() == "public_list":
        return "public"
    return ""


def _resource_meta(cfg: Mapping[str, Any], provider: str, instance: str, playlist_id: str, *, by_name: bool = False) -> dict[str, Any]:
    ops = _providers().get(str(provider or "").upper())
    if not ops or not supports_playlists(ops) or not playlist_id:
        return {}
    try:
        view = build_provider_config_view(cfg, provider, instance)
        resources = list(ops.list_playlist_resources(view, instance=instance) or [])
        for res in resources:
            raw_id = str((res.extra or {}).get("raw_id") or "").strip()
            if res.id == playlist_id or raw_id == playlist_id:
                return _resource_meta_from(res)
        if by_name and not playlist_id.isdigit():
            for res in resources:
                if res.name == playlist_id:
                    return _resource_meta_from(res)
    except Exception:
        return {}
    return {}


def _tagged_items(cfg: Mapping[str, Any], endpoint_id: str) -> list[PlaylistItem]:
    out: dict[str, PlaylistItem] = {}
    for profile in runner.list_mapping_profiles(cfg):
        if str(endpoint_id) not in _clean_target_ids(profile):
            continue
        resolved = runner.resolve_mapping(cfg, profile)
        for item in runner.known_items(resolved) if resolved else ():
            out.setdefault(item.key, item)
    return list(out.values())


def _refresh_endpoint_meta(cfg: dict[str, Any], endpoint_id: str) -> dict[str, Any] | None:
    root = runner.pl_root(cfg, create=True)
    for ep in root["endpoints"]:
        if isinstance(ep, dict) and str(ep.get("id") or "") == str(endpoint_id):
            provider = str(ep.get("provider") or "").strip().upper()
            instance = normalize_instance_id(ep.get("instance"))
            playlist_id = str(ep.get("playlist_id") or "")
            ops = _providers().get(provider)
            if is_write_only_playlist(ops, playlist_id):
                resource = _named_resource(ep, provider, instance, playlist_id, ops)
                snap = PlaylistSnapshot(resource=resource, items=_tagged_items(cfg, endpoint_id))
                ep.update(_resource_meta_from(resource))
                ep["item_count"] = len(snap.items)
                ep.pop("missing", None)
                _write_items_cache(ep, snap)
                ep["last_synced"] = int(time.time())
                return dict(ep)
            meta = _resource_meta(cfg, provider, instance, playlist_id)
            snap, missing = _endpoint_snapshot(cfg, provider, instance, playlist_id)
            snap_res = getattr(snap, "resource", None) if snap is not None else None
            if not meta and isinstance(snap_res, PlaylistResource) and not (snap_res.extra or {}).get("unresolved"):
                meta = _resource_meta_from(snap_res)
            ep.update(meta)
            if missing:
                ep["missing"] = True
                _drop_items_cache(endpoint_id)
            if snap is not None:
                ep["item_count"] = len(snap.items)
                ep.pop("missing", None)
                _write_items_cache(ep, snap)
            ep["last_synced"] = int(time.time())
            return dict(ep)
    return None


_ITEM_FIELDS = ("type", "title", "year", "ids", "season", "episode", "show_ids", "series_title", "part")
_PREVIEW_IDS = ("tmdb", "imdb", "tvdb")
_PREVIEW_SIZE = 8
_ITEMS_LOCK = threading.Lock()


def _items_dir() -> Path:
    return Path(CONFIG_BASE()) / ".cw_state" / "playlist_items"


def _items_path(endpoint_id: Any) -> Path:
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", str(endpoint_id or ""))[:64] or "_"
    return _items_dir() / f"{safe}.json"


def _previews_path() -> Path:
    return _items_dir() / "previews.json"


def _write_json_atomic(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), "utf-8")
    tmp.replace(path)


def _read_json_file(path: Path) -> Any:
    try:
        return json.loads(path.read_text("utf-8"))
    except Exception:
        return None


def _item_row(it: Any) -> dict[str, Any]:
    item = it.item if isinstance(getattr(it, "item", None), Mapping) else {}
    row = {k: item[k] for k in _ITEM_FIELDS if item.get(k) not in (None, "", {}, [])}
    if getattr(it, "key", ""):
        row["key"] = it.key
    return row


def _preview_row(row: Mapping[str, Any]) -> dict[str, Any]:
    out = {k: row[k] for k in ("type", "title", "year") if k in row}
    field = "show_ids" if str(row.get("type") or "") in ("episode", "season") else "ids"
    ids = row.get(field)
    if isinstance(ids, Mapping):
        out[field] = {k: ids[k] for k in _PREVIEW_IDS if ids.get(k) not in (None, "")}
    return out


def _endpoint_source(ep: Mapping[str, Any]) -> dict[str, str]:
    return {
        "provider": str(ep.get("provider") or "").strip().upper(),
        "instance": normalize_instance_id(ep.get("instance")),
        "playlist_id": str(ep.get("playlist_id") or ""),
    }


def _write_items_cache(ep: Mapping[str, Any], snap: Any) -> None:
    eid = str(ep.get("id") or "")
    if not eid:
        return
    rows = [_item_row(it) for it in (snap.items or [])]
    source = _endpoint_source(ep)
    fetched = int(time.time())
    try:
        with _ITEMS_LOCK:
            _write_json_atomic(_items_path(eid), {**source, "endpoint_id": eid, "fetched_at": fetched, "items": rows})
            previews = _read_json_file(_previews_path())
            previews = previews if isinstance(previews, dict) else {}
            previews[eid] = {**source, "items": [_preview_row(r) for r in rows[:_PREVIEW_SIZE]]}
            _write_json_atomic(_previews_path(), previews)
    except Exception as e:
        _internal_playlist_error("items cache", e, endpoint_id=eid)


def _drop_items_cache(endpoint_id: Any) -> None:
    eid = str(endpoint_id or "")
    try:
        with _ITEMS_LOCK:
            _items_path(eid).unlink(missing_ok=True)
            previews = _read_json_file(_previews_path())
            if isinstance(previews, dict) and eid in previews:
                previews.pop(eid, None)
                _write_json_atomic(_previews_path(), previews)
    except Exception:
        pass


def _read_items_cache(ep: Mapping[str, Any]) -> dict[str, Any] | None:
    data = _read_json_file(_items_path(ep.get("id")))
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        return None
    source = _endpoint_source(ep)
    if any(str(data.get(k) or "") != v for k, v in source.items()):
        return None
    return {"items": data["items"], "fetched_at": int(data.get("fetched_at") or 0), "count": len(data["items"])}


def _endpoint_previews() -> dict[str, Any]:
    data = _read_json_file(_previews_path())
    return data if isinstance(data, dict) else {}


def endpoint_items(cfg: dict[str, Any], endpoint_id: str, *, refresh: bool = False) -> dict[str, Any]:
    ep = runner.get_endpoint(cfg, endpoint_id)
    if not ep:
        return {"ok": False, "error": "endpoint not found"}
    if not ep.get("playlist_id"):
        return {"ok": False, "code": "not_ready", "error": "This list is not set up yet."}
    if not refresh:
        cached = _read_items_cache(ep)
        if cached is not None:
            return {"ok": True, "endpoint": ep, **cached}
    started = int(time.time())
    fresh = _refresh_endpoint_meta(cfg, endpoint_id)
    if fresh is None:
        return {"ok": False, "error": "endpoint not found"}
    _save(cfg)
    cached = _read_items_cache(fresh)
    if fresh.get("missing"):
        return {"ok": False, "code": "missing", "error": "This list no longer exists at the provider.", "endpoint": fresh}
    if cached is None or cached["fetched_at"] < started:
        return {"ok": False, "code": "unreadable", "error": "This list could not be read right now.", "endpoint": fresh}
    return {"ok": True, "endpoint": fresh, **cached}


_TITLE_KINDS = {"movie": "movie", "movies": "movie", "show": "show", "shows": "show", "tv": "show", "series": "show", "anime": "show"}
_LIBRARY_LIST_TYPES = {"playlist", "collection"}


def _title_kind(value: Any) -> str:
    return _TITLE_KINDS.get(str(value or "").strip().lower(), "")


def _title_tokens(item: Any) -> set[str]:
    if not isinstance(item, Mapping):
        return set()
    kind = _title_kind(item.get("type"))
    ids = item.get("ids")
    if not kind or not isinstance(ids, Mapping):
        return set()
    return exclusions.item_tokens({"type": kind, "ids": ids})


def _endpoint_kinds(ep: Mapping[str, Any]) -> list[str] | None:
    raw = ep.get("media_types")
    if not isinstance(raw, list) or not raw:
        return None
    return sorted({k for k in (_title_kind(t) for t in raw) if k})


def _endpoint_ref(cfg: Mapping[str, Any], endpoint_id: str) -> dict[str, str]:
    ep = runner.get_endpoint(cfg, endpoint_id) or {}
    return {
        "id": str(endpoint_id),
        "name": str(ep.get("name") or ep.get("playlist_name") or endpoint_id),
        "provider": str(ep.get("provider") or "").strip().upper(),
    }


def _merge_notes(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        entry = out.setdefault(row["code"], {"code": row["code"], "lists": []})
        for ref in row["lists"]:
            if all(r["id"] != ref["id"] for r in entry["lists"]):
                entry["lists"].append(ref)
    return list(out.values())


def _endpoint_sync_effects(cfg: Mapping[str, Any], endpoint_id: str) -> dict[str, list[dict[str, Any]]]:
    add: list[dict[str, Any]] = []
    remove: list[dict[str, Any]] = []
    mirrored: list[dict[str, str]] = []
    for m in runner.list_mapping_profiles(cfg):
        if not m.get("enabled", True):
            continue
        source = str(m.get("source_endpoint") or "").strip()
        targets = _clean_target_ids(m)
        ruleset_id = str(m.get("ruleset_id") or "").strip()
        ruleset = runner.get_ruleset(cfg, ruleset_id) if ruleset_id else None
        two_way = bool(ruleset) and str((ruleset or {}).get("direction") or "") == "bidirectional"
        if source == endpoint_id and targets:
            lists = [_endpoint_ref(cfg, t) for t in targets]
            add.append({"code": "also_added", "lists": lists})
            membership = str((ruleset or {}).get("membership") or m.get("membership") or "managed_only")
            if membership != "add_only":
                remove.append({"code": "also_removed", "lists": lists})
        elif source and endpoint_id in targets:
            src = [_endpoint_ref(cfg, source)]
            if ruleset is None and str(m.get("membership") or "") == "mirror":
                mirrored.extend(r for r in src if all(x["id"] != r["id"] for x in mirrored))
            elif two_way:
                add.append({"code": "also_added", "lists": src})
                remove.append({"code": "also_removed", "lists": src})
            elif ruleset is None:
                remove.append({"code": "comes_back", "lists": src})
    return {"add": _merge_notes(add), "remove": _merge_notes(remove), "mirrored": mirrored}


def _endpoint_can(ep: Mapping[str, Any], ops: Any, name: str) -> bool:
    if name in ep:
        return bool(ep.get(name))
    if not ops:
        return False
    return bool(playlist_capabilities(ops).get(name.removeprefix("can_"), True))


def _endpoint_write_block(ep: Mapping[str, Any], ops: Any, effects: Mapping[str, Any]) -> str:
    if ep.get("missing"):
        return "missing"
    if not str(ep.get("playlist_id") or "").strip():
        return "not_ready"
    kind = str(ep.get("playlist_type") or ep.get("source_kind") or "").strip().lower()
    if not ops or ep.get("smart") or ep.get("discovery") or kind == "discovery":
        return "read_only"
    if is_write_only_playlist(ops, ep.get("playlist_id")) or not (_endpoint_can(ep, ops, "can_add") or _endpoint_can(ep, ops, "can_remove")):
        return "read_only"
    if effects.get("mirrored"):
        return "mirror"
    return ""


def _library_only(ep: Mapping[str, Any], ops: Any) -> bool:
    kind = str(ep.get("playlist_type") or "").strip().lower()
    return bool(ops) and kind in _LIBRARY_LIST_TYPES and adapter_flag(ops, "library_presence")


def endpoint_write_info(cfg: Mapping[str, Any], endpoint_id: str) -> dict[str, Any]:
    if not runner.get_endpoint(cfg, endpoint_id):
        return {"ok": False, "code": "not_found", "error": "endpoint not found"}
    ep = _endpoint_resource_flags(cfg, endpoint_id)
    eid = str(ep.get("id") or "")
    provider = str(ep.get("provider") or "").strip().upper()
    ops = _providers().get(provider)
    effects = _endpoint_sync_effects(cfg, eid)
    blocked = _endpoint_write_block(ep, ops, effects)
    cached = _read_items_cache(ep)
    rows = (cached or {}).get("items") or []
    present = sorted({tok for row in rows for tok in _title_tokens(row)})
    return {
        "ok": True,
        "endpoint": {
            "id": eid,
            "name": str(ep.get("name") or ep.get("playlist_name") or eid),
            "playlist_name": str(ep.get("playlist_name") or ""),
            "provider": provider,
            "instance": normalize_instance_id(ep.get("instance")),
            "item_count": ep.get("item_count"),
        },
        "kinds": _endpoint_kinds(ep),
        "blocked": blocked,
        "mirrored_by": effects["mirrored"],
        "can_add": not blocked and _endpoint_can(ep, ops, "can_add"),
        "can_remove": not blocked and _endpoint_can(ep, ops, "can_remove"),
        "notes": {"add": effects["add"], "remove": effects["remove"]},
        "remove_warning": str(ep.get("remove_warning") or ""),
        "library_only": _library_only(ep, ops),
        "present": present,
        "cached": cached is not None,
        "excluded": sorted(exclusions.entry_tokens(exclusions.list_entries(cfg))),
    }


def _store_snapshot(cfg: dict[str, Any], endpoint_id: str, snap: Any) -> dict[str, Any] | None:
    root = runner.pl_root(cfg, create=True)
    for ep in root["endpoints"]:
        if isinstance(ep, dict) and str(ep.get("id") or "") == str(endpoint_id):
            ep["item_count"] = len(snap.items)
            ep.pop("missing", None)
            ep["last_synced"] = int(time.time())
            _write_items_cache(ep, snap)
            return dict(ep)
    return None


def _unavailable_reason(exc: PlaylistUnavailableError) -> str:
    if isinstance(exc, PlaylistReadOnlyError):
        return "read_only"
    if isinstance(exc, PlaylistPlanError):
        return "plan"
    if isinstance(exc, PlaylistAuthError):
        return "auth"
    if isinstance(exc, PlaylistPermissionError):
        return "permission"
    return "gone"


def _record_item_change(ep: Mapping[str, Any], action: str, item: Mapping[str, Any]) -> None:
    try:
        from cw_platform.event_archive.recorder import make_event, record_events
        from cw_platform.id_map import canonical_key

        record_events([make_event(
            hash_extra=time.time_ns(),
            event_type=f"playlist_{action}",
            feature="playlists",
            operation=action,
            direction="one_way",
            destination_provider=str(ep.get("provider") or "").strip().upper(),
            destination_instance=normalize_instance_id(ep.get("instance")),
            item_key=canonical_key(item),
            title=item.get("title"),
            year=item.get("year"),
            media_type=_title_kind(item.get("type")),
            detail={"target_playlist": str(ep.get("playlist_id") or ""), "endpoint": str(ep.get("id") or "")},
        )])
    except Exception as e:
        _internal_playlist_error("item event", e, endpoint_id=str(ep.get("id") or ""))


def change_endpoint_item(cfg: dict[str, Any], endpoint_id: str, op: str, item: Mapping[str, Any]) -> dict[str, Any]:
    action = "remove" if op == "remove" else "add"
    info = endpoint_write_info(cfg, endpoint_id)
    if not info.get("ok"):
        return info
    if info["blocked"]:
        return {"ok": False, "code": "blocked", "blocked": info["blocked"], "error": "This list cannot be changed here."}
    if not info["can_add" if action == "add" else "can_remove"]:
        return {"ok": False, "code": "blocked", "blocked": "read_only", "error": "This list cannot be changed here."}
    kind = _title_kind(item.get("type"))
    tokens = _title_tokens(item)
    if not kind or not tokens:
        return {"ok": False, "code": "bad_item", "error": "A movie or show with a TMDB or IMDb id is required."}
    kinds = info["kinds"]
    if action == "add" and kinds is not None and kind not in kinds:
        return {"ok": False, "code": "wrong_type", "error": "This list does not take this kind of title."}
    ep = runner.get_endpoint(cfg, endpoint_id) or {}
    provider = str(ep.get("provider") or "").strip().upper()
    instance = normalize_instance_id(ep.get("instance"))
    playlist_id = str(ep.get("playlist_id") or "")
    ops = _providers().get(provider)
    if not ops or not supports_playlists(ops):
        return {"ok": False, "code": "blocked", "blocked": "read_only", "error": "This list cannot be changed here."}
    view = build_provider_config_view(cfg, provider, instance)
    try:
        snap = ops.get_playlist_snapshot(view, playlist_id, instance=instance)
    except PlaylistUnavailableError as e:
        return {**_unavailable_error(e, "This list"), "code": "unavailable", "reason": _unavailable_reason(e)}
    except Exception as e:
        return {**_internal_playlist_error("item read", e, endpoint_id=endpoint_id, provider=provider), "code": "failed"}
    want = {k.lower() for k in typed_keys_for_item(item)}
    matches = [it for it in (snap.items or []) if _title_kind((it.item or {}).get("type")) == kind and any_key_overlap({k.lower() for k in runner._playlist_item_keys(it)}, want)]
    result: dict[str, Any] = {"ok": True, "op": action, "endpoint_id": str(endpoint_id), "excluded": bool(tokens & set(info["excluded"]))}
    if (action == "add" and matches) or (action == "remove" and not matches):
        fresh = _store_snapshot(cfg, endpoint_id, snap)
        _save(cfg)
        return {**result, "outcome": "present" if action == "add" else "absent", "endpoint": fresh}
    try:
        if action == "add":
            res = ops.add_playlist_items(view, playlist_id, [dict(item)], instance=instance) or {}
        else:
            res = ops.remove_playlist_items(view, playlist_id, [dict(it.item or {}) for it in matches], instance=instance) or {}
    except PlaylistUnavailableError as e:
        return {**_unavailable_error(e, "This list"), "code": "unavailable", "reason": _unavailable_reason(e)}
    except Exception as e:
        return {**_internal_playlist_error(f"item {action}", e, endpoint_id=endpoint_id, provider=provider), "code": "failed"}
    count = int(res.get("count") or 0)
    if count <= 0 or res.get("unresolved") or res.get("ok") is False or res.get("capacity"):
        return {**result, "ok": False, "code": "not_taken", "library_only": info["library_only"], "endpoint": dict(ep), "error": "The service did not accept this change."}
    if action == "add":
        snap.items = [*(snap.items or []), PlaylistItem.from_media(item)]
    else:
        gone = {id(it) for it in matches}
        snap.items = [it for it in (snap.items or []) if id(it) not in gone]
    fresh = _store_snapshot(cfg, endpoint_id, snap)
    _save(cfg)
    _record_item_change(ep, action, item if action == "add" else (matches[0].item or item))
    return {**result, "outcome": "added" if action == "add" else "removed", "endpoint": fresh}


def sync_endpoint(cfg: dict[str, Any], endpoint_id: str) -> dict[str, Any]:
    ep = _refresh_endpoint_meta(cfg, endpoint_id)
    if ep is None:
        return {"ok": False, "error": "endpoint not found"}
    _save(cfg)
    return {"ok": True, "endpoint": ep}


def refresh_mapping_endpoints(cfg: dict[str, Any], mapping: Mapping[str, Any], *, save: bool = True) -> dict[str, Any]:
    ids: list[str] = []
    source_id = str(mapping.get("source_endpoint") or "").strip()
    if source_id:
        ids.append(source_id)
    for target_id in _clean_target_ids(mapping):
        if target_id and target_id not in ids:
            ids.append(target_id)
    refreshed = [_refresh_endpoint_meta(cfg, endpoint_id) for endpoint_id in ids]
    endpoints = [ep for ep in refreshed if ep]
    if save and endpoints:
        _save(cfg)
    return {"ok": True, "endpoints": endpoints}


def activity(cfg: Mapping[str, Any], *, limit: int | None = 25) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for ep in list_endpoints(cfg):
        ts = ep.get("last_synced")
        if ts:
            rows.append({
                "ts": int(ts), "type": "Sync", "status": "completed",
                "endpoint_id": str(ep.get("id") or ""),
                "provider": str(ep.get("provider") or "").strip().upper(),
                "instance": normalize_instance_id(ep.get("instance")),
                "label": f"{ep.get('provider_label') or ep.get('provider')} · {ep.get('name')}",
                "details": (f"{ep.get('item_count')} items" if ep.get("item_count") is not None else ""),
            })
    for m in list_mappings(cfg):
        r = m.get("last_result") or {}
        if isinstance(r, Mapping) and r.get("finished_at"):
            finished_at = int(r.get("finished_at") or 0)
            src = (m.get("source") or {}).get("label"); dst = (m.get("target") or {}).get("label")
            ruleset_name = (m.get("ruleset") or {}).get("name") or r.get("ruleset_id") or "direct"
            target_count = len(m.get("targets") or [])
            unresolved = int(r.get("unresolved_count") or 0)
            has_warning = unresolved > 0 or bool(r.get("warnings"))
            has_error = bool(r.get("capacity_error")) or bool(r.get("errors")) or (r.get("ok") is False and not has_warning)
            rows.append({
                "ts": finished_at, "type": "Run", "status": "error" if has_error else "warning" if has_warning else "completed",
                "mapping_id": str(m.get("id") or ""),
                "source_endpoint": str(m.get("source_endpoint") or ""),
                "target_endpoints": [str(x) for x in (m.get("target_endpoints") or []) if str(x)],
                "source": {
                    "provider": str((m.get("source") or {}).get("provider") or "").strip().upper(),
                    "instance": normalize_instance_id((m.get("source") or {}).get("instance")),
                },
                "targets": [
                    {
                        "provider": str((target or {}).get("provider") or "").strip().upper(),
                        "instance": normalize_instance_id((target or {}).get("instance")),
                    }
                    for target in (m.get("targets") or [])
                    if isinstance(target, Mapping)
                ],
                "ruleset": ruleset_name,
                "target_count": target_count,
                "added": int(r.get("added", 0)),
                "updated": int(r.get("updated", 0)),
                "removed": int(r.get("removed", 0)),
                "skipped": int(r.get("skipped", 0)),
                "unresolved": unresolved,
                "label": f"{m.get('id')} · {src} → {dst}",
                "details": f"{(m.get('ruleset') or {}).get('name') or r.get('ruleset_id') or 'direct'}, {len(m.get('targets') or [])} target(s), +{int(r.get('added', 0))}/-{int(r.get('removed', 0))}" + (f", {unresolved} unresolved" if unresolved else "") + (", capacity error" if r.get("capacity_error") else ""),
            })
    rows.sort(key=lambda x: x["ts"], reverse=True)
    if limit is None:
        return rows
    return rows[: max(1, int(limit))]


def clear_activity(cfg: dict[str, Any]) -> dict[str, Any]:
    root = runner.pl_root(cfg, create=True)
    removed = 0
    for ep in root.get("endpoints", []):
        if isinstance(ep, dict) and "last_synced" in ep:
            ep.pop("last_synced", None)
            removed += 1
    for mapping in root.get("mappings", []):
        if isinstance(mapping, dict):
            had_result = "last_result" in mapping
            if had_result:
                mapping.pop("last_result", None)
            resolved = runner.resolve_mapping(cfg, mapping)
            if resolved:
                had_result = runner.clear_result(resolved) or had_result
            if had_result:
                removed += 1
    if removed:
        _save(cfg)
    return {"ok": True, "removed": removed, "activity": activity(cfg), "overview": overview(cfg)}


def upsert_endpoint(cfg: dict[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    clean = _clean_endpoint(payload)
    name_err = _name_error(clean["name"], "endpoint name")
    if name_err:
        return {"ok": False, "error": name_err}
    if not clean["provider"]:
        return {"ok": False, "error": "provider required"}
    ops = _providers().get(clean["provider"])
    if not ops or not supports_playlists(ops):
        return {"ok": False, "error": "provider not playlist-capable"}

    pending = clean.get("pending_create")
    if isinstance(pending, Mapping) and pending.get("privacy"):
        try:
            resolve_create_privacy(ops, pending.get("privacy"), pending.get("media_type"))
        except ValueError as e:
            return {"ok": False, "error": f"{clean['provider']} {e}"}
    create = bool(payload.get("create"))
    create_name = str(payload.get("create_name") or clean["name"] or "").strip()
    if create and not clean["playlist_id"]:
        allowed_types = creatable_endpoint_types(ops)
        media_type = str(payload.get("media_type") or allowed_types[0]).strip().lower()
        create_err = _new_list_name_error(create_name, media_type)
        if create_err:
            return {"ok": False, "error": create_err}
        if media_type not in allowed_types:
            label = " or ".join(allowed_types)
            return {"ok": False, "error": f"{clean['provider']} can only create a {label}"}
        clean["playlist_type"] = media_type
        try:
            create_kwargs = _create_privacy_kwargs(ops, payload.get("privacy"), media_type)
        except ValueError as e:
            return {"ok": False, "error": f"{clean['provider']} {e}"}
        try:
            view = build_provider_config_view(cfg, clean["provider"], clean["instance"])
            res = ops.create_playlist(view, create_name, media_type=media_type, instance=clean["instance"], **create_kwargs)
            clean["playlist_id"] = res.id
            clean["playlist_name"] = clean["playlist_name"] or res.name
        except PlaylistPermissionError as e:
            return _unavailable_error(e, "Creating this list")
        except PlaylistUnsupportedError as e:
            return {"ok": False, "error": str(e)}
        except Exception as e:
            return _internal_playlist_error(
                "create",
                e,
                provider=clean["provider"],
                instance=clean["instance"],
                media_type=media_type,
            )

    pid = clean["playlist_id"]
    resolvable = bool(pid) and callable(getattr(ops, "resolve_playlist", None))
    known_meta = _resource_meta(cfg, clean["provider"], clean["instance"], pid, by_name=True) if resolvable and "/" not in pid else {}
    if known_meta:
        clean.update(known_meta)
    elif resolvable:
        try:
            linked = _resolve_resource(cfg, ops, clean["provider"], clean["instance"], pid)
        except PlaylistUnavailableError as e:
            return _unavailable_error(e, "That list")
        except Exception as e:
            return _internal_playlist_error("resolve", e, provider=clean["provider"], instance=clean["instance"])
        clean.update(_resource_meta_from(linked))
        clean["playlist_id"] = linked.id
        clean["playlist_name"] = clean["playlist_name"] or linked.name

    if not (clean["playlist_id"] or clean.get("pending_create")):
        return {"ok": False, "error": "playlist required"}
    root = runner.pl_root(cfg, create=True)
    endpoints = root["endpoints"]
    if clean["id"]:
        for i, ep in enumerate(endpoints):
            if isinstance(ep, Mapping) and str(ep.get("id") or "") == clean["id"]:
                if not clean["playlist_id"] and not clean.get("pending_create"):
                    carried = _clean_pending_create(ep.get("pending_create"))
                    if carried:
                        clean["pending_create"] = carried
                endpoints[i] = clean
                out = _refresh_endpoint_meta(cfg, clean["id"]) or clean
                _refresh_mapping_pairs_for_endpoint(cfg, clean["id"])
                _save(cfg)
                return {"ok": True, "endpoint": out, "created": False}
    clean["id"] = runner.next_id(endpoints, runner.ENDPOINT_PREFIX)
    endpoints.append(clean)
    out = _refresh_endpoint_meta(cfg, clean["id"]) or clean
    _save(cfg)
    return {"ok": True, "endpoint": out, "created": True}


def delete_endpoint(cfg: dict[str, Any], endpoint_id: str) -> dict[str, Any]:
    eid = str(endpoint_id or "").strip()
    used_by = [
        str(m.get("id"))
        for m in runner.list_mapping_profiles(cfg)
        if str(m.get("source_endpoint") or "") == eid or eid in _clean_target_ids(m)
    ]
    if used_by:
        return {"ok": False, "error": f"endpoint in use by {', '.join(used_by)}"}
    root = runner.pl_root(cfg, create=True)
    before = len(root["endpoints"])
    root["endpoints"] = [e for e in root["endpoints"] if str((e or {}).get("id") or "") != eid]
    if len(root["endpoints"]) == before:
        return {"ok": False, "error": "endpoint not found"}
    _save(cfg)
    _drop_items_cache(eid)
    return {"ok": True}


# Mapping profiles

def _clean_mapping(payload: Mapping[str, Any]) -> dict[str, Any]:
    membership = str(payload.get("membership") or "").strip().lower()
    if membership not in _MEMBERSHIP:
        membership = "managed_only"
    order = str(payload.get("order") or "").strip().lower()
    if order not in _ORDER:
        order = "ignore"
    target_ids = _clean_target_ids(payload)
    out: dict[str, Any] = {
        "id": str(payload.get("id") or "").strip(),
        "name": str(payload.get("name") or "").strip(),
        "source_endpoint": str(payload.get("source_endpoint") or "").strip(),
        "target_endpoints": target_ids,
        "ruleset_id": str(payload.get("ruleset_id") or "").strip(),
        "membership": membership,
        "order": order,
        "enabled": bool(payload.get("enabled", True)),
    }
    if payload.get("allow_mass_delete") is not None:
        out["allow_mass_delete"] = bool(payload.get("allow_mass_delete"))
    return out


def _endpoint_reorderable(cfg: Mapping[str, Any], endpoint_id: str) -> bool:
    ep = runner.get_endpoint(cfg, endpoint_id)
    if not ep:
        return True
    if "can_reorder" in ep:
        return bool(ep.get("can_reorder"))
    ops = _providers().get(str(ep.get("provider") or "").upper())
    if not ops:
        return True
    return bool(playlist_capabilities(ops).get("reorder", True))


def _endpoint_resource_flags(cfg: Mapping[str, Any], endpoint_id: str) -> dict[str, Any]:
    ep = runner.get_endpoint(cfg, endpoint_id) or {}
    out = dict(ep)
    if "can_add" in out or "can_remove" in out or "smart" in out or "discovery" in out:
        return out
    meta = _resource_meta(
        cfg,
        str(ep.get("provider") or "").strip().upper(),
        normalize_instance_id(ep.get("instance")),
        str(ep.get("playlist_id") or "").strip(),
    )
    out.update(meta)
    return out


def _endpoint_is_discovery(cfg: Mapping[str, Any], endpoint_id: str) -> bool:
    ep = _endpoint_resource_flags(cfg, endpoint_id)
    typ = str(ep.get("playlist_type") or ep.get("source_kind") or "").strip().lower()
    return bool(ep.get("discovery")) or typ == "discovery"


def _endpoint_writable(cfg: Mapping[str, Any], endpoint_id: str) -> bool:
    ep = _endpoint_resource_flags(cfg, endpoint_id)
    typ = str(ep.get("playlist_type") or ep.get("source_kind") or "").strip().lower()
    if bool(ep.get("smart")) or bool(ep.get("discovery")) or typ == "discovery":
        return False
    if "can_add" in ep or "can_remove" in ep:
        return bool(ep.get("can_add") or ep.get("can_remove"))
    ops = _providers().get(str(ep.get("provider") or "").upper())
    if not ops:
        return False
    caps = playlist_capabilities(ops)
    return bool(caps.get("add", True) or caps.get("remove", True))


def endpoint_write_only(cfg: Mapping[str, Any], endpoint_id: str) -> bool:
    ep = runner.get_endpoint(cfg, endpoint_id) or {}
    pending = ep.get("pending_create")
    kind = str(pending.get("media_type") or "") if isinstance(pending, Mapping) else ""
    return is_write_only_playlist(_providers().get(str(ep.get("provider") or "").strip().upper()), ep.get("playlist_id") or f"{kind}:")


def validate_mapping(cfg: Mapping[str, Any], payload: Mapping[str, Any]) -> tuple[bool, str]:
    clean = _clean_mapping(payload)
    name_err = _name_error(clean["name"], "mapping name")
    if name_err:
        return False, name_err
    if not clean["source_endpoint"] or not clean["target_endpoints"]:
        return False, "source and target endpoints required"
    if clean["source_endpoint"] in clean["target_endpoints"]:
        return False, "source and target must differ"
    if not runner.get_endpoint(cfg, clean["source_endpoint"]):
        return False, "source endpoint not found"
    if len(clean["target_endpoints"]) != len(set(clean["target_endpoints"])):
        return False, "duplicate target endpoints are not allowed"
    if endpoint_write_only(cfg, clean["source_endpoint"]):
        return False, "this list can only be a destination"
    if any(endpoint_write_only(cfg, tid) for tid in clean["target_endpoints"]) and (clean["ruleset_id"] or clean["membership"] == "mirror"):
        return False, "this destination does not support exact copy or rulesets"
    for tid in clean["target_endpoints"]:
        if not runner.get_endpoint(cfg, tid):
            return False, "target endpoint not found"
        if not _endpoint_writable(cfg, tid):
            return False, "destination endpoint is read only"
    target_pairs: set[tuple[str, str]] = set()
    for tid in clean["target_endpoints"]:
        ep = runner.get_endpoint(cfg, tid) or {}
        target_pairs.add((str(ep.get("provider") or "").strip().upper(), normalize_instance_id(ep.get("instance"))))
    if len(target_pairs) > 1:
        return False, "target endpoints must share the same provider profile"
    if clean["ruleset_id"]:
        rs = runner.get_ruleset(cfg, clean["ruleset_id"])
        if not rs:
            return False, "ruleset not found"
        if len(clean["target_endpoints"]) > int(rs.get("maximum_targets") or 1):
            return False, "too many target endpoints for ruleset"
        if _endpoint_is_discovery(cfg, clean["source_endpoint"]):
            return False, "discovery sources use direct mirror mappings"
        if str(rs.get("direction") or "") == "bidirectional" and not _endpoint_writable(cfg, clean["source_endpoint"]):
            return False, "bidirectional mappings require a writable source endpoint"
    elif len(clean["target_endpoints"]) != 1:
        return False, "direct mappings require exactly one target endpoint"
    if _endpoint_is_discovery(cfg, clean["source_endpoint"]) and clean["membership"] != "mirror":
        return False, "discovery sources must use mirror sync mode"
    first_target = clean["target_endpoints"][0]
    if clean["order"] == "preserve" and not _endpoint_reorderable(cfg, first_target):
        return False, "target provider does not support ordering; use order 'ignore'"
    return True, ""


def assigned_pair_of(cfg: Mapping[str, Any], mapping_id: str) -> str | None:
    mid = str(mapping_id or "").strip()
    for p in _cfg_pairs(cfg):
        if mid in runner.pair_mapping_ids(p):
            return str(p.get("id") or "")
    return None


def _pair_playlist_block(pair: Mapping[str, Any]) -> dict[str, Any]:
    feats = pair.get("features") if isinstance(pair, Mapping) else None
    pl = feats.get("playlists") if isinstance(feats, Mapping) else None
    return dict(pl) if isinstance(pl, Mapping) else {}


def _managed_playlist_pair_for(pair: Mapping[str, Any], mapping_id: str) -> bool:
    pl = _pair_playlist_block(pair)
    return str(pl.get("managed_by") or "") == "playlists" and str(pl.get("mapping_id") or "") == str(mapping_id)


def _mapping_direction_mode(cfg: Mapping[str, Any], clean: Mapping[str, Any]) -> str:
    rs = runner.get_ruleset(cfg, clean.get("ruleset_id")) if clean.get("ruleset_id") else None
    return "two-way" if rs and str(rs.get("direction") or "") == "bidirectional" else "one-way"


def _new_pair_id(pairs: list[dict[str, Any]]) -> str:
    existing = {str(p.get("id") or "") for p in pairs if isinstance(p, Mapping)}
    for _ in range(20):
        pid = f"pair_playlist_{uuid.uuid4().hex[:12]}"
        if pid not in existing:
            return pid
    return f"pair_playlist_{int(time.time())}"


def _pair_payload_for_mapping(cfg: Mapping[str, Any], clean: Mapping[str, Any]) -> tuple[bool, str, dict[str, Any] | None]:
    src_ep = runner.get_endpoint(cfg, clean.get("source_endpoint")) or {}
    target_eps = [runner.get_endpoint(cfg, tid) or {} for tid in _clean_target_ids(clean)]
    target_pairs = {
        (str(ep.get("provider") or "").strip().upper(), normalize_instance_id(ep.get("instance")))
        for ep in target_eps
        if ep
    }
    if not src_ep or not target_pairs:
        return False, "source and target endpoints required", None
    if len(target_pairs) != 1:
        return False, "target endpoints must share the same provider profile", None
    target_provider, target_instance = next(iter(target_pairs))
    source_provider = str(src_ep.get("provider") or "").strip().upper()
    source_instance = normalize_instance_id(src_ep.get("instance"))
    mapping_id = str(clean.get("id") or "").strip()
    if not mapping_id:
        return False, "mapping id required", None
    return True, "", {
        "source": source_provider,
        "target": target_provider,
        "source_instance": source_instance,
        "target_instance": target_instance,
        "mode": _mapping_direction_mode(cfg, clean),
        "enabled": bool(clean.get("enabled", True)),
        "features": {
            "playlists": {
                "enable": True,
                "mappings": [mapping_id],
                "managed_by": "playlists",
                "mapping_id": mapping_id,
            }
        },
    }


def _ensure_mapping_pair(cfg: dict[str, Any], clean: Mapping[str, Any]) -> tuple[bool, str, str]:
    pairs = cfg.get("pairs")
    if not isinstance(pairs, list):
        pairs = []
        cfg["pairs"] = pairs
    ok, why, payload = _pair_payload_for_mapping(cfg, clean)
    if not ok or payload is None:
        return False, why, ""
    mid = str(clean.get("id") or "").strip()
    existing: dict[str, Any] | None = None
    for pair in pairs:
        if isinstance(pair, dict) and _managed_playlist_pair_for(pair, mid):
            existing = pair
            break
    if existing is None:
        for pair in pairs:
            if not isinstance(pair, dict):
                continue
            if mid in runner.pair_mapping_ids(pair):
                feats = pair.get("features")
                pl = feats.get("playlists") if isinstance(feats, dict) else None
                if isinstance(pl, dict):
                    pl["mappings"] = [x for x in runner.pair_mapping_ids(pair) if x != mid]
    if existing is None:
        item = dict(payload)
        item["id"] = _new_pair_id(pairs)
        pairs.append(item)
        return True, "", item["id"]
    existing.update(payload)
    existing.setdefault("id", _new_pair_id(pairs))
    return True, "", str(existing.get("id") or "")


def _remove_mapping_from_pairs(cfg: dict[str, Any], mapping_id: str) -> None:
    pairs = cfg.get("pairs")
    if not isinstance(pairs, list):
        return
    kept: list[dict[str, Any]] = []
    for pair in pairs:
        if not isinstance(pair, dict):
            kept.append(pair)
            continue
        feats = pair.get("features")
        pl = feats.get("playlists") if isinstance(feats, dict) else None
        if not isinstance(pl, dict):
            kept.append(pair)
            continue
        if _managed_playlist_pair_for(pair, mapping_id):
            continue
        ids = [x for x in runner.pair_mapping_ids(pair) if x != mapping_id]
        if ids != runner.pair_mapping_ids(pair):
            pl["mappings"] = ids
            if not ids and str(pl.get("managed_by") or "") == "playlists":
                continue
        kept.append(pair)
    cfg["pairs"] = kept


def _refresh_mapping_pairs_for_endpoint(cfg: dict[str, Any], endpoint_id: str) -> None:
    eid = str(endpoint_id or "").strip()
    if not eid:
        return
    for mapping in runner.list_mapping_profiles(cfg):
        if str(mapping.get("source_endpoint") or "") == eid or eid in _clean_target_ids(mapping):
            _ensure_mapping_pair(cfg, _clean_mapping(mapping))


def _refresh_mapping_pairs_for_ruleset(cfg: dict[str, Any], ruleset_id: str) -> None:
    rid = str(ruleset_id or "").strip()
    if not rid:
        return
    for mapping in runner.list_mapping_profiles(cfg):
        if str(mapping.get("ruleset_id") or "") == rid:
            _ensure_mapping_pair(cfg, _clean_mapping(mapping))


def reconcile_mapping_pairs(cfg: dict[str, Any]) -> dict[str, Any]:
    created: list[str] = []
    errors: list[str] = []
    for mapping in runner.list_mapping_profiles(cfg):
        clean = _clean_mapping(mapping)
        mid = clean.get("id") or ""
        if not mid or assigned_pair_of(cfg, mid):
            continue
        ok, why, pair_id = _ensure_mapping_pair(cfg, clean)
        if ok and pair_id:
            created.append(pair_id)
        elif why:
            errors.append(f"{mid}: {why}")
    if created:
        _save(cfg)
    return {"ok": not errors, "created": created, "errors": errors}


def _enrich_mapping(cfg: Mapping[str, Any], profile: Mapping[str, Any]) -> dict[str, Any]:
    provs = _providers()
    clean = _clean_mapping(profile)
    resolved = runner.resolve_mapping(cfg, profile)
    valid = resolved is not None
    src_ep = runner.get_endpoint(cfg, clean["source_endpoint"]) or {}
    first_target = clean["target_endpoints"][0] if clean["target_endpoints"] else ""
    dst_ep = runner.get_endpoint(cfg, first_target) or {}
    target_eps = [runner.get_endpoint(cfg, tid) or {} for tid in clean["target_endpoints"]]
    result = None
    if resolved:
        try:
            result = runner.load_result(resolved)
        except Exception:
            result = None
    clean.update(
        {
            "valid": valid,
            "source": {
                "endpoint_id": clean["source_endpoint"],
                "name": src_ep.get("name"),
                "provider": str(src_ep.get("provider") or "").upper(),
                "instance": normalize_instance_id(src_ep.get("instance")),
                "playlist_name": src_ep.get("playlist_name"),
                "label": _label_for(provs.get(str(src_ep.get("provider") or "").upper()), str(src_ep.get("provider") or "")),
            },
            "target": {
                "endpoint_id": first_target,
                "name": dst_ep.get("name"),
                "provider": str(dst_ep.get("provider") or "").upper(),
                "instance": normalize_instance_id(dst_ep.get("instance")),
                "playlist_name": dst_ep.get("playlist_name"),
                "label": _label_for(provs.get(str(dst_ep.get("provider") or "").upper()), str(dst_ep.get("provider") or "")),
            },
            "targets": [
                {
                    "endpoint_id": str(ep.get("id") or ""),
                    "name": ep.get("name"),
                    "provider": str(ep.get("provider") or "").upper(),
                    "instance": normalize_instance_id(ep.get("instance")),
                    "playlist_name": ep.get("playlist_name"),
                    "label": _label_for(provs.get(str(ep.get("provider") or "").upper()), str(ep.get("provider") or "")),
                }
                for ep in target_eps
                if ep
            ],
            "ruleset": runner.get_ruleset(cfg, clean["ruleset_id"]) if clean["ruleset_id"] else None,
            "assigned_pair": assigned_pair_of(cfg, clean["id"]),
            "last_result": result,
        }
    )
    pair_id = clean.get("assigned_pair") or assigned_pair_of(cfg, clean["id"])
    if pair_id:
        clean["assigned_pair"] = pair_id
        pair = _find_pair(cfg, pair_id)
        if pair:
            clean["assigned_pair_label"] = (
                f"{pair.get('source')}:{normalize_instance_id(pair.get('source_instance'))}"
                f" -> {pair.get('target')}:{normalize_instance_id(pair.get('target_instance'))}"
            )
    return clean


def list_mappings(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    if isinstance(cfg, dict):
        reconcile_mapping_pairs(cfg)
    return [_enrich_mapping(cfg, m) for m in runner.list_mapping_profiles(cfg)]


def get_mapping(cfg: Mapping[str, Any], mapping_id: str) -> dict[str, Any] | None:
    return runner.get_mapping_profile(cfg, mapping_id)


def upsert_mapping(cfg: dict[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    ok, why = validate_mapping(cfg, payload)
    if not ok:
        return {"ok": False, "error": why}
    clean = _clean_mapping(payload)
    root = runner.pl_root(cfg, create=True)
    mappings = root["mappings"]
    mid = clean["id"]
    if mid:
        for i, m in enumerate(mappings):
            if isinstance(m, Mapping) and str(m.get("id") or "") == mid:
                if "allow_mass_delete" not in clean and m.get("allow_mass_delete") is not None:
                    clean["allow_mass_delete"] = bool(m.get("allow_mass_delete"))
                pair_ok, pair_error, pair_id = _ensure_mapping_pair(cfg, clean)
                if not pair_ok:
                    return {"ok": False, "error": pair_error}
                mappings[i] = clean
                _save(cfg)
                out = _enrich_mapping(cfg, clean)
                out["assigned_pair"] = pair_id or out.get("assigned_pair")
                return {"ok": True, "mapping": out, "created": False, "pair_id": pair_id}
    clean["id"] = runner.next_id(mappings, runner.MAPPING_PREFIX)
    pair_ok, pair_error, pair_id = _ensure_mapping_pair(cfg, clean)
    if not pair_ok:
        return {"ok": False, "error": pair_error}
    mappings.append(clean)
    _save(cfg)
    out = _enrich_mapping(cfg, clean)
    out["assigned_pair"] = pair_id or out.get("assigned_pair")
    return {"ok": True, "mapping": out, "created": True, "pair_id": pair_id}


def _mapping_pair_conflict(cfg: Mapping[str, Any], mapping_id: str) -> dict[str, Any] | None:
    from cw_platform.provider_usage import find_pair_schedule_usage, pair_conflict_payload

    trial: dict[str, Any] = {"pairs": copy.deepcopy(cfg.get("pairs"))}
    _remove_mapping_from_pairs(trial, mapping_id)
    kept = {str(pair.get("id") or "") for pair in _cfg_pairs(trial) if isinstance(pair, Mapping)}
    for pair in _cfg_pairs(cfg):
        pair_id = str(pair.get("id") or "") if isinstance(pair, Mapping) else ""
        if pair_id and pair_id not in kept:
            usages = find_pair_schedule_usage(cfg, pair_id)
            if usages:
                return pair_conflict_payload(pair_id, usages)
    return None


def delete_mapping(cfg: dict[str, Any], mapping_id: str) -> dict[str, Any]:
    mid = str(mapping_id or "").strip()
    root = runner.pl_root(cfg, create=True)
    target = None
    for m in root["mappings"]:
        if isinstance(m, Mapping) and str(m.get("id") or "") == mid:
            target = m
            break
    if target is None:
        return {"ok": False, "error": "mapping not found"}
    conflict = _mapping_pair_conflict(cfg, mid)
    if conflict:
        return conflict
    resolved = runner.resolve_mapping(cfg, target)
    if resolved:
        try:
            runner.delete_baseline(resolved)
        except Exception:
            pass
    _remove_mapping_from_pairs(cfg, mid)
    root["mappings"] = [m for m in root["mappings"] if m is not target]
    for p in _cfg_pairs(cfg):
        feats = p.get("features") if isinstance(p, dict) else None
        pl = feats.get("playlists") if isinstance(feats, dict) else None
        if isinstance(pl, dict) and isinstance(pl.get("mappings"), list):
            pl["mappings"] = [x for x in pl["mappings"] if str(x).strip() != mid]
    _save(cfg)
    return {"ok": True}


def list_rulesets(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    return runner.list_rulesets(cfg)


def get_ruleset(cfg: Mapping[str, Any], ruleset_id: str) -> dict[str, Any] | None:
    return runner.get_ruleset(cfg, ruleset_id)


def upsert_ruleset(cfg: dict[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    raw = dict(payload or {})
    rid = str(raw.get("id") or "").strip()
    if rid in BUILTIN_RULESETS:
        return {"ok": False, "error": "built in rulesets are immutable"}
    raw["built_in"] = False
    ok, why, clean = validate_ruleset(raw, require_id=bool(rid))
    if not ok or not clean:
        return {"ok": False, "error": why}
    root = runner.pl_root(cfg, create=True)
    rulesets = root["rulesets"]
    if not clean["id"]:
        clean["id"] = runner.next_id(rulesets, runner.RULESET_PREFIX)
    for i, existing in enumerate(rulesets):
        if isinstance(existing, Mapping) and str(existing.get("id") or "") == clean["id"]:
            rulesets[i] = clean
            _refresh_mapping_pairs_for_ruleset(cfg, clean["id"])
            _save(cfg)
            return {"ok": True, "ruleset": clean, "created": False}
    rulesets.append(clean)
    _refresh_mapping_pairs_for_ruleset(cfg, clean["id"])
    _save(cfg)
    return {"ok": True, "ruleset": clean, "created": True}


def clone_ruleset(cfg: dict[str, Any], ruleset_id: str, payload: Mapping[str, Any] | None = None) -> dict[str, Any]:
    base = runner.get_ruleset(cfg, ruleset_id)
    if not base:
        return {"ok": False, "error": "ruleset not found"}
    raw = dict(base)
    raw["id"] = ""
    raw["name"] = str((payload or {}).get("name") or f"{base.get('name')} Custom").strip()
    raw["built_in"] = False
    return upsert_ruleset(cfg, raw)


def delete_ruleset(cfg: dict[str, Any], ruleset_id: str) -> dict[str, Any]:
    rid = str(ruleset_id or "").strip()
    if rid in BUILTIN_RULESETS:
        return {"ok": False, "error": "built in rulesets cannot be deleted"}
    used_by = [str(m.get("id")) for m in runner.list_mapping_profiles(cfg) if str(m.get("ruleset_id") or "") == rid]
    if used_by:
        return {"ok": False, "error": f"ruleset in use by {', '.join(used_by)}"}
    root = runner.pl_root(cfg, create=True)
    before = len(root["rulesets"])
    root["rulesets"] = [r for r in root["rulesets"] if str((r or {}).get("id") or "") != rid]
    if len(root["rulesets"]) == before:
        return {"ok": False, "error": "ruleset not found"}
    _save(cfg)
    return {"ok": True}


_EXCLUSION_LOOKUPS = 20


def list_exclusions(cfg: Mapping[str, Any]) -> dict[str, Any]:
    rows = [{**entry, "key": exclusions.entry_key(entry)} for entry in exclusions.list_entries(cfg)]
    return {"ok": True, "exclusions": rows, "max": exclusions.MAX_ENTRIES}


def _lookup_exclusion_title(entry: dict[str, Any]) -> None:
    try:
        from services.dashboard_widgets import _metadata_manager

        manager = _metadata_manager()
    except Exception:
        manager = None
    if manager is None:
        return
    ids = {k: entry[k] for k in ("tmdb", "imdb") if entry.get(k)}
    for entity in ([entry["type"]] if entry.get("type") else ["movie", "show"]):
        try:
            res = manager.resolve(entity=entity, ids=ids, need={"title": True, "year": True, "ids": True}) or {}
        except Exception:
            continue
        title = str(res.get("title") or res.get("name") or "").strip()
        if not title:
            continue
        entry["title"] = title[:200]
        year = str(res.get("year") or "").strip()
        if year.isdigit() and len(year) == 4:
            entry["year"] = int(year)
        kind = {"movie": "movie", "tv": "show", "show": "show"}.get(str(res.get("type") or "").strip().lower(), "")
        if kind and not entry.get("type"):
            entry["type"] = kind
        raw_ids = res.get("ids")
        res_ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
        tmdb = str(res_ids.get("tmdb") or "").strip()
        if kind and kind == entry.get("type") and not entry.get("tmdb") and tmdb.isascii() and tmdb.isdigit() and 0 < len(tmdb) <= 12:
            entry["tmdb"] = tmdb
        return


def _exclusion_candidates(payload: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
    parsed, invalid = exclusions.parse_text(str(payload.get("text") or ""), str(payload.get("type") or "movie"))
    raw_items = payload.get("items")
    for raw in raw_items if isinstance(raw_items, list) else []:
        entry = exclusions.normalize_entry(raw) if isinstance(raw, Mapping) else None
        if entry:
            parsed.append(entry)
        elif isinstance(raw, Mapping):
            invalid.append(str(raw.get("title") or "?")[:80])
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in parsed:
        key = exclusions.entry_key(entry)
        if key and key not in seen:
            seen.add(key)
            out.append(entry)
    return out, invalid


def add_exclusions(payload: Mapping[str, Any]) -> dict[str, Any]:
    candidates, invalid = _exclusion_candidates(payload or {})
    known = {exclusions.entry_key(e) for e in exclusions.list_entries(_load_config())}
    lookups = 0
    for entry in candidates:
        if exclusions.entry_key(entry) in known or entry.get("title") or lookups >= _EXCLUSION_LOOKUPS:
            continue
        lookups += 1
        _lookup_exclusion_title(entry)
    now = int(time.time())

    def mutate(cfg: dict[str, Any]) -> tuple[int, bool]:
        current = exclusions.list_entries(cfg)
        taken = exclusions.entry_tokens(current)
        fresh: list[dict[str, Any]] = []
        for entry in candidates:
            tokens = exclusions.entry_tokens([entry])
            if tokens and tokens.isdisjoint(taken):
                taken |= tokens
                fresh.append({**entry, "added_at": now})
        if len(current) + len(fresh) > exclusions.MAX_ENTRIES:
            return 0, True
        if fresh:
            runner.pl_root(cfg, create=True)["exclusions"] = current + fresh
        return len(fresh), False

    cfg, (added, full) = _update_config(mutate)
    if full:
        return {"ok": False, "error": "exclusions_full", "max": exclusions.MAX_ENTRIES}
    res = list_exclusions(cfg)
    res.update({"added": added, "invalid": invalid})
    return res


def remove_exclusions(keys: Any) -> dict[str, Any]:
    drop = {str(k).strip().lower() for k in (keys if isinstance(keys, list) else [keys]) if str(k or "").strip()}

    def mutate(cfg: dict[str, Any]) -> int:
        current = exclusions.list_entries(cfg)
        kept = [e for e in current if exclusions.entry_key(e) not in drop]
        if len(kept) != len(current):
            runner.pl_root(cfg, create=True)["exclusions"] = kept
        return len(current) - len(kept)

    cfg, removed = _update_config(mutate)
    res = list_exclusions(cfg)
    res["removed"] = removed
    return res


def validate_ruleset_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    ok, why, clean = validate_ruleset(dict(payload or {}), require_id=bool((payload or {}).get("id")))
    return {"ok": ok, "error": why, "ruleset": clean}


# Pair-facing

def mappings_for_pair(cfg: Mapping[str, Any], pair_id: str) -> dict[str, Any]:
    pair = _find_pair(cfg, pair_id)
    if not pair:
        return {"ok": False, "error": "pair not found", "mappings": []}
    selected = set(runner.pair_mapping_ids(pair))
    out: list[dict[str, Any]] = []
    for profile in runner.list_mapping_profiles(cfg):
        resolved = runner.resolve_mapping(cfg, profile)
        if not resolved:
            continue
        if not runner.mapping_compatible_with_pair(resolved, pair):
            continue
        mid = str(profile.get("id") or "")
        assigned = assigned_pair_of(cfg, mid)
        if assigned and assigned != str(pair.get("id") or ""):
            continue
        enriched = _enrich_mapping(cfg, profile)
        enriched["selected"] = mid in selected
        out.append(enriched)
    return {"ok": True, "pair_id": str(pair.get("id") or ""), "mappings": out}


# Run / preview

@contextmanager
def _mapping_env(resolved: Mapping[str, Any]) -> Iterator[None]:
    src = resolved["source"]
    dst = resolved["target"]
    keys = {
        "CW_PAIR_KEY": f"playlist:{resolved.get('id')}",
        "CW_PAIR_SRC": str(src.get("provider") or ""),
        "CW_PAIR_SRC_INSTANCE": str(src.get("instance") or "default"),
        "CW_PAIR_DST": str(dst.get("provider") or ""),
        "CW_PAIR_DST_INSTANCE": str(dst.get("instance") or "default"),
    }
    prev = {k: os.environ.get(k) for k in keys}
    os.environ.update({k: v for k, v in keys.items() if v})
    try:
        yield
    finally:
        for k, v in prev.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def preview_mapping(cfg: Mapping[str, Any], mapping_id: str) -> dict[str, Any]:
    resolved = runner.resolve_mapping_by_id(cfg, mapping_id)
    if not resolved:
        return {"ok": False, "error": "mapping not found or endpoints missing"}
    try:
        with _mapping_env(resolved):
            plan = runner.preview_mapping(cfg, resolved)
    except PlaylistUnavailableError as e:
        _internal_playlist_error("preview", e, mapping_id=mapping_id)
        return _unavailable_error(e, "A list in this sync")
    except runner.PlaylistRunError as e:
        return _internal_playlist_error("preview", e, mapping_id=mapping_id)
    except Exception as e:
        return _internal_playlist_error("preview", e, mapping_id=mapping_id)
    return {"ok": True, "preview": plan}


def run_mapping(cfg: Mapping[str, Any], mapping_id: str, *, dry_run: bool = False) -> dict[str, Any]:
    resolved = runner.resolve_mapping_by_id(cfg, mapping_id)
    if not resolved:
        return {"ok": False, "error": "mapping not found or endpoints missing"}
    try:
        with _mapping_env(resolved):
            result = runner.run_mapping(cfg, resolved, dry_run=dry_run)
        if not dry_run and isinstance(cfg, dict):
            refresh_mapping_endpoints(cfg, resolved)
    except PlaylistUnavailableError as e:
        _internal_playlist_error("run", e, mapping_id=mapping_id, dry_run=dry_run)
        return _unavailable_error(e, "A list in this sync")
    except runner.PlaylistRunError as e:
        return _internal_playlist_error("run", e, mapping_id=mapping_id, dry_run=dry_run)
    except Exception as e:
        return _internal_playlist_error("run", e, mapping_id=mapping_id, dry_run=dry_run)
    return {"ok": True, "result": result}


def latest_result(cfg: Mapping[str, Any], mapping_id: str) -> dict[str, Any]:
    resolved = runner.resolve_mapping_by_id(cfg, mapping_id)
    if not resolved:
        return {"ok": False, "error": "mapping not found"}
    try:
        result = runner.load_result(resolved)
    except Exception:
        result = None
    return {"ok": True, "result": result}


def overview(cfg: Mapping[str, Any]) -> dict[str, Any]:
    mappings = list_mappings(cfg)
    enabled = [m for m in mappings if m.get("enabled") and m.get("assigned_pair")]
    last_sync = 0
    unresolved = 0
    warnings: list[str] = []
    for m in mappings:
        res = m.get("last_result") or {}
        if isinstance(res, Mapping):
            ts = int(res.get("finished_at") or 0)
            last_sync = max(last_sync, ts)
            unresolved += int(res.get("unresolved_count") or 0)
            for w in res.get("warnings") or []:
                warnings.append(str(w))
    return {
        "ok": True,
        "total_mappings": len(mappings),
        "enabled_mappings": len(enabled),
        "endpoints": len(runner.list_endpoints(cfg)),
        "last_sync_epoch": last_sync or None,
        "unresolved": unresolved,
        "warnings": sorted(set(warnings)),
    }


def cleanup_state(cfg: Mapping[str, Any]) -> dict[str, Any]:
    valid: set[str] = set()
    for profile in runner.list_mapping_profiles(cfg):
        resolved = runner.resolve_mapping(cfg, profile)
        if resolved:
            valid.add(runner.scope_key(resolved))
    removed = runner.prune_baselines(valid)
    return {"ok": True, "pruned": removed}


def _save(cfg: dict[str, Any]) -> None:
    from cw_platform.config_base import save_config

    save_config(cfg)


def _load_config() -> dict[str, Any]:
    from cw_platform.config_base import load_config

    return load_config() or {}


def _update_config(mutator: Any) -> tuple[dict[str, Any], Any]:
    from cw_platform.config_base import update_config

    return update_config(mutator)
