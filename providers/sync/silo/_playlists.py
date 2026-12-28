# /providers/sync/silo/_playlists.py
# Silo collections, favorites and tags as playlist endpoints
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Mapping, Sequence
from unicodedata import normalize
from urllib.parse import quote

from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.playlists import (
    PLAYLIST_KIND_REGULAR,
    PLAYLIST_KIND_SMART,
    PlaylistItem,
    PlaylistPermissionError,
    PlaylistResource,
    PlaylistSnapshot,
    PlaylistUnavailableError,
    PlaylistUnsupportedError,
)
from cw_platform.run_control import SyncCancelled, raise_if_cancelled

from ._common import (
    FreshResolver,
    SiloSyncError,
    cfg_section,
    has_more_pages,
    library,
    list_libraries,
    minimal_for,
    pages,
    problem_of,
    read_detail,
    resolve_item,
    safe_json,
    silo_request,
    _info,
    _warn,
)

FEATURE = "playlists"
PROVIDER = "SILO"
MEDIA_TYPES = ("movie", "show")
FAVORITES_ID = "favorites"
COLLECTION_PREFIX = "collection:"
SERVER_PREFIX = "server:"
TAG_PREFIX = "tag:"
TAG_NAME_MAX = 64
TAG_BATCH = 100
TAG_LIST_LIMIT = 1000
SCOPE_PERSONAL = "personal"
SCOPE_SERVER = "server"
ADMIN_ROLES = ("admin", "owner")
SERVER_LIBRARY_TYPES = ("movies", "series")


class SiloPlaylistError(RuntimeError):
    pass


class SiloServerCollectionsDenied(SiloPlaylistError, PlaylistPermissionError):
    pass


class SiloTagsDenied(SiloPlaylistError, PlaylistPermissionError):
    pass


class SiloTagsUnsupported(SiloPlaylistError, PlaylistUnsupportedError):
    pass


class SiloCollectionNotFound(SiloPlaylistError, PlaylistUnavailableError):
    pass


def _instance(adapter: Any) -> str:
    return str(getattr(adapter, "instance_id", "") or "default")


def is_admin(adapter: Any) -> bool:
    return str(cfg_section(adapter).get("role") or "").strip().lower() in ADMIN_ROLES


def _favorites_resource(adapter: Any, count: int | None = None) -> PlaylistResource:
    extra: dict[str, Any] = {"endpoint_type": "favorites", "virtual": True}
    if count is not None:
        extra["item_count"] = count
    return PlaylistResource(provider=PROVIDER, id=FAVORITES_ID, name="Favorites", instance=_instance(adapter), kind=PLAYLIST_KIND_REGULAR,
                            can_read=True, can_add=True, can_remove=True, can_reorder=False, media_types=MEDIA_TYPES, extra=extra)


def _collection_resource(adapter: Any, row: Mapping[str, Any]) -> PlaylistResource | None:
    raw = str(row.get("id") or "").strip()
    if not raw:
        return None
    own = str(row.get("creator_profile_id") or "") == str(cfg_section(adapter).get("profile_id") or "")
    manual = str(row.get("collection_type") or "manual") == "manual"
    writable = own and manual
    return PlaylistResource(
        provider=PROVIDER,
        id=f"{COLLECTION_PREFIX}{raw}",
        name=str(row.get("name") or raw).strip(),
        instance=_instance(adapter),
        kind=PLAYLIST_KIND_REGULAR if manual else PLAYLIST_KIND_SMART,
        can_read=True,
        can_add=writable,
        can_remove=writable,
        can_reorder=writable,
        media_types=MEDIA_TYPES,
        extra={"endpoint_type": "collection", "raw_id": raw, "item_count": row.get("item_count"), "shared": not own,
               "collection_type": str(row.get("collection_type") or "manual"), "privacy": SCOPE_PERSONAL},
    )


def _server_resource(adapter: Any, row: Mapping[str, Any]) -> PlaylistResource | None:
    raw = str(row.get("id") or "").strip()
    if not raw:
        return None
    manual = str(row.get("collection_type") or "manual") == "manual"
    writable = manual and not str(row.get("source_url") or "").strip()
    libs = row.get("library_ids")
    return PlaylistResource(
        provider=PROVIDER,
        id=f"{SERVER_PREFIX}{raw}",
        name=str(row.get("title") or row.get("name") or raw).strip(),
        instance=_instance(adapter),
        kind=PLAYLIST_KIND_REGULAR if manual else PLAYLIST_KIND_SMART,
        can_read=True,
        can_add=writable,
        can_remove=writable,
        can_reorder=writable,
        media_types=MEDIA_TYPES,
        extra={"endpoint_type": "collection", "raw_id": raw, "item_count": row.get("item_count"), "shared": False, "server": True,
               "collection_type": str(row.get("collection_type") or "manual"), "privacy": SCOPE_SERVER,
               "library_ids": [str(x) for x in libs if x is not None and str(x).strip()] if isinstance(libs, list) else [],
               "visibility": str(row.get("visibility") or "")},
    )


def _ref(playlist_id: Any) -> tuple[str, str]:
    pid = str(playlist_id or "").strip()
    for prefix, kind in ((COLLECTION_PREFIX, SCOPE_PERSONAL), (SERVER_PREFIX, SCOPE_SERVER)):
        if pid.startswith(prefix) and pid[len(prefix):]:
            return kind, pid[len(prefix):]
    raise SiloPlaylistError("unknown silo playlist id")


def _raw_collection_id(playlist_id: Any) -> str:
    return _ref(playlist_id)[1]


def _base_path(playlist_id: Any) -> str:
    kind, raw = _ref(playlist_id)
    root = "/admin/collections" if kind == SCOPE_SERVER else "/collections"
    return f"{root}/{quote(raw, safe='')}"


def _denied(resp: Any) -> bool:
    return getattr(resp, "status_code", None) == 403 and problem_of(resp) != "profile_verification_required"


def _outside_libraries(resp: Any) -> bool:
    body = safe_json(resp) if getattr(resp, "status_code", None) == 404 else None
    return isinstance(body, Mapping) and "collection libraries" in str(body.get("detail") or "").lower()


def _collection_rows(adapter: Any, path: str) -> list[dict[str, Any]]:
    resp = silo_request(adapter, "GET", path)
    if _denied(resp) and path.startswith("/admin/"):
        raise SiloServerCollectionsDenied("silo server collections need an admin connection")
    if resp.status_code != 200:
        raise SiloSyncError(f"silo_playlists_http_{resp.status_code}")
    data = safe_json(resp)
    if not isinstance(data, Mapping) or not isinstance(data.get("items"), list):
        raise SiloSyncError("silo_playlists_invalid_response")
    if has_more_pages(data):
        raise SiloSyncError("silo_playlists_unexpected_pages")
    return [dict(r) for r in data["items"] if isinstance(r, Mapping)]


def _collections(adapter: Any) -> list[dict[str, Any]]:
    return _collection_rows(adapter, "/collections")


def _server_collections(adapter: Any) -> list[PlaylistResource]:
    if not is_admin(adapter):
        return []
    try:
        rows = _collection_rows(adapter, "/admin/collections")
    except SiloServerCollectionsDenied:
        _warn(FEATURE, "server_collections_denied")
        return []
    except Exception as exc:
        _warn(FEATURE, "server_collections_unavailable", reason=type(exc).__name__)
        return []
    return [res for res in (_server_resource(adapter, row) for row in rows) if res]


def _tag_name(value: Any) -> str:
    return normalize("NFC", " ".join(str(value or "").split()).casefold())


def _tag_of(playlist_id: Any) -> str:
    pid = str(playlist_id or "").strip()
    return _tag_name(pid[len(TAG_PREFIX):]) if pid.lower().startswith(TAG_PREFIX) else ""


def _tag_resource(adapter: Any, name: str, count: int | None = None) -> PlaylistResource:
    extra: dict[str, Any] = {"endpoint_type": "tag", "raw_id": name, "can_rename": False, "can_delete": False}
    if count is not None:
        extra["item_count"] = count
    return PlaylistResource(provider=PROVIDER, id=f"{TAG_PREFIX}{name}", name=name, instance=_instance(adapter), kind=PLAYLIST_KIND_REGULAR,
                            can_read=False, can_add=True, can_remove=True, can_reorder=False, media_types=MEDIA_TYPES, extra=extra)


def _tag_counts(adapter: Any) -> dict[str, int]:
    resp = silo_request(adapter, "GET", "/catalog/custom-tags")
    if resp.status_code == 404:
        raise SiloTagsUnsupported("this Silo version has no tags yet, update Silo first")
    if _denied(resp):
        raise SiloTagsDenied("silo tags need an admin connection")
    data = safe_json(resp) if resp.status_code == 200 else None
    if not isinstance(data, Mapping) or not isinstance(data.get("items"), list):
        raise SiloSyncError(f"silo_tags_http_{resp.status_code}")
    return {str(row.get("tag")): int(row.get("title_count") or 0) for row in data["items"] if isinstance(row, Mapping) and row.get("tag")}


def _tags(adapter: Any) -> list[PlaylistResource]:
    if not is_admin(adapter):
        return []
    try:
        counts = _tag_counts(adapter)
    except Exception as exc:
        _warn(FEATURE, "tags_unavailable", reason=type(exc).__name__)
        return []
    return [_tag_resource(adapter, name, counts[name]) for name in sorted(counts)]


def _group(resource: PlaylistResource) -> int:
    if resource.extra.get("server"):
        return 1
    return 2 if resource.extra.get("shared") else 0


def list_resources(adapter: Any) -> list[PlaylistResource]:
    out = [res for res in (_collection_resource(adapter, row) for row in _collections(adapter)) if res]
    out.extend(_server_collections(adapter))
    out.sort(key=lambda r: (_group(r), r.name.lower(), r.id))
    out.insert(0, _favorites_resource(adapter))
    out.extend(_tags(adapter))
    _info(FEATURE, "list_resources_done", count=len(out))
    return out


def _resource(adapter: Any, playlist_id: Any) -> PlaylistResource:
    tag = _tag_of(playlist_id)
    if tag:
        return _tag_resource(adapter, tag)
    if str(playlist_id or "").strip() == FAVORITES_ID:
        return _favorites_resource(adapter)
    kind, _raw = _ref(playlist_id)
    resp = silo_request(adapter, "GET", _base_path(playlist_id))
    if resp.status_code == 404:
        raise SiloCollectionNotFound("silo collection not found")
    if kind == SCOPE_SERVER and _denied(resp):
        raise SiloServerCollectionsDenied("silo server collections need an admin connection")
    if resp.status_code != 200:
        raise SiloSyncError(f"silo_playlists_http_{resp.status_code}")
    build = _server_resource if kind == SCOPE_SERVER else _collection_resource
    res = build(adapter, safe_json(resp) or {})
    if res is None:
        raise SiloPlaylistError("silo collection not found")
    return res


def _member_ids(adapter: Any, playlist_id: Any) -> list[str]:
    if str(playlist_id or "").strip() == FAVORITES_ID:
        rows = pages(adapter, "/favorites", feature=FEATURE) or []
        return [str(r.get("content_id") or "") for r in rows if r.get("content_id")]
    rows = pages(adapter, f"{_base_path(playlist_id)}/items", feature=FEATURE) or []
    rows.sort(key=lambda r: int(r.get("position") or 0))
    return [str(r.get("media_item_id") or "") for r in rows if r.get("media_item_id")]


def _has_tag(adapter: Any, content_id: str, name: str) -> bool | None:
    detail = read_detail(adapter, content_id, feature=FEATURE)
    if detail is None:
        raise SiloSyncError("silo_tag_read_failed")
    if not detail:
        return None
    tags = detail.get("custom_tags")
    if not isinstance(tags, list):
        raise SiloTagsDenied("silo tags need an admin connection")
    return name in tags


def check(adapter: Any, playlist_id: Any, items: Sequence[PlaylistItem], checkpoint: str | None = None) -> PlaylistSnapshot:
    name = _tag_of(playlist_id)
    if not name:
        raise SiloPlaylistError("unknown silo tag")
    counts = _tag_counts(adapter)
    count = None if name not in counts and len(counts) >= TAG_LIST_LIMIT else counts.get(name, 0)
    current = None if count is None else str(count)
    kept = list(items)
    if kept and (current is None or current != checkpoint):
        resolver: FreshResolver | None = None
        kept = []
        for item in items:
            raise_if_cancelled()
            content_id = item.provider_media_id or ""
            if not content_id:
                resolver = resolver or FreshResolver(adapter, FEATURE)
                content_id = resolver.resolve(item.item)[0]
            if content_id and _has_tag(adapter, content_id, name):
                kept.append(item)
        _info(FEATURE, "tag_checked", list_id=f"{TAG_PREFIX}{name}", checked=len(items), kept=len(kept))
    return PlaylistSnapshot(resource=_tag_resource(adapter, name, count), items=kept, checkpoint=current)


def get_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    if _tag_of(playlist_id):
        raise SiloTagsUnsupported("Silo cannot list the titles of a tag, so a Silo tag can only be a destination")
    resource = _resource(adapter, playlist_id)
    members = _member_ids(adapter, playlist_id)
    lib = library(adapter, need=members)
    ordered = resource.extra.get("endpoint_type") == "collection"
    items: list[PlaylistItem] = []
    for pos, cid in enumerate(members):
        media = minimal_for(lib, cid)
        if not media or media.get("type") not in MEDIA_TYPES:
            continue
        items.append(PlaylistItem.from_media(media, playlist_item_id=cid, position=pos if ordered else None, provider_media_id=cid))
    _info(FEATURE, "snapshot_done", list_id=resource.id, count=len(items))
    return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)


def _writable(resource: PlaylistResource) -> None:
    if not resource.writable:
        raise SiloPlaylistError("silo collection is read-only")


def _scope(privacy: Any) -> str:
    value = str(privacy or "").strip().lower() or SCOPE_PERSONAL
    if value not in (SCOPE_PERSONAL, SCOPE_SERVER):
        raise ValueError("silo collection scope must be personal or server")
    return value


def _server_library_ids(adapter: Any) -> list[str]:
    ids = [row["key"] for row in list_libraries(adapter) if row["type"].lower() in SERVER_LIBRARY_TYPES]
    if not ids:
        raise SiloPlaylistError("silo has no movie or series library for a server collection")
    return ids


def _create_server(adapter: Any, name: str) -> PlaylistResource:
    if not is_admin(adapter):
        raise SiloServerCollectionsDenied("silo server collections need an admin connection")
    body = {"title": name, "collection_type": "manual", "library_ids": _server_library_ids(adapter)}
    resp = silo_request(adapter, "POST", "/admin/collections", json_body=body)
    if _denied(resp):
        raise SiloServerCollectionsDenied("silo server collections need an admin connection")
    if resp.status_code not in (200, 201):
        raise SiloPlaylistError(f"silo create server collection failed: {resp.status_code} {problem_of(resp)}")
    res = _server_resource(adapter, safe_json(resp) or {})
    if res is None:
        raise SiloPlaylistError("silo create server collection returned no id")
    return res


def create(adapter: Any, name: str, *, media_type: str | None = None, items: Sequence[Mapping[str, Any]] | None = None,
           privacy: str | None = None, dry_run: bool = False) -> PlaylistResource:
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    if str(media_type or "").strip().lower() == "tag":
        return _create_tag(adapter, nm, list(items or []), dry_run)
    scope = _scope(privacy)
    if dry_run:
        if scope == SCOPE_SERVER and not is_admin(adapter):
            raise SiloServerCollectionsDenied("silo server collections need an admin connection")
        extra: dict[str, Any] = {"endpoint_type": "collection", "privacy": scope}
        if scope == SCOPE_SERVER:
            extra["server"] = True
        return PlaylistResource(provider=PROVIDER, id="", name=nm, instance=_instance(adapter), can_add=True, can_remove=True,
                                can_reorder=True, media_types=MEDIA_TYPES, extra=extra)
    if scope == SCOPE_SERVER:
        res = _create_server(adapter, nm)
    else:
        resp = silo_request(adapter, "POST", "/collections", json_body={"name": nm, "collection_type": "manual"})
        if resp.status_code not in (200, 201):
            raise SiloPlaylistError(f"silo create collection failed: {resp.status_code} {problem_of(resp)}")
        res = _collection_resource(adapter, safe_json(resp) or {})
        if res is None:
            raise SiloPlaylistError("silo create collection returned no id")
    _info(FEATURE, "create_done", list_id=res.id, name=res.name, scope=scope)
    if items:
        add(adapter, res.id, items)
    return res


def _create_tag(adapter: Any, name: str, items: Sequence[Mapping[str, Any]], dry_run: bool) -> PlaylistResource:
    tag = _tag_name(name)
    if not tag:
        raise ValueError("tag name required")
    if len(tag) > TAG_NAME_MAX:
        raise SiloTagsUnsupported(f"a Silo tag can have at most {TAG_NAME_MAX} characters")
    if not is_admin(adapter):
        raise SiloTagsDenied("silo tags need an admin connection")
    resource = _tag_resource(adapter, tag)
    if dry_run:
        return resource
    _tag_counts(adapter)
    resource.extra["seed_unresolved_keys"] = [canonical_key(id_minimal(raw)) for raw in items]
    return resource


def _etag(adapter: Any, path: str) -> str:
    resp = silo_request(adapter, "GET", path)
    if resp.status_code != 200:
        raise SiloSyncError(f"silo_playlists_http_{resp.status_code}")
    tag = str(resp.headers.get("ETag") or "").strip()
    if not tag:
        raise SiloPlaylistError("silo did not return a validator")
    return tag


def rename(adapter: Any, playlist_id: Any, name: str, *, dry_run: bool = False) -> PlaylistResource:
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    if _tag_of(playlist_id):
        raise SiloTagsUnsupported("silo tags must be renamed in silo")
    resource = _resource(adapter, playlist_id)
    _writable(resource)
    kind, _raw = _ref(playlist_id)
    if dry_run:
        return PlaylistResource(provider=PROVIDER, id=resource.id, name=nm, instance=resource.instance, can_add=True, can_remove=True,
                                can_reorder=True, media_types=MEDIA_TYPES, extra=dict(resource.extra))
    path = _base_path(playlist_id)
    body = {"title": nm} if kind == SCOPE_SERVER else {"name": nm}
    resp = silo_request(adapter, "PATCH", path, json_body=body, headers={"If-Match": _etag(adapter, path)})
    if resp.status_code != 200:
        raise SiloPlaylistError(f"silo rename collection failed: {resp.status_code} {problem_of(resp)}")
    build = _server_resource if kind == SCOPE_SERVER else _collection_resource
    res = build(adapter, safe_json(resp) or {})
    if res is None:
        raise SiloPlaylistError("silo rename returned no collection")
    _info(FEATURE, "rename_done", list_id=res.id, name=res.name)
    return res


def delete(adapter: Any, playlist_id: Any, *, dry_run: bool = False) -> dict[str, Any]:
    resource = _resource(adapter, playlist_id)
    _writable(resource)
    if resource.extra.get("endpoint_type") != "collection":
        raise SiloPlaylistError(f"silo {resource.extra.get('endpoint_type')} cannot be deleted")
    if dry_run:
        return {"ok": True, "dry_run": True}
    path = _base_path(playlist_id)
    resp = silo_request(adapter, "DELETE", path, headers={"If-Match": _etag(adapter, path)})
    if resp.status_code not in (200, 204):
        raise SiloPlaylistError(f"silo delete collection failed: {resp.status_code} {problem_of(resp)}")
    _info(FEATURE, "delete_done", list_id=resource.id)
    return {"ok": True, "count": 1}


def _accepted(adapter: Any, items: Sequence[Mapping[str, Any]]) -> tuple[list[tuple[str, str]], list[dict[str, Any]]]:
    res = FreshResolver(adapter, FEATURE)
    accepted: list[tuple[str, str]] = []
    unresolved: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in items or []:
        media = id_minimal(raw)
        if str(media.get("type") or "").lower() == "series":
            media["type"] = "show"
        key = canonical_key(media)
        if not key or key in seen:
            continue
        seen.add(key)
        if media.get("type") not in MEDIA_TYPES:
            unresolved.append({"item": media, "hint": "unsupported_type"})
            continue
        cid, _kind = res.resolve(media)
        if not cid:
            unresolved.append({"item": media, "hint": "not_in_library"})
            continue
        accepted.append((key, cid))
    return accepted, unresolved


def _patch_tag(adapter: Any, content_ids: list[str], name: str, *, on: bool, updated: list[int] | None = None) -> dict[str, int]:
    body = {"item_ids": content_ids, "add": [name] if on else [], "remove": [] if on else [name]}
    resp = silo_request(adapter, "PATCH", "/admin/items/custom-tags", json_body=body)
    if _denied(resp):
        raise SiloTagsDenied("silo tags need an admin connection")
    if resp.status_code in (404, 422) and len(content_ids) > 1:
        half = len(content_ids) // 2
        return {**_patch_tag(adapter, content_ids[:half], name, on=on, updated=updated), **_patch_tag(adapter, content_ids[half:], name, on=on, updated=updated)}
    if resp.status_code not in (200, 204):
        _warn(FEATURE, "write_failed", op="add" if on else "remove", status=resp.status_code, problem=problem_of(resp) or None)
    elif updated is not None:
        body = safe_json(resp)
        updated.append(int(body.get("updated") or 0) if isinstance(body, Mapping) else 0)
    return dict.fromkeys(content_ids, resp.status_code)


def keep(adapter: Any, playlist_id: Any, items: Sequence[PlaylistItem]) -> dict[str, Any]:
    name = _tag_of(playlist_id)
    keys: dict[str, list[str]] = {}
    for item in items:
        if item.provider_media_id:
            keys.setdefault(item.provider_media_id, []).append(item.key)
    content_ids = list(keys)
    updated: list[int] = []
    gone: list[str] = []
    try:
        for start in range(0, len(content_ids), TAG_BATCH):
            raise_if_cancelled()
            statuses = _patch_tag(adapter, content_ids[start:start + TAG_BATCH], name, on=True, updated=updated)
            gone.extend(key for cid, status in statuses.items() if status == 404 for key in keys[cid])
    except SyncCancelled:
        pass
    except Exception as exc:
        _warn(FEATURE, "tag_keep_failed", error=type(exc).__name__)
    if sum(updated):
        _info(FEATURE, "tag_restored", list_id=f"{TAG_PREFIX}{name}", count=sum(updated))
    return {"restored": sum(updated), "gone_keys": gone}


def _write_tag(adapter: Any, content_ids: list[str], name: str, *, on: bool) -> dict[str, str]:
    done: dict[str, str] = {}
    for start in range(0, len(content_ids), TAG_BATCH):
        batch = content_ids[start:start + TAG_BATCH]
        sent: list[str] = []
        try:
            raise_if_cancelled()
            if on:
                found = {cid: _has_tag(adapter, cid, name) for cid in batch}
                done.update({cid: "present" if tagged else "missing" for cid, tagged in found.items() if tagged is not False})
                batch = [cid for cid in batch if found[cid] is False]
            if not batch:
                continue
            sent = batch
            statuses = _patch_tag(adapter, batch, name, on=on)
            done.update({cid: "written" if status in (200, 204) or (status == 404 and not on) else "failed" for cid, status in statuses.items()})
            sent = [cid for cid, status in statuses.items() if status >= 500]
            done.update(_settle(adapter, sent, name, on=on))
        except SyncCancelled:
            break
        except Exception as exc:
            _warn(FEATURE, "tag_write_stopped", op="add" if on else "remove", error=type(exc).__name__)
            if not isinstance(exc, PlaylistPermissionError):
                done.update(_settle(adapter, sent, name, on=on))
            if "written" not in done.values():
                raise
            break
    return done


def _settle(adapter: Any, content_ids: list[str], name: str, *, on: bool) -> dict[str, str]:
    try:
        return {cid: "written" for cid in content_ids if bool(_has_tag(adapter, cid, name)) is on}
    except (Exception, SyncCancelled):
        return {}


def _tag_change(adapter: Any, resource: PlaylistResource, items: Sequence[Mapping[str, Any]], *, on: bool) -> dict[str, Any]:
    accepted, unresolved = _accepted(adapter, items)
    done = _write_tag(adapter, list(dict.fromkeys(cid for _key, cid in accepted)), resource.name, on=on)
    confirmed = [key for key, cid in accepted if done.get(cid) == "written"]
    present = [key for key, cid in accepted if done.get(cid) == "present"]
    op = "add" if on else "remove"
    unresolved.extend({"item": {"key": key}, "hint": "not_in_library" if done.get(cid) == "missing" else f"tag_{op}_failed"}
                      for key, cid in accepted if done.get(cid) not in ("written", "present"))
    _info(FEATURE, "write_done", op=op, list_id=resource.id, applied=len(confirmed), present=len(present), unresolved=len(unresolved))
    return {"ok": True, "count": len(confirmed), "unresolved": unresolved, "confirmed_keys": confirmed, "present_keys": present, "item_ids": dict(accepted)}


def add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    resource = _resource(adapter, playlist_id)
    _writable(resource)
    if resource.extra.get("endpoint_type") == "tag":
        return _tag_change(adapter, resource, list(items or []), on=True)
    accepted, unresolved = _accepted(adapter, list(items or []))
    confirmed: list[str] = []
    favorites = resource.extra.get("endpoint_type") == "favorites"
    current = set(_member_ids(adapter, playlist_id))
    position = len(current)
    for key, cid in accepted:
        if cid in current:
            confirmed.append(key)
            continue
        if favorites:
            resp = silo_request(adapter, "PUT", f"/favorites/{quote(cid, safe='')}")
        else:
            resp = silo_request(adapter, "PUT", f"{_base_path(playlist_id)}/items/{quote(cid, safe='')}", json_body={"position": position})
        if resp.status_code in (200, 204):
            confirmed.append(key)
            current.add(cid)
            position += 1
        else:
            _warn(FEATURE, "write_failed", op="add", status=resp.status_code, problem=problem_of(resp) or None)
            hint = "not_in_collection_libraries" if resource.extra.get("server") and _outside_libraries(resp) else f"http_{resp.status_code}"
            unresolved.append({"item": {"key": key}, "hint": hint})
    _info(FEATURE, "write_done", op="add", list_id=resource.id, applied=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "count": len(confirmed), "unresolved": unresolved, "confirmed_keys": confirmed}


def remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    resource = _resource(adapter, playlist_id)
    _writable(resource)
    if resource.extra.get("endpoint_type") == "tag":
        return _tag_change(adapter, resource, list(items or []), on=False)
    members = _member_ids(adapter, playlist_id)
    lib = library(adapter, need=members)
    by_key: dict[str, str] = {}
    for cid in members:
        media = minimal_for(lib, cid)
        if media:
            by_key[canonical_key(media)] = cid
    favorites = resource.extra.get("endpoint_type") == "favorites"
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    for raw in items or []:
        media = id_minimal(raw)
        key = canonical_key(media)
        cid = by_key.get(key) or resolve_item(adapter, lib, media, feature=FEATURE)[0]
        if not cid:
            unresolved.append({"item": media, "hint": "not_in_playlist"})
            continue
        if favorites:
            resp = silo_request(adapter, "DELETE", f"/favorites/{quote(cid, safe='')}")
        else:
            resp = silo_request(adapter, "DELETE", f"{_base_path(playlist_id)}/items/{quote(cid, safe='')}")
        if resp.status_code in (200, 204, 404):
            confirmed.append(key)
        else:
            _warn(FEATURE, "write_failed", op="remove", status=resp.status_code, problem=problem_of(resp) or None)
            unresolved.append({"item": {"key": key}, "hint": f"http_{resp.status_code}"})
    _info(FEATURE, "write_done", op="remove", list_id=resource.id, applied=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "count": len(confirmed), "unresolved": unresolved, "confirmed_keys": confirmed}


def reorder(adapter: Any, playlist_id: Any, ordered_keys: Sequence[str]) -> dict[str, Any]:
    resource = _resource(adapter, playlist_id)
    if resource.extra.get("endpoint_type") != "collection" or not resource.can_reorder:
        return {"ok": True, "count": 0, "reordered": 0, "unsupported": True}
    members = _member_ids(adapter, playlist_id)
    lib = library(adapter, need=members)
    by_key = {canonical_key(m): cid for cid in members for m in [minimal_for(lib, cid)] if m}
    wanted = [by_key[k] for k in ordered_keys if k in by_key]
    rest = [cid for cid in members if cid not in set(wanted)]
    ordered = wanted + rest
    if ordered == members:
        return {"ok": True, "count": 0, "reordered": 0}
    path = f"{_base_path(playlist_id)}/items/order"
    resp = silo_request(adapter, "PUT", path, json_body={"ordered_ids": ordered}, headers={"If-Match": _etag(adapter, path)})
    if resp.status_code != 200:
        raise SiloPlaylistError(f"silo reorder collection failed: {resp.status_code} {problem_of(resp)}")
    _info(FEATURE, "reorder_done", list_id=resource.id, count=len(ordered))
    return {"ok": True, "count": len(ordered), "reordered": len(ordered)}
