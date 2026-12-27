# /providers/sync/jellyfin/_playlists.py
# Jellyfin Module for playlist sync functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)

from __future__ import annotations

from cw_platform.interactive_reads import retained_read

from collections import Counter
from contextlib import nullcontext
from dataclasses import replace
from typing import Any, Iterable, Mapping, Sequence

from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.playlists import PLAYLIST_KIND_REGULAR, PlaylistItem, PlaylistPermissionError, PlaylistResource, PlaylistSnapshot, PlaylistUserError
from cw_platform.run_control import SyncCancelled, finish_before_cancel

from ._common import (
    chunked,
    collection_add_items,
    collection_fetch_all,
    fetch_item_pages,
    collection_remove_items,
    create_collection,
    create_playlist,
    delete_item,
    key_of as jelly_key_of,
    make_logger,
    normalize as jelly_normalize,
    playlist_add_items,
    playlist_fetch_all,
    playlist_remove_entries,
    resolve_item_id,
    resolve_item_ids,
    sleep_ms,
    update_item_name,
    update_userdata,
)

_PROVIDER = "JELLYFIN"
_MEDIA_TYPES = ("movie", "show")
_RESOURCE_PREFIXES = {"playlist": "playlist:", "collection": "collection:", "tag": "tag:"}
_dbg, _info, _warn = make_logger("playlists")


class JellyfinPlaylistError(RuntimeError):
    pass


class JellyfinPlaylistNotFound(JellyfinPlaylistError):
    pass


class JellyfinPlaylistUnsupported(JellyfinPlaylistError, PlaylistUserError):
    pass


def _instance_id(adapter: Any) -> str:
    inst = getattr(adapter, "instance_id", None)
    return str(inst).strip() if inst else "default"


def _prefixed(endpoint_type: str, raw_id: Any) -> str:
    return f"{_RESOURCE_PREFIXES[endpoint_type]}{str(raw_id or '').strip()}"


def _raw_id(resource_id: Any) -> tuple[str | None, str]:
    s = str(resource_id or "").strip()
    for endpoint_type, prefix in _RESOURCE_PREFIXES.items():
        if s.lower().startswith(prefix):
            return endpoint_type, s[len(prefix):].strip()
    return None, s


def _endpoint_type(row: Mapping[str, Any]) -> str | None:
    typ = str(row.get("Type") or "").strip().lower()
    if typ == "playlist":
        return "playlist"
    if typ == "boxset":
        return "collection"
    return None


def _resource_from_row(adapter: Any, row: Mapping[str, Any], endpoint_type: str | None = None) -> PlaylistResource | None:
    raw = str(row.get("Id") or "").strip()
    if not raw:
        return None
    et = endpoint_type or _endpoint_type(row)
    if et not in _RESOURCE_PREFIXES:
        return None
    name = str(row.get("Name") or "").strip() or raw
    return PlaylistResource(
        provider=_PROVIDER,
        id=_prefixed(et, raw),
        name=name,
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=True,
        can_remove=True,
        can_reorder=False,
        media_types=_MEDIA_TYPES,
        extra={
            "endpoint_type": et,
            "raw_id": raw,
            "item_count": row.get("ChildCount") if row.get("ChildCount") is not None else row.get("RecursiveItemCount"),
        },
    )


def _fetch_resources(adapter: Any, endpoint_type: str) -> list[PlaylistResource]:
    include = "Playlist" if endpoint_type == "playlist" else "BoxSet"
    rows = fetch_item_pages(
        adapter.client,
        "/Items",
        {
            "userId": adapter.cfg.user_id,
            "IncludeItemTypes": include,
            "Recursive": True,
            "Fields": "ChildCount,RecursiveItemCount,DateCreated,DateLastMediaAdded",
            "EnableTotalRecordCount": True,
        },
        reason="jellyfin_playlist_resources",
        warn=_warn,
        endpoint_type=endpoint_type,
    )
    out: list[PlaylistResource] = []
    for row in rows:
        res = _resource_from_row(adapter, row, endpoint_type)
        if res:
            out.append(res)
    return out

@retained_read
def list_resources(adapter: Any) -> list[PlaylistResource]:
    out = _fetch_resources(adapter, "playlist")
    out.extend(_fetch_resources(adapter, "collection"))
    out.sort(key=lambda r: (str(r.extra.get("endpoint_type") or ""), r.name.lower(), r.id))
    _info("list_resources_done", count=len(out))
    return out


def _text(value: Any) -> str:
    return str(value or "").strip()


def _tag_names_of(row: Mapping[str, Any]) -> list[str]:
    return [_text(tag) for tag in row.get("Tags") or []]


def _has_tag(row: Mapping[str, Any], name: str) -> bool:
    return name.casefold() in {tag.casefold() for tag in _tag_names_of(row)}


def _tag_writable(adapter: Any) -> bool:
    response = adapter.client.get("/Users/Me")
    if getattr(response, "status_code", 0) != 200:
        return True
    policy = (response.json() or {}).get("Policy") or {}
    return policy.get("IsAdministrator") is not False


def _tag_resource(adapter: Any, name: str, *, writable: bool = True) -> PlaylistResource:
    return PlaylistResource(
        provider=_PROVIDER,
        id=_prefixed("tag", name),
        name=name,
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=writable,
        can_remove=writable,
        can_reorder=False,
        media_types=_MEDIA_TYPES,
        extra={"endpoint_type": "tag", "raw_id": name, "can_rename": False, "can_delete": False},
    )


def _tag_rows(adapter: Any, name: str) -> list[Mapping[str, Any]]:
    rows = fetch_item_pages(
        adapter.client,
        "/Items",
        {
            "userId": adapter.cfg.user_id,
            "IncludeItemTypes": "Movie,Series",
            "Recursive": True,
            "Tags": name,
            "Fields": "ProviderIds,ProductionYear,Type,Tags",
            "EnableTotalRecordCount": True,
        },
        reason="jellyfin_tag_items",
        warn=_warn,
    )
    if any(row.get("Tags") is None for row in rows):
        raise RuntimeError("jellyfin_tag_items_incomplete")
    return [row for row in rows if _has_tag(row, name)]


def _known_tag(adapter: Any, name: str) -> str:
    for row in _tag_rows(adapter, name):
        return next(tag for tag in _tag_names_of(row) if tag.casefold() == name.casefold())
    return name


def _find_resource(adapter: Any, resource_id: Any) -> PlaylistResource | None:
    et, rid = _raw_id(resource_id)
    for res in list_resources(adapter):
        raw = str(res.extra.get("raw_id") or "").strip()
        if res.id == str(resource_id or "").strip() or raw == rid:
            if not et or str(res.extra.get("endpoint_type") or "") == et:
                return res
    return None


def _resolved_resource(adapter: Any, resource_id: Any) -> tuple[str, str, PlaylistResource]:
    et, rid = _raw_id(resource_id)
    if et == "tag" and rid:
        return et, rid, _tag_resource(adapter, rid)
    res = _find_resource(adapter, resource_id)
    if res:
        raw = str(res.extra.get("raw_id") or "").strip()
        kind = str(res.extra.get("endpoint_type") or et or "playlist")
        return kind, raw or rid, res
    if not rid:
        raise JellyfinPlaylistNotFound("missing jellyfin playlist id")
    if not et:
        et = "playlist"
    return et, rid, PlaylistResource(
        provider=_PROVIDER,
        id=_prefixed(et, rid),
        name=rid,
        instance=_instance_id(adapter),
        can_read=True,
        can_add=True,
        can_remove=True,
        can_reorder=False,
        media_types=_MEDIA_TYPES,
        extra={"endpoint_type": et, "raw_id": rid},
    )


def _is_movie_or_show(row: Mapping[str, Any]) -> bool:
    typ = str(row.get("Type") or row.get("type") or "").strip().lower()
    return typ in ("movie", "show", "series")


@retained_read
def _member_rows(adapter: Any, endpoint_type: str, raw_id: str):
    if endpoint_type == "tag":
        return _tag_rows(adapter, raw_id)
    page_size = max(200, int(getattr(adapter.cfg, "watchlist_query_limit", 1000) or 1000))
    if endpoint_type == "collection":
        rows, _total = collection_fetch_all(adapter.client, adapter.cfg.user_id, raw_id, page_size=page_size)
    else:
        rows, _total = playlist_fetch_all(adapter.client, raw_id, page_size=page_size)
    return rows


def get_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    endpoint_type, raw_id, resource = _resolved_resource(adapter, playlist_id)
    if endpoint_type == "tag":
        resource = _tag_resource(adapter, raw_id, writable=_tag_writable(adapter))
    rows = _member_rows(adapter, endpoint_type, raw_id)
    items: list[PlaylistItem] = []
    for pos, row in enumerate(rows):
        if not isinstance(row, Mapping) or not _is_movie_or_show(row):
            continue
        media = jelly_normalize(row)
        items.append(
            PlaylistItem.from_media(
                media,
                playlist_item_id=row.get("PlaylistItemId") or row.get("playlistItemId") or row.get("Id"),
                position=pos if endpoint_type == "playlist" else None,
                provider_media_id=row.get("Id"),
            )
        )
    _info("snapshot_done", list_id=resource.id, endpoint_type=endpoint_type, count=len(items))
    return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)


def create(
    adapter: Any,
    name: str,
    *,
    media_type: str | None = None,
    items: Sequence[Mapping[str, Any]] | None = None,
    privacy: str | None = None,
    dry_run: bool = False,
) -> PlaylistResource:
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    if str(media_type or "").strip().lower() == "tag":
        return _create_tag(adapter, nm, list(items or []), dry_run)
    endpoint_type = "collection" if str(media_type or "").strip().lower() in ("collection", "boxset") else "playlist"
    if dry_run:
        return PlaylistResource(
            provider=_PROVIDER,
            id="",
            name=nm,
            instance=_instance_id(adapter),
            can_add=True,
            can_remove=True,
            can_reorder=False,
            media_types=_MEDIA_TYPES,
            extra={"endpoint_type": endpoint_type},
        )
    if endpoint_type == "collection":
        rid = create_collection(adapter.client, nm)
    else:
        rid = create_playlist(adapter.client, adapter.cfg.user_id, nm, is_public=privacy == "public")
    if not rid:
        raise JellyfinPlaylistError(f"jellyfin create {endpoint_type} failed")
    res = _resource_from_row(adapter, {"Id": rid, "Name": nm, "Type": "BoxSet" if endpoint_type == "collection" else "Playlist"}, endpoint_type)
    if res is None:
        raise JellyfinPlaylistError(f"jellyfin create {endpoint_type} returned no id")
    _info("create_done", list_id=res.id, endpoint_type=endpoint_type, name=res.name)
    return res


def rename(adapter: Any, playlist_id: Any, name: str, *, dry_run: bool = False) -> PlaylistResource:
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    endpoint_type, raw_id, resource = _resolved_resource(adapter, playlist_id)
    if endpoint_type == "tag":
        raise JellyfinPlaylistUnsupported("jellyfin tags must be renamed in jellyfin")
    if dry_run:
        return PlaylistResource(
            provider=_PROVIDER,
            id=resource.id,
            name=nm,
            instance=resource.instance,
            kind=resource.kind,
            can_read=resource.can_read,
            can_add=resource.can_add,
            can_remove=resource.can_remove,
            can_reorder=resource.can_reorder,
            media_types=resource.media_types,
            extra=dict(resource.extra or {}),
        )
    if not update_item_name(adapter.client, raw_id, nm):
        raise JellyfinPlaylistError(f"jellyfin rename {endpoint_type} failed")
    res = _resource_from_row(adapter, {"Id": raw_id, "Name": nm, "Type": "BoxSet" if endpoint_type == "collection" else "Playlist"}, endpoint_type)
    if res is None:
        raise JellyfinPlaylistError(f"jellyfin rename {endpoint_type} returned no id")
    _info("rename_done", list_id=res.id, endpoint_type=endpoint_type, name=res.name)
    return res


def set_privacy(adapter: Any, playlist_id: Any, privacy: str, *, dry_run: bool = False) -> PlaylistResource:
    endpoint_type, raw_id, resource = _resolved_resource(adapter, playlist_id)
    if endpoint_type != "playlist":
        raise JellyfinPlaylistError("jellyfin collections have no privacy setting")
    public = privacy == "public"
    if not dry_run:
        r = adapter.client.post(f"/Playlists/{raw_id}", json={"IsPublic": public})
        if getattr(r, "status_code", 0) not in (200, 204):
            raise JellyfinPlaylistError("jellyfin playlist privacy change failed")
    _info("privacy_done", list_id=resource.id, public=public)
    return PlaylistResource(
        provider=_PROVIDER,
        id=resource.id,
        name=resource.name,
        instance=resource.instance,
        kind=resource.kind,
        can_read=resource.can_read,
        can_add=resource.can_add,
        can_remove=resource.can_remove,
        can_reorder=resource.can_reorder,
        media_types=resource.media_types,
        extra={**dict(resource.extra or {}), "privacy": privacy},
    )


def delete(adapter: Any, playlist_id: Any, *, dry_run: bool = False) -> dict[str, Any]:
    endpoint_type, raw_id, resource = _resolved_resource(adapter, playlist_id)
    if endpoint_type != "playlist":
        raise JellyfinPlaylistUnsupported(f"jellyfin {endpoint_type}s must be deleted in jellyfin")
    if dry_run:
        return {"ok": True, "dry_run": True}
    if not delete_item(adapter.client, raw_id):
        raise JellyfinPlaylistError("jellyfin delete playlist failed")
    _info("delete_done", list_id=resource.id)
    return {"ok": True, "count": 1}


def _accepted_items(adapter: Any, items: Sequence[Mapping[str, Any]], *, copies: bool = False) -> tuple[list[tuple[str, str]], list[dict[str, Any]]]:
    accepted: list[tuple[str, str]] = []
    unresolved: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for raw in items or []:
        media = id_minimal(raw)
        typ = str(media.get("type") or "").strip().lower()
        if typ == "series":
            media["type"] = "show"
            typ = "show"
        key = canonical_key(media)
        if not key or key in seen_keys:
            continue
        seen_keys.add(key)
        if typ not in _MEDIA_TYPES:
            unresolved.append({"item": media, "hint": "unsupported_type"})
            continue
        found = resolve_item_ids(adapter, media, feature="playlists") if copies else [resolve_item_id(adapter, media, feature="playlists")]
        found = [str(iid) for iid in found if iid]
        if not found:
            unresolved.append({"item": media, "hint": "not_in_library"})
            continue
        accepted.extend((key, iid) for iid in found)
    return accepted, unresolved


def _series_user_data(adapter: Any, item_id: str) -> dict[str, Any] | None:
    response = adapter.client.get("/Items", params={"userId": adapter.cfg.user_id, "Ids": item_id})
    if getattr(response, "status_code", 0) != 200:
        return None
    rows = (response.json() or {}).get("Items") or []
    data = rows[0].get("UserData") if rows and isinstance(rows[0], Mapping) else None
    if not isinstance(data, Mapping):
        return None
    return {field: data[field] for field in ("Rating", "IsFavorite", "Likes", "Played") if data.get(field) is not None}


def _write_tag(adapter: Any, item_id: str, name: str, *, on: bool) -> tuple[bool, bool]:
    http = adapter.client
    try:
        response = http.get(f"/Users/{adapter.cfg.user_id}/Items/{item_id}")
        item = response.json() if getattr(response, "status_code", 0) == 200 else None
        if not isinstance(item, Mapping) or _text(item.get("Id")) != item_id:
            return False, True
        if _has_tag(item, name) == on:
            return True, True
        tags = list(item.get("Tags") or [])
        tags = [*tags, name] if on else [tag for tag in tags if _text(tag).casefold() != name.casefold()]
        series = item.get("Type") == "Series"
        user_data = _series_user_data(adapter, item_id) if series else None
    except Exception as exc:
        _warn("tag_read_failed", item_id=item_id, error=str(exc))
        return False, True
    if series and user_data is None:
        return False, True
    status = 0
    with finish_before_cancel():
        try:
            status = getattr(http.post(f"/Items/{item_id}", json={**item, "Tags": tags}), "status_code", 0)
        except Exception as exc:
            _warn("tag_write_failed", item_id=item_id, error=str(exc))
        kept = user_data is None or any(update_userdata(http, adapter.cfg.user_id, item_id, user_data) for _ in range(3))
    if status in (401, 403):
        raise PlaylistPermissionError("changing jellyfin tags needs an admin account")
    return status in (200, 204), kept


def _write_tags(adapter: Any, rows: Sequence[tuple[str, str]], name: str, *, on: bool) -> tuple[dict[str, list[bool]], list[str]]:
    delay = int(getattr(adapter.cfg, "watchlist_write_delay_ms", 0) or 0)
    done: dict[str, list[bool]] = {}
    warnings: list[str] = []
    for key, item_id in rows:
        if warnings:
            done.setdefault(key, []).append(False)
            continue
        try:
            with finish_before_cancel() if key in done else nullcontext():
                written, kept = _write_tag(adapter, item_id, name, on=on)
        except SyncCancelled:
            break
        done.setdefault(key, []).append(written)
        if not kept:
            _warn("series_user_data_not_confirmed", item_id=item_id)
            warnings.append("Jellyfin did not confirm the favorite of a series after a tag change. The other tag changes were stopped.")
        sleep_ms(delay)
    return done, warnings


def _tag_add(adapter: Any, resource: PlaylistResource, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    accepted, unresolved = _accepted_items(adapter, list(items or []), copies=True)
    done, warnings = _write_tags(adapter, accepted, resource.name, on=True)
    wanted = Counter(key for key, _item_id in accepted)
    confirmed = [key for key in wanted if any(done.get(key, ()))]
    unresolved.extend({"item": {"key": key}, "hint": "tag_add_failed"} for key, copies in wanted.items() if sum(done.get(key, ())) < copies)
    _info("write_done", op="add", list_id=resource.id, endpoint_type="tag", applied=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "count": len(confirmed), "unresolved": unresolved, "confirmed_keys": confirmed, "warnings": warnings}


def _tag_remove(adapter: Any, resource: PlaylistResource, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    by_key, _keys_by_id = _current_members(adapter, "tag", resource.name)
    wanted = list(dict.fromkeys(canonical_key(id_minimal(raw)) for raw in items or []))
    done, warnings = _write_tags(adapter, [(key, item_id) for key in wanted for item_id in by_key.get(key, ())], resource.name, on=False)
    confirmed = [key for key in wanted if key in by_key and sum(done.get(key, ())) == len(by_key[key])]
    unresolved = [{"item": {"key": key}, "hint": "tag_remove_failed" if key in by_key else "not_in_tag"} for key in wanted if key not in confirmed]
    _info("write_done", op="remove", list_id=resource.id, endpoint_type="tag", applied=len(confirmed), unresolved=len(unresolved))
    return {"ok": True, "count": len(confirmed), "unresolved": unresolved, "confirmed_keys": confirmed, "warnings": warnings}


def _create_tag(adapter: Any, name: str, items: Sequence[Mapping[str, Any]], dry_run: bool) -> PlaylistResource:
    resource = _tag_resource(adapter, _known_tag(adapter, name), writable=_tag_writable(adapter))
    if dry_run or not items:
        return resource
    applied = set(_tag_add(adapter, resource, items)["confirmed_keys"])
    refused = [key for key in (canonical_key(id_minimal(raw)) for raw in items) if key not in applied]
    return replace(resource, extra={**resource.extra, "seed_unresolved_keys": refused})


def add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    endpoint_type, raw_id, resource = _resolved_resource(adapter, playlist_id)
    if endpoint_type == "tag":
        return _tag_add(adapter, resource, items)
    accepted, unresolved = _accepted_items(adapter, list(items or []))
    if not accepted:
        return {"ok": True, "count": 0, "unresolved": unresolved, "confirmed_keys": []}
    qlim = max(1, int(getattr(adapter.cfg, "watchlist_query_limit", 25) or 25))
    delay = int(getattr(adapter.cfg, "watchlist_write_delay_ms", 0) or 0)
    added = 0
    confirmed: list[str] = []
    for chunk in chunked(accepted, qlim):
        ids = [iid for _key, iid in chunk]
        ok = collection_add_items(adapter.client, raw_id, ids) if endpoint_type == "collection" else playlist_add_items(adapter.client, raw_id, adapter.cfg.user_id, ids)
        if ok:
            added += len(ids)
            confirmed.extend(key for key, _iid in chunk)
        else:
            for key, _iid in chunk:
                unresolved.append({"item": {"key": key}, "hint": f"{endpoint_type}_add_failed"})
        sleep_ms(delay)
    _info("write_done", op="add", list_id=resource.id, endpoint_type=endpoint_type, applied=added, unresolved=len(unresolved))
    return {"ok": True, "count": added, "unresolved": unresolved, "confirmed_keys": confirmed}


def _current_members(adapter: Any, endpoint_type: str, raw_id: str) -> tuple[dict[str, list[str]], dict[str, set[str]]]:
    rows = _member_rows(adapter, endpoint_type, raw_id)
    by_key: dict[str, list[str]] = {}
    keys_by_id: dict[str, set[str]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or not _is_movie_or_show(row):
            continue
        key = jelly_key_of(row)
        remote_id = row.get("Id")
        member_id = remote_id if endpoint_type != "playlist" else (row.get("PlaylistItemId") or row.get("playlistItemId"))
        if not key or not member_id:
            continue
        sid = str(member_id)
        by_key.setdefault(key, []).append(sid)
        keys_by_id.setdefault(sid, set()).add(key)
    return by_key, keys_by_id


def remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    endpoint_type, raw_id, resource = _resolved_resource(adapter, playlist_id)
    if endpoint_type == "tag":
        return _tag_remove(adapter, resource, items)
    by_key, keys_by_id = _current_members(adapter, endpoint_type, raw_id)
    wanted: list[str] = []
    unresolved: list[dict[str, Any]] = []
    for raw in items or []:
        key = canonical_key(id_minimal(raw))
        ids = by_key.get(key) or []
        if not ids:
            unresolved.append({"item": id_minimal(raw), "hint": f"not_in_{endpoint_type}"})
            continue
        wanted.extend(ids)
    seen: set[str] = set()
    wanted = [x for x in wanted if not (x in seen or seen.add(x))]
    if not wanted:
        return {"ok": True, "count": 0, "unresolved": unresolved, "confirmed_keys": []}
    qlim = max(1, int(getattr(adapter.cfg, "watchlist_query_limit", 25) or 25))
    delay = int(getattr(adapter.cfg, "watchlist_write_delay_ms", 0) or 0)
    removed = 0
    confirmed_set: set[str] = set()
    for chunk in chunked(wanted, qlim):
        ok = collection_remove_items(adapter.client, raw_id, chunk) if endpoint_type == "collection" else playlist_remove_entries(adapter.client, raw_id, chunk)
        if ok:
            removed += len(chunk)
            for sid in chunk:
                confirmed_set.update(keys_by_id.get(sid, set()))
        else:
            for sid in chunk:
                unresolved.append({"item": {"key": ",".join(sorted(keys_by_id.get(sid, set())))}, "hint": f"{endpoint_type}_remove_failed"})
        sleep_ms(delay)
    _info("write_done", op="remove", list_id=resource.id, endpoint_type=endpoint_type, applied=removed, unresolved=len(unresolved))
    return {"ok": True, "count": removed, "unresolved": unresolved, "confirmed_keys": sorted(confirmed_set)}


def reorder(adapter: Any, playlist_id: Any, ordered_keys: Sequence[str]) -> dict[str, Any]:
    return {"ok": True, "count": 0, "reordered": 0, "unsupported": True}
