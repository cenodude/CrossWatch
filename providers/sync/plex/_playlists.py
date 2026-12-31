# /providers/sync/plex/_playlists.py
# Plex Module for playlist sync functions
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable as IterableABC, Mapping as MappingABC
from dataclasses import replace
from typing import Any, Mapping, Sequence
from urllib.parse import quote, urlencode

from plexapi.exceptions import Unauthorized

from cw_platform.interactive_reads import retained_read, replaying
from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.playlists import (
    PLAYLIST_KIND_REGULAR,
    PLAYLIST_KIND_SMART,
    PlaylistItem,
    PlaylistPermissionError,
    PlaylistResource,
    PlaylistSnapshot,
    PlaylistUserError,
    PlaylistUnavailableError,
)
from cw_platform.run_control import SyncCancelled, finish_before_cancel, raise_if_cancelled

from ._common import (
    extract_show_ids,
    item_guid_candidates,
    key_of as plex_key_of,
    normalize as plex_normalize,
    object_type,
    plex_feature_library_ids,
    section_allowed,
    server_find_rating_key_by_guid,
)
from ._history import (
    _build_guid_index as _hist_build_guid_index,
    _pms_find_in_guid_index as _hist_find_in_guid_index,
)
from . import _watchlist as feat_watchlist
from . import _cloud_lists as cloud_lists
from .._log import log as cw_log

_PROVIDER = "PLEX"
_FEATURE = "playlists"
_VIDEO_TYPES = {"movie", "episode"}
_COLLECTION_TYPES = {"movie", "show"}
WATCHLIST_ID = "__watchlist__"
COLLECTION_PREFIX = "collection:"
LABEL_PREFIX = "label:"
_LABEL_PAGE_SIZE = 1000
_LABEL_WRITE_SIZE = 100
_LABEL_TYPES = {"movie": 1, "show": 2}
_COLLECTION_MEDIA_TYPES = {"collection", "boxset"}
_SHOW_LIKE_TYPES = frozenset({"show", "season", "episode", "anime"})

HINT_NO_IDS = "no_ids"
HINT_NOT_IN_LIBRARY = "not_in_library"
HINT_TYPE_UNSUPPORTED = "unsupported_type"
HINT_SECTION_EXCLUDED = "section_excluded"

_HINT_RANK = {
    HINT_NO_IDS: 0,
    HINT_NOT_IN_LIBRARY: 1,
    HINT_SECTION_EXCLUDED: 2,
    HINT_TYPE_UNSUPPORTED: 3,
}


def _info(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "warn", event, **fields)


class PlaylistError(RuntimeError):
    pass


class SmartPlaylistError(PlaylistError):
    pass


class PlaylistNotFound(PlaylistError):
    pass


class PlaylistGone(PlaylistNotFound, PlaylistUnavailableError):
    pass


class PlaylistItemsRequired(PlaylistError, PlaylistUserError):
    pass


class PlaylistUnsupported(PlaylistError, PlaylistUserError):
    pass


def _instance_id(adapter: Any) -> str:
    inst = getattr(adapter, "instance_id", None)
    return str(inst).strip() if inst else "default"


def _is_watchlist_id(resource_or_id: Any) -> bool:
    raw = resource_or_id.id if isinstance(resource_or_id, PlaylistResource) else resource_or_id
    lid = str(raw or "").strip().lower()
    return lid in {WATCHLIST_ID, "watchlist", "plex:watchlist"}


def _is_collection_id(resource_or_id: Any) -> bool:
    raw = resource_or_id.id if isinstance(resource_or_id, PlaylistResource) else resource_or_id
    return str(raw or "").strip().lower().startswith(COLLECTION_PREFIX)


def _is_label_id(resource_or_id: Any) -> bool:
    raw = resource_or_id.id if isinstance(resource_or_id, PlaylistResource) else resource_or_id
    return str(raw or "").strip().lower().startswith(LABEL_PREFIX)


def _guard_not_label(playlist_id: Any) -> None:
    if _is_label_id(playlist_id):
        raise PlaylistUnsupported("plex labels cannot be renamed, deleted or ordered in CrossWatch")


def _watchlist_resource(adapter: Any) -> PlaylistResource:
    return PlaylistResource(
        provider=_PROVIDER,
        id=WATCHLIST_ID,
        name="Watchlist",
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=True,
        can_remove=True,
        can_reorder=False,
        media_types=("movie", "show"),
        extra={"builtin": "watchlist"},
    )


def _server(adapter: Any) -> Any:
    srv = getattr(getattr(adapter, "client", None), "server", None)
    if srv is None:
        raise PlaylistError("plex server not connected")
    return srv


def _is_smart(pl: Any) -> bool:
    try:
        return bool(getattr(pl, "smart", False))
    except Exception:
        return False


def _section_key(section: Any) -> str:
    for attr in ("key", "librarySectionID", "sectionID"):
        v = getattr(section, attr, None)
        if v is not None and str(v).strip():
            return str(v).strip()
    return str(getattr(section, "title", "") or "").strip()


def _section_type(section: Any) -> str:
    return str(getattr(section, "type", "") or getattr(section, "TYPE", "") or "").strip().lower()


def _collection_subtype(section: Any, coll: Any) -> str:
    sub = str(getattr(coll, "subtype", "") or "").strip().lower()
    return sub if sub in _COLLECTION_TYPES else _section_type(section)


def _collection_id(section: Any, coll: Any) -> str:
    sid = _section_key(section)
    rk = getattr(coll, "ratingKey", None) or getattr(coll, "key", None) or getattr(coll, "title", "")
    return f"{COLLECTION_PREFIX}{sid}:{str(rk or '').strip()}"


def _parse_collection_id(value: Any) -> tuple[str, str] | None:
    raw = str(value or "").strip()
    if not raw.lower().startswith(COLLECTION_PREFIX):
        return None
    rest = raw[len(COLLECTION_PREFIX):]
    if ":" not in rest:
        return None
    sid, rid = rest.split(":", 1)
    sid = sid.strip()
    rid = rid.strip()
    if not sid or not rid:
        return None
    return sid, rid


def _playlist_type(pl: Any) -> str:
    return str(getattr(pl, "playlistType", "") or "").lower()


def _resource_from_playlist(adapter: Any, pl: Any) -> PlaylistResource:
    smart = _is_smart(pl)
    rk = getattr(pl, "ratingKey", None)
    pid = str(rk if rk is not None else (getattr(pl, "key", None) or getattr(pl, "title", "")))
    return PlaylistResource(
        provider=_PROVIDER,
        id=pid,
        name=str(getattr(pl, "title", "") or pid),
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_SMART if smart else PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=not smart,
        can_remove=not smart,
        can_reorder=not smart,
        media_types=("movie", "episode"),
        extra={"endpoint_type": "playlist", "raw_id": pid},
    )


def _resource_from_collection(adapter: Any, section: Any, coll: Any) -> PlaylistResource | None:
    subtype = _collection_subtype(section, coll)
    if subtype not in _COLLECTION_TYPES:
        return None
    smart = _is_smart(coll)
    cid = _collection_id(section, coll)
    raw = str(getattr(coll, "ratingKey", None) or "").strip()
    return PlaylistResource(
        provider=_PROVIDER,
        id=cid,
        name=str(getattr(coll, "title", "") or raw or cid),
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_SMART if smart else PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=not smart,
        can_remove=not smart,
        can_reorder=False,
        media_types=(subtype,),
        extra={
            "endpoint_type": "collection",
            "raw_id": raw,
            "section_id": _section_key(section),
            "section_title": str(getattr(section, "title", "") or ""),
            "subtype": subtype,
            "smart": smart,
            "can_rename": not smart,
            "can_delete": not smart,
            "item_count": getattr(coll, "childCount", None),
        },
    )


def _iter_video_playlists(srv: Any) -> list[Any]:
    try:
        playlists = list(srv.playlists() or [])
    except Exception as e:
        _warn("list_failed", error=str(e))
        raise
    return [pl for pl in playlists if _playlist_type(pl) in ("", "video")]


def _iter_collection_sections(srv: Any) -> list[Any]:
    try:
        sections = list(srv.library.sections() or [])
    except Exception as e:
        _warn("collection_sections_failed", error=str(e))
        raise
    return [sec for sec in sections if _section_type(sec) in _COLLECTION_TYPES]


def _iter_collections(srv: Any) -> list[tuple[Any, Any]]:
    out: list[tuple[Any, Any]] = []
    for sec in _iter_collection_sections(srv):
        try:
            cols = list(sec.collections() or [])
        except Exception as e:
            _warn("collection_list_failed", section=_section_key(sec), error=str(e))
            raise
        for coll in cols:
            if _collection_subtype(sec, coll) in _COLLECTION_TYPES:
                out.append((sec, coll))
    return out


def _first_from_call(obj: Any, name: str, **kwargs: Any) -> Any | None:
    fn = getattr(obj, name, None)
    if not callable(fn):
        return None
    def _first_value(value: Any) -> Any | None:
        if value is None:
            return None
        if isinstance(value, IterableABC) and not isinstance(value, (str, bytes, MappingABC)):
            values = list(value)
            return values[0] if values else None
        return value

    try:
        value = fn(**kwargs)
    except TypeError:
        try:
            value = fn()
        except Exception:
            return None
    except Exception:
        return None
    return _first_value(value)


def _first_empty_playlist_seed(adapter: Any) -> Any | None:
    try:
        sections = list(adapter.libraries(types=("movie",)) or [])
    except Exception:
        sections = []
    for section in sections:
        item = _first_from_call(section, "search", maxresults=1)
        if item is None:
            item = _first_from_call(section, "all")
        if item is not None:
            return item

    try:
        sections = list(adapter.libraries(types=("show",)) or [])
    except Exception:
        sections = []
    for section in sections:
        item = _first_from_call(section, "searchEpisodes", maxresults=1)
        if item is not None:
            return item

    return None


def _label_keys(srv: Any) -> dict[str, str]:
    sections = _iter_collection_sections(srv)
    if not sections:
        return {}
    root = srv.query(f"/library/sections/{_section_key(sections[0])}/label")
    out: dict[str, str] = {}
    for row in root if root is not None else ():
        title = str(row.attrib.get("title") or "").strip()
        key = str(row.attrib.get("key") or "").strip()
        if title and key:
            out.setdefault(title, key)
    return out


def _label_name(playlist_id: Any) -> str:
    return str(playlist_id or "").strip()[len(LABEL_PREFIX):].strip()


def _known_label(labels: Mapping[str, str], name: str) -> str:
    return name if name in labels else next((n for n in labels if n.casefold() == name.casefold()), "")


def _label_resource(adapter: Any, name: str, **extra: Any) -> PlaylistResource:
    writable = not getattr(_server(adapter), "readOnlyLibraries", False)
    return PlaylistResource(
        provider=_PROVIDER,
        id=f"{LABEL_PREFIX}{name}",
        name=name,
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=writable,
        can_remove=writable,
        can_reorder=False,
        media_types=("movie", "show"),
        extra={"endpoint_type": "label", "can_rename": False, "can_delete": False, **extra},
    )


@retained_read
def _label_members(adapter: Any, name: str) -> tuple[bool, list[dict[str, Any]]]:
    srv = _server(adapter)
    labels = _label_keys(srv)
    known = _known_label(labels, name)
    if not known:
        return False, []
    out: list[dict[str, Any]] = []
    for section in _iter_collection_sections(srv):
        section_type = _section_type(section)
        section_id = _section_key(section)
        path = f"/library/sections/{section_id}/all?type={_LABEL_TYPES[section_type]}&label={labels[known]}&includeGuids=1"
        try:
            rows = list(srv.fetchItems(path, container_size=_LABEL_PAGE_SIZE) or [])
        except Exception as e:
            _warn("label_snapshot_failed", list_id=f"{LABEL_PREFIX}{name}", section=section_id, error=str(e))
            raise
        for obj in rows:
            if str(getattr(obj, "type", "") or "").lower() == section_type:
                out.append({"section": section_id, "type": section_type, "id": str(obj.ratingKey), "media": plex_normalize(obj)})
    return True, out


def _label_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    name = _label_name(playlist_id)
    exists, rows = _label_members(adapter, name)
    items: dict[str, PlaylistItem] = {}
    for row in rows:
        item = PlaylistItem.from_media(row["media"], position=len(items), provider_media_id=row["id"])
        items.setdefault(item.key, item)
    resource = _label_resource(adapter, name) if exists else _label_resource(adapter, name, absent=True)
    _info("snapshot_done", list_id=resource.id, count=len(items))
    return PlaylistSnapshot(resource=resource, items=list(items.values()), checkpoint=None)


def _edit_label(adapter: Any, titles: Sequence[Sequence[Mapping[str, Any]]], name: str, *, on: bool) -> set[str]:
    done: set[str] = set()
    for start in range(0, len(titles), _LABEL_WRITE_SIZE):
        try:
            raise_if_cancelled()
        except SyncCancelled:
            break
        groups: dict[tuple[str, str], list[str]] = {}
        for row in (row for copies in titles[start:start + _LABEL_WRITE_SIZE] for row in copies):
            ids = groups.setdefault((str(row["section"]), str(row["type"])), [])
            if row["id"] not in ids:
                ids.append(str(row["id"]))
        with finish_before_cancel():
            for (section_id, media_type), ids in groups.items():
                if _write_label(adapter, section_id, media_type, ids, name, on=on):
                    done.update(ids)
    return done


def _write_label(adapter: Any, section_id: str, media_type: str, ids: Sequence[str], name: str, *, on: bool) -> bool:
    srv = _server(adapter)
    change = {"label[0].tag.tag": name} if on else {"label[].tag.tag-": quote(name)}
    query = urlencode({"type": _LABEL_TYPES[media_type], "id": ",".join(ids), **change, "label.locked": 1}, quote_via=quote)
    try:
        srv.query(f"/library/sections/{section_id}/all?{query}", method=srv._session.put)
    except Exception as e:
        if isinstance(e, Unauthorized) or str(e).startswith("(403)"):
            raise PlaylistPermissionError("changing plex labels needs the server owner") from e
        _warn("label_write_failed", list_id=f"{LABEL_PREFIX}{name}", section=section_id, count=len(ids), error=str(e))
        return False
    return True


def _title_index(adapter: Any) -> Mapping[str, Any]:
    allow = {str(x).strip() for x in plex_feature_library_ids(adapter, _FEATURE) or () if str(x).strip()}
    try:
        return _hist_build_guid_index(adapter, allow, feature="playlists")
    except Exception as e:
        _warn("title_index_unavailable", error=str(e))
        return {}


def _label_copies(obj: Any, index: Mapping[str, Any]) -> list[dict[str, Any]]:
    media_type = object_type(obj)
    media = plex_normalize(obj)
    copies = index.get(f"{media_type}_copies") or {}
    sections = {str(obj.ratingKey): str(getattr(obj, "librarySectionID", "") or "")}
    for guid in item_guid_candidates(media.get("ids") or {}, {}, media):
        for rating_key, section_id in copies.get(guid.lower(), ()):
            sections.setdefault(rating_key, section_id)
    return [{"section": section_id, "type": media_type, "id": rating_key} for rating_key, section_id in sections.items()]


def _label_add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    name = _label_name(playlist_id)
    resolved, keys, unresolved = _resolve_items(adapter, list(items or []), accept=_COLLECTION_TYPES)
    index = _title_index(adapter) if resolved else {}
    rows = [_label_copies(obj, index) for obj in resolved]
    done = _edit_label(adapter, rows, name, on=True)
    confirmed = [key for key, copies in zip(keys, rows) if any(row["id"] in done for row in copies)]
    unresolved.extend({"item": plex_normalize(obj), "hint": "add_failed"} for obj, copies in zip(resolved, rows) if not all(row["id"] in done for row in copies))
    _write_done("add", f"{LABEL_PREFIX}{name}", len(confirmed), unresolved)
    return {
        "ok": True,
        "count": len(confirmed),
        "unresolved": unresolved,
        "confirmed_keys": confirmed,
        "warnings": _resolve_warnings(unresolved, target="label"),
    }


def _label_remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    name = _label_name(playlist_id)
    _exists, members = _label_members(adapter, name)
    by_key: dict[str, list[dict[str, Any]]] = {}
    for row in members:
        by_key.setdefault(canonical_key(row["media"]), []).append(row)
    wanted = list(dict.fromkeys(canonical_key(id_minimal(raw)) for raw in items or []))
    done = _edit_label(adapter, [by_key[key] for key in wanted if key in by_key], name, on=False)
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    for key in wanted:
        if key not in by_key:
            unresolved.append({"item": {"key": key}, "hint": "not_in_label"})
        elif all(row["id"] in done for row in by_key[key]):
            confirmed.append(key)
        else:
            unresolved.append({"item": {"key": key}, "hint": "remove_failed"})
    _write_done("remove", f"{LABEL_PREFIX}{name}", len(confirmed), unresolved)
    return {"ok": True, "count": len(confirmed), "unresolved": unresolved, "confirmed_keys": confirmed}


def _create_label(adapter: Any, name: str, items: Sequence[Mapping[str, Any]], dry_run: bool) -> PlaylistResource:
    resource = _label_resource(adapter, _known_label(_label_keys(_server(adapter)), name) or name)
    if dry_run or not items:
        return resource
    applied = set(_label_add(adapter, resource.id, items)["confirmed_keys"])
    refused = [key for key in (canonical_key(id_minimal(raw)) for raw in items) if key not in applied]
    return replace(resource, extra={**resource.extra, "seed_unresolved_keys": refused})


@retained_read
def list_resources(adapter: Any) -> list[PlaylistResource]:
    out = [_watchlist_resource(adapter)]
    srv = getattr(getattr(adapter, "client", None), "server", None)
    if srv is not None:
        out.extend(_resource_from_playlist(adapter, pl) for pl in _iter_video_playlists(srv))
        for section, coll in _iter_collections(srv):
            res = _resource_from_collection(adapter, section, coll)
            if res:
                out.append(res)
    elif not cloud_lists.available(adapter):
        raise PlaylistError("plex server not connected")
    try:
        out.extend(cloud_lists.list_resources(adapter))
    except PlaylistUnavailableError as exc:
        if srv is None:
            raise
        _warn("cloud_lists_unavailable", error_type=type(exc).__name__)
    if srv is not None:
        try:
            out.extend(_label_resource(adapter, name) for name in sorted(_label_keys(srv), key=str.casefold))
        except Exception as exc:
            _warn("labels_unavailable", error_type=type(exc).__name__)
    _info("list_resources_done", count=len(out))
    return out


def _find_playlist(srv: Any, playlist_id: Any) -> Any:
    want = str(playlist_id or "").strip()
    if not want:
        raise PlaylistNotFound("missing playlist id")
    if replaying() and want.isdigit():
        return srv.fetchItem(int(want))
    for pl in _iter_video_playlists(srv):
        rk = str(getattr(pl, "ratingKey", "") or "")
        if rk and rk == want:
            return pl
    for pl in _iter_video_playlists(srv):
        if str(getattr(pl, "title", "") or "") == want:
            return pl
    raise PlaylistGone(f"plex playlist not found: {want}")


def _find_collection(srv: Any, collection_id: Any) -> tuple[Any, Any]:
    parsed = _parse_collection_id(collection_id)
    if not parsed:
        raise PlaylistNotFound("missing plex collection id")
    want_section, want_key = parsed
    if replaying() and want_key.isdigit():
        return srv.library.sectionByID(int(want_section)), srv.fetchItem(int(want_key))
    for section, coll in _iter_collections(srv):
        if _section_key(section) != want_section:
            continue
        rk = str(getattr(coll, "ratingKey", "") or "")
        key = str(getattr(coll, "key", "") or "")
        title = str(getattr(coll, "title", "") or "")
        if want_key in {rk, key, title}:
            return section, coll
    raise PlaylistGone(f"plex collection not found: {collection_id}")


def _obj_key(obj: Any) -> str:
    try:
        return plex_key_of(obj)
    except Exception:
        return ""


@retained_read
def get_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    if str(playlist_id).startswith(cloud_lists.PREFIX):
        return cloud_lists.get_snapshot(adapter, playlist_id)
    if _is_label_id(playlist_id):
        return _label_snapshot(adapter, playlist_id)
    if _is_watchlist_id(playlist_id):
        resource = _watchlist_resource(adapter)
        idx = feat_watchlist.build_index(adapter, dates=False) or {}
        items = [PlaylistItem.from_media(m, position=i) for i, m in enumerate(idx.values()) if isinstance(m, Mapping)]
        _info("snapshot_done", list_id=WATCHLIST_ID, count=len(items))
        return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)

    srv = _server(adapter)
    if _is_collection_id(playlist_id):
        section, coll = _find_collection(srv, playlist_id)
        resource = _resource_from_collection(adapter, section, coll)
        if resource is None:
            raise PlaylistNotFound(f"plex collection not supported: {playlist_id}")
        try:
            raw = list(coll.items() or [])
        except Exception as e:
            _warn("collection_snapshot_failed", list_id=resource.id, error=str(e))
            raise
        subtype = _collection_subtype(section, coll)
        items = []
        for pos, obj in enumerate(raw):
            if str(getattr(obj, "type", "") or "").lower() != subtype:
                continue
            items.append(
                PlaylistItem.from_media(
                    plex_normalize(obj),
                    playlist_item_id=getattr(obj, "ratingKey", None),
                    position=pos,
                    provider_media_id=getattr(obj, "ratingKey", None),
                )
            )
        _info("snapshot_done", list_id=resource.id, count=len(items))
        return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)

    pl = _find_playlist(srv, playlist_id)
    resource = _resource_from_playlist(adapter, pl)

    items: list[PlaylistItem] = []
    try:
        raw = list(pl.items() or [])
    except Exception as e:
        _warn("snapshot_failed", list_id=resource.id, error=str(e))
        raise

    for pos, obj in enumerate(raw):
        typ = str(getattr(obj, "type", "") or "").lower()
        if typ not in _VIDEO_TYPES:
            continue
        media = plex_normalize(obj)
        items.append(
            PlaylistItem.from_media(
                media,
                playlist_item_id=getattr(obj, "playlistItemID", None),
                position=pos,
                provider_media_id=getattr(obj, "ratingKey", None),
            )
        )
    _info("snapshot_done", list_id=resource.id, count=len(items))
    return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)


def _library_type_for(item: Mapping[str, Any]) -> str:
    return "show" if str(item.get("type") or "").strip().lower() in _SHOW_LIKE_TYPES else "movie"


def _fetch(srv: Any, rating_key: Any) -> Any | None:
    try:
        return srv.fetchItem(int(rating_key))
    except Exception:
        return None


def _resolve_object(
    adapter: Any,
    item: Mapping[str, Any],
    *,
    accept: set[str],
    allow: set[str],
) -> tuple[Any | None, str, str]:
    srv = getattr(getattr(adapter, "client", None), "server", None)
    if srv is None:
        return None, "", HINT_NOT_IN_LIBRARY

    raw_ids = item.get("ids")
    ids = dict(raw_ids) if isinstance(raw_ids, Mapping) else {}
    guids = item_guid_candidates(ids, extract_show_ids(item) or {}, item)

    candidates: list[Any] = []
    plex_rk = ids.get("plex")
    if plex_rk:
        obj = _fetch(srv, plex_rk)
        if obj is not None:
            candidates.append(obj)

    rk = None
    if guids:
        try:
            rk = server_find_rating_key_by_guid(srv, guids)
        except Exception:
            rk = None
        if rk:
            obj = _fetch(srv, rk)
            if obj is not None:
                candidates.append(obj)
        rk_idx = None
        try:
            _hist_build_guid_index(adapter, allow, feature="playlists")
            rk_idx = _hist_find_in_guid_index(_library_type_for(item), guids)
        except Exception:
            rk_idx = None
        if rk_idx and str(rk_idx) != str(rk or ""):
            obj = _fetch(srv, rk_idx)
            if obj is not None:
                candidates.append(obj)

    if not candidates:
        return None, "", (HINT_NO_IDS if not (guids or plex_rk) else HINT_NOT_IN_LIBRARY)

    miss = ""
    for obj in candidates:
        otype = object_type(obj)
        if not section_allowed(obj, allow):
            if _HINT_RANK[HINT_SECTION_EXCLUDED] > _HINT_RANK.get(miss, -1):
                miss = HINT_SECTION_EXCLUDED
            continue
        if accept and otype not in accept:
            if _HINT_RANK[HINT_TYPE_UNSUPPORTED] > _HINT_RANK.get(miss, -1):
                miss = HINT_TYPE_UNSUPPORTED
            continue
        return obj, otype, ""
    return None, object_type(candidates[0]), (miss or HINT_NOT_IN_LIBRARY)


def _resolve_items(
    adapter: Any,
    items: Sequence[Mapping[str, Any]],
    *,
    accept: set[str] | None = None,
    allow: set[str] | None = None,
) -> tuple[list[Any], list[str], list[dict[str, Any]]]:
    accepted = set(accept or _VIDEO_TYPES)
    allowed = set(allow) if allow is not None else plex_feature_library_ids(adapter, _FEATURE)
    allowed = {str(x).strip() for x in (allowed or set()) if str(x).strip()}
    resolved: list[Any] = []
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in items or []:
        m = id_minimal(raw)
        if isinstance(raw, Mapping) and raw.get("show_ids"):
            m["show_ids"] = raw.get("show_ids")
        key = canonical_key(m)
        if key in seen:
            continue
        seen.add(key)
        obj, matched_type, hint = _resolve_object(adapter, m, accept=accepted, allow=allowed)
        if obj is None:
            miss: dict[str, Any] = {"item": m, "hint": hint or HINT_NOT_IN_LIBRARY}
            if matched_type:
                miss["matched_type"] = matched_type
            unresolved.append(miss)
            continue
        resolved.append(obj)
        confirmed.append(key)
    return resolved, confirmed, unresolved


def _hint_counts(unresolved: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for u in unresolved or []:
        hint = str((u or {}).get("hint") or "unknown")
        out[hint] = out.get(hint, 0) + 1
    return out


def _unresolved_sample(unresolved: Sequence[Mapping[str, Any]], limit: int = 3) -> list[str]:
    out: list[str] = []
    for u in unresolved or []:
        item = u.get("item") if isinstance(u, Mapping) else None
        if not isinstance(item, Mapping):
            continue
        title = str(item.get("series_title") or item.get("title") or "").strip()
        if title:
            out.append(title)
        if len(out) >= limit:
            break
    return out


def _write_done(op: str, list_id: Any, applied: int, unresolved: Sequence[Mapping[str, Any]]) -> None:
    fields: dict[str, Any] = {"op": op, "list_id": str(list_id), "applied": int(applied), "unresolved": len(unresolved)}
    if unresolved:
        fields["hints"] = _hint_counts(unresolved)
        sample = _unresolved_sample(unresolved)
        if sample:
            fields["sample"] = sample
    _info("write_done", **fields)


def _resolve_warnings(unresolved: Sequence[Mapping[str, Any]], *, target: str) -> list[str]:
    hints = _hint_counts(unresolved)
    out: list[str] = []
    n = hints.get(HINT_TYPE_UNSUPPORTED) or 0
    if n:
        out.append(f"{n} item(s) matched in plex but are the wrong type for this {target}")
    n = hints.get(HINT_NOT_IN_LIBRARY) or 0
    if n:
        out.append(f"{n} item(s) are not in this plex library")
    return out


def create(
    adapter: Any,
    name: str,
    *,
    media_type: str | None = None,
    items: Sequence[Mapping[str, Any]] | None = None,
    privacy: str | None = None,
    dry_run: bool = False,
) -> PlaylistResource:
    if str(media_type or "").strip().lower() == "cloud_list":
        return cloud_lists.create(adapter, name, privacy=privacy, items=items, dry_run=dry_run)
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    if str(media_type or "").strip().lower() == "label":
        return _create_label(adapter, nm, list(items or []), dry_run)
    if str(media_type or "").strip().lower() in _COLLECTION_MEDIA_TYPES:
        raise PlaylistUnsupported("plex collections must be created in plex, they cannot be created from crosswatch")
    if dry_run:
        return PlaylistResource(
            provider=_PROVIDER,
            id="",
            name=nm,
            instance=_instance_id(adapter),
            can_add=True,
            can_remove=True,
            can_reorder=True,
            media_types=("movie", "episode"),
        )
    lst = list(items or [])
    if not lst:
        srv = _server(adapter)
        seed = _first_empty_playlist_seed(adapter)
        if seed is None:
            raise PlaylistItemsRequired("plex cannot create an empty playlist without at least one library item")
        try:
            pl = srv.createPlaylist(nm, items=[seed])
            try:
                pl.removeItems([seed])
            except Exception:
                try:
                    pl = pl.reload()
                    pl.removeItems([seed])
                except Exception as e:
                    _warn("create_seed_remove_failed", name=nm, error=str(e))
                    raise PlaylistError(f"plex created playlist '{nm}' but could not remove the seed item: {e}") from e
        except PlaylistError:
            raise
        except Exception as e:
            _warn("create_empty_failed", name=nm, error=str(e))
            raise PlaylistError(f"plex create empty playlist failed: {e}") from e
        _info("create_empty_done", name=nm)
        return _resource_from_playlist(adapter, pl)

    srv = _server(adapter)
    resolved, _confirmed, unresolved = _resolve_items(adapter, lst)
    if not resolved:
        _warn("create_unresolved", name=nm, count=len(lst), hints=_hint_counts(unresolved))
        raise PlaylistItemsRequired("none of the source items exist in this plex library")
    try:
        pl = srv.createPlaylist(nm, items=resolved)
    except Exception as e:
        _warn("create_failed", name=nm, error=str(e))
        raise PlaylistError(f"plex create playlist failed: {e}") from e
    _info("create_done", name=nm, seeded=len(resolved))
    return _resource_from_playlist(adapter, pl)


def rename(adapter: Any, playlist_id: Any, name: str, *, dry_run: bool = False) -> PlaylistResource:
    _guard_not_label(playlist_id)
    if str(playlist_id).startswith(cloud_lists.PREFIX):
        return cloud_lists.update(adapter, playlist_id, name=name, dry_run=dry_run)
    if _is_watchlist_id(playlist_id):
        raise PlaylistUnsupported("plex watchlist cannot be renamed as a playlist")
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    srv = _server(adapter)
    section, pl = _find_collection(srv, playlist_id) if _is_collection_id(playlist_id) else (None, _find_playlist(srv, playlist_id))
    _guard_writable(pl)
    if dry_run:
        if section is not None:
            resource = _resource_from_collection(adapter, section, pl)
            if resource is None:
                raise PlaylistUnsupported("unsupported plex collection type")
            return replace(resource, name=nm)
        return PlaylistResource(
            provider=_PROVIDER,
            id=str(getattr(pl, "ratingKey", None) or playlist_id),
            name=nm,
            instance=_instance_id(adapter),
            can_add=True,
            can_remove=True,
            can_reorder=True,
            media_types=("movie", "episode"),
        )
    try:
        edit_title = getattr(pl, "editTitle", None)
        if callable(edit_title):
            edit_title(nm)
        else:
            edit = getattr(pl, "edit", None)
            if not callable(edit):
                raise PlaylistUnsupported("plex playlist rename is not supported by this plexapi version")
            edit(title=nm)
        try:
            pl = pl.reload()
        except Exception:
            setattr(pl, "title", nm)
    except PlaylistError:
        raise
    except Exception as e:
        _warn("rename_failed", list_id=str(playlist_id), error=str(e))
        raise PlaylistError(f"plex rename playlist failed: {e}") from e
    _info("rename_done", list_id=str(playlist_id), name=nm)
    if section is not None:
        resource = _resource_from_collection(adapter, section, pl)
        if resource is None:
            raise PlaylistUnsupported("unsupported plex collection type")
        return resource
    return _resource_from_playlist(adapter, pl)


def delete(adapter: Any, playlist_id: Any, *, dry_run: bool = False) -> dict[str, Any]:
    _guard_not_label(playlist_id)
    if str(playlist_id).startswith(cloud_lists.PREFIX):
        return cloud_lists.delete(adapter, playlist_id, dry_run=dry_run)
    if _is_watchlist_id(playlist_id):
        raise PlaylistUnsupported("plex watchlist cannot be deleted as a playlist")
    srv = _server(adapter)
    pl = _find_collection(srv, playlist_id)[1] if _is_collection_id(playlist_id) else _find_playlist(srv, playlist_id)
    _guard_writable(pl)
    if dry_run:
        return {"ok": True, "dry_run": True}
    try:
        delete_playlist = getattr(pl, "delete", None)
        if not callable(delete_playlist):
            raise PlaylistUnsupported("plex playlist delete is not supported by this plexapi version")
        delete_playlist()
    except PlaylistError:
        raise
    except Exception as e:
        _warn("delete_failed", list_id=str(playlist_id), error=str(e))
        raise PlaylistError(f"plex delete playlist failed: {e}") from e
    _info("delete_done", list_id=str(playlist_id))
    return {"ok": True, "count": 1}


def _confirmed_keys(items: Sequence[Mapping[str, Any]], unresolved: Sequence[Mapping[str, Any]]) -> list[str]:
    unresolved_keys: set[str] = set()
    for u in unresolved or []:
        obj = u.get("item") if isinstance(u, Mapping) else None
        if isinstance(obj, Mapping):
            try:
                unresolved_keys.add(canonical_key(id_minimal(obj)))
            except Exception:
                pass
    out: list[str] = []
    seen: set[str] = set()
    for it in items or []:
        try:
            k = canonical_key(id_minimal(it))
        except Exception:
            k = ""
        if not k or k in seen or k in unresolved_keys:
            continue
        seen.add(k)
        out.append(k)
    return out


def _guard_writable(pl: Any) -> None:
    if _is_smart(pl):
        raise SmartPlaylistError("cannot write to a plex smart playlist")
    if _playlist_type(pl) not in ("", "video"):
        raise PlaylistError("plex playlist is not a video playlist")


def add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    if _is_label_id(playlist_id):
        return _label_add(adapter, playlist_id, items)
    if str(playlist_id).startswith(cloud_lists.PREFIX):
        return cloud_lists.add(adapter, playlist_id, items)
    if _is_watchlist_id(playlist_id):
        lst = list(items or [])
        count, unresolved = feat_watchlist.add(adapter, lst)
        return {"ok": True, "count": int(count or 0), "unresolved": unresolved, "confirmed_keys": _confirmed_keys(lst, unresolved)}

    srv = _server(adapter)
    if _is_collection_id(playlist_id):
        section, coll = _find_collection(srv, playlist_id)
        resource = _resource_from_collection(adapter, section, coll)
        if resource is None:
            raise PlaylistNotFound(f"plex collection not supported: {playlist_id}")
        if resource.is_smart:
            raise SmartPlaylistError("cannot write to a plex smart collection")
        subtype = str(resource.extra.get("subtype") or "").strip().lower()
        section_id = str(resource.extra.get("section_id") or "").strip()
        allow = {section_id} if section_id else None
        resolved, confirmed, unresolved = _resolve_items(
            adapter,
            list(items or []),
            accept={subtype},
            allow=allow,
        )
        added = 0
        if resolved:
            try:
                coll.addItems(resolved)
                added = len(resolved)
            except Exception as e:
                _warn("collection_add_failed", list_id=resource.id, error=str(e))
                for obj in resolved:
                    unresolved.append({"item": plex_normalize(obj), "hint": "add_failed"})
                confirmed = []
                added = 0
        _write_done("add", resource.id, added, unresolved)
        return {
            "ok": True,
            "count": added,
            "unresolved": unresolved,
            "confirmed_keys": confirmed,
            "warnings": _resolve_warnings(unresolved, target="collection"),
        }

    pl = _find_playlist(srv, playlist_id)
    _guard_writable(pl)

    resolved, confirmed, unresolved = _resolve_items(adapter, list(items or []))
    added = 0
    if resolved:
        try:
            pl.addItems(resolved)
            added = len(resolved)
        except Exception as e:
            _warn("add_failed", list_id=str(playlist_id), error=str(e))
            for obj in resolved:
                unresolved.append({"item": plex_normalize(obj), "hint": "add_failed"})
            confirmed = []
            added = 0
    _write_done("add", playlist_id, added, unresolved)
    return {
        "ok": True,
        "count": added,
        "unresolved": unresolved,
        "confirmed_keys": confirmed,
        "warnings": _resolve_warnings(unresolved, target="playlist"),
    }


def remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    if _is_label_id(playlist_id):
        return _label_remove(adapter, playlist_id, items)
    if str(playlist_id).startswith(cloud_lists.PREFIX):
        return cloud_lists.remove(adapter, playlist_id, items)
    if _is_watchlist_id(playlist_id):
        lst = list(items or [])
        count, unresolved = feat_watchlist.remove(adapter, lst)
        return {"ok": True, "count": int(count or 0), "unresolved": unresolved, "confirmed_keys": _confirmed_keys(lst, unresolved)}

    if replaying():
        snapshot = get_snapshot(adapter, playlist_id)
        if not snapshot.resource.can_remove:
            raise SmartPlaylistError("cannot write to this plex list")
        srv = _server(adapter)
        resource = snapshot.resource
        base = "/library/collections" if _is_collection_id(playlist_id) else "/playlists"
        present = snapshot.by_key()
        confirmed, unresolved = [], []
        for raw in items or []:
            key = canonical_key(id_minimal(raw))
            member = present.get(key)
            if member is None or not member.playlist_item_id:
                unresolved.append({"item": id_minimal(raw), "hint": "playlist_item_id_unavailable"})
                continue
            try:
                srv.query(f"{base}/{resource.extra['raw_id']}/items/{member.playlist_item_id}", method=srv._session.delete)
                confirmed.append(key)
            except Exception as exc:
                _warn("remove_item_failed", list_id=resource.id, error=str(exc))
                unresolved.append({"item": id_minimal(raw), "hint": "remove_failed"})
        return {"ok": not unresolved, "count": len(confirmed), "confirmed_keys": confirmed, "unresolved": unresolved}

    srv = _server(adapter)
    if _is_collection_id(playlist_id):
        section, coll = _find_collection(srv, playlist_id)
        resource = _resource_from_collection(adapter, section, coll)
        if resource is None:
            raise PlaylistNotFound(f"plex collection not supported: {playlist_id}")
        if resource.is_smart:
            raise SmartPlaylistError("cannot write to a plex smart collection")
        wanted: set[str] = set()
        for raw in items or []:
            try:
                wanted.add(canonical_key(id_minimal(raw)))
            except Exception:
                continue
        try:
            current = list(coll.items() or [])
        except Exception as e:
            _warn("collection_remove_failed", list_id=resource.id, error=str(e))
            current = []
        present: dict[str, Any] = {}
        for obj in current:
            k = _obj_key(obj)
            if k and k not in present:
                present[k] = obj
        removed = 0
        confirmed: list[str] = []
        unresolved: list[dict[str, Any]] = []
        for key in wanted:
            obj = present.get(key)
            if obj is None:
                unresolved.append({"item": {"key": key}, "hint": "not_in_collection"})
                continue
            try:
                coll.removeItems(obj)
                removed += 1
                confirmed.append(key)
            except Exception as e:
                _warn("collection_remove_item_failed", list_id=resource.id, error=str(e))
                unresolved.append({"item": {"key": key}, "hint": "remove_failed"})
        _write_done("remove", resource.id, removed, unresolved)
        return {"ok": True, "count": removed, "unresolved": unresolved, "confirmed_keys": confirmed}

    pl = _find_playlist(srv, playlist_id)
    _guard_writable(pl)

    wanted: set[str] = set()
    for raw in items or []:
        try:
            wanted.add(canonical_key(id_minimal(raw)))
        except Exception:
            continue

    removed = 0
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    try:
        current = list(pl.items() or [])
    except Exception as e:
        _warn("remove_failed", list_id=str(playlist_id), error=str(e))
        current = []

    present: dict[str, Any] = {}
    for obj in current:
        k = _obj_key(obj)
        if k and k not in present:
            present[k] = obj

    for key in wanted:
        obj = present.get(key)
        if obj is None:
            unresolved.append({"item": {"key": key}, "hint": "not_in_playlist"})
            continue
        try:
            pl.removeItems(obj)
            removed += 1
            confirmed.append(key)
        except Exception as e:
            _warn("remove_item_failed", list_id=str(playlist_id), error=str(e))
            unresolved.append({"item": {"key": key}, "hint": "remove_failed"})

    _write_done("remove", playlist_id, removed, unresolved)
    return {"ok": True, "count": removed, "unresolved": unresolved, "confirmed_keys": confirmed}


def reorder(adapter: Any, playlist_id: Any, ordered_keys: Sequence[str]) -> dict[str, Any]:
    _guard_not_label(playlist_id)
    if str(playlist_id).startswith(cloud_lists.PREFIX):
        return cloud_lists.reorder(adapter, playlist_id, ordered_keys)
    if _is_watchlist_id(playlist_id):
        return {"ok": True, "count": 0, "reordered": 0, "unsupported": True}
    if _is_collection_id(playlist_id):
        srv = _server(adapter)
        snapshot = get_snapshot(adapter, playlist_id) if replaying() else None
        _section, collection = _find_collection(srv, playlist_id)
        _guard_writable(collection)
        current = list(collection.items() or [])
        by_key = {_obj_key(item): str(item.ratingKey) for item in current if _obj_key(item)}
        if snapshot is not None:
            captured = snapshot.by_key()
            if any(key not in captured or not captured[key].provider_media_id for key in ordered_keys):
                return {"ok": False, "count": 0, "reordered": 0, "error": "collection_item_ids_unavailable"}
            by_key = {key: str(item.provider_media_id) for key, item in captured.items()}
        current_ids = [str(item.ratingKey) for item in current]
        target = list(dict.fromkeys(by_key[key] for key in ordered_keys if key in by_key))
        if any(mid not in current_ids for mid in target):
            raise PlaylistError("plex collection membership changed; refresh before reordering")
        selected = set(target)
        ordered = target + [mid for mid in current_ids if mid not in selected]
        if not target:
            return {"ok": True, "count": 0, "reordered": 0}
        if getattr(collection, "collectionSort", None) != 2:
            collection.sortUpdate(sort="custom")
            collection.reload()
            current = list(collection.items() or [])
        work = [str(item.ratingKey) for item in current]
        objects = {str(item.ratingKey): item for item in current}
        if set(work) != set(ordered) or len(work) != len(ordered):
            raise PlaylistError("plex collection membership changed; refresh before reordering")
        moves = 0
        for pos, mid in enumerate(ordered):
            if work[pos] == mid:
                continue
            collection.moveItem(objects[mid], after=objects[ordered[pos - 1]] if pos else None)
            work.remove(mid)
            work.insert(pos, mid)
            moves += 1
        collection.reload()
        if [str(item.ratingKey) for item in collection.items()] != ordered:
            raise PlaylistError("plex collection order was not confirmed")
        return {"ok": True, "count": moves, "reordered": moves}

    if replaying():
        snapshot = get_snapshot(adapter, playlist_id)
        if not snapshot.resource.can_reorder:
            raise SmartPlaylistError("cannot reorder this plex list")
        present = snapshot.by_key()
        target = list(ordered_keys or [])
        if any(key not in present or not present[key].playlist_item_id for key in target):
            return {"ok": False, "count": 0, "reordered": 0, "error": "playlist_item_ids_unavailable"}
        srv = _server(adapter)
        work = [key for key in snapshot.ordered_keys() if key in target]
        moves = 0
        for index, key in enumerate(target):
            if index < len(work) and work[index] == key:
                continue
            path = f"/playlists/{snapshot.resource.extra['raw_id']}/items/{present[key].playlist_item_id}/move"
            if index:
                path += f"?after={present[target[index - 1]].playlist_item_id}"
            srv.query(path, method=srv._session.put)
            work.remove(key)
            work.insert(index, key)
            moves += 1
        return {"ok": True, "count": moves, "reordered": moves}

    srv = _server(adapter)
    pl = _find_playlist(srv, playlist_id)
    _guard_writable(pl)

    try:
        current = list(pl.items() or [])
    except Exception as e:
        _warn("reorder_failed", list_id=str(playlist_id), error=str(e))
        return {"ok": False, "count": 0, "reordered": 0, "error": str(e)}

    cur_keys = [_obj_key(o) for o in current]
    obj_by_key: dict[str, Any] = {}
    for k, o in zip(cur_keys, current):
        if k and k not in obj_by_key:
            obj_by_key[k] = o

    target = [k for k in (ordered_keys or []) if k in obj_by_key]
    work = [k for k in cur_keys if k]
    moves = 0
    for i, k in enumerate(target):
        if i < len(work) and work[i] == k:
            continue
        after = obj_by_key[target[i - 1]] if i > 0 else None
        try:
            pl.moveItem(obj_by_key[k], after=after)
        except TypeError:
            pl.moveItem(obj_by_key[k], after)
        moves += 1
        try:
            work.remove(k)
        except ValueError:
            pass
        work.insert(i, k)

    _info("reorder_done", list_id=str(playlist_id), moves=moves)
    return {"ok": True, "count": moves, "reordered": moves}
