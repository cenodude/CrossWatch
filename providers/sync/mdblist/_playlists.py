# /providers/sync/mdblist/_playlists.py
# MDBList Module for playlist sync functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.interactive_reads import remember_resource, retained_read

from typing import Any, Iterable, Mapping, Sequence
from urllib.parse import quote, unquote, urlparse

from .._pagination import PageGuard, page_numbers

from cw_platform.id_map import canonical_key, minimal as id_minimal
from cw_platform.playlists import (
    PLAYLIST_KIND_REGULAR,
    PLAYLIST_KIND_SMART,
    PlaylistAuthError,
    PlaylistItem,
    PlaylistLinkError,
    PlaylistReadOnlyError,
    PlaylistResource,
    PlaylistSnapshot,
    PlaylistUnavailableError,
)
from cw_platform.run_control import SyncCancelled

from .._playlist_memo import memo_drop, memo_get, memo_lists, memo_put
from .._log import log as cw_log
from . import _watchlist as feat_watchlist
from ._common import CursorPager, cfg_section, has_auth, mdblist_request, require_page
from ._watchlist import _as_int, _as_str, _parse_rows_and_total

BASE = "https://api.mdblist.com"
URL_USER_LISTS = f"{BASE}/lists/user"
URL_LIKED_LISTS = f"{BASE}/lists/liked"
URL_LIST = f"{BASE}/lists/{{id}}"
URL_LIST_BY_NAME = f"{BASE}/lists/{{user}}/{{slug}}"
URL_LIST_ITEMS = f"{BASE}/lists/{{id}}/items"
URL_SHARE = f"{BASE}/lists/share/{{token}}"
URL_SHARE_ITEMS = f"{BASE}/lists/share/{{token}}/items"
URL_LIST_ADD = f"{BASE}/lists/{{id}}/items/add"
URL_LIST_REMOVE = f"{BASE}/lists/{{id}}/items/remove"
URL_CREATE_LIST = f"{BASE}/lists/user/add"
URL_DELETE_LIST = f"{BASE}/lists/{{id}}"
URL_USER = f"{BASE}/user"

_PROVIDER = "MDBLIST"
_FEATURE = "playlists"
WATCHLIST_ID = "__watchlist__"
SHARE_PREFIX = "share:"
_STATIC_MEDIA_TYPES = ("movie", "show", "season", "episode")
_WRITE_GROUPS = {"movie": "movies", "show": "shows", "season": "seasons", "episode": "episodes"}
_MDBLIST_HOSTS = {"mdblist.com", "www.mdblist.com"}
_RESERVED_LIST_PATHS = {"user", "liked", "top", "curated", "search", "official", "share", "recommended", "external"}
_LIKED_PAGE = 100


def _info(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "info", event, **fields)


def _warn(event: str, **fields: Any) -> None:
    cw_log(_PROVIDER, _FEATURE, "warn", event, **fields)


class MDBListPlaylistError(RuntimeError):
    pass


class MDBListDynamicListError(MDBListPlaylistError):
    pass


class MDBListNotOwnedError(MDBListPlaylistError):
    pass


class MDBListNotFoundError(MDBListPlaylistError):
    pass


class MDBListCapacityError(MDBListPlaylistError):
    pass


def _instance_id(adapter: Any) -> str:
    inst = getattr(adapter, "instance_id", None)
    return str(inst).strip() if inst else "default"


def _is_watchlist_id(resource_or_id: Any) -> bool:
    raw = resource_or_id.id if isinstance(resource_or_id, PlaylistResource) else resource_or_id
    lid = str(raw or "").strip().lower()
    return lid in {WATCHLIST_ID, "watchlist", "mdblist:watchlist"}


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


def _apikey(adapter: Any) -> str:
    return _as_str(cfg_section(adapter).get("api_key")) or ""


def _norm_media_type(v: Any) -> str:
    t = str(v or "").strip().lower()
    if t in ("episode", "episodes"):
        return "episode"
    if t in ("season", "seasons"):
        return "season"
    if t in ("show", "shows", "tv", "series"):
        return "show"
    return "movie"


def _normalize_row(row: Mapping[str, Any]) -> dict[str, Any]:
    ids_src = row.get("ids")
    ids_block: Mapping[str, Any] = ids_src if isinstance(ids_src, Mapping) else {}
    ids: dict[str, Any] = {}
    imdb = _as_str(ids_block.get("imdb") or row.get("imdb_id") or row.get("imdb"))
    if imdb:
        ids["imdb"] = imdb
    tmdb = _as_int(ids_block.get("tmdb") or row.get("tmdb_id") or row.get("tmdb"))
    if tmdb is not None:
        ids["tmdb"] = str(tmdb)
    tvdb = _as_int(ids_block.get("tvdb") or row.get("tvdb_id") or row.get("tvdb"))
    if tvdb is not None:
        ids["tvdb"] = str(tvdb)
    trakt = _as_int(ids_block.get("trakt") or row.get("trakt_id") or row.get("trakt"))
    if trakt is not None:
        ids["trakt"] = str(trakt)
    mal = _as_int(ids_block.get("mal") or row.get("mal_id") or row.get("mal"))
    if mal is not None:
        ids["mal"] = str(mal)
    mdb = _as_str(ids_block.get("mdblist") or row.get("mdblist_id") or row.get("mdblist"))
    if mdb:
        ids["mdblist"] = mdb

    typ = _norm_media_type(row.get("mediatype") or row.get("type"))
    out: dict[str, Any] = {"type": typ, "ids": ids}
    title = _as_str(row.get("title") or row.get("name"))
    if title:
        out["title"] = title
    year = _as_int(row.get("release_year") or row.get("year") or row.get("first_air_year"))
    if year is not None:
        out["year"] = year
    return out


def _share_token(playlist_id: Any) -> str:
    lid = str(playlist_id or "").strip()
    return lid[len(SHARE_PREFIX):].strip() if lid.lower().startswith(SHARE_PREFIX) else ""


def _canonical_id(playlist_id: Any) -> str:
    token = _share_token(playlist_id)
    return f"{SHARE_PREFIX}{token}" if token else str(playlist_id or "").strip()


def _log_id(playlist_id: Any) -> str:
    return "share" if _share_token(playlist_id) else str(playlist_id or "").strip()


def _share_url(template: str, token: str) -> str:
    return template.format(token=quote(token, safe=""))


def _resource_from_list(
    adapter: Any,
    row: Mapping[str, Any],
    *,
    endpoint_type: str = "",
    share_token: str = "",
) -> PlaylistResource | None:
    lid = row.get("id")
    if lid is None:
        return None
    dynamic = bool(row.get("dynamic"))
    owned = not endpoint_type
    raw_mediatype = _as_str(row.get("mediatype") or row.get("type"))
    mediatype = _norm_media_type(raw_mediatype) if raw_mediatype else ""
    media_types = (mediatype,) if dynamic and mediatype else _STATIC_MEDIA_TYPES
    name = str(row.get("name") or "").strip() or str(lid)
    owner = _as_str(row.get("user_name")) or ""
    extra: dict[str, Any] = {
        "endpoint_type": endpoint_type or ("discovery" if dynamic else "playlist"),
        "source_kind": "discovery" if dynamic else (endpoint_type or "playlist"),
        "discovery": dynamic,
        "virtual": dynamic,
        "dynamic": dynamic,
        "static": not dynamic,
        "mediatype": mediatype,
        "item_count": _as_int(row.get("items")),
        "private": bool(row.get("private")),
        "slug": _as_str(row.get("slug")),
        "description": _as_str(row.get("description")),
        "owner": owner,
        "updated_at": _as_str(row.get("updated") or row.get("last_updated_at") or row.get("last_updated")),
    }
    if not owned:
        extra.update({"public_list": True, "can_rename": False, "can_delete": False})
    if share_token:
        extra["list_id"] = str(lid)
    return PlaylistResource(
        provider=_PROVIDER,
        id=f"{SHARE_PREFIX}{share_token}" if share_token else str(lid),
        name=name if owned or not owner else f"{name} by {owner}",
        instance=_instance_id(adapter),
        kind=PLAYLIST_KIND_SMART if dynamic else PLAYLIST_KIND_REGULAR,
        can_read=True,
        can_add=owned and not dynamic,
        can_remove=owned and not dynamic,
        can_reorder=False,
        media_types=media_types,
        extra=extra,
    )


def _body(r: Any, default: Any) -> Any:
    return r.json() if (r.text or "").strip() else default


def _liked_resources(adapter: Any, skip_ids: set[str]) -> list[PlaylistResource]:
    out: list[PlaylistResource] = []
    seen = set(skip_ids)
    apikey = _apikey(adapter)
    try:
        guard = PageGuard(MDBListPlaylistError, "mdblist liked lists repeated page")
        for page in page_numbers(0):
            r = mdblist_request(
                adapter,
                "GET",
                URL_LIKED_LISTS,
                params={"apikey": apikey, "limit": _LIKED_PAGE, "offset": page * _LIKED_PAGE},
            )
            if not (200 <= r.status_code < 300):
                _warn("http_failed", op="liked_lists", status=r.status_code)
                return []
            data = _body(r, {})
            rows = data.get("lists") if isinstance(data, Mapping) else None
            if not isinstance(rows, list):
                return []
            guard.check(rows)
            for row in rows:
                res = _resource_from_list(adapter, row, endpoint_type="liked_list") if isinstance(row, Mapping) else None
                if res and res.id not in seen:
                    seen.add(res.id)
                    out.append(res)
            pagination = data.get("pagination")
            if not rows and isinstance(pagination, Mapping) and pagination.get("has_more"):
                raise MDBListPlaylistError("mdblist liked lists incomplete page")
            if not rows or not (isinstance(pagination, Mapping) and pagination.get("has_more")):
                break
    except SyncCancelled:
        raise
    except Exception as e:
        _warn("liked_lists_failed", error=str(e))
        return []
    return out


@retained_read
def list_resources(adapter: Any) -> list[PlaylistResource]:
    if not has_auth(cfg_section(adapter)):
        return []
    r = mdblist_request(adapter, "GET", URL_USER_LISTS, params={"apikey": _apikey(adapter)})
    if r.status_code == 401:
        _warn("http_failed", op="list_resources", status=r.status_code)
        raise PlaylistAuthError("MDBList list discovery unauthorized")
    if not (200 <= r.status_code < 300):
        _warn("http_failed", op="list_resources", status=r.status_code)
        raise MDBListPlaylistError(f"mdblist list discovery failed: http {r.status_code}")
    complete = bool((r.text or "").strip())
    data = _body(r, [])
    rows = data if isinstance(data, list) else (data.get("lists") if isinstance(data, Mapping) else None)
    if not isinstance(rows, list):
        raise MDBListPlaylistError("mdblist list discovery returned an invalid response")
    out: list[PlaylistResource] = [_watchlist_resource(adapter)]
    known: set[str] = set()
    for row in rows:
        res = _resource_from_list(adapter, row) if isinstance(row, Mapping) else None
        if res:
            known.add(res.id)
            out.append(res)
        else:
            complete = False
    owned = set(known)
    out.extend(_liked_resources(adapter, known))
    if complete:
        memo_lists("mdblist", _instance_id(adapter), owned)
    _info("list_resources_done", count=len(out))
    return out


def _find_resource(adapter: Any, playlist_id: Any) -> PlaylistResource | None:
    lid = str(playlist_id or "").strip()
    for res in list_resources(adapter):
        if res.id == lid:
            return res
    return None


def _find_owned_resource(adapter: Any, playlist_id: Any) -> PlaylistResource | None:
    res = _find_resource(adapter, playlist_id)
    return None if res is None or res.extra.get("public_list") else res


def _first_row(data: Any) -> Mapping[str, Any] | None:
    row = data[0] if isinstance(data, list) and data else data
    return row if isinstance(row, Mapping) and row.get("id") is not None else None


def _list_detail(adapter: Any, url: str) -> Mapping[str, Any] | None:
    r = mdblist_request(adapter, "GET", url, params={"apikey": _apikey(adapter)})
    if r.status_code in (403, 404):
        _info("list_lookup_missed", status=r.status_code)
        return None
    if r.status_code == 401:
        raise PlaylistAuthError("MDBList list lookup unauthorized")
    if not (200 <= r.status_code < 300):
        _warn("http_failed", op="list_lookup", status=r.status_code)
        raise MDBListPlaylistError(f"MDBList list lookup failed: http {r.status_code}")
    return _first_row(_body(r, None))


def _public_from_row(adapter: Any, row: Mapping[str, Any] | None, label: str) -> PlaylistResource:
    if row is None:
        raise PlaylistUnavailableError(f"The MDBList list {label} is private or no longer exists")
    known = _find_resource(adapter, row.get("id"))
    if known is not None:
        return known
    if row.get("private"):
        raise PlaylistUnavailableError(f"The MDBList list {row.get('name') or label} is not public")
    res = _resource_from_list(adapter, row, endpoint_type="public_list")
    if res is None:
        raise PlaylistUnavailableError(f"The MDBList list {label} is private or no longer exists")
    return res


def _share_unavailable() -> PlaylistUnavailableError:
    return PlaylistUnavailableError("The MDBList share link is invalid or the list is no longer shared")


def _shared_from_row(adapter: Any, row: Mapping[str, Any] | None, token: str, *, prefer_owned: bool) -> PlaylistResource:
    if row is None:
        raise _share_unavailable()
    owned = _find_owned_resource(adapter, row.get("id")) if prefer_owned else None
    if owned is not None:
        return owned
    res = _resource_from_list(adapter, row, endpoint_type="share_link", share_token=token)
    if res is None:
        raise _share_unavailable()
    return res


def _public_list_resource(adapter: Any, lid: str) -> PlaylistResource:
    token = _share_token(lid)
    try:
        url = _share_url(URL_SHARE, token) if token else URL_LIST.format(id=quote(lid, safe=""))
        row = _list_detail(adapter, url)
        if row is not None and (token or not row.get("private")):
            res = _resource_from_list(adapter, row, endpoint_type="share_link" if token else "public_list", share_token=token)
            if res:
                return res
    except (SyncCancelled, PlaylistAuthError):
        raise
    except Exception as e:
        _warn("public_list_lookup_failed", list_id=_log_id(lid), error=type(e).__name__ if token else str(e))
    extra: dict[str, Any] = {"unresolved": True, "public_list": True, "can_rename": False, "can_delete": False}
    if token:
        extra.update({"endpoint_type": "share_link", "source_kind": "share_link"})
    return PlaylistResource(
        provider=_PROVIDER,
        id=lid,
        name="MDBList share link" if token else lid,
        instance=_instance_id(adapter),
        can_read=True,
        can_add=False,
        can_remove=False,
        can_reorder=False,
        extra=extra,
    )


def _unavailable(resource: PlaylistResource) -> PlaylistUnavailableError:
    if resource.extra.get("endpoint_type") == "share_link":
        return _share_unavailable()
    label = resource.name or resource.id
    if resource.extra.get("unresolved"):
        return PlaylistUnavailableError(f"The MDBList list {label} could not be read. It may be private or deleted")
    if resource.extra.get("public_list"):
        return PlaylistUnavailableError(f"The MDBList list {label} is private or no longer exists")
    return PlaylistUnavailableError(f"The MDBList list {label} no longer exists")


def _snapshot_stamp(resource: PlaylistResource) -> tuple[str, Any] | None:
    updated = str(resource.extra.get("updated_at") or "").strip()
    if not updated:
        return None
    return updated, resource.extra.get("item_count")


def _memo_get(adapter: Any, lid: str, stamp: tuple[str, Any] | None) -> list[PlaylistItem] | None:
    return memo_get("mdblist", _instance_id(adapter), lid, stamp)


def _memo_put(adapter: Any, lid: str, stamp: tuple[str, Any] | None, items: list[PlaylistItem]) -> None:
    memo_put("mdblist", _instance_id(adapter), lid, stamp, items)


def _memo_drop(adapter: Any, lid: str) -> None:
    memo_drop("mdblist", _instance_id(adapter), lid)


def _odd_rows(data: Any) -> bool:
    if isinstance(data, list):
        groups: list[Any] = [data]
    elif isinstance(data, Mapping):
        keys = ("movies", "shows") if "movies" in data or "shows" in data else ("results", "items")
        groups = [data.get(k) for k in keys if data.get(k) is not None]
    else:
        return False
    return any(not isinstance(g, list) or not all(isinstance(row, Mapping) for row in g) for g in groups)


def get_snapshot(adapter: Any, playlist_id: Any) -> PlaylistSnapshot:
    if _is_watchlist_id(playlist_id):
        resource = _watchlist_resource(adapter)
        idx = feat_watchlist.build_index(adapter) or {}
        items = [PlaylistItem.from_media(m, position=i) for i, m in enumerate(idx.values()) if isinstance(m, Mapping)]
        _info("snapshot_done", list_id=WATCHLIST_ID, count=len(items))
        return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)

    lid = _canonical_id(playlist_id)
    known = None if _share_token(lid) else _find_resource(adapter, lid)
    resource = known or _public_list_resource(adapter, lid)

    stamp = _snapshot_stamp(resource)
    cached = _memo_get(adapter, lid, stamp)
    if cached is not None:
        _info("snapshot_unchanged", list_id=_log_id(lid), count=len(cached))
        return PlaylistSnapshot(resource=resource, items=cached, checkpoint=None)

    items: list[PlaylistItem] = []
    pager = CursorPager(1000)
    apikey = _apikey(adapter)
    token = _share_token(lid)
    items_url = _share_url(URL_SHARE_ITEMS, token) if token else URL_LIST_ITEMS.format(id=lid)
    pos = 0
    raw = 0
    total: int | None = None
    while True:
        r = mdblist_request(
            adapter,
            "GET",
            items_url,
            params={"apikey": apikey, **pager.params(), "unified": "true"},
        )
        if r.status_code == 401:
            _warn("list_unauthorized", list_id=_log_id(lid))
            raise PlaylistAuthError("MDBList list read unauthorized")
        if pager.pages == 0 and r.status_code in (403, 404):
            _warn("list_unavailable", list_id=_log_id(lid), status=r.status_code)
            raise _unavailable(resource)
        if not (200 <= r.status_code < 300):
            _warn("http_failed", op="get_snapshot", status=r.status_code, list_id=_log_id(lid))
            raise MDBListPlaylistError("MDBList playlist read failed")
        data = r.json() if (r.text or "").strip() else {}
        require_page(data, "playlist")
        if _odd_rows(data):
            _warn("list_read_invalid", list_id=_log_id(lid))
            raise MDBListPlaylistError("MDBList playlist read invalid")
        more = pager.advance(data, r)
        rows, page_total = _parse_rows_and_total(data)
        total = page_total if page_total is not None else total
        raw += len(rows)
        for row in rows:
            media = _normalize_row(row)
            rank = _as_int(row.get("rank"))
            items.append(
                PlaylistItem.from_media(
                    media,
                    playlist_item_id=row.get("id"),
                    position=rank if rank is not None else pos,
                    provider_media_id=row.get("id") or (media.get("ids") or {}).get("mdblist"),
                )
            )
            pos += 1
        if not more:
            break

    if total is not None and raw < total:
        _warn("list_read_incomplete", list_id=_log_id(lid), rows=raw, expected=total)
        raise MDBListPlaylistError("MDBList playlist read incomplete")
    listed = _as_int(resource.extra.get("item_count")) if resource.extra.get("static") else None
    items.sort(key=lambda it: (it.position is None, it.position if it.position is not None else 0))
    if all(count is None or count == raw for count in (total, listed)):
        _memo_put(adapter, lid, stamp, items)
    else:
        _warn("list_read_short", list_id=_log_id(lid), rows=raw, expected=total, listed=listed)
    _info("snapshot_done", list_id=_log_id(lid), count=len(items))
    return PlaylistSnapshot(resource=resource, items=items, checkpoint=None)


def _link_parts(ref: Any) -> list[str]:
    raw = str(ref or "").strip()
    if not raw:
        return []
    if "://" not in raw and raw.split("/", 1)[0].lower() in _MDBLIST_HOSTS:
        raw = f"https://{raw}"
    if "://" in raw:
        parsed = urlparse(raw)
        if (parsed.hostname or "").lower() not in _MDBLIST_HOSTS:
            return []
        path = parsed.path
    else:
        path = raw.split("?", 1)[0].split("#", 1)[0]
    parts = [unquote(p) for p in path.split("/") if p]
    return parts[1:] if parts and parts[0].lower() == "lists" else parts


def resolve(adapter: Any, ref: Any) -> PlaylistResource:
    parts = _link_parts(ref)
    link_token = parts[1] if len(parts) == 2 and parts[0].lower() == "share" else ""
    token = link_token or (_share_token(parts[0]) if len(parts) == 1 else "")
    if token:
        row = _list_detail(adapter, _share_url(URL_SHARE, token))
        return _shared_from_row(adapter, row, token, prefer_owned=bool(link_token))
    if len(parts) == 1 and parts[0].isdigit():
        lid = parts[0]
        return _find_resource(adapter, lid) or _public_from_row(adapter, _list_detail(adapter, URL_LIST.format(id=lid)), lid)
    if len(parts) == 2 and parts[0].lower() not in _RESERVED_LIST_PATHS:
        user, slug = parts
        url = URL_LIST_BY_NAME.format(user=quote(user, safe=""), slug=quote(slug, safe=""))
        return _public_from_row(adapter, _list_detail(adapter, url), slug)
    raise PlaylistLinkError("unsupported MDBList list link")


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
    if dry_run:
        return PlaylistResource(
            provider=_PROVIDER,
            id="",
            name=nm,
            instance=_instance_id(adapter),
            can_add=True,
            can_remove=True,
            can_reorder=False,
            media_types=_STATIC_MEDIA_TYPES,
        )

    body: dict[str, Any] = {"name": nm, "private": privacy != "public"}
    r = mdblist_request(
        adapter,
        "POST",
        URL_CREATE_LIST,
        params={"apikey": _apikey(adapter)},
        json=body,
    )
    if r.status_code == 403 and "static_list_limit_reached" in (r.text or ""):
        raise MDBListPlaylistError("mdblist static list limit reached")
    if r.status_code in (401, 403):
        raise MDBListPlaylistError("mdblist create list unauthorized")
    if not (200 <= r.status_code < 300):
        _warn("create_failed", status=r.status_code, body=((r.text or "")[:180]))
        raise MDBListPlaylistError(f"mdblist create list failed: http {r.status_code}")
    data = r.json() if (r.text or "").strip() else {}
    row: dict[str, Any] = {}
    if isinstance(data, Mapping):
        list_node = data.get("list")
        ids_node = data.get("ids")
        if isinstance(list_node, Mapping):
            row = dict(list_node)
        elif isinstance(ids_node, list) and ids_node:
            row = {"id": ids_node[0], "name": nm}
        else:
            row = dict(data)
    res = _resource_from_list(adapter, row) if row.get("id") is not None else None
    if res is None:
        raise MDBListPlaylistError("mdblist create list returned no id")
    _info("create_done", list_id=res.id, name=res.name)
    remember_resource(list_resources, adapter, res)
    return res


def update_metadata(adapter: Any, playlist_id: Any, *, name: str | None = None, private: bool | None = None) -> dict[str, Any]:
    resource = _find_owned_resource(adapter, playlist_id)
    if resource is None:
        raise MDBListNotOwnedError("mdblist list is not owned by the authenticated user")
    if resource.is_smart:
        raise MDBListDynamicListError("cannot update a dynamic mdblist list")
    body: dict[str, Any] = {}
    if name is not None:
        body["name"] = str(name)
    if private is not None:
        body["private"] = bool(private)
    if not body:
        return {"ok": True, "updated": False}
    r = mdblist_request(
        adapter,
        "PUT",
        URL_LIST.format(id=resource.id),
        params={"apikey": _apikey(adapter)},
        json=body,
    )
    if not (200 <= r.status_code < 300):
        _warn("update_failed", status=r.status_code, list_id=resource.id)
        raise MDBListPlaylistError(f"mdblist update list failed: http {r.status_code}")
    return {"ok": True, "updated": True}


def set_privacy(adapter: Any, playlist_id: Any, privacy: str, *, dry_run: bool = False) -> PlaylistResource:
    resource = _find_owned_resource(adapter, playlist_id)
    if resource is None:
        raise MDBListNotOwnedError("mdblist list is not owned by the authenticated user")
    if resource.is_smart:
        raise MDBListDynamicListError("cannot change a dynamic mdblist list")
    private = privacy != "public"
    if not dry_run:
        update_metadata(adapter, resource.id, private=private)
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
        extra={**dict(resource.extra or {}), "private": private},
    )


def rename(adapter: Any, playlist_id: Any, name: str, *, dry_run: bool = False) -> PlaylistResource:
    nm = str(name or "").strip()
    if not nm:
        raise ValueError("playlist name required")
    resource = _find_owned_resource(adapter, playlist_id)
    if resource is None:
        raise MDBListNotOwnedError("mdblist list is not owned by the authenticated user")
    if resource.is_smart:
        raise MDBListDynamicListError("cannot rename a dynamic mdblist list")
    if not dry_run:
        update_metadata(adapter, resource.id, name=nm)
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


def delete(adapter: Any, playlist_id: Any, *, dry_run: bool = False) -> dict[str, Any]:
    resource = _find_owned_resource(adapter, playlist_id)
    if resource is None:
        raise MDBListNotOwnedError("mdblist list is not owned by the authenticated user")
    if resource.is_smart:
        raise MDBListDynamicListError("cannot delete a dynamic mdblist list")
    if dry_run:
        return {"ok": True, "dry_run": True}
    r = mdblist_request(
        adapter,
        "DELETE",
        URL_DELETE_LIST.format(id=resource.id),
        params={"apikey": _apikey(adapter)},
    )
    if r.status_code in (401, 403):
        raise MDBListPlaylistError("mdblist delete list unauthorized")
    if not (200 <= r.status_code < 300):
        _warn("delete_failed", status=r.status_code, list_id=resource.id)
        raise MDBListPlaylistError(f"mdblist delete list failed: http {r.status_code}")
    _info("delete_done", list_id=resource.id)
    return {"ok": True, "count": 1}


def _guard_writable(resource: PlaylistResource | None) -> PlaylistResource:
    if resource is None:
        raise MDBListNotOwnedError("mdblist list is not owned by the authenticated user")
    if resource.extra.get("public_list"):
        raise PlaylistReadOnlyError(f"The MDBList list {resource.name or resource.id} is read only")
    if resource.is_smart:
        raise MDBListDynamicListError("cannot write to a dynamic mdblist list")
    if not (resource.can_add or resource.can_remove):
        raise MDBListPlaylistError("mdblist list is read only")
    return resource


def _accept_items(items: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], list[str], list[dict[str, Any]]]:
    accepted: list[dict[str, Any]] = []
    keys: list[str] = []
    unresolved: list[dict[str, Any]] = []
    for raw in items or []:
        m = id_minimal(raw)
        kind = _norm_media_type(m.get("type"))
        ids_raw = m.get("ids")
        ids_src: Mapping[str, Any] = ids_raw if isinstance(ids_raw, Mapping) else {}
        ids: dict[str, Any] = {}
        if kind in ("season", "episode"):
            tmdb = _as_int(ids_src.get("tmdb"))
            if tmdb is not None:
                ids["tmdb"] = tmdb
        else:
            imdb = _as_str(ids_src.get("imdb"))
            if imdb:
                ids["imdb"] = imdb
            for key in ("tmdb", "tvdb", "trakt"):
                v = _as_int(ids_src.get(key))
                if v is not None:
                    ids[key] = v
            mdb = _as_str(ids_src.get("mdblist"))
            if mdb:
                ids["mdblist"] = mdb
        if not ids:
            unresolved.append({"item": m, "hint": "missing_supported_ids"})
            continue
        accepted.append({"type": kind, "ids": ids})
        keys.append(canonical_key(m))
    return accepted, keys, unresolved


def _payload(accepted: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    buckets: dict[str, list[dict[str, Any]]] = {v: [] for v in _WRITE_GROUPS.values()}
    for x in accepted:
        ids = {k: v for k, v in dict(x.get("ids") or {}).items() if v not in (None, "")}
        if not ids:
            continue
        bucket = _WRITE_GROUPS.get(str(x.get("type") or "movie"))
        if bucket:
            buckets[bucket].append(ids)
    return {k: v for k, v in buckets.items() if v}


def _count_bucket(value: Any) -> int:
    if isinstance(value, list):
        return len(value)
    try:
        return int(value or 0)
    except Exception:
        return 0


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


def _write(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]], *, op: str) -> dict[str, Any]:
    if _is_watchlist_id(playlist_id):
        lst = list(items or [])
        count, unresolved = (feat_watchlist.add(adapter, lst) if op == "add" else feat_watchlist.remove(adapter, lst))
        return {"ok": True, "count": int(count or 0), "unresolved": unresolved, "confirmed_keys": _confirmed_keys(lst, unresolved)}

    resource = _guard_writable(_find_resource(adapter, playlist_id))
    _memo_drop(adapter, resource.id)
    accepted, keys, unresolved = _accept_items(items)
    if not accepted:
        _info("write_skipped", op=op, reason="empty_payload", unresolved=len(unresolved))
        return {"ok": True, "count": 0, "unresolved": unresolved, "confirmed_keys": []}

    payload = _payload(accepted)
    if not payload:
        for m in accepted:
            unresolved.append({"item": id_minimal(m), "hint": "missing_write_ids"})
        return {"ok": True, "count": 0, "unresolved": unresolved, "confirmed_keys": []}

    url = URL_LIST_ADD if op == "add" else URL_LIST_REMOVE
    r = mdblist_request(
        adapter,
        "POST",
        url.format(id=resource.id),
        params={"apikey": _apikey(adapter)},
        json=payload,
    )
    if r.status_code == 429:
        _warn("capacity", op=op, status=429)
        for k in keys:
            unresolved.append({"item": {"key": k}, "hint": "rate_limited"})
        return {"ok": False, "count": 0, "unresolved": unresolved, "confirmed_keys": [], "capacity": "rate_limit"}
    if r.status_code in (401, 403):
        raise MDBListPlaylistError("mdblist write unauthorized or forbidden")
    if not (200 <= r.status_code < 300):
        _warn("write_failed", op=op, status=r.status_code, body=((r.text or "")[:180]))
        for k in keys:
            unresolved.append({"item": {"key": k}, "hint": f"http:{r.status_code}"})
        return {"ok": False, "count": 0, "unresolved": unresolved, "confirmed_keys": []}

    body = r.json() if (r.text or "").strip() else {}
    body = body if isinstance(body, Mapping) else {}
    bucket_key = "added" if op == "add" else "deleted"
    bucket = body.get(bucket_key) or body.get("removed") or {}
    applied = 0
    if isinstance(bucket, Mapping):
        applied = sum(_count_bucket(bucket.get(k)) for k in _WRITE_GROUPS.values())
    if applied == 0 and not body.get("not_found") and not body.get("existing"):
        applied = len(accepted)

    nf = body.get("not_found") if isinstance(body.get("not_found"), Mapping) else {}
    nf_keys: set[str] = set()
    for grp, typ in (("movies", "movie"), ("shows", "show"), ("seasons", "season"), ("episodes", "episode")):
        for obj in (nf.get(grp) or []) if isinstance(nf, Mapping) else []:
            if isinstance(obj, Mapping):
                ids = {k: v for k, v in obj.items() if k in ("imdb", "tmdb", "tvdb")}
                if ids:
                    nf_keys.add(canonical_key({"type": typ, "ids": ids}))
                    unresolved.append({"item": id_minimal({"type": typ, "ids": ids}), "hint": "not_found"})

    confirmed = [k for k in keys if k not in nf_keys]
    _info("write_done", op=op, list_id=resource.id, applied=applied, unresolved=len(unresolved))
    return {"ok": True, "count": applied, "unresolved": unresolved, "confirmed_keys": confirmed}


def add(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return _write(adapter, playlist_id, list(items or []), op="add")


def remove(adapter: Any, playlist_id: Any, items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return _write(adapter, playlist_id, list(items or []), op="remove")


def reorder(adapter: Any, playlist_id: Any, ordered_keys: Sequence[str]) -> dict[str, Any]:
    return {"ok": True, "count": 0, "reordered": 0, "unsupported": True}


def account(adapter: Any) -> dict[str, Any]:
    if not has_auth(cfg_section(adapter)):
        return {}
    try:
        r = mdblist_request(adapter, "GET", URL_USER, params={"apikey": _apikey(adapter)})
        if 200 <= r.status_code < 300 and (r.text or "").strip():
            data = r.json()
            return dict(data) if isinstance(data, Mapping) else {}
    except Exception:
        return {}
    return {}
