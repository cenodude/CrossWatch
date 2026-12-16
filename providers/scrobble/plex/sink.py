# providers/scrobble/plex/sink.py
# CrossWatch - Plex Scrobble Sink
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlencode

from cw_platform.played_writes import note_write
from providers.scrobble._media_server import DeliveryError, MediaServerSink, PUBLIC_IDS as _PUBLIC_IDS, combine_results, identical_copies, ids_match as _id_match
from providers.scrobble.scrobble import ScrobbleEvent, _log
from providers.sync.plex._common import (
    METADATA, cloud_get, cloud_wait_budget, configure_plex_context, home_scope_enter, home_scope_exit, ids_from_obj,
    isolated_plex_context, plex_context, plex_feature_library_ids, plex_headers,
)
from providers.sync.plex._progress import _currently_playing, _timeline_progress

PLEX_RESUME_MIN_MS = 60_000
_PLEX_GUIDS: OrderedDict[tuple[int, str], str] = OrderedDict()
_PLEX_GUIDS_LOCK = threading.Lock()
_PLEX_GUIDS_MAX = 4096
_ID_KEYS = ("tmdb", "imdb", "tvdb")


def _object_ids(obj: Any) -> dict[str, str]:
    result = ids_from_obj(obj)
    return {key: str(result[key]) for key in _PUBLIC_IDS if result.get(key)}


def _matches(server: Any, obj: Any, item: Mapping[str, Any], allowed: set[str]) -> bool:
    if str(getattr(obj, "type", "")) != item["type"]:
        return False
    if allowed and str(getattr(obj, "librarySectionID", "")) not in allowed:
        return False
    own = _object_ids(obj)
    wanted = item.get("ids") or {}
    if item["type"] == "movie":
        return _id_match(wanted, own, movie=True)
    if _id_match(wanted, own):
        return True
    show_ids = item.get("show_ids") or {}
    if not show_ids or item.get("season") is None or item.get("episode") is None:
        return False
    if getattr(obj, "parentIndex", None) != item["season"] or getattr(obj, "index", None) != item["episode"]:
        return False
    parent = getattr(obj, "grandparentRatingKey", None)
    if not parent:
        return False
    show = server.fetchItem(int(parent))
    return getattr(show, "type", "") == "show" and _id_match(show_ids, _object_ids(show))


def _owner_token(adapter: Any) -> str | None:
    stack = getattr(adapter.client, "_token_stack", None) or []
    return str(stack[0][0]) if stack and stack[0][0] else None


def _library_key(value: Any) -> str:
    text = str(value).strip()
    return str(int(text)) if text.isdigit() else text


def _plex_guid(ids: Mapping[str, Any], plex_type: int) -> str | None:
    token = str(plex_context().get("account_token") or "").strip()
    if not token:
        return None
    prefix = f"plex://{'movie' if plex_type == 1 else 'show'}/"
    headers = dict(plex_headers(token))
    headers["Accept"] = "application/json"
    for key in _ID_KEYS:
        value = str(ids.get(key) or "").strip()
        if not value:
            continue
        wanted = (plex_type, f"{key}://{value}")
        with _PLEX_GUIDS_LOCK:
            if wanted in _PLEX_GUIDS:
                _PLEX_GUIDS.move_to_end(wanted)
                return _PLEX_GUIDS[wanted]
        try:
            with cloud_wait_budget(0):
                response = cloud_get(f"{METADATA}/library/metadata/matches", headers=headers,
                                     params={"type": plex_type, "guid": wanted[1]}, timeout=10)
            rows = (((response.json() or {}).get("MediaContainer") or {}).get("Metadata") or []) if response.ok else []
        except Exception as exc:
            _log(f"plex id lookup unavailable {wanted[1]}: {type(exc).__name__}", "DEBUG")
            continue
        guids = {str(row.get("guid")) for row in rows if isinstance(row, Mapping) and str(row.get("guid") or "").startswith(prefix)}
        if len(guids) == 1:
            guid = guids.pop()
            with _PLEX_GUIDS_LOCK:
                _PLEX_GUIDS[wanted] = guid
                if len(_PLEX_GUIDS) > _PLEX_GUIDS_MAX:
                    _PLEX_GUIDS.popitem(last=False)
            return guid
    return None


def _rows(server: Any, path: str, params: Mapping[str, Any]) -> list[Any]:
    root = server.query(f"{path}?{urlencode({**params, 'X-Plex-Container-Start': 0, 'X-Plex-Container-Size': 100})}")
    if root is None:
        return []
    if int(root.attrib.get("totalSize") or root.attrib.get("size") or 0) > 100:
        raise DeliveryError("ambiguous_ids")
    return [row for row in root if row.attrib.get("ratingKey")]


def _leaf_ids(row: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for tag in row.iter("Guid"):
        key, _, value = str(tag.attrib.get("id") or "").partition("://")
        if key in _ID_KEYS and value:
            out[key] = value
    return out


def _id_candidates(server: Any, item: Mapping[str, Any], allowed: set[str]) -> tuple[bool, dict[str, Any]]:
    candidates: dict[str, Any] = {}
    if item["type"] == "movie":
        guid = _plex_guid(item.get("ids") or {}, 1)
        rows = _rows(server, "/library/all", {"guid": guid, "type": 1}) if guid else []
        for row in rows:
            candidates[str(row.attrib["ratingKey"])] = server.fetchItem(int(row.attrib["ratingKey"]))
        return bool(rows), candidates
    guid = _plex_guid(item.get("show_ids") or {}, 2)
    shows = _rows(server, "/library/all", {"guid": guid, "type": 2}) if guid else []
    season, number = item.get("season"), item.get("episode")
    wanted = {key: str(value) for key, value in (item.get("ids") or {}).items() if key in _ID_KEYS and value}
    for show in shows:
        show_rk = str(show.attrib["ratingKey"])
        section = _library_key(show.attrib.get("librarySectionID") or "")
        if allowed and section not in allowed:
            continue
        found: list[Any] = []
        if section and season is not None and number is not None:
            found = _rows(server, f"/library/sections/{section}/all",
                          {"type": 4, "show.id": show_rk, "season.index": season, "episode.index": number})
        if not found and wanted:
            root = server.query(f"/library/metadata/{show_rk}/allLeaves?includeGuids=1")
            found = [row for row in (root if root is not None else [])
                     if row.attrib.get("ratingKey") and _id_match(wanted, _leaf_ids(row))]
        for row in found:
            candidates[str(row.attrib["ratingKey"])] = server.fetchItem(int(row.attrib["ratingKey"]))
    return bool(shows), candidates


def _resolve(adapter: Any, item: Mapping[str, Any], allowed: set[str], all_copies: bool) -> list[Any]:
    server = adapter.client.server
    located, candidates = _id_candidates(server, item, allowed)
    if not candidates and not located:
        title = item.get("series_title") or item.get("title")
        if title:
            for obj in server.search(title, mediatype="show" if item["type"] == "episode" else "movie") or []:
                candidates[str(obj.ratingKey)] = obj
    matches: dict[str, Any] = {}
    for obj in candidates.values():
        if str(getattr(obj, "type", "")) == "show":
            if (item.get("season") is None or item.get("episode") is None
                    or not _id_match(item.get("show_ids") or {}, _object_ids(obj))):
                continue
            for episode in obj.episodes(parentIndex=item["season"], index=item["episode"]) or []:
                episode = server.fetchItem(int(episode.ratingKey))
                if _matches(server, episode, item, allowed):
                    matches[str(episode.ratingKey)] = episode
            continue
        if _matches(server, obj, item, allowed):
            matches[str(obj.ratingKey)] = obj
    if not matches:
        raise DeliveryError("unmatched_in_plex")
    if len(matches) > 1 and not (all_copies and identical_copies(item.get("ids") or {}, [_object_ids(obj) for obj in matches.values()],
                                                                   movie=item["type"] == "movie")):
        raise DeliveryError("ambiguous_ids")
    return list(matches.values())


class PlexSink(MediaServerSink):
    name = "plex"
    remember_misses = False

    def send(self, event: ScrobbleEvent, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
        with isolated_plex_context():
            return super().send(event, cfg)

    def _connect(self, cfg: dict[str, Any]) -> Any:
        adapter = super()._connect(cfg)
        cli = adapter.client
        server = cli.server
        configure_plex_context(
            baseurl=getattr(server, "_baseurl", None) or getattr(adapter.cfg, "baseurl", None),
            token=getattr(server, "_token", None) or getattr(adapter.cfg, "pms_token", None) or getattr(adapter.cfg, "token", None),
            account_token=getattr(cli, "cloud_token", None) or getattr(adapter.cfg, "token", None) or "",
            session=getattr(server, "_session", None) or getattr(cli, "session", None),
        )
        return adapter

    def _new_adapter(self, cfg: dict[str, Any]) -> Any:
        from providers.sync._mod_PLEX import PLEXModule
        with isolated_plex_context():
            return PLEXModule(cfg)

    def _deliver(self, adapter: Any, item: dict[str, Any], complete: bool, progress: float, destination: dict[str, Any], played_at: int) -> dict[str, Any]:
        switched = False
        try:
            server = adapter.client.server
            if server is None:
                raise DeliveryError("plex_server_unavailable")
            needed, switched, account_id, username = home_scope_enter(adapter)
            if needed and not switched:
                raise DeliveryError("home_scope_not_applied")
            if account_id is None and not username:
                account_id = getattr(adapter.client, "user_account_id", None) or getattr(adapter.client, "token_account_id", None)
                username = getattr(adapter.client, "user_username", None) or getattr(adapter.client, "token_username", None)
            allowed = {_library_key(value) for value in destination["libraries"]} or plex_feature_library_ids(adapter, "history" if complete else "progress")
            all_copies = destination["all_copies"]
            objs = self._cached_targets(
                item, [sorted(allowed), all_copies], fetch=lambda rk: server.fetchItem(int(rk)),
                matches=lambda row: _matches(server, row, item, allowed),
                resolve=lambda: _resolve(adapter, item, allowed, all_copies), key_of=lambda row: row.ratingKey,
            )
            owner_token = _owner_token(adapter)
            if any(_currently_playing(server, str(obj.ratingKey), account_id=account_id, username=username,
                                      fail_on_error=True, token=owner_token) for obj in objs):
                return {"ok": False, "retryable": True, "error": "active_destination_session"}
            return combine_results([self._deliver_row(adapter, server, obj, complete, progress, played_at) for obj in objs])
        finally:
            home_scope_exit(adapter, switched)

    def _deliver_row(self, adapter: Any, server: Any, obj: Any, complete: bool, progress: float, played_at: int) -> dict[str, Any]:
        rk = str(obj.ratingKey)
        watched = bool(getattr(obj, "viewCount", 0))
        if complete:
            if not watched:
                note_write("plex", getattr(server, "machineIdentifier", ""), rk)
                server.query("/:/scrobble", method=server._session.put,
                             params={"key": rk, "identifier": "com.plexapp.plugins.library", "viewedAt": played_at})
                _log(f"plex marked watched rk={rk} viewedAt={played_at}", "DEBUG")
            else:
                _log(f"plex already watched rk={rk} resume_ms={int(getattr(obj, 'viewOffset', 0) or 0)}", "DEBUG")
            return {"ok": True}
        if watched:
            return {"ok": True, "skipped": True, "reason": "destination_already_watched"}
        duration = int(getattr(obj, "duration", 0) or 0)
        if duration <= 0:
            raise DeliveryError("missing_destination_duration")
        position = round(duration * progress / 100.0)
        if position <= 0:
            return {"ok": True, "skipped": True, "reason": "no_progress"}
        if position <= PLEX_RESUME_MIN_MS:
            _log(f"plex resume skipped rk={rk} position_ms={position}: Plex keeps no resume point at {PLEX_RESUME_MIN_MS // 1000}s or less", "DEBUG")
            return {"ok": True, "skipped": True, "reason": "below_plex_resume_minimum"}
        previous = int(getattr(obj, "viewOffset", 0) or 0)
        if abs(position - previous) >= 1000:
            _timeline_progress(adapter, server, rk, position, duration)
            _log(f"plex resume written rk={rk} position_ms={position} previous_ms={previous} duration_ms={duration}", "DEBUG")
        else:
            _log(f"plex resume unchanged rk={rk} position_ms={position} previous_ms={previous}", "DEBUG")
        return {"ok": True}
