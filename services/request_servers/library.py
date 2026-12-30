# services/request_servers/library.py
# CrossWatch - What Radarr and Sonarr hold, for watchlist labels, filters and the Library tab
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
import json
import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Collection, Iterable, Mapping
from typing import Any

from _logging import log
from cw_platform import config_base
from cw_platform.local_db import request_titles
from services.request_servers import service
from services.request_servers.base import (
    ADDED,
    ALREADY_THERE,
    AVAILABLE,
    DOWNLOADING,
    NOT_MONITORED,
    NOT_REQUESTED,
    PARTLY_AVAILABLE,
    REQUESTED,
    UPDATED,
    WAITING,
    RequestServerError,
    Result,
    Title,
    as_int,
)

_LOG = logging.getLogger("crosswatch.request_servers")

MAX_AGE = 6 * 60 * 60
VIEW_AGE = 10 * 60
RETRY_AFTER = 5 * 60
FORCE_AFTER = 15
ORDER = (AVAILABLE, PARTLY_AVAILABLE, REQUESTED, WAITING, NOT_MONITORED)
_SHOWS = {"show", "shows", "tv", "series", "anime"}
_MOVIES = {"movie", "movies"}

_LOCK = threading.Lock()
_RUNNING: set[request_titles.Place] = set()
_FAILED: dict[request_titles.Place, tuple[str, float, int]] = {}


def place_of(server: service.Server) -> request_titles.Place:
    return server.kind, server.instance


def address_of(server: service.Server) -> str:
    return service.normalize_server_url(server.block.get("server_url"))


def connection_of(server: service.Server) -> int:
    return hash((address_of(server), str(server.block.get("api_key") or ""), str(server.block.get("verify_ssl"))))


def _last_failure(server: service.Server) -> tuple[str, float]:
    code, at, connection = _FAILED.get(place_of(server), ("", 0.0, 0))
    return (code, at) if connection == connection_of(server) else ("", 0.0)


def _libraries() -> dict[request_titles.Place, dict[str, Any]]:
    try:
        return request_titles.libraries(config_base.CONFIG)
    except sqlite3.Error as exc:
        _LOG.warning("saved Radarr and Sonarr titles could not be read: %s", exc)
        return {}


def _known(server: service.Server, saved: Mapping[request_titles.Place, Mapping[str, Any]]) -> Mapping[str, Any] | None:
    row = saved.get(place_of(server))
    return row if row is not None and row.get("address") == address_of(server) else None


def _all_servers(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> list[service.Server]:
    return [server for kind in service.MEDIA_KINDS for server in service.servers_for(cfg, user, kind)]


def overview(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    servers = _all_servers(cfg, user)
    saved = _libraries() if servers else {}
    out: list[dict[str, Any]] = []
    for server in servers:
        place, known = place_of(server), _known(server, saved)
        with _LOCK:
            running, failed = place in _RUNNING, _last_failure(server)
        out.append({
            "server": f"{server.kind.upper()}:{server.instance}",
            "label": server.label,
            "checked_at": known["checked_at"] if known else 0,
            "refreshing": running,
            "error": failed[0],
        })
    return out


def failing(cfg: Mapping[str, Any]) -> set[request_titles.Place]:
    servers = service.list_servers(cfg)
    with _LOCK:
        return {place_of(server) for server in servers if _last_failure(server)[0]}


def refresh(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, *, force: bool = False, view: bool = False, only: Collection[request_titles.Place] | None = None) -> None:
    servers = _all_servers(cfg, user)
    if not servers:
        return
    saved, now = _libraries(), time.time()
    places = {place_of(server) for server in service.list_servers(cfg)}
    _guard(lambda: request_titles.forget(config_base.CONFIG, [place for place in saved if place not in places]))
    for server in servers:
        place, known = place_of(server), _known(server, saved)
        if only is not None and place not in only:
            continue
        limit = FORCE_AFTER if force else VIEW_AGE if view else MAX_AGE
        ready = known and (not view or (known["detailed"] and known["options"]))
        with _LOCK:
            failed = _last_failure(server)
            if place in _RUNNING or (ready and known and 0 <= now - known["checked_at"] < limit) or (failed[0] and not force and now - failed[1] < RETRY_AFTER):
                continue
            _RUNNING.add(place)
        threading.Thread(target=contextvars.copy_context().run, args=(_read, server, view), daemon=True, name="cw-request-library").start()


def _options(client: Any) -> str:
    try:
        found = client.options()
    except RequestServerError:
        return "{}"
    return json.dumps({"quality": found["quality_profiles"], "tags": found["tags"], "folders": [row["path"] for row in found["root_folders"]]}, ensure_ascii=False, separators=(",", ":"))


def _read(server: service.Server, view: bool = False) -> None:
    place, error = place_of(server), ""
    try:
        client = server.client()
        total = request_titles.replace(config_base.CONFIG, place, address_of(server), client.catalog(), int(time.time()), _options(client) if view else "")
        log(f"Read {total} titles from {server.kind.capitalize()} ({server.instance})", level="DEBUG", module=server.kind.upper())
    except RequestServerError as exc:
        error = exc.code
    except Exception as exc:
        _LOG.warning("saving titles from %s failed: %s", server.kind, exc)
        error = "not_saved"
    if error:
        log(f"Titles from {server.kind.capitalize()} not read: {error} ({server.instance})", level="WARN", module=server.kind.upper())
    with _LOCK:
        _RUNNING.discard(place)
        if error:
            _FAILED[place] = (error, time.time(), connection_of(server))
        else:
            _FAILED.pop(place, None)


def _guard(run: Callable[[], Any]) -> None:
    try:
        run()
    except sqlite3.Error as exc:
        _LOG.warning("saved Radarr and Sonarr titles could not be updated: %s", exc)


def remember(server: service.Server, title: Title, status: Mapping[str, Any]) -> None:
    if _known(server, _libraries()) is None:
        return
    place, state, item_id = place_of(server), str(status.get("state") or ""), as_int(status.get("item_id"))
    if state == NOT_REQUESTED:
        _guard(lambda: request_titles.drop(config_base.CONFIG, place, title.tmdb, title.tvdb))
        return
    if state == DOWNLOADING:
        seasons = status.get("seasons") or []
        state = PARTLY_AVAILABLE if any(row.get("available") for row in seasons) else REQUESTED
    elif state == REQUESTED and status.get("released") is False:
        state = WAITING
    if item_id and state in ORDER:
        _guard(lambda: request_titles.put(config_base.CONFIG, place, (item_id, title.tmdb, title.tvdb, state), monitored if isinstance(monitored := status.get("monitored"), bool) else None))


def remember_result(server: service.Server, title: Title, result: Result) -> None:
    if not result.item_id or _known(server, _libraries()) is None:
        return
    place, state = place_of(server), ""
    if result.outcome == ADDED:
        state = REQUESTED
    elif result.outcome in (ALREADY_THERE, UPDATED):
        state = {"available": AVAILABLE, "not_monitored": NOT_MONITORED, "not_released": WAITING}.get(result.reason, REQUESTED)

    def save() -> None:
        before = request_titles.finder(config_base.CONFIG)(place, title.tmdb, title.tvdb)
        if state and (not before or before == NOT_MONITORED):
            request_titles.put(config_base.CONFIG, place, (result.item_id, title.tmdb, title.tvdb, state))

    _guard(save)


def revision(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> str:
    servers = _all_servers(cfg, user)
    if not servers:
        return ""
    saved = _libraries()
    return ",".join(f"{server.kind}:{server.instance}:{known['changed']}" for server in servers if (known := _known(server, saved)))


def _title_ids(item: Mapping[str, Any]) -> tuple[str, int, int]:
    kind = str(item.get("type") or item.get("media_type") or "").strip().lower()
    raw = item.get("ids")
    ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    media = "movie" if kind in _MOVIES else "show" if kind in _SHOWS else ""
    return media, 0 if kind == "anime" else as_int(ids.get("tmdb") or item.get("tmdb")), as_int(ids.get("tvdb")) if media == "show" else 0


class Library:
    def __init__(self, cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> None:
        saved = _libraries()
        self.places: dict[str, list[request_titles.Place]] = {}
        self.unread: dict[str, list[request_titles.Place]] = {}
        self.find = request_titles.finder(config_base.CONFIG)
        self.read_at = {place: as_int(row["checked_at"]) for place, row in saved.items()}
        for media in service.MEDIA_KINDS:
            servers = service.servers_for(cfg, user, media)
            self.places[media] = [place_of(server) for server in servers if _known(server, saved)]
            if not servers or len(self.places[media]) < len(servers):
                self.unread[media] = [place_of(server) for server in servers if not _known(server, saved)]

    def state(self, item: Mapping[str, Any]) -> str | None:
        media, tmdb, tvdb = _title_ids(item)
        if not media or not (tmdb or tvdb):
            return None
        found = {self.find(place, tmdb, tvdb) for place in self.places[media]}
        best = next((state for state in ORDER if state in found), "")
        return best if best or media not in self.unread else None

    def everywhere(self, item: Mapping[str, Any]) -> bool:
        media, tmdb, tvdb = _title_ids(item)
        return bool(media) and media not in self.unread and all(self.find(place, tmdb, tvdb) == AVAILABLE for place in self.places[media])

    def holders(self, item: Mapping[str, Any]) -> dict[request_titles.Place, int]:
        media, tmdb, tvdb = _title_ids(item)
        return {place: self.read_at[place] for place in self.places.get(media, ()) if self.find(place, tmdb, tvdb)}

    def missing(self, item: Any) -> bool:
        return isinstance(item, Mapping) and self.state(item) == ""


def matcher(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, wanted: str, keep: Callable[[Any], bool] | None) -> Callable[[Any], bool] | None:
    if wanted != "missing" or not _all_servers(cfg, user):
        return keep
    library = Library(cfg, user)

    def both(item: Any) -> bool:
        try:
            return (keep is None or keep(item)) and library.missing(item)
        except sqlite3.Error:
            return False

    return both


def held(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, item: Mapping[str, Any]) -> tuple[str, bool]:
    try:
        library = Library(cfg, user)
        state = library.state(item)
        return NOT_REQUESTED if state == "" else state or "", state == AVAILABLE and library.everywhere(item)
    except sqlite3.Error:
        return "", False


def attach(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, items: Iterable[Any], *, absent: str = "") -> None:
    if not _all_servers(cfg, user):
        return
    library = Library(cfg, user)
    for item in items:
        if not isinstance(item, dict):
            continue
        try:
            state = library.state(item)
        except sqlite3.Error:
            return
        if state or (absent and state is not None):
            item["download"] = state or absent


def reset() -> None:
    with _LOCK:
        _FAILED.clear()
