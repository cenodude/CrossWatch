# services/request_servers/catalog.py
# CrossWatch - Library tab: every title on Radarr and Sonarr, with filters and changes for many at once
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from cw_platform import config_base
from cw_platform.local_db import request_library
from services.request_servers import library, marks, service
from services.request_servers.base import FAILED, UPDATED, RequestServerError, Result, as_int, failure
from services.request_servers.servarr import folded

_LOG = logging.getLogger("crosswatch.request_servers")

MAX_SEARCH = {"movie": 100, "show": 25}
OPS = ("monitor", "unmonitor", "quality", "tag_add", "tag_remove", "new_seasons", "search")
NAME = 60
QUERY = 2000
PLAIN = ("monitored", "status", "watched", "wanted", "rating", "dropped", "run", "seasons", "added", "folder")
UNTAGGED = "-"


def server_id(server: service.Server) -> str:
    return f"{server.kind.upper()}:{server.instance}"


def _options(known: Mapping[str, Any]) -> dict[str, Any]:
    try:
        found = json.loads(known.get("options") or "{}")
    except ValueError:
        found = {}
    return found if isinstance(found, dict) else {}


class Shelf:
    def __init__(self, cfg: dict[str, Any], profile: str) -> None:
        self.cfg = cfg
        self.profile = profile
        saved = library._libraries()
        self.servers = [server for server in service.list_servers(cfg) if library._known(server, saved)]
        self.options = {library.place_of(server): _options(saved[library.place_of(server)]) for server in self.servers}

    def _named(self, places: Sequence[Any], group: str, name: str) -> list[tuple[Any, int]]:
        return [(place, as_int(row.get("id"))) for place in places for row in self.options[place].get(group) or [] if str(row.get("name") or "").lower() == name.lower()]

    def _scope(self, wanted: Mapping[str, str]) -> tuple[list[Any], dict[str, Any]]:
        kinds = service.MEDIA_KINDS.get(wanted.get("type") or "", ("radarr", "sonarr"))
        places = [library.place_of(server) for server in self.servers if server.kind in kinds and wanted.get("server") in (None, "", server_id(server))]
        filters: dict[str, Any] = {name: wanted[name] for name in PLAIN if wanted.get(name)}
        filters["words"] = folded(wanted.get("q")).split()
        if wanted.get("quality"):
            filters["quality"] = self._named(places, "quality", wanted["quality"])
        if wanted.get("tag") == UNTAGGED:
            filters["untagged"] = True
        elif wanted.get("tag"):
            filters["tag"] = self._named(places, "tags", wanted["tag"])
        return places, filters

    def _waits(self, filters: Mapping[str, Any], order: str = "") -> bool:
        personal = any(filters.get(name) for name in request_library.PERSONAL) or order in ("rating", "watched")
        return personal and not marks.ready(self.profile)

    def page(self, wanted: Mapping[str, str], order: str, down: bool, offset: int, limit: int) -> dict[str, Any]:
        places, filters = self._scope(wanted)
        if self._waits(filters, order):
            return {"total": 0, "size": 0, "items": []}
        found = request_library.search(config_base.CONFIG, places, self.profile, filters, order=order, down=down, offset=offset, limit=limit, now=int(time.time()))
        names = {(place, group, as_int(row.get("id"))): str(row.get("name") or "") for place, options in self.options.items() for group in ("quality", "tags") for row in options.get(group) or []}
        return {**({} if offset else {"total": found["total"], "size": found["size"]}), "items": [_item(row, names) for row in found["rows"]]}

    def ids(self, wanted: Mapping[str, str]) -> dict[str, list[int]]:
        places, filters = self._scope(wanted)
        if self._waits(filters):
            return {}
        found = request_library.ids(config_base.CONFIG, places, self.profile, filters, now=int(time.time()))
        return {f"{kind.upper()}:{instance}": numbers for (kind, instance), numbers in found.items()}

    def choices(self) -> list[dict[str, Any]]:
        return [
            {"server": server_id(server), "quality": options.get("quality") or [], "tags": [str(row.get("name") or "") for row in options.get("tags") or []], "folders": options.get("folders") or []}
            for server in self.servers for options in [self.options[library.place_of(server)]]
        ]


def _item(row: Mapping[str, Any], names: Mapping[Any, str]) -> dict[str, Any]:
    place, movie = (row["kind"], row["instance"]), row["kind"] == "radarr"
    return {
        "server": f"{row['kind'].upper()}:{row['instance']}", "id": row["item_id"], "type": "movie" if movie else "show",
        **{name: row[name] for name in ("tmdb", "tvdb", "title", "year", "have", "total", "size", "added", "quality", "last_at", "rating", "status")},
        "monitored": bool(row["monitored"]), "wanted": bool(row["wanted"]), "dropped": bool(row["dropped"]), "watched": "yes" if row["done"] else "partly" if row["seen"] else "no",
        "profile": names.get((place, "quality", row["quality_id"]), ""), "tags": [name for tag in row["tags"].split() if (name := names.get((place, "tags", as_int(tag))))],
        **({} if movie else {"ended": bool(row["ended"]), "new_seasons": bool(row["new_seasons"])}),
    }


def _split(ids: Sequence[int], before: Mapping[int, Mapping[str, Any]], prior: Callable[[Mapping[str, Any]], tuple[str, Any] | None]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, Any], list[int]] = {}
    for number in ids:
        back = prior(before[number])
        if back is not None:
            groups.setdefault(back, []).append(number)
    return [{"op": op, "value": value, "ids": numbers} for (op, value), numbers in groups.items()]


def _learn_tag(server: service.Server, name: str, number: int) -> None:
    place = library.place_of(server)
    options = _options(library._libraries().get(place) or {})
    if options and not any(as_int(row.get("id")) == number for row in options.get("tags") or []):
        options["tags"] = [*(options.get("tags") or []), {"id": number, "name": name}]
        request_library.set_options(config_base.CONFIG, place, json.dumps(options, ensure_ascii=False, separators=(",", ":")))


def _edit(server: service.Server, op: str, value: Any, ids: list[int]) -> tuple[Result, str, int, Callable[[Mapping[str, Any]], tuple[str, Any] | None]]:
    client, done = server.client(), Result(UPDATED)
    if op in ("monitor", "unmonitor"):
        on = int(op == "monitor")
        client.edit(ids, monitored=bool(on))
        return done, "monitored", on, lambda row: ("unmonitor" if on else "monitor", "") if row["monitored"] != on else None
    if op == "quality":
        number = as_int(value)
        return client.set_profile(ids, number), "quality_id", number, lambda row: ("quality", row["quality_id"]) if row["quality_id"] != number else None
    if op == "new_seasons":
        on = int(value == "all")
        client.edit(ids, monitorNewItems="all" if on else "none")
        return done, "new_seasons", on, lambda row: ("new_seasons", "none" if on else "all") if row["new_seasons"] != on else None
    name, add = str(value or "").strip(), op == "tag_add"
    number = client.tag_id(name, create=add) if name else 0
    if number:
        _learn_tag(server, name, number)
        client.edit(ids, tags=[number], applyTags="add" if add else "remove")
    elif add:
        return Result(FAILED, reason="tag_missing"), "", 0, lambda _row: None
    return done, op, number, lambda row: ("tag_remove" if add else "tag_add", name) if number and (f" {number} " in row["tags"]) != add else None


def change(server: service.Server, op: str, value: Any, ids: Sequence[int]) -> tuple[Result, list[dict[str, Any]]]:
    place = library.place_of(server)
    try:
        before = request_library.current(config_base.CONFIG, place, ids)
        known = [number for number in ids if number in before]
        if not known:
            return Result(FAILED, reason="not_on_server"), []
        if op == "search":
            media = "movie" if server.kind == "radarr" else "show"
            return (server.client().search_titles(known) if len(known) <= MAX_SEARCH[media] else Result(FAILED, reason="too_many")), []
        if op == "new_seasons" and server.kind != "sonarr":
            return Result(FAILED, reason="wrong_action"), []
        try:
            result, field, number, prior = _edit(server, op, value, known)
        except RequestServerError as exc:
            result, field, number, prior = failure(exc), "", 0, lambda _row: None
        if result.outcome == FAILED:
            if result.reason != "invalid_api_key":
                request_library.stale(config_base.CONFIG, place)
            return result, []
        if number or field in ("monitored", "new_seasons"):
            library._guard(lambda: request_library.change(config_base.CONFIG, place, known, field, number))
        return result, [{**row, "server": server_id(server)} for row in _split(known, before, prior)]
    except sqlite3.Error as exc:
        _LOG.warning("saved Radarr and Sonarr titles could not be changed: %s", exc)
        return Result(FAILED, reason="not_saved"), []
