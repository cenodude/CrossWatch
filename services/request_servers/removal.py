# services/request_servers/removal.py
# CrossWatch - Deletes files from Radarr and Sonarr and takes titles off them
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from cw_platform import config_base
from cw_platform.local_db import request_autopilot, request_library
from services.request_servers import library, service
from services.request_servers.base import FAILED, UPDATED, RequestServerError, Result, Title, Wiped, as_int, failure

_LOG = logging.getLogger("crosswatch.request_servers")

OPS = ("delete_files", "remove")
AT_ONCE = 10
STOP_AFTER = 3
DELETED = "deleted"


@dataclass
class Outcome:
    done: list[int] = field(default_factory=list)
    skipped: int = 0
    size: int = 0
    error: Result | None = None
    stopped: bool = False


def _saved(run: Any) -> None:
    try:
        run()
    except (sqlite3.Error, RuntimeError) as exc:
        _LOG.warning("a deleted title could not be saved: %s", exc)


def _keep_away(server: service.Server, item: Mapping[str, Any]) -> None:
    media, tmdb = "movie" if server.kind == "radarr" else "show", as_int(item.get("tmdbId"))
    if tmdb:
        _saved(lambda: request_autopilot.mark(config_base.CONFIG, "watchlist", ("", ""), [f"{media}:{tmdb}"], int(time.time())))


def _remove(server: service.Server, client: Any, item: Mapping[str, Any], *, files: bool, block: bool) -> int:
    number = as_int(item.get("id"))
    try:
        client.remove_item(number, files=files, block=block)
    except RequestServerError:
        if client.item(number) is not None:
            raise
    _keep_away(server, item)
    return client.size_of(item) if files else 0


def _wipe(server: service.Server, client: Any, item: dict[str, Any], seasons: Sequence[int] = (), episodes: Sequence[int] = ()) -> Wiped:
    wiped: Wiped = client.delete_files(item, seasons, episodes)
    if wiped.episodes and (seasons or episodes or wiped.error):
        _saved(lambda: request_autopilot.mark(config_base.CONFIG, DELETED, library.place_of(server), map(str, wiped.episodes), int(time.time())))
    return wiped


def titles(server: service.Server, op: str, ids: Sequence[int], *, files: bool = False, block: bool = False) -> Outcome:
    base, place, client, out = config_base.CONFIG, library.place_of(server), server.client(), Outcome()
    try:
        known = request_library.current(base, place, ids)
    except sqlite3.Error:
        return Outcome(error=Result(FAILED, reason="not_saved"), stopped=True)
    field_name, row_name = ("tmdbId", "tmdb") if server.kind == "radarr" else ("tvdbId", "tvdb")
    unclear, wrong = False, 0
    for number in ids:
        error: Result | None = None
        try:
            item = client.item(number) if number in known else None
            if item is None:
                if op == "remove":
                    out.done.append(number)
                else:
                    out.skipped += 1
                continue
            if as_int(item.get(field_name)) != known[number][row_name]:
                raise RequestServerError("title_changed")
            if op == "remove":
                out.size += _remove(server, client, item, files=files, block=block)
                out.done.append(number)
            else:
                wiped = _wipe(server, client, item)
                out.size += wiped.size
                error = wiped.error
                if wiped.files and not error:
                    out.done.append(number)
                elif not error:
                    out.skipped += 1
        except RequestServerError as exc:
            error = failure(exc)
        if error is None:
            wrong = 0
            continue
        unclear, wrong, out.error = True, wrong + 1, out.error or error
        if error.reason in service.STOP_AT_ONCE or wrong >= STOP_AFTER:
            out.stopped = True
            break
    if out.done:
        _saved(lambda: (request_library.removed if op == "remove" else request_library.emptied)(base, place, out.done))
    if unclear:
        _saved(lambda: request_library.stale(base, place))
    return out


def one(server: service.Server, title: Title, op: str, *, seasons: Sequence[int] = (), episodes: Sequence[int] = (), files: bool = False, block: bool = False) -> Result:
    client, place = server.client(), library.place_of(server)
    try:
        item = client.existing(title)
        number = as_int(item.get("id"))
        if op == "remove":
            _remove(server, client, item, files=files, block=block)
            _saved(lambda: request_library.removed(config_base.CONFIG, place, [number]))
            return Result(UPDATED, item_id=number)
        wiped = _wipe(server, client, item, seasons, episodes)
    except RequestServerError as exc:
        return failure(exc)
    whole = not (seasons or episodes or wiped.error)
    if wiped.files:
        _saved(lambda: request_library.emptied(config_base.CONFIG, place, [number]) if whole else request_library.stale(config_base.CONFIG, place))
    if wiped.error:
        return wiped.error
    return Result(UPDATED, item_id=number) if wiped.files else Result(FAILED, reason="no_files", item_id=number)
