# services/request_servers/dropped.py
# CrossWatch - Stops Sonarr from monitoring dropped shows and turns it back on
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from _logging import log
from cw_platform import config_base
from cw_platform.local_db import request_dropped
from cw_platform.local_db.request_dropped import LEFT_ALONE, SENDING, STOPPED, Handled
from cw_platform.provider_instances import list_instance_ids, normalize_instance_id, place_display_label
from cw_platform.tracker_store import TrackerStore, tracker_context
from services.request_servers import service
from services.request_servers.base import RequestServerError, Title, as_int
from services.request_servers.library import RETRY_AFTER, address_of, connection_of, place_of, remember
from services.request_servers.sonarr import FEW, series_state

_LOG = logging.getLogger("crosswatch.request_servers")

_LOCK = threading.Lock()
_RUNNING: set[tuple[str, str]] = set()
_SEEN: dict[tuple[str, str], tuple[int, str, str]] = {}
_FAILED: dict[tuple[str, str], tuple[int, float, str]] = {}


def trackers(cfg: Mapping[str, Any]) -> list[dict[str, str]]:
    ids = dict.fromkeys(normalize_instance_id(raw) for raw in list_instance_ids(cfg, "crosswatch") or ["default"])
    return [{"id": inst, "label": place_display_label(cfg, "crosswatch", "CW Tracker", inst)} for inst in ids]


def followed(cfg: Mapping[str, Any], block: Mapping[str, Any]) -> str:
    chosen = str(block.get("dropped_from") or "").strip()
    return chosen if chosen in {row["id"] for row in trackers(cfg)} else ""


def is_stopped(server: service.Server, item_id: Any) -> bool:
    try:
        return request_dropped.stopped(config_base.CONFIG, place_of(server), address_of(server), as_int(item_id))
    except sqlite3.Error:
        return False


def run_once(cfg: Mapping[str, Any], config_dir: Path | str, busy: Callable[[], bool]) -> None:
    from services.tracker_migration import migrating

    for server in service.list_servers(cfg, "sonarr"):
        tracker, place = followed(cfg, server.block), place_of(server)
        if not tracker:
            _SEEN.pop(place, None)
            continue
        store = TrackerStore(tracker_context(cfg, config_dir, tracker)[1])
        if not store.db_path.is_file() or migrating(store.root):
            continue
        connection = connection_of(server)
        with _LOCK:
            failed = _FAILED.get(place)
            if place in _RUNNING or (failed and failed[0] == connection and time.time() - failed[1] < RETRY_AFTER):
                continue
        seen = (connection, tracker, store.revision())
        if _SEEN.get(place) == seen or busy():
            continue
        with store.session():
            now = store.shows_with_status("dropped")
            handled = request_dropped.load(config_base.CONFIG, place, address_of(server))
            fresh = [key for key in now if key not in handled or handled[key].state == SENDING]
            details = store.show_details(fresh)
        resumed = {key: row for key, row in handled.items() if key not in now}
        if not details and not resumed:
            _SEEN[place] = seen
            continue
        with _LOCK:
            _RUNNING.add(place)
        kept = {key: row for key, row in handled.items() if key in now and row.state != SENDING}
        pending = {key for key in fresh if key in handled}
        threading.Thread(target=_send, args=(server, seen, details, pending, resumed, kept), daemon=True, name="cw-dropped-shows").start()


def _send(server: service.Server, seen: tuple[int, str, str], details: dict[str, dict[str, Any]], pending: set[str], resumed: dict[str, Handled], kept: dict[str, Handled]) -> None:
    place, error = place_of(server), ""
    try:
        _apply(server, {key: _title(row) for key, row in details.items()}, pending, resumed, kept)
    except RequestServerError as exc:
        error = exc.code
    except Exception as exc:
        _LOG.warning("dropped shows could not be passed on: %s", exc)
        error = "not_saved"
    with _LOCK:
        _RUNNING.discard(place)
        before = _FAILED.get(place)
        if error:
            _FAILED[place] = (seen[0], time.time(), error)
        else:
            _FAILED.pop(place, None)
            _SEEN[place] = seen
    if error:
        known = before is not None and (before[0], before[2]) == (seen[0], error)
        log(f"Dropped shows not passed on: {error} ({server.instance})", level="DEBUG" if known else "WARN", module="SONARR")


def _title(row: Mapping[str, Any]) -> Title:
    ids = row["ids"]
    return Title("show", title=str(row["title"]), year=as_int(row.get("year")), tmdb=as_int(ids.get("tmdb")), tvdb=as_int(ids.get("tvdb")))


def _apply(server: service.Server, dropped: dict[str, Title], pending: set[str], resumed: dict[str, Handled], kept: dict[str, Handled]) -> None:
    base, place, address = config_base.CONFIG, place_of(server), address_of(server)
    back = {key: Title("show", tmdb=row.tmdb, tvdb=row.tvdb) for key, row in resumed.items() if row.state != LEFT_ALONE}
    if len(dropped) + len(back) <= FEW:
        dropped = {key: service.complete_title(title) for key, title in dropped.items()}
    client = server.client()
    keys = [*dropped, *back]
    found = dict(zip(keys, client.match([*dropped.values(), *back.values()]), strict=True))
    rows: dict[str, Handled] = {}
    stop: dict[int, dict[str, Any]] = {}
    for key, title in dropped.items():
        series = found[key]
        if series is None:
            rows[key] = Handled(0, title.tmdb, title.tvdb, LEFT_ALONE)
            continue
        item_id, active = as_int(series.get("id")), bool(series.get("monitored"))
        rows[key] = Handled(item_id, title.tmdb or as_int(series.get("tmdbId")), as_int(series.get("tvdbId")), STOPPED if active or key in pending else LEFT_ALONE)
        if active:
            stop[item_id] = series
    start: dict[int, dict[str, Any]] = {}
    held = {row.item_id: key for key, row in {**kept, **rows}.items() if row.item_id}
    for key in back:
        series = found[key]
        if series is None:
            continue
        item_id = as_int(series.get("id"))
        if item_id in held:
            other = held[item_id]
            rows[other] = rows.get(other, kept.get(other, Handled(item_id, 0, 0, STOPPED)))._replace(state=STOPPED)
        elif not series.get("monitored"):
            start[item_id] = series
    if stop:
        request_dropped.save(base, place, address, [(key, row._replace(state=SENDING)) for key, row in rows.items() if row.item_id in stop])
        client.set_series_monitored(sorted(stop), False)
    request_dropped.save(base, place, address, rows.items())
    if start:
        client.set_series_monitored(sorted(start), True)
    request_dropped.remove(base, place, resumed)
    for changed, monitored in ((stop, False), (start, True)):
        for item_id, series in changed.items():
            title = Title("show", tmdb=as_int(series.get("tmdbId")), tvdb=as_int(series.get("tvdbId")))
            remember(server, title, {"state": series_state({**series, "monitored": monitored}), "item_id": item_id})
        if changed:
            names = [str(series.get("title") or "") for series in changed.values()]
            more = f" and {len(names) - 3} more" if len(names) > 3 else ""
            log(f"{'Monitoring again' if monitored else 'No longer monitoring dropped shows'}: {', '.join(names[:3])}{more} ({server.instance})", level="INFO", module="SONARR")


def reset() -> None:
    with _LOCK:
        _SEEN.clear()
        _FAILED.clear()
