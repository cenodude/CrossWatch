# services/request_servers/marks.py
# CrossWatch - What a profile watched, rated, wants and dropped, for the Library tab
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
import hashlib
import heapq
import json
import logging
import threading
import time
from collections.abc import Iterable, Iterator, Mapping
from itertools import groupby
from typing import Any

from cw_platform import config_base
from cw_platform.local_db import request_library
from services.request_servers.personal import Viewer

_LOG = logging.getLogger("crosswatch.request_servers")

HISTORY = ("synced", "scrobble")
SOURCES = (*HISTORY, "ratings", "watchlist")
NOTES = 200
SETTLE = (0, 2, 4, 8, 16, 30)

_LOCK = threading.Lock()
_RUNNING: set[str] = set()

_SEEN = """SELECT l.token,r.season0,r.episode0,MAX(r.epoch) FROM lookup l JOIN rows r ON r.pos=l.pos
    WHERE r.type='movie' OR (r.type='episode' AND r.season0>0) GROUP BY l.token,r.season0,r.episode0 ORDER BY l.token,r.season0,r.episode0"""
_RATED = "SELECT l.token,MAX(CAST(r.rating AS REAL)) FROM lookup l JOIN rows r ON r.pos=l.pos WHERE r.type IN ('movie','show','anime') AND r.rating IS NOT NULL GROUP BY l.token"
_WANTED = "SELECT DISTINCT l.token FROM lookup l JOIN rows r ON r.pos=l.pos WHERE r.type IN ('movie','show','anime')"


def _dropped_ids(cfg: dict[str, Any], profile: str) -> set[str]:
    from api.profileAPI import _history_user_filter
    from services import hub_accounts
    from services.hub_airing import pair_dropped_tokens

    try:
        return pair_dropped_tokens(cfg, config_base.CONFIG, hub_accounts.scope(cfg, _history_user_filter(cfg, profile), "history"))
    except Exception:
        return set()


def signal(cfg: dict[str, Any], profile: str) -> str:
    from api.profileAPI import history_cache_version
    from services import hub_tracker

    parts = [*(history_cache_version(cfg, source, profile) for source in SOURCES), *sorted(_dropped_ids(cfg, profile)), hub_tracker.revision(cfg, None, profile)]
    return hashlib.sha256(json.dumps(parts, default=str).encode()).hexdigest()


def _token(kind: str, name: str, value: str) -> str:
    return f"{kind}:{value}" if name == "tmdb" else f"{kind}:{name}:{value}"


def dropped_tokens(cfg: dict[str, Any], profile: str) -> Iterator[str]:
    from cw_platform.tracker_store import TrackerUnreadable
    from services import hub_tracker

    for text in _dropped_ids(cfg, profile):
        name, _, value = text.partition(":")
        if name in ("tmdb", "imdb", "tvdb") and value:
            yield _token("show", name, value)
    store, offset, total = hub_tracker.tracker_store(cfg, hub_tracker.tracker_instance(cfg, None, profile)), 0, 1
    while store is not None and offset < total:
        try:
            total, rows = store.notes(status="dropped", offset=offset, limit=NOTES)
        except TrackerUnreadable:
            return
        for key, _note, _at in rows:
            kind, name, value = [*key.split(":", 2), "", ""][:3]
            if name in ("tmdb", "imdb") and value:
                yield _token(kind, name, value)
        offset += NOTES


def _rows(cfg: dict[str, Any], profile: str, viewer: Viewer) -> Iterator[request_library.Mark]:
    from services import profile_history

    def scan(source: str, sql: str) -> Iterable[tuple[Any, ...]]:
        index = viewer.index(source)
        return profile_history._store(index).scan(sql) if index is not None else ()

    for token, found in groupby(heapq.merge(*(scan(source, _SEEN) for source in HISTORY), key=lambda row: row[:3]), key=lambda row: row[0]):
        parts, last = 0, 0
        for _part, same in groupby(found, key=lambda row: row[1:3]):
            parts, last = parts + 1, max(last, *(int(row[3] or 0) for row in same))
        yield str(token), parts, last, 0.0, 0, 0
    for token, rating in scan("ratings", _RATED):
        yield str(token), 0, 0, float(rating or 0), 0, 0
    for (token,) in scan("watchlist", _WANTED):
        yield str(token), 0, 0, 0.0, 1, 0
    for token in dropped_tokens(cfg, profile):
        yield token, 0, 0, 0.0, 0, 1


def _build(cfg: dict[str, Any], profile: str, wanted: str) -> None:
    from cw_platform.provider_instances import list_user_profiles

    try:
        for wait in SETTLE:
            time.sleep(wait)
            viewer = Viewer(cfg, profile)
            settled = all([viewer.current(source) for source in SOURCES])
            if settled or not wait:
                request_library.save_marks(config_base.CONFIG, profile, wanted if settled else "", _rows(cfg, profile, viewer))
            if settled:
                break
        request_library.forget_marks(config_base.CONFIG, ["", profile, *(str(row.get("id") or "") for row in list_user_profiles(cfg))])
    except Exception as exc:
        _LOG.warning("watched titles for the Library tab could not be read: %s", exc)
    with _LOCK:
        _RUNNING.discard(profile)


def refresh(cfg: Mapping[str, Any], profile: str) -> None:
    data = dict(cfg)
    wanted = signal(data, profile)
    if request_library.marked(config_base.CONFIG, profile) == wanted:
        return
    with _LOCK:
        if profile in _RUNNING:
            return
        _RUNNING.add(profile)
    threading.Thread(target=contextvars.copy_context().run, args=(_build, data, profile, wanted), daemon=True, name="cw-request-marks").start()


def reading(profile: str) -> bool:
    with _LOCK:
        return profile in _RUNNING


def ready(profile: str) -> bool:
    return request_library.marked(config_base.CONFIG, profile) is not None
