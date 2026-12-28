# services/request_servers/events.py
# CrossWatch - Download events for the Events archive
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import logging
import secrets
import sqlite3
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import Any

from cw_platform import config_base
from cw_platform.access_policy import managed_profile_id, profile_label_for_id
from cw_platform.event_archive import DOWNLOAD_DOMAIN, make_event, record_events
from cw_platform.local_db import request_autopilot as store
from services.request_servers import library, service
from services.request_servers.base import ADDED, FAILED, UPDATED, RequestServerError, Result, Search, Title, as_int
from services.request_servers.servarr import epoch

_LOG = logging.getLogger("crosswatch.request_servers")

REQUEST, REPLACE, DELETE, APPROVE, SKIP = "request", "replace", "remove", "approve", "skip"
MANUAL = "manual"
NAMED = 3
SEARCHED = "searched"
LOOK_AFTER = 30 * 60
DAY = 86400

_LOOKING = threading.Lock()


def person(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> str:
    if not isinstance(user, Mapping):
        return ""
    profile = "" if service.is_admin(user) else managed_profile_id(user)
    return str(user.get("username") or "").strip() or (profile_label_for_id(cfg, profile) if profile else "")


def media_of(title: Title) -> dict[str, Any]:
    return {"type": title.media_type, "tmdb": title.tmdb, "tvdb": title.tvdb, "title": title.title, "year": title.year}


def names(titles: Iterable[str]) -> str:
    found = [title for title in titles if title]
    more = len(found) - NAMED
    return ", ".join(found[:NAMED]) + (f" +{more}" if more > 0 else "")


def record(
    op: str, how: str, media: Mapping[str, Any], server: service.Server | None = None, *, ok: bool = True, reason: str = "",
    people: Iterable[str] = (), account: tuple[str, str] = ("", ""), at: int = 0, **more: Any,
) -> None:
    number, kind = as_int(media.get("tmdb")) or as_int(media.get("tvdb")), str(media.get("type") or "")
    key = f"{'tmdb' if as_int(media.get('tmdb')) else 'tvdb'}:{number}" if number else ""
    detail = {
        "people": [name for name in dict.fromkeys(people) if name], "server": server.label if server else "", "tmdb": as_int(media.get("tmdb")), "count": as_int(media.get("count")),
        **more,
    }
    try:
        record_events([make_event(
            domain=DOWNLOAD_DOMAIN, event_type=f"download_{op}" if ok else "download_failed", severity="info" if ok else "error", feature="downloads", operation=op,
            source_provider=account[0] or None, source_instance=account[1] or None, source_kind=how,
            destination_provider=server.kind.upper() if server else None, destination_instance=server.instance if server else None,
            item_key=key or None, title=str(media.get("title") or key)[:300], year=as_int(media.get("year")) or None, media_type=kind or None,
            season=media.get("season"), episode=media.get("episode"), created_at=at or None, reason_code=None if ok else f"download_{reason or 'failed'}",
            detail={name: value for name, value in detail.items() if value}, hash_extra=secrets.token_hex(12),
        )])
    except Exception as exc:
        _LOG.debug("a download event could not be saved: %s", exc)


def asked(
    cfg: Mapping[str, Any], user: Mapping[str, Any] | None, server: service.Server | None, title: Title, result: Result,
    seasons: Iterable[int] = (), episodes: Sequence[tuple[int, int]] = (), *, op: str = REQUEST,
) -> None:
    failed = result.outcome == FAILED
    if not failed and (result.looked or op == REPLACE):
        wait(server, result.search, MANUAL, op=op, who=person(cfg, user))
    elif failed or result.outcome in (ADDED, UPDATED):
        part = dict(zip(("season", "episode"), episodes[0], strict=True)) if len(episodes) == 1 else {}
        record(op, MANUAL, {**media_of(title), "count": len(episodes), **part}, server, ok=not failed, reason=result.reason, people=[person(cfg, user)], seasons=list(seasons))


def asked_parts(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, server: service.Server | None, result: Result, *, op: str = REQUEST) -> None:
    if result.outcome != FAILED and (result.looked or op == REPLACE):
        wait(server, result.search, MANUAL, op=op, who=person(cfg, user))
        return
    for title, parts in result.asked:
        asked(cfg, user, server, title, result, episodes=parts, op=op)


def wait(server: service.Server | None, search: Search | None, how: str, *, op: str = REQUEST, problem: str = "", who: str = "") -> None:
    if server is None or search is None:
        return
    base, place, now = config_base.CONFIG, library.place_of(server), int(time.time())
    try:
        known = store.seen(base, SEARCHED, place)
        keys = [f"{'w' if search.whole else ''}{number}|{how}|{op}|{problem}|{who}" for number in search.items]
        store.mark(base, SEARCHED, place, [key for key in keys if key not in known], min(now, epoch(search.since) or now))
    except (sqlite3.Error, RuntimeError) as exc:
        _LOG.debug("a search could not be saved: %s", exc)


def _number(key: str) -> tuple[bool, int]:
    number = key.partition("|")[0]
    return number.startswith("w"), as_int(number.removeprefix("w"))


def _look(server: service.Server, due: Callable[[str, int], bool]) -> int:
    base, place = config_base.CONFIG, library.place_of(server)
    with _LOOKING:
        waiting = {key: at for key, at in store.seen(base, SEARCHED, place).items() if due(key, at)}
        if not waiting:
            return 0
        grabbed = server.client().grabbed(min(waiting.values()))
        store.unmark(base, SEARCHED, place, waiting)
    return _tell(server, waiting, grabbed)


def _tell(server: service.Server, waiting: Mapping[str, int], grabbed: Sequence[Mapping[str, Any]]) -> int:
    rows: dict[tuple[bool, int], list[int]] = defaultdict(list)
    for at, row in enumerate(grabbed):
        rows[(False, row["id"])].append(at)
        rows[(True, row["item_id"])].append(at)
    told: set[int] = set()
    found: dict[tuple[str, int], dict[int, Mapping[str, Any]]] = {}
    for key, since in sorted(waiting.items(), key=lambda pair: (f"|{MANUAL}|" not in pair[0], pair)):
        for at in rows.get(_number(key), ()):
            row = grabbed[at]
            if at not in told and row["at"] >= since:
                told.add(at)
                found.setdefault((key.partition("|")[2], row["item_id"]), {}).setdefault(row["id"], row)
    for (why, _item), parts in found.items():
        how, op, problem, who = why.split("|", 3)
        first = min(parts.values(), key=lambda row: row["at"])
        part = {} if len(parts) == 1 else {"season": None, "episode": None}
        record(op, how, {**first["media"], "count": len(parts) if first["media"]["type"] == "show" else 0, **part}, server, people=[who], at=first["at"], problem=problem)
    return len(found)


def look_back(cfg: Mapping[str, Any], now: int) -> tuple[int, bool]:
    base, done, unread = config_base.CONFIG, 0, False
    store.forget_before(base, SEARCHED, now - DAY)
    for server in service.list_servers(cfg):
        try:
            done += _look(server, lambda _key, at: at <= now - LOOK_AFTER)
        except RequestServerError:
            unread = True
    if not unread:
        store.forget_before(base, SEARCHED, now - LOOK_AFTER + 1)
    return done, unread


def followed(server: service.Server, commands: str, items: str, since: str, *, whole: bool = False) -> dict[str, Any]:
    out = service.search_result(server.client(), commands, items, since, whole=whole)
    if out["done"] and out["found"]:
        numbers: Collection[int] = {row["id"] for row in out["found"]}
        try:
            _look(server, lambda key, _at: (part := _number(key))[0] is whole and part[1] in numbers)
        except (RequestServerError, sqlite3.Error, RuntimeError) as exc:
            _LOG.debug("a finished search could not be recorded: %s", exc)
    return out
