# services/request_servers/asks.py
# CrossWatch - Requests per person: who asked for what, and how far each one is
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
import json
import logging
import sqlite3
import time
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

from cw_platform import config_base
from cw_platform.access_policy import managed_profile_id, profile_label_for_id
from cw_platform.local_db import request_asks as store
from cw_platform.user_profile_avatars import profile_avatar_url
from services.request_servers import events, library, service
from services.request_servers.base import (
    ALREADY_THERE,
    AVAILABLE,
    FAILED,
    NOT_REQUESTED,
    REQUESTED,
    UPDATED,
    WAITING,
    Choices,
    RequestServerError,
    Result,
    Title,
    as_int,
)
from services.request_servers.personal import Viewer

_LOG = logging.getLogger("crosswatch.request_servers")

ADMIN = "admin"
ROWS = 600
BATCH = 24
WORKERS = 6
STATES = ("downloading", "importing", "queued", "paused", "delayed")
UNKNOWN_TITLE = frozenset({"no_tmdb_id", "no_tvdb_id", "bad_response", "rejected", "not_found"})
Parts = tuple[Sequence[int], Sequence[Sequence[int]]]


def owner_of(user: Mapping[str, Any] | None) -> str:
    if service.is_admin(user):
        return ADMIN
    profile = managed_profile_id(user)
    return f"p:{profile}" if profile else ""


def profile_owner(profile: str) -> str:
    return f"p:{profile}" if profile else ADMIN


def _name(cfg: Mapping[str, Any], owner: str) -> str:
    return profile_label_for_id(cfg, owner[2:]) if owner.startswith("p:") else ""


def _counts(place: store.Place, owner: str, title: Title, result: Result, again: bool, seasons: Sequence[int]) -> bool:
    if result.outcome == FAILED or not owner:
        return False
    if result.outcome == ALREADY_THERE and (owner == ADMIN or result.reason in ("available", "not_monitored")):
        return False
    return not (owner == ADMIN and again and not seasons) or not store.known(config_base.CONFIG, place, title.media_type, title.tmdb, title.tvdb)


def record(cfg: Mapping[str, Any], owner: str, server: service.Server, title: Title, result: Result, *, seasons: Sequence[int] = (), episodes: Sequence[Sequence[int]] = (), again: bool = False, via: str = "") -> None:
    try:
        if not _counts(library.place_of(server), owner, title, result, again, seasons):
            return
        media = {"type": title.media_type, "tmdb": title.tmdb, "tvdb": title.tvdb, "title": title.title, "year": title.year}
        store.save(
            config_base.CONFIG, owner, _name(cfg, owner), library.place_of(server), media, seasons, episodes,
            via=via, state=WAITING if result.reason == "not_released" else REQUESTED, now=int(time.time()),
        )
    except sqlite3.Error as exc:
        _LOG.warning("a request could not be remembered: %s", exc)


def record_episodes(cfg: Mapping[str, Any], owner: str, server: service.Server, result: Result) -> None:
    for title, parts in result.asked:
        if parts:
            record(cfg, owner, server, title, Result(UPDATED), episodes=parts)


def _servers(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> dict[store.Place, service.Server]:
    return {library.place_of(server): server for kind in service.MEDIA_KINDS for server in service.servers_for(cfg, user, kind)}


def _public(row: Mapping[str, Any], owner: str) -> dict[str, Any]:
    return {
        "id": row["id"], "server": f"{row['kind'].upper()}:{row['instance']}", "owner": row["owner"], "mine": row["owner"] == owner,
        "media": {"type": row["media_type"], "tmdb": row["tmdb"], "tvdb": row["tvdb"], "title": row["title"], "year": row["year"]},
        "seasons": row["seasons"], "episodes": row["episodes"], "via": row["via"], "asked_at": row["asked_at"], "state": row["state"],
        "have": row["have"], "total": row["total"], "more": bool(row["more"]), "date": row["day"], "done_at": row["done_at"], "checked_at": row["checked_at"],
    }


def scope(user: Mapping[str, Any] | None, everyone: bool) -> str:
    owner = owner_of(user)
    if not owner:
        raise RequestServerError("no_profile")
    return "" if everyone and owner == ADMIN else owner


def overview(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, everyone: bool) -> dict[str, Any]:
    base, owner, wanted, servers = config_base.CONFIG, owner_of(user), scope(user, everyone), _servers(cfg, user)
    store.absorb(base, wanted, int(time.time()))
    rows = [row for row in store.read(base, wanted, limit=ROWS + 1) if (row["kind"], row["instance"]) in servers]
    people = []
    if owner == ADMIN:
        people = [
            {"id": name, "label": _name(cfg, name) or label, "avatar": profile_avatar_url(cfg, name[2:]) if name != ADMIN else ""}
            for name, label in store.owners(base).items()
        ]
    return {
        "servers": [
            {"id": f"{server.kind.upper()}:{server.instance}", "kind": server.kind, "label": server.label, "media_type": "movie" if server.kind == "radarr" else "show"}
            for server in servers.values()
        ],
        "people": people, "requests": [_public(row, owner) for row in rows[:ROWS]], "cut": len(rows) > ROWS,
    }


def assigned(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, place: store.Place) -> service.Server:
    server = _servers(cfg, user).get(place)
    if server is None:
        raise RequestServerError("not_assigned")
    return server


def _ours(row: Mapping[str, Any], episodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not row["seasons"] and not row["episodes"]:
        return episodes
    return [part for part in episodes if part["season"] in row["seasons"] or (part["season"], part["episode"]) in row["episodes"]]


def _join(row: Mapping[str, Any], transfers: list[dict[str, Any]]) -> dict[str, Any] | None:
    mine, parts = [], []
    for transfer in transfers:
        episodes = _ours(row, transfer["episodes"])
        if row["media_type"] == "movie" or episodes:
            mine.append(transfer)
            parts.extend({"season": part["season"], "episode": part["episode"], "title": part["title"]} for part in episodes)
    if not mine:
        return None
    going = [transfer for transfer in mine if transfer["state"] in STATES]
    shown = going or mine
    return {
        "id": row["id"], "state": min((transfer["state"] for transfer in going), key=STATES.index, default="problem"),
        "size": sum(transfer["size"] for transfer in shown), "left": sum(transfer["left"] for transfer in shown),
        "speed": sum(transfer["speed"] for transfer in shown), "seconds": max(transfer["seconds"] for transfer in shown),
        "episodes": sorted(parts, key=lambda part: (part["season"], part["episode"])),
    }


def live(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, place: store.Place, everyone: bool) -> list[dict[str, Any]]:
    server, wanted = assigned(cfg, user, place), scope(user, everyone)
    client = server.client()
    transfers: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for transfer in client.queue()["transfers"]:
        for name in ("tmdb", "tvdb"):
            if transfer["media"][name]:
                transfers.setdefault((name, transfer["media"][name]), []).append(transfer)
    if not transfers:
        return []
    out = []
    for row in store.read(config_base.CONFIG, wanted, place, limit=store.KEEP):
        found = transfers.get(("tmdb", row["tmdb"])) or transfers.get(("tvdb", row["tvdb"]))
        joined = _join(row, found) if found else None
        if joined:
            out.append(joined)
    return out


def _epoch(value: Any, fallback: int) -> int:
    try:
        return min(fallback, int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()))
    except (ValueError, OverflowError, OSError):
        return fallback


def _apply(row: dict[str, Any], found: Mapping[str, Any], now: int) -> dict[str, Any]:
    ready, before = found["state"] == AVAILABLE, row["state"] == AVAILABLE and row["have"] >= as_int(found.get("have"))
    return {
        **row, "title": row["title"] or found.get("title") or "", "year": row["year"] or found.get("year") or 0, "state": found["state"],
        "have": as_int(found.get("have")), "total": as_int(found.get("total")), "more": int(bool(found.get("more"))), "day": str(found.get("day") or ""),
        "got": found.get("got", ""),
        "done_at": 0 if not ready else row["done_at"] if before and row["done_at"] else _epoch(found.get("done"), now), "checked_at": now,
    }


def check(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, place: store.Place, everyone: bool, ids: Sequence[int], since: int) -> dict[str, Any]:
    server, wanted, base, now = assigned(cfg, user, place), scope(user, everyone), config_base.CONFIG, int(time.time())
    rows, left = (store.pick(base, wanted, ids[:BATCH], place), 0) if ids else store.due(base, wanted, place, min(since, now) if since > 0 else now, BATCH)
    client, errors = server.client(), []

    def ask(row: dict[str, Any]) -> dict[str, Any] | None:
        if errors:
            return None
        title = Title(row["media_type"], title=row["title"], year=row["year"], tmdb=row["tmdb"], tvdb=row["tvdb"])
        try:
            found = client.progress(service.complete_title(title), row["seasons"], row["episodes"])
            if row["media_type"] == "show" and found.get("have"):
                same = row["got"] and found["have"] == row["have"]
                found["got"] = row["got"] if same else json.dumps(client.got(found["item_id"], row["seasons"], row["episodes"]), separators=(",", ":"))
            return _apply(row, found, now)
        except RequestServerError as exc:
            if exc.code in UNKNOWN_TITLE:
                return {**row, "checked_at": now}
            errors.append(exc.code)
            return None

    if len(rows) > 1:
        with ThreadPoolExecutor(max_workers=min(WORKERS, len(rows)), thread_name_prefix="cw-asks") as pool:
            tasks = [pool.submit(contextvars.copy_context().run, ask, row) for row in rows]
            done = [found for task in tasks if (found := task.result()) is not None]
    else:
        done = [found for row in rows if (found := ask(row)) is not None]
    store.checked(base, done)
    return {"requests": [_public(row, owner_of(user)) for row in done], "left": left, "error": errors[0] if errors else ""}


def watched(cfg: dict[str, Any], user: Mapping[str, Any] | None, profile: str) -> list[dict[str, Any]]:
    viewer, out = Viewer(cfg, managed_profile_id(user) or profile), []
    for row in store.read(config_base.CONFIG, scope(user, False), limit=ROWS):
        if not row["have"] or not row["tmdb"]:
            continue
        if row["media_type"] == "movie":
            if viewer.watched({"type": "movie", "tmdb": row["tmdb"]}):
                out.append({"id": row["id"], "left": 0})
            continue
        got = [(int(season), number) for season, numbers in json.loads(row["got"] or "{}").items() for number in numbers]
        seen = viewer.seen(row["tmdb"])
        if got and seen:
            left = sorted((part for part in got if part not in seen), key=lambda part: (not part[0], part))
            out.append({"id": row["id"], "left": len(left), **({"season": left[0][0], "episode": left[0][1]} if left else {})})
    return out


def again(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, number: int) -> tuple[store.Place, Result]:
    rows = store.pick(config_base.CONFIG, scope(user, service.is_admin(user)), [number])
    if not rows:
        raise RequestServerError("request_gone")
    row = rows[0]
    place, seasons, parts = (row["kind"], row["instance"]), tuple(row["seasons"]), row["episodes"]
    server = assigned(cfg, user, place)
    title = service.complete_title(Title(row["media_type"], title=row["title"], year=row["year"], tmdb=row["tmdb"], tvdb=row["tvdb"]))
    fresh = server.client().progress(title, seasons, parts)["state"] == NOT_REQUESTED
    if fresh:
        result = service.request_title(cfg, user, *place, title, Choices(seasons=tuple(sorted({*seasons, *(season for season, _number in parts)})) or None))
    elif parts:
        result = service.monitor_episodes(cfg, user, *place, server.client().episode_ids(title, parts))
        events.asked_parts(cfg, user, server, result)
        if seasons and result.outcome != FAILED:
            result = service.monitor_title(cfg, user, *place, title, Choices(seasons=seasons, search=True))
            events.asked(cfg, user, server, title, result, seasons)
    else:
        result = service.monitor_title(cfg, user, *place, title, Choices(seasons=seasons or None, search=True))
    if not parts or fresh:
        events.asked(cfg, user, server, title, result, seasons)
    if result.outcome != FAILED:
        library.remember_result(server, title, result)
        _LOG.debug("asked again for request %s", number)
        store.checked(config_base.CONFIG, [{**row, "state": REQUESTED if result.reason != "available" else AVAILABLE, "checked_at": 0}])
    return place, result


def remove(user: Mapping[str, Any] | None, ids: Iterable[int]) -> int:
    return store.remove(config_base.CONFIG, scope(user, service.is_admin(user)), list(ids))


def names(cfg: Mapping[str, Any], server: service.Server) -> dict[tuple[str, str, int], list[str]]:
    out: dict[tuple[str, str, int], list[str]] = {}
    try:
        rows = store.people(config_base.CONFIG, library.place_of(server))
    except sqlite3.Error:
        return out
    labels = {owner: _name(cfg, owner) or name for owner, name, *_ids in rows}
    for owner, _saved, media_type, tmdb, tvdb in rows:
        for name, value in (("tmdb", tmdb), ("tvdb", tvdb)):
            if value and labels[owner] and labels[owner] not in out.setdefault((media_type, name, value), []):
                out[(media_type, name, value)].append(labels[owner])
    return out


def forget(profile: str) -> None:
    if profile:
        store.forget(config_base.CONFIG, f"p:{profile}")
