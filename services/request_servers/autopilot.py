# services/request_servers/autopilot.py
# CrossWatch - Download rules that follow what is watched and wanted
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
import logging
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from _logging import log
from cw_platform import config_base
from cw_platform.local_db import request_autopilot as store
from cw_platform.local_db import request_titles
from services.request_servers import asks, library, problems, service
from services.request_servers.base import FAILED, UNCERTAIN_CODES, RequestServerError, Result, Title, as_int
from services.request_servers.personal import Viewer

_LOG = logging.getLogger("crosswatch.request_servers")

RULES = ("stuck", "next", "watchlist", "missing")
LIMITS = {"hours": {"stuck": (1, 72), "missing": (6, 168)}, "episodes": {"next": (1, 10)}, "count": {"missing": (1, 25)}}
DAY = 86400
PER_DAY = {"stuck": 20, "next": 40, "watchlist": 25, "missing": 200}
SHOWS = 25
PAGE = 50
PAGES = 4
NEXT_AGAIN = 7 * DAY
MISSING_AGAIN = 14 * DAY
STUCK_EVERY = 10 * 60
SIGNAL_EVERY = 60
RETRY_AFTER = 30 * 60
NOWHERE = ("", "")
READY = "#ready"
LAST = "#last"
CURSOR = "#page"

_LOCK = threading.Lock()
_RUNNING: set[str] = set()
_NEXT: dict[str, float] = {}
_SIGNAL: dict[str, str] = {}


@dataclass(frozen=True)
class Step:
    server: service.Server
    media: dict[str, Any]
    key: str
    due: int
    run: Callable[[Any], Result]


@dataclass(frozen=True)
class Plan:
    steps: list[Step]
    note: str = ""
    count: int = 0
    unread: tuple[str, ...] = ()


def settings(cfg: Mapping[str, Any]) -> dict[str, Any]:
    raw = cfg.get("downloads")
    block: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    return clean(block)


def clean(block: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {"profile": str(block.get("profile") or "").strip()}
    for rule in RULES:
        default = config_base.DEFAULT_CFG["downloads"][rule]
        raw = block.get(rule)
        given: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
        out[rule] = {"enabled": given.get("enabled") is True}
        for name, limits in LIMITS.items():
            if rule in limits:
                low, high = limits[rule]
                out[rule][name] = min(high, max(low, as_int(given.get(name)) or default[name]))
    return out


def save(payload: Mapping[str, Any]) -> dict[str, Any]:
    before: dict[str, Any] = {}

    def apply(latest: dict[str, Any]) -> None:
        before.update(settings(latest))
        merged = {**before, **{key: ({**before[key], **value} if isinstance(value, Mapping) else value) for key, value in payload.items() if key in before}}
        latest["downloads"] = clean(merged)

    saved, _ = config_base.update_config(apply)
    now = settings(saved)
    for rule in RULES:
        started = now[rule]["enabled"] and not before[rule]["enabled"]
        if started and rule in ("stuck", "watchlist") or rule == "watchlist" and now["profile"] != before["profile"]:
            store.forget_rule(config_base.CONFIG, rule)
        if now[rule] != before[rule] or now["profile"] != before["profile"]:
            with _LOCK:
                _NEXT.pop(rule, None)
                _SIGNAL.pop(rule, None)
    return now


def _servers(cfg: Mapping[str, Any], feature: str) -> list[service.Server]:
    return [server for server in service.list_servers(cfg) if feature in server.client().features]


def _media(media: Mapping[str, Any]) -> dict[str, Any]:
    return {key: media[key] for key in ("type", "tmdb", "title", "year", "season", "episode", "episode_title", "count", "problem") if media.get(key)}


def plan_stuck(cfg: dict[str, Any], options: Mapping[str, Any], now: int, *, live: bool) -> Plan:
    base, steps, unread = config_base.CONFIG, [], []
    for server in _servers(cfg, "queue"):
        place = library.place_of(server)
        try:
            queue = server.client().queue()
        except RequestServerError:
            unread.append(server.label)
            continue
        rows = {row["key"]: row for row in queue["transfers"] if row["problem"] and row["problem"]["fix"] != problems.MANUAL}
        seen = store.seen(base, "stuck", place)
        if live:
            store.unmark(base, "stuck", place, [key for key in seen if key not in rows])
            store.mark(base, "stuck", place, [key for key in rows if key not in seen], now)
        for key, row in rows.items():
            again, episodes = row["problem"]["fix"] == problems.RETRY, row["episodes"]
            media = {**row["media"], "title": row["media"]["title"] or row["name"], "problem": row["problem"]["code"], "count": len(episodes)}
            steps.append(Step(server, media, key, seen.get(key, now) + options["hours"] * 3600, lambda client, number=row["id"], again=again: client.settle(number, again=again, block=True)))
    return Plan(steps, unread=tuple(unread))


def _coming(client: Any) -> set[int]:
    return {item for row in client.queue()["transfers"] for item in row["items"]} if "queue" in client.features else set()


def upcoming_gaps(cfg: dict[str, Any], viewer: Viewer, count: int, shows: int, user: Mapping[str, Any] | None = None) -> tuple[list[dict[str, Any]], list[str]]:
    servers = [server for server in service.servers_for(cfg, user, "show") if hasattr(server.client(), "after")]
    out: list[dict[str, Any]] = []
    unread: list[str] = []
    recent = viewer.recent(shows) if servers else []
    for server in servers:
        client, place = server.client(), library.place_of(server)
        try:
            coming = _coming(client) if recent else set()
        except RequestServerError:
            unread.append(server.label)
            continue
        for show in recent:
            item_id = request_titles.item_id(config_base.CONFIG, place, show["tmdb"], show["tvdb"])
            if not item_id:
                continue
            try:
                series = client.series(item_id)
                if not series.get("monitored") or series.get("seriesType") == "anime":
                    continue
                rows = [row for row in client.after(item_id, show["season"], show["episode"], count) if not viewer.watched({**show, "season": row["season"], "episode": row["episode"]})]
            except RequestServerError as exc:
                if exc.code == "not_found":
                    continue
                unread.append(server.label)
                break
            gaps = [row for row in rows if not row["have"] and row["id"] not in coming]
            if gaps:
                out.append({"server": server, "item_id": item_id, "show": show, "episodes": gaps})
    return out, unread


def plan_next(cfg: dict[str, Any], options: Mapping[str, Any], now: int, profile: str) -> Plan:
    gaps, unread = upcoming_gaps(cfg, Viewer(cfg, profile), options["episodes"], SHOWS)
    steps = []
    for gap in gaps:
        server, show = gap["server"], gap["show"]
        seen = store.seen(config_base.CONFIG, "next", library.place_of(server))
        deleted = store.seen(config_base.CONFIG, "deleted", library.place_of(server))
        rows = [row for row in gap["episodes"] if now - seen.get(str(row["id"]), 0) >= NEXT_AGAIN and (row["monitored"] or str(row["id"]) not in deleted)]
        if rows:
            ids = [row["id"] for row in rows]
            media = {**show, "season": rows[0]["season"], "episode": rows[0]["episode"], "episode_title": rows[0]["title"], "count": len(rows)}
            steps.append(Step(server, media, ",".join(map(str, ids)), now, lambda client, ids=ids: client.monitor_episodes(ids)))
    return Plan(steps, unread=tuple(unread))


def _key(media: Mapping[str, Any]) -> str:
    return f"{media['type']}:{media['tmdb']}"


def plan_watchlist(cfg: dict[str, Any], now: int, profile: str, *, live: bool) -> Plan:
    viewer, base = Viewer(cfg, profile), config_base.CONFIG
    if not viewer.current("watchlist"):
        return Plan([], note="settling")
    seen = store.seen(base, "watchlist", NOWHERE)
    if READY not in seen:
        rows = list(viewer.wanted())
        if live:
            store.mark(base, "watchlist", NOWHERE, [*map(_key, rows), READY], now)
        return Plan([], note="baseline", count=len(rows))
    known, steps, there = library.Library(cfg, None), [], []
    for media in viewer.wanted():
        if _key(media) in seen:
            continue
        ids = {"tmdb": media["tmdb"], "tvdb": media["tvdb"]}
        if not known.missing({"type": media["type"], "ids": ids}):
            if media["type"] not in known.unread:
                there.append(_key(media))
            continue
        servers = [server for server in service.preselect(service.servers_for(cfg, None, media["type"]), anime=_anime(cfg, media)) if not service.setup_needed(server.block)]
        if servers:
            title = Title(media["type"], title=media["title"], year=media["year"], **ids)
            steps.append(Step(servers[0], media, _key(media), now, lambda _client, title=title, server=servers[0]: _request(cfg, server, title, profile)))
    if live and there:
        store.mark(base, "watchlist", NOWHERE, there, now)
    return Plan(steps)


def _anime(cfg: Mapping[str, Any], media: Mapping[str, Any]) -> bool:
    servers = service.servers_for(cfg, None, str(media["type"]))
    if len(servers) < 2 or not any("anime" in server.uses for server in servers):
        return False
    from api.manualAPI import _manual_title_is_anime

    return bool(_manual_title_is_anime(dict(cfg), media["type"], media["tmdb"]))


def _request(cfg: Mapping[str, Any], server: service.Server, title: Title, profile: str) -> Result:
    result = service.request_title(cfg, None, server.kind, server.instance, title)
    if result.outcome != FAILED:
        library.remember_result(server, title, result)
        asks.record(cfg, asks.profile_owner(profile), server, title, result, via="autopilot")
    return result


def plan_missing(cfg: dict[str, Any], options: Mapping[str, Any], now: int, profile: str, *, live: bool) -> Plan:
    base, steps, unread, viewer = config_base.CONFIG, [], [], Viewer(cfg, profile)
    for server in _servers(cfg, "missing"):
        client, place, found = server.client(), library.place_of(server), []
        seen = store.seen(base, "missing", place)
        number = max(1, seen.get(CURSOR, 1))
        try:
            coming = _coming(client)
            for _turn in range(PAGES):
                data = client.missing(number, PAGE)
                fresh = [row for row in data["items"] if row["released"] and row["id"] not in coming and now - seen.get(str(row["id"]), 0) >= MISSING_AGAIN]
                found.extend(fresh)
                last = data["read"] < PAGE or number * PAGE >= data["total"]
                if len(found) >= options["count"]:
                    break
                number = 1 if last else number + 1
                if last:
                    break
        except RequestServerError:
            unread.append(server.label)
            continue
        if live:
            store.mark(base, "missing", place, [CURSOR], number)
        ranked = sorted({row["id"]: row for row in found}.values(), key=lambda row: not viewer.why(row["media"]))
        steps.extend(
            Step(server, row["media"], str(row["id"]), now, lambda client, number=row["id"]: client.find_items([number]))
            for row in ranked[:options["count"]]
        )
    return Plan(steps, unread=tuple(unread))


def make_plan(cfg: dict[str, Any], rule: str, chosen: Mapping[str, Any], now: int, *, live: bool) -> Plan:
    if rule == "stuck":
        return plan_stuck(cfg, chosen[rule], now, live=live)
    if rule == "next":
        return plan_next(cfg, chosen[rule], now, chosen["profile"])
    if rule == "watchlist":
        return plan_watchlist(cfg, now, chosen["profile"], live=live)
    return plan_missing(cfg, chosen[rule], now, chosen["profile"], live=live)


def preview(cfg: dict[str, Any], rule: str, chosen: Mapping[str, Any]) -> dict[str, Any]:
    plan = make_plan(cfg, rule, chosen, int(time.time()), live=False)
    return {
        "steps": [{"server": f"{step.server.kind.upper()}:{step.server.instance}", "label": step.server.label, "media": _media(step.media), "due": step.due} for step in plan.steps],
        "note": plan.note, "count": plan.count, "unread": list(plan.unread),
    }


def run_rule(cfg: dict[str, Any], rule: str, *, at_once: bool = False) -> tuple[int, bool]:
    base, now, chosen = config_base.CONFIG, int(time.time()), settings(cfg)
    if rule == "next":
        store.forget_before(base, rule, now - NEXT_AGAIN)
    plan = make_plan(cfg, rule, chosen, now, live=True)
    left = PER_DAY[rule] - store.done_since(base, rule, now - DAY)
    done, again, closed = 0, bool(plan.unread) or plan.note == "settling", set()
    for step in plan.steps:
        place = library.place_of(step.server)
        if step.due > now and not at_once or place in closed:
            continue
        if left <= 0:
            again = True
            break
        try:
            result = step.run(step.server.client())
        except RequestServerError as exc:
            result = Result(FAILED, reason=exc.code, message=exc.message)
        if result.outcome == FAILED and (result.reason in UNCERTAIN_CODES or result.reason in service.STOP_AT_ONCE or result.reason == "unconfirmed"):
            closed.add(place)
            again = True
            continue
        _finish(rule, step, result, now)
        left -= 1
        done += result.outcome != FAILED
    if rule == "missing" and (done or not again):
        store.mark(base, rule, NOWHERE, [LAST], now)
    return done, again


def _finish(rule: str, step: Step, result: Result, now: int) -> None:
    base, place = config_base.CONFIG, library.place_of(step.server)
    store.write(base, rule, place, _media(step.media), result.outcome, result.reason, now)
    if rule == "stuck":
        store.unmark(base, rule, place, [step.key])
    else:
        store.mark(base, rule, NOWHERE if rule == "watchlist" else place, step.key.split(","), now)
    ok = result.outcome != FAILED
    log(f"Autopilot ({rule}): {result.outcome}{f', {result.reason}' if result.reason else ''} ({step.media.get('title')}, {step.server.instance})", level="INFO" if ok else "WARN", module=step.server.kind.upper())


def _signal(cfg: dict[str, Any], rule: str, profile: str) -> str:
    from api.profileAPI import history_cache_version

    sources = ("watchlist",) if rule == "watchlist" else ("synced", "scrobble")
    parts = [history_cache_version(cfg, source, profile) for source in sources]
    return "|".join(parts) if all(parts) else ""


def _due(cfg: dict[str, Any], rule: str, chosen: Mapping[str, Any], now: float) -> bool:
    if now < _NEXT.get(rule, 0):
        return False
    if rule == "stuck":
        return True
    if rule == "missing":
        last = store.seen(config_base.CONFIG, rule, NOWHERE).get(LAST, 0)
        return now - last >= chosen[rule]["hours"] * 3600
    _NEXT[rule] = now + SIGNAL_EVERY
    signal = _signal(cfg, rule, chosen["profile"]) + f"|{library.revision(cfg, None)}"
    if _SIGNAL.get(rule) == signal:
        return False
    _SIGNAL[rule] = signal
    return True


def start(cfg: dict[str, Any], rule: str, *, at_once: bool = False) -> bool:
    with _LOCK:
        if _RUNNING:
            return False
        _RUNNING.add(rule)

    def work() -> None:
        again = True
        try:
            _done, again = run_rule(cfg, rule, at_once=at_once)
        except Exception:
            _LOG.exception("the download rule %s failed", rule)
        finally:
            with _LOCK:
                _RUNNING.discard(rule)
                if again:
                    _SIGNAL.pop(rule, None)
                    _NEXT[rule] = time.time() + RETRY_AFTER
                elif rule == "stuck":
                    _NEXT[rule] = time.time() + STUCK_EVERY

    threading.Thread(target=contextvars.copy_context().run, args=(work,), daemon=True, name="cw-autopilot").start()
    return True


def running() -> list[str]:
    with _LOCK:
        return sorted(_RUNNING)


def run_once(cfg: dict[str, Any], busy: Callable[[], bool]) -> None:
    chosen = settings(cfg)
    active = [rule for rule in RULES if chosen[rule]["enabled"]]
    if not active or running() or not service.list_servers(cfg) or busy():
        return
    if any(rule in active for rule in ("next", "watchlist")):
        library.refresh(cfg, None)
    now = time.time()
    for rule in active:
        if _due(cfg, rule, chosen, now):
            start(cfg, rule)
            return


def journal(limit: int, labels: Iterable[service.Server]) -> list[dict[str, Any]]:
    names = {library.place_of(server): server.label for server in labels}
    return [{**row, "label": names.get((row["kind"], row["instance"]), row["kind"].title())} for row in store.read(config_base.CONFIG, limit)]


def reset() -> None:
    with _LOCK:
        _NEXT.clear()
        _SIGNAL.clear()
