# services/request_servers/watchlist.py
# CrossWatch - Downloads what is new on the watchlists of chosen accounts
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
import time
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import requests

from _logging import log
from cw_platform import config_base
from cw_platform.access_policy import profile_allows_instance, profile_instances_map, profile_label_for_id
from cw_platform.local_db import request_autopilot as journal
from cw_platform.local_db import request_titles
from cw_platform.local_db import request_watchlist as store
from cw_platform.modules_registry import load_sync_ops, provider_display_label, request_server_names
from cw_platform.pair_scope import pair_feature_scope
from cw_platform.provider_instances import normalize_instance_id, place_display_label, user_profile_for_instance
from cw_platform.value_coercion import coerce_bool
from services.request_servers import asks, attempts, events, library, service
from services.request_servers.base import FAILED, NOT_REQUESTED, RequestServerError, Result, Title, as_int
from services.request_servers.personal import Viewer

RULE = "watchlist"
KINDS = ("movie", "show")
LEFT_OUT = frozenset({"JELLYFIN", "EMBY"})
LOOKUPS = 50
SHOWN = 100
SOON = 60
LATER = 30 * 60
NATIVE = ("anilist", "mal", "kitsu", "anidb")

THERE = "there"
WATCHED = "watched"
DROPPED = "dropped"
EXCLUDED = "excluded"
NO_MATCH = "no_match"
NO_SERVER = "no_server"
REFUSED = "refused"
SETTLING = "settling"
UNREAD = "unread"

SKIPPED = {
    THERE: "already on the server", WATCHED: "already watched", DROPPED: "dropped", EXCLUDED: "on the exclusion list of the server", NO_MATCH: "without a match",
}
HELD = {NO_SERVER: "without a server that is set up", UNREAD: "could not be checked yet"}

_LOCK = threading.Lock()
_TAKING = threading.Lock()


class _Later(Exception):
    pass


@dataclass(frozen=True)
class Account:
    id: str
    provider: str
    instance: str
    label: str
    profile: str
    source: bool
    pairs: tuple[str, ...]
    pair_ids: tuple[str, ...]
    scopes: tuple[str, ...]


def _follows(provider: str) -> bool:
    from cw_platform.orchestrator._pairs_utils import supports_feature

    try:
        ops = load_sync_ops(provider)
    except Exception:
        return False
    return ops is not None and supports_feature(ops, RULE)


def accounts(cfg: Mapping[str, Any]) -> list[Account]:
    from cw_platform.orchestrator._pairs import _feature_list_for_pair, expand_sync_user_pairs

    found: dict[str, dict[str, Any]] = {}
    able: dict[str, bool] = {}
    pairs = [pair for pair in expand_sync_user_pairs(cfg) if coerce_bool(pair.get("enabled", True), True)]
    for index, pair in enumerate(pairs, 1):
        if RULE not in _feature_list_for_pair(pair):
            continue
        ends = [(str(pair.get(side) or "").strip().upper(), normalize_instance_id(pair.get(f"{side}_instance"))) for side in ("source", "target")]
        if not all(name and able.setdefault(name, _follows(name)) for name, _instance in ends):
            continue
        scope = pair_feature_scope(cfg, pair, RULE, index)
        labels = [place_display_label(cfg, name, provider_display_label(name), instance) for name, instance in ends]
        for at, (name, instance) in enumerate(ends):
            if name in LEFT_OUT:
                continue
            row = found.setdefault(f"{name}:{instance}", {"provider": name, "instance": instance, "label": labels[at], "source": False, "pairs": [], "pair_ids": [], "scopes": []})
            row["source"] = row["source"] or at == 0
            arrow = "↔" if str(pair.get("mode") or "").strip().lower() == "two-way" else "→"
            for name_of, value in (("pairs", f" {arrow} ".join(labels)), ("pair_ids", str(pair.get("id") or "")), ("scopes", scope)):
                if value not in row[name_of]:
                    row[name_of].append(value)
    out = []
    for key, row in found.items():
        profile = user_profile_for_instance(cfg, row["provider"], row["instance"])
        lists = {name: tuple(row.pop(name)) for name in ("pairs", "pair_ids", "scopes")}
        out.append(Account(id=key, profile=str((profile or {}).get("id") or ""), **row, **lists))
    return sorted(out, key=lambda account: not account.source)


def clean(raw: Any) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for key, kinds in raw.items() if isinstance(raw, Mapping) else ():
        provider, _, instance = str(key or "").partition(":")
        chosen = [kind for kind in KINDS if isinstance(kinds, (list, tuple)) and kind in kinds]
        if provider.strip() and chosen:
            out[f"{provider.strip().upper()}:{normalize_instance_id(instance)}"] = chosen
    return out


def tracked(cfg: Mapping[str, Any], options: Mapping[str, Any]) -> dict[str, tuple[Account, list[str]]]:
    if not options["enabled"]:
        return {}
    return {account.id: (account, options["accounts"][account.id]) for account in accounts(cfg) if account.id in options["accounts"]}


def _sources(account: Account) -> dict[str, int]:
    return store.states(config_base.CONFIG, account.provider, account.instance, account.scopes)


def _runs(ids: Iterable[str]) -> dict[str, dict[str, Any]]:
    from cw_platform.event_archive import pair_last_runs

    return pair_last_runs(ids)


def signal(cfg: Mapping[str, Any], options: Mapping[str, Any]) -> str:
    following = tracked(cfg, options)
    runs = _runs({pair for account, _kinds in following.values() for pair in account.pair_ids})
    return "|".join(
        f"{key}={','.join(kinds)}:{store.signal(config_base.CONFIG, account.scopes)}:{','.join(str(runs.get(pair, {}).get('finished_at') or 0) for pair in account.pair_ids)}"
        for key, (account, kinds) in following.items()
    )


def _take(following: Mapping[str, tuple[Account, list[str]]], now: int, known: Collection[str] | None = None) -> None:
    with _TAKING:
        _read_lists(following, now, following if known is None else [key for key in following if key in known])


def _read_lists(following: Mapping[str, tuple[Account, list[str]]], now: int, known: Collection[str]) -> None:
    base = config_base.CONFIG
    store.keep(base, known)
    begun = store.started(base)
    for key, (account, kinds) in following.items():
        store.drop(base, key, kinds)
        found = _sources(account)
        if not found:
            continue
        sources = sorted(found.values())
        if key not in begun:
            store.begin(base, key, sources, now)
            continue
        runs = _runs(account.pair_ids)
        if len(found) == len(account.scopes) and len(runs) == len(account.pair_ids) and all(run["status"] == "ok" or RULE in run["done"] for run in runs.values()):
            marker = min(as_int(run["finished_at"]) for run in runs.values())
            if marker > begun[key]:
                store.left(base, key, sources, marker)
        store.take(base, key, sources, kinds, now)


def prepare(cfg: Mapping[str, Any], options: Mapping[str, Any], before: Mapping[str, Any]) -> None:
    _take(tracked(cfg, options), int(time.time()), tracked(cfg, before))


def _servers(cfg: Mapping[str, Any], profile: str, kind: str) -> list[service.Server]:
    servers = service.servers_for(cfg, None, kind)
    mine = profile_instances_map(cfg, profile, request_servers=True) if profile else {}
    if not set(mine) & set(request_server_names()):
        return servers
    return [server for server in servers if profile_allows_instance(mine, server.kind, server.instance)]


class _Judge:
    def __init__(self, cfg: dict[str, Any], following: Mapping[str, tuple[Account, list[str]]]) -> None:
        self.cfg = cfg
        self.following = following
        self.order = {key: at for at, key in enumerate(following)}
        self.known = library.Library(cfg, None)
        self.viewers: dict[str, Viewer] = {}
        self.kept_off: dict[tuple[str, str], set[int] | None] = {}
        self.usable: dict[tuple[str, str], list[service.Server]] = {}
        self.lookups = LOOKUPS
        self.looks = LOOKUPS
        self.silent: set[tuple[str, str]] = set()
        self.faults: Counter[tuple[str, str]] = Counter()
        self.reread: set[tuple[str, str]] = set()
        self.failing = library.failing(cfg)
        self.pending: Counter[str] = Counter()
        self.skipped: Counter[str] = Counter()
        self.held: Counter[str] = Counter()
        self.has_tmdb = bool(str((cfg.get("tmdb") or {}).get("api_key") or "").strip())
        self.tmdb_down = False
        self.mapping: Any = None
        self.wait = 0

    def later(self, seconds: int = LATER) -> None:
        self.wait = min(self.wait or seconds, seconds)

    def profile(self, row: Mapping[str, Any]) -> str:
        return self.following[row["account"]][0].profile

    def viewer(self, profile: str) -> Viewer:
        if profile not in self.viewers:
            self.viewers[profile] = Viewer(self.cfg, profile)
        return self.viewers[profile]

    def _provider(self) -> Any:
        from providers.metadata._meta_TMDB import TmdbProvider

        return TmdbProvider(lambda: self.cfg, lambda _config: None)

    def _tmdb(self, ask: Callable[[Any], Any]) -> Any:
        if self.tmdb_down:
            raise _Later
        try:
            return ask(self._provider())
        except (requests.RequestException, RuntimeError, ValueError) as exc:
            if getattr(getattr(exc, "response", None), "status_code", 0) == 404 or not isinstance(exc, (requests.RequestException, RuntimeError)):
                return None
            self.tmdb_down = True
            raise _Later from None

    def _look_up(self, row: dict[str, Any], *, force: bool) -> bool:
        if not self.has_tmdb:
            return True
        if self.lookups <= 0 and not force:
            return False
        self.lookups -= 1
        found = self._tmdb(lambda provider: provider.find_imdb(row["imdb"], row["kind"])) or {} if row["imdb"] else {}
        if not found and row["kind"] == "show" and row["tvdb"]:
            found = self._tmdb(lambda provider: provider.find_tvdb(str(row["tvdb"]), "show")) or {}
        row["tmdb"] = as_int(found.get("tmdb"))
        row["tvdb"] = row["tvdb"] or as_int(found.get("tvdb")) if row["kind"] == "show" else 0
        return True

    def match(self, row: dict[str, Any], *, force: bool = False) -> bool:
        if row["tmdb"] and row["kind"] in KINDS:
            return True
        if row["ids"]:
            if self.mapping is None:
                from cw_platform.anime_mapping.service import AnimeMappingService

                self.mapping = AnimeMappingService(self.cfg)
            better = self.mapping.enrich_item({"type": row["kind"], "ids": dict(row["ids"]), "title": row["title"]})
            ids = better.get("ids") or {}
            row["kind"] = better["type"] if better.get("type") in KINDS else "show" if row["kind"] == "anime" else row["kind"]
            row["tmdb"], row["imdb"] = as_int(ids.get("tmdb")), str(ids.get("imdb") or "") or row["imdb"]
            row["tvdb"] = as_int(ids.get("tvdb")) if row["kind"] == "show" else 0
        if row["tmdb"] or not (row["imdb"] or row["tvdb"]):
            return True
        try:
            return self._look_up(row, force=force)
        except _Later:
            if row["kind"] == "show" and row["tvdb"]:
                return True
            raise

    def copy(self, row: Mapping[str, Any]) -> bool:
        mine, profile = (self.order[row["account"]], row["item"]), self.profile(row)
        for other in store.same(config_base.CONFIG, row):
            place = other["account"]
            if place not in self.following or (place, other["item"]) == (row["account"], row["item"]) or other["reason"] == store.OFF or self.profile(other) != profile:
                continue
            if other["state"] != store.NEW or other["gone"] or (self.order[place], other["item"]) < mine:
                return True
        return False

    def there(self, row: Mapping[str, Any]) -> bool:
        about = {"type": row["kind"], "ids": {"tmdb": row["tmdb"], "tvdb": row["tvdb"]}}
        if self.known.missing(about):
            return False
        if row["kind"] in self.known.unread:
            self.reread.update(self.known.unread[row["kind"]])
            raise _Later(*self.known.unread[row["kind"]])
        holders = self.known.holders(about)
        return any(read_at >= row["at"] for read_at in holders.values()) or any(self.still_there(place, row) for place in holders)

    def still_there(self, place: tuple[str, str], row: Mapping[str, Any]) -> bool:
        if place in self.silent:
            raise _Later(place)
        if self.looks <= 0:
            self.reread.add(place)
            raise _Later(place)
        server = next((server for server in service.servers_for(self.cfg, None, row["kind"]) if library.place_of(server) == place), None)
        item_id = request_titles.item_id(config_base.CONFIG, place, row["tmdb"], row["tvdb"])
        if server is None or not item_id:
            return False
        self.looks -= 1
        try:
            item = server.client().item(item_id) or {}
        except RequestServerError as exc:
            self.fault(place, exc.code)
            raise _Later(place) from None
        self.faults.pop(place, None)
        if any(row[name] and as_int(item.get(field)) == row[name] for name, field in (("tmdb", "tmdbId"), ("tvdb", "tvdbId"))):
            return True
        library.remember(server, _title(row), {"state": NOT_REQUESTED})
        return False

    def fault(self, place: tuple[str, str], code: str) -> None:
        self.faults[place] += 1
        down = code == "timeout" or code in service.STOP_AT_ONCE
        if not down:
            self.reread.add(place)
        if down or self.faults[place] >= service.STOP_AFTER:
            self.silent.add(place)

    def servers(self, profile: str, kind: str) -> list[service.Server]:
        key = (profile, kind)
        if key not in self.usable:
            self.usable[key] = [server for server in _servers(self.cfg, profile, kind) if not service.setup_needed(server.block)]
        return self.usable[key]

    def server(self, row: Mapping[str, Any], profile: str) -> service.Server | None:
        servers, anime = self.servers(profile, row["kind"]), False
        if len(servers) > 1 and row["tmdb"] and any("anime" in server.uses for server in servers):
            from api.manualAPI import _manual_title_is_anime

            anime = any(row["ids"].get(name) for name in NATIVE) or bool(_manual_title_is_anime(self.cfg, row["kind"], row["tmdb"]))
        return next(iter(service.preselect(servers, anime=anime)), None)

    def find_tvdb(self, row: dict[str, Any]) -> None:
        if row["kind"] != "show" or row["tvdb"] or not row["tmdb"] or not self.has_tmdb:
            return
        found = self._tmdb(lambda provider: provider.get_response(f"https://api.themoviedb.org/3/tv/{row['tmdb']}/external_ids", quiet_404=True).data)
        row["tvdb"] = as_int(found.get("tvdb_id")) if isinstance(found, dict) else 0

    def excluded(self, server: service.Server, row: dict[str, Any]) -> bool:
        place = library.place_of(server)
        if place not in self.kept_off:
            try:
                self.kept_off[place] = server.client().excluded()
            except RequestServerError:
                self.kept_off[place] = None
        numbers = self.kept_off[place]
        if numbers is None:
            raise _Later
        if numbers:
            self.find_tvdb(row)
        return (row["tmdb"] if server.kind == "radarr" else row["tvdb"]) in numbers

    def finished(self, viewer: Viewer, tmdb: int) -> bool:
        seen = sum(season > 0 for season, _episode in viewer.seen(tmdb)) if tmdb else 0
        if not seen or not self.has_tmdb:
            return False
        about = self._tmdb(lambda provider: provider.lookup("show", tmdb).data)
        last = about.get("last_episode_to_air") if isinstance(about, dict) else None
        if not isinstance(last, dict):
            return False
        season, episode = as_int(last.get("season_number")), as_int(last.get("episode_number"))
        before = sum(as_int(row.get("episode_count")) for row in about.get("seasons") or [] if 0 < as_int(row.get("season_number")) < season)
        return 0 < before + episode <= seen

    def known_title(self, row: dict[str, Any]) -> tuple[str, str] | None:
        matched = self.match(row)
        if row["kind"] not in self.following[row["account"]][1]:
            return store.OLD, store.OFF
        if not self.servers(self.profile(row), row["kind"]):
            return store.NEW, NO_SERVER
        if matched and not row["tmdb"] and not (row["kind"] == "show" and row["tvdb"]):
            return store.SKIP, NO_MATCH
        if self.copy(row):
            return store.SKIP, store.COPY
        if not matched:
            return store.NEW, store.READY
        return (store.SKIP, THERE) if self.there(row) else None

    def wanted(self, row: dict[str, Any], viewer: Viewer, status: str, dropped: bool) -> tuple[str, str]:
        if status == DROPPED or dropped:
            return store.SKIP, DROPPED
        if status == "completed" or (viewer.watched({"type": "movie", "tmdb": row["tmdb"]}) if row["kind"] == "movie" else self.finished(viewer, row["tmdb"])):
            return store.SKIP, WATCHED
        server = self.server(row, viewer.profile)
        if server is None:
            return store.NEW, NO_SERVER
        return (store.SKIP, EXCLUDED) if self.excluded(server, row) else (store.NEW, store.READY)

    def _page(self, viewer: Viewer, rows: list[dict[str, Any]]) -> None:
        if not viewer.current("synced"):
            self.later(SOON if viewer.index("synced") is not None else LATER)
            for row in rows:
                row["reason"] = SETTLING
            return
        open_rows: list[dict[str, Any]] = []
        for row in rows:
            try:
                answer = self.known_title(row)
            except _Later as exc:
                answer = store.NEW, UNREAD
                self.pending[row["account"]] += bool(set(exc.args) & self.reread - self.failing)
                self.later()
            if answer is None:
                open_rows.append(row)
            else:
                row["state"], row["reason"] = answer
        media = [{"type": row["kind"], "tmdb": row["tmdb"], "title": row["title"], "ids": {name: row[name] for name in ("tmdb", "tvdb", "imdb") if row[name]}} for row in open_rows]
        statuses, dropped = viewer.statuses(media), viewer.dropped([about for about in media if about["type"] == "show"])
        for row, about, status in zip(open_rows, media, statuses, strict=True):
            try:
                row["state"], row["reason"] = self.wanted(row, viewer, status, about["type"] == "show" and dropped(about))
            except _Later:
                row["reason"] = UNREAD
                self.later()

    def _count(self, rows: Iterable[Mapping[str, Any]]) -> None:
        for row in rows:
            if row["state"] == store.SKIP and row["reason"] in SKIPPED:
                self.skipped[row["reason"]] += 1
            elif row["state"] == store.NEW and row["reason"] in HELD:
                self.held[row["reason"]] += 1

    def report(self, sent: int = 0) -> None:
        if self.skipped:
            done = f"{sent} sent, " if sent else ""
            log(f"Autopilot ({RULE}): {done}{self.skipped.total()} skipped ({_reasons(self.skipped, SKIPPED)})", level="INFO", module="DOWNLOADS")

    def run(self, ask_over: int) -> None:
        for rows in store.fresh(config_base.CONFIG):
            for profile in dict.fromkeys(self.profile(row) for row in rows):
                mine = [row for row in rows if self.profile(row) == profile]
                self._page(self.viewer(profile), mine)
                self._count(mine)
                store.write(config_base.CONFIG, mine, (store.NEW,))
        store.release(config_base.CONFIG, ask_over, self.pending)

    def read_again(self) -> None:
        if self.reread:
            library.refresh(self.cfg, None, force=True, only=self.reread)
            self.later(SOON if self.reread - library.failing(self.cfg) else LATER)


def _reasons(found: Counter[str], words: Mapping[str, str]) -> str:
    return ", ".join(f"{count} {words[reason]}" for reason, count in found.most_common())


def _titles(count: int, new: str = "") -> str:
    return f"{count} {new}title waits" if count == 1 else f"{count} {new}titles wait"


def _title(row: Mapping[str, Any]) -> Title:
    return Title(row["kind"], title=row["title"], year=row["year"], tmdb=row["tmdb"], tvdb=row["tvdb"] if row["kind"] == "show" else 0)


def _media(row: Mapping[str, Any], labels: Iterable[str] = ()) -> dict[str, Any]:
    out = {"type": row["kind"], "tmdb": row["tmdb"], "tvdb": row["tvdb"], "title": row["title"], "year": row["year"], "from": list(labels)}
    return {key: value for key, value in out.items() if value}


def _wanted_by(following: Mapping[str, tuple[Account, list[str]]], rows: Iterable[Mapping[str, Any]]) -> list[Account]:
    return [following[key][0] for key in following if key in {row["account"] for row in rows}]


def _send(cfg: dict[str, Any], judge: _Judge, left: int, now: int) -> int:
    base, following, done, tries, handled = config_base.CONFIG, judge.following, 0, attempts.Attempts(RULE), set()
    for row in store.turns(base, max(1, left) * 4 + SHOWN):
        if (row["account"], row["item"]) in handled or row["account"] not in following:
            continue
        if left <= 0:
            judge.later()
            break
        latest = store.find(base, row["account"], row["item"])
        if latest is None or latest["state"] != store.GO:
            continue
        profile = judge.profile(row)
        try:
            judge.match(row, force=True)
            if not row["tmdb"] and not (row["kind"] == "show" and row["tvdb"]):
                store.write(base, [{**row, "state": store.SKIP, "reason": NO_MATCH}])
                judge.skipped[NO_MATCH] += 1
                continue
            here = judge.there(row)
            if not here:
                judge.find_tvdb(row)
        except _Later:
            judge.later()
            continue
        together = [row, *(other for other in store.same(base, row) if other["account"] in following and other["state"] in store.OPEN and not other["gone"] and (other["account"], other["item"]) != (row["account"], row["item"]))]
        handled.update((other["account"], other["item"]) for other in together)
        if here:
            store.write(base, [{**other, "state": store.SKIP, "reason": THERE} for other in together])
            judge.skipped[THERE] += 1
            continue
        server = judge.server(row, profile)
        if server is None or library.place_of(server) in tries.closed:
            judge.later()
            continue
        title = service.complete_title(_title(row))
        try:
            result = service.request_title(cfg, None, server.kind, server.instance, title)
        except RequestServerError as exc:
            result = Result(FAILED, reason=exc.code, message=exc.message)
        if tries.again(server, result, row["title"]):
            store.postpone(base, together, now)
            judge.later()
            continue
        ok = result.outcome != FAILED
        people = _wanted_by(following, together)
        store.write(base, [{**other, "state": store.DONE if ok else store.FAILED, "reason": "" if ok else result.reason} for other in together])
        if ok:
            library.remember_result(server, title, result)
            for one in dict.fromkeys(account.profile for account in people):
                asks.record(cfg, asks.profile_owner(one), server, title, result, via="autopilot")
        journal.write(base, RULE, library.place_of(server), _media({**row, "tvdb": title.tvdb}, (account.label for account in people)), result.outcome, result.reason, now)
        events.record(
            events.REQUEST, RULE, _media({**row, "tvdb": title.tvdb}), server, ok=ok, reason=result.reason, account=(people[0].provider, people[0].instance),
            people=[profile_label_for_id(cfg, one) for one in dict.fromkeys(account.profile for account in people) if one], accounts=[account.label for account in people], found_at=row["at"],
        )
        log(f"Autopilot ({RULE}): {result.outcome}{f', {result.reason}' if result.reason else ''} ({row['title']}, {server.instance})", level="INFO" if ok else "WARN", module=server.kind.upper())
        left -= 1
        done += ok
    return done


def _say_followed(options: Mapping[str, Any], following: Collection[str]) -> None:
    lost = [key for key in options["accounts"] if key not in following]
    text = "" if options["accounts"] else "no account is chosen, so nothing is downloaded"
    attempts.say_once(RULE, "accounts", f"not followed, no active sync pair with Watchlist on ({', '.join(lost)})" if lost else text)


def run(cfg: dict[str, Any], options: Mapping[str, Any], now: int, left: int) -> tuple[int, int]:
    with _LOCK:
        following = tracked(cfg, options)
        _take(following, now)
        _say_followed(options, following)
        if not following:
            return 0, 0
        judge = _Judge(cfg, following)
        judge.run(options["ask_over"])
        done = _send(cfg, judge, left, now)
        judge.read_again()
        judge.report(done)
        attempts.say_once(RULE, "held", f"{_titles(judge.held.total())} ({_reasons(judge.held, HELD)})" if judge.held else "")
        waiting_now = store.counts(config_base.CONFIG)[store.WAIT]
        attempts.say_once(RULE, "approval", f"{_titles(waiting_now, 'new ')} for approval" if waiting_now else "", "INFO")
        return done, judge.wait


def overview(cfg: Mapping[str, Any], options: Mapping[str, Any]) -> dict[str, Any]:
    chosen = options["accounts"]
    return {
        "accounts": [
            {"id": account.id, "provider": account.provider, "label": account.label, "pairs": list(account.pairs), "ready": bool(_sources(account)), "kinds": chosen.get(account.id, [])}
            for account in accounts(cfg)
        ],
        **(store.counts(config_base.CONFIG) if options["enabled"] else {store.GO: 0, store.WAIT: 0}),
    }


def _shown(following: Mapping[str, tuple[Account, list[str]]], rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    found: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        if row["account"] not in following:
            continue
        key = (row["kind"], row["tmdb"] or row["tvdb"] or row["imdb"] or row["item"])
        entry = found.setdefault(key, {"media": _media(row), "reason": row["reason"], "account": row["account"], "item": row["item"], "from": []})
        entry["from"].append(following[row["account"]][0].label)
    return list(found.values())


def waiting(cfg: Mapping[str, Any], options: Mapping[str, Any]) -> list[dict[str, Any]]:
    return _shown(tracked(cfg, options), store.listed(config_base.CONFIG, store.WAIT, SHOWN * 3))[:SHOWN]


def preview(cfg: dict[str, Any], options: Mapping[str, Any]) -> dict[str, Any]:
    base, following = config_base.CONFIG, tracked(cfg, options)
    if following and _LOCK.acquire(blocking=False):
        try:
            _take(following, int(time.time()))
            judge = _Judge(cfg, following)
            judge.run(options["ask_over"])
            judge.read_again()
            judge.report()
        finally:
            _LOCK.release()
    begun = store.started(base)
    return {
        "steps": _shown(following, store.turns(base, SHOWN)),
        "held": [row for row in _shown(following, store.listed(base, store.NEW, SHOWN)) if row["reason"] in (SETTLING, UNREAD, NO_SERVER)],
        "skipped": _shown(following, [*store.listed(base, store.FAILED, SHOWN), *store.listed(base, store.SKIP, SHOWN)]),
        "accounts": [
            {"label": account.label, "count": store.size(base, list(_sources(account).values())), "started": account.id in begun}
            for account, _kinds in tracked(cfg, {**options, "enabled": True}).values()
        ],
    }


def answer(cfg: Mapping[str, Any], options: Mapping[str, Any], agreed: bool, account: str = "", item: str = "") -> dict[str, Any] | None:
    base, state, reason = config_base.CONFIG, store.GO if agreed else store.SKIP, "" if agreed else REFUSED
    if not item:
        shown = [row["media"].get("title", "") for row in waiting(cfg, options)]
        count = store.answer(base, state, reason)
        return {"title": events.names([*shown, *["…"] * max(0, count - len(shown))]), "count": count} if count else None
    row = store.find(base, account, item)
    if row is None or row["state"] != store.WAIT:
        return None
    rows = [row, *(other for other in store.same(base, row) if other["state"] == store.WAIT and (other["account"], other["item"]) != (account, item))]
    store.write(base, [{**other, "state": state, "reason": reason} for other in rows])
    return {**_media(row), "count": 1}
