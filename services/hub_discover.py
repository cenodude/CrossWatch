# services/hub_discover.py
# CrossWatch - Hub Discover lists from TMDB and personal suggestions
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any

import requests
from requests.adapters import HTTPAdapter

from cw_platform.metadata_cache import configured_metadata_locale
from services import recommendations as rec
from services.profile_history_store import IndexStore

SCHEMA = 1
API = "https://api.themoviedb.org/3/"
WORKERS = 4
FRESH_PAGES = 5
LIST_MAX = 20
NEW_MAX = 24
GROUPS = 5
GROUP_POOL = 15
GROUP_MAX = 12
SOON_DAYS = 120
DETAIL_AGE = 30 * 86400.0
SHARE = (0.25, 0.75)
TALK = "10763,10767"
ROOTS = {"movie": "movie", "show": "tv"}
DATES = {"movie": "primary_release_date", "show": "first_air_date"}
Rows = dict[str, list[dict[str, Any]]]


class Feed:
    def __init__(self, cfg: Mapping[str, Any], today: date) -> None:
        from providers.metadata._meta_TMDB import TmdbProvider

        self.today = today
        self.week = today - timedelta(days=today.weekday())
        self.language = configured_metadata_locale(cfg)
        self.client = TmdbProvider(lambda: dict(cfg), lambda _: None)
        self.session = requests.Session()
        self.session.mount("https://", HTTPAdapter(pool_maxsize=WORKERS))

    def __enter__(self) -> Feed:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.session.close()

    def read(self, path: str, params: Mapping[str, Any] | None = None, max_age: float | None = None) -> tuple[Any, float]:
        try:
            found = self.client.get_response(API + path, {"language": self.language, **(params or {})}, quiet_404=True, timeout=8, max_age=max_age, max_retries=1, request=self.session.get, copy=False)
        except Exception:
            return {}, 0.0
        return found.data, found.fetched_at

    def read_all(self, jobs: Sequence[tuple[str, Mapping[str, Any]] | tuple[str, Mapping[str, Any], float]]) -> list[tuple[Any, float]]:
        with ThreadPoolExecutor(min(WORKERS, len(jobs) or 1)) as pool:
            return list(pool.map(lambda job: self.read(*job), jobs))

    def between(self, kind: str, first: int, last: int, **more: Any) -> tuple[str, dict[str, Any]]:
        field = DATES[kind]
        window = {f"{field}.gte": (self.week + timedelta(days=first)).isoformat(), f"{field}.lte": (self.week + timedelta(days=last)).isoformat()}
        return f"discover/{ROOTS[kind]}", {**window, "sort_by": "popularity.desc", **({"without_genres": TALK} if kind == "show" else {}), **more}

    def fresh(self) -> tuple[Rows, str]:
        jobs = []
        for kind in rec.KINDS:
            path, params = self.between(kind, -rec.FRESH_DAYS, 7)
            jobs += [(path, {**params, "page": page}) for page in range(1, FRESH_PAGES + 1)]
        found = self.read_all(jobs)
        parts = {kind: found[place * FRESH_PAGES:(place + 1) * FRESH_PAGES] for place, kind in enumerate(rec.KINDS)}
        return {kind: [row for data, _at in pages for row in _results(data)] for kind, pages in parts.items()}, repr([at for _data, at in found])

    def genres(self) -> dict[int, str]:
        found = self.read_all([(f"genre/{root}/list", {}) for root in ROOTS.values()])
        return {int(row["id"]): str(row["name"]) for data, _at in found for row in (data or {}).get("genres") or [] if row.get("id") and row.get("name")}


def _results(data: Any) -> list[dict[str, Any]]:
    rows = data.get("results") if isinstance(data, Mapping) else None
    return [row for row in rows or [] if isinstance(row, dict) and row.get("id") and row.get("poster_path") and not row.get("adult")]


def _day(row: Mapping[str, Any]) -> str:
    return str(row.get("release_date") or row.get("first_air_date") or "")[:10]


def _short(text: Any, size: int = 320) -> str:
    clean = " ".join(str(text or "").split())
    return clean if len(clean) <= size else clean[:size].rsplit(" ", 1)[0].rstrip(" ,.;:") + "…"


def card(kind: str, row: Mapping[str, Any], names: Mapping[int, str]) -> dict[str, Any]:
    day = _day(row)
    return {
        "type": kind, "tmdb": str(row["id"]), "title": str(row.get("title") or row.get("name") or ""), "year": int(day[:4]) if day[:4].isdigit() else None,
        "date": day, "overview": _short(row.get("overview")), "score": round(float(row.get("vote_average") or 0), 1), "votes": int(row.get("vote_count") or 0),
        "genres": [names[genre] for genre in row.get("genre_ids") or [] if genre in names][:3], "backdrop": bool(row.get("backdrop_path")),
    }


def token(item: Mapping[str, Any]) -> str:
    return f"{item['type']}:{item['tmdb']}"


def lists(feed: Feed, hidden: Collection[str] = (), watched: Callable[[list[str]], Collection[str]] = lambda tokens: ()) -> dict[str, list[dict[str, Any]]]:
    jobs: dict[tuple[str, str], tuple[str, Mapping[str, Any]]] = {}
    for kind, root in ROOTS.items():
        jobs["trending", kind] = f"trending/{root}/week", {}
        jobs["popular", kind] = feed.between(kind, -365 * 60, -rec.FRESH_DAYS, **{"vote_count.gte": 300})
        jobs["popular2", kind] = f"discover/{root}", {**jobs["popular", kind][1], "page": 2}
        jobs["soon", kind] = feed.between(kind, 0, SOON_DAYS)
    found = {key: _results(data) for key, (data, _at) in zip(jobs, feed.read_all(list(jobs.values())))}
    names = feed.genres()
    skip = set(hidden)

    def cards(name: str, kind: str) -> list[dict[str, Any]]:
        out = (card(kind, row, names) for row in found[name, kind])
        return [item for item in out if item["title"] and token(item) not in skip]

    out: dict[str, list[dict[str, Any]]] = {}
    trending = {kind: cards("trending", kind)[:LIST_MAX] for kind in rec.KINDS}
    out["trending"] = [item for pair in _zip(*trending.values()) for item in pair]
    popular = {kind: [*cards("popular", kind), *cards("popular2", kind)] for kind in rec.KINDS}
    seen = {token(item) for item in out["trending"]}
    seen |= set(watched([token(item) for rows in popular.values() for item in rows]))
    out["popular"] = [item for pair in _zip(*([item for item in popular[kind] if token(item) not in seen][:LIST_MAX] for kind in rec.KINDS)) for item in pair]
    today = feed.today.isoformat()
    soon = [item for kind in rec.KINDS for item in [item for item in cards("soon", kind) if item["date"] > today][:LIST_MAX]]
    out["soon"] = sorted(soon, key=lambda item: (item["date"], item["title"]))
    return out


def _zip(*rows: Sequence[dict[str, Any]]) -> Iterable[list[dict[str, Any]]]:
    for place in range(max(map(len, rows), default=0)):
        yield [row[place] for row in rows if place < len(row)]


def _seed(taste: rec.Taste) -> dict[str, Any]:
    return {"type": taste.kind, "tmdb": taste.tmdb, "title": taste.title}


def _pick_groups(found: list[tuple[rec.Taste, list[rec.Suggestion]]], day: int) -> list[tuple[rec.Taste, list[rec.Suggestion]]]:
    pool = sorted(found, key=lambda entry: -entry[0].weight)[:GROUP_POOL]
    if not pool:
        return []
    latest = max(pool, key=lambda entry: entry[0].last)
    rest = [entry for entry in pool if entry is not latest]
    start = day * (GROUPS - 1) % len(rest) if len(rest) > GROUPS - 1 else 0
    chosen, seen = [], set()
    for taste, items in [latest, *rest[start:], *rest[:start]]:
        items = [item for item in items if item.token not in seen][:GROUP_MAX]
        if len(items) < rec.GROUP_MIN:
            continue
        seen.update(item.token for item in items)
        chosen.append((taste, items))
        if len(chosen) == GROUPS:
            break
    return chosen


def picks(feed: Feed, fresh: Rows, found: list[rec.Taste], now: float, *, known: Callable[[list[str]], Collection[str]], hidden: Collection[str]) -> dict[str, Any]:
    wanted = rec.pick_seeds(found)
    answers = feed.read_all([(f"{ROOTS[seed.kind]}/{seed.tmdb}", {"append_to_response": rec.APPEND}, DETAIL_AGE) for seed in wanted])
    details = {seed.token: data for seed, (data, _at) in zip(wanted, answers) if isinstance(data, Mapping) and data}
    for seed in wanted:
        data = details.get(seed.token) or {}
        seed.title = str(data.get("title") or data.get("name") or seed.title)
    result = rec.suggest(found, lambda seed: details.get(seed.token), fresh, now, limit=LIST_MAX, known=known, hidden=hidden)
    names = feed.genres()
    liked = {kind: sum(seed.weight for seed in found if seed.kind == kind and seed.weight > 0) for kind in rec.KINDS}
    share = liked["movie"] / sum(liked.values()) if sum(liked.values()) else 0.5
    new = []
    for item in rec.blend(result["movie"]["new"], result["show"]["new"], max(SHARE[0], min(SHARE[1], share)), LIST_MAX * 2):
        reason = next((seed for seed in item.reasons if seed.watched and seed.title), None)
        new.append({**card(item.kind, item.row, names), **({"because": _seed(reason)} if reason else {})})
    groups = _pick_groups([entry for kind in rec.KINDS for entry in result[kind]["groups"] if entry[0].title], feed.today.toordinal())
    return {
        "personal": bool(details), "new": new,
        "linked": [{"seed": _seed(seed), "items": [card(item.kind, item.row, names) for item in items]} for seed, items in groups],
    }


def without(body: Mapping[str, Any], gone: Collection[str]) -> dict[str, Any]:
    left = [{**group, "items": [item for item in group["items"] if token(item) not in gone]} for group in body.get("linked") or []]
    return {**body, "new": [item for item in body.get("new") or [] if token(item) not in gone], "linked": [group for group in left if group["items"]]}


def tokens(body: Mapping[str, Any]) -> list[str]:
    return [token(item) for item in (*(body.get("new") or []), *(item for group in body.get("linked") or [] for item in group["items"]))]


def titles(store: IndexStore | None) -> bool:
    return store is not None and bool(store.query("SELECT 1 FROM rows WHERE type IN ('movie', 'episode') LIMIT 1"))


def today() -> date:
    return datetime.now(timezone.utc).date()
