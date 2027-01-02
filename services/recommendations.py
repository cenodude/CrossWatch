# services/recommendations.py
# CrossWatch - Personal title suggestions from watch history and TMDB
# Copyright (c) 2025-2027 CrossWatch / Cenodude
from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

from services.profile_history_store import CHUNK, IndexStore

KINDS = ("movie", "show")
DAY = 86400
POOL = 400
SEEDS = 30
SEEDS_MIN = 8
BULK_ROWS = 12
REWATCH_GAP = 14 * DAY
TRIED_EPISODES = 2
TRIED_QUIET = 45 * DAY
MEMORY_DAYS = 365.0
MEMORY_FLOOR = 0.35
UNDATED = 0.5
RATING_MEAN = 6.8
RATING_PRIOR = 5
VOTES_MIN = 40
SCORE_MIN = 5.8
SCORE_MEAN = 6.6
SCORE_PRIOR = 150
POPULAR_DAMP = 0.12
GENRE_PULL = 0.9
LANGUAGE_PULL = 0.5
RANK_DECAY = 12.0
PER_SEED = 2
GENRE_SHARE = 0.5
FRESH_DAYS = 180
FRESH_VOTES = 5
FRESH_PRIOR = 6
AGE_STEPS = (14, 30, 60, 120, FRESH_DAYS)
SMOOTH = 3.0
POPULAR_PULL = 1.5
GENRE_LIFT = 0.4
LINK_PULL = 3.0
GROUP_MIN = 5
APPEND = "recommendations"


@dataclass(slots=True)
class Taste:
    kind: str
    tmdb: str
    title: str = ""
    first: int = 0
    last: int = 0
    episodes: int = 0
    rewatched: bool = False
    rating: float | None = None
    dropped: bool = False
    listed: bool = False
    watched: bool = False
    weight: float = 0.0

    @property
    def token(self) -> str:
        return f"{self.kind}:{self.tmdb}"


@dataclass(slots=True)
class Suggestion:
    kind: str
    tmdb: str
    score: float
    row: Mapping[str, Any]
    reasons: list[Taste] = field(default_factory=list)

    @property
    def token(self) -> str:
        return f"{self.kind}:{self.tmdb}"


def _rewatched(row: Mapping[str, Any]) -> bool:
    accounts = row.get("_watches")
    for epochs in accounts.values() if isinstance(accounts, Mapping) else ():
        found = sorted(int(epoch) for epoch in epochs or () if epoch)
        if any(later - earlier >= REWATCH_GAP for earlier, later in zip(found, found[1:])):
            return True
    return False


def _tokens_of(store: IndexStore, positions: Sequence[int]) -> dict[int, str]:
    found: dict[int, str] = {}
    for start in range(0, len(positions), CHUNK):
        part = positions[start:start + CHUNK]
        for pos, token in store.query(f"SELECT pos, token FROM lookup WHERE pos IN ({','.join('?' * len(part))}) ORDER BY id DESC", part):
            if str(token).split(":", 1)[-1].isdigit():
                found[pos] = str(token)
    return found


def known_tokens(store: IndexStore, tokens: Iterable[str]) -> set[str]:
    wanted = list(dict.fromkeys(tokens))
    found: set[str] = set()
    for start in range(0, len(wanted), CHUNK):
        part = wanted[start:start + CHUNK]
        found.update(token for (token,) in store.query(f"SELECT DISTINCT token FROM lookup WHERE token IN ({','.join('?' * len(part))})", part))
    return found


def _watched(store: IndexStore) -> dict[str, Taste]:
    bulk = {hour for (hour,) in store.query("SELECT epoch / 3600 FROM rows GROUP BY epoch / 3600 HAVING COUNT(*) > ?", (BULK_ROWS,))}
    shows = store.query(
        "SELECT MIN(pos), MIN(epoch), MAX(epoch), COUNT(DISTINCT season0 * 100000 + episode0) AS parts FROM rows"
        " WHERE type = 'episode' AND show IS NOT NULL AND season0 > 0 GROUP BY show ORDER BY MAX(epoch) DESC LIMIT ?", (POOL,))
    movies = store.query("SELECT MIN(pos), MIN(epoch), MAX(epoch), 0 FROM rows WHERE type = 'movie' GROUP BY key ORDER BY MAX(epoch) DESC LIMIT ?", (POOL,))
    out: dict[str, Taste] = {}
    for found in (shows, movies):
        tokens = _tokens_of(store, [found_row[0] for found_row in found])
        rows = store.rows(tokens)
        for pos, first, last, parts in found:
            token = tokens.get(pos)
            if not token:
                continue
            kind, _sep, tmdb = token.partition(":")
            row = rows.get(pos) or {}
            taste = out.setdefault(token, Taste(kind, tmdb, str(row.get("title") or ""), watched=True))
            taste.last = max(taste.last, 0 if int(last or 0) // 3600 in bulk else int(last or 0))
            began = 0 if int(first or 0) // 3600 in bulk else int(first or 0)
            taste.first = min(taste.first, began) if taste.first and began else taste.first or began
            taste.episodes = max(taste.episodes, int(parts or 0))
            taste.rewatched = taste.rewatched or _rewatched(row)
    return out


def _rated(store: IndexStore) -> tuple[dict[str, float], float, float]:
    values: dict[str, tuple[bool, float]] = {}
    for token, whole, rating in store.query(
        "SELECT l.token, r.type IN ('movie', 'show', 'anime') AS whole, AVG(r.rating) FROM rows r JOIN lookup l ON l.pos = r.pos"
        " WHERE r.rating > 0 GROUP BY l.token, whole ORDER BY whole"):
        values[str(token)] = (bool(whole), float(rating))
    count, total, squares = store.query("SELECT COUNT(*), TOTAL(rating), TOTAL(rating * rating) FROM rows WHERE rating > 0")[0]
    mean = (total + RATING_MEAN * RATING_PRIOR) / (count + RATING_PRIOR)
    spread = math.sqrt(max(0.0, squares / count - (total / count) ** 2)) if count else 1.0
    return {token: rating for token, (_whole, rating) in values.items()}, mean, min(2.5, max(1.0, spread))


def weigh(taste: Taste, now: float, mean: float = RATING_MEAN, spread: float = 1.0) -> float:
    if taste.dropped:
        return -1.5
    if taste.listed and not taste.last and not taste.episodes:
        return 0.3
    age = max(0.0, now - taste.last) if taste.last else None
    if taste.kind == "show" and 0 < taste.episodes <= TRIED_EPISODES and taste.rating is None:
        return -0.3 if age is None or age > TRIED_QUIET else 0.3
    base = min(1.6, 0.5 + 0.35 * math.log(max(1, taste.episodes))) if taste.kind == "show" else 1.0
    if taste.rewatched:
        base += 0.6
    if taste.rating is not None:
        base += 0.9 * max(-2.5, min(2.5, (taste.rating - mean) / spread))
    memory = UNDATED if age is None else MEMORY_FLOOR + (1 - MEMORY_FLOOR) * math.exp(-age / DAY / MEMORY_DAYS)
    return base * memory


def tastes(synced: IndexStore, now: float, *, ratings: IndexStore | None = None, watchlist: IndexStore | None = None,
           dropped: Collection[str] = ()) -> list[Taste]:
    found = _watched(synced)
    rated, mean, spread = _rated(ratings) if ratings is not None else ({}, RATING_MEAN, 1.0)
    for token, rating in rated.items():
        kind, _sep, tmdb = token.partition(":")
        if tmdb.isdigit():
            taste = found.setdefault(token, Taste(kind, tmdb))
            taste.rating, taste.watched = rating, True
    if watchlist is not None:
        listed = [pos for (pos,) in watchlist.query("SELECT pos FROM rows ORDER BY epoch DESC LIMIT ?", (POOL,))]
        for token in _tokens_of(watchlist, listed).values():
            kind, _sep, tmdb = token.partition(":")
            found.setdefault(token, Taste(kind, tmdb)).listed = True
    for token in dropped:
        if token in found:
            found[token].dropped = True
    for taste in found.values():
        taste.weight = weigh(taste, now, mean, spread)
    return sorted(found.values(), key=lambda taste: (-taste.weight, -taste.last, taste.token))


def pick_seeds(found: Sequence[Taste], limit: int = SEEDS) -> list[Taste]:
    liked = {kind: [taste for taste in found if taste.kind == kind and taste.weight > 0] for kind in KINDS}
    total = sum(len(rows) for rows in liked.values())
    if total <= limit:
        return [taste for kind in KINDS for taste in liked[kind]]
    room = {kind: min(len(liked[kind]), max(SEEDS_MIN, round(limit * len(liked[kind]) / total))) for kind in KINDS}
    large = max(KINDS, key=lambda kind: room[kind])
    room[large] = min(room[large], limit - sum(room[kind] for kind in KINDS if kind != large))
    return [taste for kind in KINDS for taste in liked[kind][:room[kind]]]


def _quality(row: Mapping[str, Any], minimum: int = VOTES_MIN) -> float | None:
    votes, score = int(row.get("vote_count") or 0), float(row.get("vote_average") or 0)
    if votes < minimum:
        return None
    weighted = (votes * score + SCORE_PRIOR * SCORE_MEAN) / (votes + SCORE_PRIOR)
    return weighted if weighted >= SCORE_MIN else None


def _related(details: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    block = details.get("recommendations")
    rows = block.get("results") if isinstance(block, Mapping) else None
    return [row for row in rows or [] if isinstance(row, Mapping) and row.get("id") and not row.get("adult")]


def _genres(row: Mapping[str, Any]) -> list[int]:
    listed = row.get("genre_ids")
    return [int(genre) for genre in listed or []] if listed is not None else [int(genre["id"]) for genre in row.get("genres") or [] if genre.get("id")]


def _language(row: Mapping[str, Any]) -> str:
    return str(row.get("original_language") or "")


def _age(row: Mapping[str, Any], when: float) -> int | None:
    try:
        released = date.fromisoformat(str(row.get("release_date") or row.get("first_air_date") or "")[:10])
    except ValueError:
        return None
    return (datetime.fromtimestamp(when, timezone.utc).date() - released).days


def _released(row: Mapping[str, Any], now: float) -> bool:
    days = _age(row, now)
    return days is not None and 0 <= days <= FRESH_DAYS


def _step(days: int) -> int:
    return next((place for place, limit in enumerate(AGE_STEPS) if days <= limit), len(AGE_STEPS))


@dataclass(slots=True)
class Profile:
    total: float = 0.0
    genres: dict[int, float] = field(default_factory=dict)
    languages: dict[str, float] = field(default_factory=dict)
    ages: Counter[int] = field(default_factory=Counter)
    dated: int = 0
    links: dict[str, dict[str, float]] = field(default_factory=lambda: defaultdict(dict))
    rows: dict[str, Mapping[str, Any]] = field(default_factory=dict)

    def add(self, seed: Taste, data: Mapping[str, Any]) -> None:
        self.total += seed.weight
        for genre in set(_genres(data)):
            self.genres[genre] = self.genres.get(genre, 0.0) + seed.weight
        language = _language(data)
        self.languages[language] = self.languages.get(language, 0.0) + seed.weight
        age = _age(data, seed.first) if seed.first else None
        if age is not None:
            self.ages[_step(age)] += 1
            self.dated += 1
        for place, row in enumerate(_related(data)):
            token = f"{seed.kind}:{row['id']}"
            self.rows.setdefault(token, row)
            self.links[token][seed.token] = seed.weight / (1 + place / RANK_DECAY)

    def fresh_share(self) -> float:
        recent = sum(self.ages[step] for step in range(len(AGE_STEPS)))
        return (recent + FRESH_PRIOR / 2) / (self.dated + FRESH_PRIOR)


def profiles(found: Sequence[Taste], details: Callable[[Taste], Mapping[str, Any] | None]) -> dict[str, Profile]:
    out = {kind: Profile() for kind in KINDS}
    for seed in pick_seeds(found):
        data = details(seed)
        if data:
            out[seed.kind].add(seed, data)
    return out


def _lift(liked: float, total: float, usual: float) -> float:
    return math.log((liked + SMOOTH * usual) / (total + SMOOTH) / usual)


def _rank_fresh(profile: Profile, pool: Mapping[str, Mapping[str, Any]], now: float) -> list[tuple[float, str]]:
    count = len(pool) or 1
    genres = Counter(genre for row in pool.values() for genre in set(_genres(row)))
    languages = Counter(_language(row) for row in pool.values())
    steps = {token: _step(_age(row, now) or 0) for token, row in pool.items()}
    crowded = Counter(steps.values())
    gains: dict[int, tuple[float, float]] = {}
    for genre, seen in genres.items():
        usual = min(0.98, seen / count)
        share = min(0.98, (profile.genres.get(genre, 0.0) + SMOOTH * usual) / (profile.total + SMOOTH))
        gains[genre] = math.log(share / usual), math.log((1 - share) / (1 - usual))
    without = sum(gain[1] for gain in gains.values())
    watched = sum(profile.ages[step] for step in range(len(AGE_STEPS)))
    out = []
    for token, row in pool.items():
        score = POPULAR_PULL * math.log(int(row.get("vote_count") or 0) + 5)
        score += GENRE_LIFT * (without + sum(gains[genre][0] - gains[genre][1] for genre in set(_genres(row))))
        score += _lift(profile.languages.get(_language(row), 0.0), profile.total, languages[_language(row)] / count)
        score += _lift(profile.ages[steps[token]], watched, crowded[steps[token]] / count)
        score += math.log1p(LINK_PULL * sum(profile.links.get(token, {}).values()))
        out.append((score, token))
    return sorted(out, key=lambda entry: (-entry[0], entry[1]))


def _rank_linked(profile: Profile, pool: Mapping[str, Mapping[str, Any]]) -> list[tuple[float, str]]:
    spoken = max(profile.languages.values(), default=0) or 1
    out = []
    for token, row in pool.items():
        score = sum(profile.links[token].values()) * (1 - GENRE_PULL / 2 + GENRE_PULL * _affinity(profile.genres, _genres(row)))
        score *= 1 - LANGUAGE_PULL + LANGUAGE_PULL * profile.languages.get(_language(row), 0.0) / spoken
        score *= ((_quality(row) or SCORE_MEAN) / SCORE_MEAN) ** 2 / max(1, int(row.get("vote_count") or 1)) ** POPULAR_DAMP
        out.append((score, token))
    return sorted(out, key=lambda entry: (-entry[0], entry[1]))


def suggest(found: Sequence[Taste], details: Callable[[Taste], Mapping[str, Any] | None], fresh: Mapping[str, Iterable[Mapping[str, Any]]], now: float, *,
            limit: int = 40, known: Callable[[list[str]], Collection[str]] = lambda tokens: (), hidden: Collection[str] = ()) -> dict[str, dict[str, Any]]:
    seeds = {taste.token: taste for taste in found}
    learned = profiles(found, details)
    out: dict[str, dict[str, Any]] = {}
    for kind in KINDS:
        profile = learned[kind]
        new = {f"{kind}:{row['id']}": row for row in fresh.get(kind) or () if row.get("id") and not row.get("adult")
               and _released(row, now) and _quality(row, FRESH_VOTES) is not None}
        old = {token: row for token, row in profile.rows.items() if (_age(row, now) or 0) > FRESH_DAYS and _quality(row) is not None}
        skip = set(seeds) | set(hidden)
        skip |= set(known([token for token in (*new, *old) if token not in skip]))

        def build(ranked: list[tuple[float, str]], rows: Mapping[str, Mapping[str, Any]], owner: Profile = profile) -> list[Suggestion]:
            return _spread([Suggestion(kind, token.partition(":")[2], score, rows[token], [
                seeds[seed] for seed in sorted(owner.links.get(token, {}), key=lambda seed: -owner.links[token][seed])[:3]]) for score, token in ranked], limit)

        new = {token: row for token, row in new.items() if token not in skip}
        old = {token: row for token, row in old.items() if token not in skip}
        linked = _rank_linked(profile, old)
        out[kind] = {"new": build(_rank_fresh(profile, new, now), new), "linked": build(linked, old), "groups": _groups(profile, seeds, linked, old), "fresh_share": profile.fresh_share()}
    return out


def _groups(profile: Profile, seeds: Mapping[str, Taste], ranked: Sequence[tuple[float, str]], rows: Mapping[str, Mapping[str, Any]]) -> list[tuple[Taste, list[Suggestion]]]:
    found: dict[str, list[Suggestion]] = defaultdict(list)
    for score, token in ranked:
        kind, _sep, tmdb = token.partition(":")
        for seed in profile.links[token]:
            found[seed].append(Suggestion(kind, tmdb, score, rows[token], [seeds[seed]]))
    return sorted(((seeds[seed], items) for seed, items in found.items() if seeds[seed].watched and len(items) >= GROUP_MIN), key=lambda entry: -entry[0].weight)


def blend(first: Sequence[Any], second: Sequence[Any], share: float, limit: int) -> list[Any]:
    out: list[Any] = []
    left, right = 0, 0
    while len(out) < limit and (left < len(first) or right < len(second)):
        if right >= len(second) or (left < len(first) and left < share * (len(out) + 1)):
            out.append(first[left])
            left += 1
        else:
            out.append(second[right])
            right += 1
    return out


def _affinity(liked: Mapping[int, float], listed: Sequence[int]) -> float:
    top = max(liked.values(), default=0)
    if top <= 0 or not listed:
        return 0.5
    return sum(max(0.0, liked.get(genre, 0.0)) / top for genre in listed[:4]) / len(listed[:4])


def _seed(item: Suggestion) -> str:
    return item.reasons[0].token if item.reasons else ""


def _spread(ranked: Sequence[Suggestion], limit: int) -> list[Suggestion]:
    left, out = list(ranked), []
    window = 20
    while left and len(out) < limit:
        recent = out[-(len(out) % window):] if len(out) % window else []
        seeds = Counter(_seed(item) for item in recent if item.reasons)
        first = Counter(_genres(item.row)[0] for item in recent if _genres(item.row))
        pick = next((item for item in left if (not item.reasons or seeds[_seed(item)] < PER_SEED)
                     and (not _genres(item.row) or first[_genres(item.row)[0]] < window * GENRE_SHARE)), left[0])
        left.remove(pick)
        out.append(pick)
    return out


__all__ = ["Suggestion", "Taste", "blend", "known_tokens", "pick_seeds", "suggest", "tastes", "weigh"]
