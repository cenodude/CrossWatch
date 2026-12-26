# cw_platform/orchestrator/_anime_kinds.py
# CrossWatch - Decides whether an anime title is a film or a series when its ID number is also used by a movie or show
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextvars import ContextVar
from functools import wraps
from typing import Any, ParamSpec, TypeVar

from ..id_map import KIND_SCOPED_ID_KEYS, _norm_type

P = ParamSpec("P")
R = TypeVar("R")

_NUMBER_KEYS = tuple(key for key in KIND_SCOPED_ID_KEYS if key != "tmdb")
_SERVER_KEYS = ("plex", "jellyfin", "emby", "guid")
MERGED_FIELD = "_cw_merged_rows"
_RIVALS: ContextVar[Mapping[str, list[Mapping[str, Any]]]] = ContextVar("anime_rivals", default={})
_TWINS: ContextVar[Mapping[str, Mapping[str, Any]]] = ContextVar("anime_twins", default={})


def with_anime_kinds(func: Callable[P, R]) -> Callable[P, R]:
    @wraps(func)
    def run(*args: P.args, **kwargs: P.kwargs) -> R:
        rivals, twins = _RIVALS.set({}), _TWINS.set({})
        try:
            return func(*args, **kwargs)
        finally:
            _RIVALS.reset(rivals)
            _TWINS.reset(twins)

    return run


def _ids(item: Mapping[str, Any]) -> dict[str, str]:
    raw = item.get("ids")
    if not isinstance(raw, Mapping):
        return {}
    return {str(key).lower(): str(value).strip().lower() for key, value in raw.items() if value not in (None, "")}


def _numbers(item: Mapping[str, Any]) -> set[str]:
    raw = item.get("ids")
    if not isinstance(raw, Mapping):
        return set()
    return {f"{key}:{str(raw[key]).strip().lower()}" for key in _NUMBER_KEYS if raw.get(key) not in (None, "")}


def _own(ids: Mapping[str, str]) -> set[str]:
    return {f"{key}:{value}" for key, value in ids.items() if key not in KIND_SCOPED_ID_KEYS and key not in _SERVER_KEYS}


def _title(item: Mapping[str, Any]) -> str:
    return str(item.get("title") or "").strip().casefold()


def _year(item: Mapping[str, Any]) -> int | None:
    text = str(item.get("year") or "")[:4]
    return int(text) if text.isdigit() and int(text) else None


def split_merged_rows(indexes: Sequence[Any], *known: Mapping[str, Any] | None) -> list[Any]:
    merged = {number for index in indexes for item in index.values() if isinstance(item, Mapping)
              for part in (item.get(MERGED_FIELD) or {}).values() for number in _numbers(part)}
    movies = {number for index in (*indexes, *known) if merged and index for item in index.values()
              if isinstance(item, Mapping) and _norm_type(item.get("type")) == "movie" for number in _numbers(item) & merged}
    if not movies:
        return list(indexes)
    found = []
    for index in indexes:
        rows: dict[str, Any] = {}
        for key, item in index.items():
            parts = item.get(MERGED_FIELD) if isinstance(item, Mapping) else None
            rows.update(parts if parts and any(_numbers(part) & movies for part in parts.values()) else {key: item})
        found.append(rows)
    return found


def learn_anime_kinds(*indexes: Mapping[str, Any] | None) -> None:
    rows = [index for index in indexes if index]
    anime = [(found, item) for index in rows for item in index.values()
             if isinstance(item, Mapping) and _norm_type(item.get("type")) == "anime" and (found := _numbers(item))]
    numbers = set().union(*(found for found, _item in anime))
    rivals: dict[str, list[Mapping[str, Any]]] = {}
    for index in rows if numbers else ():
        for item in index.values():
            kind = _norm_type(item.get("type")) if isinstance(item, Mapping) else ""
            if kind not in ("movie", "show"):
                continue
            for number in _numbers(item) & numbers:
                rival = {"kind": kind, "ids": _ids(item), "title": _title(item), "year": _year(item)}
                known = rivals.setdefault(number, [])
                if rival not in known:
                    known.append(rival)
    movies = {number for number, found in rivals.items() if any(rival["kind"] == "movie" for rival in found)}
    needed = set().union(*(found for found, _item in anime if found & movies))
    twins: dict[str, dict[str, Any]] = {}
    for found, item in anime:
        if not found & needed:
            continue
        ids = _ids(item)
        for name in _own(ids):
            twin = twins.setdefault(name, {"ids": {}, "year": None})
            twin["ids"] = {**ids, **twin["ids"]}
            twin["year"] = twin["year"] or _year(item)
    _RIVALS.set({number: found for number, found in rivals.items() if number in needed})
    _TWINS.set(twins)


def _score(ids: Mapping[str, str], title: str, year: int | None, rival: Mapping[str, Any]) -> tuple[int, ...] | None:
    other = rival["ids"]
    shared = {key for key, value in ids.items() if other.get(key) == value}
    own = len(_own({key: ids[key] for key in shared}))
    same_title = bool(title) and title == rival["title"]
    gap = abs(year - rival["year"]) if year and rival["year"] else None
    if not own and not same_title:
        if any(ids.get(key) and other.get(key) and key not in shared for key in ("imdb", "tmdb")):
            return None
        if rival["kind"] == "movie" and gap is not None and gap > 1:
            return None
    return own, int(same_title), len(shared), int(gap is not None and gap <= 1)


def match_type(item: Mapping[str, Any]) -> str:
    kind = _norm_type(item.get("type"))
    rivals, twins = _RIVALS.get(), _TWINS.get()
    if kind != "anime" or not rivals:
        return kind
    found = [rival for number in _numbers(item) for rival in rivals.get(number, ())]
    if not found:
        return kind
    ids, title, year = _ids(item), _title(item), _year(item)
    for twin in [twins[name] for name in sorted(_own(ids)) if name in twins]:
        ids = {**twin["ids"], **ids}
        year = year or twin["year"]
    best: dict[str, tuple[int, ...] | None] = {}
    for rival in found:
        score = _score(ids, title, year, rival)
        current = best.setdefault(rival["kind"], score)
        if score is not None and (current is None or score > current):
            best[rival["kind"]] = score
    movie, show = best.get("movie"), best.get("show")
    if "movie" in best and movie is None:
        return "show"
    if movie is None:
        return kind
    if "show" not in best:
        return "movie" if movie[0] or movie[1] or movie[2] > 1 else kind
    if show is None or movie > show:
        return "movie"
    return "show" if show > movie else kind
