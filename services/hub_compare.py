# /services/hub_compare.py
# CrossWatch - Title by title comparison of accounts in the Hub
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import logging
import pickle
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from itertools import combinations
from typing import Any

from cw_platform.collection_media import RESOLUTIONS
from services import dashboard_widgets as dw
from services import profile_history as history
from services import profile_history_store as pstore

_LOG = logging.getLogger("crosswatch.hub_compare")
SOURCES = {"history": "synced", "ratings": "ratings", "watchlist": "watchlist", "collection": "collection"}
KINDS = ("fewer", "plays", "date", "score", "quality", "missing")
SOURCE_KINDS = {
    "history": ("fewer", "plays", "date", "missing"),
    "ratings": ("score", "missing"),
    "watchlist": ("missing",),
    "collection": ("fewer", "quality", "missing"),
}
TYPES = {
    "history": ("movie", "show", "anime"),
    "ratings": ("movie", "show", "season", "episode"),
    "watchlist": ("movie", "show", "anime"),
    "collection": ("movie", "show"),
}
SORTS = ("difference", "recent", "title", "year")
TOLERANCE = {"day": 1, "week": 7, "month": 31}
SAME = "same"
ONLY = "only"
GROUPS = ("fewer", "date", "score", "quality", "missing", ONLY, SAME)
SCHEMA = "compare-2"
PAGE_MAX = 120
MATCH_MAX = 8
ROWS_MAX = 1000
DEFAULT_COLUMNS = 4
UNFIT = "x"
QUIET = "q"
REVIEWED = "r"
WHOLE = "w"
_ABSENT = (None, UNFIT, QUIET, REVIEWED)
_BIT = {kind: 1 << index for index, kind in enumerate(KINDS)}
_FILTER = {**_BIT, "fewer": _BIT["fewer"] | _BIT["plays"]}
_RANK = {name: index for index, name in enumerate(GROUPS)}
_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "anilist", "mal", "kitsu", "anidb")
_CLUSTER_SECONDS = 86400
_ITEM_DROP = frozenset({"id", "sources", "source", "targets", "aliases", "watch_epochs", "watch_count", "method", "event", "rating"})
_RESOLUTIONS = ("", *reversed(RESOLUTIONS))
_COLUMNS = ("key", "type", "anime", "title_sort", "year", "epoch", "shape", "search")
_TABLES = (
    "CREATE TABLE meta (name TEXT PRIMARY KEY, value BLOB)",
    "CREATE TABLE rows (pos INTEGER PRIMARY KEY, key TEXT, type TEXT, anime INTEGER, title_sort TEXT, year INTEGER,"
    " epoch INTEGER, shape INTEGER, search TEXT, data BLOB)",
    "CREATE TABLE lookup (id INTEGER PRIMARY KEY, token TEXT, pos INTEGER)",
    "CREATE INDEX rows_key ON rows(key)",
    "CREATE INDEX lookup_token ON lookup(token)",
)
_BUILD_LOCK = threading.Lock()
Endpoint = tuple[str, str]


def endpoint_ref(endpoint: Sequence[str]) -> str:
    return f"{endpoint[0]}:{endpoint[1]}"


def parse_ref(value: Any) -> Endpoint | None:
    provider, _sep, instance = str(value or "").strip().partition(":")
    return (provider.strip().upper(), instance.strip() or "default") if provider.strip() else None


def _scalar(ids: Any) -> dict[str, str]:
    if not isinstance(ids, Mapping):
        return {}
    return {key: str(ids[key]).strip().lower() for key in _ID_KEYS
            if ids.get(key) not in (None, "", 0, False) and not isinstance(ids[key], (Mapping, list))}


def title_tokens(kind: str, ids: Any, title: Any = "", year: Any = None, season: Any = None, episode: Any = None) -> list[str]:
    name = kind if kind in {"movie", "season", "episode"} else "show"
    part = f"@{season}" if name == "season" else f"@{season}x{episode}" if name == "episode" else ""
    found = [f"{name}:{key}:{value}{part}" for key, value in _scalar(ids).items()]
    if found:
        return found
    text = dw._norm_text(title)
    return [f"{name}:title:{text}:{dw._as_int(year) or ''}{part}"] if text else []


def _history_units(index: Mapping[str, Any], endpoints: list[Endpoint], source: str) -> Iterator[dict[str, Any]]:
    grouped = source == "history"
    for row in history.iter_rows(index):
        present = row.get("_endpoints") or ()
        skip = row.get("_skip") or ()
        quiet = row.get("_quiet") or ()
        ratings = row.get("_ratings") or {}
        watches = row.get("_watches")
        epoch = dw._as_int(row.get("sort_epoch")) or 0
        once = (epoch,)
        values: list[Any] = []
        for endpoint in endpoints:
            if endpoint in present:
                if source == "ratings":
                    values.append(ratings.get(endpoint, row.get("rating")))
                elif source == "watchlist":
                    values.append(())
                else:
                    values.append(tuple(sorted(watches.get(endpoint, ()))) if watches else once)
            elif endpoint in quiet:
                values.append(QUIET)
            else:
                values.append(UNFIT if endpoint in skip else None)
        kind = row["_type"]
        show = grouped and kind in {"episode", "season", "show"}
        raw_ids = row.get("ids")
        ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
        own = ids if kind not in {"episode", "season"} else ids.get("show_ids")
        yield {
            "group": str(row.get("_show") or "") if show else "",
            "whole": show and kind != "episode",
            "kind": "show" if show else kind,
            "anime": history._is_anime(row),
            "season": dw._as_int(row.get("season")) if kind != "show" else None,
            "episode": dw._as_int(row.get("episode")) if kind == "episode" else None,
            "key": str(row.get("key") or ""),
            "epoch": epoch,
            "ids": own,
            "values": values,
            "row": row,
        }


def _collection_quality(source: Mapping[str, Any]) -> Any:
    quality = source.get("quality")
    if not isinstance(quality, Mapping):
        return ()
    resolution = str(quality.get("resolution") or "") or ("uhd_4k" if quality.get("format") == "4k_bluray" else "")
    return f"={resolution}/{quality.get('hdr') or ''}/{quality.get('format') or ''}"


def _collection_units(rows: Iterable[Mapping[str, Any]], endpoints: list[Endpoint]) -> Iterator[dict[str, Any]]:
    for row in rows:
        kind = str(row.get("type") or "movie")
        held: dict[Endpoint, Any] = {}
        epoch = 0
        for source in row.get("collection_sources") or ():
            endpoint = (str(source.get("provider") or "").upper(), str(source.get("instance") or "default"))
            quality = _collection_quality(source)
            if endpoint not in held or _quality_rank(quality) > _quality_rank(held[endpoint]):
                held[endpoint] = quality
            epoch = max(epoch, history_epoch(source.get("collected_at")))
        ids: Any = row.get("ids") if isinstance(row.get("ids"), Mapping) else {}
        shows = row.get("show_ids") if isinstance(row.get("show_ids"), Mapping) else {}
        if kind in {"season", "episode"} and not shows:
            shows = {name: ids.get(f"{name}_show") for name in ("tmdb", "imdb", "tvdb") if ids.get(f"{name}_show")}
        yield {
            "group": "show" if kind != "movie" else "",
            "whole": kind in {"show", "season"},
            "kind": "movie" if kind == "movie" else "show",
            "anime": False,
            "season": dw._as_int(row.get("season") if row.get("season") is not None else row.get("season_number")) if kind != "show" else None,
            "episode": dw._as_int(row.get("episode") if row.get("episode") is not None else row.get("episode_number")) if kind == "episode" else None,
            "key": str(row.get("key") or ""),
            "epoch": epoch,
            "ids": shows if kind in {"season", "episode"} else ids,
            "values": [held.get(endpoint) for endpoint in endpoints],
            "row": row,
        }


def history_epoch(value: Any) -> int:
    if isinstance(value, (int, float)) or str(value or "").strip().isdigit():
        number = int(float(value))
        return number // 1000 if number > 100_000_000_000 else number
    return dw._iso_epoch(value) if value else 0


def _quality_rank(value: Any) -> int:
    if not isinstance(value, str) or not value.startswith("="):
        return -1
    resolution = value[1:].split("/")[0]
    return _RESOLUTIONS.index(resolution) if resolution in _RESOLUTIONS else 0


def _quality_parts(values: Iterable[Any]) -> list[list[str]]:
    return [value[1:].split("/")[:2] for value in values if isinstance(value, str) and value.startswith("=")]


def _group_collection_shows(units: list[dict[str, Any]]) -> None:
    parent: dict[str, str] = {}

    def find(token: str) -> str:
        while parent[token] != token:
            parent[token] = parent[parent[token]]
            token = parent[token]
        return token

    for unit in units:
        if not unit["group"]:
            continue
        row = unit["row"]
        name = row.get("series_title") or row.get("show_title") or (row.get("title") if row.get("type") == "show" else "")
        tokens = title_tokens("show", unit["ids"], name) or [f"show:key:{unit['key']}"]
        for token in tokens:
            parent.setdefault(token, token)
        for token in tokens[1:]:
            left, right = find(tokens[0]), find(token)
            if left != right:
                parent[right] = left
        unit["group"] = tokens[0]
    for unit in units:
        if unit["group"]:
            unit["group"] = find(unit["group"])


def _present(value: Any) -> bool:
    return value not in _ABSENT


def _whole_overlay(units: list[dict[str, Any]], wholes: list[dict[str, Any]], size: int) -> list[dict[str, Any]]:
    if not units:
        seasons = [unit for unit in wholes if unit["season"] is not None]
        base = seasons or wholes[:1]
        rest = [unit for unit in wholes if unit not in base] if seasons else wholes[1:]
        units = [{**unit, "values": list(unit["values"])} for unit in base]
        wholes = rest
    if not wholes:
        return units
    detailed = {position for unit in units for position in range(size) if _present(unit["values"][position])}
    for whole in wholes:
        for position in range(size):
            if position in detailed or not _present(whole["values"][position]):
                continue
            for unit in units:
                if (whole["season"] is None or whole["season"] == unit["season"]) and not _present(unit["values"][position]):
                    unit["values"][position] = WHOLE
    return units


def _pattern(values: Sequence[Any]) -> tuple[Any, ...]:
    dated = {value for value in values if isinstance(value, tuple)}
    if len(dated) == 1 and len(next(iter(dated))) == 1:
        return tuple((0,) if isinstance(value, tuple) else value for value in values)
    stamps = sorted({epoch for value in dated for epoch in value})
    if not stamps:
        return tuple(values)
    offsets: dict[int, int] = {}
    base = start = previous = stamps[0]
    current = 0
    for stamp in stamps:
        if stamp - previous > _CLUSTER_SECONDS:
            start = stamp
            current = max(current + 1, round((start - base) / _CLUSTER_SECONDS))
        offsets[stamp] = current
        previous = stamp
    return tuple(tuple(offsets[epoch] for epoch in value) if isinstance(value, tuple) else value for value in values)


def _plain(row: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in row.items() if not key.startswith("_") and key not in _ITEM_DROP}


def _lead_item(unit: dict[str, Any], source: str, kind: str) -> dict[str, Any]:
    row = unit["row"]
    if source == "collection":
        item = {key: row[key] for key in ("title", "year", "poster", "cover") if row.get(key) not in (None, "")}
        if kind == "show":
            item["title"] = row.get("series_title") or row.get("show_title") or row.get("title")
            if row.get("type") != "show":
                item.pop("year", None)
                item.pop("poster", None)
                item.pop("cover", None)
        item.update(type=kind, ids=dict(unit["ids"] or {}))
    elif kind == "show" and unit["group"]:
        item = _plain(history._show_row(row))
    else:
        item = _plain(row)
    if not item.get("tmdb") and _scalar(item.get("ids")).get("tmdb"):
        item["tmdb"] = item["ids"]["tmdb"]
    item["sort_epoch"] = unit["epoch"]
    return item


def _titles(units: Iterable[dict[str, Any]], source: str, size: int) -> Iterator[dict[str, Any]]:
    groups: dict[str, dict[str, Any]] = {}
    for unit in units:
        group = unit["group"]
        if not group:
            yield _title([unit], [], unit, source, size, unit["anime"], [unit["ids"]])
            continue
        found = groups.get(group)
        if found is None:
            found = groups[group] = {"lead": unit, "units": [], "whole": [], "anime": False, "ids": [], "raw": None}
        elif unit["epoch"] > found["lead"]["epoch"] or (source == "collection" and unit["row"].get("type") == "show"
                                                       and found["lead"]["row"].get("type") != "show"):
            found["lead"] = unit
        found["whole" if unit["whole"] else "units"].append(unit)
        found["anime"] = found["anime"] or unit["anime"]
        if unit["ids"] == found["raw"]:
            continue
        found["raw"] = unit["ids"]
        ids = _scalar(unit["ids"])
        if ids and ids not in found["ids"]:
            found["ids"].append(ids)
    for found in groups.values():
        yield _title(found["units"], found["whole"], found["lead"], source, size, found["anime"], found["ids"])


def _title(units: list[dict[str, Any]], wholes: list[dict[str, Any]], lead: dict[str, Any], source: str, size: int,
           anime: bool, ids: list[Any]) -> dict[str, Any]:
    kind = lead["kind"]
    item = _lead_item(lead, source, kind)
    merged: dict[str, str] = {}
    for entry in ids:
        for name, value in _scalar(entry).items():
            merged.setdefault(name, value)
    season, episode = lead["season"], lead["episode"]
    tokens = title_tokens(kind, merged, item.get("title"), item.get("year"), season, episode)
    for entry in ids:
        tokens.extend(token for token in title_tokens(kind, entry, "", None, season, episode) if token not in tokens)
    covered = _whole_overlay(units, wholes, size) if wholes else units
    rows = sorted(([unit["season"], unit["episode"], unit["key"], tuple(unit["values"])] for unit in covered),
                  key=lambda entry: (entry[0] is None, entry[0] or 0, entry[1] or 0))
    return {
        "item": item,
        "tokens": tokens or [f"{kind}:key:{lead['key']}"],
        "anime": anime or kind == "anime",
        "kind": kind,
        "units": rows,
    }


def _prepare(units: Iterable[dict[str, Any]], endpoints: list[Endpoint], source: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    patterns: dict[tuple[Any, ...], int] = {}
    shapes: dict[tuple[tuple[int, int], ...], int] = {}
    replays: set[int] = set()
    seen: set[str] = set()
    titles: list[dict[str, Any]] = []
    for title in _titles(units, source, len(endpoints)):
        counts: Counter[int] = Counter()
        for unit in title["units"]:
            pattern = _pattern(unit[3])
            number = patterns.get(pattern)
            if number is None:
                number = patterns[pattern] = len(patterns)
                replays.update(position for position, value in enumerate(pattern) if isinstance(value, tuple) and len(value) > 1)
            unit.append(number)
            counts[number] += 1
        key = title["tokens"][0]
        while key in seen:
            key += "+"
        seen.add(key)
        title["key"] = key
        title["shape"] = shapes.setdefault(tuple(sorted(counts.items())), len(shapes))
        titles.append(title)
    titles.sort(key=lambda title: -int(title["item"].get("sort_epoch") or 0))
    summary = {"endpoints": endpoints, "replays": sorted(replays), "patterns": list(patterns), "shapes": list(shapes), "source": source}
    return titles, summary


def _columns(title: Mapping[str, Any]) -> tuple[Any, ...]:
    item = title["item"]
    ids = " ".join(f"{name}:{value}" for name, value in _scalar(item.get("ids")).items())
    parts = (item.get("title"), item.get("year"), item.get("episode_label"), ids)
    return (
        title["key"],
        title["kind"],
        int(bool(title["anime"])),
        str(item.get("title") or "").casefold(),
        dw._as_int(item.get("year")) or 0,
        int(item.get("sort_epoch") or 0),
        title["shape"],
        " ".join(str(part) for part in parts if part not in (None, "")).lower(),
    )


def _identity(index: Any, source: str) -> tuple[Any, ...] | None:
    if source == "collection":
        path = getattr(index.store, "path", None)
        return (path.name, index.built_at) if path is not None else None
    path = getattr(index.get(history._STORE_KEY), "path", None)
    return (path.name, index.get(history._BUILT_KEY)) if path is not None else None


def _collection_rows(index: Any) -> Iterator[dict[str, Any]]:
    for (data,) in index.store.scan("SELECT data FROM rows ORDER BY pos"):
        yield pstore.unpack(data)


def _ordered(endpoints: Iterable[Endpoint]) -> list[Endpoint]:
    return sorted(endpoints, key=lambda endpoint: (endpoint[0], endpoint[1] != "default", endpoint[1]))


def _build(index: Any, source: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if source == "collection":
        found: set[Endpoint] = set()
        for row in _collection_rows(index):
            found.update((str(ref.get("provider") or "").upper(), str(ref.get("instance") or "default")) for ref in row.get("collection_sources") or ())
        endpoints = _ordered(found)
        units = list(_collection_units(_collection_rows(index), endpoints))
        _group_collection_shows(units)
        return _prepare(units, endpoints, source)
    endpoints = _ordered((str(endpoint[0]), str(endpoint[1])) for endpoint in index.get("endpoints") or ())
    return _prepare(_history_units(index, endpoints, source), endpoints, source)


def open_compare(index: Any, source: str, profile_id: str) -> tuple[pstore.IndexStore, dict[str, Any]]:
    builders = {"columns": _columns, "tokens": lambda title: title["tokens"], "tables": _TABLES, "names": _COLUMNS}
    identity = _identity(index, source)
    if identity is None:
        titles, summary = _build(index, source)
        return pstore.write_memory(summary, titles, **builders), summary
    group = (f"compare_{source}", profile_id)
    key = (*group, *identity)
    path = pstore.file_for(key, group)
    opened = pstore.open_file(path, key, SCHEMA)
    if opened is not None:
        return opened
    with _BUILD_LOCK:
        opened = pstore.open_file(path, key, SCHEMA)
        if opened is not None:
            return opened
        titles, summary = _build(index, source)
        saved = {**summary, "_store_schema": SCHEMA, "_store_key": repr(key), "_store_built": time.time()}
        try:
            store = pstore.write_file(path, saved, titles, **builders)
        except Exception as exc:
            _LOG.warning("compare_save_failed source=%s titles=%s error=%s", source, len(titles), exc)
            return pstore.write_memory(summary, titles, **builders), summary
        pstore.drop_files(group=group, keep=[path])
        pstore.prune([path])
        return store, saved


class Judge:
    def __init__(self, summary: Mapping[str, Any], picks: Sequence[int], *, kinds: Iterable[str] = KINDS, dates: str = "day",
                 servers: bool = True, agree: Callable[[Mapping[Endpoint, Any]], bool] | None = None) -> None:
        self.endpoints: list[Endpoint] = [(str(endpoint[0]), str(endpoint[1])) for endpoint in summary.get("endpoints") or ()]
        self.picks = list(picks)
        self.kinds = set(kinds)
        self.replays = set(summary.get("replays") or ())
        self.near = TOLERANCE.get(dates, 1) if dates != "day" else 0
        self.servers = servers
        self.agree = agree
        self.patterns: Sequence[tuple[Any, ...]] = summary.get("patterns") or ()
        self._units: dict[tuple[Any, ...], tuple[int, int, int, int]] = {}
        self._marks: dict[tuple[Any, ...], list[tuple[str, tuple[str, ...], Any]]] = {}

    def gap(self, value: Any) -> bool:
        return value is None or (value == QUIET and self.servers)

    def dates_match(self, left: Sequence[int], right: Sequence[int]) -> bool:
        small, large = (left, right) if len(left) <= len(right) else (right, left)
        rest = list(large)
        for stamp in small:
            best = min(rest, key=lambda other: abs(other - stamp), default=None)
            if best is None or abs(best - stamp) > self.near:
                return False
            rest.remove(best)
        return True

    def unit(self, pattern: tuple[Any, ...]) -> tuple[int, int, int, int]:
        cached = self._units.get(pattern)
        if cached is not None:
            return cached
        held = missing = settled = flags = 0
        present: list[int] = []
        for slot, position in enumerate(self.picks):
            value = pattern[position]
            if _present(value):
                held |= 1 << slot
                present.append(position)
            elif self.gap(value):
                missing |= 1 << slot
            elif value == REVIEWED:
                settled |= 1 << slot
        comparable = int(bool(present) and (held | missing | settled).bit_count() > 1)
        if comparable and len(present) > 1:
            flags = self._flags(pattern, present)
        result = (held, missing if comparable else 0, flags, comparable)
        self._units[pattern] = result
        return result

    def marks(self, pattern: tuple[Any, ...]) -> list[tuple[str, tuple[str, ...], Any]]:
        cached = self._marks.get(pattern)
        if cached is not None:
            return cached
        _held, missing, flags, _comparable = self.unit(pattern)
        chosen = [pattern[position] for position in self.picks]
        dated = [value for value in chosen if isinstance(value, tuple) and value]
        usual = _mode(dated)
        most = max((len(value) for value in dated), default=0)
        score = _mode(value for value in chosen if isinstance(value, (int, float)))
        quality = [_mode(part for part in place if part) for place in zip(*_quality_parts(chosen))]
        found: list[tuple[str, tuple[str, ...], Any]] = []
        for slot, value in enumerate(chosen):
            if not _present(value):
                state = {UNFIT: "unfit", QUIET: "gone" if self.servers else "quiet", REVIEWED: "reviewed"}.get(value, "gone")
                found.append((state, (), missing >> slot & 1))
                continue
            diff: list[str] = []
            extra: Any = most
            if isinstance(value, tuple) and value:
                if flags & _BIT["plays"] and self.picks[slot] in self.replays and len(value) < most:
                    diff.append("plays")
                if flags & _BIT["date"] and not self.dates_match(value, usual):
                    diff.append("date")
            elif isinstance(value, (int, float)):
                extra = round(value - score, 1) if flags & _BIT["score"] else 0
                if extra:
                    diff.append("score")
            elif flags & _BIT["quality"] and any(part and part != quality[place] for parts in _quality_parts([value]) for place, part in enumerate(parts)):
                diff.append("quality")
            found.append(("held", tuple(diff), extra))
        self._marks[pattern] = found
        return found

    def _flags(self, pattern: tuple[Any, ...], present: list[int]) -> int:
        flags = 0
        dated = [position for position in present if isinstance(pattern[position], tuple) and pattern[position]]
        if "date" in self.kinds and any(not self.dates_match(pattern[a], pattern[b]) for a, b in combinations(dated, 2)):
            flags |= _BIT["date"]
        if "plays" in self.kinds and len({len(pattern[position]) for position in dated if position in self.replays}) > 1:
            flags |= _BIT["plays"]
        if "score" in self.kinds:
            scores = {self.endpoints[position]: pattern[position] for position in present if isinstance(pattern[position], (int, float))}
            if len(set(scores.values())) > 1 and not (self.agree and self.agree(scores)):
                flags |= _BIT["score"]
        if "quality" in self.kinds and any(len({part for part in place if part}) > 1 for place in zip(*_quality_parts(pattern[position] for position in present))):
            flags |= _BIT["quality"]
        return flags

    def title(self, shape: Iterable[tuple[tuple[Any, ...], int]]) -> dict[str, Any]:
        size = len(self.picks)
        held, missing = [0] * size, [0] * size
        flags = total = weight = 0
        for pattern, count in shape:
            unit_held, unit_missing, unit_flags, comparable = self.unit(pattern)
            total += count * comparable
            flags |= unit_flags
            weight += count * unit_flags.bit_count()
            for slot in range(size):
                bit = 1 << slot
                if unit_held & bit:
                    held[slot] += count
                elif unit_missing & bit:
                    missing[slot] += count
        gone = 0
        for slot in range(size):
            if not missing[slot] or ("fewer" if held[slot] else "missing") not in self.kinds:
                continue
            weight += missing[slot]
            if held[slot]:
                flags |= _BIT["fewer"]
            else:
                gone |= 1 << slot
        if gone:
            flags |= _BIT["missing"]
        return {"held": held, "missing": missing, "flags": flags, "gone": gone, "total": total, "weight": weight, "group": self._group(flags, gone)}

    def _group(self, flags: int, gone: int) -> tuple[str, int]:
        if gone:
            if len(self.picks) == 2:
                return ONLY, 0 if gone == 2 else 1
            return "missing", 0
        if flags & (_BIT["fewer"] | _BIT["plays"]):
            return "fewer", 0
        for kind in ("date", "score", "quality"):
            if flags & _BIT[kind]:
                return kind, 0
        return SAME, 0


def _shape_patterns(summary: Mapping[str, Any], shape: Iterable[tuple[int, int]]) -> list[tuple[tuple[Any, ...], int]]:
    patterns = summary["patterns"]
    return [(patterns[pattern], count) for pattern, count in shape]


def _reviewed_units(units: list[Any], endpoints: list[Endpoint], ack: Mapping[str, frozenset[Endpoint]]) -> list[Any]:
    if not ack:
        return units
    out = []
    for unit in units:
        seen = ack.get(unit[2])
        if seen:
            values = tuple(REVIEWED if value in (None, QUIET) and endpoints[position] in seen else value for position, value in enumerate(unit[3]))
            unit = [*unit[:3], values, None]
        out.append(unit)
    return out


def _unit_pattern(unit: Sequence[Any], patterns: Sequence[tuple[Any, ...]]) -> tuple[Any, ...]:
    return _pattern(unit[3]) if unit[4] is None else patterns[int(unit[4])]


def _overrides(index: Any, source: str, store: pstore.IndexStore, summary: Mapping[str, Any]) -> tuple[dict[str, frozenset[Endpoint]], dict[int, list[Any]]]:
    if source == "collection":
        return {}, {}
    ack = history.acknowledged(index)
    if not ack:
        return {}, {}
    revision = history.review_revision()
    cached = index.get("_compare_reviewed")
    if cached and cached[0] == (revision, str(store.path)):
        return ack, cached[1]
    tokens: list[str] = []
    for row in history.rows_for_keys(index, ack):
        kind = row["_type"]
        ids = row.get("ids") if isinstance(row.get("ids"), Mapping) else {}
        own = ids if kind not in {"season", "episode"} else (ids or {}).get("show_ids")
        shown = "show" if source == "history" and kind in {"season", "episode"} else kind
        tokens.extend(title_tokens(shown, own, row.get("title"), row.get("year"), row.get("season"), row.get("episode")))
    positions = _positions(store, tokens)
    endpoints = [(str(endpoint[0]), str(endpoint[1])) for endpoint in summary["endpoints"]]
    found: dict[int, list[Any]] = {}
    for start in range(0, len(positions), pstore.CHUNK):
        for pos, title in store.rows(positions[start:start + pstore.CHUNK]).items():
            counts = Counter(_unit_pattern(unit, summary["patterns"]) for unit in _reviewed_units(title["units"], endpoints, ack))
            found[pos] = list(counts.items())
    index["_compare_reviewed"] = ((revision, str(store.path)), found)
    return ack, found


def _positions(store: pstore.IndexStore, tokens: Iterable[str]) -> list[int]:
    wanted = list(dict.fromkeys(tokens))
    found: list[int] = []
    for start in range(0, len(wanted), pstore.CHUNK):
        part = wanted[start:start + pstore.CHUNK]
        found.extend(pos for (pos,) in store.query(f"SELECT DISTINCT pos FROM lookup WHERE token IN ({','.join('?' * len(part))})", part))
    return list(dict.fromkeys(found))


def left_out_tokens(entries: Iterable[Mapping[str, Any]]) -> list[str]:
    return [token for entry in entries for token in title_tokens(str(entry.get("type") or "show"), entry.get("ids"), entry.get("title"),
                                                                 entry.get("year"), entry.get("season"), entry.get("episode"))]


def pick_accounts(endpoints: Sequence[Endpoint], totals: Mapping[int, int], wanted: Iterable[Any], limit: int) -> list[int]:
    places = {endpoint: position for position, endpoint in enumerate(endpoints)}
    chosen = [places[ref] for ref in dict.fromkeys(parse_ref(value) for value in wanted) if ref in places]
    if len(chosen) >= 2:
        return chosen
    ranked = sorted(range(len(endpoints)), key=lambda position: (-totals.get(position, 0), position))
    if not chosen:
        return sorted(ranked[:limit])
    return chosen + [position for position in ranked if position not in chosen][:2 - len(chosen)]


def account_totals(summary: Mapping[str, Any], shapes: Mapping[int, int]) -> tuple[dict[int, int], dict[int, int]]:
    titles: Counter[int] = Counter()
    units: Counter[int] = Counter()
    masks = [[position for position, value in enumerate(pattern) if _present(value)] for pattern in summary["patterns"]]
    listed = summary["shapes"]
    for shape, count in shapes.items():
        seen: set[int] = set()
        for pattern, times in listed[shape]:
            for position in masks[pattern]:
                units[position] += times * count
            seen.update(masks[pattern])
        for position in seen:
            titles[position] += count
    return dict(titles), dict(units)


def _where(kind: str, search: str, source: str, gone: Iterable[int]) -> tuple[str, list[Any]]:
    where, params = ["1"], []
    if kind == "anime" and "anime" in TYPES[source]:
        where.append("r.anime = 1")
    elif kind in TYPES[source]:
        where.append("r.type = ?")
        params.append(kind)
    needle = str(search or "").strip().lower()
    if needle:
        where.append("instr(r.search, ?) > 0")
        params.append(needle)
    hidden = ",".join(str(int(pos)) for pos in gone)
    if hidden:
        where.append(f"r.pos NOT IN ({hidden})")
    return " AND ".join(where), params


_ORDER = {
    "difference": "v.weight DESC, r.epoch DESC, r.pos",
    "recent": "r.epoch DESC, r.pos",
    "title": "r.title_sort, r.pos",
    "year": "r.year DESC, r.title_sort, r.pos",
}


def _account_ref(endpoint: Endpoint) -> dict[str, str]:
    return {"provider": endpoint[0], "instance": endpoint[1]}


def _mode(values: Iterable[Any]) -> Any:
    counts = Counter(values)
    return max(counts, key=lambda value: counts[value]) if counts else None


def _cells(judge: Judge, units: list[Any]) -> list[dict[str, Any]]:
    single = len(units) == 1 and units[0][1] is None
    size = len(judge.picks)
    out: list[dict[str, Any]] = [{"have": 0, "of": 0, "plays": 0, "epoch": 0, "diff": set(), "dates": 0} for _ in range(size)]
    states: list[set[str]] = [set() for _ in range(size)]
    for unit in units:
        values = unit[3]
        for slot, (state, diff, extra) in enumerate(judge.marks(_unit_pattern(unit, judge.patterns))):
            cell = out[slot]
            value = values[judge.picks[slot]]
            if state != "held":
                states[slot].add(state)
                cell["of"] += extra
                if value is None and extra:
                    cell["reviewable"] = True
                continue
            cell["have"] += 1
            cell["of"] += 1
            if diff:
                cell["diff"].update(diff)
                cell["dates"] += "date" in diff
            if isinstance(value, tuple):
                if value:
                    cell["plays"] += len(value)
                    cell["epoch"] = max(cell["epoch"], value[-1])
                    if single and extra > 1:
                        cell["most"] = extra
            elif isinstance(value, (int, float)):
                cell["rating"] = value
                if extra:
                    cell["delta"] = extra
            elif value != WHOLE and _quality_rank(value) > _quality_rank(cell.get("quality")):
                cell["quality"] = value
    held_any = any(cell["have"] for cell in out)
    for slot, cell in enumerate(out):
        if not cell["have"]:
            cell["state"] = next((state for state in ("gone", "reviewed", "quiet", "unfit") if state in states[slot]), "gone")
            if cell["state"] == "gone" and "missing" in judge.kinds and held_any:
                cell["diff"].add("missing")
        else:
            cell["state"] = "held"
            if cell["have"] < cell["of"] and "fewer" in judge.kinds:
                cell["diff"].add("fewer")
        quality = cell.pop("quality", None)
        if quality:
            resolution, hdr, fmt = quality[1:].split("/")
            cell["quality"] = {name: value for name, value in (("resolution", resolution), ("hdr", hdr), ("format", fmt)) if value}
        cell["diff"] = [kind for kind in KINDS if kind in cell["diff"]]
        for name in ("plays", "epoch", "dates"):
            if not cell[name]:
                cell.pop(name)
        if single:
            cell.pop("of")
            cell.pop("have")
    return out


def _judge(summary: Mapping[str, Any], picks: list[int], settings: Mapping[str, Any], agree: Any) -> Judge:
    kinds = [kind for kind in SOURCE_KINDS[summary["source"]] if settings.get("kinds", {}).get(kind, True)]
    return Judge(summary, picks, kinds=kinds, dates=str(settings.get("dates") or "day"), servers=settings.get("servers", True), agree=agree)


def _prepared(index: Any, source: str, profile_id: str, use: Callable[[pstore.IndexStore, dict[str, Any]], dict[str, Any]]) -> dict[str, Any]:
    for attempt in range(2):
        store, summary = open_compare(index, source, profile_id)
        try:
            return use(store, summary)
        except FileNotFoundError:
            if attempt:
                raise
    raise FileNotFoundError(source)


def _agree(cfg: Mapping[str, Any], source: str, settings: Mapping[str, Any]) -> Any:
    if source != "ratings" or settings.get("exact"):
        return None
    from cw_platform.rating_scales import rating_comparator

    return rating_comparator(cfg)


def _endpoints(summary: Mapping[str, Any]) -> list[Endpoint]:
    return [(str(endpoint[0]), str(endpoint[1])) for endpoint in summary["endpoints"]]


def _chosen(store: pstore.IndexStore, summary: Mapping[str, Any], settings: Mapping[str, Any], accounts: Iterable[Any]) -> tuple[list[int], dict[int, int], dict[int, int]]:
    titles, units = account_totals(summary, dict(store.query("SELECT shape, COUNT(*) FROM rows GROUP BY shape")))
    picks = pick_accounts(_endpoints(summary), titles, accounts or settings.get("accounts") or (), DEFAULT_COLUMNS)
    return picks, titles, units


def _shape_sql(conn: Any, reviewed: Mapping[int, Any]) -> str:
    if not reviewed:
        return "r.shape"
    conn.execute("CREATE TEMP TABLE IF NOT EXISTS seen (pos INTEGER PRIMARY KEY)")
    conn.execute("DELETE FROM temp.seen")
    conn.executemany("INSERT INTO temp.seen VALUES (?)", ((pos,) for pos in reviewed))
    return "CASE WHEN r.pos IN (SELECT pos FROM temp.seen) THEN -r.pos - 1 ELSE r.shape END"


def _verdicts(judge: Judge, summary: Mapping[str, Any], reviewed: Mapping[int, Any]) -> dict[int, dict[str, Any]]:
    found = {shape: judge.title(_shape_patterns(summary, listed)) for shape, listed in enumerate(summary["shapes"])}
    found.update((-pos - 1, judge.title(entries)) for pos, entries in reviewed.items())
    return found


def _of_type(source: str, wanted: str, kind: str, anime: int) -> bool:
    return bool(anime) if wanted == "anime" and "anime" in TYPES[source] else wanted not in TYPES[source] or kind == wanted


def build_page(index: Any, cfg: Mapping[str, Any], source: str, profile_id: str, settings: Mapping[str, Any], *,
               accounts: Iterable[Any] = (), media_type: str = "all", show: str = "different", kind: str = "", missing: str = "",
               search: str = "", sort: str = "difference", page: int = 1, page_size: int = 48, include_keys: bool = False,
               resolve_art: bool = True) -> dict[str, Any]:
    agree = _agree(cfg, source, settings)

    def use(store: pstore.IndexStore, summary: dict[str, Any]) -> dict[str, Any]:
        endpoints = _endpoints(summary)
        picks, all_titles, all_units = _chosen(store, summary, settings, accounts)
        judge = _judge(summary, picks, settings, agree)
        ack, reviewed = _overrides(index, source, store, summary)
        verdicts = _verdicts(judge, summary, reviewed)
        refs = [endpoint_ref(endpoints[position]) for position in picks]
        gone_out = _positions(store, left_out_tokens(settings.get("left_out") or []))
        base, base_params = _where("all", search, source, gone_out)
        where, params = _where(media_type, search, source, gone_out)
        counts = Counter({"all": 0, "same": 0, "different": 0})
        kinds: Counter[str] = Counter()
        types: Counter[str] = Counter()
        gone_by: Counter[int] = Counter()
        grouped: Counter[int] = Counter()
        shown: Counter[int] = Counter()
        with store.db() as conn:
            shape_sql = _shape_sql(conn, reviewed)
            for typ, anime, shape, count in conn.execute(
                    f"SELECT r.type, r.anime, {shape_sql}, COUNT(*) FROM rows r WHERE {base} GROUP BY 1, 2, 3", base_params):
                verdict = verdicts[shape]
                listed = _of_type(source, media_type, typ, anime)
                if listed:
                    shown[shape] += count
                if not verdict["total"]:
                    continue
                if typ != "anime":
                    types[typ] += count
                if anime:
                    types["anime"] += count
                if not listed:
                    continue
                name, side = verdict["group"]
                counts["all"] += count
                counts["same" if name == SAME else "different"] += count
                grouped[_RANK[name] * 2 + side] += count
                for flag in KINDS:
                    if verdict["flags"] & _FILTER[flag]:
                        kinds[flag] += count
                for slot in range(len(picks)):
                    if verdict["gone"] & (1 << slot):
                        gone_by[slot] += count
            conn.execute("CREATE TEMP TABLE IF NOT EXISTS verdict (shape INTEGER PRIMARY KEY, place INTEGER, flags INTEGER, gone INTEGER, weight INTEGER)")
            conn.execute("DELETE FROM temp.verdict")
            conn.executemany("INSERT INTO temp.verdict VALUES (?, ?, ?, ?, ?)", (
                (shape, _RANK[verdict["group"][0]] * 2 + verdict["group"][1], verdict["flags"], verdict["gone"], verdict["weight"])
                for shape, verdict in verdicts.items() if verdict["total"]))
            limits, values = _filters(show, kind, missing, refs)
            joined = f"FROM rows r JOIN temp.verdict v ON v.shape = {shape_sql} WHERE {where}{limits}"
            total = conn.execute(f"SELECT COUNT(*) {joined}", [*params, *values]).fetchone()[0]
            size = max(1, min(PAGE_MAX, int(page_size)))
            pages = max(1, -(-total // size))
            current = max(1, min(int(page), pages))
            order = _ORDER.get(sort, _ORDER["difference"])
            if settings.get("group", True):
                order = f"v.place, {order}"
            found = conn.execute(f"SELECT r.pos, v.place {joined} ORDER BY {order} LIMIT ? OFFSET ?",
                                 [*params, *values, size, (current - 1) * size]).fetchall()
            keys = [key for (key,) in conn.execute(f"SELECT r.key {joined} ORDER BY {order} LIMIT ?", [*params, *values, ROWS_MAX])] if include_keys else None
        rows = store.rows([pos for pos, _place in found])
        found = [(pos, place) for pos, place in found if pos in rows]
        items = [{**rows[pos]["item"], "key": rows[pos]["key"], "group": _group_name(place),
                  "cells": _cells(judge, _reviewed_units(rows[pos]["units"], endpoints, ack))} for pos, place in found]
        if resolve_art and items:
            _resolve_art(store, rows, items, [pos for pos, _place in found])
        titles, units = _held_totals(verdicts, shown, len(picks))
        return {
            "ok": True,
            "source": source,
            "endpoints": [{**_account_ref(endpoint), "titles": all_titles.get(position, 0), "units": all_units.get(position, 0), "on": position in picks}
                          for position, endpoint in enumerate(endpoints)],
            "accounts": [{**_account_ref(endpoints[position]), "titles": titles[slot], "units": units[slot], "missing": gone_by[slot]}
                         for slot, position in enumerate(picks)],
            "counts": dict(counts),
            "kinds": {name: kinds[name] for name in SOURCE_KINDS[source] if name != "plays"},
            "types": {name: types[name] for name in TYPES[source]},
            "groups": {_group_name(place): count for place, count in sorted(grouped.items())},
            "items": items,
            "total": total,
            "page": current,
            "page_size": size,
            "page_count": pages,
            **({"keys": keys} if keys is not None else {}),
        }

    return _prepared(index, source, profile_id, use)


def _held_totals(verdicts: Mapping[int, dict[str, Any]], shown: Mapping[int, int], size: int) -> tuple[list[int], list[int]]:
    titles, units = [0] * size, [0] * size
    for shape, count in shown.items():
        for slot, held in enumerate(verdicts[shape]["held"]):
            units[slot] += held * count
            titles[slot] += count if held else 0
    return titles, units


def _group_name(place: int) -> str:
    name = GROUPS[place // 2]
    return f"{name}:{place % 2}" if name == ONLY else name


def _filters(show: str, kind: str, missing: str, refs: list[str]) -> tuple[str, list[Any]]:
    limits, values = "", []
    if show == "same":
        limits += f" AND v.place = {_RANK[SAME] * 2}"
    elif show != "all":
        limits += f" AND v.place != {_RANK[SAME] * 2}"
    if kind in _BIT:
        limits += " AND (v.flags & ?) != 0"
        values.append(_FILTER[kind])
    if missing in refs:
        limits += " AND (v.gone & ?) != 0"
        values.append(1 << refs.index(missing))
    return limits, values


def _resolve_art(store: pstore.IndexStore, rows: Mapping[int, dict[str, Any]], items: list[dict[str, Any]], positions: list[int]) -> None:
    before = [(item.get("poster"), item.get("cover"), item.get("tmdb"), item.get("title")) for item in items]
    dw._resolve_missing_art_rows(items, size="w342")
    changed = []
    for pos, item, old in zip(positions, items, before):
        item.pop("art_reason", None)
        if (item.get("poster"), item.get("cover"), item.get("tmdb"), item.get("title")) != old:
            title = rows[pos]
            title["item"] = {**title["item"], **{key: item[key] for key in ("poster", "cover", "tmdb", "title", "ids") if item.get(key)}}
            changed.append((pickle.dumps(title, protocol=pickle.HIGHEST_PROTOCOL), pos))
    if not changed:
        return
    try:
        with store.db() as conn:
            conn.executemany("UPDATE rows SET data = ? WHERE pos = ?", changed)
    except Exception:
        pass


def build_title(index: Any, cfg: Mapping[str, Any], source: str, profile_id: str, settings: Mapping[str, Any], key: str, *,
                accounts: Iterable[Any] = ()) -> dict[str, Any] | None:
    agree = _agree(cfg, source, settings)

    def use(store: pstore.IndexStore, summary: dict[str, Any]) -> dict[str, Any]:
        found = store.rows_for_keys([key])
        if not found:
            return {}
        title = found[0][1]
        endpoints = _endpoints(summary)
        picks, _titles, _units = _chosen(store, summary, settings, accounts)
        judge = _judge(summary, picks, settings, agree)
        ack, _reviewed = _overrides(index, source, store, summary)
        units = _reviewed_units(title["units"], endpoints, ack)
        whole = _cells(judge, units)
        seasons: dict[Any, dict[str, Any]] = {}
        for unit in units:
            season, episode = unit[0], unit[1]
            if season is None or not any(_present(unit[3][position]) for position in picks):
                continue
            cells = _cells(judge, [[season, None, *unit[2:]]])
            for cell, overall in zip(cells, whole):
                if cell["state"] == "gone" and overall["state"] == "held":
                    cell["diff"] = ["fewer"] if "fewer" in judge.kinds else []
            entry = seasons.setdefault(season, {"season": season, "same": True, "episodes": []})
            entry["same"] = entry["same"] and not any(cell["diff"] for cell in cells)
            entry["episodes"].append({"episode": episode, "cells": cells})
        return {
            "ok": True,
            "source": source,
            "accounts": [_account_ref(endpoints[position]) for position in picks],
            "item": {**title["item"], "key": title["key"], "cells": whole},
            "seasons": list(seasons.values()),
        }

    return _prepared(index, source, profile_id, use) or None


def missing_keys(index: Any, source: str, profile_id: str, keys: Iterable[str], accounts: Iterable[Any], *, shown: Iterable[Any] = (),
                 servers: bool = True) -> tuple[list[str], int]:
    wanted = {parse_ref(value) for value in accounts}
    compared = {parse_ref(value) for value in shown}
    gaps = (None, QUIET) if servers else (None,)

    def use(store: pstore.IndexStore, summary: dict[str, Any]) -> dict[str, Any]:
        endpoints = _endpoints(summary)
        places = [position for position, endpoint in enumerate(endpoints) if endpoint in wanted]
        holders = [position for position, endpoint in enumerate(endpoints) if not compared or endpoint in compared]
        ack = history.acknowledged(index) if source != "collection" else {}
        return {"keys": [unit[2] for _pos, title in store.rows_for_keys(keys)
                         for unit in _reviewed_units(title["units"], endpoints, ack)
                         if any(unit[3][position] in gaps for position in places) and any(_present(unit[3][position]) for position in holders)]}

    found = _prepared(index, source, profile_id, use)["keys"]
    return found[:ROWS_MAX], len(found)


def title_items(index: Any, source: str, profile_id: str, keys: Iterable[str]) -> list[dict[str, Any]]:
    found = _prepared(index, source, profile_id, lambda store, _summary: {"titles": [title for _pos, title in store.rows_for_keys(keys)]})["titles"]
    return [{**title["item"], "ids": _own_ids(title)} for title in found]


def _own_ids(title: Mapping[str, Any]) -> dict[str, str]:
    parts = (token.partition("@")[0].split(":", 2) for token in reversed(title["tokens"]))
    return {part[1]: part[2] for part in parts if len(part) == 3 and part[1] in _ID_KEYS}


def build_match(index: Any, cfg: Mapping[str, Any], source: str, profile_id: str, settings: Mapping[str, Any], *,
                accounts: Iterable[Any] = (), media_type: str = "all") -> dict[str, Any]:
    agree = _agree(cfg, source, settings)

    def use(store: pstore.IndexStore, summary: dict[str, Any]) -> dict[str, Any]:
        endpoints = _endpoints(summary)
        picks, _titles, _units = _chosen(store, summary, settings, accounts)
        _ack, reviewed = _overrides(index, source, store, summary)
        where, params = _where(media_type, "", source, _positions(store, left_out_tokens(settings.get("left_out") or [])))
        with store.db() as conn:
            shapes = conn.execute(f"SELECT {_shape_sql(conn, reviewed)}, COUNT(*) FROM rows r WHERE {where} GROUP BY 1", params).fetchall()
        entries = [(reviewed[-shape - 1] if shape < 0 else _shape_patterns(summary, summary["shapes"][shape]), count) for shape, count in shapes]
        pairs = []
        for left, right in combinations(picks[:MATCH_MAX], 2):
            judge = _judge(summary, [left, right], settings, agree)
            same = total = 0
            for patterns, count in entries:
                verdict = judge.title(patterns)
                if verdict["total"]:
                    total += count
                    same += count * (verdict["group"][0] == SAME)
            pairs.append({"left": _account_ref(endpoints[left]), "right": _account_ref(endpoints[right]), "same": same, "total": total})
        return {"ok": True, "source": source, "pairs": pairs}

    return _prepared(index, source, profile_id, use)
