# services/copy_review.py
# CrossWatch - Reviews a Hub copy before sending: cleans episode IDs and finds possible duplicate watches
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

EPISODE_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt")


def _ids(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        return {}
    out: dict[str, str] = {}
    for key, raw in value.items():
        if isinstance(raw, bool) or not isinstance(raw, (str, int)):
            continue
        text = str(raw).strip()
        if text:
            out[str(key).lower()] = text
    return out


def _episode(item: Mapping[str, Any]) -> bool:
    return str(item.get("type") or "").strip().lower() == "episode"


def _coord(item: Mapping[str, Any]) -> tuple[int, int] | None:
    season, number = item.get("season"), item.get("episode")
    if season is None or number is None:
        return None
    try:
        return int(season), int(number)
    except (TypeError, ValueError):
        return None


def _same_show(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    left, right = _ids(a.get("show_ids")), _ids(b.get("show_ids"))
    return any(right.get(key) == value for key, value in left.items())


def _other_show(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    left, right = _ids(a.get("show_ids")), _ids(b.get("show_ids"))
    shared = [key for key in left if key in right]
    return bool(shared) and all(left[key] != right[key] for key in shared)


def _same_episode(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return _coord(a) == _coord(b) and not _other_show(a, b)


def _epoch(value: Any) -> int:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    text = str(value or "").strip()
    if not text:
        return 0
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return 0
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return int(moment.timestamp())


def _norm(text: Any) -> str:
    return " ".join(re.sub(r"[\W_]+", " ", str(text or "").casefold()).split())


def _series(item: Mapping[str, Any], *, fallback: bool) -> str:
    show = item.get("show")
    if not isinstance(show, Mapping):
        show = {}
    title = item.get("series_title") or item.get("show_title") or show.get("title")
    return str(title or (item.get("title") if fallback else "") or "").strip()


def _split_of(item: Mapping[str, Any], name: str, row: Mapping[str, Any], title: str) -> bool:
    if name == title:
        return _other_show(item, row)
    return not _same_show(item, row) and (name.startswith(f"{title} ") or title.startswith(f"{name} "))


def _episodes(rows: Iterable[Any]) -> list[Mapping[str, Any]]:
    return [row for row in rows if isinstance(row, Mapping) and _episode(row) and _coord(row)]


def _wrong_share(item: Mapping[str, Any], other: Mapping[str, Any], key: str, value: str) -> bool:
    if other is item or _same_episode(item, other):
        return False
    if _other_show(item, other):
        return True
    return value in (_ids(item.get("show_ids")).get(key), _ids(other.get("show_ids")).get(key))


def cleaned_episode_ids(items: Sequence[Mapping[str, Any]]) -> dict[int, list[str]]:
    owners: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for row in _episodes(items):
        for key, value in _ids(row.get("ids")).items():
            if key in EPISODE_ID_KEYS:
                owners.setdefault((key, value), []).append(row)
    out: dict[int, list[str]] = {}
    for index, item in enumerate(items):
        if not isinstance(item, Mapping) or not _episode(item):
            continue
        show = _ids(item.get("show_ids"))
        dropped = [
            key for key, value in _ids(item.get("ids")).items()
            if key in EPISODE_ID_KEYS and ((key == "imdb" and show.get(key) == value) or any(
                _wrong_share(item, other, key, value) for other in owners.get((key, value), ())))
        ]
        if dropped:
            out[index] = sorted(dropped)
    return out


def possible_duplicates(items: Sequence[Mapping[str, Any]], indices: Iterable[int], records: Mapping[str, Any] | None) -> dict[int, dict[str, Any]]:
    held: dict[tuple[int, int, str], list[tuple[Mapping[str, Any], str]]] = {}
    for row in _episodes((records or {}).values()):
        coord, when, title = _coord(row), _epoch(row.get("watched_at")), _norm(_series(row, fallback=False))
        if coord and when > 0 and title:
            held.setdefault((when, coord[1], title.split(" ", 1)[0]), []).append((row, title))
    out: dict[int, dict[str, Any]] = {}
    for index in indices:
        item = items[index] if 0 <= index < len(items) else None
        if not isinstance(item, Mapping) or not _episode(item):
            continue
        coord, when, name = _coord(item), _epoch(item.get("watched_at")), _norm(_series(item, fallback=True))
        if not coord or when <= 0 or not name:
            continue
        for row, title in held.get((when, coord[1], name.split(" ", 1)[0]), ()):
            if _split_of(item, name, row, title):
                other = _coord(row) or (0, 0)
                out[index] = {"title": _series(row, fallback=False), "season": other[0], "episode": other[1],
                              **{field: dict(row[field]) for field in ("ids", "show_ids") if isinstance(row.get(field), Mapping)}}
                break
    return out
