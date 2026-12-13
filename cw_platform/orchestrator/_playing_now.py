# cw_platform/orchestrator/_playing_now.py
# Progress items a media server is playing right now are left for the next sync.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from typing import Any

from ..local_db.currently_watching import load_streams

REASON = "playing_now"
ACTIVE_STATES = frozenset({"playing", "paused", "buffering"})
MAX_AGE_SECONDS = 10 * 60
ID_NAMES = ("tmdb", "imdb", "tvdb", "trakt", "simkl", "mal", "anilist", "kitsu", "anidb")
EPISODE_TYPES = frozenset({"episode", "anime", "anime_episode"})

Token = tuple[Any, ...]


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip().lower()


def _number(value: Any) -> int | None:
    try:
        return int(str(value).strip())
    except Exception:
        return None


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _tokens(kind: str, ids: Mapping[str, Any], show_ids: Mapping[str, Any], season: Any, episode: Any) -> set[Token]:
    if kind in EPISODE_TYPES:
        s, e = _number(season), _number(episode)
        if s is None or e is None:
            return set()
        return {("episode", name, value, s, e) for name in ID_NAMES if (value := _text(show_ids.get(name)))}
    if kind == "movie":
        return {("movie", name, value) for name in ID_NAMES if (value := _text(ids.get(name)))}
    return set()


def stream_tokens(stream: Mapping[str, Any]) -> set[Token]:
    ids = _mapping(stream.get("ids"))
    show_ids = {str(key)[:-5]: value for key, value in ids.items() if str(key).lower().endswith("_show")}
    kind = _text(stream.get("media_type") or stream.get("type"))
    return _tokens(kind, ids, show_ids, stream.get("season"), stream.get("episode"))


def item_tokens(item: Mapping[str, Any]) -> set[Token]:
    kind = _text(item.get("type"))
    return _tokens(kind, _mapping(item.get("ids")), _mapping(item.get("show_ids")), item.get("season"), item.get("episode"))


def playing_tokens(base_path: Any = None, now: float | None = None) -> set[Token]:
    try:
        streams = load_streams(base_path)
    except Exception:
        return set()
    cutoff = (time.time() if now is None else now) - MAX_AGE_SECONDS
    found: set[Token] = set()
    for stream in streams.values():
        if _text(stream.get("state")) not in ACTIVE_STATES:
            continue
        if (_number(stream.get("updated")) or 0) < cutoff:
            continue
        found |= stream_tokens(stream)
    return found


def split_playing(items: Iterable[Any], playing: set[Token]) -> tuple[list[Any], list[tuple[Any, str]]]:
    kept: list[Any] = []
    skipped: list[tuple[Any, str]] = []
    for item in items:
        if playing and isinstance(item, Mapping) and item_tokens(item) & playing:
            skipped.append((item, REASON))
        else:
            kept.append(item)
    return kept, skipped
