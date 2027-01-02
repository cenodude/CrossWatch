# cw_platform/orchestrator/_completed_watches.py
# Progress rows older than the last completed watch of the same title are not written.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from providers.sync._progress_policy import DEFAULT_TIMESTAMP_TOLERANCE_SECONDS, as_epoch

from ..event_archive.query import SAVED_ID
from ..id_map import canonical_key, movie_part
from ..interactive_reads import read_retained, retained_inventories
from ..local_db.state import history_watch_rows
from ..provider_instances import normalize_instance_id
from ._playing_now import EPISODE_TYPES, ID_NAMES, item_tokens
from ._tombstones import media_tombstone_tokens

REASON = "already_completed"
MIN_SCROBBLE_PERCENT = 80
EARLIEST_DATE = 86400
PROGRESS_TIMES = ("progress_at", "progressAt", "last_played", "lastPlayed", "lastViewedAt")

Endpoint = tuple[str, str]
Token = tuple[Any, ...]


def when(value: Any) -> int | None:
    if isinstance(value, str) and not value.strip().replace(".", "", 1).isdigit():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            found = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
            return int(found) if found > EARLIEST_DATE else None
        except (ValueError, OverflowError, OSError):
            pass
    found = as_epoch(value)
    return int(found) if found is not None and found > EARLIEST_DATE else None


def progress_time(item: Mapping[str, Any]) -> int | None:
    if str(item.get("progress_at_source") or item.get("progressAtSource") or "").strip().lower() == "kodi_first_observed":
        return None
    return next((at for name in PROGRESS_TIMES if (at := when(item.get(name))) is not None), None)


def _percent(item: Mapping[str, Any]) -> float | None:
    try:
        position, duration = float(item.get("progress_ms") or 0), float(item.get("duration_ms") or 0)
        percent = position * 100 / duration if position > 0 and duration > 0 else float(item.get("progress_percent") or 0)
        return percent if percent > 0 else None
    except (TypeError, ValueError):
        return None


def _unfinished(item: Mapping[str, Any]) -> bool:
    percent = _percent(item)
    return percent is not None and percent < MIN_SCROBBLE_PERCENT


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _event_tokens(item: Mapping[str, Any], tokens: set[Token]) -> dict[str, set[Token]]:
    kind = "episode" if str(item.get("type") or "").strip().lower() in EPISODE_TYPES else "movie"
    coords = next((token[3:] for token in tokens if token[0] == "episode"), ())
    sources = (_map(item.get("ids")), _map(item.get("show_ids"))) if kind == "episode" else (_map(item.get("ids")),)
    out: dict[str, set[Token]] = {}
    for ids in sources:
        for name in ID_NAMES:
            value = str(ids.get(name) or "").strip().lower()
            if value:
                keys = [f"{name}:{value}"]
                if ids is sources[-1]:
                    keys.append(f"{SAVED_ID}{name}:{value}")
                for key in keys:
                    out.setdefault(key, set()).add(("event", kind, key, *coords))
    return out


class CompletedWatches:
    def __init__(self, found: Mapping[Token, int] | None = None) -> None:
        self.found = dict(found or {})

    def at(self, item: Mapping[str, Any]) -> int | None:
        if not self.found:
            return None
        tokens = item_tokens(item)
        if not tokens or movie_part(item):
            return None
        times = [self.found[token] for token in tokens if token in self.found]
        for events in _event_tokens(item, tokens).values():
            times.extend(self.found[token] for token in events if token in self.found)
        return max(times, default=None)


def load_completed(base_path: Any, endpoints: Sequence[Endpoint], items: Iterable[Any], *,
                   emit: Callable[..., Any], review: Any = None) -> CompletedWatches:
    wanted: set[Token] = set()
    events: dict[str, set[Token]] = {}
    for item in items:
        if not isinstance(item, Mapping):
            continue
        tokens = item_tokens(item)
        if not tokens:
            continue
        wanted |= tokens
        for key, marks in _event_tokens(item, tokens).items():
            events.setdefault(key, set()).update(marks)
    if base_path is None or not wanted:
        return CompletedWatches()
    sides = sorted({(str(provider).strip().upper(), normalize_instance_id(instance)) for provider, instance in endpoints})
    now = review.planned_at if review is not None else int(time.time())
    marks = hashlib.sha256(repr(sorted(map(repr, wanted | set().union(*events.values())))).encode()).hexdigest()
    found = read_retained(["completed_watches", sides, marks],
                          lambda: _find_completed(base_path, sides, wanted, events, now + DEFAULT_TIMESTAMP_TOLERANCE_SECONDS, emit,
                                                  sorted(review.history_scopes) if review is not None else ()),
                          applying=review is not None and not review.preview, missing={})
    return CompletedWatches(found)


def _find_completed(base_path: Any, sides: Sequence[Endpoint], wanted: set[Token], events: Mapping[str, set[Token]], limit: int,
                    emit: Callable[..., Any], history_scopes: Sequence[str] = ()) -> dict[Token, int]:
    found: dict[Token, int] = {}

    def note(token: Token, at: int | None) -> None:
        if at is not None and 0 < at <= limit and at > found.get(token, 0):
            found[token] = at

    try:
        rows = list(history_watch_rows(base_path, sides, {token[4] for token in wanted if token[0] == "episode"},
                                       movies=any(token[0] == "movie" for token in wanted), ids={token[2] for token in wanted}))
        for row in rows:
            matched = item_tokens(row) & wanted
            if matched:
                at = when(row.get("watched_at"))
                for token in matched:
                    note(token, at)
    except Exception as exc:
        emit("debug", msg="progress.completed_history_failed", error=str(exc)[:200])
    try:
        ids = {token[2] for token in wanted}
        for scope in history_scopes:
            for provider in sorted({provider for provider, _ in sides}):
                rows = (row for read in retained_inventories(scope, provider, "history")
                        for row in (read.values() if isinstance(read, Mapping) else read or ()))
                for row in rows:
                    if not isinstance(row, Mapping) or movie_part(row):
                        continue
                    if ids.isdisjoint(str(value).strip().lower() for field in ("ids", "show_ids") for value in _map(row.get(field)).values()):
                        continue
                    at = when(row.get("watched_at"))
                    for token in item_tokens(row) & wanted:
                        note(token, at)
    except Exception as exc:
        emit("debug", msg="progress.completed_review_failed", error=str(exc)[:200])
    try:
        from ..event_archive.query import latest_completed_watches

        for row in latest_completed_watches(list(events), min_progress=MIN_SCROBBLE_PERCENT):
            side = (str(row.get("destination_provider") or "").strip().upper(), normalize_instance_id(row.get("destination_instance")))
            if side not in sides:
                continue
            kind = str(row.get("media_type") or "").strip().lower()
            key = str(row.get("item_key") or "").strip().lower()
            token = ("event", "episode", key, row.get("season"), row.get("episode")) if kind in EPISODE_TYPES else ("event", kind, key)
            if token in events.get(key, set()):
                note(token, when(row.get("completed_at")))
    except Exception as exc:
        emit("debug", msg="progress.completed_events_failed", error=str(exc)[:200])
    return found


def split_completed(items: Iterable[Any], completed: CompletedWatches, chosen: Collection[str] = ()) -> tuple[list[Any], list[tuple[Any, str]]]:
    kept: list[Any] = []
    skipped: list[tuple[Any, str]] = []
    for item in items:
        done = completed.at(item) if isinstance(item, Mapping) and not (chosen and canonical_key(item) in chosen) else None
        played = progress_time(item) if done is not None else None
        if done is not None and played is not None and _unfinished(item) and played + DEFAULT_TIMESTAMP_TOLERANCE_SECONDS < done:
            skipped.append((item, REASON))
        else:
            kept.append(item)
    return kept, skipped


def _same_position(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    first, second = _percent(left), _percent(right)
    return first is None or second is None or abs(first - second) < 1


def _marks(item: Mapping[str, Any], key: str) -> set[str]:
    out = media_tombstone_tokens(item, key)
    for token in item_tokens(item):
        name, value = token[1], token[2]
        out.add(f"{name}:{value}#s{token[3]:02d}e{token[4]:02d}" if token[0] == "episode" else f"{name}:{value}")
    return out


def _by_token(index: Mapping[str, Any], keys: Iterable[str]) -> dict[Token, str]:
    return {token: key for key in keys if isinstance(index.get(key), Mapping) for token in item_tokens(index[key])}


def new_plays_after_finish(sides: Sequence[tuple[set[str], Mapping[str, Any], Mapping[str, Any], Mapping[str, Any], Mapping[str, Any]]],
                           tombstones: Mapping[str, int], finished: Callable[[], CompletedWatches]) -> tuple[list[set[str]], set[str]]:
    replayed: list[set[str]] = [set() for _ in sides]
    released: set[str] = set()
    margin = DEFAULT_TIMESTAMP_TOLERANCE_SECONDS
    latest = int(time.time()) + margin
    for found, (gone, gone_before, gone_now, other_before, other_now) in zip(replayed, sides):
        if not gone and not tombstones:
            continue
        missing = _by_token(gone_before, gone)
        present = _by_token(gone_now, gone_now)
        previous = _by_token(other_before, other_before)
        for key, row in other_now.items():
            played = progress_time(row) if isinstance(row, Mapping) and _unfinished(row) else None
            if played is None or played > latest:
                continue
            tokens = item_tokens(row)
            if not tokens or any(token in present for token in tokens):
                continue
            removed = {missing[token] for token in tokens if token in missing}
            marks = _marks(row, key).union(*(_marks(gone_before[name], name) for name in removed))
            seen = max((int(tombstones[mark]) for mark in marks if mark in tombstones), default=None)
            if not removed and (seen is None or played <= seen + margin):
                continue
            earlier = [other_before[name] for name in {previous[token] for token in tokens if token in previous}]
            if any((at := progress_time(old)) is None or played <= at + margin for old in earlier):
                continue
            if any(_same_position(row, old) for old in [*earlier, *(gone_before[name] for name in removed)]):
                continue
            done = finished().at(row)
            if done is None or played <= done + margin:
                continue
            last = [progress_time(gone_before[name]) for name in removed]
            if any(at is None or done <= at for at in last):
                continue
            found |= removed
            released |= marks
    return replayed, released


def with_late_positions(items: Mapping[str, Any], sent: Mapping[str, Any], held: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(items)
    for key, current in held.items():
        item, before = items.get(key), sent.get(key)
        if not (isinstance(item, Mapping) and isinstance(before, Mapping) and isinstance(current, Mapping)):
            continue
        played, earlier, stamped = progress_time(item), progress_time(before), progress_time(current)
        first, second = _percent(before), _percent(current)
        if played is None or earlier is None or stamped is None or first is None or second is None:
            continue
        if earlier <= played <= stamped and _percent(item) != first and abs(first - second) < 1:
            out[key] = {**item, "progress_at": datetime.fromtimestamp(stamped + 1, timezone.utc).isoformat().replace("+00:00", "Z")}
    return out


def without_older(items: Iterable[Any], held: Mapping[str, Any]) -> list[Any]:
    kept: list[Any] = []
    for item in items:
        current = held.get(canonical_key(item) or "")
        old, new = progress_time(current) if isinstance(current, Mapping) else None, progress_time(item)
        if old is None or new is None or new + DEFAULT_TIMESTAMP_TOLERANCE_SECONDS >= old:
            kept.append(item)
    return kept
