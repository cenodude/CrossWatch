# providers/sync/movieparadise/_history.py
# CrossWatch - Movie Paradise plays and watched state from the change feed copy, play adds and removals
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cw_platform.history_dates import unknown_watch
from cw_platform.id_map import canonical_key
from cw_platform.history_events import history_epoch_from_value, history_sync_key, minimal_history_item
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result

from . import _common
from ._common import (
    PROVIDER, MovieParadiseSyncError, child_item, collect_payloads, feed_lock, feed_snapshot, int_value, item_reason,
    media_ids, media_item, post_items, target_payload, titles, write_result,
)
from ._common import watched_at as watched_stamp

MERGE_MEMORY = 5000


def _merged_path(adapter: Any) -> Path:
    return _common.feed_path(adapter).with_suffix(".merged.json")


def _merged(adapter: Any) -> dict[str, float]:
    try:
        data = json.loads(_merged_path(adapter).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    return {key: float(value) for key, value in data.items()
            if isinstance(key, str) and "@" in key and isinstance(value, (int, float)) and not isinstance(value, bool)}


def _merge_token(play_id: Any, epoch: int) -> str:
    return f"{play_id}@{epoch}"


def _update_merged(adapter: Any, add: Iterable[str] = (), drop: Iterable[str] = ()) -> None:
    add, drop = set(add), set(drop)
    if not add and not drop:
        return
    with feed_lock(adapter):
        memory = _merged(adapter)
        now = time.time()
        memory.update({token: now for token in add})
        for token in drop:
            memory.pop(token, None)
        kept = sorted(memory.items(), key=lambda pair: pair[1])[-MERGE_MEMORY:]
        _common._save_store(_merged_path(adapter), dict(kept))


def _merged_answers(rows: list[tuple[str, dict[str, Any]]], answers: Mapping[str, Mapping[str, Any]]) -> set[str]:
    out: set[str] = set()
    for key, payload in rows:
        answer = answers.get(key) or {}
        epoch = history_epoch_from_value(payload.get("watched_at"))
        if answer.get("status") == "already" and answer.get("play_id") and epoch is not None:
            out.add(_merge_token(answer["play_id"], int(epoch)))
    return out


def _dated(item: dict[str, Any], watched_at: Any) -> dict[str, Any]:
    if history_epoch_from_value(watched_at) is None:
        return unknown_watch(item)
    out = dict(item)
    out.update(watched=True, watched_at=watched_at)
    return out


def _play_item(media: Mapping[str, Any], play: Mapping[str, Any]) -> dict[str, Any]:
    if play.get("type") == "movie":
        item = media_item(media)
        if item["type"] != "movie":
            raise MovieParadiseSyncError("invalid_play")
        return item
    episode = play.get("episode")
    if play.get("type") != "episode" or not isinstance(episode, Mapping):
        raise MovieParadiseSyncError("invalid_play")
    return child_item(media, "episode", int_value(episode.get("season")), int_value(episode.get("number")), episode.get("ids"))


def _claimed(media: Mapping[str, Any], state: Mapping[str, Any]) -> list[dict[str, Any]]:
    watched = state.get("watched")
    if not isinstance(watched, Mapping) or not isinstance(watched.get("seasons"), list):
        return []
    out = []
    for season in watched["seasons"]:
        if not isinstance(season, Mapping):
            continue
        for episode in season.get("episodes") or []:
            if isinstance(episode, Mapping) and episode.get("claimed") is True and int_value(episode.get("plays"), 0) == 0:
                out.append(child_item(media, "episode", int_value(season.get("number")), int_value(episode.get("number")), episode.get("ids")))
    return out


def dropped_show_tokens(adapter: Any) -> set[str]:
    tokens: set[str] = set()
    for media, state in titles(feed_snapshot(adapter)):
        library = state.get("library")
        if media.get("type") != "show" or not isinstance(library, Mapping) or library.get("status") != "dropped":
            continue
        item = media_item(media)
        tokens.add(canonical_key(item))
        tokens.update(f"{source}:{str(value).lower()}" for source, value in item["ids"].items())
    return tokens


def _add(out: dict[str, dict[str, Any]], item: dict[str, Any], event_mode: bool) -> None:
    item = minimal_history_item(item, event_mode=event_mode)
    key = history_sync_key(item, item.get("_cw_event_key"), event_mode=event_mode)
    if key in out:
        if not event_mode:
            previous = history_epoch_from_value(out[key].get("watched_at")) or 0
            if (history_epoch_from_value(item.get("watched_at")) or 0) > previous:
                out[key] = item
            return
        suffix = item.get("_movieparadise_play_id") or str(len(out))
        key = f"{key}~{suffix}"
        if key in out:
            raise MovieParadiseSyncError("duplicate_history_identity")
        item["_cw_event_key"] = key
    out[key] = item


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    event_mode = bool(adapter.config.get("_cw_history_rewatches"))
    out: dict[str, dict[str, Any]] = {}
    by_play: dict[str, dict[str, Any]] = {}
    for media, state in titles(feed_snapshot(adapter, force=force)):
        for play in state.get("history") or []:
            if not isinstance(play, Mapping):
                raise MovieParadiseSyncError("invalid_play")
            item = _dated(_play_item(media, play), play.get("watched_at"))
            if play.get("id"):
                item["_movieparadise_play_id"] = str(play["id"])
                by_play[str(play["id"])] = item
            _add(out, item, event_mode)
        for item in _claimed(media, state):
            _add(out, unknown_watch(item), event_mode)
    merged = 0
    for token in _merged(adapter) if event_mode else ():
        play_id, _, stamp = token.rpartition("@")
        base = by_play.get(play_id)
        if base is None or not stamp.isdigit() or history_epoch_from_value(base.get("watched_at")) == int(stamp):
            continue
        alias = dict(base)
        alias.pop("_cw_event_key", None)
        alias["watched_at"] = datetime.fromtimestamp(int(stamp), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        _add(out, alias, event_mode)
        merged += 1
    log(PROVIDER, "history", "info", "index_done", count=len(out), rewatches=event_mode, merged=merged or None)
    return out


def _key(adapter: Any, item: Mapping[str, Any]) -> str:
    event_mode = bool(adapter.config.get("_cw_history_rewatches"))
    return history_sync_key(item, item.get("_cw_event_key"), event_mode=event_mode)


def _add_payload(item: Mapping[str, Any]) -> dict[str, Any]:
    payload = target_payload(item, kinds=("movie", "episode"))
    stamp = watched_stamp(item)
    if stamp:
        payload["watched_at"] = stamp
    return payload


def _title_lookup(store: Mapping[str, Any]) -> dict[tuple[str, str, str], Mapping[str, Any]]:
    out: dict[tuple[str, str, str], Mapping[str, Any]] = {}
    for media, state in titles(store):
        kind = str(media.get("type") or "")
        ids = media.get("ids")
        raw: Mapping[str, Any] = ids if isinstance(ids, Mapping) else {}
        if int_value(raw.get("mp")) > 0:
            out[(kind, "mp", str(raw["mp"]))] = state
        for source, value in media_ids(raw).items():
            out.setdefault((kind, source, value), state)
    return out


def _state_for(lookup: Mapping[tuple[str, str, str], Mapping[str, Any]], item: Mapping[str, Any]) -> Mapping[str, Any] | None:
    episode = item.get("type") == "episode"
    kind = "show" if episode else "movie"
    native = int_value(item.get("_movieparadise_media_id"))
    if native > 0 and (kind, "mp", str(native)) in lookup:
        return lookup[(kind, "mp", str(native))]
    ids = item.get("show_ids") if episode else item.get("ids")
    for source, value in media_ids(ids).items():
        if (kind, source, value) in lookup:
            return lookup[(kind, source, value)]
    return None


def _same_episode(play: Mapping[str, Any], item: Mapping[str, Any]) -> bool:
    episode = play.get("episode")
    if not isinstance(episode, Mapping):
        return False
    own = media_ids(item.get("ids"))
    theirs = media_ids(episode.get("ids"))
    shared = {source for source in own if source in theirs and source != "imdb"}
    if shared:
        return all(own[source] == theirs[source] for source in shared)
    return (int_value(episode.get("season")), int_value(episode.get("number"))) == (int_value(item.get("season")), int_value(item.get("episode")))


def _plays_for(state: Mapping[str, Any], item: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    plays = [play for play in state.get("history") or [] if isinstance(play, Mapping) and play.get("id")]
    if item.get("type") == "episode":
        plays = [play for play in plays if play.get("type") == "episode" and _same_episode(play, item)]
    else:
        plays = [play for play in plays if play.get("type") == "movie"]
    return sorted(plays, key=lambda play: play.get("kind") == "first_watch")


def _is_claimed(state: Mapping[str, Any], item: Mapping[str, Any]) -> bool:
    watched = state.get("watched")
    for season in (watched.get("seasons") if isinstance(watched, Mapping) else None) or []:
        if not isinstance(season, Mapping):
            continue
        for episode in season.get("episodes") or []:
            if isinstance(episode, Mapping) and episode.get("claimed") is True and _same_episode(
                    {"episode": {**episode, "season": season.get("number")}}, item):
                return True
    return False


def _holds_more(state: Mapping[str, Any], *, watchlist: bool = True) -> bool:
    library = state.get("library")
    entry: Mapping[str, Any] = library if isinstance(library, Mapping) else {}
    if entry.get("rating") is not None or entry.get("favorite") is True or entry.get("status") in ("dropped", "paused"):
        return True
    if (watchlist and state.get("on_watchlist") is True) or any(state.get(name) for name in ("season_ratings", "episode_ratings", "playback")):
        return True
    watched = state.get("watched")
    for season in (watched.get("seasons") if isinstance(watched, Mapping) else None) or []:
        if isinstance(season, Mapping) and any(isinstance(episode, Mapping) and episode.get("claimed") is True
                                               for episode in season.get("episodes") or []):
            return True
    return False


def _untrack_emptied(adapter: Any, states: Mapping[int, tuple[Mapping[str, Any], Mapping[str, Any]]],
                     answers: Mapping[str, Mapping[str, Any]], play_rows: Mapping[str, tuple[int, str]]) -> None:
    done: dict[int, set[str]] = {}
    for row_key, (owner, play_id) in play_rows.items():
        if answers.get(row_key, {}).get("status") in ("ok", "already"):
            done.setdefault(owner, set()).add(play_id)
    rows: list[tuple[str, dict[str, Any]]] = []
    for owner, play_ids in done.items():
        media, state = states[owner]
        every = {str(play["id"]) for play in state.get("history") or [] if isinstance(play, Mapping) and play.get("id")}
        if not every or not every <= play_ids or _holds_more(state):
            continue
        try:
            rows.append((canonical_key(media_item(media)), target_payload(media_item(media), kinds=("movie", "show"))))
        except MovieParadiseSyncError:
            continue
    if not rows:
        return
    current = {canonical_key(media_item(media)): state for media, state in titles(feed_snapshot(adapter))}
    removed = set().union(*done.values())
    rows = [(key, payload) for key, payload in rows if key not in current or not (
        {str(play.get("id")) for play in current[key].get("history") or [] if isinstance(play, Mapping)} - removed
        or _holds_more(current[key], watchlist=False))]
    if not rows:
        return
    answers = post_items(adapter, "/v1/sync/library/remove", rows, "history")
    kept = [key for key, answer in answers.items() if answer.get("status") not in ("ok", "already")]
    log(PROVIDER, "history", "info", "library_untracked", removed=len(rows) - len(kept), kept=len(kept) or None)


def _remove(adapter: Any, items: list[Mapping[str, Any]], *, dry_run: bool) -> dict[str, Any]:
    event_mode = bool(adapter.config.get("_cw_history_rewatches"))
    store = feed_snapshot(adapter)
    lookup = _title_lookup(store)
    states = {id(state): (media, state) for media, state in titles(store)}
    rows: list[tuple[str, dict[str, Any]]] = []
    owners: dict[str, list[str]] = {}
    play_rows: dict[str, tuple[int, str]] = {}
    confirmed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    merged = _merged(adapter) if event_mode else {}
    forget: set[str] = set()
    for item in items:
        key = _key(adapter, item)
        if item.get("type") not in ("movie", "episode"):
            unresolved.append({"key": key, "reason": "unsupported_type"})
            continue
        state = _state_for(lookup, item)
        plays = _plays_for(state, item) if state is not None else []
        if event_mode and item.get("_movieparadise_play_id"):
            plays = [play for play in plays if str(play.get("id")) == str(item["_movieparadise_play_id"])]
            epoch = history_epoch_from_value(item.get("watched_at"))
            token = _merge_token(item["_movieparadise_play_id"], int(epoch)) if epoch is not None else ""
            if token in merged and plays and history_epoch_from_value(plays[0].get("watched_at")) != epoch:
                forget.add(token)
                confirmed.append(key)
                continue
        if not plays:
            if state is not None and item.get("type") == "episode" and _is_claimed(state, item):
                unresolved.append({"key": key, "reason": "movieparadise_claimed"})
            else:
                confirmed.append(key)
            continue
        owners[key] = []
        for play in plays:
            row_key = f"{key}\x00{play['id']}"
            owners[key].append(row_key)
            rows.append((row_key, {"id": str(play["id"])}))
            if state is not None:
                play_rows[row_key] = (id(state), str(play["id"]))
    if not dry_run:
        _update_merged(adapter, drop=forget)
    if dry_run or not rows:
        return build_op_result(ok=not unresolved, count=len(owners) + len(forget) if dry_run else len(confirmed),
                               confirmed_keys=None if dry_run else confirmed, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    answers = post_items(adapter, "/v1/sync/history/remove", rows, "history")
    for key, row_keys in owners.items():
        failed = [answers.get(row_key, {}) for row_key in row_keys if answers.get(row_key, {}).get("status") not in ("ok", "already")]
        if failed:
            row = {"key": key, "reason": str(failed[0].get("cw_reason") or item_reason(failed[0]))}
            if failed[0].get("message"):
                row["message"] = failed[0]["message"]
            unresolved.append(row)
        else:
            confirmed.append(key)
    try:
        _untrack_emptied(adapter, states, answers, play_rows)
    except MovieParadiseSyncError as exc:
        log(PROVIDER, "history", "warn", "library_untrack_failed", reason=exc.reason)
    log(PROVIDER, "history", "info", "remove_done", applied=len(confirmed), unresolved=len(unresolved))
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    rows, unresolved, _ = collect_payloads("history", items, lambda item: _key(adapter, item), _add_payload)
    if dry_run or not rows:
        return build_op_result(ok=not unresolved, count=len(rows) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    answers = post_items(adapter, "/v1/sync/history", rows, "history")
    if adapter.config.get("_cw_history_rewatches"):
        _update_merged(adapter, add=_merged_answers(rows, answers))
    confirmed, unresolved = write_result("history", answers, unresolved, op="add")
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _remove(adapter, list(items), dry_run=dry_run)
