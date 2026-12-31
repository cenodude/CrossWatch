# providers/sync/mdblist/_status.py
# CrossWatch - MDBList dropped and on-hold show mappings with preserved account state.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from collections import Counter
from collections.abc import Mapping
from typing import Any

from cw_platform.status_mapping import Capabilities, Status
from providers.sync._status_mapping import NativeStatusAdapter, Record, digest, echo_failures, observation, skipped, write_batches
from ._common import (SHOW_BATCH_LIMIT, account_state_file, activity_stamps, drop_activity_cache, load_activity_cache,
                      save_activity_cache, status_pages)


BASE = "https://api.mdblist.com"
LISTS = {
    "watched": ("/sync/watched", {}),
    "plays": ("/sync/watched", {"plays": "all"}),
    "watchlist": ("/watchlist/items", {}),
    "dropped": ("/sync/dropped", {}),
    "seasons": ("/sync/seasons/dropped", {}),
    "ratings": ("/sync/ratings", {}),
    "collection": ("/sync/collection", {}),
}
LIST_STAMPS = ("watched_at", "episode_watched_at", "season_watched_at", "journal_at", "watchlisted_at",
               "dropped_at", "rated_at", "collected_at", "paused_at", "episode_paused_at")
PROTECTED = ("plays", "watchlist", "ratings", "collection", "seasons", "playback")


def title(bucket, row):
    kind = "movie" if bucket == "movies" else "show"
    media = row.get(kind)
    if media is None and bucket in {"episodes", "seasons"}:
        media = (row.get(bucket[:-1]) or {}).get("show")
    if media is None and bucket in {"movies", "shows"}:
        media = row
    if not isinstance(media, Mapping):
        raise RuntimeError("mdblist_status_missing_identity")
    ids = media.get("ids")
    if not isinstance(ids, Mapping):
        raise RuntimeError("mdblist_status_missing_identity")
    ident = str(ids.get("tmdb") or "")
    if not ident.isdigit() or int(ident) <= 0:
        raise RuntimeError("mdblist_status_missing_identity")
    return f"{kind}:{ident}", {"type": kind, "title": media.get("title"),
        "ids": {k: str(v) for k, v in ids.items() if k in {"tmdb", "tvdb", "imdb", "trakt"} and v}}


def preserved(row):
    result = dict(row)
    for key in ("movie", "show", "season", "episode"):
        value = result.get(key)
        if isinstance(value, Mapping):
            result[key] = {k: preserved(v) if isinstance(v, Mapping) else v for k, v in value.items()
                           if k in {"ids", "season", "number", "show"}}
    return result


def feed(client):
    response = client.get(BASE + "/sync/last_activities")
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, Mapping) or not {"watched_at", "watchlisted_at", "dropped_at"} <= data.keys():
        raise RuntimeError("mdblist_status_invalid_activities")
    return dict(data)


def activities(client, raw=None):
    return {k: v for k, v in (feed(client) if raw is None else raw).items() if k in LIST_STAMPS}


def playback_rows(client):
    response = client.get(BASE + "/sync/playback")
    response.raise_for_status()
    playback = response.json()
    if not isinstance(playback, list) or any(not isinstance(row, Mapping) for row in playback):
        raise RuntimeError("mdblist_status_invalid_playback")
    return playback


def stored_lists(data):
    if data is None or not isinstance(data.get("playback"), list) or any(not isinstance(row, Mapping) for row in data["playback"]):
        return None
    result = {}
    for name in LISTS:
        rows = data.get(name)
        if not isinstance(rows, list) or any(not isinstance(pair, list) or len(pair) != 2 or not isinstance(pair[1], Mapping)
                                             for pair in rows):
            return None
        result[name] = [(str(bucket), row) for bucket, row in rows]
    return result, data["playback"]


def read_lists(adapter, client, acts):
    path = account_state_file(adapter, "mdblist_status.lists")
    stamps = activity_stamps(acts, LIST_STAMPS)
    found = stored_lists(load_activity_cache(adapter, path, stamps))
    if found is not None:
        return found
    read_at = time.time()
    lists = {name: status_pages(client, url, **params) for name, (url, params) in LISTS.items()}
    playback = playback_rows(client)
    save_activity_cache(path, acts, stamps, {**{name: [list(pair) for pair in rows] for name, rows in lists.items()},
                                             "playback": playback}, read_at=read_at)
    return lists, playback


def states(client, titles):
    result = {}
    for kind in ("movie", "show"):
        ids = [int(item["ids"]["tmdb"]) for item in titles.values() if item["type"] == kind]
        for start in range(0, len(ids), 100):
            batch = ids[start:start + 100]
            response = client.post(BASE + f"/sync/state/{kind}/tmdb", json={"ids": batch})
            response.raise_for_status()
            data = response.json()
            if (not isinstance(data, Mapping) or data.get("type") != kind or data.get("provider") != "tmdb"
                    or data.get("not_found") != [] or not isinstance(data.get("items"), list)):
                raise RuntimeError("mdblist_status_invalid_state")
            seen = set()
            for row in data["items"]:
                if (not isinstance(row, Mapping) or type(row.get("id")) is not int or row["id"] not in batch
                        or row["id"] in seen or type(row.get("watched")) is not bool or type(row.get("watchlist")) is not bool):
                    raise RuntimeError("mdblist_status_invalid_state")
                if kind == "show" and (any(k not in row or (row[k] is not None and type(row[k]) is not bool)
                                           for k in ("inprogress", "completed", "has_unwatched_aired"))
                        or any(k not in row or (row[k] is not None and (type(row[k]) is not int or row[k] < 0))
                               for k in ("watched_episode_count", "total_episodes_aired"))):
                    seen.add(row["id"])
                    result[f"{kind}:{row['id']}"] = {"_cw_skipped": "mdblist_status_invalid_progress"}
                    continue
                seen.add(row["id"])
                result[f"{kind}:{row['id']}"] = row
            if seen != set(batch):
                raise RuntimeError("mdblist_status_incomplete_state")
    return result


def owner(bucket, row):
    try:
        return title(bucket, row)[0]
    except RuntimeError as exc:
        if str(exc) != "mdblist_status_missing_identity":
            raise
        return None


def owned_digests(lists, playback):
    result = {}
    for name in PROTECTED[:-1]:
        for bucket, row in lists[name]:
            result.setdefault(owner(bucket, row), {}).setdefault(name, []).append(digest((bucket, preserved(row))))
    for row in playback:
        bucket = "movies" if row.get("type") == "movie" else "episodes"
        value = digest(preserved({k: v for k, v in row.items() if k != "progress" or "progress_at_update" not in row}))
        result.setdefault(owner(bucket, row), {}).setdefault("playback", []).append(value)
    return result


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "shows": Capabilities(frozenset({Status.PLANNED, Status.WATCHING, Status.COMPLETED, Status.ON_HOLD, Status.DROPPED}),
                              frozenset({Status.WATCHING, Status.ON_HOLD, Status.DROPPED})),
        "movies": Capabilities(frozenset({Status.PLANNED, Status.COMPLETED}), frozenset()),
    }
    effects = {
        "dropped": "Sets MDBList's Dropped flag on an existing partly watched show. No watches or Watchlist entries are created.",
        "on_hold": "Puts an existing partly watched show On Hold in MDBList. No watches or Watchlist entries are created.",
        "watching": "Restores a Dropped or On Hold show with verified incomplete progress. Dropped seasons and completed titles are preserved.",
        "completed": "Read from explicit completed state. Caught-up returning shows are not Completed. Completion writes are unavailable.",
    }
    statuses = {status.value: status for status in Status}

    def adapter(self):
        from providers.sync._mod_MDBLIST import MDBLISTModule
        return MDBLISTModule(self.cfg)

    def read(self):
        adapter = self.adapter()
        client = adapter.client
        raw = feed(client)
        before = activities(client, raw)
        lists, playback = read_lists(adapter, client, raw)
        watched, plays, watchlist = lists["watched"], lists["plays"], lists["watchlist"]
        dropped, seasons = lists["dropped"], lists["seasons"]
        if (any(bucket not in {"movies", "shows"} for bucket, _ in watchlist)
                or any(bucket != "shows" for bucket, _ in dropped)
                or any(bucket != "seasons" for bucket, _ in seasons)):
            raise RuntimeError("mdblist_status_invalid_bucket")
        titles, listed, hidden, season_hidden, held = {}, set(), set(), set(), set()
        bad = {}
        for rows, membership in ((watched, None), (plays, None), (watchlist, listed), (dropped, hidden), (seasons, season_hidden)):
            for bucket, row in rows:
                found = self.identify(bucket, row)
                if found is None:
                    continue
                key, item = found
                titles[key] = item
                if membership is not None:
                    if membership is not season_hidden and key in membership:
                        bad[key] = "mdblist_status_duplicate_title"
                    membership.add(key)
                    if membership is hidden and row.get("on_hold") is True:
                        held.add(key)
        counts, regular = Counter(), Counter()
        play_ids = set()
        for bucket, row in plays:
            found = self.identify(bucket, row)
            if found is None:
                continue
            key, _ = found
            if bucket not in {"movies", "episodes"} or not row.get("play_id") or row["play_id"] in play_ids or not row.get("watched_at"):
                bad[key] = "mdblist_status_invalid_play"
                continue
            play_ids.add(row["play_id"])
            episode_id = ((row.get("episode") or {}).get("ids") or {}).get("tmdb")
            if bucket == "episodes" and not episode_id:
                bad[key] = "mdblist_status_missing_episode"
                continue
            counts[key] += 1
            season = (row.get("episode") or {}).get("season")
            if bucket != "episodes" or str(row.get("season") if season is None else season) != "0":
                regular[key] += 1
        active = {found[0] for found in (self.identify("movies" if row.get("type") == "movie" else "episodes", row) for row in playback) if found}
        protected = owned_digests(lists, playback)
        shared = {name: sorted(rows) for name, rows in protected.get(None, {}).items()}
        native_states = states(client, titles)
        result = {}
        for key, item in titles.items():
            state = native_states[key]
            show = item["type"] == "show"
            code = bad.get(key) or state.get("_cw_skipped") or ("mdblist_status_watchlist_changed" if state["watchlist"] != (key in listed) else "")
            if code:
                result[key] = skipped(key, "shows" if show else "movies", item, code)
                continue
            aired, watched_count = state.get("total_episodes_aired"), state.get("watched_episode_count")
            partial = (show and type(aired) is int and type(watched_count) is int and 0 < watched_count < aired
                       and state.get("inprogress") is True and state.get("completed") is not True
                       and (state.get("has_unwatched_aired") is True or (key in hidden and state.get("has_unwatched_aired") is None)))
            completed = state.get("completed") is True if show else state["watched"]
            caught_up = (show and state["watched"] and type(aired) is int and type(watched_count) is int and watched_count >= aired
                         and state.get("has_unwatched_aired") is not True and state.get("completed") is not True)
            untracked = not state["watched"] and not regular[key]
            native = ("planned" if key in listed else "dropped_seasons" if key in season_hidden else
                      "completed" if completed else "on_hold" if key in held else "dropped" if key in hidden else
                      "watching" if partial and state["watched"] and counts[key] else
                      "caught_up" if caught_up else "untracked" if untracked else "unknown")
            own = protected.get(key, {})
            obs = observation(native, self.statuses, {**{name: sorted(own.get(name, [])) for name in PROTECTED},
                                                      "shared": shared,
                                                      "state": {k: v for k, v in state.items() if k != "has_unwatched_aired"}},
                              watchlisted=key in listed)
            result[key] = Record(key, "shows" if show else "movies", item, obs,
                {"partial": partial, "completed": completed, "has_history": bool(counts[key]) and state["watched"],
                 "has_playback": key in active, "dropped_seasons": key in season_hidden})
        if before != activities(client):
            raise RuntimeError("mdblist_status_snapshot_changed")
        return result

    def identify(self, bucket, row):
        try:
            return title(bucket, row)
        except RuntimeError as exc:
            if str(exc) != "mdblist_status_missing_identity":
                raise
            self.skip_unidentified(str(exc))
            return None

    def blockers(self, record, desired):
        if record.observation.watchlisted or record.observation.status == Status.PLANNED:
            return ("Watchlisted titles are preserved.",)
        if record.raw.get("completed") or record.observation.status == Status.COMPLETED:
            return ("Existing completion is preserved.",)
        if record.raw.get("dropped_seasons"):
            return ("This show has dropped seasons; its status is left unchanged.",)
        if record.raw.get("has_playback"):
            return ("This title has playback in progress; its status is left unchanged.",)
        if not record.raw.get("partial") or not record.raw.get("has_history"):
            return ("This transition requires existing, verified incomplete watched progress.",)
        if desired == Status.WATCHING and record.observation.status not in (Status.DROPPED, Status.ON_HOLD):
            return ("Watching can only restore an existing Dropped or On Hold show.",)
        return super().blockers(record, desired)

    def write(self, record, desired):
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries):
        adapter = self.adapter()

        def row(record, desired):
            if desired not in self.capabilities[record.media].writable or self.blockers(record, desired):
                raise RuntimeError("mdblist_status_transition_blocked")
            show: dict[str, Any] = {"ids": {"tmdb": int(record.item["ids"]["tmdb"])}}
            if desired == Status.DROPPED:
                show["on_hold"] = False
            return {Status.WATCHING: "/sync/dropped/remove", Status.ON_HOLD: "/sync/onhold"}.get(desired, "/sync/dropped"), show

        def send(path, rows):
            drop_activity_cache(account_state_file(adapter, "mdblist_status.lists"))
            response = adapter.client.post(BASE + path, json={"shows": rows}, max_retries=0)
            response.raise_for_status()
            body = response.json()
            expected = ("removed", "deleted") if path.endswith("/remove") else ("updated",)
            if not isinstance(body, Mapping) or not any(isinstance(body.get(key), Mapping) for key in expected):
                raise RuntimeError("mdblist_status_write_rejected")
            return echo_failures(rows, RuntimeError("mdblist_status_write_rejected"), *(body.get(key) for key in ("errors", "error", "not_found")))

        return write_batches(entries, row, send, size=SHOW_BATCH_LIMIT)
