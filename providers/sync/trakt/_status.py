# providers/sync/trakt/_status.py
# CrossWatch - Trakt dropped-show mapping with preserved watched progress.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
import hashlib
import threading
import time
from datetime import datetime, timezone
from collections import Counter, defaultdict
from collections.abc import Mapping
from typing import Any

from cw_platform.status_mapping import Capabilities, Observation, ReadState, Status
from providers.sync._pagination import page_numbers
from providers.sync._status_mapping import NativeStatusAdapter, Record, digest, echo_failures, observation, skipped, write_batches
from ._common import (TraktPager, _pair_scope, _read_json, _write_json, account_state_file, fetch_user_settings, headers_for_adapter,
                      history_removed_at, real_total, removed_history_ids, state_file)


BASE = "https://api.trakt.tv"
MAX_AGE = 86400
WRITE_BATCH = 500
ENDED_PROGRESS_MAX_AGE = 7 * 86400
LISTS = {
    "history": ("/sync/history", {"extended": "full"}, (("movies", "watched_at"), ("episodes", "watched_at"))),
    "watchlist": ("/sync/watchlist", {}, (("watchlist", "updated_at"), ("movies", "watchlisted_at"), ("shows", "watchlisted_at"))),
    "dropped": ("/users/hidden/dropped", {"type": "show", "extended": "full"}, (("shows", "dropped_at"),)),
    "ratings": ("/sync/ratings", {}, (("movies", "rated_at"), ("shows", "rated_at"), ("seasons", "rated_at"), ("episodes", "rated_at"))),
    "playback": ("/sync/playback", {}, (("movies", "paused_at"), ("episodes", "paused_at"))),
    "notes": ("/users/me/notes/all", {}, (("notes", "updated_at"),)),
}
PROTECTED = ("history", "watchlist", "ratings", "playback", "notes")
DELTA_MARGIN = 300
_STATUS_LOCK = threading.Lock()


def object_read(adapter, path, **kwargs):
    response = adapter.client.get(BASE + path, **kwargs)
    response.raise_for_status()
    value = response.json()
    if not isinstance(value, Mapping):
        raise RuntimeError("trakt_status_invalid_object")
    return value


def read_pages(adapter, path, **params) -> list[Mapping[str, Any]]:
    pager = TraktPager("status")
    result: list[Mapping[str, Any]] = []
    expected_pages = 0
    counts: list[int] = []
    for page in page_numbers():
        response = adapter.client.get(BASE + path, params={**params, "page": page, "limit": 250})
        rows = pager.read(response, page)
        if any(not isinstance(row, Mapping) for row in rows):
            raise RuntimeError("trakt_status_invalid_row")
        headers = {str(k).lower(): v for k, v in response.headers.items()}
        try:
            current = (int(headers["x-pagination-page-count"]), int(headers["x-pagination-item-count"]))
            actual = int(headers["x-pagination-page"])
        except (KeyError, TypeError, ValueError):
            raise RuntimeError("trakt_status_missing_pagination") from None
        if actual != page or min(current) < 0:
            raise RuntimeError("trakt_status_snapshot_changed")
        expected_pages = max(expected_pages, current[0])
        if rows:
            counts.append(current[1])
        if len(set(counts[:-1])) > 1:
            raise RuntimeError("trakt_status_snapshot_changed")
        result.extend(rows)
        if not rows or pager.last(response, page, rows):
            if page < expected_pages or len(result) != (counts[-1] if counts else current[1]):
                raise RuntimeError("trakt_status_incomplete_read")
            return result
    raise RuntimeError("trakt_status_incomplete_read")


def title(row):
    kind = "show" if isinstance(row.get("show"), Mapping) else "movie"
    media = row.get(kind)
    if not isinstance(media, Mapping):
        raise RuntimeError("trakt_status_missing_identity")
    ids = media.get("ids")
    if not isinstance(ids, Mapping):
        raise RuntimeError("trakt_status_missing_identity")
    ident = str(ids.get("trakt") or "")
    if not ident.isdigit():
        raise RuntimeError("trakt_status_missing_identity")
    return f"{kind}:{ident}", {"type": kind, "title": media.get("title"),
        "ids": {key: str(value) for key, value in ids.items() if key in {"trakt", "tmdb", "tvdb", "imdb"} and value}}, media


def preserved_row(row):
    result = dict(row)
    for kind in ("movie", "show", "season", "episode"):
        if isinstance(result.get(kind), Mapping):
            result[kind] = {key: value for key, value in result[kind].items() if key in {"ids", "season", "number"}}
    return result


def compact_row(row):
    result = dict(row)
    for kind in ("movie", "show", "season", "episode"):
        if isinstance(result.get(kind), Mapping):
            result[kind] = {key: value for key, value in result[kind].items() if key in {"ids", "season", "number", "title", "status"}}
    return result


def stamps(activities, fields):
    return [[section, field, (activities.get(section) or {}).get(field)] for section, field in fields]


def owner(row):
    try:
        return title(row)[0]
    except RuntimeError as exc:
        if str(exc) != "trakt_status_missing_identity":
            raise
        return None


def owned_digests(lists):
    result = {}
    for name in PROTECTED:
        for row in lists[name]:
            result.setdefault(owner(row), {}).setdefault(name, []).append(digest(preserved_row(row)))
    return result


def epoch(value):
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except (TypeError, ValueError):
        return None


def history_total(adapter):
    def get(page, limit):
        response = adapter.client.get(BASE + "/sync/history", params={"page": page, "limit": limit})
        response.raise_for_status()
        return response

    return real_total(get)


def history_delta(adapter, rows):
    if not rows or any(not row.get("id") for row in rows):
        return None
    newest = max((epoch(row.get("watched_at")) or 0 for row in rows), default=0)
    if newest <= 0:
        return None
    start = datetime.fromtimestamp(newest - DELTA_MARGIN, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    merged = {row["id"]: row for row in rows}
    for row in read_pages(adapter, "/sync/history", extended="full", start_at=start):
        if not row.get("id"):
            return None
        merged[row["id"]] = compact_row(row)
    if history_total(adapter) != len(merged):
        return None
    return sorted(merged.values(), key=lambda row: (str(row.get("watched_at") or ""), row["id"]), reverse=True)


def bulk_progress(adapter):
    result = {}
    for row in read_pages(adapter, "/sync/progress/watched"):
        progress = row.get("progress")
        ident = str(((row.get("show") or {}).get("ids") or {}).get("trakt") or "")
        if ident and isinstance(progress, Mapping) and progress.get("hidden") == 0:
            result[ident] = dict(progress)
    return result


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "shows": Capabilities(frozenset({Status.PLANNED, Status.WATCHING, Status.COMPLETED, Status.DROPPED}),
                              frozenset({Status.WATCHING, Status.DROPPED})),
        "movies": Capabilities(frozenset({Status.PLANNED, Status.COMPLETED}), frozenset()),
    }
    effects = {
        "watching": "Restores a Dropped show only when its existing aired-episode progress is incomplete. No watches are added.",
        "dropped": "Uses Trakt's Dropped flag for partly watched shows. Watchlisted, completed and rewatching titles are preserved.",
        "completed": "Read from ended-series watched progress; caught-up returning shows are not Completed. Completion writes are unavailable.",
    }
    statuses = {status.value: status for status in Status}

    def adapter(self):
        from providers.sync._mod_TRAKT import TRAKTModule
        return TRAKTModule(self.cfg, connect=False)

    def cache_key(self):
        raw = self.cfg.get("trakt")
        block = raw if isinstance(raw, Mapping) else {}
        identity = f"{self.cfg.get('_cw_provider_instance') or 'default'}|{block.get('access_token') or ''}"
        return hashlib.sha256(identity.encode()).hexdigest()

    def account_key(self, adapter):
        instance = str(self.cfg.get("_cw_provider_instance") or "default")
        token = self.cache_key()[:20]
        try:
            settings = fetch_user_settings(adapter.client.session, headers_for_adapter(adapter),
                                           timeout=float(getattr(adapter.cfg, "timeout", 15.0) or 15.0),
                                           max_retries=int(getattr(adapter.cfg, "max_retries", 3) or 3))
        except Exception:
            settings = None
        user = settings.get("user") if isinstance(settings, Mapping) else None
        user = user if isinstance(user, Mapping) else {}
        raw_ids = user.get("ids")
        ids = raw_ids if isinstance(raw_ids, Mapping) else {}
        account = str(ids.get("uuid") or ids.get("slug") or user.get("username") or "").strip()
        known_path = account_state_file("trakt_accounts.json")
        with _STATUS_LOCK:
            known = _read_json(known_path, account_wide=True)
            known = known if isinstance(known, Mapping) else {}
            entry = known.get(instance)
            if account:
                if entry != {"token": token, "account": account}:
                    _write_json(known_path, {**known, instance: {"token": token, "account": account}}, account_wide=True)
            elif isinstance(entry, Mapping) and entry.get("token") == token:
                account = str(entry.get("account") or "").strip()
        if not account:
            return self.cache_key()
        identity = f"{instance}|account:{account}"
        return hashlib.sha256(identity.encode()).hexdigest()

    def read(self):
        adapter = self.adapter()
        now = time.time()
        before = object_read(adapter, "/sync/last_activities")
        if not before.get("all"):
            raise RuntimeError("trakt_status_invalid_activities")
        cache_id = self.account_key(adapter)
        path_file = account_state_file(f"trakt_status.{cache_id[:20]}.json")
        legacy = f"trakt_status.{self.cache_key()[:20]}"
        moved = False
        with _STATUS_LOCK:
            cache = self.stored(path_file)
            if not cache["lists"] and account_state_file(f"{legacy}.json") != path_file:
                cache = self.stored(account_state_file(f"{legacy}.json"))
                moved = bool(cache["lists"])
            if not cache["lists"] and _pair_scope() is not None:
                cache = self.stored(state_file(f"{legacy}.json"))
                moved = True
        fetched = False
        lists = {}
        for name, (path, params, fields) in LISTS.items():
            marker = stamps(before, fields)
            entry = cache["lists"].get(name) or [None, 0.0, []]
            fresh = 0 < entry[1] <= now
            if fresh and entry[0] == marker:
                lists[name] = entry[2]
                continue
            rows = None
            if fresh and name == "history" and history_removed_at() < entry[1]:
                removed = removed_history_ids()
                rows = history_delta(adapter, [row for row in entry[2] if str(row.get("id")) not in removed])
            if rows is None:
                rows = [compact_row(row) for row in read_pages(adapter, path, **params)]
                cache["lists"][name] = [marker, now, rows]
            else:
                cache["lists"][name] = [marker, entry[1], rows]
            lists[name] = rows
            fetched = True
        history, watchlist, dropped = lists["history"], lists["watchlist"], lists["dropped"]
        playback = lists["playback"]
        protected = owned_digests(lists)
        shared = {name: sorted(rows) for name, rows in protected.get(None, {}).items()}
        titles, listed, hidden = {}, set(), set()
        counts = Counter()
        play_ids = defaultdict(list)
        bad = {}
        for rows, membership in ((history, None), (watchlist, listed), (dropped, hidden)):
            seen = set()
            for row in rows:
                found = self.identify(row)
                if found is None:
                    continue
                key, item, media = found
                titles[key] = (item, media)
                if membership is not None:
                    if membership is hidden and key in seen:
                        bad[key] = "trakt_status_duplicate_title"
                    seen.add(key)
                    membership.add(key)
                else:
                    if not row.get("id") or row["id"] in seen:
                        bad[key] = "trakt_status_invalid_history"
                        continue
                    seen.add(row["id"])
                    episode = row.get("episode") or {}
                    episode_id = (episode.get("ids") or {}).get("trakt")
                    if item["type"] == "show" and not episode_id:
                        bad[key] = "trakt_status_missing_episode"
                        continue
                    counts[key] += 1
                    play_ids[key].append(row["id"])
        active = {found[0] for found in map(self.identify, playback) if found}
        hidden_at = ((before.get("shows") or {}).get("hidden_at"), (before.get("seasons") or {}).get("hidden_at"))
        kept_progress = {}

        def cached_progress(key, media):
            entry = cache["progress"].get(key)
            marker = [sorted(str(value) for value in play_ids.get(key, ())), list(hidden_at)]
            ended = media.get("status") in {"ended", "canceled"}
            if entry and entry[0] == marker and 0 <= now - entry[1] < (ENDED_PROGRESS_MAX_AGE if ended else MAX_AGE):
                return entry
            return None

        shows = [key for key, (item, _) in titles.items() if item["type"] == "show" and key not in bad]
        stale = [key for key in shows if cached_progress(key, titles[key][1]) is None]
        bulk = bulk_progress(adapter) if len(stale) > max(1, -(-len(shows) // 250)) else {}
        result = {}
        for key, (item, media) in titles.items():
            kind = "shows" if item["type"] == "show" else "movies"
            if key in bad:
                result[key] = skipped(key, kind, item, bad[key])
                continue
            progress = {}
            partial = completed = False
            repeat = False
            if item["type"] == "show":
                entry = cached_progress(key, media)
                if entry:
                    progress = copy.deepcopy(entry[2])
                    kept_progress[key] = entry
                else:
                    marker = [sorted(str(value) for value in play_ids.get(key, ())), list(hidden_at)]
                    progress = bulk.get(item["ids"]["trakt"]) or object_read(adapter, f"/shows/{item['ids']['trakt']}/progress/watched",
                                                                            params={"hidden": "true", "specials": "false"})
                    kept_progress[key] = [marker, now, copy.deepcopy(progress)]
                    fetched = True
                aired, watched = progress.get("aired"), progress.get("completed")
                if (type(aired) is not int or type(watched) is not int or aired < 0 or watched < 0
                        or watched > aired or "reset_at" not in progress or not isinstance(progress.get("seasons", []), list)):
                    result[key] = skipped(key, kind, item, "trakt_status_invalid_progress")
                    continue
                partial = 0 < watched < aired
                completed = aired > 0 and watched == aired and media.get("status") in {"ended", "canceled"}
                repeat = bool(progress["reset_at"])
            else:
                completed = bool(counts[key])
            native = ("planned" if key in listed else "dropped" if key in hidden else
                      "completed" if completed else "watching" if partial else "unknown")
            own = protected.get(key, {})
            obs = observation(native, self.statuses, {**{name: sorted(own.get(name, [])) for name in PROTECTED},
                                                      "shared": shared, "progress": progress},
                              watchlisted=key in listed, rewatching=repeat)
            if native == "unknown":
                obs = Observation(ReadState.UNKNOWN, native_status="caught_up_or_untracked")
            result[key] = Record(key, "shows" if item["type"] == "show" else "movies", item, obs,
                                 {"partial": partial, "completed": completed, "has_history": bool(counts[key]), "has_playback": key in active})
        if fetched and before != object_read(adapter, "/sync/last_activities"):
            raise RuntimeError("trakt_status_snapshot_changed")
        if fetched or moved or kept_progress != cache["progress"]:
            with _STATUS_LOCK:
                written = _write_json(path_file, {"version": 1, "lists": cache["lists"], "progress": kept_progress}, account_wide=True)
                token_file = account_state_file(f"{legacy}.json")
                if written and (moved or (token_file != path_file and token_file.exists())):
                    for old in path_file.parent.glob(f"{legacy}*.json"):
                        if old == path_file:
                            continue
                        try:
                            old.unlink(missing_ok=True)
                        except OSError:
                            pass
        return result

    @staticmethod
    def stored(path):
        doc = _read_json(path, account_wide=True)
        if (not isinstance(doc, Mapping) or doc.get("version") != 1 or not isinstance(doc.get("lists"), Mapping)
                or not isinstance(doc.get("progress"), Mapping)):
            return {"lists": {}, "progress": {}}
        return {"lists": dict(doc["lists"]), "progress": dict(doc["progress"])}

    def identify(self, row):
        try:
            return title(row)
        except RuntimeError as exc:
            if str(exc) != "trakt_status_missing_identity":
                raise
            self.skip_unidentified(str(exc))
            return None

    def blockers(self, record, desired):
        obs = record.observation
        if obs.state != ReadState.PRESENT or obs.watchlisted or obs.status == Status.PLANNED:
            return ("Watchlisted or unknown Trakt states are preserved.",)
        if record.raw.get("completed") or obs.status == Status.COMPLETED:
            return ("Existing completion is preserved.",)
        if record.raw.get("has_playback"):
            return ("This title has playback in progress; its status is left unchanged.",)
        if not record.raw.get("partial") or not record.raw.get("has_history"):
            return ("This transition requires existing, incomplete watched progress.",)
        if desired == Status.WATCHING and obs.status != Status.DROPPED:
            return ("Watching can only restore an existing Dropped show.",)
        return super().blockers(record, desired)

    def write(self, record, desired):
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries):
        client = self.adapter().client

        def row(record, desired):
            if desired not in self.capabilities[record.media].writable or self.blockers(record, desired):
                raise RuntimeError("trakt_status_transition_blocked")
            return desired == Status.WATCHING, {"ids": {"trakt": int(record.item["ids"]["trakt"])}}

        def send(restore, rows):
            response = client.post(BASE + "/users/hidden/dropped" + ("/remove" if restore else ""), json={"shows": rows}, max_retries=1)
            response.raise_for_status()
            body = response.json()
            if not isinstance(body, Mapping) or not isinstance(body.get("deleted" if restore else "added"), Mapping):
                raise RuntimeError("trakt_status_write_rejected")
            return echo_failures(rows, RuntimeError("trakt_status_write_rejected"), *(body.get(key) for key in ("not_found", "error", "errors")))

        return write_batches(entries, row, send, size=WRITE_BATCH)
