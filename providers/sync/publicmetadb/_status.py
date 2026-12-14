# providers/sync/publicmetadb/_status.py
# CrossWatch - PublicMetaDB Dropped list status mappings.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping
from urllib.parse import quote

from cw_platform.status_mapping import Capabilities, Status
from providers.sync._status_mapping import NativeStatusAdapter, Record, digest, observation
from ._common import paged_items


BASE = "/api/external"


def title(row):
    media = row.get("media_type")
    ident = row.get("tmdb_id")
    if media not in {"tv", "movie"} or type(ident) is not int or ident <= 0:
        raise RuntimeError("publicmetadb_status_invalid_identity")
    kind = "show" if media == "tv" else "movie"
    return f"{kind}:{ident}", {"type": kind, "title": row.get("title") or row.get("name") or "", "ids": {"tmdb": str(ident)}}


def snapshot(adapter):
    result = {name: paged_items(adapter, BASE + "/" + name, per_page=500, what="status", strict=True)
              for name in ("watched", "resume", "dropped", "lists")}
    ids: list[str] = []
    for row in result["lists"]:
        ident = row.get("id")
        if not isinstance(ident, str) or not ident:
            raise RuntimeError("publicmetadb_status_invalid_lists")
        ids.append(ident)
    if len(ids) != len(set(ids)):
        raise RuntimeError("publicmetadb_status_invalid_lists")
    for ident in ids:
        name = f"lists/{quote(ident, safe='')}/items"
        result[name] = paged_items(adapter, BASE + "/" + name, per_page=500, what="status", strict=True)
    for name, rows in result.items():
        if name == "dropped" or name.endswith("/items"):
            keys = [title(row)[0] for row in rows]
        else:
            keys = [row.get("id") for row in rows]
        if any(not isinstance(key, str) or not key for key in keys) or len(keys) != len(set(keys)):
            raise RuntimeError("publicmetadb_status_duplicate_or_missing_identity")
    return result


def title_fingerprints(data):
    owned = defaultdict(lambda: defaultdict(list))
    for name, rows in data.items():
        if name in {"dropped", "lists"}:
            continue
        for row in rows:
            try:
                key = title(row)[0]
            except RuntimeError:
                key = None
            owned[key][name].append(digest(row))
    shared = owned.get(None, {})

    def protected(key):
        own = owned.get(key, {})
        return {name: sorted(own.get(name, []) + shared.get(name, [])) for name in sorted(set(own) | set(shared))}

    return protected


def watchlists(adapter, rows):
    cfg = adapter.config.get("publicmetadb") or {}
    configured = str(cfg.get("watchlist_list_id") or "").strip()
    if configured and configured not in {row["id"] for row in rows}:
        raise RuntimeError("publicmetadb_status_missing_watchlist")
    name = str(cfg.get("watchlist_name") or "Watchlist").strip().lower()
    matches = [row["id"] for row in rows if str(row.get("name") or "").strip().lower() == name]
    typed = [row["id"] for row in rows if row.get("type") == "watchlist"]
    fallback = [row["id"] for row in rows if str(row.get("name") or "").strip().lower() in {"watchlist", "crosswatch", "crosswatch watchlist"}]
    candidates = [configured] if configured else matches or typed or fallback
    if len(candidates) > 1:
        raise RuntimeError("publicmetadb_status_ambiguous_watchlist")
    return set(candidates) | set(typed)


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "shows": Capabilities(frozenset({Status.PLANNED, Status.WATCHING, Status.DROPPED}), frozenset({Status.WATCHING, Status.DROPPED})),
        "movies": Capabilities(frozenset({Status.PLANNED, Status.COMPLETED}), frozenset()),
    }
    effects = {
        "dropped": "Adds a show with plays to the PublicMetaDB Dropped list. History, resume points and Watchlist stay unchanged.",
        "watching": "Removes a show from the PublicMetaDB Dropped list. Nothing else changes.",
        "completed": "Read-only for movies with plays. Movie status writes are unavailable.",
    }
    statuses = {status.value: status for status in Status}

    def adapter(self):
        from providers.sync._mod_PUBLICMETADB import PUBLICMETADBModule
        return PUBLICMETADBModule(self.cfg)

    def read(self):
        adapter = self.adapter()
        data = snapshot(adapter)
        titles, hidden, listed, active = {}, set(), set(), set()
        counts = Counter()
        for row in data["watched"]:
            found = self.identify(row)
            if found is None:
                continue
            key, item = found
            titles[key] = item
            counts[key] += 1
        for name, target in (("dropped", hidden), ("resume", active)):
            for row in data[name]:
                found = self.identify(row)
                if found is None:
                    continue
                key, item = found
                titles[key] = item
                target.add(key)
        for ident in watchlists(adapter, data["lists"]):
            for row in data[f"lists/{quote(ident, safe='')}/items"]:
                found = self.identify(row)
                if found is None:
                    continue
                key, item = found
                titles[key] = item
                listed.add(key)
        protected = title_fingerprints(data)
        result = {}
        for key, item in titles.items():
            show = item["type"] == "show"
            native = ("planned" if key in listed else "dropped" if show and key in hidden else
                      "untracked" if not counts[key] else "watching" if show else "completed")
            obs = observation(native, self.statuses, protected(key), watchlisted=key in listed)
            result[key] = Record(key, "shows" if show else "movies", item, obs,
                                 {"has_history": bool(counts[key]), "has_playback": key in active})
        return result

    def identify(self, row):
        try:
            return title(row)
        except RuntimeError as exc:
            if str(exc) != "publicmetadb_status_invalid_identity":
                raise
            self.skip_unidentified(str(exc))
            return None

    def blockers(self, record, desired):
        if record.observation.watchlisted or record.observation.status == Status.PLANNED:
            return ("Watchlisted titles are preserved.",)
        if record.raw.get("has_playback"):
            return ("This title has playback in progress; its status is left unchanged.",)
        if desired == Status.WATCHING and record.observation.status != Status.DROPPED:
            return ("Watching can only restore an existing Dropped show.",)
        if desired == Status.DROPPED and not record.raw.get("has_history"):
            return ("Dropped needs existing plays on PublicMetaDB.",)
        return super().blockers(record, desired)

    def write(self, record, desired):
        if desired not in self.capabilities[record.media].writable or self.blockers(record, desired):
            raise RuntimeError("publicmetadb_status_transition_blocked")
        ident = int(record.item["ids"]["tmdb"])
        method, path, kwargs = ("DELETE", f"{BASE}/dropped/{ident}/tv", {}) if desired == Status.WATCHING else (
            "POST", BASE + "/dropped", {"json": {"tmdb_id": ident, "media_type": "tv"}})
        response = self.adapter().client.request(method, path, max_retries=1, **kwargs)
        response.raise_for_status()
        body = response.json()
        if not isinstance(body, Mapping) or body.get("success") is not True or body.get("error") or body.get("errors"):
            raise RuntimeError("publicmetadb_status_write_rejected")
