# providers/sync/punchplay/_status.py
# CrossWatch - PunchPlay interaction status reads and partial updates.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import secrets
import time

from cw_platform.status_mapping import Capabilities, Observation, ReadState, Status
from providers.sync._status_mapping import NativeStatusAdapter, Record, digest, observation, skipped, write_batches
from ._common import BULK_MAX_ITEMS, URL_BULK, classify_bulk_results, idempotency_key, punchplay_request, resource_pages, safe_json
from ._history import _row_data
from ._ratings import _to_minimal
from ._watchlist import build_index


IDENTITY_FIELDS = {"id"}
STATUS_FIELDS = {"showStatus", "show_status", "updatedAt", "updated_at", "changedAt"}
EMPTY_INTERACTION = {"watchedAt": None, "rating": None, "isFavourite": False, "wantToWatch": False}


def _title_of(row):
    kind = str(row.get("type") or row.get("kind") or "").lower()
    if kind == "movie":
        ident = row.get("tmdbId")
    elif kind == "show":
        ident = row.get("showTmdbId") or row.get("tmdbId")
    else:
        ident = row.get("showTmdbId")
    if kind not in {"movie", "show", "season", "episode"} or not str(ident or "").isdigit():
        return None
    return ("movie" if kind == "movie" else "show", str(ident))


class StatusAdapter(NativeStatusAdapter):
    creates_missing = True
    capabilities = {
        "shows": Capabilities(frozenset(Status), frozenset(Status) - {Status.PLANNED}),
        "movies": Capabilities(frozenset(Status) - {Status.ON_HOLD}, frozenset(Status) - {Status.PLANNED, Status.ON_HOLD}),
    }
    effects = {"completed": "Updates the Completed label only; no watched plays are created."}
    statuses = {"WATCHING": Status.WATCHING, "ON_HOLD": Status.ON_HOLD, "DROPPED": Status.DROPPED,
                "WATCHED": Status.COMPLETED, "PLANNING": Status.PLANNED}

    def adapter(self):
        from providers.sync._mod_PUNCHPLAY import PUNCHPLAYModule
        return PUNCHPLAYModule(self.cfg)

    def read(self):
        adapter = self.adapter()
        watchlist = build_index(adapter)
        listed = {(item["type"], str(item["ids"]["tmdb"])) for item in watchlist.values()}
        preserved = {}
        for resource in ("history", "playback"):
            for page in resource_pages(adapter, resource, feature="history:status"):
                for row in page:
                    preserved.setdefault(_title_of(row), {}).setdefault(resource, []).append(digest(row))
        self._listed, self._preserved = listed, preserved
        rows = {}
        for page in resource_pages(adapter, "interaction", feature="history:status"):
            for raw in page:
                entry = dict(_row_data(raw))
                item = _to_minimal(entry)
                if item is None:
                    self.skip_unidentified("punchplay_status_missing_identity")
                    continue
                if item["type"] not in {"movie", "show"}:
                    continue
                ident = str(item["ids"]["tmdb"])
                key = f"{item['type']}:{ident}"
                if key in rows:
                    rows[key] = skipped(key, "movies" if item["type"] == "movie" else "shows", item, "punchplay_status_duplicate_entry")
                    continue
                native = str(entry.get("showStatus") or entry.get("show_status") or "")
                membership = (item["type"], ident) in listed
                protected = {k: v for k, v in entry.items() if k not in STATUS_FIELDS | IDENTITY_FIELDS}
                protected["preserved"] = self._preserved_for(item["type"], ident)
                if not native and membership:
                    native = "PLANNING"
                obs = (observation(native, self.statuses, protected, watchlisted=membership) if native else
                       Observation(ReadState.ABSENT, protected_token=digest(protected), watchlisted=membership, rewatching=False))
                rows[key] = Record(key, "movies" if item["type"] == "movie" else "shows", item, obs, entry)
        return rows

    def missing_record(self, source, snapshot):
        ident = str((source.item.get("ids") or {}).get("tmdb") or "")
        if not ident.isdigit() or int(ident) <= 0 or not hasattr(self, "_preserved"):
            return None
        kind = "movie" if source.media == "movies" else "show"
        key = f"{kind}:{ident}"
        if key in snapshot:
            return snapshot[key]
        membership = (kind, ident) in self._listed
        protected = {"tmdbId": int(ident), "kind": kind, "mediaSource": "tmdb", "sourceId": int(ident), "scope": "title",
                     "season": 0, "episode": 0, **EMPTY_INTERACTION, "preserved": self._preserved_for(kind, ident)}
        obs = (observation("PLANNING", self.statuses, protected, watchlisted=True) if membership else
               Observation(ReadState.ABSENT, protected_token=digest(protected), watchlisted=False, rewatching=False))
        return Record(key, source.media, {"type": kind, "title": source.item.get("title"), "ids": {"tmdb": ident}}, obs, {})

    def _preserved_for(self, kind, ident):
        own, shared = self._preserved.get((kind, ident), {}), self._preserved.get(None, {})
        return {resource: sorted(own.get(resource, []) + shared.get(resource, [])) for resource in ("history", "playback")}

    def blockers(self, record, desired):
        if record.observation.rewatching:
            return ("Rewatching entries are preserved.",)
        return ()

    def write(self, record, desired):
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries):
        adapter = self.adapter()

        def row(record, desired):
            native = next(key for key, value in self.statuses.items() if value == desired)
            return "ratings", {"kind": record.item["type"], "tmdb_id": int(record.item["ids"]["tmdb"]), "show_status": native}

        def send(resource, payloads):
            body = {"items": payloads}
            key = idempotency_key(resource, body, operation_id=f"{time.time_ns()}-{secrets.token_hex(8)}")
            response = punchplay_request(adapter, "POST", URL_BULK.format(resource=resource), json=body, headers={"Idempotency-Key": key}, max_retries=1)
            response.raise_for_status()
            answer = safe_json(response)
            results = answer.get("results") if isinstance(answer, dict) else None
            parsed = classify_bulk_results(results, [{} for _ in payloads], {index: str(index) for index in range(len(payloads))})
            accepted = set(parsed["confirmed_keys"]) | set(parsed["skipped_keys"])
            return {index: RuntimeError("punchplay_status_write_rejected") for index in range(len(payloads)) if str(index) not in accepted}

        return write_batches(entries, row, send, size=BULK_MAX_ITEMS)
