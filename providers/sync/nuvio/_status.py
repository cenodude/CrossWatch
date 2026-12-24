# providers/sync/nuvio/_status.py
# CrossWatch - Nuvio library statuses as a status mapping source and On hold or Dropped writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from cw_platform.interactive_reads import use_review_reads
from cw_platform.run_control import raise_if_cancelled
from cw_platform.status_mapping import Capabilities, Status
from providers.sync._status_mapping import NativeStatusAdapter, Record, StatusWriteNotSent, observation, write_batches

from ._common import (
    NuvioError, library_lock, make_item, on_watchlist, pull_library_rows, pull_library_title_rows, rpc, selected_profile_id, to_int,
)
from ._history import add_tmdb_ids

WRITE_BATCH = 500
_NATIVE = {Status.ON_HOLD: "hold", Status.DROPPED: "dropped"}
_CONTENT_FIELDS = ("name", "poster", "background", "description", "release_info", "imdb_rating", "genres", "addon_base_url", "logo")
_SERVER_FIELDS = ("id", "user_id", "profile_id", "created_at", "updated_at")


def _native_status(row: Mapping[str, Any]) -> str:
    return "plantowatch" if on_watchlist(row) else str(row.get("status") or "").strip().lower()


def _identity(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row.get("content_type") or "").strip(), str(row.get("content_id") or "").strip()


def _protected(row: Mapping[str, Any]) -> dict[str, Any]:
    return {"added_at": to_int(row.get("added_at")) or 0, "filled": [field for field in _CONTENT_FIELDS if row.get(field) not in (None, "", [])]}


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "movies": Capabilities(frozenset(Status), frozenset({Status.DROPPED})),
        "shows": Capabilities(frozenset(Status), frozenset({Status.ON_HOLD, Status.DROPPED})),
    }
    effects = {
        "watching": "Nuvio sets Watching itself from your plays.",
        "completed": "Nuvio sets Completed itself once everything is watched.",
    }
    notice = ("Nuvio accepts On hold and Dropped for shows and Dropped for movies, only for titles already in the Nuvio library. "
              "Watching and Completed are set by Nuvio itself.")
    statuses = {"plantowatch": Status.PLANNED, "watching": Status.WATCHING, "hold": Status.ON_HOLD,
                "dropped": Status.DROPPED, "completed": Status.COMPLETED}

    def adapter(self):
        from providers.sync._mod_NUVIO import NUVIOModule
        return NUVIOModule(self.cfg)

    def read(self) -> dict[str, Record]:
        adapter = self.adapter()
        try:
            with use_review_reads(None):
                rows = pull_library_rows(adapter)
        except NuvioError as exc:
            raise RuntimeError("nuvio_status_read_failed") from exc
        if rows and not any("status" in row for row in rows):
            raise RuntimeError("nuvio_status_not_supported")
        out: dict[str, Record] = {}
        for row in rows:
            content_type, content_id = _identity(row)
            item = make_item(content_id=content_id, content_type=content_type, title=row.get("name"), year=row.get("release_info"))
            if item is None or content_type.lower() not in {"movie", "series", "show"}:
                self.skip_unidentified("nuvio_status_missing_identity")
                continue
            item["_nuvio_content_id"] = content_id
            native = _native_status(row)
            obs = observation(native, self.statuses, _protected(row), watchlisted=native == "plantowatch")
            key = f"{content_type}:{content_id}"
            out[key] = Record(key, "movies" if item["type"] == "movie" else "shows", item, obs,
                              {"content_type": content_type, "content_id": content_id})
        tracked = (record.item for record in out.values() if record.observation.status != Status.PLANNED)
        add_tmdb_ids(adapter, tracked, lambda _done: raise_if_cancelled(), 0)
        return out

    def blockers(self, record: Record, desired: Status) -> tuple[str, ...]:
        if desired not in self.capabilities[record.media].writable:
            return ("Nuvio sets this status itself.",)
        return super().blockers(record, desired)

    def write(self, record: Record, desired: Status) -> None:
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries: list[tuple[Record, Status]]) -> list[BaseException | None]:
        def row(record: Record, desired: Status) -> tuple[str, tuple[Record, Status]]:
            if self.blockers(record, desired):
                raise RuntimeError("nuvio_status_transition_blocked")
            return "library", (record, desired)

        adapter = self.adapter()

        def send(_key: str, batch: list[tuple[Record, Status]]) -> dict[int, Exception]:
            with library_lock(adapter):
                try:
                    current = {_identity(found): found for found in pull_library_title_rows(adapter, {record.raw["content_id"] for record, _ in batch})}
                except NuvioError:
                    return {position: StatusWriteNotSent("nuvio_status_not_sent") for position in range(len(batch))}
                failed: dict[int, Exception] = {}
                payloads: list[dict[str, Any]] = []
                now = int(time.time() * 1000)
                for position, (record, desired) in enumerate(batch):
                    found = current.get((record.raw["content_type"], record.raw["content_id"]))
                    if found is None or _native_status(found) != record.observation.native_status:
                        failed[position] = StatusWriteNotSent("nuvio_status_changed")
                        continue
                    payloads.append({**{key: value for key, value in found.items() if key not in _SERVER_FIELDS},
                                     "status": _NATIVE[desired], "status_updated_at": max(now, (to_int(found.get("status_updated_at")) or 0) + 1)})
                if payloads:
                    rpc(adapter, "sync_push_library_items", {"p_profile_id": selected_profile_id(adapter), "p_items": payloads})
                return failed

        return write_batches(entries, row, send, size=WRITE_BATCH)
