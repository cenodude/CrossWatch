# providers/sync/movieparadise/_status.py
# CrossWatch - Movie Paradise library statuses as a read-only status mapping source
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from cw_platform.status_mapping import Capabilities, Observation, ReadState, Status
from providers.sync._status_mapping import NativeStatusAdapter, Record, digest, observation

from ._common import MovieParadiseSyncError, feed_snapshot, int_value, media_item, titles

_STATUS_FIELDS = {"status", "updated_at"}


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "movies": Capabilities(frozenset({Status.PLANNED, Status.WATCHING, Status.DROPPED, Status.COMPLETED}), frozenset()),
        "shows": Capabilities(frozenset(Status), frozenset()),
    }
    effects = {
        "watching": "Includes Movie Paradise's Been a while. Up to date shows that are still airing stay unknown.",
        "on_hold": "Movie Paradise Paused, shows only.",
        "completed": "Movie Paradise Watched for movies and Finished for shows.",
    }
    notice = "Movie Paradise statuses can only be read, so Movie Paradise can be the source of a mapping but not its destination."
    statuses = {"to_watch": Status.PLANNED, "not_started": Status.PLANNED, "watching": Status.WATCHING,
                "been_a_while": Status.WATCHING, "paused": Status.ON_HOLD, "dropped": Status.DROPPED,
                "watched": Status.COMPLETED, "finished": Status.COMPLETED}

    def adapter(self):
        from providers.sync._mod_MOVIEPARADISE import MOVIEPARADISEModule
        return MOVIEPARADISEModule(self.cfg, instance_id=self.cfg.get("_cw_provider_instance", "default"))

    def read(self) -> dict[str, Record]:
        rows: dict[str, Record] = {}
        for media, state in titles(feed_snapshot(self.adapter())):
            native_id = int_value((media.get("ids") or {}).get("mp") if isinstance(media.get("ids"), Mapping) else None)
            try:
                item = media_item(media)
            except MovieParadiseSyncError:
                self.skip_unidentified("movieparadise_status_missing_identity")
                continue
            if native_id <= 0:
                self.skip_unidentified("movieparadise_status_missing_identity")
                continue
            key = f"{item['type']}:{native_id}"
            kind = "movies" if item["type"] == "movie" else "shows"
            library = state.get("library") if isinstance(state.get("library"), Mapping) else None
            protected: dict[str, Any] = {k: v for k, v in state.items() if k != "library"}
            if library is not None:
                protected["library"] = {k: v for k, v in library.items() if k not in _STATUS_FIELDS}
            watchlisted = state.get("on_watchlist") is True
            native = str((library or {}).get("status") or "")
            if native:
                obs = observation(native, self.statuses, protected, watchlisted=watchlisted, rewatching=False)
            else:
                obs = Observation(ReadState.ABSENT, protected_token=digest(protected), watchlisted=watchlisted, rewatching=False)
            rows[key] = Record(key, kind, item, obs, {"status": native, "media_id": native_id})
        return rows

    def blockers(self, record: Record, desired: Status) -> tuple[str, ...]:
        return ("Movie Paradise has no status write.",)

    def write(self, record: Record, desired: Status) -> None:
        raise MovieParadiseSyncError("status_write_unsupported")
