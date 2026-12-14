# providers/sync/simkl/_status.py
# CrossWatch - SIMKL title status snapshots and label-only updates.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.run_control import raise_if_cancelled
from cw_platform.status_mapping import Capabilities, Status
from providers.sync._status_mapping import ANIME_CAPS, NativeStatusAdapter, Record, echo_failures, observation, skipped, write_batches
from providers.sync.simkl._common import activity_gated_read, expire_activity_gated_read, get_all_items

_GATED_READ = "status_mapping.all_items"
WRITE_BATCH = 500


def _complete_read(data: object) -> bool:
    return (isinstance(data, dict) and not data.get("error") and not data.get("errors")
            and all(isinstance(data.get(bucket, []), list) for bucket in ("movies", "shows", "anime")))


class StatusAdapter(NativeStatusAdapter):
    capabilities = {**ANIME_CAPS, "movies": Capabilities(frozenset({Status.PLANNED, Status.COMPLETED, Status.DROPPED}), frozenset({Status.DROPPED}))}
    effects = {"completed": "Completed can create watched history and is unavailable.", "watching": "Completed titles and active rewatches are preserved."}
    statuses = {s.value: s for s in Status} | {"plantowatch": Status.PLANNED, "hold": Status.ON_HOLD}

    def adapter(self):
        from providers.sync._mod_SIMKL import SIMKLModule
        return SIMKLModule(self.cfg)

    def read(self):
        from ._history import URL_ALL_ITEMS, _headers, _params
        from ._watchlist import _normalize_row
        adapter = self.adapter()
        headers = _headers(adapter, force_refresh=True)

        def fetch(since):
            extra = {"date_from": since} if since else {}
            response = get_all_items(adapter.client.session, URL_ALL_ITEMS, headers=headers,
                params=_params(headers, extended="full_anime_seasons", episode_watched_at="yes", **extra), timeout=adapter.cfg.timeout)
            response.raise_for_status()
            return response.json()

        data = activity_gated_read(adapter.client.session, headers, _GATED_READ, fetch, timeout=adapter.cfg.timeout, valid=_complete_read)
        if not _complete_read(data):
            raise RuntimeError("simkl_status_incomplete_read")
        rows = {}
        for bucket in ("movies", "shows", "anime"):
            for entry in data.get(bucket, []):
                item = _normalize_row(bucket, entry)
                ids = item.get("ids") or {}
                ident = str(ids.get("simkl") or ids.get("simkl_id") or "")
                if not ident:
                    self.skip_unidentified("simkl_status_missing_identity")
                    continue
                native = str(entry.get("status") or "")
                protected = {k: v for k, v in entry.items() if k not in {"status", "last_watched_at", "last_updated_at", "last_updated", "movie", "show", "anime", "seasons"}}
                protected["last_watched_at"] = entry.get("last_watched_at")
                obs = observation(native, self.statuses, protected, watchlisted=native == "plantowatch", rewatching=bool(entry.get("rewatching")))
                key = f"{bucket}:{ident}"
                media = "movies" if item.get("type") == "movie" else "shows"
                if key in rows:
                    rows[key] = skipped(key, media, item, "simkl_status_duplicate_entry")
                    continue
                rows[key] = Record(key, media, item, obs, {"bucket": bucket, "entry": entry})
        return rows

    def write(self, record, desired):
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries):
        from ._history import URL_ADD_TO_LIST, _headers, _params
        adapter = self.adapter()

        def row(record, desired):
            return "lists", (record.raw["bucket"], {"ids": {"simkl": int(record.native_id.split(":", 1)[1])}, "to": "hold" if desired == Status.ON_HOLD else desired.value})

        def send(_, rows):
            body: dict[str, list] = {}
            for bucket, item in rows:
                body.setdefault(bucket, []).append(item)
            headers = _headers(adapter, force_refresh=True)
            raise_if_cancelled()
            expire_activity_gated_read(headers, _GATED_READ)
            response = adapter.client.session.post(URL_ADD_TO_LIST, headers=headers, params=_params(headers), json=body, timeout=adapter.cfg.timeout)
            response.raise_for_status()
            result = response.json()
            if not isinstance(result, dict) or result.get("error") or result.get("errors"):
                raise RuntimeError("simkl_status_write_rejected")
            missing = result.get("not_found") or {}
            if not isinstance(missing, dict):
                raise RuntimeError("simkl_status_write_not_found")
            return echo_failures([item for _, item in rows], RuntimeError("simkl_status_write_not_found"), missing)

        return write_batches(entries, row, send, size=WRITE_BATCH)
