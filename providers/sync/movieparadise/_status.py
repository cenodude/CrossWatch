# providers/sync/movieparadise/_status.py
# CrossWatch - Movie Paradise library statuses as a status mapping source and Paused or Dropped writes for shows
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.status_mapping import Capabilities, Observation, ReadState, Status
from providers.sync._status_mapping import NativeStatusAdapter, Record, StatusWriteNotSent, digest, observation, write_batches

from providers.sync._log import log

from ._common import (
    PROVIDER, WRITE_BATCH_SIZE, MovieParadiseSyncError, feed_lock, feed_snapshot, int_value, item_reason, media_ids, media_item,
    post_items, target_payload, titles,
)

_STATUS_FIELDS = {"status", "updated_at"}
_NATIVE = {Status.ON_HOLD: "paused", Status.DROPPED: "dropped"}
_STOP_REASONS = {"movieparadise_waiting_daily_limit", "movieparadise_retry_later"}


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "movies": Capabilities(frozenset({Status.PLANNED, Status.WATCHING, Status.DROPPED, Status.COMPLETED}), frozenset()),
        "shows": Capabilities(frozenset(Status), frozenset({Status.ON_HOLD, Status.DROPPED})),
    }
    effects = {
        "watching": "Includes Movie Paradise's Been a while. Up to date shows that are still airing stay unknown.",
        "on_hold": "Movie Paradise Paused, shows only.",
        "completed": "Movie Paradise Watched for movies and Finished for shows.",
    }
    notice = "Movie Paradise accepts On hold and Dropped for shows in your library. Movie statuses and the other show statuses follow your history."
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
            if native == "up_to_date":
                obs = Observation(ReadState.UNKNOWN, native_status="caught_up")
            elif native:
                obs = observation(native, self.statuses, protected, watchlisted=watchlisted, rewatching=False)
            else:
                obs = Observation(ReadState.ABSENT, protected_token=digest(protected), watchlisted=watchlisted, rewatching=False)
            rows[key] = Record(key, kind, item, obs, {"status": native, "media_id": native_id})
        return rows

    def blockers(self, record: Record, desired: Status) -> tuple[str, ...]:
        if record.media != "shows":
            return ("Movie Paradise only accepts statuses for shows.",)
        return super().blockers(record, desired)

    def write(self, record: Record, desired: Status) -> None:
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries: list[tuple[Record, Status]]) -> list[BaseException | None]:
        def row(record: Record, desired: Status) -> tuple[str, dict[str, Any]]:
            if desired not in self.capabilities[record.media].writable or self.blockers(record, desired):
                raise MovieParadiseSyncError("status_transition_blocked")
            return "status", {**target_payload(record.item, kinds=("show",)), "state_to": _NATIVE[desired],
                              "if_current": {"status": str(record.raw.get("status") or "not_started")}}

        adapter = self.adapter()
        stop: list[Mapping[str, Any]] = []

        def send(_key: str, payloads: list[dict[str, Any]]) -> dict[int, Exception]:
            if stop:
                reason = str(stop[0].get("cw_reason") or item_reason(stop[0]))
                return {position: StatusWriteNotSent(reason) for position in range(len(payloads))}
            answers = post_items(adapter, "/v1/sync/status", [(str(n), payload) for n, payload in enumerate(payloads)], "status")
            failed: dict[int, Exception] = {}
            for position in range(len(payloads)):
                answer = answers.get(str(position), {})
                if answer.get("status") in ("ok", "already"):
                    continue
                reason = str(answer.get("cw_reason") or item_reason(answer))
                failed[position] = StatusWriteNotSent(reason) if answer.get("status") == "deferred" else MovieParadiseSyncError(reason)
                if answer.get("status") == "deferred" and (answer.get("reason") == "quota_exceeded" or answer.get("cw_reason") in _STOP_REASONS):
                    stop[:] = [answer]
            return failed

        with feed_lock(adapter):
            return write_batches(entries, row, send, size=WRITE_BATCH_SIZE)


def tag_dropped_shows(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    shows: dict[tuple[str, str], tuple[Mapping[str, Any], str]] = {}
    for media, state in titles(feed_snapshot(adapter)):
        if media.get("type") != "show":
            continue
        library = state.get("library")
        status = str(library.get("status") or "") if isinstance(library, Mapping) else ""
        ids = media.get("ids") if isinstance(media.get("ids"), Mapping) else {}
        for source, value in media_ids(ids).items():
            shows.setdefault((source, value), (media, status))
    rows: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    skipped = not_found = 0
    for item in items:
        hit = next((shows[(source, value)] for source, value in media_ids(item.get("ids")).items() if (source, value) in shows), None)
        if hit is None:
            not_found += 1
            continue
        media, status = hit
        if status in ("dropped", "finished", ""):
            skipped += 1
            continue
        show = media_item(media)
        key = f"show:{show.get('_movieparadise_media_id') or sorted(show['ids'].items())}"
        if key in seen:
            continue
        seen.add(key)
        rows.append((key, {**target_payload(show, kinds=("show",)), "state_to": "dropped", "if_current": {"status": status}}))
    answers = post_items(adapter, "/v1/sync/status", rows, "history") if rows else {}
    confirmed = sum(1 for answer in answers.values() if answer.get("status") in ("ok", "already"))
    missing = sum(1 for answer in answers.values() if answer.get("reason") == "not_in_library")
    errors = len(answers) - confirmed - missing
    log(PROVIDER, "history", "info", "dropped_tagged", attempted=len(rows), confirmed=confirmed, skipped=skipped,
        not_found=not_found + missing, errors=errors)
    return {"attempted": len(rows), "confirmed": confirmed, "skipped": skipped, "not_found": not_found + missing, "errors": errors}
