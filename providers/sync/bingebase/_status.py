# providers/sync/bingebase/_status.py
# CrossWatch - BingeBase title statuses as a status mapping source and On hold or Dropped writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.status_mapping import Capabilities, Status
from providers.sync._log import log
from providers.sync._status_mapping import NativeStatusAdapter, Record, StatusWriteNotSent, observation, write_batches

from ._common import (
    PROVIDER, WRITE_BATCH_SIZE, BingeBaseSyncError, feed_lock, feed_snapshot, item_reason, media_ids, native_id, post_items,
    rows, target_payload, title_item,
)

_NATIVE = {Status.ON_HOLD: "on_hold", Status.DROPPED: "dropped"}
_STOP_REASONS = {"bingebase_waiting_daily_limit", "bingebase_retry_later", "bingebase_request_failed"}
_DONE = ("added", "updated", "existing")


class StatusAdapter(NativeStatusAdapter):
    capabilities = {
        "movies": Capabilities(frozenset({Status.PLANNED, Status.WATCHING, Status.ON_HOLD, Status.DROPPED, Status.COMPLETED}),
                               frozenset({Status.DROPPED})),
        "shows": Capabilities(frozenset(Status), frozenset({Status.ON_HOLD, Status.DROPPED})),
    }
    effects = {
        "watching": "BingeBase sets Watching itself from your plays.",
        "completed": "BingeBase sets Completed itself once everything is watched.",
    }
    notice = "BingeBase accepts On hold and Dropped for shows and Dropped for movies. Watching and Completed follow your history."
    statuses = {"plan_to_watch": Status.PLANNED, "watching": Status.WATCHING, "on_hold": Status.ON_HOLD,
                "dropped": Status.DROPPED, "completed": Status.COMPLETED}

    def adapter(self):
        from providers.sync._mod_BINGEBASE import BINGEBASEModule
        return BINGEBASEModule(self.cfg, instance_id=self.cfg.get("_cw_provider_instance", "default"))

    def read(self) -> dict[str, Record]:
        out: dict[str, Record] = {}
        for row in rows(feed_snapshot(self.adapter()), "status"):
            kind = str(row.get("type") or "")
            if kind not in ("movie", "show") or row.get("_catalog_deleted"):
                continue
            try:
                item = title_item(row.get(kind), kind)
            except BingeBaseSyncError:
                self.skip_unidentified("bingebase_status_missing_identity")
                continue
            native = native_id((row.get(kind) or {}).get("ids"))
            if native <= 0:
                self.skip_unidentified("bingebase_status_missing_identity")
                continue
            status = str(row.get("status") or "")
            protected = {key: value for key, value in row.items() if key not in ("status", "status_at")}
            obs = observation(status, self.statuses, protected, watchlisted=status == "plan_to_watch", rewatching=False)
            key = f"{kind}:{native}"
            out[key] = Record(key, "movies" if kind == "movie" else "shows", item, obs, {"status": status})
        return out

    def blockers(self, record: Record, desired: Status) -> tuple[str, ...]:
        if desired not in self.capabilities[record.media].writable:
            return ("BingeBase sets this status itself.",)
        return super().blockers(record, desired)

    def write(self, record: Record, desired: Status) -> None:
        error = self.write_many([(record, desired)])[0]
        if error is not None:
            raise error

    def write_many(self, entries: list[tuple[Record, Status]]) -> list[BaseException | None]:
        def row(record: Record, desired: Status) -> tuple[str, dict[str, Any]]:
            if desired not in self.capabilities[record.media].writable or self.blockers(record, desired):
                raise BingeBaseSyncError("status_transition_blocked")
            return "status", {**target_payload(record.item, kinds=("movie", "show")), "status": _NATIVE[desired]}

        adapter = self.adapter()

        def send(_key: str, payloads: list[dict[str, Any]]) -> dict[int, Exception]:
            answers = post_items(adapter, "/sync/status", [(str(n), payload) for n, payload in enumerate(payloads)], "status")
            failed: dict[int, Exception] = {}
            for position in range(len(payloads)):
                answer = answers.get(str(position), {})
                if answer.get("status") in _DONE:
                    continue
                reason = item_reason(answer)
                failed[position] = StatusWriteNotSent(reason) if reason in _STOP_REASONS else BingeBaseSyncError(reason)
            return failed

        with feed_lock(adapter):
            return write_batches(entries, row, send, size=WRITE_BATCH_SIZE)


def tag_dropped_shows(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    shows: dict[tuple[str, str], tuple[dict[str, Any], str]] = {}
    for row in rows(feed_snapshot(adapter), "status"):
        if row.get("type") != "show":
            continue
        try:
            show = title_item(row.get("show"), "show")
        except BingeBaseSyncError:
            continue
        for source, value in show["ids"].items():
            shows.setdefault((source, value), (show, str(row.get("status") or "")))
    payloads: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    skipped = not_found = 0
    for item in items:
        hit = next((shows[(source, value)] for source, value in media_ids(item.get("ids")).items() if (source, value) in shows), None)
        if hit is None:
            not_found += 1
            continue
        show, status = hit
        if status in ("dropped", "completed"):
            skipped += 1
            continue
        key = f"show:{show.get('_bingebase_id') or sorted(show['ids'].items())}"
        if key in seen:
            continue
        seen.add(key)
        payloads.append((key, {**target_payload(show, kinds=("show",)), "status": "dropped"}))
    answers = post_items(adapter, "/sync/status", payloads, "history") if payloads else {}
    confirmed = sum(1 for answer in answers.values() if answer.get("status") in _DONE)
    missing = sum(1 for answer in answers.values() if answer.get("status") == "not_found")
    errors = len(answers) - confirmed - missing
    log(PROVIDER, "history", "info", "dropped_tagged", attempted=len(payloads), confirmed=confirmed, skipped=skipped,
        not_found=not_found + missing, errors=errors)
    return {"attempted": len(payloads), "confirmed": confirmed, "skipped": skipped, "not_found": not_found + missing, "errors": errors}
