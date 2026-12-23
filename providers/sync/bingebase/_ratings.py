# providers/sync/bingebase/_ratings.py
# CrossWatch - BingeBase movie, show, season and episode ratings from the change feed copy and batch writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.id_map import canonical_key
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result

from ._common import (
    PROVIDER, BingeBaseSyncError, add_index_item, collect_payloads, feed_snapshot, post_items, row_item, rows,
    target_payload, write_result,
)

KINDS = ("movie", "show", "season", "episode")


def rating_value(value: Any) -> int:
    try:
        rating = int(float(value) + 0.5)
    except (TypeError, ValueError):
        raise BingeBaseSyncError("invalid_rating") from None
    if not 1 <= rating <= 10:
        raise BingeBaseSyncError("rating_out_of_range")
    return rating


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in rows(feed_snapshot(adapter, force=force), "ratings"):
        try:
            item = row_item(row)
            item["rating"] = rating_value(row.get("rating"))
            if row.get("rated_at"):
                item["rated_at"] = row["rated_at"]
            add_index_item(out, "ratings", item)
        except BingeBaseSyncError as exc:
            log(PROVIDER, "ratings", "warn", "row_skipped", reason=exc.reason)
    log(PROVIDER, "ratings", "info", "index_done", count=len(out))
    return out


def _payload(item: Mapping[str, Any], *, remove: bool) -> dict[str, Any]:
    payload = target_payload(item, kinds=KINDS)
    if not remove:
        payload["rating"] = rating_value(item.get("rating"))
        if item.get("rated_at"):
            payload["rated_at"] = item["rated_at"]
    return payload


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], *, remove: bool, dry_run: bool) -> dict[str, Any]:
    rows_out, unresolved = collect_payloads("ratings", items, canonical_key, lambda item: _payload(item, remove=remove))
    if dry_run or not rows_out:
        return build_op_result(ok=not unresolved, count=len(rows_out) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    path = "/sync/ratings/remove" if remove else "/sync/ratings"
    confirmed, unresolved = write_result("ratings", post_items(adapter, path, rows_out, "ratings"), unresolved,
                                         op="remove" if remove else "add")
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=False, dry_run=dry_run)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=True, dry_run=dry_run)
