# providers/sync/bingebase/_watchlist.py
# CrossWatch - BingeBase plan to watch titles from the change feed copy and batch writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.id_map import canonical_key
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result

from ._common import (
    PROVIDER, BingeBaseSyncError, add_index_item, collect_payloads, feed_snapshot, planned_titles, post_items, row_item,
    target_payload, write_result,
)

PLANNED = "plan_to_watch"


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in planned_titles(feed_snapshot(adapter, force=force)):
        try:
            item = row_item(row)
            if item["type"] not in ("movie", "show"):
                continue
            if row.get("status_at"):
                item["added_at"] = row["status_at"]
            add_index_item(out, "watchlist", item)
        except BingeBaseSyncError as exc:
            log(PROVIDER, "watchlist", "warn", "row_skipped", reason=exc.reason)
    log(PROVIDER, "watchlist", "info", "index_done", count=len(out))
    return out


def _added(answer: Mapping[str, Any]) -> dict[str, Any]:
    current = answer.get("current_status")
    if answer.get("status") == "existing" and current not in (None, "", PLANNED):
        return {**answer, "status": "skipped", "reason": "already_watched"}
    return dict(answer)


def _not_planned(answer: Mapping[str, Any]) -> bool:
    return answer.get("status") == "skipped" and answer.get("reason") == "has_status"


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], *, remove: bool, dry_run: bool) -> dict[str, Any]:
    rows, unresolved = collect_payloads("watchlist", items, canonical_key,
                                        lambda item: target_payload(item, kinds=("movie", "show")))
    if dry_run or not rows:
        return build_op_result(ok=not unresolved, count=len(rows) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    path = "/sync/watchlist/remove" if remove else "/sync/watchlist"
    answers = post_items(adapter, path, rows, "watchlist")
    if not remove:
        answers = {key: _added(answer) for key, answer in answers.items()}
    confirmed, unresolved = write_result("watchlist", answers, unresolved, op="remove" if remove else "add",
                                         accept=_not_planned if remove else None)
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=False, dry_run=dry_run)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=True, dry_run=dry_run)
