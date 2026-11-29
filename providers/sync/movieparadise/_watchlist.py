# providers/sync/movieparadise/_watchlist.py
# CrossWatch - Movie Paradise watchlist read from the change feed copy and batch writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.id_map import canonical_key
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result

from ._common import PROVIDER, add_index_item, collect_payloads, feed_snapshot, media_item, post_items, target_payload, titles, write_result


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for media, state in titles(feed_snapshot(adapter, force=force)):
        if state.get("on_watchlist") is not True:
            continue
        item = media_item(media)
        library = state.get("library")
        if isinstance(library, dict) and library.get("added_at"):
            item["added_at"] = library["added_at"]
        add_index_item(out, "watchlist", item)
    log(PROVIDER, "watchlist", "info", "index_done", count=len(out))
    return out


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], *, remove: bool, dry_run: bool) -> dict[str, Any]:
    rows, unresolved, _ = collect_payloads("watchlist", items, canonical_key,
                                           lambda item: target_payload(item, kinds=("movie", "show")))
    if dry_run or not rows:
        return build_op_result(ok=not unresolved, count=len(rows) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    path = "/v1/sync/watchlist/remove" if remove else "/v1/sync/watchlist"
    confirmed, unresolved = write_result("watchlist", post_items(adapter, path, rows, "watchlist"), unresolved,
                                         op="remove" if remove else "add")
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=False, dry_run=dry_run)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=True, dry_run=dry_run)
