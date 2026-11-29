# providers/sync/movieparadise/_ratings.py
# CrossWatch - Movie Paradise movie, show, season and episode ratings from the change feed copy and batch writes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.id_map import canonical_key
from cw_platform.interactive_reads import retained_read
from providers.sync._log import log
from providers.sync._mod_common import build_op_result

from ._common import (
    PROVIDER, MovieParadiseSyncError, add_index_item, child_item, collect_payloads, feed_snapshot, int_value, media_item,
    post_items, rating_value, target_payload, titles, write_result,
)

KINDS = ("movie", "show", "season", "episode")


def _rated(item: dict[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    item["rating"] = rating_value(row.get("rating"))
    if row.get("rated_at"):
        item["rated_at"] = row["rated_at"]
    return item


@retained_read
def build_index(adapter: Any, *, force: bool = False) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for media, state in titles(feed_snapshot(adapter, force=force)):
        library = state.get("library")
        if isinstance(library, Mapping) and library.get("rating") is not None:
            add_index_item(out, "ratings", _rated(media_item(media), library))
        for row in state.get("season_ratings") or []:
            season = row.get("season") if isinstance(row, Mapping) else None
            if not isinstance(season, Mapping):
                continue
            item = child_item(media, "season", int_value(season.get("number")), ids=season.get("ids"))
            add_index_item(out, "ratings", _rated(item, row))
        for row in state.get("episode_ratings") or []:
            episode = row.get("episode") if isinstance(row, Mapping) else None
            if not isinstance(episode, Mapping):
                continue
            item = child_item(media, "episode", int_value(episode.get("season")), int_value(episode.get("number")), episode.get("ids"))
            add_index_item(out, "ratings", _rated(item, row))
    log(PROVIDER, "ratings", "info", "index_done", count=len(out))
    return out


def _payload(item: Mapping[str, Any], *, remove: bool) -> dict[str, Any]:
    payload = target_payload(item, kinds=KINDS)
    if remove:
        return payload
    rating = rating_value(item.get("rating"))
    if item.get("type") in ("movie", "show") and rating < 0.5:
        raise MovieParadiseSyncError("rating_out_of_range")
    payload["rating"] = rating
    return payload


def _write(adapter: Any, items: Iterable[Mapping[str, Any]], *, remove: bool, dry_run: bool) -> dict[str, Any]:
    rows, unresolved, _ = collect_payloads("ratings", items, canonical_key, lambda item: _payload(item, remove=remove))
    if dry_run or not rows:
        return build_op_result(ok=not unresolved, count=len(rows) if dry_run else 0, unresolved=unresolved,
                               unresolved_keys=[r["key"] for r in unresolved], dry_run=dry_run or None)
    path = "/v1/sync/ratings/remove" if remove else "/v1/sync/ratings"
    confirmed, unresolved = write_result("ratings", post_items(adapter, path, rows, "ratings"), unresolved,
                                         op="remove" if remove else "add")
    return build_op_result(ok=not unresolved, count=len(confirmed), confirmed_keys=confirmed,
                           unresolved=unresolved, unresolved_keys=[r["key"] for r in unresolved])


def add(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=False, dry_run=dry_run)


def remove(adapter: Any, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
    return _write(adapter, items, remove=True, dry_run=dry_run)
