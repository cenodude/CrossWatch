# providers/scrobble/nuvio/sink.py
# CrossWatch - Nuvio Scrobble Sink
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import time
from collections.abc import Mapping
from typing import Any

from providers.scrobble._media_server import CACHE_MAX, DeliveryError, MediaServerSink
from providers.scrobble.scrobble import ScrobbleEvent, _log
from providers.sync._mod_NUVIO import NUVIOModule
from providers.sync.nuvio._common import (
    content_id_for_item,
    enrich_external_ids,
    epoch_ms,
    latest_title_content_id,
    positive_int,
    pull_title_progress_rows,
    pull_title_rows_by_id,
    resolve_content_id_for_item,
    rpc,
    season_int,
    selected_profile_id,
    title_content_ids,
)
from providers.sync.nuvio._history import _episode_title, _videos_covering
from providers.sync.stremio._common import imdb_id, read_cinemeta_entry, tmdb_metadata_provider
from providers.sync.stremio._history import verified_video_ids

COMPLETED_PERCENT = 90
RESUME_PERCENT_MAX = 89.5
MIN_POSITION_MS = 30_000


def source_duration_ms(event: ScrobbleEvent) -> int | None:
    known = positive_int(event.duration_ms)
    if known:
        return known
    raw: Mapping[str, Any] = event.raw if isinstance(event.raw, Mapping) else {}
    metadata = raw.get("Metadata")
    if isinstance(metadata, Mapping) and positive_int(metadata.get("duration")):
        return positive_int(metadata.get("duration"))
    for block in (raw, *(raw.get(name) for name in ("Item", "NowPlayingItem", "PlaybackInfo", "Session"))):
        if isinstance(block, Mapping) and positive_int(block.get("RunTimeTicks")):
            return positive_int(int(float(block["RunTimeTicks"])) // 10_000)
    return positive_int(raw.get("DurationMs"))


class NuvioSink(MediaServerSink):
    name = "nuvio"

    def _new_adapter(self, cfg: dict[str, Any]) -> Any:
        return NUVIOModule({**cfg, "_cw_provider_instance": self._instance_id})

    def _delivery_item(self, event: ScrobbleEvent, item: dict[str, Any]) -> dict[str, Any]:
        return {**item, "duration_ms": source_duration_ms(event)}

    def _title_ids(self, adapter: Any, item: dict[str, Any]) -> tuple[str, set[str]]:
        key = json.dumps([item["type"], item.get("ids"), item.get("show_ids")], sort_keys=True)
        cached = self._resolved.get(key)
        if cached:
            return cached[1][0], set(cached[1])
        found = resolve_content_id_for_item(adapter, item)
        if not found:
            fallback = content_id_for_item(item)
            if not fallback:
                raise DeliveryError("unmatched_in_nuvio")
            return fallback, {fallback} | (title_content_ids([item]) or set())
        content_ids = {found} | (title_content_ids([item]) or set())
        if not any(imdb_id(value) for value in content_ids):
            enriched = enrich_external_ids(adapter, {**item, "_nuvio_content_id": found}, entity="movie" if item["type"] == "movie" else "tv")
            content_ids |= title_content_ids([enriched]) or set()
        self._resolved[key] = (time.monotonic(), [found, *sorted(content_ids - {found})])
        if len(self._resolved) > CACHE_MAX:
            self._resolved.popitem(last=False)
        return found, content_ids

    @staticmethod
    def _imdb_numbering(adapter: Any, imdb: str, content_id: str, episode: tuple[int, int]) -> bool | None:
        if not content_id.startswith("tmdb:") or tmdb_metadata_provider(adapter) is None:
            return None
        video_id = f"{imdb}:{episode[0]}:{episode[1]}"
        try:
            if verified_video_ids(adapter, content_id[5:], _videos_covering(adapter, imdb, {video_id}), {video_id}, imdb):
                return True
        except Exception:
            return None
        return False if video_id in (read_cinemeta_entry(imdb).get("rechecked") or ()) else None

    def _new_row_id(self, adapter: Any, content_id: str, content_ids: set[str], kinds: set[str], episode: tuple[int, int] | None) -> str:
        if len(content_ids) < 2:
            return content_id
        known = latest_title_content_id(adapter, content_ids, kinds)
        if not known or known == content_id:
            return content_id
        if episode and imdb_id(known) and not self._imdb_numbering(adapter, known, content_id, episode):
            return content_id
        return known

    def _deliver(self, adapter: Any, item: dict[str, Any], complete: bool, progress: float, destination: dict[str, Any], played_at: int) -> dict[str, Any]:
        movie = item["type"] == "movie"
        season, number = season_int(item.get("season")), positive_int(item.get("episode"))
        if not movie and (season is None or number is None):
            raise DeliveryError("unmatched_in_nuvio")
        episode = None if movie or season is None or number is None else (season, number)
        content_id, content_ids = self._title_ids(adapter, item)
        kinds = {"movie"} if movie else {"series", "show"}
        resume = [row for row in pull_title_progress_rows(adapter, content_ids, episode=episode) if row.get("content_type") in kinds]
        watched_rows = pull_title_rows_by_id(adapter, content_ids, episode=episode)
        if watched_rows is None:
            raise DeliveryError("nuvio_history_invalid")
        watched = [row for row in watched_rows if row.get("content_type") in kinds]
        if episode:
            other = {imdb for row in (*resume, *watched) if (imdb := imdb_id(row.get("content_id"))) and imdb != content_id}
            mismatched = {imdb for imdb in other if self._imdb_numbering(adapter, imdb, content_id, episode) is False}
            resume = [row for row in resume if row.get("content_id") not in mismatched]
            watched = [row for row in watched if row.get("content_id") not in mismatched]
        resume.sort(key=lambda row: epoch_ms(row.get("last_watched")) or 0, reverse=True)
        watched.sort(key=lambda row: epoch_ms(row.get("watched_at")) or 0, reverse=True)
        existing = next(iter(resume or watched), None)
        stamp = played_at * 1000
        last_watched_at = max((epoch_ms(row.get("watched_at")) or 0 for row in watched), default=0)

        def identity() -> dict[str, Any]:
            row_id = str(existing["content_id"]) if existing is not None else self._new_row_id(adapter, content_id, content_ids, kinds, episode)
            place = {"season": episode[0], "episode": episode[1]} if episode else {}
            return {"content_id": row_id, "content_type": "movie" if movie else "series", **place}

        if complete:
            if last_watched_at >= stamp:
                return {"ok": True, "skipped": True, "reason": "destination_already_watched"}
            return self._complete(adapter, item, identity(), resume, stamp)
        if last_watched_at and progress >= COMPLETED_PERCENT:
            return {"ok": True, "skipped": True, "reason": "destination_already_watched"}
        if last_watched_at >= stamp or any((epoch_ms(row.get("last_watched")) or 0) > stamp for row in resume):
            return {"ok": True, "skipped": True, "reason": "destination_newer"}
        duration = positive_int(item.get("duration_ms")) or next((n for row in resume if (n := positive_int(row.get("duration")))), None)
        if not duration:
            raise DeliveryError("missing_destination_duration")
        position = int(duration * min(progress, RESUME_PERCENT_MAX) / 100)
        if position < MIN_POSITION_MS:
            return {"ok": True, "skipped": True, "reason": "barely_started"}
        video_id = str(resume[0].get("video_id") or "") if resume else ""
        target = identity()
        row_id = target["content_id"]
        entry = {**target, "season": episode[0] if episode else None, "episode": episode[1] if episode else None,
                 "video_id": video_id or (f"{row_id}:{season}:{number}" if episode else row_id),
                 "position": position, "duration": duration, "last_watched": stamp}
        self._push_progress(adapter, [entry])
        _log(f"nuvio resume written content={row_id} position_ms={position} duration_ms={duration}", "DEBUG")
        return {"ok": True}

    def _push_progress(self, adapter: Any, entries: list[dict[str, Any]]) -> None:
        rpc(adapter, "sync_push_watch_progress", {"p_profile_id": selected_profile_id(adapter), "p_entries": entries})

    def _complete(self, adapter: Any, item: dict[str, Any], identity: dict[str, Any], resume: list[Mapping[str, Any]], stamp: int) -> dict[str, Any]:
        entries = [{**{key: row.get(key) for key in ("content_id", "content_type", "video_id", "season", "episode")},
                    "position": duration, "duration": duration, "last_watched": stamp}
                   for row in resume if (duration := positive_int(row.get("duration")))]
        if entries:
            self._push_progress(adapter, entries)
        title = _episode_title(item, identity["season"], identity["episode"]) if "episode" in identity else str(item.get("title") or "").strip()
        rpc(adapter, "sync_push_watched_items", {"p_profile_id": selected_profile_id(adapter),
                                                 "p_items": [{**identity, "title": title, "watched_at": stamp}]})
        _log(f"nuvio marked watched content={identity['content_id']} watched_at={stamp}", "DEBUG")
        return {"ok": True}
