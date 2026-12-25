# providers/scrobble/stremio/sink.py
# CrossWatch - Stremio Scrobble Sink
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

from providers.auth._auth_STREMIO import StremioAuthError
from providers.scrobble._media_server import DeliveryError, MediaServerSink, source_duration_ms
from providers.scrobble.scrobble import ScrobbleEvent, _log
from providers.sync._mod_STREMIO import STREMIOModule
from providers.sync.stremio import _history, _progress
from providers.sync.stremio._common import (
    cleared_twins,
    datastore_get,
    datastore_put,
    default_record,
    epoch_ms,
    imdb_id,
    iso_from_epoch_ms,
    pick_record,
    positive_int,
    record_id,
    season_int,
    stremio_write_id_for_item,
    to_int,
    twin_ids,
    video_id_for_episode,
)

COMPLETED_PERCENT = 90
MIN_POSITION_MS = 30_000
UNMATCHED_REASONS = {"stremio_id_missing", "stremio_episode_unresolved"}


def _episode_watched(adapter: Any, record: dict[str, Any], item: dict[str, Any]) -> bool:
    value = record["state"].get("watched")
    if not str(value or "").strip():
        return False
    try:
        orders, reconstructed = _history.video_orders_for_series_record(adapter, record, value)
        videos = _history.select_video_order(orders, value, require_anchor_match=reconstructed)
        video_id = _history._matching_video_id(videos, item, record_id(record))
        return bool(video_id) and video_id in _history.decode_watched_episodes(value, [str(video.get("id") or "").strip() for video in videos])
    except Exception:
        return False


class StremioSink(MediaServerSink):
    name = "stremio"

    def _new_adapter(self, cfg: dict[str, Any]) -> Any:
        return STREMIOModule({**cfg, "_cw_provider_instance": self._instance_id})

    def _delivery_item(self, event: ScrobbleEvent, item: dict[str, Any]) -> dict[str, Any]:
        return {**item, "duration_ms": source_duration_ms(event)}

    def _record(self, adapter: Any, item: dict[str, Any], movie: bool) -> tuple[dict[str, Any], bool, list[Any]]:
        stremio_id = stremio_write_id_for_item(item)
        if not stremio_id:
            raise DeliveryError("unmatched_in_stremio")
        tmdb = str(((item.get("ids") if movie else item.get("show_ids")) or {}).get("tmdb") or "").strip()
        alternate = f"tmdb:{tmdb}" if tmdb and stremio_id != f"tmdb:{tmdb}" else None
        rows = datastore_get(adapter, ids=list(dict.fromkeys([stremio_id, *([alternate] if alternate else []), *twin_ids(item)])))
        kinds = {"movie"} if movie else {"series", "show"}
        found = pick_record([row for row in rows if str(row.get("type") or "").strip().lower() in kinds], stremio_id, alternate)
        if found is None and not imdb_id(stremio_id):
            raise DeliveryError("unmatched_in_stremio")
        record = found or default_record(stremio_id, "movie" if movie else "series", item)
        if not isinstance(record.get("state"), dict):
            record["state"] = {}
        return record, found is not None, rows

    def _deliver(self, adapter: Any, item: dict[str, Any], complete: bool, progress: float, destination: dict[str, Any], played_at: int) -> dict[str, Any]:
        try:
            return self._write(adapter, item, complete, progress, played_at * 1000)
        except StremioAuthError as exc:
            status = 401 if exc.reason in {"invalid_credentials", "missing_auth_key"} else exc.status_code
            if status and status >= 400:
                raise DeliveryError(f"stremio_http_{status}") from exc
            raise

    def _write(self, adapter: Any, item: dict[str, Any], complete: bool, progress: float, stamp: int) -> dict[str, Any]:
        movie = item["type"] == "movie"
        if not movie and (season_int(item.get("season")) is None or not positive_int(item.get("episode"))):
            raise DeliveryError("unmatched_in_stremio")
        played = iso_from_epoch_ms(stamp)
        item = _progress._metadata_enriched(adapter, {**item, "progress_percent": progress, "progress_at": played, "watched_at": played}, item["type"], write=True)
        record, exists, rows = self._record(adapter, item, movie)
        if not movie:
            item = _history.resolved_episode(adapter, record_id(record), item)
        state = record["state"]
        last = epoch_ms(state.get("lastWatched")) or 0
        video_id = "" if movie else video_id_for_episode(item, record_id(record))
        same_video = movie or (bool(video_id) and str(state.get("video_id") or "") == video_id)

        def watched() -> bool:
            if not exists:
                return False
            return bool(positive_int(state.get("timesWatched")) or positive_int(state.get("flaggedWatched"))) if movie else _episode_watched(adapter, record, item)

        if complete:
            if last >= stamp and watched():
                return {"ok": True, "skipped": True, "reason": "destination_already_watched"}
            self._mark_watched(adapter, record, item, last, stamp, same_video, cleared_twins(rows, record, item, before=stamp, same_episode=True))
            _log(f"stremio marked watched id={record_id(record)} watched_at={stamp}", "DEBUG")
            return {"ok": True}
        if last > stamp:
            return {"ok": True, "skipped": True, "reason": "destination_newer"}
        if progress >= COMPLETED_PERCENT and watched():
            return {"ok": True, "skipped": True, "reason": "destination_already_watched"}
        duration = _progress._duration_ms(item) or (positive_int(state.get("duration")) if same_video else None)
        if not duration:
            raise DeliveryError("missing_destination_duration")
        position = int(duration * progress / 100)
        if position < MIN_POSITION_MS:
            return {"ok": True, "skipped": True, "reason": "barely_started"}
        reason = _progress._apply_progress(record, {**item, "duration_ms": duration, "progress_ms": position}, False)
        if reason:
            raise DeliveryError("unmatched_in_stremio" if reason in UNMATCHED_REASONS else reason)
        datastore_put(adapter, [record, *cleared_twins(rows, record, item, before=stamp)])
        _log(f"stremio resume written id={record_id(record)} position_ms={position} duration_ms={duration}", "DEBUG")
        return {"ok": True}

    def _mark_watched(self, adapter: Any, record: dict[str, Any], item: dict[str, Any], last: int, stamp: int, same_video: bool, twins: list[dict[str, Any]]) -> None:
        state = record["state"]
        before = {key: state.get(key) for key in ("lastWatched", "timeOffset", "flaggedWatched")}
        if item["type"] == "movie":
            _history._apply_movie(record, item, True)
        else:
            reason = _history._apply_episode(adapter, record, item, True)
            if reason:
                raise DeliveryError("unmatched_in_stremio" if reason in UNMATCHED_REASONS else reason)
            _history._apply_series_history_timestamp(record, [item], True)
            if same_video:
                state["timeOffset"] = 0
            elif to_int(before["timeOffset"]):
                state["flaggedWatched"] = before["flaggedWatched"]
        if last > stamp:
            state["lastWatched"] = before["lastWatched"]
            state["timeOffset"] = before["timeOffset"]
        datastore_put(adapter, [record, *twins])
