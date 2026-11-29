# services/playback_progress/adapters/movieparadise.py
# CrossWatch - Movie Paradise resume points from the change feed copy, read only with mark watched
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Mapping

from cw_platform.id_map import canonical_key
from providers.sync._mod_MOVIEPARADISE import OPS, MOVIEPARADISEModule
from providers.sync.movieparadise._common import MovieParadiseSyncError, child_item, feed_snapshot, int_value, media_item, titles
from ..models import PlaybackActionResult, PlaybackCapabilities, PlaybackListResult, PlaybackRecord, utc_now_iso
from .base import PlaybackProgressAdapter, public_failure

READ_ONLY_MESSAGE = "Movie Paradise resume points can only be read. Finishing the title clears it."


def _item(media: Mapping[str, Any], point: Mapping[str, Any]) -> dict[str, Any] | None:
    kind = point.get("type")
    if kind == "movie":
        item = media_item(media)
        return item if item["type"] == "movie" else None
    episode = point.get("episode")
    if kind != "episode" or not isinstance(episode, Mapping):
        return None
    return child_item(media, "episode", int_value(episode.get("season")), int_value(episode.get("number")), episode.get("ids"))


def _percent(point: Mapping[str, Any]) -> float | None:
    value = point.get("progress")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 100:
        return float(value)
    position, duration = int_value(point.get("position_ms")), int_value(point.get("duration_ms"))
    return round(position * 100 / duration, 1) if duration > 0 else None


class MovieParadisePlaybackAdapter(PlaybackProgressAdapter):
    provider = "movieparadise"
    provider_label = "Movie Paradise"
    ops = OPS

    def capabilities(self, config_view: Mapping[str, Any], *, instance_id: str, instance_label: str) -> PlaybackCapabilities:
        try:
            configured = OPS.is_configured({**config_view, "_cw_provider_instance": instance_id})
        except Exception:
            configured = False
        return PlaybackCapabilities(
            provider=self.provider, provider_label=self.provider_label, instance_id=instance_id, instance_label=instance_label,
            configured=configured, read=configured, mark_watched=configured, bulk_mark_watched=configured,
            supports_movies=configured, supports_episodes=configured,
            reason="" if configured else "Movie Paradise is not connected for this profile.")

    def list_progress(self, config_view: Mapping[str, Any], *, instance_id: str, instance_label: str,
                      force_refresh: bool = False) -> PlaybackListResult:
        try:
            store = feed_snapshot(MOVIEPARADISEModule(config_view, instance_id))
            items = []
            for media, state in titles(store):
                for point in state.get("playback") or []:
                    if not isinstance(point, Mapping):
                        continue
                    item = _item(media, point)
                    percent = _percent(point)
                    if item is None or percent is None or not 0 < percent < 100:
                        continue
                    duration = int_value(point.get("duration_ms")) / 1000 or None
                    key = canonical_key(item)
                    items.append(PlaybackRecord(
                        provider=self.provider, provider_label=self.provider_label, instance_id=instance_id, instance_label=instance_label,
                        remote_id=str(point.get("id") or key), canonical_key=key, media_type=item["type"],
                        title=str(item.get("series_title") or item.get("title") or ""),
                        episode_title=str(item.get("title") or "") if item["type"] == "episode" else "",
                        series_title=str(item.get("series_title") or ""), season=item.get("season"), episode=item.get("episode"),
                        year=item.get("year"), ids=dict(item.get("ids") or {}), progress_percent=percent,
                        duration_seconds=round(duration) if duration else None,
                        remaining_seconds=max(0, round(duration * (100 - percent) / 100)) if duration else None,
                        progress_at=point.get("event_at"), updated_at=point.get("event_at"),
                        source_app=str(point.get("source") or ""),
                        can_mark_watched=True, can_update_progress=False, can_remove_progress=False,
                        capability_messages=[READ_ONLY_MESSAGE],
                        provider_metadata={"history_item": item, "show_ids": item.get("show_ids", {})}))
            return PlaybackListResult(ok=True, provider=self.provider, instance_id=instance_id, items=items, refreshed_at=utc_now_iso())
        except MovieParadiseSyncError as exc:
            return PlaybackListResult(ok=False, provider=self.provider, instance_id=instance_id, error_code=exc.reason,
                                      message=str(exc) or "Movie Paradise resume points could not be read.",
                                      remote_status=exc.status_code or None,
                                      retryable=exc.status_code in (429, 500, 502, 503, 504) or bool(exc.retry_after))

    def mark_watched(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                     instance_label: str, watched_at: str | None = None) -> PlaybackActionResult:
        metadata = record.get("provider_metadata")
        source = metadata.get("history_item") if isinstance(metadata, Mapping) else None
        if not isinstance(source, Mapping):
            return public_failure(provider=self.provider, instance_id=instance_id, operation="mark_watched",
                                  error_code="missing_media", message="Missing Movie Paradise playback media.")
        item = {**dict(source), "watched": True, "watched_at": watched_at or utc_now_iso()}
        try:
            result = MOVIEPARADISEModule(config_view, instance_id).add("history", [item])
        except MovieParadiseSyncError as exc:
            return public_failure(provider=self.provider, instance_id=instance_id, operation="mark_watched",
                                  error_code=exc.reason, message=str(exc) or "Movie Paradise update failed.")
        ok = bool(result.get("ok")) and bool(result.get("confirmed_keys"))
        return PlaybackActionResult(
            ok=ok, provider=self.provider, instance_id=instance_id, operation="mark_watched",
            remote_id=str(record.get("remote_id") or ""), canonical_key=str(record.get("canonical_key") or ""),
            status="applied" if ok else "failed", message="Movie Paradise updated." if ok else "Movie Paradise update could not be verified.",
            error_code="" if ok else "write_not_verified", history_result=result)

    def remove_progress(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                        instance_label: str) -> PlaybackActionResult:
        return public_failure(provider=self.provider, instance_id=instance_id, operation="remove_progress",
                              error_code="unsupported", message=READ_ONLY_MESSAGE)

    def update_progress(self, config_view: Mapping[str, Any], record: Mapping[str, Any], progress_percent: float, *,
                        instance_id: str, instance_label: str) -> PlaybackActionResult:
        return public_failure(provider=self.provider, instance_id=instance_id, operation="update_progress",
                              error_code="unsupported", message=READ_ONLY_MESSAGE)
