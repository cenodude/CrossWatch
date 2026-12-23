# services/playback_progress/adapters/bingebase.py
# CrossWatch - BingeBase resume points from the stored playback read with mark watched and PRO update or remove
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Mapping

from cw_platform.id_map import canonical_key
from cw_platform.reason_catalog import outcome_text
from providers.sync._mod_BINGEBASE import OPS, BINGEBASEModule
from providers.sync.bingebase._common import BingeBaseSyncError, int_value, row_item
from providers.sync.bingebase._progress import playback_rows, points_index, pro_required_cached
from ..models import PlaybackActionResult, PlaybackCapabilities, PlaybackListResult, PlaybackRecord, utc_now_iso
from .base import PlaybackProgressAdapter, public_failure

FREE_MESSAGE = "BingeBase only keeps resume point changes from PRO accounts. Finishing the title clears it."
_PROGRESS_FIELDS = ("progress_ms", "duration_ms", "progress_percent", "progress_at", "_bingebase_playback_id")


def _episode_titles(rows: list[Mapping[str, Any]]) -> dict[str, str]:
    out: dict[str, str] = {}
    for row in rows:
        episode = row.get("episode")
        title = str(episode.get("title") or "").strip() if isinstance(episode, Mapping) else ""
        if not title:
            continue
        try:
            out[canonical_key(row_item(row))] = title
        except BingeBaseSyncError:
            continue
    return out


class BingeBasePlaybackAdapter(PlaybackProgressAdapter):
    provider = "bingebase"
    provider_label = "BingeBase"
    ops = OPS

    def capabilities(self, config_view: Mapping[str, Any], *, instance_id: str, instance_label: str) -> PlaybackCapabilities:
        try:
            configured = OPS.is_configured({**config_view, "_cw_provider_instance": instance_id})
            writable = configured and not pro_required_cached(BINGEBASEModule(config_view, instance_id))
        except Exception:
            configured = writable = False
        return PlaybackCapabilities(
            provider=self.provider, provider_label=self.provider_label, instance_id=instance_id, instance_label=instance_label,
            configured=configured, read=configured, mark_watched=configured, bulk_mark_watched=configured,
            update_progress=writable, remove_progress=writable, bulk_update_progress=writable, bulk_remove_progress=writable,
            supports_movies=configured, supports_episodes=configured,
            reason="" if configured else "BingeBase is not connected for this profile.")

    def list_progress(self, config_view: Mapping[str, Any], *, instance_id: str, instance_label: str,
                      force_refresh: bool = False) -> PlaybackListResult:
        try:
            module = BINGEBASEModule(config_view, instance_id)
            rows, pro_required = playback_rows(module)
            writable = not pro_required
            titles = _episode_titles(rows)
            items = []
            for key, item in points_index(rows).items():
                duration = int_value(item.get("duration_ms"), 0) / 1000 or None
                percent = float(item["progress_percent"])
                media = {k: v for k, v in item.items() if k not in _PROGRESS_FIELDS}
                items.append(PlaybackRecord(
                    provider=self.provider, provider_label=self.provider_label, instance_id=instance_id, instance_label=instance_label,
                    remote_id=str(item.get("_bingebase_playback_id") or key), canonical_key=key, media_type=item["type"],
                    title=str(item.get("series_title") or item.get("title") or ""), episode_title=titles.get(key, ""),
                    series_title=str(item.get("series_title") or ""), season=item.get("season"), episode=item.get("episode"),
                    year=item.get("year"), ids=dict(item.get("ids") or {}), progress_percent=percent,
                    duration_seconds=round(duration) if duration else None,
                    remaining_seconds=max(0, round(duration * (100 - percent) / 100)) if duration else None,
                    progress_at=item.get("progress_at"), updated_at=item.get("progress_at"),
                    can_mark_watched=True, can_update_progress=writable, can_remove_progress=writable,
                    capability_messages=[] if writable else [FREE_MESSAGE],
                    provider_metadata={"history_item": media, "show_ids": item.get("show_ids", {}),
                                       "duration_ms": int_value(item.get("duration_ms"), 0)}))
            return PlaybackListResult(ok=True, provider=self.provider, instance_id=instance_id, items=items, refreshed_at=utc_now_iso())
        except BingeBaseSyncError as exc:
            return PlaybackListResult(ok=False, provider=self.provider, instance_id=instance_id, error_code=exc.reason,
                                      message=str(exc) or "BingeBase resume points could not be read.",
                                      remote_status=exc.status_code or None,
                                      retryable=exc.status_code in (429, 500, 502, 503, 504) or bool(exc.retry_after))

    def _apply(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str, operation: str,
               progress_percent: float | None = None, watched_at: str | None = None) -> PlaybackActionResult:
        metadata = record.get("provider_metadata")
        source = metadata.get("history_item") if isinstance(metadata, Mapping) else None
        if not isinstance(source, Mapping):
            return public_failure(provider=self.provider, instance_id=instance_id, operation=operation,
                                  error_code="missing_media", message="Missing BingeBase playback media.")
        item = dict(source)
        if operation == "update_progress":
            if progress_percent is None or not 0 < progress_percent < 100:
                return public_failure(provider=self.provider, instance_id=instance_id, operation=operation,
                                      error_code="invalid_progress", message="A valid playback position is required.")
            duration = int_value(metadata.get("duration_ms"), 0) if isinstance(metadata, Mapping) else 0
            item.update(progress_percent=progress_percent, progress_at=utc_now_iso())
            if duration > 0:
                item.update(duration_ms=duration, progress_ms=round(duration * progress_percent / 100))
        elif operation == "mark_watched":
            item.update(watched=True, watched_at=watched_at or utc_now_iso())
        try:
            module = BINGEBASEModule(config_view, instance_id)
            if operation == "remove_progress":
                result = module.remove("progress", [item])
            else:
                result = module.add("progress" if operation == "update_progress" else "history", [item])
        except BingeBaseSyncError as exc:
            return public_failure(provider=self.provider, instance_id=instance_id, operation=operation,
                                  error_code=exc.reason, message=str(exc) or "BingeBase update failed.")
        skipped = next((row for row in result.get("results", []) if row.get("status") == "skipped"), None)
        reason = str(skipped.get("reason") or "") if skipped else ""
        unchanged = reason == "progress_unchanged"
        ok = bool(result.get("ok")) and (bool(result.get("confirmed_keys")) or unchanged)
        failure = next(iter(result.get("unresolved") or []), {})
        if skipped and not unchanged:
            text = outcome_text(reason)
            message = text[1] if text else "BingeBase kept its own resume point."
        elif skipped:
            message = "Playback update skipped."
        else:
            message = "BingeBase updated." if ok else str(failure.get("message") or "BingeBase update could not be verified.")
        return PlaybackActionResult(
            ok=ok, provider=self.provider, instance_id=instance_id, operation=operation,
            remote_id=str(record.get("remote_id") or ""), canonical_key=str(record.get("canonical_key") or ""),
            status="skipped" if skipped else "applied" if ok else "failed", reason=reason, message=message,
            error_code="" if ok else reason or str(failure.get("reason") or "write_not_verified"),
            history_result=result if operation == "mark_watched" else None)

    def mark_watched(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                     instance_label: str, watched_at: str | None = None) -> PlaybackActionResult:
        return self._apply(config_view, record, instance_id=instance_id, operation="mark_watched", watched_at=watched_at)

    def update_progress(self, config_view: Mapping[str, Any], record: Mapping[str, Any], progress_percent: float, *,
                        instance_id: str, instance_label: str) -> PlaybackActionResult:
        return self._apply(config_view, record, instance_id=instance_id, operation="update_progress",
                           progress_percent=progress_percent)

    def remove_progress(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                        instance_label: str) -> PlaybackActionResult:
        return self._apply(config_view, record, instance_id=instance_id, operation="remove_progress")
