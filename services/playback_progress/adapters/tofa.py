# services/playback_progress/adapters/tofa.py
# CrossWatch - Tofa Playback Progress Adapter
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any, Mapping

from providers.auth._auth_TOFA import TofaError
from providers.sync._mod_TOFA import OPS, TOFAModule
from providers.sync.tofa._common import TofaSyncError, all_files, as_int, cfg_section, library, library_scope, resolve_item, safe_json, tofa_request
from ..models import PlaybackActionResult, PlaybackCapabilities, PlaybackListResult, PlaybackRecord, utc_now_iso
from .base import PlaybackProgressAdapter, public_failure


class TofaPlaybackAdapter(PlaybackProgressAdapter):
    provider = "tofa"
    provider_label = "Tofa"
    ops = OPS

    def _module(self, config_view: Mapping[str, Any], instance_id: str) -> TOFAModule:
        return TOFAModule({**config_view, "_cw_provider_instance": instance_id})

    def capabilities(self, config_view: Mapping[str, Any], *, instance_id: str, instance_label: str) -> PlaybackCapabilities:
        try:
            configured = OPS.is_configured({**config_view, "_cw_provider_instance": instance_id})
        except Exception:
            configured = False
        return PlaybackCapabilities(
            provider=self.provider, provider_label=self.provider_label, instance_id=instance_id, instance_label=instance_label,
            configured=configured, read=configured, mark_watched=configured, update_progress=configured,
            remove_progress=configured, bulk_remove_progress=configured,
            bulk_mark_watched=configured, bulk_update_progress=configured, supports_movies=configured, supports_episodes=configured,
            reason="" if configured else "Tofa is not connected for this profile.")

    def _playing(self, module: TOFAModule) -> set[str]:
        try:
            resp = tofa_request(module, "GET", "/system/playback/sessions")
        except TofaError:
            return set()
        if resp.status_code != 200:
            return set()
        rows = safe_json(resp)
        user = str(cfg_section(module).get("user_id") or "")
        return {str(r.get("media_file_id") or "") for r in rows or [] if isinstance(r, Mapping) and (not user or str(r.get("user_id") or "") == user)}

    def list_progress(self, *args: Any, **kwargs: Any) -> PlaybackListResult:
        with library_scope():
            return self._list_progress(*args, **kwargs)

    def _list_progress(self, config_view: Mapping[str, Any], *, instance_id: str, instance_label: str,
                       force_refresh: bool = False) -> PlaybackListResult:
        try:
            module = self._module(config_view, instance_id)
            index = module.build_index("progress")
            lib = library(module)
            playing = self._playing(module)
            items = []
            for key, item in index.items():
                target, kind = resolve_item(lib, item)
                files = all_files(lib, kind, target) if target else []
                remote = ":".join(map(str, target)) if isinstance(target, tuple) else str(target or "")
                duration_ms = as_int(item.get("duration_ms"))
                duration = duration_ms / 1000 if duration_ms else None
                percent = float(item.get("progress_percent") or 0.0)
                active = bool(set(files) & playing)
                items.append(PlaybackRecord(
                    provider=self.provider, provider_label=self.provider_label, instance_id=instance_id, instance_label=instance_label,
                    remote_id=remote or key, canonical_key=key, media_type=item["type"],
                    title=str(item.get("series_title") or item.get("title") or ""),
                    episode_title="", series_title=str(item.get("series_title") or ""), season=item.get("season"), episode=item.get("episode"),
                    year=item.get("year"), ids=dict(item.get("ids") or {}), progress_percent=percent,
                    duration_seconds=round(duration) if duration else None,
                    remaining_seconds=max(0, round(duration * (100 - percent) / 100)) if duration else None,
                    progress_at=item.get("progress_at"), updated_at=item.get("progress_at"),
                    can_mark_watched=bool(files), can_update_progress=bool(files) and not active, can_remove_progress=bool(files) and not active,
                    capability_messages=["Playback is active."] if active else ([] if files else ["Not found in the Tofa library."]),
                    provider_metadata={"history_item": dict(item), "show_ids": item.get("show_ids", {}), "media_file_ids": files}))
            return PlaybackListResult(ok=True, provider=self.provider, instance_id=instance_id, items=items, refreshed_at=utc_now_iso())
        except (TofaSyncError, TofaError) as exc:
            return PlaybackListResult(ok=False, provider=self.provider, instance_id=instance_id, error_code=str(exc) or "tofa_error",
                                      message="Tofa playback request failed.", retryable=True)

    def _apply(self, *args: Any, **kwargs: Any) -> PlaybackActionResult:
        with library_scope():
            return self._apply_scoped(*args, **kwargs)

    def _apply_scoped(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                      operation: str, progress_percent: float | None = None, watched_at: str | None = None) -> PlaybackActionResult:
        metadata = record.get("provider_metadata")
        source = metadata.get("history_item") if isinstance(metadata, Mapping) else None
        if not isinstance(source, Mapping):
            return public_failure(provider=self.provider, instance_id=instance_id, operation=operation,
                                  error_code="missing_media", message="Missing Tofa playback media.")
        item = dict(source)
        if operation == "update_progress":
            duration = as_int(item.get("duration_ms"))
            if progress_percent is None or not 0 < float(progress_percent) < 100 or not duration:
                return public_failure(provider=self.provider, instance_id=instance_id, operation=operation,
                                      error_code="invalid_progress", message="A valid playback position is required.")
            item.update(progress_ms=round(duration * float(progress_percent) / 100), progress_at=utc_now_iso())
        elif operation == "mark_watched":
            item["watched_at"] = watched_at or utc_now_iso()
        try:
            module = self._module(config_view, instance_id)
            if operation == "remove_progress":
                result = module.remove("progress", [item])
            elif operation == "update_progress":
                result = module.add("progress", [item])
            else:
                result = module.add("history", [item])
        except (TofaSyncError, TofaError) as exc:
            return public_failure(provider=self.provider, instance_id=instance_id, operation=operation,
                                  error_code=str(exc) or "tofa_error", message="Tofa playback update failed.", retryable=True)
        confirmed = bool(result.get("confirmed_keys"))
        skipped = bool(result.get("skipped_keys"))
        unresolved = result.get("unresolved") or []
        reason = str((unresolved[0] or {}).get("status") or "") if unresolved else ""
        return PlaybackActionResult(
            ok=confirmed, provider=self.provider, instance_id=instance_id, operation=operation,
            remote_id=str(record.get("remote_id") or ""), canonical_key=str(record.get("canonical_key") or ""),
            status="applied" if confirmed else "skipped" if skipped else "failed", reason=reason or ("server_kept_position" if skipped else ""),
            message="Tofa updated." if confirmed else "Tofa kept its position." if skipped else "Tofa update could not be verified.",
            error_code="" if confirmed else reason or "write_not_verified",
            history_result=result if operation == "mark_watched" else None)

    def remove_progress(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                        instance_label: str) -> PlaybackActionResult:
        return self._apply(config_view, record, instance_id=instance_id, operation="remove_progress")

    def mark_watched(self, config_view: Mapping[str, Any], record: Mapping[str, Any], *, instance_id: str,
                     instance_label: str, watched_at: str | None = None) -> PlaybackActionResult:
        return self._apply(config_view, record, instance_id=instance_id, operation="mark_watched", watched_at=watched_at)

    def update_progress(self, config_view: Mapping[str, Any], record: Mapping[str, Any], progress_percent: float, *,
                        instance_id: str, instance_label: str) -> PlaybackActionResult:
        return self._apply(config_view, record, instance_id=instance_id, operation="update_progress", progress_percent=progress_percent)
