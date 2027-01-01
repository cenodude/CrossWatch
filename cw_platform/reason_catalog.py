# cw_platform/reason_catalog.py
# CrossWatch - Provider Outcome Text
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re


def rewatch_window_text(hours: int = 12) -> tuple[str, str]:
    span = f"{hours} hour" if hours == 1 else f"{hours} hours"
    return (f"Same watch within {span}", f"The destination already has a play of this title within {span} of this one, so it counts as the same watch and was not added again.")


def rewatch_window_reason(hours: int) -> str:
    return f"rewatch_window:{int(hours)}"


def stored_rewatch_window_text(code: object, reason: object) -> tuple[str, str] | None:
    if str(code or "").strip().lower() != "rewatch_window":
        return None
    found = re.fullmatch(r"rewatch_window:(\d+)", str(reason or "").strip())
    return rewatch_window_text(int(found[1])) if found else None


OUTCOMES = {
    "user_ignored": ("Ignored", "You ignored this item, so it is not added, updated or removed."),
    "finish_unknown": ("Not sure if you finished it", "The service does not say how far this was watched. Select it if you finished it."),
    "outside_supported_progress_window": ("Progress outside supported range", "Scrob progress sync accepts positions above 5% and below 90%. This position was not written because it falls outside that range."),
    "missing_duration_or_percent": ("Playback data missing", "The item needs a usable runtime and progress percentage. Refresh the source progress before retrying."),
    "missing_supported_id_or_type": ("Media identity unsupported", "The item lacks a supported media ID or media type for this operation. Check its metadata and mapping before retrying."),
    "coverage_unavailable": ("Episode coverage unavailable", "CrossWatch could not check which episodes are already collected on Scrob. Refresh the destination collection before retrying."),
    "watchlist_unavailable": ("Destination watchlist unavailable", "CrossWatch could not resolve or create the destination watchlist. Check the selected list and account permissions before retrying."),
    "active_session": ("Active playback preserved", "The destination is currently playing this item. Its playback progress was preserved."),
    "same_origin": ("Source progress preserved", "The source and destination refer to the same provider instance. Progress was preserved to avoid changing the source playback state."),
    "target_newer": ("Newer destination progress preserved", "The destination has more recent playback progress. Its position was preserved."),
    "missing_source_timestamp": ("Resume date missing", "The source did not say when this resume point was saved, so CrossWatch cannot tell which side is newer. The destination was left unchanged."),
    "already_watched": ("Already watched or started", "The destination already has this title as watched or started, so it was left unchanged."),
    "resend_failed": ("Smaller retry failed", "The provider refused a group of titles, and sending them again in a smaller group also failed. Check the provider connection and the current destination state before retrying."),
    "not_found_unmatched": ("Batch failures could not be matched", "The provider reported missing items that CrossWatch could not associate with the submitted entries. Check the destination before retrying; some entries may have been applied."),
    "missing_progress_or_supported_id": ("Media ID or progress missing", "The item needs a supported media ID and usable playback progress. Refresh its metadata and progress before retrying."),
    "missing_tmdb_id_or_unsupported_type": ("TMDB identity unsupported", "This operation needs a TMDB ID and a supported media type. Check the item's metadata and mapping before retrying."),
    "invalid": ("Invalid item result", "The provider did not return a valid result for this item. Check the destination before retrying."),
    "missing_result": ("Item result missing", "The provider response did not include a result for this item. Check the destination before retrying; the update may already have taken effect."),
    "ignored": ("Update ignored by provider", "The provider reported that it ignored this update. Check its response and current destination state before retrying."),
    "not_ok": ("Provider reported an unsuccessful update", "The request completed, but the provider reported that the update was unsuccessful. Check its response and current destination state before retrying."),
    "missing_ids": ("Media IDs missing", "The item has no usable media IDs. Check its metadata or correct its mapping before retrying."),
    "missing_supported_id": ("Supported media ID missing", "The item has no media ID supported by this destination operation. Check its metadata or correct its mapping before retrying."),
    "missing_tmdb_id": ("TMDB ID missing", "The destination needs a TMDB ID for this item. Check its metadata or correct its mapping before retrying."),
    "missing_remote_item_id": ("Destination entry ID missing", "CrossWatch could not identify the destination entry to change. Refresh the destination data before retrying."),
    "missing_watched_at": ("Watched date missing", "The source item has no usable watched date. Supply a valid date before retrying this history change."),
    "missing_position": ("Playback position missing", "The item has no usable playback position. Refresh the source progress before retrying."),
    "missing_duration": ("Runtime missing", "The item has no usable runtime. Check its metadata before retrying this progress or history change."),
    "watched_rule_unavailable": ("Watched rule unavailable", "CrossWatch could not read the Tofa watched rule, so it cannot tell whether this position would mark the title watched. Check the Tofa connection before retrying."),
    "missing_position_or_duration": ("Playback data missing", "The item needs a usable playback position and runtime. Refresh the source data before retrying."),
    "missing_ids_or_rating": ("Media IDs or rating missing", "A usable media ID and rating are required. Check the source item before retrying."),
    "missing_ids_or_watched_at": ("Media IDs or watched date missing", "A usable media ID and watched date are required. Check the source item before retrying."),
    "missing_show_ids_or_season": ("Show ID or season missing", "The item needs a show ID and a valid season number. Check the episode mapping before retrying."),
    "missing_show_ids_or_s/e": ("Episode identity incomplete", "The item needs a show ID and valid season and episode numbers. Check the episode mapping before retrying."),
    "invalid_episode_coordinates": ("Invalid episode numbers", "The season or episode number is missing or invalid. Check the source numbering before retrying."),
    "missing_or_invalid_rating": ("Rating missing or invalid", "The destination could not use this rating. Check its value and the destination's rating scale before retrying."),
    "rating_must_be_1_to_10": ("Rating outside supported range", "This destination requires a rating from 1 to 10. Correct the source rating before retrying."),
    "invalid_item": ("Invalid media item", "CrossWatch could not use this item's metadata. Refresh the source data or correct the item before retrying."),
    "unsupported_type": ("Media type unsupported", "This destination operation does not support the item's media type. Check the selected feature and item type."),
    "unsupported_feature": ("Feature unsupported", "This provider does not support the requested sync feature. Choose a supported feature or destination."),
    "read_only": ("Destination is read-only", "This destination resource cannot be changed through this integration. Choose a writable destination."),
    "collection_write_unsupported": ("Collection writes unsupported", "This integration can read the server's collection but cannot add or remove library items through collection sync."),
    "media_not_found": ("Media could not be resolved", "The provider could not resolve this media item. Check the source IDs and mapping before retrying."),
    "resolve_failed": ("Destination match failed", "CrossWatch could not resolve a destination item. Check its IDs, mapping and destination scope before retrying."),
    "not_anime_or_no_mapping": ("Anime mapping unavailable", "The item is not supported as anime or has no usable anime mapping. Check the media type and mapping before retrying."),
    "anime_mapping_unavailable": ("Anime mapping unavailable", "The anime mapping data could not be loaded. Check the mapping configuration before retrying."),
    "anime_media_type_mismatch": ("Anime media type differs", "The mapped anime entry has an incompatible media type. Correct the mapping before retrying."),
    "episode_out_of_range": ("Episode outside destination range", "The episode number exceeds the destination anime entry's supported range. Check the episode mapping."),
    "unknown_completed_total": ("Completed episode total unknown", "CrossWatch cannot safely update completed history without knowing the destination entry's episode total. Refresh its metadata before retrying."),
    "existing_watch_status_preserved": ("Existing watch status preserved", "The destination already has a watch status that this operation preserves. No replacement status was written."),
    "existing_newer": ("Existing watch preserved", "The destination already has a watch at the same time or newer within the sync tolerance. The existing watch was preserved."),
    "existing_untimed": ("Existing watched state preserved", "The destination already marks this item as watched without a usable date. The existing watched state was preserved."),
    "already_absent": ("Already absent", "The item is already absent from the destination. No removal was needed."),
    "duplicate": ("Already recorded", "The provider reported this item as already recorded. No additional entry was needed."),
    "progress_unchanged": ("Progress already matches", "The destination progress already matches the requested state. No update was needed."),
    "add_failed": ("Addition failed", "The destination addition failed. Check the provider connection and response before retrying."),
    "remove_failed": ("Removal failed", "The destination removal failed. Check the current destination state before retrying."),
    "clear_progress_failed": ("Progress could not be cleared", "The destination playback progress could not be cleared. Check its current state and connection before retrying."),
    "progress_write_failed": ("Progress update failed", "The destination progress update failed. Check its current position and connection before retrying."),
    "history_write_failed": ("History update failed", "The destination history update failed. Check its current history before retrying to avoid an unintended duplicate watch."),
    "rate_failed": ("Rating update failed", "The destination rating could not be saved. Check the rating value and provider connection before retrying."),
    "clear_failed": ("Rating could not be cleared", "The destination rating could not be cleared. Check the current rating and provider connection before retrying."),
    "favorite_failed": ("Could not add to favorites", "The destination could not mark this item as a favorite. Check its current state and connection before retrying."),
    "unfavorite_failed": ("Could not remove from favorites", "The destination could not remove this item's favorite status. Check its current state and connection before retrying."),
    "tag_add_failed": ("Tag not added", "The destination did not add the tag to this title. Check the account's permission to edit titles before retrying."),
    "tag_remove_failed": ("Tag not removed", "The destination did not remove the tag from this title. Check the account's permission to edit titles before retrying."),
    "not_in_tag": ("Tag not on this title", "The destination does not have this title with the tag, so there was nothing to remove."),
    "not_in_label": ("Label not on this title", "Plex does not have this title with the label, so there was nothing to remove."),
    "playlist_add_failed": ("Playlist addition failed", "The item could not be added to the destination playlist. Check the playlist's current contents and permissions before retrying."),
    "playlist_remove_failed": ("Playlist removal failed", "The item could not be removed from the destination playlist. Refresh its contents before retrying."),
    "collection_add_failed": ("Collection addition failed", "The item could not be added to the destination collection. Check the collection's current contents and permissions before retrying."),
    "collection_remove_failed": ("Collection removal failed", "The item could not be removed from the destination collection. Refresh its contents before retrying."),
    "not_in_collection": ("Collection item not found", "CrossWatch could not find this item in the destination collection. Refresh the collection before retrying."),
    "not_in_playlist": ("Playlist item not found", "CrossWatch could not find this item in the destination playlist. Refresh the playlist before retrying."),
    "write_not_verified": ("Update not confirmed", "CrossWatch could not confirm the requested destination state after the update. Check the destination before retrying; the update may already have taken effect."),
    "verification_failed": ("Verification could not finish", "CrossWatch could not complete the destination check after the request. Check the destination before retrying; the update may already have taken effect."),
    "readback_mismatch": ("Destination state differs", "The destination state read after the update did not match the requested state. Inspect the destination before retrying."),
    "not_removed": ("Removal not confirmed", "CrossWatch could not confirm the requested removal. Refresh the destination and check whether the item is still present before retrying."),
    "request_failed": ("Provider request failed", "The provider request could not be completed. Check the connection and provider response before retrying."),
    "request_rejected": ("Provider rejected the request", "The provider rejected the request. Check its response, account permissions and supplied item data before retrying."),
    "invalid_response": ("Unexpected provider response", "The provider returned an unexpected response, so CrossWatch could not safely interpret the result. Check the provider connection and version before retrying."),
    "invalid_credentials": ("Credentials rejected", "The provider rejected the credentials. Reconnect the selected provider account before retrying."),
    "connect_failed": ("Connection failed", "CrossWatch could not connect to the provider. Check the server address, availability and connection settings before retrying."),
    "missing_server": ("Server connection missing", "No usable server connection is available for this operation. Check the selected provider connection before retrying."),
    "missing_viewer": ("Account identity unavailable", "CrossWatch could not identify the authenticated account. Reconnect the selected provider account before retrying."),
    "provider_credentials_changed": ("Connection credentials changed", "The selected connection no longer matches the credentials used for this operation. Refresh the connection and start a new review."),
    "missing_tmdb_metadata_api_key": ("TMDB metadata key missing", "This lookup needs a TMDB metadata API key. Configure the metadata connection before retrying."),
    "trakt_limit": ("Trakt account limit reached", "The requested addition exceeds a Trakt account limit. Check the account's current limits and destination contents before retrying."),
    "trakt_account_locked": ("Trakt account locked", "Trakt reported that this account is locked or deactivated. Sign in on Trakt to check the account status, then retry."),
    "trakt_vip_required": ("Trakt VIP required", "This Trakt operation is only available for Trakt VIP accounts. Upgrade the account on Trakt or turn this feature off for the pair."),
    "list_full": ("List capacity reached", "The destination list has reached its capacity. Remove items or use another list before retrying."),
    "write_partially_rejected": ("Item rejected in batch", "The provider rejected this item in a batch request. Other items may have succeeded. Check this item's IDs and the destination before retrying."),
    "trakt_destination_collision": ("Conflicting destination watch", "Different source entries resolve to the same Trakt item and watch date. Check their episode mappings before retrying."),
    "trakt_show_unresolved": ("Trakt show not found", "CrossWatch could not resolve the source show on Trakt. Check the show IDs and episode mapping before retrying."),
    "trakt_history_alias_rebuild_pending": ("History event mapping pending", "CrossWatch has not safely matched the stored history events to Trakt. Refresh history and resolve any ambiguous event mappings before retrying removal."),
    "trakt_history_id_required_for_rewatch_remove": ("Watch event ID required", "Removing a particular rewatch requires its Trakt history event ID. Refresh destination history before retrying."),
    "shared_user_ratings_unsupported": ("Shared-user ratings unsupported", "This Plex rating operation is not supported for the selected shared user. Use a supported account connection."),
    "pms_transient": ("Plex server request incomplete", "The Plex server request could not finish. Check the server connection and current destination state before retrying."),
    "discover+library failed": ("Plex watchlist lookup failed", "Neither Plex Discover nor the server library path could complete this watchlist operation. Check the item IDs and Plex connections before retrying."),
    "simkl_anime_remove_unmapped": ("Anime removal mapping missing", "The source episode could not be mapped to SIMKL's anime numbering for removal. Correct the anime mapping before retrying."),
    "simkl_anime_season_zero_unmapped": ("Anime special mapping missing", "This anime special could not be mapped safely to SIMKL's native episode numbering. Check the special's mapping before retrying."),
    "unsupported_history_season_rollup": ("Season history rollup unsupported", "This history operation cannot safely represent the item as a whole season. Supply individual episodes with valid IDs and watched dates."),
    "stremio_rating_below_threshold": ("Rating below configured threshold", "The source rating does not meet the configured Stremio reaction threshold. No rating was written."),
    "stremio_rating_already_set": ("Rating already matches", "The destination already has the requested Stremio rating reaction. No update was needed."),
    "floppy_rating_zero_is_clear": ("Zero rating requires removal", "A zero rating represents clearing the rating. Use the rating removal operation instead of adding a zero rating."),
    "floppy_rating_episode_unwatched": ("Episode not watched on Floppy", "An unwatched episode can only be rated when its season is already in your Floppy library and Floppy is up to date. CrossWatch does not add a season as Planning just to store a rating. Once the episode is watched on Floppy, retry the rating."),
    "floppy_rating_unwatched": ("Title not on Floppy", "Floppy only keeps ratings for titles in your Floppy library. CrossWatch does not add them as Planning just to store a rating. Once the title is watched or added on Floppy, retry the rating."),
    "replay_unwatch_failed": ("Rewatch reset failed", "The destination could not reset the watched state needed for this progress update. Check its watched state before retrying."),
    "target_state_or_write_failed": ("Progress update could not finish", "CrossWatch could not read the destination state or complete the progress update. Check the destination before retrying."),
    "copies_lookup_failed": ("Copy lookup failed", "CrossWatch could not finish looking up destination copies. Check the selected libraries and server connection before retrying."),
    "write_failed": ("Destination update failed", "The destination update failed. Check its current state and the provider response before retrying."),
    "history_unchanged": ("History already matches", "The destination history already matches the requested state. No update was needed."),
    "invalid_progress": ("Invalid playback progress", "The source progress cannot be represented by the destination. Check the position, runtime and media metadata before retrying."),
    "rewatch_window": rewatch_window_text(),
    "playing_now": ("Playing now", "This title is playing on a media server right now, so its resume point was not written. The next sync after playback stops writes it."),
    "already_completed": ("Already watched", "This title was finished after this resume point was saved, so the old resume point was not written. A newer play is synced as usual."),
    "unsupported_item": ("Item cannot be written", "The item could not be converted into a supported destination request. Check its media type and required metadata before retrying."),
    "nuvio_other_library_status": ("Already tracked in Nuvio", "Nuvio keeps the watchlist as the plan to watch status. This title already has another status in the Nuvio library, so it cannot be put on the watchlist."),
    "nuvio_id_conflict": ("Nuvio IDs disagree", "The available IDs do not identify a consistent Nuvio library entry. Check the mapping before retrying removal."),
    "nuvio_history_invalid": ("Invalid history data", "The source history item could not be converted into valid Nuvio history data. Check its media identity and watched date."),
    "simkl_anime_episode_unmapped": ("Anime episode mapping missing", "The episode could not be mapped to SIMKL's native anime numbering. Check its anime identity and numbering before retrying."),
    "simkl_anime_id_unresolved": ("SIMKL anime entry not found", "CrossWatch could not resolve the anime entry on SIMKL. Check its media IDs and anime mapping."),
    "missing_show_ids_or_s/e_or_watched_at": ("Episode history data incomplete", "This history item needs a show ID, season and episode numbers, and a watched date. Check the source metadata before retrying."),
    "missing_show_tmdb_or_episode_numbers": ("Episode TMDB identity incomplete", "This item needs its show's TMDB ID and valid season and episode numbers. Check its metadata or mapping before retrying."),
    "missing_imdb_id": ("IMDb ID missing", "This destination operation requires an IMDb ID. Check the item's metadata or mapping before retrying."),
    "zero_progress": ("No progress to write", "This item has no positive playback progress to save. Use the progress removal operation if you intend to clear progress."),
    "missing_title": ("Title missing", "This operation requires a media title. Refresh the source metadata before retrying."),
    "trakt_history_event_not_found": ("Watch event not found", "CrossWatch could not find the requested Trakt watch event. Refresh destination history and check the event ID and watched date."),
    "trakt_special_unmapped": ("Special episode mapping missing", "The special could not be mapped safely to a Trakt episode. Check the special's episode identity before retrying."),
    "trakt_absolute_number_unresolved": ("Absolute episode number unresolved", "The absolute episode number could not be matched safely to Trakt's episode catalog. Check the episode ordering and mapping."),
    "floppy_collection_episodes_only": ("Individual episodes required", "Floppy collection sync requires individual episodes for TV items. Whole shows and seasons cannot be added by this operation."),
    "floppy_watchlist_missing": ("Destination watchlist unavailable", "CrossWatch could not identify the destination watchlist. Check the selected Floppy list before retrying."),
    "mdblist_play_collapsed": ("Separate watch not created", "MDBList reported that this request did not add a separate play. Check the destination history before retrying this watch."),
    "mdblist_play_report_missing": ("Watch not confirmed", "MDBList did not return an acknowledgment for this watch. CrossWatch will retry it."),
    "play_not_found": ("Watch event not found", "The destination could not find the requested watch event to remove. Refresh destination history and check its event ID."),
    "play_response_unmatched": ("Watch response could not be matched", "CrossWatch could not associate a returned watch event with the submitted entries. Check destination history before retrying; a watch may already have been recorded."),
    "invalid_api_path": ("Invalid provider request path", "CrossWatch could not construct a valid provider request path. Check the connection configuration and report the failure if it persists."),
}

ALIASES = {
    "missing_supported_id_or_rating": "missing_ids_or_rating",
    "missing_scrob_media_id": "missing_remote_item_id", "missing_list_item_id": "missing_remote_item_id",
    "missing_remote_playback_id": "missing_remote_item_id", "missing_collection_id": "missing_remote_item_id",
    "missing_history_entry_id": "missing_remote_item_id", "missing_in_progress_id": "missing_remote_item_id",
    "missing_supported_id_or_watched_at": "missing_ids_or_watched_at",
    "missing_supported_id_or_position": "missing_progress_or_supported_id",
    "missing_identity": "missing_ids", "missing_key": "missing_ids", "missing ids": "missing_ids",
    "missing_supported_ids": "missing_supported_id", "no_external_ids": "missing_ids",
    "missing_media_identity": "missing_ids", "missing_simkl_supported_id": "missing_ids",
    "stremio_id_missing": "missing_ids", "stremio_rating_id_missing": "missing_ids",
    "missing_list_entry_id": "missing_remote_item_id", "no_entry_id": "missing_remote_item_id",
    "missing_remote_history_id": "missing_remote_item_id", "missing_remote_rating_id": "missing_remote_item_id",
    "missing_remote_resume_id": "missing_remote_item_id", "missing_history_id": "missing_remote_item_id",
    "playlist_item_id_unavailable": "missing_remote_item_id", "playlist_item_ids_unavailable": "missing_remote_item_id",
    "nuvio_video_id_missing": "missing_remote_item_id", "mdblist_playback_id_missing": "missing_remote_item_id",
    "simkl_playback_id_missing": "missing_remote_item_id", "trakt_playback_id_missing": "missing_remote_item_id",
    "missing_watch_timestamp": "missing_watched_at", "missing_progress": "missing_position", "progress_ms_missing": "missing_position",
    "missing season/episode": "missing_show_ids_or_s/e", "episode scope or ids missing": "missing_show_ids_or_s/e",
    "season scope or ids missing": "missing_show_ids_or_season", "invalid season number": "invalid_episode_coordinates",
    "invalid season/episode number": "invalid_episode_coordinates", "missing_episode_show": "missing_show_ids_or_s/e",
    "invalid_rating": "missing_or_invalid_rating", "missing_or_invalid_type": "unsupported_type",
    "unsupported_media_type": "unsupported_type", "invalid_media_type": "unsupported_type",
    "stremio_watchlist_type_unsupported": "unsupported_type", "floppy_rating_type_unsupported": "unsupported_type",
    "not_anime_or_no_match": "not_anime_or_no_mapping", "not_mapped": "not_anime_or_no_mapping",
    "kitsu_history_unknown_completed_total": "unknown_completed_total", "myanimelist_history_unknown_completed_total": "unknown_completed_total",
    "anilist_history_anime_mapping_unavailable": "anime_mapping_unavailable",
    "add_exception": "add_failed", "remove_exception": "remove_failed", "delete_failed": "remove_failed",
    "anime_write_failed": "history_write_failed", "anime_remove_failed": "remove_failed",
    "nuvio_history_write_failed": "history_write_failed", "stremio_history_write_failed": "history_write_failed",
    "nuvio_progress_write_failed": "progress_write_failed", "stremio_progress_write_failed": "progress_write_failed",
    "nuvio_library_write_failed": "write_failed", "stremio_watchlist_write_failed": "write_failed",
    "nuvio_progress_delete_failed": "clear_progress_failed", "stremio_rating_write_failed": "rate_failed",
    "no_collection_item": "not_in_collection", "verify_failed": "verification_failed",
    "verify_or_userdata_failed": "verification_failed", "nuvio_history_verification_failed": "readback_mismatch",
    "nuvio_library_verification_failed": "readback_mismatch", "nuvio_progress_verification_failed": "readback_mismatch",
    "mdblist_progress_verification_failed": "readback_mismatch", "simkl_progress_verification_failed": "readback_mismatch",
    "trakt_progress_verification_failed": "readback_mismatch", "not_confirmed": "write_not_verified",
    "mdblist_progress_clear_unconfirmed": "not_removed", "simkl_progress_delete_unconfirmed": "not_removed",
    "trakt_progress_delete_unconfirmed": "not_removed", "trakt_history_remove_unconfirmed": "not_removed",
    "cancel_not_confirmed": "not_removed", "unscrobble_failed": "remove_failed",
    "invalid_api_token": "invalid_credentials", "invalid_api_key": "invalid_credentials",
    "no_plex_server": "missing_server", "no_server": "missing_server",
    "list_item_limit": "list_full", "simkl_not_found": "media_not_found", "unknown_on_simkl": "media_not_found",
    "missing_external_ids": "missing_ids", "premium_required": "movieparadise_premium_required",
    "simkl_not_found:movies": "media_not_found", "simkl_not_found:shows": "media_not_found",
    "child_not_resolved": "media_not_found", "show_not_resolved": "media_not_found",
    "nuvio_id_missing": "missing_ids", "nuvio_library_replace_failed": "write_failed",
    "clear_progress_unconfirmed": "not_removed", "rejected": "request_rejected",
    "unsupported_history_item": "unsupported_item", "unsupported_progress_item": "unsupported_item",
    "unsupported_rating_item": "unsupported_item", "trakt_episode_not_found": "media_not_found",
    "trakt_episode_id_unresolved": "media_not_found", "missing_rating": "missing_or_invalid_rating",
    "missing_show_ids": "missing_ids", "missing_episode_number": "invalid_episode_coordinates",
    "missing_season": "invalid_episode_coordinates", "invalid watched_at": "missing_watched_at",
    "path_not_found": "resolve_failed", "unsupported_progress_type": "unsupported_type",
    "floppy_collection_type_unsupported": "unsupported_type", "floppy_progress_type_unsupported": "unsupported_type",
    "floppy_duration_missing": "missing_duration", "floppy_progress_missing": "missing_position",
    "floppy_tmdb_id_missing": "missing_tmdb_id", "floppy_episode_id_missing": "missing_ids",
    "floppy_season_id_missing": "missing_ids", "mdblist_episode_number_missing": "invalid_episode_coordinates",
    "mdblist_movie_imdb_missing": "missing_imdb_id", "mdblist_show_imdb_missing": "missing_imdb_id",
    "nuvio_duration_missing": "missing_duration", "nuvio_duration_invalid": "missing_duration",
    "simkl_movie_id_missing": "missing_ids", "simkl_parent_id_missing": "missing_ids",
    "simkl_episode_id_missing": "missing_ids", "trakt_episode_id_missing": "missing_ids",
    "trakt_title_missing": "missing_title", "trakt_duration_missing": "missing_duration",
    "floppy_collection_id_missing": "missing_remote_item_id", "floppy_collection_remove_failed": "collection_remove_failed",
    "floppy_collection_unresolved": "resolve_failed", "floppy_progress_unresolved": "resolve_failed",
    "floppy_history_remove_failed": "remove_failed", "floppy_history_type_unsupported": "unsupported_type",
    "floppy_history_write_not_readable": "write_not_verified", "floppy_rating_missing": "missing_or_invalid_rating",
    "floppy_watchlist_remove_failed": "remove_failed", "not_seen_live": "write_not_verified",
    "missing_mdblist_play_id": "missing_remote_item_id", "mdblist_duration_missing": "missing_duration",
    "simkl_duration_missing": "missing_duration", "mdblist_progress_missing": "missing_position",
    "simkl_progress_missing": "missing_position", "trakt_progress_missing": "missing_position",
    "missing_season_episode": "invalid_episode_coordinates", "missing_show_tmdb_id": "missing_tmdb_id",
    "invalid_json": "invalid_response",
    "floppy_error": "request_failed",
}

for _provider in ("kodi", "silo", "tofa", "emby", "jellyfin", "plex"):
    ALIASES[f"{_provider}_collection_write_unsupported"] = "collection_write_unsupported"

for _provider in ("mdblist", "nuvio", "simkl", "trakt"):
    ALIASES[f"{_provider}_progress_invalid"] = "invalid_progress"
    ALIASES[f"{_provider}_id_missing"] = "missing_ids"
    ALIASES[f"{_provider}_media_type_unsupported"] = "unsupported_type"


OUTCOMES.update({
    "movieparadise_waiting_daily_limit": ("Waiting for the Movie Paradise daily limit", "Movie Paradise accepts a limited number of changes per UTC day. This item was not sent yet and is tried again on the next sync after 00:00 UTC."),
    "movieparadise_retry_later": ("Movie Paradise asked to retry later", "Movie Paradise did not process this item this time. It is tried again on the next sync."),
    "movieparadise_catalog_pending": ("Title still being added to Movie Paradise", "Movie Paradise is still fetching this title or its episodes. It is tried again on the next sync."),
    "movieparadise_new_title_limit": ("Movie Paradise new-title limit reached", "Movie Paradise adds a limited number of titles it does not have yet per 24 hours. This item is tried again on a later sync."),
    "movieparadise_in_library": ("Already tracked in Movie Paradise", "Movie Paradise keeps the watchlist as a status. This title is already tracked with another status, so it cannot be put on the watchlist."),
    "movieparadise_not_in_library": ("Title not tracked in Movie Paradise", "Movie Paradise only accepts ratings and show statuses for titles in your library. The change is written once the title is tracked, for example after its history syncs."),
    "movieparadise_premium_required": ("Movie Paradise Premium required", "Movie Paradise only accepts resume points from Premium accounts."),
    "movieparadise_finished": ("Already watched in Movie Paradise", "Movie Paradise has a play of this title after this pause, so the older resume point was not written."),
    "movieparadise_newer_position": ("Newer resume point in Movie Paradise", "Movie Paradise already holds a resume point for this title, or another episode of the show, paused at the same time or later."),
    "movieparadise_dropped": ("Dropped in Movie Paradise", "The title is dropped in Movie Paradise, so it takes no resume points."),
    "movieparadise_cleared": ("Resume point removed in Movie Paradise", "This resume point was removed in Movie Paradise after the pause, so it was not written back."),
    "movieparadise_before_connect": ("Paused before Movie Paradise was connected", "Movie Paradise only takes resume points paused after CrossWatch was connected."),
    "movieparadise_library_limit": ("Movie Paradise library limit reached", "Your Movie Paradise plan allows no more tracked titles."),
    "movieparadise_protected_tracking_data": ("Movie Paradise entry kept", "The title carries your own data in Movie Paradise, such as notes, a rating, a favorite, tags or progress, so it was not removed."),
    "movieparadise_structure_changed": ("Movie Paradise episode structure changed", "Movie Paradise changed the episode structure of this show. The next sync uses the new structure."),
    "movieparadise_state_changed": ("Changed in Movie Paradise meanwhile", "The value changed in Movie Paradise after it was read. Nothing was written; the next sync uses the current value."),
    "scrob_episode_not_in_library": ("Episode not in Scrob yet", "Scrob only accepts ratings for episodes it already has, for example after they were watched or synced there. The rating can be written once the episode is in Scrob."),
    "scrob_undated_unsupported":("Scrob version cannot store an unknown date", "This Scrob version saves today for a watch without a date, so the watch was not kept. Update Scrob to store unknown dates."),
    "bulk_delete_failed": ("Watches not removed", "PublicMetaDB did not confirm the removal of every watch of this title. Try again, or remove it on PublicMetaDB."),
    "flicklist_single_play_remove_unsupported": ("Single watch cannot be removed", "FlickList removes every watch of a title at once, so one watch was left alone. Remove the single watch on FlickList."),
    "movieparadise_claimed": ("Watched as part of a whole show", "This episode is watched in Movie Paradise because the whole show was marked watched. Removing plays cannot undo that; change it in the Movie Paradise app."),
    "movieparadise_too_many_plays": ("Too many plays to remove", "Movie Paradise removes at most 50 plays of one title at once. Remove them in the Movie Paradise app."),
    "movieparadise_unreleased": ("Episode not aired yet", "Movie Paradise does not record watches for episodes that have not aired."),
    "movieparadise_skipped": ("Episode marked as skipped", "This episode is marked as skipped in Movie Paradise, so no watch was recorded."),
    "movieparadise_rewatch_limit": ("Movie Paradise rewatch limit reached", "Movie Paradise allows no more rewatches of this title."),
    "movieparadise_has_rewatches": ("First watch still has rewatches", "Movie Paradise does not remove a first watch while the episode still has rewatches."),
    "movieparadise_managed_play": ("Play managed by Movie Paradise", "This play comes from a whole-show rewatch or an import in Movie Paradise and cannot be removed on its own."),
    "movieparadise_unknown_episode": ("Episode not in Movie Paradise", "Movie Paradise has no such season or episode for this show."),
    "movieparadise_ambiguous_episode": ("Episode ID matches several episodes", "The episode ID matches more than one episode in Movie Paradise, so nothing was written."),
    "movieparadise_ambiguous": ("Title ID matches several titles", "The ID matches more than one title in Movie Paradise, so nothing was written."),
    "movieparadise_type_mismatch": ("Movie or show mismatch", "The ID belongs to a movie in Movie Paradise while the item is a show, or the other way round."),
    "movieparadise_too_many_episodes": ("Too many episodes in one change", "Movie Paradise accepts at most 300 episodes in one show or season change."),
    "movieparadise_smart_list": ("Movie Paradise smart list", "Smart lists fill themselves in Movie Paradise and cannot be changed."),
    "movieparadise_list_locked": ("Movie Paradise list locked", "This list is locked by your Movie Paradise plan limit."),
    "movieparadise_list_full": ("Movie Paradise list full", "This Movie Paradise list cannot take more titles."),
    "movieparadise_list_not_found": ("Movie Paradise list not found", "The list no longer exists in Movie Paradise."),
    "movieparadise_not_in_list": ("Title not in the list", "The title is not on this Movie Paradise list, so it cannot be moved."),
    "movieparadise_duplicate": ("Title named twice", "The title appears more than once in the same request."),
    "movieparadise_request_failed": ("Movie Paradise request failed", "CrossWatch could not complete the request to Movie Paradise. It is tried again on the next sync."),
    "movieparadise_rejected": ("Movie Paradise refused this item", "Movie Paradise did not accept this change. Check the item in Movie Paradise before retrying."),
    "bingebase_already_watched": ("Already tracked in BingeBase", "BingeBase keeps the watchlist as the plan to watch status. This title already has another status there, so it cannot be put on the watchlist."),
    "bingebase_retry_later": ("BingeBase asked to retry later", "BingeBase did not process this item this time. It is tried again on the next sync."),
    "bingebase_waiting_daily_limit": ("Waiting for the BingeBase daily limit", "BingeBase allows a set number of requests per UTC day. This item was not sent yet and is tried again after 00:00 UTC."),
    "bingebase_removal_limit": ("BingeBase removal limit reached", "BingeBase allows a set number of removals per day. Allow large removals on the BingeBase website, or wait for the next day."),
    "bingebase_pro_required": ("BingeBase PRO required", "BingeBase only keeps resume points for PRO accounts."),
    "bingebase_numbering_unchecked": ("Episode numbers not confirmed by BingeBase", "BingeBase cannot confirm which episode these season and episode numbers mean for this show. The episode is written once its own ID is known."),
    "bingebase_not_aired": ("Episode not aired yet", "BingeBase does not record watches for episodes that have not aired."),
    "bingebase_future_date": ("Watch date in the future", "BingeBase does not accept watch dates in the future."),
    "bingebase_ids_conflict": ("IDs point to different titles", "The IDs of this item name different titles or episodes in BingeBase, so nothing was written."),
    "bingebase_ambiguous": ("ID matches several titles", "The ID matches more than one title or episode in BingeBase, so nothing was written."),
    "bingebase_ids_of_a_show": ("Episode carries the show IDs", "The episode was sent with IDs that belong to its show, so BingeBase did not write it."),
    "bingebase_episode_ids_equal_show_ids": ("Episode carries the show IDs", "The episode was sent with IDs that belong to its show, so BingeBase did not write it."),
    "bingebase_watched_since": ("Watched after this pause", "BingeBase has a play of this title after the pause, so the older resume point was not written."),
    "bingebase_past_watched_threshold": ("Past the watched threshold", "The resume point is past the BingeBase watched threshold, so it counts as watched and is not stored."),
    "bingebase_barely_started": ("Barely started", "BingeBase does not keep resume points this close to the start."),
    "bingebase_now_playing": ("Playing now in BingeBase", "This title is playing right now, so BingeBase keeps its live position instead."),
    "bingebase_newer_position_stored": ("Newer resume point in BingeBase", "BingeBase already holds a resume point for this title paused at the same time or later."),
    "bingebase_pushed_out": ("Pushed out by newer resume points", "BingeBase keeps up to 30 resume points, and newer ones took the place of this one."),
    "bingebase_status_missing_identity": ("BingeBase entry without IDs", "BingeBase returned an entry without usable IDs, so it was left out of status mapping."),
    "myanimelist_status_changed": ("Changed on MyAnimeList", "This title was changed or removed on MyAnimeList during the sync, so its status was left alone. It is checked again on the next sync."),
    "myanimelist_status_not_sent": ("MyAnimeList status not sent", "This title could not be read on MyAnimeList right before the update, so nothing was sent. It is tried again on the next sync."),
    "myanimelist_status_rejected": ("MyAnimeList refused the status", "MyAnimeList did not accept the status update, so nothing was changed. It is tried again on the next sync."),
    "nuvio_status_missing_identity": ("Nuvio entry without IDs", "Nuvio returned a library entry without a usable IMDb or TMDB ID, so it was left out of status mapping."),
    "nuvio_status_read_failed": ("Nuvio statuses not read", "CrossWatch could not read the Nuvio library, so no statuses were changed. It is tried again on the next sync."),
    "nuvio_status_not_supported": ("Nuvio server without statuses", "This Nuvio server does not store library statuses, so status mapping cannot be used with it. Self-hosted servers do not support statuses yet."),
    "nuvio_status_changed": ("Changed in Nuvio", "This title was changed or removed in Nuvio during the sync, so its status was left alone. It is checked again on the next sync."),
    "nuvio_status_not_sent": ("Nuvio status not sent", "The Nuvio library could not be read right before the update, so nothing was sent. It is tried again on the next sync."),
    "bingebase_request_failed": ("BingeBase request failed", "CrossWatch could not complete the request to BingeBase. It is tried again on the next sync."),
    "bingebase_rejected": ("BingeBase refused this item", "BingeBase did not accept this change. Check the item in BingeBase before retrying."),
})


OUTCOMES.update({
    "apply_failed": ("Write not confirmed", "The provider did not confirm this write. It is tried again on the next sync."),
    "apply_unconfirmed": ("Write not confirmed", "The provider accepted the request but did not confirm this item was saved. It is tried again on the next sync."),
    "apply_provider_unresolved": ("Not found at the provider", "The provider could not match this title. Check its IDs or add a mapping in the Analyzer."),
    "flapper": ("Retries paused after repeated failures", "This item failed on several syncs in a row, so automatic retries stopped. Fix the cause, then release it in the Analyzer to try again."),
    "blackbox": ("Skipped, retries are paused", "This item failed on several earlier syncs, so it is no longer retried automatically. Fix the cause, then release it in the Analyzer to try again."),
    "missing_destination_duration": ("Running time unknown at the destination", "The destination has no running time for this item, so the playback position could not be set."),
    "episode_ratings_unsupported": ("Episode ratings are unsupported by this integration", "This service does not accept episode ratings, so they are skipped."),
    "plex_cloud_title_unresolved": ("Title not found on Plex", "Plex could not find this title in its online catalog, so it was not added to the Plex list. Check its IDs."),
    "plex_lists_write_not_confirmed": ("List change not confirmed by Plex", "Plex did not show this change in the list when it was checked afterwards. It is tried again on the next sync."),
    "edit_dates_failed": ("SIMKL date change failed", "SIMKL did not accept the watch date change. It is tried again on the next sync."),
    "simkl_edit_dates_requires_auth_v2": ("Reconnect SIMKL to change dates", "Changing a watch date needs the newer SIMKL sign-in. Reconnect SIMKL in Settings, then sync again."),
    "simkl_edit_dates_unreadable": ("SIMKL date change unclear", "SIMKL answered the date change with a response CrossWatch could not read. It is checked again on the next sync."),
    "simkl_edit_dates_unconfirmed": ("SIMKL date change not confirmed", "SIMKL did not show the new watch date when it was checked afterwards. It is tried again on the next sync."),
    "wrong_media_type": ("Wrong type for this list", "This list only holds movies or only shows, so this item was skipped."),
    "remove_not_verified": ("Removal not confirmed", "The provider did not confirm the removal. It is tried again on the next sync."),
})

ALIASES["simkl_write_response_unconfirmed:edit_dates"] = "simkl_edit_dates_unconfirmed"

OUTCOMES.update({
    "floppy_episode_coord_missing": ("Episode not in Floppy", "Floppy has no such season or episode for this show in its TMDb numbering, so the watch was not written. Check the episode numbering or add a mapping in the Analyzer."),
    "floppy_collection_not_api_copy": ("Copy added outside CrossWatch", "Floppy only lets CrossWatch remove collection copies that CrossWatch created. This copy was added in Floppy or by an import, so remove it in Floppy."),
    "floppy_collection_entry_unlinked": ("Copy not linked to CrossWatch", "Floppy still lists this title in the collection, but the copy is not linked to CrossWatch, for example an older copy CrossWatch updated. Remove it in Floppy."),
    "floppy_status_missing_consumption": ("Floppy entry incomplete", "Floppy returned this title without the entry ID CrossWatch needs to change its status safely, so the status was left unchanged."),
    "floppy_status_duplicate_consumption": ("Several Floppy entries for one title", "This title has more than one entry in Floppy, so CrossWatch cannot tell which status to change. The status was left unchanged. Remove the extra entry in Floppy."),
    "floppy_status_duplicate_child": ("Duplicate season or episode in Floppy", "A season or episode of this show appears more than once in Floppy, so the show's status was left unchanged."),
    "floppy_status_incomplete_lists": ("Floppy list membership unknown", "Floppy did not report which lists this title is on, so CrossWatch cannot tell whether it is on your watchlist. The status was left unchanged."),
    "floppy_status_invalid_playback": ("Floppy playback entry skipped", "A Floppy playback entry is not a movie or episode, so it was left out of status mapping."),
    "floppy_status_missing_identity": ("Floppy entry without IDs", "Floppy returned an entry without usable IDs, so it was left out of status mapping."),
    "floppy_status_invalid_lists": ("Floppy lists unreadable", "Floppy returned a list without an ID or name, so the status read stopped. Check your lists in Floppy, then sync again."),
    "floppy_status_invalid_item": ("Floppy entry unreadable", "Floppy returned an entry without its media details, so the status read stopped. It is tried again on the next sync."),
    "floppy_status_snapshot_changed": ("Floppy changed during the read", "Floppy changed while CrossWatch was reading it, so nothing was written. It is tried again on the next sync."),
    "floppy_status_transition_blocked": ("Status change not safe in Floppy", "Floppy's current state for this title does not allow this status change safely, so nothing was written."),
    "floppy_status_write_rejected": ("Floppy did not confirm the status", "Floppy did not return the new status for this entry. It is tried again on the next sync."),
})

ALIASES["floppy_watchlist_write_failed"] = "add_failed"

for _op in ("add", "remove", "update"):
    for _prefix in ("", "two:"):
        ALIASES[f"{_prefix}apply:{_op}:failed"] = "apply_failed"
        ALIASES[f"{_prefix}apply:{_op}:no_confirmations_fallback"] = "apply_unconfirmed"
        ALIASES[f"{_prefix}apply:{_op}:fallback_unresolved"] = "apply_unconfirmed"
        ALIASES[f"{_prefix}apply:{_op}:provider_unresolved"] = "apply_provider_unresolved"


HTTP_OUTCOMES = {
    400: ("Invalid provider request", "The provider rejected the request format or data. Check the item metadata and provider response before retrying."),
    401: ("Authentication required", "The provider requires valid authentication. Reconnect the selected account before retrying."),
    403: ("Access denied", "The provider denied access. Check the selected account's permissions and credentials before retrying."),
    404: ("Requested resource not found", "The provider could not find the requested resource or endpoint. Check the destination connection and item identity."),
    409: ("Destination conflict", "The provider reported a conflict with its current state. Refresh the destination before retrying; an entry may already exist."),
    420: ("Provider limit reported", "The provider reported HTTP 420. Check its response and documented account or request limits before retrying."),
    422: ("Item data rejected", "The provider could not accept the supplied data. Check the item IDs, values and dates before retrying."),
    423: ("Account or resource locked", "The provider reported that the account or resource is locked. Check its status on the provider before retrying."),
    426: ("Provider upgrade required", "The provider requires an upgrade before accepting this operation. Check its response for the required protocol or account changes."),
    429: ("Provider request limit reached", "The provider is limiting requests. Wait for its retry interval before trying again."),
}


def outcome_text(code: str) -> tuple[str, str] | None:
    floppy = re.fullmatch(r"floppy_http_([45][0-9]{2})(?::.*)?", code, flags=re.DOTALL)
    floppy_detail = re.fullmatch(r"(floppy_[a-z0-9_]+):.*", code, flags=re.DOTALL)
    if floppy:
        code = f"http_{floppy[1]}"
    elif floppy_detail:
        code = floppy_detail[1]
    outcome = OUTCOMES.get(ALIASES.get(code, code))
    if outcome:
        return outcome
    http = re.fullmatch(r"http[:_]([45][0-9]{2})", code)
    if http:
        status = int(http[1])
        if status in HTTP_OUTCOMES:
            return HTTP_OUTCOMES[status]
        if status >= 500:
            return "Provider service error", "The provider reported a server error. Check its availability and current destination state before retrying."
        return "Provider request rejected", "The provider rejected the request. Check the HTTP status, account permissions and supplied data before retrying."
    exception = re.fullmatch(r"(add_failed|remove_failed|write_failed):[a-z_][a-z0-9_]*", code)
    return OUTCOMES[exception[1]] if exception else None
