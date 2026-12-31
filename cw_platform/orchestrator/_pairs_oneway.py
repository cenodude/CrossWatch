# cw_platform/orchestrator/_pairs_oneway.py
# One-way synchronization logic for data pairs.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from ..path_matching import PathAliases, rekey_by_path, without_placeholders, without_replaced_paths

from ._episode_groups import HistoryGroups, note_identity_conflicts

from ._pairs_utils import pair_endpoint_config, pair_feature_libraries
from ._scope import provider_call
from collections.abc import Mapping
from typing import Any

import os
import re
import datetime as _dt

from ._progress_completion import fcfg_for_progress_target, progress_caps_from_ops, resume_moved_keys, single_resume_per_show
from ..run_control import cancel_requested
from ..interactive_reads import read_once
from ..matching_details import match_details
from ..reason_labels import reason_hint, reason_message


def load_feature_state(state_store: Any, feature: str) -> dict[str, Any]:
    load_features = getattr(state_store, "load_state_features", None)
    if callable(load_features):
        state = load_features({feature})
        return state if isinstance(state, dict) else {}
    load_all = getattr(state_store, "load_state", None)
    if callable(load_all):
        state = load_all()
        return state if isinstance(state, dict) else {}
    return {}


def _emit_item_failures(emit, provider, feature, pair, keys, key2item, bb_res, instance: str | None = None, failure_details: Mapping[str, Any] | None = None) -> None:
    try:
        prom = set((bb_res or {}).get("promoted_keys") or [])
        hidden = _reviewed_keys(feature, provider, instance, keys or [])
        all_keys = [k for k in (keys or []) if k not in hidden]
        if not all_keys:
            return
        total = len(all_keys)
        unresolved_reasons = failure_details if failure_details is not None else load_unresolved_map(provider, feature, cross_features=False, instance=instance)

        def _reason_for_key(k: str) -> str:
            from_state = unresolved_reasons.get(k) if isinstance(unresolved_reasons, Mapping) else None
            if isinstance(from_state, Mapping):
                reason = str(from_state.get("reason") or "").strip()
                if reason:
                    return reason
            if failure_details is not None:
                return "apply:add:failed"
            item = key2item.get(k)
            if isinstance(item, Mapping):
                for field in ("_cw_unresolved_hint", "hint", "reason", "error"):
                    reason = str(item.get(field) or "").strip()
                    if reason:
                        return reason
            return "apply:add:failed"

        reason_counts: dict[str, int] = {}
        for k in all_keys:
            reason = _reason_for_key(k)
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
        items = [
            {"key": k, "item": key2item.get(k), "promoted": k in prom, "reason": _reason_for_key(k),
             "explanation": reason_message(_reason_for_key(k), provider=provider, feature=feature),
             "match_details": match_details((unresolved_reasons.get(k) or {}).get("match_details"))}
            for k in all_keys
        ]
        for item in items:
            provider_hint = reason_hint((unresolved_reasons.get(item["key"]) or {}).get("hint"), item["reason"])
            if provider_hint:
                item["hint"] = provider_hint
                item["explanation"] = reason_message(provider_hint, provider=provider, feature=feature) or item["explanation"]
        if prom:
            reason_counts["promoted"] = len(prom & set(all_keys))
        emit(
            "archive:item_failures",
            provider=provider,
            destination_instance=instance,
            feature=feature,
            pair=pair,
            op="add",
            items=items,
            total=total,
            shown=len(items),
            omitted=0,
            reason_counts=reason_counts,
        )
    except Exception:
        pass


def _emit_item_resolutions(emit, provider, feature, pair, keys, key2item, instance: str | None = None) -> None:
    try:
        all_keys = [k for k in (keys or []) if k]
        if not all_keys:
            return
        items = [{"key": k, "item": key2item.get(k)} for k in all_keys]
        emit(
            "archive:item_resolutions",
            provider=provider,
            destination_instance=instance,
            feature=feature,
            pair=pair,
            op="add",
            items=items,
            total=len(all_keys),
        )
    except Exception:
        pass


def filter_provider_adds(ops, cfg, feature, items):
    hook = getattr(ops, "filter_cached_adds", None)
    if not items or not callable(hook):
        return items
    try:
        return provider_call(lambda view: hook(view, items, feature=feature), cfg)
    except Exception:
        return items


def settle_queued_adds(ops, cfg, feature, items, *, complete, dbg):
    hook = getattr(ops, "settle_queued_adds", None)
    if not complete or feature != "history" or not callable(hook):
        return
    try:
        dropped = provider_call(lambda view: hook(view, items, feature=feature), cfg)
        if dropped:
            dbg("history.queued_dropped", feature=feature, dropped=dropped)
    except Exception as exc:
        dbg("history.queued_settle_failed", feature=feature, error=type(exc).__name__)


def compute_effective_add(
    *,
    attempted_keys,
    prov_confirmed,
    confirmed_keys,
    still_unresolved,
    skipped_keys,
    have_exact_keys,
    verify_after_write,
    provider_skipped,
    deferred_keys=(),
    uncertain_keys=(),
    cancelled=False,
) -> dict[str, Any]:
    unres = set(still_unresolved or set())
    deferred = set(deferred_keys or ())
    skset = set(skipped_keys or set()) | deferred
    conf = [k for k in (confirmed_keys or []) if k not in unres and k not in skset]
    pc = int(prov_confirmed or 0)
    if have_exact_keys:
        pc = min(pc or len(conf), len(conf))
    ambiguous_partial = (not have_exact_keys) and bool(provider_skipped) and bool(pc) and (pc < len(conf))
    strict_pessimist = (not have_exact_keys) and (not verify_after_write) and bool(still_unresolved)
    if strict_pessimist or ambiguous_partial:
        eff = 0
    else:
        eff = len(conf) if (verify_after_write or have_exact_keys) else min(pc, len(conf))
    skipped_success = [k for k in (attempted_keys or []) if k in skset and k not in deferred]
    success_keys = conf if (verify_after_write or have_exact_keys) else conf[:eff]
    success_keys = list(dict.fromkeys(list(success_keys) + skipped_success))
    sset = set(success_keys)
    uncertain = set(uncertain_keys or ())
    failed_keys = [] if cancelled else [k for k in (attempted_keys or []) if k not in sset and k not in skset and k not in uncertain
                                        and (not strict_pessimist or k in unres)]
    return {
        "effective": int(eff),
        "prov_confirmed": int(pc),
        "ambiguous_partial": bool(ambiguous_partial),
        "success_keys": success_keys,
        "failed_keys": failed_keys,
    }


def current_attempt_unresolved_keys(
    attempted_keys,
    unresolved_before,
    unresolved_after,
    provider_unresolved_keys,
) -> set[str]:
    attempted = {str(k) for k in (attempted_keys or []) if k}
    before = {str(k) for k in (unresolved_before or set()) if k}
    after = {str(k) for k in (unresolved_after or set()) if k}
    provider = {str(k) for k in (provider_unresolved_keys or set()) if k}
    return attempted & ((after - before) | provider)


def compute_effective_remove(
    *,
    attempted_keys,
    provider_confirmed_count,
    provider_confirmed_keys,
    provider_unresolved_count=0,
    provider_errors=0,
) -> dict[str, Any]:
    attempted = [str(k) for k in (attempted_keys or []) if k]
    exact = {str(k) for k in (provider_confirmed_keys or []) if k}
    if exact:
        success = [k for k in attempted if k in exact]
        return {
            "effective": len(success),
            "ambiguous": False,
            "have_exact_keys": True,
            "success_keys": success,
            "failed_keys": [k for k in attempted if k not in exact],
        }
    pc = int(provider_confirmed_count or 0)
    clean = int(provider_unresolved_count or 0) == 0 and int(provider_errors or 0) == 0
    if attempted and pc == len(attempted) and clean:
        return {
            "effective": len(attempted),
            "ambiguous": False,
            "have_exact_keys": False,
            "success_keys": list(attempted),
            "failed_keys": [],
        }
    return {
        "effective": 0,
        "ambiguous": bool(attempted) and pc > 0,
        "have_exact_keys": False,
        "success_keys": [],
        "failed_keys": list(attempted),
    }


def resolve_baseline_writes(baseline_keys, key2item, result) -> list:
    dest_map = (result or {}).get("confirmed_destinations")
    dest_map = dest_map if isinstance(dest_map, Mapping) else {}
    keys = [str(k) for k in (baseline_keys or []) if k]
    if dest_map:
        presence_raw = (result or {}).get("presence_confirmed_keys")
        if isinstance(presence_raw, list) and presence_raw:
            keys = [str(x) for x in presence_raw if x]
    out: list = []
    for k in keys:
        mapped = dest_map.get(k) if dest_map else None
        if isinstance(mapped, Mapping) and isinstance(mapped.get("item"), Mapping):
            out.append((str(mapped.get("key") or "") or k, dict(mapped["item"])))
            continue
        v = (key2item or {}).get(k)
        if v:
            out.append((k, v))
    return out


def select_baseline_keys(success_keys, result) -> list:
    presence_raw = (result or {}).get("presence_confirmed_keys")
    if isinstance(presence_raw, list):
        pcset = {str(x) for x in presence_raw if x}
        return [k for k in (success_keys or []) if k in pcset]
    return list(success_keys or [])


from ..provider_instances import normalize_instance_id

from ..collection_media import media_update as _collection_media_update
from ..id_map import REVIEW_FIELD, migrate_media_index, minimal as _minimal, canonical_key as _ck, merge_ids as _merge_ids, episode_own_ids as _episode_own_ids, _norm_type, part_fragment as _part_fragment, kind_suffixes as _kind_suffixes, match_order as _match_order, KIND_SCOPED_ID_KEYS
from ..history_events import has_history_watch, history_sync_key, minimal_history_item
from ._anime_kinds import learn_anime_kinds, match_type as _match_type, split_merged_rows, with_anime_kinds
from ..anime_mapping.service import (
    anime_mapping_pair_feature_options as _anime_pair_feature_options,
    anime_only_adds as _anime_only_adds,
    config_with_pair_feature_options as _anime_config_with_pair_feature_options,
    enrich_index_for_pair as _anime_enrich_index_for_pair,
)
from ..anime_mapping.history_coords import (
    HistoryCoordinateAliases as _HistoryCoordinateAliases,
    build_history_coordinate_aliases as _build_history_coordinate_aliases,
    limited_fragment_ids as _limited_fragment_ids,
)
from ._snapshots import (
    build_snapshots_for_feature,
    emit_cloud_history_read,
    bust_snapshot_cache,
    coerce_suspect_snapshot,
    module_checkpoint,
    needs_post_apply_refresh,
    prepare_source_snapshot,
    provider_index_semantics,
    prev_checkpoint,
    refresh_destination_after_apply,
    require_snapshot,
)
from ._applier import apply_add, apply_remove, apply_update
from ._history_redates import (
    REDATE_FIELD,
    apply_confirmed_redates,
    history_redates_supported,
    pair_history_redates,
    retain_unconfirmed_redates,
)
from ._chunking import effective_chunk_size
from ._unresolved import load_unresolved_keys, load_unresolved_map, load_unresolved_pending, record_unresolved, clear_unresolved, clear_matched_history_retries, clear_library_skipped, is_remove_retry_reason
from ._planner import diff, diff_ratings, diff_progress, _pick_rating, _pick_rated_at, _ts_epoch
from ._phantoms import PhantomGuard
from ._reviewed import account as _account_reviewed, reviewed_keys as _reviewed_keys
from ._tombstones import clear_items_for_feature, media_tombstone_tokens


from ._pairs_utils import (
    carried_fields,
    ratings_step_for,
    ratings_zero_for,
    collection_media_updates_for,
    collection_copies_for,
    collection_copy_details_for,
    declared_types_for,
    config_with_pair_libraries as _config_with_pair_libraries,
    LIBRARIES_APPLIED_BY_ADAPTER,
    library_baseline,
    library_id_of,
    library_ids_by_key,
    missing_libraries,
    _supports_feature,
    _resolve_flags,
    _health_status,
    _health_feature_ok,
    _rate_remaining,
    _apply_verify_after_write_supported,
    manual_policy as _manual_policy,
    merge_manual_adds as _merge_manual_adds,
    manual_corrections as _manual_corrections,
    own_manual_blocks as _own_manual_blocks,
    filter_manual_block as _filter_manual_block,
    filter_viewing_blocks as _filter_viewing_blocks,
    viewing_blocks as _viewing_blocks,
)
from ._pairs_massdelete import maybe_block_mass_delete as _maybe_block_mass_delete
from ._pairs_blocklist import apply_blocklist
from ._specials import filter_specials_index, specials_excluded
from ._dropped import apply_dropped_tags, matches_dropped_show as _matches_dropped_show, preview_dropped_tags, provider_dropped_mode, reads_dropped, tags_dropped, with_written
from .. import library_presence as _library_presence
from ._history_rewatches import (
    collapse_history_latest,
    config_with_history_rewatches,
    filter_history_events,
    compare_history_events,
    HistoryEventIndex,
    history_timestamp_tolerance_seconds,
    history_rewatch_pair_enabled,
    history_rewatches_requested,
)
from ._history_copies import config_with_history_copies, copy_gap_adds, history_copies_requested, take_copy_gaps
from ._history_resets import apply_reset_unwatches, load_reset_plan, preview_reset_unwatches
from ._pair_skips import hold_previous_skips, previous_skips, progress_mark, record_pair_skips
from ._completed_watches import load_completed, split_completed, with_late_positions, without_older
from ._playing_now import playing_tokens, split_playing
from ._same_watch import same_watch_marks, split_same_watch
from ._ignored_titles import IgnoredRun
from ._watched_titles import split_watched_titles, watched_title_marks
from ..history_dates import split_unknown_dates
from ._continue_watching import requested as continue_watching_requested, sync_removals as sync_continue_watching_removals

# Blackbox imports
from ._blackbox import load_blackbox_keys, record_attempts, record_success

_PROVIDER_KEY_MAP = {
    "PLEX": "plex",
    "JELLYFIN": "jellyfin",
    "EMBY": "emby",
    "KODI": "kodi",
}


def _rekey_index_to_match_other_keys(
    idx0: Mapping[str, Any],
    other0: Mapping[str, Any],
    *,
    typed_tokens: Any,
    merge_payload: Any,
) -> dict[str, Any]:
    if not idx0 or not other0:
        return dict(idx0 or {})

    def _alias_index_local(idx: Mapping[str, Any]) -> dict[str, str]:
        out: dict[str, str] = {}
        for ck, it in (idx or {}).items():
            if not isinstance(it, Mapping):
                continue
            anime = _match_type(it) == "anime"
            for tok in typed_tokens(it):
                if anime and tok in out and _match_type(idx[out[tok]]) != "anime":
                    continue
                out[str(tok)] = str(ck)
        return out

    other_alias = _alias_index_local(other0)
    other_tmdb = {t: k for t, k in other_alias.items() if str(t).startswith("tmdb:")}
    other_imdb = {t: k for t, k in other_alias.items() if str(t).startswith("imdb:")}
    other_tvdb = {t: k for t, k in other_alias.items() if str(t).startswith("tvdb:")}

    out: dict[str, Any] = {}
    for ck, it in (idx0 or {}).items():
        if not isinstance(it, Mapping):
            out[str(ck)] = it
            continue

        ck_s = str(ck)
        if ck_s in other0:
            out[ck_s] = dict(it)
            continue

        toks = _match_order(typed_tokens(it), _match_type(it))
        mk: str | None = None

        for tok in toks:
            if str(tok).startswith("tmdb:") and tok in other_tmdb:
                mk = other_tmdb[tok]
                break
        if not mk:
            for tok in toks:
                if str(tok).startswith("imdb:") and tok in other_imdb:
                    mk = other_imdb[tok]
                    break
        if not mk:
            for tok in toks:
                if str(tok).startswith("tvdb:") and tok in other_tvdb:
                    mk = other_tvdb[tok]
                    break

        if not mk:
            out[ck_s] = dict(it)
            continue

        existing = out.get(mk)
        if isinstance(existing, Mapping):
            out[mk] = merge_payload(existing, it)
        else:
            out[mk] = dict(it)

    return out


def _provider_ignore_dropped_enabled(cfg: Mapping[str, Any], provider_key: str, feature: str) -> bool:
    return provider_dropped_mode(cfg, provider_key, feature) == "ignore"


def _provider_tag_dropped_enabled(cfg: Mapping[str, Any], provider_key: str, feature: str) -> bool:
    return provider_dropped_mode(cfg, provider_key, feature) == "tag"


def _load_provider_dropped_tokens(ops: Any, cfg: Mapping[str, Any]) -> set[str]:
    getter = getattr(ops, "dropped_show_tokens", None)
    if not callable(getter):
        return set()
    try:
        raw = provider_call(lambda view: read_once(["dropped", ops.name()], lambda: getter(view)), cfg)
        if isinstance(raw, set):
            return {str(x) for x in raw if str(x).strip()}
        if isinstance(raw, (list, tuple)):
            return {str(x) for x in raw if str(x).strip()}
        return set()
    except Exception:
        return set()


def _filter_index_for_dropped_shows(idx: dict[str, Any], dropped_tokens: set[str]) -> tuple[dict[str, Any], int]:
    if not idx or not dropped_tokens:
        return dict(idx or {}), 0
    out: dict[str, Any] = {}
    removed = 0
    for k, v in (idx or {}).items():
        if isinstance(v, Mapping) and _matches_dropped_show(v, dropped_tokens):
            removed += 1
            continue
        out[k] = v
    return out, removed


def _filter_items_for_dropped_shows(items: list[dict[str, Any]], dropped_tokens: set[str]) -> tuple[list[dict[str, Any]], int]:
    if not items or not dropped_tokens:
        return list(items or []), 0
    out: list[dict[str, Any]] = []
    removed = 0
    for it in (items or []):
        if isinstance(it, Mapping) and _matches_dropped_show(it, dropped_tokens):
            removed += 1
            continue
        out.append(it)
    return out, removed


def _history_upsert_supported(ops: Any, feature: str) -> bool:
    if str(feature or "").strip().lower() != "history":
        return False
    try:
        caps = ops.capabilities() or {}
        per = caps.get("history") if isinstance(caps, Mapping) else None
        if isinstance(per, Mapping):
            return bool(per.get("upsert"))
    except Exception:
        pass
    return False


def _history_watched_at_value(it: Mapping[str, Any] | None) -> Any:
    if not isinstance(it, Mapping):
        return None
    return it.get("watched_at") or it.get("last_watched_at")


def _history_watched_at_epoch(it: Mapping[str, Any] | None) -> int | None:
    raw = _history_watched_at_value(it)
    if raw in (None, ""):
        return None
    try:
        s = str(raw).strip().replace("Z", "+00:00").replace(" ", "T")
        dt = _dt.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_dt.timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def _history_watched_at_differs(src_item: Mapping[str, Any], dst_item: Mapping[str, Any] | None) -> bool:
    src_ts = _history_watched_at_epoch(src_item)
    if src_ts is None:
        return False
    dst_ts = _history_watched_at_epoch(dst_item)
    if dst_ts is None:
        return True
    return int(src_ts) != int(dst_ts)


def _index_semantics(ops, feature: str, *, cfg: Mapping[str, Any] | None = None, provider: str = "") -> str:
    return provider_index_semantics(ops, cfg or {}, feature)

# Enrichment and hydration of index payloads
def _enrich_index_payload(cur: dict[str, Any], prev: dict[str, Any], feature: str) -> dict[str, Any]:
    if not cur or not prev:
        return dict(cur or {})

    def _iso_to_epoch(v: Any) -> int | None:
        if not v:
            return None
        try:
            s = str(v).strip().replace("Z", "+00:00").replace(" ", "T")
            dt = _dt.datetime.fromisoformat(s)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=_dt.timezone.utc)
            return int(dt.timestamp())
        except Exception:
            return None

    def _pick_newest(a: Any, b: Any) -> Any:
        if type(a) is str and type(b) is str and a == b:
            return a
        ae = _iso_to_epoch(a)
        be = _iso_to_epoch(b)
        if be is None:
            return a
        if ae is None or be > ae:
            return b
        return a

    out: dict[str, Any] = {}
    for k, cv in (cur or {}).items():
        pv = (prev or {}).get(k)
        if not isinstance(cv, Mapping) or not isinstance(pv, Mapping):
            out[str(k)] = cv
            continue

        merged: dict[str, Any] = carried_fields(pv, cv, feature)

        sids_prev = pv.get("show_ids") if isinstance(pv.get("show_ids"), Mapping) else None
        sids_cur = cv.get("show_ids") if isinstance(cv.get("show_ids"), Mapping) else None
        sids = _merge_ids(sids_prev, sids_cur)

        # Merge IDs
        ids_prev = pv.get("ids") if isinstance(pv.get("ids"), Mapping) else None
        ids_cur = cv.get("ids") if isinstance(cv.get("ids"), Mapping) else None
        if ids_prev and _norm_type(cv.get("type") or pv.get("type")) == "episode":
            ids_prev = _episode_own_ids(ids_prev, sids)
        ids = _merge_ids(ids_prev, ids_cur)
        if ids:
            merged["ids"] = ids

        if sids:
            merged["show_ids"] = sids

        # Overlay fields from current.
        for fk, fv in cv.items():
            if fk in ("ids", "show_ids"):
                continue
            if fv is None:
                continue
            if isinstance(fv, str) and fv == "":
                continue
            merged[fk] = fv

        if feature == "history":
            if "watched_at" in pv or "watched_at" in cv:
                merged["watched_at"] = _pick_newest(pv.get("watched_at"), cv.get("watched_at"))
        elif feature == "ratings":
            if "rated_at" in pv or "rated_at" in cv:
                merged["rated_at"] = _pick_newest(pv.get("rated_at"), cv.get("rated_at"))

        out[str(k)] = merged

    return out


def _hydrate_missing_fields(cur: dict[str, Any], donor: dict[str, Any], feature: str) -> dict[str, Any]:
    if not cur or not donor:
        return dict(cur or {})

    def _iso_to_epoch(v: Any) -> int | None:
        if not v:
            return None
        try:
            s = str(v).strip().replace("Z", "+00:00").replace(" ", "T")
            dt = _dt.datetime.fromisoformat(s)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=_dt.timezone.utc)
            return int(dt.timestamp())
        except Exception:
            return None

    def _pick_newest(a: Any, b: Any) -> Any:
        if type(a) is str and type(b) is str and a == b:
            return a
        ae = _iso_to_epoch(a)
        be = _iso_to_epoch(b)
        if be is None:
            return a
        if ae is None or be > ae:
            return b
        return a

    out: dict[str, Any] = {}
    for k, cv in (cur or {}).items():
        dv = (donor or {}).get(k)
        if not isinstance(cv, Mapping) or not isinstance(dv, Mapping):
            out[str(k)] = cv
            continue

        merged: dict[str, Any] = dict(cv)

        for fk, fv in dv.items():
            if fk in ("ids", "show_ids"):
                continue
            if merged.get(fk) in (None, "") and fv not in (None, ""):
                merged[fk] = fv

        ids_cur = cv.get("ids") if isinstance(cv.get("ids"), Mapping) else None
        ids_don = dv.get("ids") if isinstance(dv.get("ids"), Mapping) else None
        ids = _merge_ids(ids_cur, ids_don)
        if ids:
            merged["ids"] = ids

        sids_cur = cv.get("show_ids") if isinstance(cv.get("show_ids"), Mapping) else None
        sids_don = dv.get("show_ids") if isinstance(dv.get("show_ids"), Mapping) else None
        sids = _merge_ids(sids_cur, sids_don)
        if sids:
            merged["show_ids"] = sids

        if feature == "history":
            if "watched_at" in cv or "watched_at" in dv:
                merged["watched_at"] = _pick_newest(cv.get("watched_at"), dv.get("watched_at"))
        elif feature == "ratings":
            if "rated_at" in cv or "rated_at" in dv:
                merged["rated_at"] = _pick_newest(cv.get("rated_at"), dv.get("rated_at"))

        out[str(k)] = merged

    return out


def _effective_library_whitelist(
    cfg: Mapping[str, Any],
    provider_name: str,
    feature: str,
    fcfg: Mapping[str, Any],
) -> list[str]:
    if feature not in ("history", "ratings", "progress", "collection"):
        return []

    libs: list[str] = []

    lib_cfg = fcfg.get("libraries")
    if isinstance(lib_cfg, dict):
        if str(provider_name).upper() not in LIBRARIES_APPLIED_BY_ADAPTER:
            libs = pair_feature_libraries(fcfg, provider_name, cfg.get("_cw_provider_instance"))
    elif isinstance(lib_cfg, (list, tuple)):
        libs = [str(x).strip() for x in lib_cfg if str(x).strip()]

    if libs:
        return libs

    key = _PROVIDER_KEY_MAP.get(str(provider_name).upper())
    if not key:
        return []

    prov_cfg = cfg.get(key) or {}
    feat_cfg = (prov_cfg.get(feature) or {})
    base_libs = feat_cfg.get("libraries") or []
    if isinstance(base_libs, (list, tuple)):
        return [str(x).strip() for x in base_libs if str(x).strip()]

    return []

def _filter_index_by_libraries(idx: dict[str, Any], libs: list[str], *, allow_unknown: bool = False) -> dict[str, Any]:
    if not libs or not idx:
        return dict(idx)

    allowed = {str(x).strip() for x in libs if str(x).strip()}
    if not allowed:
        return dict(idx)

    out: dict[str, Any] = {}
    for ck, item in idx.items():
        v = item or {}
        lid = (
            v.get("library_id")
            or v.get("libraryId")
            or v.get("library")
            or v.get("section_id")
            or v.get("sectionId")
        )

        if lid is None:
            if allow_unknown:
                out[ck] = v
            continue

        if str(lid).strip() in allowed:
            out[ck] = v

    return out

# History key helpers
_HISTORY_KEY_RE = re.compile(r"^(?P<base>.+?)@(?P<ts>\d+)(?P<rest>.*)$")

def _history_bucket_sec(a: str, b: str, feature: str) -> int:
    if str(feature) != "history":
        return 0
    a_u = str(a or "").upper()
    b_u = str(b or "").upper()
    return 60 if (a_u == "TRAKT" or b_u == "TRAKT") else 0

def _history_ts_from_key(key: str) -> int | None:
    m = _HISTORY_KEY_RE.match(str(key))
    if not m:
        return None
    try:
        return int(m.group("ts"))
    except Exception:
        return None

def _bucket_ts(ts: int, bucket_sec: int) -> int:
    b = int(bucket_sec or 0)
    if b <= 1:
        return int(ts)
    return (int(ts) // b) * b

# Feature-specific filters
def _ratings_filter_index(idx: dict[str, Any], fcfg: Mapping[str, Any], allowed_types: set[str] | None = None) -> dict[str, Any]:
    alias = {"movies":"movie","movie":"movie","shows":"show","show":"show","anime":"show","animes":"show",
             "episodes":"episode","episode":"episode","ep":"episode","eps":"episode"}
    types_raw = [str(t).strip().lower() for t in (fcfg.get("types") or []) if isinstance(t, (str, bytes))]
    types = {alias.get(t, t.rstrip("s")) for t in types_raw if t}
    from_date = str(fcfg.get("from_date") or "").strip()

    def _keep(v: Mapping[str, Any]) -> bool:
        vt = alias.get(str(v.get("type","")).strip().lower(),
                       str(v.get("type","")).strip().lower().rstrip("s"))
        if types and vt not in types:
            return False
        if allowed_types is not None and vt not in allowed_types:
            return False
        if from_date:
            ra = (v.get("rated_at") or v.get("ratedAt") or "").strip()
            if not ra:
                return True
            if ra[:10] < from_date:
                return False
        return True

    return {k: v for k, v in idx.items() if _keep(v)}


def _media_type_filter_index(idx: dict[str, Any], fcfg: Mapping[str, Any]) -> dict[str, Any]:
    alias = {
        "movies": "movie",
        "movie": "movie",
        "shows": "show",
        "show": "show",
        "series": "show",
        "tv": "show",
        "anime": "show",
        "animes": "show",
        "seasons": "season",
        "season": "season",
        "episodes": "episode",
        "episode": "episode",
        "ep": "episode",
        "eps": "episode",
    }
    raw = fcfg.get("types")
    if isinstance(raw, (str, bytes)):
        raw_values = [raw]
    elif isinstance(raw, (list, tuple, set)):
        raw_values = list(raw)
    else:
        raw_values = ["movies"]
    types_raw = [str(t).strip().lower() for t in raw_values if isinstance(t, (str, bytes))]
    if "all" in types_raw:
        types = {"movie", "show", "season", "episode"}
    else:
        types = {alias.get(t, t.rstrip("s")) for t in types_raw if t}
    if not types:
        types = {"movie"}

    def _keep(v: Any) -> bool:
        if not isinstance(v, Mapping):
            return False
        raw = str(v.get("type", "")).strip().lower()
        vt = alias.get(raw, raw.rstrip("s"))
        return vt in types

    return {k: v for k, v in (idx or {}).items() if _keep(v)}

# One-way sync core
@with_anime_kinds
def run_one_way_feature(  # pyright: ignore[reportGeneralTypeIssues]
    ctx,
    src: str,
    dst: str,
    *,
    feature: str,
    fcfg: Mapping[str, Any],
    health_map: Mapping[str, Any],
) -> dict[str, Any]:
    cfg, emit, dbg = ctx.config, ctx.emit, ctx.dbg
    history_tolerance = history_timestamp_tolerance_seconds(cfg)
    src_inst = normalize_instance_id(os.getenv("CW_PAIR_SRC_INSTANCE"))
    dst_inst = normalize_instance_id(os.getenv("CW_PAIR_DST_INSTANCE"))
    sync_cfg = (cfg.get("sync") or {})
    provs = ctx.providers

    src = str(src).upper()
    dst = str(dst).upper()
    src_ops = provs.get(src)
    dst_ops = provs.get(dst)
    anime_pair_opts = _anime_pair_feature_options(cfg, fcfg, feature, src, dst, anime_only_default=(dst == "ANILIST"))
    provider_cfg = _anime_config_with_pair_feature_options(cfg, anime_pair_opts)
    provider_cfg = _config_with_pair_libraries(provider_cfg, fcfg, feature, (src, dst))

    emit("feature:start", src=src, dst=dst, feature=feature)

    if not src_ops or not dst_ops:
        ctx.emit_info(f"[!] Missing provider ops for {src}→{dst}")
        emit("feature:done", src=src, dst=dst, feature=feature)
        return {"ok": False, "added": 0, "removed": 0, "unresolved": 0}

    flags = _resolve_flags(fcfg, sync_cfg)
    allow_adds = flags["allow_adds"]
    allow_removes = flags["allow_removals"]

    Hs = health_map.get(f"{src}#{src_inst}") or health_map.get(src) or {}
    Hd = health_map.get(f"{dst}#{dst_inst}") or health_map.get(dst) or {}
    ss = _health_status(Hs)
    sd = _health_status(Hd)
    src_down = (ss == "down")
    dst_down = (sd == "down")
    if ss == "auth_failed" or sd == "auth_failed":
        emit("pair:skip", src=src, dst=dst, reason="auth_failed", src_status=ss, dst_status=sd)
        emit("feature:done", src=src, dst=dst, feature=feature)
        return {"ok": False, "added": 0, "removed": 0, "unresolved": 0}

    if (not _supports_feature(src_ops, feature)) or (not _supports_feature(dst_ops, feature)) \
       or (not _health_feature_ok(Hs, feature)) or (not _health_feature_ok(Hd, feature)):
        emit("feature:unsupported", src=src, dst=dst, feature=feature,
             src_supported=_supports_feature(src_ops, feature) and _health_feature_ok(Hs, feature),
             dst_supported=_supports_feature(dst_ops, feature) and _health_feature_ok(Hd, feature))
        emit("feature:done", src=src, dst=dst, feature=feature)
        return {"ok": True, "added": 0, "removed": 0, "unresolved": 0}

    if src_down:
        emit("writes:skipped", src=src, dst=dst, feature=feature, reason="source_down", instance=src_inst)
        emit("feature:done", src=src, dst=dst, feature=feature)
        return {"ok": True, "added": 0, "removed": 0, "unresolved": 0}

    include_observed = bool(sync_cfg.get("include_observed_deletes", True))
    if src_down or dst_down:
        include_observed = False

    history_rewatch_requested = history_rewatches_requested(feature, fcfg)
    history_event_mode = history_rewatch_pair_enabled(feature, fcfg, src, src_ops, dst, dst_ops)
    if history_event_mode:
        provider_cfg = config_with_history_rewatches(provider_cfg, True)
    elif history_rewatch_requested:
        provider_cfg = config_with_history_rewatches(provider_cfg, False)
        emit("debug", msg="history.rewatches.disabled", src=src, dst=dst, reason="provider_capability")

    def _cap_obsdel(ops) -> bool | None:
        try:
            caps = ops.capabilities() or {}
            if isinstance(caps, Mapping):
                per = caps.get(feature)
                if isinstance(per, Mapping) and per.get("observed_deletes") is not None:
                    v = per.get("observed_deletes")
                else:
                    v = caps.get("observed_deletes")
            else:
                v = None
            return None if v is None else bool(v)
        except Exception:
            return None

    try:
        if (_cap_obsdel(src_ops) is False) or (_cap_obsdel(dst_ops) is False):
            pair_key_dbg = "-".join(sorted([src, dst]))
            emit("debug",
                 msg="observed.deletions.partial",
                 feature=feature, pair=pair_key_dbg, reason="provider_capability")
    except Exception:
        pass

    def _cross_feature_unresolved(feature_name: str) -> bool:
        return str(feature_name or "").strip().lower() == "history"

    def _pause_for(pname: str, inst: str) -> int:
        rem = _rate_remaining(health_map.get(f"{pname}#{inst}") or health_map.get(pname))
        if rem is not None and rem < 10:
            emit("rate:slow", provider=pname, remaining=rem, extra_ms=1000)
            return 1000
        return 0

    def _bust_snapshot(pname: str) -> None:
        try:
            bust_snapshot_cache(getattr(ctx, "snap_cache", None), pname, feature)
        except Exception:
            pass

    coord_aliases: _HistoryCoordinateAliases = _HistoryCoordinateAliases.disabled()
    path_aliases = PathAliases((), False)

    def _typed_tokens(it: Mapping[str, Any]) -> set[str]:
        typ = _match_type(it)
        show_ids_raw = it.get("show_ids") if isinstance(it.get("show_ids"), Mapping) else {}
        ids_raw = it.get("ids") if isinstance(it.get("ids"), Mapping) else {}
        show_ids = dict(show_ids_raw or {})
        ids = dict(ids_raw or {})

        toks: set[str] = set(coord_aliases.tokens(it)) | path_aliases.tokens(it)

        if typ == "episode":
            if show_ids:
                for k in ("tmdb", "imdb", "tvdb", "trakt"):
                    v = ids.get(k)
                    if v is None or str(v) == "":
                        continue
                    show_v = show_ids.get(k)
                    if show_v is not None and str(show_v).lower() == str(v).lower():
                        continue
                    toks.add(f"{str(k).lower()}:{str(v).lower()}#episode")
            try:
                season_raw = it.get("season") if it.get("season") is not None else it.get("season_number")
                episode_raw = it.get("episode") if it.get("episode") is not None else it.get("episode_number")
                s = int(season_raw) if season_raw is not None else -1
                e = int(episode_raw) if episode_raw is not None else 0
            except Exception:
                s, e = -1, 0
            has_frag = bool(s >= 0 and e > 0)
            if has_frag:
                frag = f"#s{s:02d}e{e:02d}"
    
                for src_ids in (_limited_fragment_ids(coord_aliases, it, show_ids) if show_ids else ids,):
                    for k, v in src_ids.items():
                        if v is None or str(v) == "":
                            continue
                        toks.add(f"{str(k).lower()}:{str(v).lower()}{frag}")

            if not has_frag:
                for k, v in ids.items():
                    if v is None or str(v) == "":
                        continue
                    toks.add(f"{str(k).lower()}:{str(v).lower()}#episode")

        elif typ == "season":
            try:
                season_raw = it.get("season") if it.get("season") is not None else it.get("season_number")
                s = int(season_raw) if season_raw is not None else -1
            except Exception:
                s = -1
            if s >= 0:
                frag = f"#season:{s}"
                for src_ids in (_limited_fragment_ids(coord_aliases, it, show_ids) if show_ids else ids,):
                    for k, v in src_ids.items():
                        if v is None or str(v) == "":
                            continue
                        toks.add(f"{str(k).lower()}:{str(v).lower()}{frag}")

        else:
            for k, v in ids.items():
                if v is None or str(v) == "":
                    continue
                for suffix in _kind_suffixes(k, typ):
                    toks.add(f"{str(k).lower()}:{str(v).lower()}{suffix or _part_fragment(it)}")

        return toks

    def _sync_key(it: Mapping[str, Any], fallback_key: str | None = None) -> str:
        if feature == "history":
            return history_sync_key(it, fallback_key, event_mode=history_event_mode)
        return _ck(it) or (str(fallback_key or "").strip())

    def _sync_minimal(it: Mapping[str, Any], fallback_key: str | None = None) -> dict[str, Any]:
        if feature == "history":
            return minimal_history_item(it, fallback_key, event_mode=history_event_mode)
        out = _minimal(it)
        if feature == "collection":
            collected_at = it.get("collected_at")
            if collected_at not in (None, ""):
                out["collected_at"] = str(collected_at)
        return out

    history_event_indexes: dict[int, tuple[Mapping[str, Any], int, HistoryEventIndex]] = {}

    def _history_event_index(idx: Mapping[str, Any]) -> HistoryEventIndex:
        cached = history_event_indexes.get(id(idx))
        if cached is None or cached[0] is not idx or cached[1] != len(idx):
            cached = (idx, len(idx), HistoryEventIndex(idx, _typed_tokens, tolerance_seconds=history_tolerance))
            history_event_indexes[id(idx)] = cached
        return cached[2]

    def _find_history_event_in_idx(idx: Mapping[str, Any], it: Mapping[str, Any], fallback_key: str | None = None) -> Mapping[str, Any] | None:
        if feature != "history" or not history_event_mode:
            return None
        sk = _sync_key(it, fallback_key)
        direct = idx.get(sk) if sk else None
        if isinstance(direct, Mapping):
            return direct
        matches = _history_event_index(idx).match({sk: it})
        return idx.get(matches[sk]) if sk in matches else None

    def _show_level_tokens(it: Mapping[str, Any]) -> set[str]:
        ids_raw = it.get("show_ids") if isinstance(it.get("show_ids"), Mapping) else it.get("ids")
        ids = ids_raw if isinstance(ids_raw, Mapping) else {}
        is_movie = _match_type(it) == "movie"
        out: set[str] = set()
        for k, v in ids.items():
            if v is None or str(v) == "" or (is_movie and str(k).lower() in KIND_SCOPED_ID_KEYS):
                continue
            out.add(f"{str(k).lower()}:{str(v).lower()}")
        return out

    def _history_show_present(idx: dict[str, Any], it: Mapping[str, Any]) -> bool:
        if feature != "history" or str(it.get("type") or "").strip().lower() != "show":
            return False
        target = _show_level_tokens(it)
        if not target:
            return False
        for row in (idx or {}).values():
            if not isinstance(row, Mapping):
                continue
            if target & _show_level_tokens(row):
                return True
        return False

    def _alias_index(idx: dict[str, dict[str, Any]]) -> dict[str, str]:
        m: dict[str, str] = {}
        for ck, it in (idx or {}).items():
            if not isinstance(it, Mapping):
                continue
            anime = _match_type(it) == "anime"
            for tok in _typed_tokens(it):
                if anime and tok in m and _match_type(idx[m[tok]]) != "anime":
                    continue
                m[tok] = ck
        return m

    def _present(idx: dict[str, Any], alias: dict[str, str], it: Mapping[str, Any]) -> bool:
        ck = _ck(it)
        if ck in idx:
            return True
        for tok in _typed_tokens(it):
            if tok in alias:
                return True
        if _history_show_present(idx, it):
            return True
        return False

    def _coord_only_present(idx: dict[str, Any], alias: dict[str, str], it: Mapping[str, Any]) -> bool:
        coord_toks = coord_aliases.tokens(it) if coord_aliases.enabled else set()
        if not coord_toks or _ck(it) in idx:
            return False
        if any(tok in alias for tok in (_typed_tokens(it) - coord_toks)):
            return False
        return any(tok in alias for tok in coord_toks)

    def _find_in_idx(idx: dict[str, Any], alias: dict[str, str], it: Mapping[str, Any]) -> Mapping[str, Any] | None:
        ck = _ck(it)
        if ck and ck in idx:
            v = idx.get(ck)
            return v if isinstance(v, Mapping) else None
        typ = _match_type(it)
        is_episode = typ == "episode"
        for tok in _match_order(_typed_tokens(it), typ):
            dk = alias.get(tok)
            if not dk:
                continue
            v = idx.get(dk)
            if not isinstance(v, Mapping):
                return None
            if (_match_type(v) == "episode") != is_episode:
                continue
            return v
        if feature == "history" and str(it.get("type") or "").strip().lower() == "show":
            target = _show_level_tokens(it)
            if target:
                for v in (idx or {}).values():
                    if isinstance(v, Mapping) and (target & _show_level_tokens(v)):
                        return v
        return None

    # normalize destination keys onto source keyspace
    def _rekey_to_src_keyspace(dst_idx: dict[str, Any], src_idx0: dict[str, Any]) -> dict[str, Any]:
        if not dst_idx or not src_idx0:
            return dict(dst_idx or {})

        src_alias = _alias_index(src_idx0)
        src_tmdb = {t: k for t, k in src_alias.items() if str(t).startswith("tmdb:")}
        src_imdb = {t: k for t, k in src_alias.items() if str(t).startswith("imdb:")}
        src_tvdb = {t: k for t, k in src_alias.items() if str(t).startswith("tvdb:")}

        out: dict[str, Any] = {}
        for dk, dv in (dst_idx or {}).items():
            if not isinstance(dv, Mapping):
                out[str(dk)] = dv
                continue

            dk_s = str(dk)
            if dk_s in src_idx0:
                out[dk_s] = dv
                continue

            toks = _match_order(_typed_tokens(dv), _match_type(dv))
            mk: str | None = None

            for tok in toks:
                if tok.startswith("tmdb:") and tok in src_tmdb:
                    mk = src_tmdb[tok]
                    break
            if not mk:
                for tok in toks:
                    if tok.startswith("imdb:") and tok in src_imdb:
                        mk = src_imdb[tok]
                        break
            if not mk:
                for tok in toks:
                    if tok.startswith("tvdb:") and tok in src_tvdb:
                        mk = src_tvdb[tok]
                        break

            if not mk:
                out[dk_s] = dv
                continue

            existing = out.get(mk)
            if isinstance(existing, Mapping):
                merged = _hydrate_missing_fields({mk: dict(existing)}, {mk: dict(dv)}, feature).get(mk)
                out[mk] = merged if isinstance(merged, Mapping) else dict(existing)
            else:
                out[mk] = dv

        return out

    src_cfg = pair_endpoint_config(provider_cfg, src, src_inst)
    dst_cfg = pair_endpoint_config(provider_cfg, dst, dst_inst)
    disable_dst_cloud_read = feature == "history" and dst == "PLEX" and ((dst_cfg.get("plex") or {}).get("history") or {}).get("read_cloud_history") is True
    if disable_dst_cloud_read:
        plex_cfg = dict(dst_cfg.get("plex") or {})
        plex_cfg["history"] = {**(plex_cfg.get("history") or {}), "read_cloud_history": False}
        dst_cfg = {**dst_cfg, "plex": plex_cfg}
    history_copies = history_copies_requested(feature, fcfg, dst) and not history_event_mode
    if history_copies:
        dst_cfg = config_with_history_copies(dst_cfg)
    if feature == "history" and src == "PLEX" and ((src_cfg.get("plex") or {}).get("history") or {}).get("read_cloud_history") is True:
        allow_removes = False
        emit("history:cloud_read", feature=feature, provider="PLEX", reason="Plex cloud history reads enabled; History removals are disabled for this pair.")
    pair_providers = {src: src_ops, dst: dst_ops}

    def _on_snapshot(name: str, idx: Mapping[str, Any]) -> None:
        if name != src:
            return
        prepare_source_snapshot(
            dst_ops,
            config=dst_cfg,
            feature=feature,
            items=idx,
            dbg=dbg,
        )

    if src == dst or disable_dst_cloud_read or history_copies:
        src_cur = build_snapshots_for_feature(
            feature=feature, config=src_cfg, providers={src: src_ops},
            snap_cache=ctx.snap_cache, snap_ttl_sec=ctx.snap_ttl_sec,
            dbg=dbg, emit_info=ctx.emit_info, on_snapshot=_on_snapshot,
        )
        src_cur = require_snapshot(src_cur, src, feature)
        dst_cur = build_snapshots_for_feature(
            feature=feature, config=dst_cfg, providers={dst: dst_ops},
            snap_cache=ctx.snap_cache, snap_ttl_sec=ctx.snap_ttl_sec,
            dbg=dbg, emit_info=ctx.emit_info,
        )
        dst_cur = require_snapshot(dst_cur, dst, feature)
    else:
        snaps = build_snapshots_for_feature(
            feature=feature,
            config=provider_cfg,
            providers=pair_providers,
            snap_cache=ctx.snap_cache,
            snap_ttl_sec=ctx.snap_ttl_sec,
            dbg=dbg,
            emit_info=ctx.emit_info,
            build_order=[src, dst],
            on_snapshot=_on_snapshot,
        )

        src_cur = require_snapshot(snaps, src, feature)
        dst_cur = require_snapshot(snaps, dst, feature)
    dst_cur, copy_gaps = take_copy_gaps(dst_cur) if history_copies else (dst_cur, {})
    emit_cloud_history_read(emit, src, feature, src_cfg, src_cur)
    cancelled = bool(cancel_requested())

    prev_state = load_feature_state(ctx.state_store, feature)
    manual_adds, manual_blocks = _manual_policy(prev_state, src, feature, src_inst)
    prev_provs = (prev_state.get("providers") or {})
    loaded_baselines: list[dict[str, Any]] = []

    def _prev_items(pmap: Mapping[str, Any], prov: str, inst: str, feat: str) -> dict[str, Any]:
        try:
            pkey = str(prov or "").upper()
            pblk = pmap.get(pkey) or pmap.get(str(prov or "")) or {}
            if not isinstance(pblk, Mapping):
                for pk, pv in (pmap or {}).items():
                    if str(pk or "").upper() == pkey and isinstance(pv, Mapping):
                        pblk = pv
                        break
            if not isinstance(pblk, Mapping):
                return {}
            if inst != "default":
                insts = pblk.get("instances") or {}
                if isinstance(insts, Mapping):
                    pblk2 = insts.get(inst) or {}
                    if not isinstance(pblk2, Mapping):
                        want_inst = normalize_instance_id(inst)
                        for ik, iv in insts.items():
                            if normalize_instance_id(ik) == want_inst and isinstance(iv, Mapping):
                                pblk2 = iv
                                break
                    if isinstance(pblk2, Mapping) and pblk2:
                        pblk = pblk2
                    else:
                        return {}
                else:
                    return {}
                if not isinstance(pblk, Mapping):
                    return {}
            fblk = pblk.get(feat) or {}
            if not isinstance(fblk, Mapping):
                return {}
            base = fblk.get("baseline") or {}
            if not isinstance(base, Mapping):
                return {}
            items = base.get("items") or {}
            if isinstance(base, dict):
                loaded_baselines.append(base)
            return migrate_media_index(items)
        except Exception:
            return {}

    prev_src = _prev_items(prev_provs, src, src_inst, feature)
    prev_dst = _prev_items(prev_provs, dst, dst_inst, feature)
    src_cur, dst_cur = split_merged_rows((src_cur, dst_cur), prev_src, prev_dst, manual_adds)

    drop_guard = bool(sync_cfg.get("drop_guard", False))
    suspect_min_prev = int((cfg.get("runtime") or {}).get("suspect_min_prev", 20))
    suspect_ratio = float((cfg.get("runtime") or {}).get("suspect_shrink_ratio", 0.10))

    if drop_guard:
        prev_cp_src = prev_checkpoint(prev_state, src, feature, src_inst)
        now_cp_src = module_checkpoint(src_ops, src_cfg, feature)
        eff_src, src_suspect, src_reason = coerce_suspect_snapshot(
            config=src_cfg,
            provider=src, ops=src_ops,
            prev_idx=prev_src, cur_idx=src_cur, feature=feature,
            suspect_min_prev=suspect_min_prev, suspect_shrink_ratio=suspect_ratio,
            emit=emit, emit_info=ctx.emit_info,
            prev_cp=prev_cp_src, now_cp=now_cp_src, instance=src_inst,
        )
        if src_suspect:
            dbg("snapshot.guard", provider=src, feature=feature, reason=src_reason)

        prev_cp_dst = prev_checkpoint(prev_state, dst, feature, dst_inst)
        now_cp_dst = module_checkpoint(dst_ops, dst_cfg, feature)
        eff_dst, dst_suspect, dst_reason = coerce_suspect_snapshot(
            config=dst_cfg,
            provider=dst, ops=dst_ops,
            prev_idx=prev_dst, cur_idx=dst_cur, feature=feature,
            suspect_min_prev=suspect_min_prev, suspect_shrink_ratio=suspect_ratio,
            emit=emit, emit_info=ctx.emit_info,
            prev_cp=prev_cp_dst, now_cp=now_cp_dst, instance=dst_inst, hold_without_checkpoint=False,
        )
        if dst_suspect:
            dbg("snapshot.guard", provider=dst, feature=feature, reason=dst_reason)
    else:
        eff_src, eff_dst = dict(src_cur), dict(dst_cur)
        src_suspect = False
        dst_suspect = False
        now_cp_src = module_checkpoint(src_ops, src_cfg, feature)
        now_cp_dst = module_checkpoint(dst_ops, dst_cfg, feature)

    libs_src: list[str] = _effective_library_whitelist(src_cfg, src, feature, fcfg)
    libs_dst: list[str] = _effective_library_whitelist(dst_cfg, dst, feature, fcfg)

    allow_unknown_src = (str(src).upper() == "PLEX" and feature == "history") or str(src).upper() == "KODI"
    allow_unknown_dst = (str(dst).upper() == "PLEX" and feature == "history") or str(dst).upper() == "KODI"
    allow_unknown_prev_src = allow_unknown_src or feature == "collection"
    allow_unknown_prev_dst = allow_unknown_dst or feature == "collection"
    allow_unknown_eff_src = allow_unknown_src or feature == "collection"
    allow_unknown_eff_dst = allow_unknown_dst or feature == "collection"

    keep_library_src = bool(libs_src) and not allow_unknown_prev_src
    keep_library_dst = bool(libs_dst) and not allow_unknown_prev_dst

    if libs_src:
        prev_src = _filter_index_by_libraries(prev_src, libs_src, allow_unknown=allow_unknown_prev_src)
        src_read = src_cur
        src_cur  = _filter_index_by_libraries(src_cur,  libs_src, allow_unknown=allow_unknown_src)
        if keep_library_src:
            prev_src = library_baseline(prev_src, src_read, src_cur, provider=src, cfg=src_cfg, feature=feature, emit=emit)
        eff_src  = _filter_index_by_libraries(eff_src,  libs_src, allow_unknown=allow_unknown_eff_src)

    if libs_dst:
        prev_dst = _filter_index_by_libraries(prev_dst, libs_dst, allow_unknown=allow_unknown_prev_dst)
        dst_read = dst_cur
        dst_cur  = _filter_index_by_libraries(dst_cur,  libs_dst, allow_unknown=allow_unknown_dst)
        if keep_library_dst:
            prev_dst = library_baseline(prev_dst, dst_read, dst_cur, provider=dst, cfg=dst_cfg, feature=feature, emit=emit)
        eff_dst  = _filter_index_by_libraries(eff_dst,  libs_dst, allow_unknown=allow_unknown_eff_dst)

    if feature == "collection":
        prev_src = _media_type_filter_index(prev_src, fcfg)
        src_cur = _media_type_filter_index(src_cur, fcfg)
        eff_src = _media_type_filter_index(eff_src, fcfg)
        prev_dst = _media_type_filter_index(prev_dst, fcfg)
        dst_cur = _media_type_filter_index(dst_cur, fcfg)
        eff_dst = _media_type_filter_index(eff_dst, fcfg)

    specials_prev_src: dict[str, Any] = {}
    specials_cur_src: dict[str, Any] = {}
    specials_eff_src: dict[str, Any] = {}
    specials_prev_dst: dict[str, Any] = {}
    specials_cur_dst: dict[str, Any] = {}
    specials_eff_dst: dict[str, Any] = {}
    if specials_excluded(feature, fcfg):
        prev_src, specials_prev_src = filter_specials_index(prev_src)
        src_cur, specials_cur_src = filter_specials_index(src_cur)
        eff_src, specials_eff_src = filter_specials_index(eff_src)
        prev_dst, specials_prev_dst = filter_specials_index(prev_dst)
        dst_cur, specials_cur_dst = filter_specials_index(dst_cur)
        eff_dst, specials_eff_dst = filter_specials_index(eff_dst)
        if specials_cur_src or specials_cur_dst:
            emit("debug", msg="specials.filtered", feature=feature, src=src, dst=dst, source=len(specials_cur_src), target=len(specials_cur_dst))

    src_dropped_tokens: set[str] = set()
    dst_dropped_tokens: set[str] = set()
    src_tags_dropped = reads_dropped(src_ops) and tags_dropped(dst_ops) and _provider_tag_dropped_enabled(src_cfg, src, feature)
    if src_tags_dropped:
        src_dropped_tokens = _load_provider_dropped_tokens(src_ops, src_cfg)
    elif reads_dropped(src_ops) and _provider_ignore_dropped_enabled(src_cfg, src, feature):
        src_dropped_tokens = _load_provider_dropped_tokens(src_ops, src_cfg)
        if src_dropped_tokens:
            prev_src, prev_filtered = _filter_index_for_dropped_shows(prev_src, src_dropped_tokens)
            src_cur, cur_filtered = _filter_index_for_dropped_shows(src_cur, src_dropped_tokens)
            eff_src, eff_filtered = _filter_index_for_dropped_shows(eff_src, src_dropped_tokens)
            if prev_filtered or cur_filtered or eff_filtered:
                emit("debug", msg="provider.dropped.filtered", provider=src, feature=feature, scope="source", prev=prev_filtered, current=cur_filtered, effective=eff_filtered)

    if reads_dropped(dst_ops) and _provider_ignore_dropped_enabled(dst_cfg, dst, feature):
        dst_dropped_tokens = _load_provider_dropped_tokens(dst_ops, dst_cfg)

    reset_plan = load_reset_plan(feature, fcfg, [(src, src_ops, src_cfg), (dst, dst_ops, dst_cfg)],
                                 event_mode=history_event_mode, one_way=True, emit=emit)
    if reset_plan:
        (prev_src, src_cur, eff_src), (prev_dst, dst_cur, eff_dst) = reset_plan.view(
            (prev_src, src_cur, eff_src), (prev_dst, dst_cur, eff_dst), emit=emit,
            aliases=_build_history_coordinate_aliases(cfg, feature, (eff_src, eff_dst)))
        manual_adds = reset_plan.trakt_manual(manual_adds)

    dst_sem = _index_semantics(dst_ops, feature, cfg=dst_cfg, provider=dst)
    src_sem = _index_semantics(src_ops, feature, cfg=src_cfg, provider=src)

    dst_full = (dict(prev_dst) | dict(dst_cur)) if dst_sem == "delta" else dict(eff_dst)
    src_idx = (dict(prev_src) | dict(src_cur)) if src_sem == "delta" else dict(eff_src)
    specials_keep_dst = (specials_prev_dst | specials_cur_dst) if dst_sem == "delta" else specials_eff_dst
    specials_keep_src = (specials_prev_src | specials_cur_src) if src_sem == "delta" else specials_eff_src

    if feature == "history" and cfg.get("_cw_path_matching") and not history_event_mode:
        dst_full, src_idx = (without_placeholders(dst_full, prev_src, src_idx, saved=prev_dst),
                             without_placeholders(src_idx, prev_dst, dst_full))

    # Keep metadata when the provider index is presence-only.
    dst_full = _enrich_index_payload(dst_full, prev_dst, feature)
    src_idx = _enrich_index_payload(src_idx, prev_src, feature)

    if bool(anime_pair_opts.get("use_anime_mapping", False)):
        src_before = len(src_idx)
        dst_before = len(dst_full)
        src_stats: dict[str, int] = {}
        dst_stats: dict[str, int] = {}
        src_idx = _anime_enrich_index_for_pair(src_idx, provider_cfg, src, dst, stats=src_stats)
        dst_full = _anime_enrich_index_for_pair(dst_full, provider_cfg, src, dst, stats=dst_stats)
        if src_stats:
            dbg("anime_mapping.enrich", feature=feature, side=src, role="source", **src_stats)
        if dst_stats:
            dbg("anime_mapping.enrich", feature=feature, side=dst, role="target", **dst_stats)
        if len(src_idx) != src_before or len(dst_full) != dst_before:
            dbg("anime_mapping.rekeyed", feature=feature, src=src, dst=dst, src_items=len(src_idx), dst_items=len(dst_full))

    src_libraries = library_ids_by_key(src_idx) if keep_library_src else None
    dst_libraries = library_ids_by_key(dst_full) if keep_library_dst else None

    if feature == "history":
        if history_event_mode:
            prev_src = filter_history_events(prev_src, event_mode=True, reuse=True)
            prev_dst = filter_history_events(prev_dst, event_mode=True, reuse=True)
            src_idx = filter_history_events(src_idx, event_mode=True, like=prev_src)
            dst_full = filter_history_events(dst_full, event_mode=True, like=prev_dst)
        else:
            src_idx = filter_history_events(src_idx, event_mode=False)
            dst_full = filter_history_events(dst_full, event_mode=False)
            src_idx = collapse_history_latest(src_idx)
            dst_full = collapse_history_latest(dst_full)
            prev_src = collapse_history_latest(prev_src)
            prev_dst = collapse_history_latest(prev_dst)
        for loaded in loaded_baselines:
            loaded["items"] = {}
    loaded_baselines.clear()

    ignored = IgnoredRun(ctx, feature, ((src, src_inst), (dst, dst_inst)))
    dst_end = (dst, dst_inst)
    groups = HistoryGroups(ctx, feature, [(src, src_inst), (dst, dst_inst)], [src_idx, dst_full], ignored=ignored.rules,
                           fcfg=fcfg, blocks=[manual_blocks, set()], translate=history_event_mode,
                           blocked="" if history_event_mode else
                           "A provider is unavailable or its snapshot is incomplete." if src_down or dst_down or src_suspect or dst_suspect else "")
    src_idx, dst_full = groups.strip(0, src_idx), groups.strip(1, dst_full)
    src_cur, dst_cur = groups.strip(0, src_cur), groups.strip(1, dst_cur)
    prev_src, prev_dst = groups.strip(0, prev_src), groups.strip(1, prev_dst)
    note_identity_conflicts(ctx, feature, [src_idx, dst_full], [manual_adds, {}], [manual_blocks, set()],
                            announce=not (ctx.dry_run or sync_cfg.get("dry_run", False)), ignored=ignored.rules)

    learn_anime_kinds(src_idx, dst_full, prev_src, prev_dst, manual_adds)
    path_aliases = PathAliases((dict(prev_src) | src_idx, dict(prev_dst) | dst_full), bool(cfg.get("_cw_path_matching")) and not history_event_mode)
    coord_aliases = _build_history_coordinate_aliases(cfg, feature, (src_idx, dst_full))
    if coord_aliases.enabled:
        dbg("anime_mapping.history_coords", feature=feature, src=src, dst=dst, **coord_aliases.stats())

    dst_canonical: dict[str, Any] = {}
    if feature == "history" and not history_event_mode:
        dst_canonical = dict(dst_full)

    # Repair sparse destination snapshots using the source index.
    if feature in ("history", "ratings", "progress") and not (feature == "history" and history_event_mode):
        try:
            _view_hook = getattr(dst_ops, "destination_comparison_view", None)
            if callable(_view_hook):
                _view = _view_hook(dst_cfg, feature=feature, index=dst_full)
                if isinstance(_view, Mapping) and _view:
                    if len(_view) != len(dst_full) or set(_view) != set(dst_full):
                        dbg("destination_comparison_view", feature=feature, dst=dst, before=len(dst_full), after=len(_view))
                    dst_full = dict(_view)
        except Exception:
            pass
        dst_full = _hydrate_missing_fields(dst_full, src_idx, feature)
        dst_full = _rekey_to_src_keyspace(dst_full, src_idx)

    if cfg.get("_cw_path_matching") and not history_event_mode:
        dst_full = rekey_by_path(dst_full, src_idx)

    remove_mode = str(fcfg.get("remove_mode") or (sync_cfg.get("one_way_remove_mode") or "source_deletes")).strip().lower()
    if remove_mode not in ("source_deletes", "mirror"):
        remove_mode = "source_deletes"

    mirror_removes: list[dict[str, Any]] = []
    matched_history_keys: set[str] = set()
    updates: list[dict[str, Any]] = []
    if feature == "ratings":
        dst_types = declared_types_for(dst_ops, "ratings")
        src_idx  = _ratings_filter_index(src_idx,  fcfg, dst_types)
        dst_full = _ratings_filter_index(dst_full, fcfg, dst_types)
        if manual_adds:
            src_idx = _ratings_filter_index(_merge_manual_adds(src_idx, manual_adds), {}, dst_types)
        ratings_step = max(ratings_step_for(src_ops), ratings_step_for(dst_ops))
        if ratings_step < 1.0:
            dbg("ratings.step", feature=feature, src=src, dst=dst, step=ratings_step)
        adds, mirror_removes = diff_ratings(src_idx, dst_full, step=ratings_step,
                                          allow_zero=ratings_zero_for(src_ops) and ratings_zero_for(dst_ops))
        dst_alias_tmp = _alias_index(dst_full)
        updates = [it for it in adds if _present(dst_full, dst_alias_tmp, it)]
        adds = [it for it in adds if not _present(dst_full, dst_alias_tmp, it)]

        def _dst_rating_entry(it: Mapping[str, Any]) -> Mapping[str, Any] | None:
            entry = (dst_full or {}).get(_ck(it))
            if isinstance(entry, Mapping):
                return entry
            for tok in _match_order(_typed_tokens(it), _match_type(it)):
                key = dst_alias_tmp.get(tok)
                entry = (dst_full or {}).get(key) if key else None
                if isinstance(entry, Mapping):
                    return entry
            return None

        def _dst_rating_is_newer(it: Mapping[str, Any]) -> bool:
            entry = _dst_rating_entry(it)
            if entry is None:
                return False
            ts_src = _ts_epoch(_pick_rated_at(it))
            ts_dst = _ts_epoch(_pick_rated_at(entry))
            return ts_src is not None and ts_dst is not None and ts_dst > ts_src

        if updates:
            kept = [it for it in updates if not _dst_rating_is_newer(it)]
            if len(kept) != len(updates):
                dbg("ratings.destination_newer", feature=feature, dst=dst, skipped=len(updates) - len(kept))
            updates = kept

    elif feature == "progress":
        if manual_adds:
            src_idx = _merge_manual_adds(src_idx, manual_adds)
        dst_for_src: dict[str, Any] = {}
        try:
            dst_alias_tmp = _alias_index(dst_full)
            for sk, sv in (src_idx or {}).items():
                if sk in (dst_full or {}):
                    dv0 = (dst_full or {}).get(sk)
                    if isinstance(dv0, Mapping):
                        dst_for_src[sk] = dv0
                    continue
                if not isinstance(sv, Mapping):
                    continue
                dv = _find_in_idx(dst_full, dst_alias_tmp, sv)
                if isinstance(dv, Mapping):
                    dst_for_src[sk] = dv
        except Exception:
            dst_for_src = dict(dst_full or {})

        dst_progress_fcfg = fcfg_for_progress_target(fcfg, dst_ops)
        late = progress_caps_from_ops(src_ops).get("late_positions") is True
        adds, mirror_removes = diff_progress(with_late_positions(src_idx, prev_src, dst_for_src) if late else src_idx, dst_for_src,
                                             fcfg=dst_progress_fcfg, target_idx=dst_full)
        if dst == "CROSSWATCH":
            adds = without_older(adds, dst_for_src)
        
        # Mirror-mode clears for progress:
        if (
            remove_mode == "mirror"
            and (not src_suspect)
            and (not dst_suspect)
            and src_sem != "delta"
            and dst_sem != "delta"
        ):
            try:
                src_alias_tmp = _alias_index(src_idx)
                extra: list[dict[str, Any]] = []
                for _dk, dv in (dst_full or {}).items():
                    if not isinstance(dv, Mapping):
                        continue
                    if _present(src_idx, src_alias_tmp, dv):
                        continue
                    base = _minimal(dv)
                    base["progress_ms"] = 0
                    extra.append(base)
                if extra:
                    mirror_removes = list(mirror_removes or []) + extra
            except Exception:
                pass

    else:
        if manual_adds:
            src_idx = _merge_manual_adds(src_idx, manual_adds)

        # Strip synthetic entries (no watched_at) from src before planning
        if feature == "history" and history_event_mode:
            src_idx = filter_history_events(src_idx, event_mode=True, reuse=True)
            dst_full = filter_history_events(dst_full, event_mode=True, reuse=True)
            adds, mirror_removes, history_matches = compare_history_events(
                src_idx,
                dst_full,
                typed_tokens=_typed_tokens,
                tolerance_seconds=history_tolerance,
            )
            matched_history_keys = set(history_matches)
        elif feature == "history" and not history_event_mode:
            src_idx = {
                k: dict(v) for k, v in src_idx.items()
                if has_history_watch(v)
            }
            redate_dst = not _history_upsert_supported(dst_ops, feature) and history_redates_supported(dst_ops)
            if _history_upsert_supported(dst_ops, feature) or redate_dst:
                history_update_idx = dst_canonical if dst_canonical else dst_full
                dst_alias_tmp = _alias_index(history_update_idx)
                seen_history_updates: set[str] = set()
                manual_history_adds = manual_adds if isinstance(manual_adds, Mapping) else {}
                corrected_keys = _manual_corrections(prev_state, src, feature, src_inst)
                for _sk, sv in manual_history_adds.items():
                    if not isinstance(sv, Mapping) or _sk in corrected_keys:
                        continue
                    dv = _find_in_idx(history_update_idx, dst_alias_tmp, sv)
                    if not isinstance(dv, Mapping):
                        continue
                    if not _history_watched_at_differs(sv, dv):
                        continue
                    upd = _minimal(sv)
                    uk = _ck(upd) or _ck(sv) or str(_sk)
                    if uk and uk in seen_history_updates:
                        continue
                    if uk:
                        seen_history_updates.add(uk)
                    if redate_dst:
                        upd[REDATE_FIELD] = _minimal(dv)
                    updates.append(upd)

        bucket_sec = 0 if (feature == "history" and history_event_mode) else _history_bucket_sec(src, dst, feature)
        if bucket_sec and int(bucket_sec) > 1:
            b = int(bucket_sec)

            def _tsb_from_key(k: str) -> int | None:
                ts = _history_ts_from_key(k)
                return None if ts is None else _bucket_ts(int(ts), b)

            dst_tok_ts: set[tuple[str, int]] = set()
            for dk, dv in (dst_full or {}).items():
                if not isinstance(dv, Mapping):
                    continue
                tsb = _tsb_from_key(str(dk))
                if tsb is None:
                    continue
                for tok in _typed_tokens(dv):
                    if tok:
                        dst_tok_ts.add((tok, tsb))

            src_tok_ts: set[tuple[str, int]] = set()
            for sk, sv in (src_idx or {}).items():
                if not isinstance(sv, Mapping):
                    continue
                tsb = _tsb_from_key(str(sk))
                if tsb is None:
                    continue
                for tok in _typed_tokens(sv):
                    if tok:
                        src_tok_ts.add((tok, tsb))

            adds = []
            for sk, sv in (src_idx or {}).items():
                if not isinstance(sv, Mapping):
                    continue
                tsb = _tsb_from_key(str(sk))
                if tsb is None:
                    # Skip synthetic entries (e.g. season keys with no watched_at)
                    # — they exist for dst key-matching only and have no watch event to propagate.
                    if not has_history_watch(sv):
                        continue
                    if str(sk) not in (dst_full or {}):
                        adds.append(_minimal(sv))
                    continue

                toks = _typed_tokens(sv)
                if toks and any((tok, tsb) in dst_tok_ts for tok in toks):
                    continue
                adds.append(_minimal(sv))

            mirror_removes = []
            for dk, dv in (dst_full or {}).items():
                if not isinstance(dv, Mapping):
                    continue
                tsb = _tsb_from_key(str(dk))
                if tsb is None:
                    if str(dk) not in (src_idx or {}):
                        mirror_removes.append(_minimal(dv))
                    continue

                toks = _typed_tokens(dv)
                if toks and any((tok, tsb) in src_tok_ts for tok in toks):
                    continue
                mirror_removes.append(_minimal(dv))
        elif not (feature == "history" and history_event_mode):
            adds, mirror_removes = diff(src_idx, dst_full)
            if feature == "collection":
                src_alias_tmp = _alias_index(src_idx)
                dst_alias_tmp = _alias_index(dst_full)
                adds = [_sync_minimal(_find_in_idx(src_idx, src_alias_tmp, it) or it) for it in adds]
                mirror_removes = [_sync_minimal(_find_in_idx(dst_full, dst_alias_tmp, it) or it) for it in mirror_removes]

    src_alias = _alias_index(src_idx)
    dst_alias = _alias_index(dst_full)

    try:
        unresolved_known = set(load_unresolved_keys(dst, feature, cross_features=_cross_feature_unresolved(feature), instance=dst_cfg.get("_cw_provider_instance")) or [])
    except Exception:
        unresolved_known = set()

    if adds:
        # Progress uses upsert semantics (update resume position)
        if feature not in ("ratings", "history", "progress"):
            adds = [it for it in adds if not _present(dst_full, dst_alias, it)]
        elif feature == "history" and not history_event_mode:
            pruned: list[dict[str, Any]] = []
            coord_pruned = 0
            for it in adds:
                ck = _ck(it) or ""
                if ck and _history_ts_from_key(ck) is None and _present(dst_full, dst_alias, it):
                    if _coord_only_present(dst_full, dst_alias, it):
                        if _sync_key(it) in unresolved_known:
                            pruned.append(it)
                            continue
                        coord_pruned += 1
                    continue
                pruned.append(it)
            if coord_pruned:
                dbg("anime_mapping.coord_pruned", feature=feature, src=src, dst=dst, adds=coord_pruned)
            adds = pruned

    if history_copies and copy_gaps:
        gap_adds = copy_gap_adds(src_idx, copy_gaps, adds, alias=_alias_index, find=_find_in_idx,
                                 minimal=_sync_minimal, key_of=_sync_key)
        dbg("history.copies.planned", feature=feature, dst=dst, gaps=len(copy_gaps), adds=len(gap_adds))
        adds = list(adds) + gap_adds

    if feature == "collection" and bool((fcfg or {}).get("media_updates")) and collection_media_updates_for(dst_ops):
        copies_ok = collection_copies_for(dst_ops)
        details_ok = copies_ok and collection_copy_details_for(dst_ops, fcfg)
        for sv in (src_idx or {}).values():
            if not isinstance(sv, Mapping) or not (sv.get("media_info") or sv.get("format") or (copies_ok and sv.get("copies"))):
                continue
            dv = _find_in_idx(dst_full, dst_alias, sv)
            upd = _collection_media_update(sv, dv, copies=copies_ok, private=details_ok) if dv else None
            if upd:
                updates.append(upd)
        if updates:
            dbg("collection.media_updates", src=src, dst=dst, count=len(updates))

    removes: list[dict[str, Any]] = []

    def _removal_target(it: Mapping[str, Any], source: dict[str, Any], alias: dict[str, str]) -> Mapping[str, Any] | None:
        found = _find_in_idx(dst_full, dst_alias, it)
        kind = _match_type(it)
        if not found or _match_type(found) == kind:
            return found
        keys = {dst_alias[tok] for tok in _typed_tokens(it) if tok in dst_alias}
        rows = [found, *(row for key in keys if isinstance(row := dst_full.get(key), Mapping) and row is not found)]
        same = next((row for row in rows if _match_type(row) == kind), None)
        if same:
            return same
        rows = [row for row in rows if not _present(source, alias, row)]
        if len({_match_type(row) for row in rows}) > 1:
            title = str(it.get("title") or "").strip().casefold()
            rows = [row for row in rows if title and str(row.get("title") or "").strip().casefold() == title]
        return rows[0] if len({_match_type(row) for row in rows}) == 1 else None

    def _observed_source_removes() -> list[dict[str, Any]]:
        observed_removes: list[dict[str, Any]] = []
        if not (include_observed and not src_suspect and src_sem != "delta" and prev_src):
            return observed_removes

        src_obs = dict(src_cur or {})
        if manual_adds:
            src_obs = _merge_manual_adds(src_obs, manual_adds)
        if feature == "history":
            src_obs = filter_history_events(src_obs, event_mode=history_event_mode)
            if not history_event_mode:
                src_obs = collapse_history_latest(src_obs)
        src_obs_alias = _alias_index(src_obs)

        baseline = prev_src
        if feature in ("history", "ratings", "progress") and not history_event_mode:
            baseline = without_replaced_paths(prev_src, src_obs, bool(cfg.get("_cw_path_matching")))

        observed: list[Mapping[str, Any]] = []
        for pk, it in baseline.items():
            if not isinstance(it, Mapping):
                continue
            if feature == "history" and history_event_mode:
                if _find_history_event_in_idx(src_obs, it, str(pk)):
                    continue
                observed.append(it)
            elif not _present(src_obs, src_obs_alias, it):
                observed.append(it)
        history_event_indexes.pop(id(src_obs), None)

        if observed and feature == "progress" and single_resume_per_show(src_ops):
            moved = resume_moved_keys({str(i): it for i, it in enumerate(observed)}, [str(i) for i in range(len(observed))], src_obs)
            observed = [it for i, it in enumerate(observed) if str(i) not in moved]

        if not observed:
            return observed_removes

        seen: set[str] = set()
        for it in observed:
            dv = _find_history_event_in_idx(dst_full, it) if (feature == "history" and history_event_mode) else _removal_target(it, src_obs, src_obs_alias)
            if not dv:
                continue
            rk = _sync_key(dv) or _sync_key(it)
            if rk and rk in seen:
                continue
            if rk:
                seen.add(rk)
            observed_removes.append(_sync_minimal(dv))

        return observed_removes

    if allow_removes:
        if feature == "ratings" and remove_mode == "mirror":
            removes = list(mirror_removes or [])
            if removes:
                removes = [it for it in removes if not _present(src_idx, src_alias, it)]
                if prev_dst:
                    prev_dst_alias = _alias_index(prev_dst)
                    removes = [it for it in removes if _present(prev_dst, prev_dst_alias, it)]
        elif remove_mode == "mirror":
            removes = list(mirror_removes or [])
            if removes:
                if feature == "history" and history_event_mode:
                    removes = [it for it in removes if not _find_history_event_in_idx(src_idx, it)]
                    if prev_dst:
                        removes = [it for it in removes if _find_history_event_in_idx(prev_dst, it)]
                else:
                    removes = [it for it in removes if not _present(src_idx, src_alias, it)]
                    try:
                        removes = [it for it in removes if _ck(it) in prev_dst]
                    except Exception:
                        pass
        else:
            removes = _observed_source_removes()
        if remove_mode == "mirror" and removes and keep_library_src and (missing := missing_libraries(set(libs_src), src_cur, src, src_cfg)):
            emit("debug", msg="library.missing", provider=src, feature=feature, libraries=len(missing), kept=len(removes))
            removes = []

        if not dst_suspect:
            planned = {k for k in (_sync_key(it) for it in removes) if k}
            retry_removes: list[dict[str, Any]] = []
            stale_pending: list[str] = []
            try:
                pending = load_unresolved_pending(dst, feature, instance=dst_cfg.get("_cw_provider_instance"))
            except Exception:
                pending = []
            for rec in pending or []:
                if not isinstance(rec, Mapping) or not is_remove_retry_reason(rec.get("reason")):
                    continue
                item = rec.get("item")
                key = str(rec.get("key") or "")
                if not isinstance(item, Mapping):
                    continue
                if (feature == "history" and history_event_mode and _find_history_event_in_idx(src_idx, item)) or (
                    not (feature == "history" and history_event_mode) and _present(src_idx, src_alias, item)
                ):
                    if key:
                        stale_pending.append(key)
                    continue
                dv = _find_history_event_in_idx(dst_full, item) if (feature == "history" and history_event_mode) else _removal_target(item, src_idx, src_alias)
                if not dv:
                    if key:
                        stale_pending.append(key)
                    continue
                rk = _sync_key(dv) or _sync_key(item)
                if not rk or rk in planned:
                    continue
                planned.add(rk)
                retry_removes.append(_sync_minimal(dv))
            if stale_pending and not bool(ctx.dry_run or sync_cfg.get("dry_run", False)):
                try:
                    clear_unresolved(dst, feature, stale_pending, instance=dst_cfg.get("_cw_provider_instance"))
                except Exception:
                    pass
            if retry_removes:
                removes = list(removes) + retry_removes
                emit("debug", msg="unresolved.remove_retry", feature=feature, dst=dst, count=len(retry_removes))

    adds = groups.ordinary(1, adds) + groups.adds[1]
    updates, removes = groups.ordinary(1, updates), groups.removals(1, removes)
    if not allow_adds:
        adds = []
        updates = []
    if not allow_removes:
        removes = []

    planned_redates: list[dict[str, Any]] = []
    confirmed_redates: list[Any] = []
    if feature == "history" and history_event_mode and adds and removes and history_redates_supported(dst_ops):
        adds, planned_redates, removes = pair_history_redates(adds, removes, _typed_tokens)
        if planned_redates:
            updates = list(updates) + planned_redates
            emit("debug", msg="history.redates.planned", dst=dst, feature=feature, count=len(planned_redates))

    adds = ignored.take(dst_end, "add", adds)
    updates = ignored.take(dst_end, "update", updates)
    removes = ignored.unreleased(ignored.take(dst_end, "remove", removes))

    if dst_dropped_tokens:
        adds, adds_blocked = _filter_items_for_dropped_shows(adds, dst_dropped_tokens)
        updates, updates_blocked = _filter_items_for_dropped_shows(updates, dst_dropped_tokens)
        removes, removes_blocked = _filter_items_for_dropped_shows(removes, dst_dropped_tokens)
        if adds_blocked or updates_blocked or removes_blocked:
            emit("debug", msg="provider.dropped.filtered", provider=dst, feature=feature, scope="destination", adds=adds_blocked, updates=updates_blocked, removes=removes_blocked)

    removes = _maybe_block_mass_delete(
        removes, baseline_size=len(dst_full),
        allow_mass_delete=bool(sync_cfg.get("allow_mass_delete", True)),
        suspect_ratio=suspect_ratio,
        emit=emit, dbg=dbg, dst_name=dst, feature=feature, dst_instance=dst_inst,
    )

    blocked_total = 0
    review_blocked: dict[str, Any] = {}

    def _note_blocked(before: list[Any], after: list[Any]) -> dict[str, Any]:
        kept = {id(it) for it in after}
        noted = {_sync_key(it): it for it in before if id(it) not in kept and isinstance(it, Mapping)}
        for key, it in noted.items():
            review_blocked.setdefault(key, it)
        return noted

    pair_key = str(getattr(ctx.state_store, "pair_scope", None) or "-".join(sorted([src, dst]))).upper()
    if feature != "watchlist":
        before_blocklist = len(adds)
        blocklist_input = list(adds)
        adds = apply_blocklist(
            ctx.state_store,
            adds,
            dst=dst,
            instance=dst_cfg.get("_cw_provider_instance"),
            feature=feature,
            pair_key=pair_key,
            cross_feature_unresolved=_cross_feature_unresolved(feature),
            ignore_pair_tomb=(str(feature or "").lower() == "history"),
            tomb_ttl_seconds=max(1, int(sync_cfg.get("tombstone_ttl_days", 30))) * 86400,
            now=getattr(getattr(ctx, "interactive", None), "planned_at", None),
            emit=emit,
        )
        blocked_total += max(0, before_blocklist - len(adds))
        _note_blocked(blocklist_input, adds)

    manual_blocked = 0
    if manual_blocks:
        b_adds, b_upd, b_rem = len(adds), len(updates), len(removes)
        manual_input = list(adds) + list(updates) + list(removes)
        manual_before = (adds, updates, removes)
        adds = groups.unblocked(adds, manual_blocks)
        updates = _filter_manual_block(updates, manual_blocks)
        removes = _filter_manual_block(removes, manual_blocks)
        if feature == "history" and history_event_mode:
            viewings = _viewing_blocks(manual_blocks, manual_adds)
            adds = _filter_viewing_blocks(adds, viewings)
            updates = _filter_viewing_blocks(updates, viewings)
            removes = _filter_viewing_blocks(removes, viewings)
        if getattr(ctx, "interactive", None) is not None:
            own_blocks = _own_manual_blocks(prev_state, src, feature, src_inst)
            own_viewings = _viewing_blocks(own_blocks, manual_adds) if feature == "history" and history_event_mode else set()
            for operation, was, left in zip(("add", "update", "remove"), manual_before, (adds, updates, removes)):
                ignored.show_blocked(dst_end, operation, was, left, lambda items: _filter_viewing_blocks(_filter_manual_block(items, own_blocks), own_viewings))
        manual_blocked = (b_adds - len(adds)) + (b_upd - len(updates)) + (b_rem - len(removes))
        manual_noted = _note_blocked(manual_input, list(adds) + list(updates) + list(removes))
        manual_reported = max(0, manual_blocked - len(_reviewed_keys(feature, dst, dst_inst, manual_noted))) if manual_blocked else 0

        if manual_reported:
            ctx.emit(
                "debug",
                msg="blocked.manual",
                feature=feature,
                pair=f"{src}-{dst}",
                blocked_items=int(manual_reported),
                blocked_keys=int(len(manual_blocks)),
            )
            ctx.stats_manual_blocked = int(getattr(ctx, "stats_manual_blocked", 0) or 0) + int(manual_reported)
        blocked_total += int(manual_blocked)

    if unresolved_known:
        try:
            retried = sum(1 for it in adds if _sync_key(it) in unresolved_known) + sum(1 for it in updates if _sync_key(it) in unresolved_known)
        except Exception:
            retried = 0
        if retried:
            emit("debug", msg="unresolved.retry", feature=feature, dst=dst, retried=retried)
            
    if dst in {"ANILIST", "KITSU", "MYANIMELIST"}:
        adds, anime_only_skipped = _anime_only_adds(adds, provider_cfg, anime_pair_opts, feature, target=dst)
        if anime_only_skipped:
            emit("debug", msg="anime_mapping.anime_only_filtered", feature=feature, dst=dst, skipped=anime_only_skipped)

    library_skipped: list[tuple[Any, str]] = []
    library_absent: dict[tuple[str, str], list[str] | None] = {}
    if _library_presence.requested(feature, fcfg) and _library_presence.supported(dst_ops, feature):
        library_absent[(dst, dst_inst)] = None if dst_down else []
        if adds and not dst_down:
            known_alias = _alias_index(dst_full) if feature == "progress" else {}
            adds, library_skipped, presence_error = _library_presence.split_absent(
                dst_ops, dst_cfg, feature, adds, call=provider_call,
                known=(lambda it: _present(dst_full, known_alias, it)) if feature == "progress" else None,
            )
            emit("debug", msg="library_only.filtered", feature=feature, dst=dst,
                 kept=len(adds), skipped=len(library_skipped), error=presence_error or None)
            library_absent[(dst, dst_inst)] = None if presence_error else _library_presence.absent_tokens(library_skipped)

    settle_queued_adds(dst_ops, dst_cfg, feature, adds, dbg=dbg,
                       complete=not (ctx.dry_run or sync_cfg.get("dry_run") or src_down or dst_down or src_suspect or dst_suspect))
    adds, same_watch_skipped = split_same_watch(ctx, dst_ops, dst_cfg, feature, adds, event_mode=history_event_mode,
                                                call=provider_call, provider=dst, instance=dst_inst,
                                                prefilter=filter_provider_adds)
    adds, watched_titles = split_watched_titles(ctx, dst_ops, dst_cfg, feature, adds, call=provider_call, provider=dst, instance=dst_inst)

    adds, unknown_adds = split_unknown_dates(feature, dst_ops, adds, event_mode=history_event_mode,
        emit=emit, provider=dst, instance=dst_inst)
    updates, unknown_updates = split_unknown_dates(feature, dst_ops, updates, event_mode=history_event_mode,
        emit=emit, provider=dst, instance=dst_inst, operation="update")
    removes, unknown_removes = split_unknown_dates(feature, src_ops, removes, event_mode=history_event_mode,
        emit=emit, provider=dst, instance=dst_inst, operation="remove")
    unknown_skipped = len(unknown_adds) + len(unknown_updates) + len(unknown_removes)

    playing_skipped: list[tuple[str, list[tuple[Any, str]]]] = []
    completed_adds: list[tuple[Any, str]] = []
    if feature == "progress" and adds:
        completed = load_completed(getattr(ctx.state_store, "base_path", None), ((src, src_inst), (dst, dst_inst)),
                                   src_idx.values(), emit=emit, review=getattr(ctx, "interactive", None))
        adds, completed_adds = split_completed(adds, completed)
        if completed_adds:
            emit("debug", msg="progress.completed_skipped", feature=feature, dst=dst, skipped=len(completed_adds))
    if feature == "progress" and (adds or updates):
        playing = playing_tokens(getattr(getattr(ctx, "state_store", None), "base_path", None))
        if playing:
            adds, playing_adds = split_playing(adds, playing)
            updates, playing_updates = split_playing(updates, playing)
            playing_skipped = [("add", playing_adds), ("update", playing_updates)]
            playing_count = len(playing_adds) + len(playing_updates)
            if playing_count:
                emit("debug", msg="progress.playing_now_skipped", feature=feature, dst=dst, skipped=playing_count)
    if completed_adds:
        playing_skipped.append(("add", completed_adds))

    emit("one:plan", src=src, dst=dst, feature=feature,
        adds=len(adds), removes=len(removes), updates=len(updates),
        src_count=len(src_idx), dst_count=len(dst_full))

    bb = ((cfg or {}).get("blackbox") if isinstance(cfg, dict) else getattr(cfg, "blackbox", {})) or {}
    use_phantoms = bool(bb.get("enabled") and bb.get("block_adds", True))
    ttl_days = int(bb.get("cooldown_days") or 0) or None

    guard = PhantomGuard(src, dst, feature, ttl_days=ttl_days, enabled=use_phantoms, instance=dst_inst)
    if use_phantoms and adds:
        phantom_input = list(adds)
        adds, _blocked = guard.filter_adds(adds, _sync_key, _sync_minimal, emit, ctx.state_store, pair_key)
        blocked_total += int(_blocked or 0)
        _note_blocked(phantom_input, adds)

    review = getattr(ctx, "interactive", None)
    held_skips: dict[str, Any] = {}
    if review is not None:
        review.discover_notice(feature, dst, dst_inst, dst_cfg)
        planned_adds = list(adds)
        review_args = dict(source=src, source_instance=src_inst, before=dst_full, down=dst_down)
        if feature == "progress" and adds:
            adds, held_skips = hold_previous_skips(adds, previous_skips(ctx.state_store, feature, (dst, dst_inst)), _sync_key)
            review.excluded(feature, dst, dst_inst, "add", [(item, reason) for item, (_, reason) in held_skips.values()],
                            result="skipped", labelled=True, **review_args)
        review.excluded(feature, dst, dst_inst, "add", library_skipped, **review_args)
        ignored.review(dst_end, **review_args)
        for operation, skipped in (("add", unknown_adds), ("update", unknown_updates), ("remove", unknown_removes)):
            review.excluded(feature, dst, dst_inst, operation, skipped, result="skipped", **review_args)
        for operation, skipped in playing_skipped:
            review.excluded(feature, dst, dst_inst, operation, skipped, result="skipped", labelled=True, **review_args)
        review.excluded(feature, dst, dst_inst, "add", [*same_watch_skipped, *watched_titles], result="skipped", labelled=True, **review_args)
        adds = review.filter(feature, dst, dst_inst, "add", adds, **review_args)
        updates = review.filter(feature, dst, dst_inst, "update", updates, **review_args)
        removes = review.filter(feature, dst, dst_inst, "remove", removes, **review_args)
        if not review.preview:
            emit("plan:selected", feature=feature, count=len(adds) + len(updates) + len(removes))
        if review.preview:
            if src_tags_dropped and not src_down:
                planned_target = dict(groups.restore(1, dst_full))
                for n, it in enumerate(planned_adds):
                    planned_target.setdefault(_sync_key(it) or f"planned:{n}", it)
                preview_dropped_tags(
                    review=review, src=src, src_inst=src_inst, dst=dst, dst_inst=dst_inst, src_cfg=src_cfg,
                    dst_ops=dst_ops, feature=feature, source=groups.restore(0, src_idx), source_tokens=src_dropped_tokens,
                    target=planned_target, down=dst_down, ignored=ignored.rules,
                    target_tokens=lambda: dst_dropped_tokens or _load_provider_dropped_tokens(dst_ops, dst_cfg),
                )
            if reset_plan and not (src_down or src_suspect or dst_suspect):
                reset_plan.unwatch = reset_plan.settle(planned_adds, alias=_alias_index, find=_find_in_idx,
                                                       unblocked=lambda items: ignored.without(_filter_manual_block(items, manual_blocks)))
                preview_reset_unwatches(reset_plan, review=review, feature=feature, dst_inst=dst_inst, src_inst=src_inst, down=dst_down)
            if continue_watching_requested(feature, fcfg) and not (src_down or dst_down or src_suspect or dst_suspect):
                sync_continue_watching_removals(ctx.state_store, src=(src, src_inst, src_ops, src_cfg),
                                                dst=(dst, dst_inst, dst_ops, dst_cfg), two_way=False,
                                                dry_run=True, emit=emit, fcfg=fcfg, blocked=manual_blocks, ignored=ignored.rules, review=review)
            return {"blocked": blocked_total, "manual_excluded": int(manual_blocked), "ignored": ignored.count,
                    "unknown_date_skipped": unknown_skipped, "library_skipped": len(library_skipped), "cancelled": cancelled}

    src_idx, dst_full = groups.restore(0, src_idx), groups.restore(1, dst_full)
    dst_canonical = groups.restore(1, dst_canonical)

    attempted_keys: list[str] = []
    key2item: dict[str, Any] = {}
    seen: set[str] = set()

    for it in adds:
        k = _sync_key(it)
        if not k:
            continue
        if k not in seen:
            attempted_keys.append(k)
            seen.add(k)
        key2item.setdefault(k, _sync_minimal(it))

    add_attempted_raw = len(adds)
    add_attempted_unique = len(attempted_keys)
    add_attempted_duplicate_keys = max(0, add_attempted_raw - add_attempted_unique)
    if add_attempted_duplicate_keys:
        dbg(
            "apply:add:deduped",
            dst=dst,
            feature=feature,
            attempted_raw=add_attempted_raw,
            attempted_unique=add_attempted_unique,
            duplicate_canonical_keys=add_attempted_duplicate_keys,
        )

    updated_effective = 0
    added_effective = 0
    added_provider_reported = 0
    res_update: dict[str, Any] = {
        "attempted": 0,
        "confirmed": 0,
        "skipped": 0,
        "skipped_exact": 0,
        "skipped_inferred": 0,
        "skipped_reported": 0,
        "skip_basis": "provider_keys",
        "unresolved": 0,
        "errors": 0,
    }
    res_add: dict[str, Any] = {
        "attempted": 0,
        "confirmed": 0,
        "skipped": 0,
        "skipped_exact": 0,
        "skipped_inferred": 0,
        "skipped_reported": 0,
        "skip_basis": "provider_keys",
        "unresolved": 0,
        "errors": 0,
    }
    unresolved_new_total = 0
    review_unresolved: dict[str, Any] = {}
    repeat_unresolved: set[str] = set()
    dry_run_flag = bool(ctx.dry_run or sync_cfg.get("dry_run", False))
    verify_after_write = bool(sync_cfg.get("verify_after_write", False))
    post_apply_add_res: dict[str, Any] | None = None
    cancelled = cancelled or bool(cancel_requested())

    if review is not None and review.confirmed and not (cancelled or dry_run_flag):
        confirm = getattr(src_ops, "confirm", None)
        if callable(confirm):
            try:
                confirm(src_cfg, list(review.confirmed), feature=feature)
            except Exception as exc:
                emit("debug", msg="review.confirm_failed", provider=src, feature=feature, error=type(exc).__name__)
        review.confirmed.clear()

    if matched_history_keys and not (cancelled or dry_run_flag or src_down or dst_down or src_suspect or dst_suspect):
        resolved = clear_matched_history_retries(dst, matched_history_keys, instance=dst_cfg.get("_cw_provider_instance"))
        if resolved:
            resolved_items = {key: src_idx[event_key] for key, event_key in resolved.items()}
            _emit_item_resolutions(emit, dst, feature, pair_key, resolved, resolved_items, instance=dst_cfg.get("_cw_provider_instance"))

    if not dry_run_flag:
        ignored.written(clear_unresolved, {dst_end: dst_cfg.get("_cw_provider_instance")}, cancelled=bool(cancelled))

    if library_skipped and not (cancelled or dry_run_flag or dst_down):
        try:
            cleared = clear_library_skipped(dst, feature, [it for it, _reason in library_skipped],
                                            instance=dst_cfg.get("_cw_provider_instance"))
            if cleared.get("count"):
                emit("debug", msg="library_only.unresolved_cleared", feature=feature, dst=dst, count=cleared["count"])
        except Exception:
            pass

    if updates and not cancelled:
        if dst_down:
            record_unresolved(dst, feature, updates, hint="provider_down:update", instance=dst_cfg.get("_cw_provider_instance"))
            emit("writes:skipped", dst=dst, feature=feature, reason="provider_down", op="update", count=len(updates), instance=dst_inst)
            unresolved_new_total += len(updates)
        else:
            unresolved_before = set(load_unresolved_keys(dst, feature, cross_features=_cross_feature_unresolved(feature), instance=dst_cfg.get("_cw_provider_instance")) or [])
            upd_res = apply_update(
                dst_ops=dst_ops,
                cfg=dst_cfg,
                dst_name=dst,
                feature=feature,
                items=updates,
                dry_run=dry_run_flag,
                emit=emit,
                dbg=dbg,
                chunk_size=effective_chunk_size(dst),
                chunk_pause_ms=_pause_for(dst, dst_inst),
            )
            unresolved_after = set(load_unresolved_keys(dst, feature, cross_features=_cross_feature_unresolved(feature), instance=dst_cfg.get("_cw_provider_instance")) or [])
            res_update = {
                "attempted": int((upd_res or {}).get("attempted", 0)),
                "confirmed": int((upd_res or {}).get("confirmed", (upd_res or {}).get("count", 0)) or 0),
                "skipped": int((upd_res or {}).get("skipped", 0)),
                "skipped_exact": int((upd_res or {}).get("skipped_exact", 0) or 0),
                "skipped_inferred": int((upd_res or {}).get("skipped_inferred", 0) or 0),
                "skipped_reported": int((upd_res or {}).get("skipped_reported", 0) or 0),
                "skip_basis": str((upd_res or {}).get("skip_basis") or "provider_keys"),
                "unresolved": int((upd_res or {}).get("unresolved", 0)),
                "errors": int((upd_res or {}).get("errors", 0)),
            }
            prov_unresolved_keys_raw = (upd_res or {}).get("unresolved_keys")
            prov_unresolved_keys: list[str] = (
                [str(x) for x in prov_unresolved_keys_raw if x] if isinstance(prov_unresolved_keys_raw, list) else []
            )
            prov_unresolved_set: set[str] = set(prov_unresolved_keys)
            new_unresolved = (unresolved_after - unresolved_before) | (prov_unresolved_set - unresolved_before)
            unresolved_new_total += len(new_unresolved)
            update_items = {_sync_key(it): it for it in updates if isinstance(it, Mapping)}
            reported_updates = (unresolved_after | prov_unresolved_set) & set(update_items)
            review_unresolved.update({k: update_items.get(k) for k in new_unresolved | reported_updates})
            repeat_unresolved.update(reported_updates - new_unresolved)
            updated_effective = int((upd_res or {}).get("confirmed", (upd_res or {}).get("count", 0)) or 0)
            if updated_effective and not dry_run_flag:
                upd_map = {(_ck(_minimal(it)) or ""): _minimal(it) for it in updates}
                confirmed_update_keys = [str(x) for x in ((upd_res or {}).get("confirmed_keys") or []) if x]
                keys_to_write = confirmed_update_keys if confirmed_update_keys else (list(upd_map.keys()) if updated_effective >= len(upd_map) else [])
                for k in keys_to_write:
                    v = upd_map.get(k)
                    if v:
                        dst_full[k] = v
                if keys_to_write:
                    _bust_snapshot(dst)
            if feature == "history" and history_event_mode and not dry_run_flag:
                confirmed_redates = list((upd_res or {}).get("confirmed_keys") or [])
                if apply_confirmed_redates(dst_full, updates, confirmed_redates, _sync_key):
                    _bust_snapshot(dst)
            cancelled = bool((upd_res or {}).get("cancelled")) or bool(cancel_requested())

    skipped_absent: dict[str, tuple[str, str]] = {k: hit for k, (_, hit) in held_skips.items()}
    skipped_absent.update({k: (progress_mark(it), why) for it, why in completed_adds if (k := _sync_key(it)) and not _present(dst_full, dst_alias, it)})
    if adds and not cancelled:
        if dst_down:
            record_unresolved(dst, feature, adds, hint="provider_down:add", instance=dst_cfg.get("_cw_provider_instance"))
            emit("writes:skipped", dst=dst, feature=feature, reason="provider_down", op="add", count=len(adds), instance=dst_inst)
            unresolved_new_total += len(adds)
        else:
            unresolved_before = set(load_unresolved_keys(dst, feature, cross_features=_cross_feature_unresolved(feature), instance=dst_cfg.get("_cw_provider_instance")) or [])
            _ = set(load_blackbox_keys(dst, feature, instance=dst_cfg.get("_cw_provider_instance")) or [])
            add_res = apply_add(
                dst_ops=dst_ops,
                cfg=dst_cfg,
                dst_name=dst,
                feature=feature,
                items=adds,
                dry_run=dry_run_flag,
                emit=emit,
                dbg=dbg,
                chunk_size=effective_chunk_size(dst),
                chunk_pause_ms=_pause_for(dst, dst_inst),
            )
            unresolved_after = set(load_unresolved_keys(dst, feature, cross_features=_cross_feature_unresolved(feature), instance=dst_cfg.get("_cw_provider_instance")) or [])
            res_add = {
                "attempted": int((add_res or {}).get("attempted", 0)),
                "confirmed": int((add_res or {}).get("confirmed", (add_res or {}).get("count", 0)) or 0),
                "skipped": int((add_res or {}).get("skipped", 0)),
                "skipped_exact": int((add_res or {}).get("skipped_exact", 0) or 0),
                "skipped_inferred": int((add_res or {}).get("skipped_inferred", 0) or 0),
                "skipped_reported": int((add_res or {}).get("skipped_reported", 0) or 0),
                "skip_basis": str((add_res or {}).get("skip_basis") or "provider_keys"),
                "unresolved": int((add_res or {}).get("unresolved", 0)),
                "errors": int((add_res or {}).get("errors", 0)),
            }
            prov_unresolved_keys_raw = (add_res or {}).get("unresolved_keys")
            prov_unresolved_keys: list[str] = (
                [str(x) for x in prov_unresolved_keys_raw if x] if isinstance(prov_unresolved_keys_raw, list) else []
            )
            prov_unresolved_set: set[str] = set(prov_unresolved_keys)

            new_unresolved = (unresolved_after - unresolved_before) | (prov_unresolved_set - unresolved_before)
            still_unresolved = current_attempt_unresolved_keys(
                attempted_keys,
                unresolved_before,
                unresolved_after,
                prov_unresolved_set,
            )
                        
            prov_confirmed_keys_raw = (add_res or {}).get("confirmed_keys")
            prov_skipped_keys_raw = (add_res or {}).get("skipped_keys")

            prov_confirmed_keys: list[str] = (
                [str(x) for x in prov_confirmed_keys_raw if x] if isinstance(prov_confirmed_keys_raw, list) else []
            )
            prov_skipped_keys: list[str] = (
                [str(x) for x in prov_skipped_keys_raw if x] if isinstance(prov_skipped_keys_raw, list) else []
            )

            skipped_keys_set: set[str] = set(prov_skipped_keys)

            have_exact_keys = bool(prov_confirmed_keys or prov_skipped_keys)
            if have_exact_keys:
                attempted_set = set(attempted_keys)
                confirmed_keys = [k for k in prov_confirmed_keys if k in attempted_set]
            else:
                confirmed_keys = [k for k in attempted_keys if k not in still_unresolved]

           
            if verify_after_write and _apply_verify_after_write_supported(dst_ops):
                try:
                    unresolved_again = set(load_unresolved_keys(dst, feature, cross_features=_cross_feature_unresolved(feature), instance=dst_cfg.get("_cw_provider_instance")) or [])
                    if have_exact_keys:
                        unresolved_again -= unresolved_before
                    confirmed_keys = [k for k in confirmed_keys if k not in unresolved_again]
                except Exception:
                    pass
            
            prov_confirmed = int((add_res or {}).get("confirmed", (add_res or {}).get("count", 0)) or 0)
            added_provider_reported = prov_confirmed

            if not dry_run_flag and not new_unresolved and prov_confirmed == 0 and adds and not have_exact_keys:
                try:
                    record_unresolved(dst, feature, adds, hint="apply:add:no_confirmations_fallback", instance=dst_cfg.get("_cw_provider_instance"))
                    new_unresolved = set(attempted_keys)
                    still_unresolved = set(attempted_keys)
                    confirmed_keys = []
                    skipped_keys_set = set()
                    have_exact_keys = False
                except Exception:
                    pass

            unresolved_new_total += len(still_unresolved)
            review_unresolved.update({k: key2item.get(k) for k in still_unresolved})

            _decision = compute_effective_add(
                attempted_keys=attempted_keys,
                prov_confirmed=prov_confirmed,
                confirmed_keys=confirmed_keys,
                still_unresolved=still_unresolved,
                skipped_keys=skipped_keys_set,
                have_exact_keys=have_exact_keys,
                verify_after_write=verify_after_write,
                provider_skipped=bool(res_add.get("skipped")),
                deferred_keys=(add_res or {}).get("deferred_keys", []),
                uncertain_keys=(add_res or {}).get("uncertain_keys", []),
                cancelled=bool((add_res or {}).get("cancelled")),
            )
            prov_confirmed = _decision["prov_confirmed"]
            added_effective = _decision["effective"]
            added_provider_reported = prov_confirmed
            ambiguous_partial = _decision["ambiguous_partial"]
            success_keys = _decision["success_keys"]
            failed_keys = _decision["failed_keys"]

            if added_effective != prov_confirmed and not have_exact_keys:
                dbg("apply:add:corrected", dst=dst, feature=feature,
                    provider_count=prov_confirmed, effective=added_effective,
                    newly_unresolved=len(new_unresolved))

            if int(res_add.get("skipped_inferred", 0) or 0):
                dbg(
                    "apply:add:skip_inference",
                    dst=dst,
                    feature=feature,
                    skipped=int(res_add.get("skipped", 0) or 0),
                    skipped_exact=int(res_add.get("skipped_exact", 0) or 0),
                    skipped_inferred=int(res_add.get("skipped_inferred", 0) or 0),
                    skip_basis=str(res_add.get("skip_basis") or "provider_keys"),
                )
            try:
                if failed_keys and not ambiguous_partial and not dry_run_flag:
                    _bb = record_attempts(dst, feature, failed_keys, reason="apply:add:failed", op="add",
                        pair=pair_key, cfg=cfg, instance=dst_cfg.get("_cw_provider_instance"))
                    promoted_keys = {str(x) for x in ((_bb or {}).get("promoted_keys") or []) if x}
                    failed_items = [key2item[k] for k in failed_keys if k in key2item and k not in promoted_keys]
                    if failed_items:
                        record_unresolved(dst, feature, failed_items, hint="apply:add:failed", instance=dst_cfg.get("_cw_provider_instance"))
                    if promoted_keys:
                        clear_unresolved(dst, feature, promoted_keys, instance=dst_cfg.get("_cw_provider_instance"))
                        
                    _emit_item_failures(emit, dst, feature, pair_key, failed_keys, key2item, _bb, instance=dst_cfg.get("_cw_provider_instance"), failure_details=(add_res or {}).get("failure_details", {}))
                            
                if success_keys and not ambiguous_partial and not dry_run_flag:
                    record_success(dst, feature, success_keys, pair=pair_key, cfg=cfg, instance=dst_cfg.get("_cw_provider_instance"))
                    clear_unresolved(dst, feature, success_keys, instance=dst_cfg.get("_cw_provider_instance"))
                    unresolved_new_total = max(0, unresolved_new_total - len(set(success_keys) & set(still_unresolved)))
                    for k in success_keys:
                        review_unresolved.pop(k, None)
                    resolved_keys = [k for k in success_keys if k in unresolved_before]
                    if resolved_keys:
                        _emit_item_resolutions(emit, dst, feature, pair_key, resolved_keys, key2item, instance=dst_cfg.get("_cw_provider_instance"))
                    clear_items_for_feature(
                        ctx.state_store,
                        dbg,
                        feature,
                        [key2item[k] for k in success_keys if k in key2item],
                        pair=pair_key,
                    )
                if use_phantoms and guard and success_keys and not ambiguous_partial and not dry_run_flag:
                    guard.record_success(set(success_keys) - set((add_res or {}).get("cloud_confirmed_keys") or []))
            except Exception:
                pass
            baseline_keys = select_baseline_keys(success_keys, add_res)
            baseline_writes = resolve_baseline_writes(baseline_keys, key2item, add_res)
            if baseline_writes and not dry_run_flag:
                for dk, item in baseline_writes:
                    dst_full[dk] = item
                    if feature == "history" and not history_event_mode:
                        dst_canonical[dk] = item
                _bust_snapshot(dst)
            if feature == "progress" and skipped_keys_set:
                dst_alias_skip = _alias_index(dst_full)
                sent = {_sync_key(it): it for it in adds}
                reasons = (add_res or {}).get("skipped_reasons") or {}
                skipped_absent.update({k: (progress_mark(sent.get(k) or {}), str(reasons.get(k) or "")) for k in skipped_keys_set
                                       if k not in dst_full and not (k in key2item and _find_in_idx(dst_full, dst_alias_skip, key2item[k]))})
            post_apply_add_res = add_res
            cancelled = bool((add_res or {}).get("cancelled")) or bool(cancel_requested())

    removed_count = 0
    rem_keys_attempted: list[str] = []
    res_remove: dict[str, Any] = {"attempted": 0, "confirmed": 0, "skipped": 0, "unresolved": 0, "errors": 0}
    rem_key2item: dict[str, dict[str, Any]] = {}
    if removes and not cancelled:
        try:
            for it in removes:
                k = _sync_key(_sync_minimal(it))
                if k:
                    rem_key2item.setdefault(k, _sync_minimal(it))
            rem_keys_attempted = list(rem_key2item.keys())
        except Exception:
            rem_keys_attempted = []

        if dst_down:
            record_unresolved(dst, feature, removes, hint="provider_down:remove", instance=dst_cfg.get("_cw_provider_instance"))
            res_remove = {
                "attempted": len(rem_keys_attempted),
                "confirmed": 0,
                "skipped": 0,
                "unresolved": len(rem_keys_attempted),
                "errors": 0,
            }
            emit("writes:skipped", dst=dst, feature=feature, reason="provider_down", op="remove", count=len(removes), instance=dst_inst)
        else:
            rem_res = apply_remove(
                dst_ops=dst_ops,
                cfg=dst_cfg,
                dst_name=dst,
                feature=feature,
                items=removes,
                dry_run=dry_run_flag,
                emit=emit,
                dbg=dbg,
                chunk_size=effective_chunk_size(dst),
                chunk_pause_ms=_pause_for(dst, dst_inst),
            )
            _rem_decision = compute_effective_remove(
                attempted_keys=rem_keys_attempted,
                provider_confirmed_count=int((rem_res or {}).get("confirmed", (rem_res or {}).get("count", 0)) or 0),
                provider_confirmed_keys=[str(x) for x in ((rem_res or {}).get("confirmed_keys") or []) if x],
                provider_unresolved_count=int((rem_res or {}).get("unresolved", 0)),
                provider_errors=int((rem_res or {}).get("errors", 0)),
            )
            rem_success_keys = list(_rem_decision["success_keys"])
            rem_failed_keys = list(_rem_decision["failed_keys"])
            removed_count = len(rem_success_keys)
            res_remove = {
                "attempted": int((rem_res or {}).get("attempted", 0)),
                "confirmed": removed_count,
                "skipped": int((rem_res or {}).get("skipped", 0)),
                "unresolved": max(int((rem_res or {}).get("unresolved", 0)), len(rem_failed_keys)),
                "errors": int((rem_res or {}).get("errors", 0)),
            }
            review_unresolved.update({k: rem_key2item.get(k) for k in rem_failed_keys})
            if _rem_decision["ambiguous"]:
                emit("debug", msg="remove.ambiguous_partial", feature=feature, dst=dst,
                     attempted=len(rem_keys_attempted),
                     provider_confirmed=int((rem_res or {}).get("confirmed", 0)))

            if removed_count and not dry_run_flag:
                try:
                    import time as _t
                    now = int(_t.time())
                    t = ctx.state_store.load_tomb() or {}
                    ks = t.setdefault("keys", {})

                    removed_tokens = set()
                    for k in rem_success_keys:
                        it = rem_key2item.get(k)
                        if not it:
                            continue
                        try:
                            if feature == "history" and history_event_mode:
                                removed_tokens.add(k)
                            else:
                                removed_tokens.update(media_tombstone_tokens(it, k))
                        except Exception:
                            continue

                    for tok in removed_tokens:
                        ks.setdefault(f"{feature}:{pair_key}|{tok}", now)

                    ctx.state_store.save_tomb(t)
                    emit("debug", msg="tombstones.marked", feature=feature,
                         added=len(removed_tokens), scope="pair")
                except Exception:
                    pass
            cancelled = bool((rem_res or {}).get("cancelled")) or bool(cancel_requested())
            if not dry_run_flag and removed_count:
                for k in rem_success_keys:
                    if k in dst_full:
                        dst_full.pop(k, None)
                if feature == "history" and not history_event_mode:
                    dest_removed = [str(x) for x in ((rem_res or {}).get("removed_destination_keys") or []) if x]
                    for dk in dest_removed:
                        dst_canonical.pop(dk, None)
                    if not dest_removed:
                        base_removed = {str(k).split("@", 1)[0] for k in rem_success_keys}
                        for ck0 in list(dst_canonical.keys()):
                            if str(ck0).split("@", 1)[0] in base_removed:
                                dst_canonical.pop(ck0, None)
                _bust_snapshot(dst)
                try:
                    clear_unresolved(dst, feature, rem_success_keys, instance=dst_cfg.get("_cw_provider_instance"))
                except Exception:
                    pass
            if not dry_run_flag and rem_failed_keys:
                try:
                    record_unresolved(
                        dst,
                        feature,
                        [rem_key2item[k] for k in rem_failed_keys if k in rem_key2item],
                        hint="apply:remove:unconfirmed", instance=dst_cfg.get("_cw_provider_instance"),
                    )
                except Exception:
                    pass

    def _merge_collection_payload(base: Mapping[str, Any], extra: Mapping[str, Any]) -> dict[str, Any]:
        out = dict(base or {})
        for k, v in (extra or {}).items():
            if k in ("ids", "show_ids"):
                continue
            if out.get(k) in (None, "") and v not in (None, ""):
                out[k] = v

        for fld in ("ids", "show_ids"):
            b = out.get(fld) if isinstance(out.get(fld), Mapping) else {}
            e = extra.get(fld) if isinstance(extra.get(fld), Mapping) else {}
            if b or e:
                merged: dict[str, Any] = dict(b or {})
                for kk, vv in (e or {}).items():
                    if merged.get(kk) in (None, "") and vv not in (None, ""):
                        merged[kk] = vv
                if merged:
                    out[fld] = merged
        return out

    if (not cancelled) and (not dry_run_flag) and (not dst_down) and needs_post_apply_refresh(post_apply_add_res):
        _r = post_apply_add_res or {}
        emit("post_apply_refresh:start", provider=dst, instance=dst_inst, feature=feature,
             reason="accepted_not_live_confirmed",
             accepted_keys=len(_r.get("accepted_keys") or []),
             accepted_not_seen_live_keys=len(_r.get("accepted_not_seen_live_keys") or []),
             presence_confirmed_keys=len(_r.get("presence_confirmed_keys") or []))
        try:
            refreshed = refresh_destination_after_apply(
                ops=dst_ops, config=dst_cfg, feature=feature, provider=dst, snap_cache=ctx.snap_cache,
            )
        except Exception:
            refreshed = None
        if refreshed and history_copies:
            refreshed = take_copy_gaps(refreshed)[0]
        base_update = 0
        if refreshed:
            for rk, rv in refreshed.items():
                if rk not in dst_full:
                    base_update += 1
                if feature == "collection" and isinstance(dst_full.get(rk), Mapping) and isinstance(rv, Mapping):
                    dst_full[rk] = _merge_collection_payload(dst_full[rk], rv)
                else:
                    dst_full[rk] = rv
                if feature == "history" and not history_event_mode:
                    dst_canonical[rk] = rv
        tk = str(os.environ.get("CW_PLEX_TRACE_KEY", "") or "").strip().lower()
        contains_trace = bool(tk) and any(str(k).split("@", 1)[0].lower() == tk for k in (refreshed or {}))
        emit("post_apply_refresh:done", provider=dst, instance=dst_inst, feature=feature,
             refreshed_count=len(refreshed or {}), first_keys=list(refreshed or {})[:10],
             contains_trace_key=contains_trace, baseline_update_count=base_update)

    if src_tags_dropped and not (cancelled or src_down or dst_down):
        apply_dropped_tags(
            src=src, dst=dst, src_cfg=src_cfg, dst_ops=dst_ops, dst_cfg=dst_cfg, feature=feature,
            source=src_idx, source_tokens=src_dropped_tokens, target=with_written(dst_full, adds, post_apply_add_res, _sync_key),
            target_tokens=lambda: dst_dropped_tokens or _load_provider_dropped_tokens(dst_ops, dst_cfg),
            dry_run=dry_run_flag, emit=emit, review=review, src_inst=src_inst, dst_inst=dst_inst, ignored=ignored.rules,
        )

    if continue_watching_requested(feature, fcfg) and not (cancelled or src_down or dst_down or src_suspect or dst_suspect):
        sync_continue_watching_removals(ctx.state_store, src=(src, src_inst, src_ops, src_cfg),
                                        dst=(dst, dst_inst, dst_ops, dst_cfg), two_way=False,
                                        dry_run=dry_run_flag, emit=emit, fcfg=fcfg, blocked=manual_blocks, ignored=ignored.rules, review=review)

    if reset_plan and not (cancelled or src_down or dst_down or src_suspect or dst_suspect):
        reset_plan.unwatch = reset_plan.settle(adds, alias=_alias_index, find=_find_in_idx,
                                               unblocked=lambda items: ignored.without(_filter_manual_block(items, manual_blocks)))
        apply_reset_unwatches(reset_plan, dst_ops=dst_ops, dst_cfg=dst_cfg, feature=feature, dry_run=dry_run_flag,
                              emit=emit, review=review, src_inst=src_inst, dst_inst=dst_inst)
    if not (cancelled or dry_run_flag) and getattr(ctx, "write_state_json", True):
        record_pair_skips(ctx.state_store, feature, ((src, src_inst), (dst, dst_inst)),
                          dropped=(set() if src_tags_dropped else set(src_dropped_tokens)) | set(dst_dropped_tokens),
                          reset_plan=reset_plan, skipped={dst_end: {**skipped_absent, **ignored.marks(dst_end)}} if feature == "progress" else
                          {dst_end: {**same_watch_marks(same_watch_skipped), **watched_title_marks(watched_titles), **ignored.marks(dst_end)}},
                          absent=library_absent, emit=emit)

    if (not cancelled) and getattr(ctx, "write_state_json", True):
        try:
            provs_block: dict[str, Any] = {}

            def _ensure_pf(pmap, prov, inst, feat):
                pprov = pmap.setdefault(prov, {})
                if inst != "default":
                    insts = pprov.setdefault("instances", {})
                    pprov = insts.setdefault(inst, {})
                return pprov.setdefault(feat, {"baseline": {"items": {}}, "checkpoint": None})

            def _commit_baseline(pmap, prov, inst, feat, items, *, libraries=None):
                pf = _ensure_pf(pmap, prov, inst, feat)
                pkey = _PROVIDER_KEY_MAP.get(str(prov or "").upper(), str(prov or "").strip().lower())

                kept: dict[str, Any] = {}
                for k, v in (items or {}).items():
                    if not isinstance(v, Mapping):
                        continue

                    if v.get("_cw_persist") is False or v.get("_cw_transient") is True or v.get("_cw_skip_persist") is True or v.get(REVIEW_FIELD):
                        continue

                    pobj = v.get(pkey)
                    if isinstance(pobj, Mapping) and pobj.get("ignored") is True:
                        continue

                    mv = _sync_minimal(v, str(k))
                    if feature == "watchlist" and v.get("added_at"):
                        mv["added_at"] = str(v["added_at"])
                    if libraries is not None and (lib_id := library_id_of(v) or libraries.get(str(k).split("@", 1)[0])):
                        mv["library_id"] = lib_id
                    if inst != "default":
                        mv["_cw_instance"] = inst
                    kept[str(k)] = v if isinstance(v, dict) and mv == v else mv

                pf["baseline"] = {"items": kept}

            def _merge_payload(base: Mapping[str, Any], extra: Mapping[str, Any]) -> dict[str, Any]:
                out = dict(base or {})
                for k, v in (extra or {}).items():
                    if k in ("ids", "show_ids"):
                        continue
                    if out.get(k) in (None, "") and v not in (None, ""):
                        out[k] = v

                for fld in ("ids", "show_ids"):
                    b = out.get(fld) if isinstance(out.get(fld), Mapping) else {}
                    e = extra.get(fld) if isinstance(extra.get(fld), Mapping) else {}
                    if b or e:
                        merged: dict[str, Any] = dict(b or {})
                        for kk, vv in (e or {}).items():
                            if merged.get(kk) in (None, "") and vv not in (None, ""):
                                merged[kk] = vv
                        if merged:
                            out[fld] = merged

                if feature == "history":
                    a0 = out.get("watched_at")
                    b0 = extra.get("watched_at")
                    if isinstance(b0, str) and b0 and (not isinstance(a0, str) or not a0 or b0 > a0):
                        out["watched_at"] = b0
                elif feature == "ratings":
                    a0 = out.get("rated_at")
                    b0 = extra.get("rated_at")
                    if isinstance(b0, str) and b0 and (not isinstance(a0, str) or not a0 or b0 > a0):
                        out["rated_at"] = b0
                elif feature == "progress":
                    a0 = out.get("progress_at")
                    b0 = extra.get("progress_at")
                    if isinstance(b0, str) and b0 and (not isinstance(a0, str) or not a0 or b0 > a0):
                        out["progress_at"] = b0
                return out


            def _commit_checkpoint(pmap, prov, inst, feat, chk):
                if not chk:
                    return
                pf = _ensure_pf(pmap, prov, inst, feat)
                pf["checkpoint"] = chk

            def _rekey_state_to_src_keyspace(idx0: dict[str, Any], src_idx0: dict[str, Any]) -> dict[str, Any]:
                return _rekey_index_to_match_other_keys(
                    idx0,
                    src_idx0,
                    typed_tokens=_typed_tokens,
                    merge_payload=_merge_payload,
                )

            if feature in ("ratings", "progress"):
                dst_full = _rekey_state_to_src_keyspace(dst_full, src_idx)

            dst_commit = dst_full if (feature == "history" and history_event_mode) else (dst_canonical if feature == "history" else dst_full)
            if feature == "history" and len(dst_commit) != len(dst_full):
                dbg("baseline.provider_native", feature=feature, dst=dst,
                    canonical=len(dst_commit), comparison=len(dst_full))

            if review is not None and review.retain_deferred(feature, src, src_inst, src_idx, prev_src, _sync_key):
                now_cp_src = prev_checkpoint(prev_state, src, feature, src_inst)
            if planned_redates and retain_unconfirmed_redates(planned_redates, confirmed_redates, prev_src, src_idx,
                                                              _find_history_event_in_idx, _sync_key):
                now_cp_src = prev_checkpoint(prev_state, src, feature, src_inst)
            _commit_baseline(provs_block, src, src_inst, feature, specials_keep_src | src_idx, libraries=src_libraries)
            _commit_baseline(provs_block, dst, dst_inst, feature, specials_keep_dst | dst_commit, libraries=dst_libraries)
            _commit_checkpoint(provs_block, src, src_inst, feature, now_cp_src)
            _commit_checkpoint(provs_block, dst, dst_inst, feature, now_cp_dst)

            import time as _t
            last_sync_epoch = int(_t.time())
            blocks = {
                (str(src).upper(), str(src_inst or "default"), str(feature).lower()): _ensure_pf(provs_block, src, src_inst, feature),
                (str(dst).upper(), str(dst_inst or "default"), str(feature).lower()): _ensure_pf(provs_block, dst, dst_inst, feature),
            }
            ctx.state_store.save_feature_blocks(blocks, last_sync_epoch=last_sync_epoch)
            if not dry_run_flag:
                groups.commit([src_idx, dst_commit])
                if not (src_down or dst_down or src_suspect or dst_suspect):
                    ignored.settle()
        except Exception:
            if getattr(ctx.state_store, "pair_scope", None):
                raise

    emit("feature:done", src=src, dst=dst, feature=feature)

    unresolved_total = max(0, (
        int(unresolved_new_total)
        + int((res_remove or {}).get("unresolved", 0))
    ) - _account_reviewed(feature, dst, dst_inst, review_unresolved, "unresolved",
                                         uncounted=repeat_unresolved, dry_run=dry_run_flag))
    blocked_total = max(0, int(blocked_total) - _account_reviewed(feature, dst, dst_inst, review_blocked, "blocked", dry_run=dry_run_flag))

    return {
        "ok": True,
        "updated": int(updated_effective),
        "added": int(added_effective),
        "removed": int(removed_count),
        "skipped": unknown_skipped + int((res_update or {}).get("skipped", 0)) + int((res_add or {}).get("skipped", 0)) + int((res_remove or {}).get("skipped", 0)),
        "unresolved": unresolved_total,
        "errors": int((res_update or {}).get("errors", 0)) + int((res_add or {}).get("errors", 0)) + int((res_remove or {}).get("errors", 0)),
        "skipped_exact": int((res_update or {}).get("skipped_exact", 0)) + int((res_add or {}).get("skipped_exact", 0)),
        "skipped_inferred": int((res_update or {}).get("skipped_inferred", 0)) + int((res_add or {}).get("skipped_inferred", 0)),
        "blocked": int(blocked_total),
        "manual_excluded": int(manual_blocked), "ignored": ignored.count,
        "unknown_date_skipped": unknown_skipped, "library_skipped": len(library_skipped),
        "res_add": res_add,
        "res_update": res_update,
        "res_remove": res_remove,
        "cancelled": bool(cancelled or cancel_requested()),
    }
