# cw_platform/orchestration/_pairs_twoway.py
# Two-way synchronization logic for data pairs.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from ..path_matching import PathAliases, rekey_by_path, without_placeholders, without_replaced_paths

from ._pairs_utils import pair_endpoint_config, pair_feature_libraries
from collections.abc import Callable, Iterable, Mapping
from typing import Any

import os
import re
import datetime as _dt

from ._pairs_oneway import _emit_item_failures, _emit_item_resolutions, compute_effective_add, compute_effective_remove, current_attempt_unresolved_keys, is_remove_retry_reason, load_feature_state, resolve_baseline_writes, select_baseline_keys
from ._dropped import apply_dropped_tags, preview_dropped_tags, provider_dropped_mode, reads_dropped, tags_dropped, with_written
from ..run_control import cancel_requested

try:
    from ._pairs_oneway import (
        _history_bucket_sec as _hist_bucket_sec,
        _history_ts_from_key as _hist_ts_from_key,
        _bucket_ts as _hist_bucket_ts,
        _provider_ignore_dropped_enabled,
        _load_provider_dropped_tokens,
        _filter_index_for_dropped_shows,
        _filter_items_for_dropped_shows,
        _history_upsert_supported,
        _history_watched_at_differs,
    )
except Exception:  # pragma: no cover
    _HIST_RE = re.compile(r"^(?P<base>.+?)@(?P<ts>\d+)(?P<rest>.*)$")

    def _hist_bucket_sec(a: str, b: str, feature: str) -> int:
        if str(feature) != "history":
            return 0
        au = str(a or "").upper()
        bu = str(b or "").upper()
        return 60 if (au == "TRAKT" or bu == "TRAKT") else 0

    def _hist_ts_from_key(key: str) -> int | None:
        m = _HIST_RE.match(str(key))
        if not m:
            return None
        try:
            return int(m.group("ts"))
        except Exception:
            return None

    def _hist_bucket_ts(ts: int, bucket_sec: int) -> int:
        b2 = int(bucket_sec or 0)
        if b2 <= 1:
            return int(ts)
        return (int(ts) // b2) * b2

    def _provider_ignore_dropped_enabled(cfg: Mapping[str, Any], provider_key: str, feature: str) -> bool:
        return False

    def _load_provider_dropped_tokens(ops: Any, cfg: Mapping[str, Any]) -> set[str]:
        return set()

    def _filter_index_for_dropped_shows(idx: dict[str, Any], dropped_tokens: set[str]) -> tuple[dict[str, Any], int]:
        return dict(idx or {}), 0

    def _filter_items_for_dropped_shows(items: list[dict[str, Any]], dropped_tokens: set[str]) -> tuple[list[dict[str, Any]], int]:
        return list(items or []), 0

    def _history_upsert_supported(ops: Any, feature: str) -> bool:
        return False

    def _history_watched_at_differs(src_item: Mapping[str, Any], dst_item: Mapping[str, Any] | None) -> bool:
        return False

from ..provider_instances import normalize_instance_id
from ._planner import diff_ratings, diff_progress, _pick_rating, _pick_rating_quantized, _quantize_rating
from ._interactive import choose_conflict
from ._episode_groups import HistoryGroups, note_identity_conflicts
from ._ignored_titles import IgnoredRun
from ._progress_completion import fcfg_for_progress_target, resume_moved_keys, single_resume_per_show
from ._specials import filter_specials_index, specials_excluded
from ._scope import provider_call
from ._pairs_oneway import filter_provider_adds, settle_queued_adds
from .. import library_presence as _library_presence
try:
    from ._pairs_oneway import _media_type_filter_index as _media_filter
    from ._pairs_oneway import _ratings_filter_index as _rate_filter
except Exception:
    def _media_filter(idx: dict[str, Any], fcfg: Mapping[str, Any]) -> dict[str, Any]:
        return idx

    def _rate_filter(idx: dict[str, Any], fcfg: Mapping[str, Any], allowed_types: set[str] | None = None) -> dict[str, Any]:
        return idx

from ..id_map import migrate_media_index, minimal as _minimal, canonical_key as _ck, merge_ids as _merge_ids, episode_own_ids as _episode_own_ids, _norm_type, part_fragment as _part_fragment, kind_suffixes as _kind_suffixes, match_order as _match_order, KIND_SCOPED_ID_KEYS
from ..history_events import has_history_watch, history_sync_key, minimal_history_item
from ._anime_kinds import learn_anime_kinds, match_type as _match_type, split_merged_rows, with_anime_kinds
from ..anime_mapping.service import (
    anime_mapping_pair_feature_options as _anime_pair_feature_options,
    anime_only_adds as _anime_only_adds,
    config_with_pair_feature_options as _anime_config_with_pair_feature_options,
    enrich_index_for_pair as _anime_enrich_index_for_pair,
)
from ..anime_mapping.history_coords import build_history_coordinate_aliases as _build_history_coordinate_aliases
from ..anime_mapping.history_coords import limited_fragment_ids as _limited_fragment_ids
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
    redate_target_keys,
    retain_unconfirmed_redates,
)
from ._chunking import effective_chunk_size
from ._tombstones import clear_items_for_feature, keys_for_feature, media_tombstone_tokens, other_kind_tokens
from ._unresolved import load_unresolved_keys, load_unresolved_pending, record_unresolved, clear_unresolved, clear_matched_history_retries, clear_library_skipped
from ._phantoms import PhantomGuard  # type: ignore[attr-defined]
from ._reviewed import account as _account_reviewed, reviewed_keys as _reviewed_keys

from ._pairs_blocklist import apply_blocklist
from ._pairs_massdelete import maybe_block_mass_delete as _maybe_block_massdelete
from ._history_rewatches import (
    collapse_history_latest,
    config_with_history_rewatches,
    filter_history_events,
    compare_history_events,
    HistoryEventIndex,
    history_event_matches,
    history_timestamp_tolerance_seconds,
    history_rewatch_pair_enabled,
    history_rewatches_requested,
)
from ._history_copies import config_with_history_copies, copy_gap_adds, history_copies_requested, take_copy_gaps
from ._history_resets import apply_reset_unwatches, load_reset_plan, preview_reset_unwatches
from ._pair_skips import hold_previous_skips, previous_skips, progress_mark, record_pair_skips
from ._completed_watches import CompletedWatches, load_completed, new_plays_after_finish, split_completed
from ._playing_now import playing_tokens, split_playing
from ._same_watch import same_watch_marks, split_same_watch
from ._watched_titles import split_watched_titles, watched_title_marks
from ..history_dates import split_unknown_dates
from ._continue_watching import requested as continue_watching_requested, sync_removals as sync_continue_watching_removals
from ._pairs_utils import (
    carried_fields,
    declared_types_for,
    ratings_step_for,
    ratings_zero_for,
    config_with_pair_libraries as _config_with_pair_libraries,
    LIBRARIES_APPLIED_BY_ADAPTER,
    library_baseline,
    library_id_of,
    library_ids_by_key,
    supports_feature as _supports_feature,
    resolve_flags as _resolve_flags,
    health_status as _health_status,
    health_feature_ok as _health_feature_ok,
    rate_remaining as _rate_remaining,
    apply_verify_after_write_supported as _apply_verify_after_write_supported,
    manual_policy as _manual_policy,
    merge_manual_adds as _merge_manual_adds,
    manual_corrections as _manual_corrections,
    own_manual_blocks as _own_manual_blocks,
    filter_manual_block as _filter_manual_block,
    filter_viewing_blocks as _filter_viewing_blocks,
    viewing_blocks as _viewing_blocks,
)

from ._blackbox import load_blackbox_keys, record_attempts, record_success

_PROVIDER_KEY_MAP = {
    "PLEX": "plex",
    "JELLYFIN": "jellyfin",
    "EMBY": "emby",
    "KODI": "kodi",
}

def _index_semantics(ops, feature: str, *, cfg: Mapping[str, Any] | None = None, provider: str = "") -> str:
    return provider_index_semantics(ops, cfg or {}, feature)


def _comparison_view(
    ops: Any,
    cfg: Mapping[str, Any],
    feature: str,
    index: dict[str, Any],
    *,
    side: str,
    dbg: Any,
) -> dict[str, Any]:
    try:
        hook = getattr(ops, "destination_comparison_view", None)
        if not callable(hook):
            return index
        view = hook(cfg, feature=feature, index=index)
        if not isinstance(view, Mapping) or not view:
            return index
        if len(view) != len(index) or set(view) != set(index):
            dbg("destination_comparison_view", feature=feature, side=side, before=len(index), after=len(view))
        return dict(view)
    except Exception:
        return index


def _cross_feature_unresolved(feature_name: str) -> bool:
    return str(feature_name or "").strip().lower() == "history"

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

        ids_prev = pv.get("ids") if isinstance(pv.get("ids"), Mapping) else None
        ids_cur = cv.get("ids") if isinstance(cv.get("ids"), Mapping) else None
        if ids_prev and _norm_type(cv.get("type") or pv.get("type")) == "episode":
            ids_prev = _episode_own_ids(ids_prev, sids)
        ids = _merge_ids(ids_prev, ids_cur)
        if ids:
            merged["ids"] = ids

        if sids:
            merged["show_ids"] = sids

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

def _minimal_keep_rating(it: Mapping[str, Any], step: float = 1.0, *, allow_zero: bool = False) -> dict[str, Any]:
    out = _minimal(it)
    try:
        if "rating" in it:
            q = _quantize_rating(it.get("rating"), step, allow_zero=allow_zero)
            if q is None:
                out["rating"] = it.get("rating")
            else:
                out["rating"] = int(q) if float(q).is_integer() else q
        ra = (it.get("rated_at") or it.get("ratedAt") or it.get("user_rated_at") or "")
        ra = ra.strip() if isinstance(ra, str) else ""
        if ra:
            out["rated_at"] = ra
    except Exception:
        pass
    return out


def _minimal_keep_progress(it: Mapping[str, Any]) -> dict[str, Any]:
    out = _minimal(it)
    try:
        for k in ("progress_ms", "progressMs", "viewOffset", "progress"):
            if k in it and it.get(k) is not None:
                out["progress_ms"] = it.get(k)
                break
        for k in ("progress_percent", "progressPercent", "percent", "position_percent", "resume_percent"):
            value = it.get(k)
            if value is not None:
                try:
                    out["progress_percent"] = round(max(0.0, min(100.0, float(value))), 3)
                except Exception:
                    out["progress_percent"] = value
                break
        if "duration_ms" in it and it.get("duration_ms") is not None:
            out["duration_ms"] = it.get("duration_ms")
        pa = it.get("progress_at") or it.get("progressAt") or it.get("last_played") or it.get("lastViewedAt")
        if isinstance(pa, str) and pa.strip():
            out["progress_at"] = pa.strip()
        pas = it.get("progress_at_source") or it.get("progressAtSource")
        if isinstance(pas, str) and pas.strip():
            out["progress_at_source"] = pas.strip()
    except Exception:
        pass
    return out

def _alias_keys(it: Any) -> set[str]:
    if not isinstance(it, Mapping):
        return set()
    show_ids = it.get("show_ids")
    field = "show_ids" if _match_type(it) in ("episode", "season") and isinstance(show_ids, Mapping) and show_ids else "ids"
    ids = it.get(field)
    if not isinstance(ids, Mapping):
        return set()
    base = {k: it[k] for k in ("season", "episode") if k in it} | {"type": _match_type(it)}
    keys = {(str(k).lower(), _ck({**base, field: {k: v}})) for k, v in ids.items() if v}
    return {typed for namespace, key in keys if key.startswith(f"{namespace}:") for typed in _kind_keys(key, it)}


def _kind_keys(key: Any, it: Any) -> set[str]:
    text = str(key)
    if "#" in text or not isinstance(it, Mapping):
        return {text}
    return {f"{text}{suffix}" for suffix in _kind_suffixes(text.partition(":")[0], _match_type(it))}


def _renamed_keys(prev: Mapping[str, Any], cur: Mapping[str, Any], keys: set[str]) -> set[str]:
    if not keys:
        return set()
    aliases: set[str] = set()
    for key, it in (cur or {}).items():
        aliases |= _kind_keys(key, it) | _alias_keys(it)
    return {k for k in keys if (_kind_keys(k, (prev or {}).get(k)) | _alias_keys((prev or {}).get(k))) & aliases}


def _confirmed(res: dict) -> int:
    return int((res or {}).get("confirmed", (res or {}).get("count", 0)) or 0)

@with_anime_kinds
def _two_way_sync(  # pyright: ignore[reportGeneralTypeIssues]
    ctx,
    a: str,
    b: str,
    *,
    feature: str,
    fcfg: Mapping[str, Any],
    health_map: Mapping[str, Any],
    include_observed_override: bool | None = None,
) -> dict[str, Any]:
    import time as _t

    cfg, emit, info, dbg = ctx.config, ctx.emit, ctx.emit_info, ctx.dbg
    history_tolerance = history_timestamp_tolerance_seconds(cfg)
    src_inst = normalize_instance_id(os.getenv("CW_PAIR_SRC_INSTANCE"))
    dst_inst = normalize_instance_id(os.getenv("CW_PAIR_DST_INSTANCE"))
    sync_cfg = (cfg.get("sync") or {})
    provs = ctx.providers
    a = str(a).upper()
    b = str(b).upper()
    a_choice = f"{a}#{src_inst}" if a == b else a
    b_choice = f"{b}#{dst_inst}" if a == b else b

    aops = provs.get(a)
    bops = provs.get(b)
    anime_pair_opts = _anime_pair_feature_options(cfg, fcfg, feature, a, b, anime_only_default=(a == "ANILIST" or b == "ANILIST"))
    provider_cfg = _anime_config_with_pair_feature_options(cfg, anime_pair_opts)
    provider_cfg = _config_with_pair_libraries(provider_cfg, fcfg, feature, (a, b))
    if not aops or not bops:
        info(f"[!] Missing provider ops for {a}<->{b}")
        return {"ok": False, "adds_to_A": 0, "adds_to_B": 0, "rem_from_A": 0, "rem_from_B": 0}

    flags = _resolve_flags(fcfg, sync_cfg)
    allow_adds = flags["allow_adds"]
    allow_removals = flags["allow_removals"]

    include_observed_cfg = bool(sync_cfg.get("include_observed_deletes", True))
    base_obs = include_observed_cfg if include_observed_override is None else bool(include_observed_override)
    include_obs_A = bool(base_obs)
    include_obs_B = bool(base_obs)
    drop_guard = bool(sync_cfg.get("drop_guard", False))
    allow_mass_delete = bool(sync_cfg.get("allow_mass_delete", True))
    verify_after_write = bool(sync_cfg.get("verify_after_write", False))
    dry_run_flag = bool(ctx.dry_run or sync_cfg.get("dry_run", False))

    Ha = health_map.get(f"{a}#{src_inst}") or health_map.get(a) or {}
    Hb = health_map.get(f"{b}#{dst_inst}") or health_map.get(b) or {}
    sa = _health_status(Ha)
    sb = _health_status(Hb)
    a_down = (sa == "down")
    b_down = (sb == "down")
    a_auth_fail = (sa == "auth_failed")
    b_auth_fail = (sb == "auth_failed")

    if a_auth_fail or b_auth_fail:
        emit("pair:skip", a=a, b=b, feature=feature, reason="auth_failed", a_status=sa, b_status=sb)
        return {"ok": False, "adds_to_A": 0, "adds_to_B": 0, "rem_from_A": 0, "rem_from_B": 0}

    if a_down or b_down:
        include_obs_A = False
        include_obs_B = False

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
        capA = _cap_obsdel(aops)
        capB = _cap_obsdel(bops)
        if (capA is False) or (capB is False):
            emit("debug", msg="observed.deletions.partial",
                 feature=feature, a=a, b=b, a_enabled=include_obs_A, b_enabled=include_obs_B,
                 reason="provider_capability")
    except Exception:
        pass

    if (not _supports_feature(aops, feature)) or (not _supports_feature(bops, feature)) \
       or (not _health_feature_ok(Ha, feature)) or (not _health_feature_ok(Hb, feature)):
        emit("feature:unsupported", a=a, b=b, feature=feature,
             a_supported=_supports_feature(aops, feature) and _health_feature_ok(Ha, feature),
             b_supported=_supports_feature(bops, feature) and _health_feature_ok(Hb, feature))
        return {"ok": True, "adds_to_A": 0, "adds_to_B": 0, "rem_from_A": 0, "rem_from_B": 0}

    history_rewatch_requested = history_rewatches_requested(feature, fcfg)
    history_event_mode = history_rewatch_pair_enabled(feature, fcfg, a, aops, b, bops, bidirectional=True)
    if history_event_mode:
        provider_cfg = config_with_history_rewatches(provider_cfg, True)
    elif history_rewatch_requested:
        provider_cfg = config_with_history_rewatches(provider_cfg, False)
        emit("debug", msg="history.rewatches.disabled", a=a, b=b, reason="provider_capability")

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

    a_cfg = pair_endpoint_config(provider_cfg, a, src_inst)
    b_cfg = pair_endpoint_config(provider_cfg, b, dst_inst)
    a_copies = history_copies_requested(feature, fcfg, a) and not history_event_mode
    b_copies = history_copies_requested(feature, fcfg, b) and not history_event_mode
    if a_copies:
        a_cfg = config_with_history_copies(a_cfg)
    if b_copies:
        b_cfg = config_with_history_copies(b_cfg)
    reads_cloud_history =feature == "history" and any(provider == "PLEX" and ((view.get("plex") or {}).get("history") or {}).get("read_cloud_history") is True for provider, view in ((a, a_cfg), (b, b_cfg)))
    if reads_cloud_history:
        allow_removals = False
    emit("two:start", a=a, b=b, feature=feature, removals=allow_removals)
    if reads_cloud_history:
        emit("history:cloud_read", feature=feature, provider="PLEX", reason="Plex cloud history reads enabled; History removals are disabled for this pair.")
    pair_providers = {a: aops, b: bops}

    if str(a).strip().upper() == "SIMKL" and str(b).strip().upper() != "SIMKL":
        build_order = [b, a]
        prep_after, prep_ops = b, aops
    else:
        build_order = [a, b]
        prep_after, prep_ops = a, bops

    def _on_snapshot(name: str, idx: Mapping[str, Any]) -> None:
        if name != prep_after:
            return
        prepare_source_snapshot(prep_ops, config=b_cfg if prep_ops is bops else a_cfg, feature=feature, items=idx, dbg=dbg)

    if a == b:
        A_cur = build_snapshots_for_feature(
            feature=feature, config=a_cfg, providers={a: aops},
            snap_cache=ctx.snap_cache, snap_ttl_sec=ctx.snap_ttl_sec,
            dbg=dbg, emit_info=info, on_snapshot=_on_snapshot,
        )
        A_cur = require_snapshot(A_cur, a, feature)
        B_cur = build_snapshots_for_feature(
            feature=feature, config=b_cfg, providers={b: bops},
            snap_cache=ctx.snap_cache, snap_ttl_sec=ctx.snap_ttl_sec,
            dbg=dbg, emit_info=info,
        )
        B_cur = require_snapshot(B_cur, b, feature)
    elif a_copies or b_copies:
        built: dict[str, Any] = {}
        for name in build_order:
            built[name] = require_snapshot(build_snapshots_for_feature(
                feature=feature, config=a_cfg if name == a else b_cfg, providers={name: pair_providers[name]},
                snap_cache=ctx.snap_cache, snap_ttl_sec=ctx.snap_ttl_sec,
                dbg=dbg, emit_info=info, on_snapshot=_on_snapshot,
            ), name, feature)
        A_cur, B_cur = built[a], built[b]
    else:
        snaps = build_snapshots_for_feature(
            feature=feature, config=provider_cfg, providers=pair_providers,
            snap_cache=ctx.snap_cache, snap_ttl_sec=ctx.snap_ttl_sec,
            dbg=dbg, emit_info=info,
            build_order=build_order, on_snapshot=_on_snapshot,
        )
        A_cur = require_snapshot(snaps, a, feature)
        B_cur = require_snapshot(snaps, b, feature)
    A_cur, gaps_A = take_copy_gaps(A_cur) if a_copies else (A_cur, {})
    B_cur, gaps_B = take_copy_gaps(B_cur) if b_copies else (B_cur, {})

    emit_cloud_history_read(emit, a, feature, a_cfg, A_cur)
    emit_cloud_history_read(emit, b, feature, b_cfg, B_cur)
    cancelled = bool(cancel_requested())


    prev_state = load_feature_state(ctx.state_store, feature)

    manual_adds_A, manual_blocks_A = _manual_policy(prev_state, a, feature, src_inst)
    manual_adds_B, manual_blocks_B = _manual_policy(prev_state, b, feature, dst_inst)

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

    prevA = _prev_items(prev_provs, a, src_inst, feature)
    prevB = _prev_items(prev_provs, b, dst_inst, feature)
    A_cur, B_cur = split_merged_rows((A_cur, B_cur), prevA, prevB, manual_adds_A, manual_adds_B)

    prev_cp_A = prev_checkpoint(prev_state, a, feature, src_inst)
    prev_cp_B = prev_checkpoint(prev_state, b, feature, dst_inst)
    now_cp_A = module_checkpoint(aops, a_cfg, feature)
    now_cp_B = module_checkpoint(bops, b_cfg, feature)

    if drop_guard:
        A_eff_guard, A_suspect, A_reason = coerce_suspect_snapshot(
            config=a_cfg,
            provider=a, ops=aops, prev_idx=prevA, cur_idx=A_cur, feature=feature,
            suspect_min_prev=int((cfg.get("runtime") or {}).get("suspect_min_prev", 20)),
            suspect_shrink_ratio=float((cfg.get("runtime") or {}).get("suspect_shrink_ratio", 0.10)),
            emit=emit, emit_info=info, prev_cp=prev_cp_A, now_cp=now_cp_A, instance=src_inst,
        )
        if A_suspect:
            dbg("snapshot.guard", provider=a, feature=feature, reason=A_reason)
        B_eff_guard, B_suspect, B_reason = coerce_suspect_snapshot(
            config=b_cfg,
            provider=b, ops=bops, prev_idx=prevB, cur_idx=B_cur, feature=feature,
            suspect_min_prev=int((cfg.get("runtime") or {}).get("suspect_min_prev", 20)),
            suspect_shrink_ratio=float((cfg.get("runtime") or {}).get("suspect_shrink_ratio", 0.10)),
            emit=emit, emit_info=info, prev_cp=prev_cp_B, now_cp=now_cp_B, instance=dst_inst,
        )
        if B_suspect:
            dbg("snapshot.guard", provider=b, feature=feature, reason=B_reason)
    else:
        emit("drop_guard:skipped", a=a, b=b, feature=feature)
        A_eff_guard, A_suspect = dict(A_cur), False
        B_eff_guard, B_suspect = dict(B_cur), False

    a_sem = _index_semantics(aops, feature, cfg=a_cfg, provider=a)
    b_sem = _index_semantics(bops, feature, cfg=b_cfg, provider=b)

    A_eff = (dict(prevA) | dict(A_cur)) if a_sem == "delta" else dict(A_eff_guard)
    B_eff = (dict(prevB) | dict(B_cur)) if b_sem == "delta" else dict(B_eff_guard)

    libs_A = _effective_library_whitelist(a_cfg, a, feature, fcfg)
    libs_B = _effective_library_whitelist(b_cfg, b, feature, fcfg)

    allow_unknown_A = (str(a).upper() == "PLEX" and feature == "history") or str(a).upper() == "KODI"
    allow_unknown_B = (str(b).upper() == "PLEX" and feature == "history") or str(b).upper() == "KODI"
    allow_unknown_prev_A = allow_unknown_A or feature == "collection"
    allow_unknown_prev_B = allow_unknown_B or feature == "collection"
    allow_unknown_eff_A = allow_unknown_A or feature == "collection"
    allow_unknown_eff_B = allow_unknown_B or feature == "collection"

    keep_library_A = bool(libs_A) and not allow_unknown_prev_A
    keep_library_B = bool(libs_B) and not allow_unknown_prev_B

    if libs_A:
        prevA = _filter_index_by_libraries(prevA, libs_A, allow_unknown=allow_unknown_prev_A)
        A_read = A_cur
        A_cur = _filter_index_by_libraries(A_cur, libs_A, allow_unknown=allow_unknown_A)
        if keep_library_A:
            prevA = library_baseline(prevA, A_read, A_cur, provider=a, cfg=a_cfg, feature=feature, emit=emit)
        A_eff = _filter_index_by_libraries(A_eff, libs_A, allow_unknown=allow_unknown_eff_A)

    if libs_B:
        prevB = _filter_index_by_libraries(prevB, libs_B, allow_unknown=allow_unknown_prev_B)
        B_read = B_cur
        B_cur = _filter_index_by_libraries(B_cur, libs_B, allow_unknown=allow_unknown_B)
        if keep_library_B:
            prevB = library_baseline(prevB, B_read, B_cur, provider=b, cfg=b_cfg, feature=feature, emit=emit)
        B_eff = _filter_index_by_libraries(B_eff, libs_B, allow_unknown=allow_unknown_eff_B)

    if feature == "collection":
        prevA = _media_filter(prevA, fcfg)
        A_cur = _media_filter(A_cur, fcfg)
        A_eff = _media_filter(A_eff, fcfg)
        prevB = _media_filter(prevB, fcfg)
        B_cur = _media_filter(B_cur, fcfg)
        B_eff = _media_filter(B_eff, fcfg)

    specials_keep_A: dict[str, Any] = {}
    specials_keep_B: dict[str, Any] = {}
    if specials_excluded(feature, fcfg):
        prevA, _ = filter_specials_index(prevA)
        A_cur, specials_cur_A = filter_specials_index(A_cur)
        A_eff, specials_keep_A = filter_specials_index(A_eff)
        prevB, _ = filter_specials_index(prevB)
        B_cur, specials_cur_B = filter_specials_index(B_cur)
        B_eff, specials_keep_B = filter_specials_index(B_eff)
        if specials_cur_A or specials_cur_B:
            emit("debug", msg="specials.filtered", feature=feature, a=a, b=b, side_a=len(specials_cur_A), side_b=len(specials_cur_B))

    dropped_A: set[str] = set()
    dropped_B: set[str] = set()
    a_tags_dropped = reads_dropped(aops) and tags_dropped(bops) and provider_dropped_mode(a_cfg, a, feature) == "tag"
    b_tags_dropped = reads_dropped(bops) and tags_dropped(aops) and provider_dropped_mode(b_cfg, b, feature) == "tag"
    tag_tokens_A: set[str] = _load_provider_dropped_tokens(aops, a_cfg) if a_tags_dropped else set()
    tag_tokens_B: set[str] = _load_provider_dropped_tokens(bops, b_cfg) if b_tags_dropped else set()
    if not a_tags_dropped and reads_dropped(aops) and _provider_ignore_dropped_enabled(a_cfg, a, feature):
        dropped_A = _load_provider_dropped_tokens(aops, a_cfg)
        if dropped_A:
            prevA, prev_filtered_A = _filter_index_for_dropped_shows(prevA, dropped_A)
            A_cur, cur_filtered_A = _filter_index_for_dropped_shows(A_cur, dropped_A)
            A_eff, eff_filtered_A = _filter_index_for_dropped_shows(A_eff, dropped_A)
            if prev_filtered_A or cur_filtered_A or eff_filtered_A:
                emit("debug", msg="provider.dropped.filtered", provider=a, feature=feature, scope="side_a", prev=prev_filtered_A, current=cur_filtered_A, effective=eff_filtered_A)
    if not b_tags_dropped and reads_dropped(bops) and _provider_ignore_dropped_enabled(b_cfg, b, feature):
        dropped_B = _load_provider_dropped_tokens(bops, b_cfg)
        if dropped_B:
            prevB, prev_filtered_B = _filter_index_for_dropped_shows(prevB, dropped_B)
            B_cur, cur_filtered_B = _filter_index_for_dropped_shows(B_cur, dropped_B)
            B_eff, eff_filtered_B = _filter_index_for_dropped_shows(B_eff, dropped_B)
            if prev_filtered_B or cur_filtered_B or eff_filtered_B:
                emit("debug", msg="provider.dropped.filtered", provider=b, feature=feature, scope="side_b", prev=prev_filtered_B, current=cur_filtered_B, effective=eff_filtered_B)

    reset_plan = load_reset_plan(feature, fcfg, [(a, aops, a_cfg), (b, bops, b_cfg)],
                                 event_mode=history_event_mode, one_way=False, emit=emit)
    if reset_plan:
        (prevA, A_cur, A_eff), (prevB, B_cur, B_eff) = reset_plan.view_pair(
            (prevA, A_cur, A_eff), (prevB, B_cur, B_eff), emit=emit,
            aliases=_build_history_coordinate_aliases(cfg, feature, (A_eff, B_eff)))
        if reset_plan.trakt_side == 0:
            manual_adds_A, manual_adds_B = reset_plan.trakt_manual(manual_adds_A), reset_plan.server_manual(manual_adds_B)
        else:
            manual_adds_A, manual_adds_B = reset_plan.server_manual(manual_adds_A), reset_plan.trakt_manual(manual_adds_B)
    reset_ops, reset_cfg, reset_src_inst, reset_dst_inst, reset_down = (
        (bops, b_cfg, src_inst, dst_inst, b_down) if not reset_plan or reset_plan.server_side == 1
        else (aops, a_cfg, dst_inst, src_inst, a_down))

    if feature == "history" and cfg.get("_cw_path_matching") and not history_event_mode:
        A_eff, B_eff = without_placeholders(A_eff, prevB, B_eff), without_placeholders(B_eff, prevA, A_eff)

    # Keep rich metadata when the provider index is presence-only.
    A_eff = _enrich_index_payload(A_eff, prevA, feature)
    B_eff = _enrich_index_payload(B_eff, prevB, feature)

    if bool(anime_pair_opts.get("use_anime_mapping", False)):
        a_before = len(A_eff)
        b_before = len(B_eff)
        a_stats: dict[str, int] = {}
        b_stats: dict[str, int] = {}
        A_eff = _anime_enrich_index_for_pair(A_eff, provider_cfg, a, b, stats=a_stats)
        B_eff = _anime_enrich_index_for_pair(B_eff, provider_cfg, a, b, stats=b_stats)
        if a_stats:
            dbg("anime_mapping.enrich", feature=feature, side=a, **a_stats)
        if b_stats:
            dbg("anime_mapping.enrich", feature=feature, side=b, **b_stats)
        if len(A_eff) != a_before or len(B_eff) != b_before:
            dbg("anime_mapping.rekeyed", feature=feature, a=a, b=b, a_items=len(A_eff), b_items=len(B_eff))
        if feature in ("history", "ratings", "progress"):
            A_eff = _comparison_view(aops, a_cfg, feature, A_eff, side=a, dbg=dbg)
            B_eff = _comparison_view(bops, b_cfg, feature, B_eff, side=b, dbg=dbg)

    def _reads_cloud_history(provider: str, view: Mapping[str, Any]) -> bool:
        return feature == "history" and provider == "PLEX" and ((view.get("plex") or {}).get("history") or {}).get("read_cloud_history") is True

    A_server_history: dict[str, Any] = {}
    B_server_history: dict[str, Any] = {}
    A_cloud_history: dict[str, Any] = {}
    B_cloud_history: dict[str, Any] = {}
    if _reads_cloud_history(a, a_cfg):
        A_server_history = {k: v for k, v in A_eff.items() if not v.get("_plex_cloud_history")}
        A_cloud_history = {k: v for k, v in A_eff.items() if v.get("_plex_cloud_history") is True}
    if _reads_cloud_history(b, b_cfg):
        B_server_history = {k: v for k, v in B_eff.items() if not v.get("_plex_cloud_history")}
        B_cloud_history = {k: v for k, v in B_eff.items() if v.get("_plex_cloud_history") is True}
    A_libraries = library_ids_by_key(A_eff) if keep_library_A else None
    B_libraries = library_ids_by_key(B_eff) if keep_library_B else None
    if feature == "history":
        filtered: dict[tuple[int, str], tuple[Mapping[str, Any], dict[str, Any]]] = {}
        same_A: dict[str, dict[str, Any]] = {}
        same_B: dict[str, dict[str, Any]] = {}
        prevA = filter_history_events(prevA, event_mode=history_event_mode, reuse=True)
        prevB = filter_history_events(prevB, event_mode=history_event_mode, reuse=True)
        A_cur = filter_history_events(A_cur, event_mode=history_event_mode, shared=filtered, canon=same_A, like=prevA)
        B_cur = filter_history_events(B_cur, event_mode=history_event_mode, shared=filtered, canon=same_B, like=prevB)
        A_eff = filter_history_events(A_eff, event_mode=history_event_mode, shared=filtered, canon=same_A, like=prevA)
        B_eff = filter_history_events(B_eff, event_mode=history_event_mode, shared=filtered, canon=same_B, like=prevB)
        filtered.clear()
        same_A.clear()
        same_B.clear()
        if not history_event_mode:
            A_cur = collapse_history_latest(A_cur)
            B_cur = collapse_history_latest(B_cur)
            prevA = collapse_history_latest(prevA)
            prevB = collapse_history_latest(prevB)
            A_eff = collapse_history_latest(A_eff)
            B_eff = collapse_history_latest(B_eff)
        for loaded in loaded_baselines:
            loaded["items"] = {}
    loaded_baselines.clear()

    end_A, end_B = (a, src_inst), (b, dst_inst)
    ignored = IgnoredRun(ctx, feature, (end_A, end_B))
    sides_ready = not (a_down or b_down or A_suspect or B_suspect)
    groups = HistoryGroups(ctx, feature, [(a, src_inst), (b, dst_inst)], [A_eff, B_eff], reverse=True, ignored=ignored.rules,
                           fcfg=fcfg, blocks=[manual_blocks_A, manual_blocks_B],
                           blocked="Grouped rewatches are not supported. Disable History rewatches for this pair." if history_event_mode else
                           "A provider is unavailable or its snapshot is incomplete." if a_down or b_down or A_suspect or B_suspect else "")
    A_eff, B_eff = groups.strip(0, A_eff), groups.strip(1, B_eff)
    A_cur, B_cur = groups.strip(0, A_cur), groups.strip(1, B_cur)
    prevA, prevB = groups.strip(0, prevA), groups.strip(1, prevB)
    note_identity_conflicts(ctx, feature, [A_eff, B_eff], [manual_adds_A, manual_adds_B], [manual_blocks_A, manual_blocks_B],
                            announce=not dry_run_flag, ignored=ignored.rules)

    learn_anime_kinds(A_eff, B_eff, prevA, prevB, manual_adds_A, manual_adds_B)
    review = getattr(ctx, "interactive", None)
    now = review.planned_at if review is not None else int(_t.time())
    tomb_ttl_days = int((cfg.get("sync") or {}).get("tombstone_ttl_days", 30))
    tomb_ttl_secs = max(1, tomb_ttl_days) * 24 * 3600
    pair_key = str(getattr(ctx.state_store, "pair_scope", None) or "-".join(sorted([a, b]))).upper()
    tomb_map = keys_for_feature(ctx.state_store, feature, pair=pair_key, ttl_seconds=tomb_ttl_secs, now=now) or {}
    if ignored.released and sides_ready:
        prevA, prevB = ignored.start_fresh(prevA, A_cur, A_eff), ignored.start_fresh(prevB, B_cur, B_eff)
        tomb_map = {token: at for token, at in tomb_map.items() if token not in ignored.tokens}
    tomb = set(tomb_map)

    if feature in ("history", "ratings", "progress") and not history_event_mode:
        path_mode = bool(cfg.get("_cw_path_matching"))
        prevA = without_replaced_paths(prevA, A_cur, path_mode)
        prevB = without_replaced_paths(prevB, B_cur, path_mode)

    bootstrap = (not prevA) and (not prevB) and not tomb
    obsA: set[str] = set()
    obsB: set[str] = set()
    observed_tombstones: dict[str, int] = {}
    released_tombstones: set[str] = set(ignored.tokens)
    completed_candidates: list[Any] = [
        *A_eff.values(), *B_eff.values(), *(manual_adds_A or {}).values(), *(manual_adds_B or {}).values(),
    ] if feature == "progress" else []
    completed_found: list[CompletedWatches] = []

    def load_finished() -> CompletedWatches:
        if not completed_found:
            completed_found.append(load_completed(getattr(ctx.state_store, "base_path", None), ((a, src_inst), (b, dst_inst)),
                                                  completed_candidates, emit=emit, review=getattr(ctx, "interactive", None)))
        return completed_found[0]

    if not bootstrap:
        if include_obs_A and not A_suspect:
            obsA = {k for k in prevA.keys() if k not in (A_cur or {})}
        if include_obs_B and not B_suspect:
            obsB = {k for k in prevB.keys() if k not in (B_cur or {})}
        if feature == "progress":
            if single_resume_per_show(aops):
                obsA -= resume_moved_keys(prevA, obsA, A_cur)
            if single_resume_per_show(bops):
                obsB -= resume_moved_keys(prevB, obsB, B_cur)
        if not (feature == "history" and history_event_mode):
            obsA -= _renamed_keys(prevA, A_cur, obsA)
            obsB -= _renamed_keys(prevB, B_cur, obsB)
        if feature == "progress":
            completed_candidates.extend([*(prevA[k] for k in obsA), *(prevB[k] for k in obsB)])
            replayed, replayed_tombstones = new_plays_after_finish(
                ((obsA, prevA, A_eff, prevB, B_eff), (obsB, prevB, B_eff, prevA, A_eff)), tomb_map, load_finished)
            obsA -= replayed[0]
            obsB -= replayed[1]
            released_tombstones |= replayed_tombstones
            if replayed_tombstones & tomb:
                tomb -= replayed_tombstones
                tomb_map = {tok: at for tok, at in tomb_map.items() if tok in tomb}
                if review is None and not dry_run_flag:
                    stored = ctx.state_store.load_tomb() or {}
                    marks = {f"{feature}:{pair_key}|{tok}" for tok in replayed_tombstones}
                    stored["keys"] = {mark: at for mark, at in (stored.get("keys") or {}).items() if mark not in marks}
                    ctx.state_store.save_tomb(stored)
        newly = (obsA | obsB) - tomb
        if ignored.rules:
            newly = {key for key in newly if ignored.rules.rule_for(prevA.get(key) or prevB.get(key)) is None}

        if newly:
            def _tokens_for_ck(ck: str) -> set[str]:
                toks = {ck}
                if feature == "history" and history_event_mode:
                    return toks
                it = (prevA.get(ck) or prevB.get(ck) or {})
                return media_tombstone_tokens(it, ck)

            write_tokens: set[str] = set()
            for ck in set(newly):
                write_tokens |= _tokens_for_ck(ck)

            observed_tombstones = dict.fromkeys(write_tokens, now)
            if review is None:
                t = ctx.state_store.load_tomb() or {}
                ks = t.setdefault("keys", {})
                for tok in write_tokens:
                    ks.setdefault(f"{feature}:{pair_key}|{tok}", now)
                ctx.state_store.save_tomb(t)

        emit("debug", msg="observed.deletions", a=len(obsA), b=len(obsB), tomb=len(tomb),
             suppressed_on_A=bool(A_suspect), suppressed_on_B=bool(B_suspect))
    elif not (include_obs_A or include_obs_B):
        emit("debug", msg="observed.deletions.disabled", feature=feature, pair=pair_key)

    shrinkA = {k for k in prevA.keys() if k not in (A_cur or {})}
    shrinkB = {k for k in prevB.keys() if k not in (B_cur or {})}

    for k in list(obsA):
        A_eff.pop(k, None)
    for k in list(obsB):
        B_eff.pop(k, None)

    if manual_adds_A:
        A_eff = _merge_manual_adds(A_eff, manual_adds_A)
    if manual_adds_B:
        B_eff = _merge_manual_adds(B_eff, manual_adds_B)

    path_aliases = PathAliases((dict(prevA) | A_eff, dict(prevB) | B_eff), bool(cfg.get("_cw_path_matching")) and not history_event_mode)
    path_native_keys_B: dict[str, str] = {}
    if cfg.get("_cw_path_matching") and not history_event_mode:
        native_keys = {id(item): key for key, item in B_eff.items()}
        B_eff = rekey_by_path(B_eff, A_eff)
        path_native_keys_B = {key: native_keys[id(item)] for key, item in B_eff.items() if key != native_keys[id(item)]}
    coord_aliases = _build_history_coordinate_aliases(cfg, feature, (A_eff, B_eff))
    if coord_aliases.enabled:
        dbg("anime_mapping.history_coords", feature=feature, a=a, b=b, **coord_aliases.stats())

    def _typed_tokens(it: Mapping[str, Any]) -> set[str]:
        typ = _match_type(it)
        show_ids_raw = it.get("show_ids") if isinstance(it.get("show_ids"), Mapping) else {}
        ids_raw = it.get("ids") if isinstance(it.get("ids"), Mapping) else {}
        show_ids = dict(show_ids_raw or {})
        ids = dict(ids_raw or {})
        coord_ids: Mapping[str, Any] = (_limited_fragment_ids(coord_aliases, it, show_ids) if show_ids else ids) if typ in ("episode", "season") else ids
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
            if s >= 0 and e > 0:
                frag = f"#s{s:02d}e{e:02d}"
                for k, v in coord_ids.items():
                    if v is None or str(v) == "":
                        continue
                    toks.add(f"{str(k).lower()}:{str(v).lower()}{frag}")

        elif typ == "season":
            try:
                season_raw = it.get("season") if it.get("season") is not None else it.get("season_number")
                s = int(season_raw) if season_raw is not None else -1
            except Exception:
                s = -1
            if s >= 0:
                frag = f"#season:{s}"
                for k, v in coord_ids.items():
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

    def _event_key(it: Mapping[str, Any]) -> str:
        return str(it.get("_cw_event_key") or _sync_key(it))

    def _deleted_on_peer(missing: Iterable[Mapping[str, Any]], prev_self: Mapping[str, Any], prev_peer: Mapping[str, Any], gone: set[str]) -> dict[str, str]:
        if not gone:
            return {}
        keys = {key for it in missing if (key := _event_key(it)) in prev_self and key not in gone}
        if not keys:
            return {}
        matches = _history_event_index(prev_peer).match(prev_self)
        return {key: matches[key] for key in keys if matches.get(key) in gone}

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
        """Find a matching row in idx for it using canonical key or token overlap."""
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

    def _find_key_in_idx(idx: dict[str, Any], alias: dict[str, str], it: Mapping[str, Any]) -> str | None:
        ck = _ck(it)
        if ck and ck in idx:
            return ck
        for tok in _match_order(_typed_tokens(it), _match_type(it)):
            dk = alias.get(tok)
            if dk and dk in idx:
                return dk
        if feature == "history" and str(it.get("type") or "").strip().lower() == "show":
            target = _show_level_tokens(it)
            if target:
                for dk, v in (idx or {}).items():
                    if isinstance(v, Mapping) and (target & _show_level_tokens(v)):
                        return str(dk)
        return None

    def _tokens(it: Mapping[str, Any]) -> set[str]:
        toks: set[str] = set()
        try:
            if feature == "history" and history_event_mode:
                ck_event = _sync_key(it)
                return {ck_event} if ck_event else set()
            ck = _sync_key(it)
            if ck:
                toks.add(ck)
            toks |= _typed_tokens(it)
            toks |= media_tombstone_tokens(it)
        except Exception:
            pass
        return toks

    def _item_tomb_ts(it: Mapping[str, Any]) -> int | None:
        hit_ts: int | None = None
        try:
            tokens = _tokens(it)
            ck = _ck(it)
            if ck.endswith("#show"):
                tokens.add(ck.removesuffix("#show"))
            tokens -= other_kind_tokens(it, tomb_map)
            for tok in tokens:
                ts = tomb_map.get(tok)
                if ts is None:
                    continue
                ts_i = int(ts)
                hit_ts = ts_i if hit_ts is None else max(hit_ts, ts_i)
        except Exception:
            return None
        return hit_ts

    def _history_ts(it: Mapping[str, Any]) -> int | None:
        if str(feature or "").lower() != "history":
            return None
        for field in ("watched_at", "last_watched_at"):
            raw = it.get(field)
            if raw is None or raw == "":
                continue
            try:
                dt = _dt.datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                return int(dt.timestamp())
            except Exception:
                continue
        return None

    def _tomb_blocks_remove(
        it: Mapping[str, Any],
        *,
        prev_self: Mapping[str, Any] | None = None,
        prev_self_alias: Mapping[str, str] | None = None,
    ) -> bool:
        ts_tomb = _item_tomb_ts(it)
        if ts_tomb is None:
            return False
        try:
            if prev_self is not None and prev_self_alias is not None and not _prev_had(prev_self, prev_self_alias, it):
                return False
        except Exception:
            pass
        ts_hist = _history_ts(it)
        if ts_hist is not None and int(ts_hist) >= int(ts_tomb):
            return False
        return True

    A_alias = _alias_index(A_eff)
    B_alias = _alias_index(B_eff)
    prevA_alias = _alias_index(prevA)
    prevB_alias = _alias_index(prevB)

    tombX = set(tomb)
    try:
        for _tok in list(tomb):
            _ckA = A_alias.get(_tok)
            if _ckA:
                tombX.add(_ckA)
            _ckB = B_alias.get(_tok)
            if _ckB:
                tombX.add(_ckB)
            _ckPA = prevA_alias.get(_tok)
            if _ckPA:
                tombX.add(_ckPA)
            _ckPB = prevB_alias.get(_tok)
            if _ckPB:
                tombX.add(_ckPB)
    except Exception:
        tombX = set(tomb)

    def _prev_had(prev_idx: Mapping[str, Any], prev_alias: Mapping[str, str], it: Mapping[str, Any]) -> bool:
        if feature == "history" and history_event_mode:
            return bool(_find_history_event_in_idx(prev_idx, it))
        ck = _ck(it)
        if ck in prev_idx:
            return True
        try:
            for tok in _typed_tokens(it):
                if tok in prev_alias:
                    return True
        except Exception:
            pass
        return False

    def _observed_tokens(prev_idx: Mapping[str, Any], observed: set[str]) -> set[str]:
        out: set[str] = set()
        if not observed:
            return out
        for ck in observed:
            row = prev_idx.get(ck)
            if not isinstance(row, Mapping):
                continue
            out.add(str(ck))
            try:
                out |= _tokens(row)
            except Exception:
                pass
        return out

    obsA_tokens = _observed_tokens(prevA, obsA)
    obsB_tokens = _observed_tokens(prevB, obsB)

    def _deleted_on_A(it: Mapping[str, Any]) -> bool:
        ck = _sync_key(it)
        if feature == "history" and history_event_mode:
            return bool(ck and ck in obsA)
        if ck in obsA:
            return True
        try:
            return bool((_tokens(it) & obsA_tokens) - other_kind_tokens(it, obsA_tokens))
        except Exception:
            return False

    def _deleted_on_B(it: Mapping[str, Any]) -> bool:
        ck = _sync_key(it)
        if feature == "history" and history_event_mode:
            return bool(ck and ck in obsB)
        if ck in obsB:
            return True
        try:
            return bool((_tokens(it) & obsB_tokens) - other_kind_tokens(it, obsB_tokens))
        except Exception:
            return False

    add_to_A: list[dict[str, Any]] = []
    add_to_B: list[dict[str, Any]] = []
    deleted_on_A: dict[str, str] = {}
    deleted_on_B: dict[str, str] = {}
    matched_history_to_A: set[str] = set()
    matched_history_to_B: set[str] = set()
    upd_to_A: list[dict[str, Any]] = []
    upd_to_B: list[dict[str, Any]] = []
    rem_from_A: list[dict[str, Any]] = []
    rem_from_B: list[dict[str, Any]] = []
    unresolved_A: set[str] = set()
    unresolved_B: set[str] = set()
    retry_scope: tuple[dict[str, Any], dict[str, str], dict[str, Any], dict[str, str]] | None = None

    if feature == "ratings":
        ratings_step = max(ratings_step_for(aops), ratings_step_for(bops))
        ratings_zero = ratings_zero_for(aops) and ratings_zero_for(bops)
        a_types, b_types = declared_types_for(aops, "ratings"), declared_types_for(bops, "ratings")
        both_types = a_types & b_types if a_types is not None and b_types is not None else (a_types if a_types is not None else b_types)
        A_f = _rate_filter(A_eff, fcfg, both_types)
        B_f = _rate_filter(B_eff, fcfg, both_types)

        B_alias_tmp = _alias_index(B_f)
        A_alias_tmp = _alias_index(A_f)
        retry_scope = (A_f, A_alias_tmp, B_f, B_alias_tmp)

        def _rated_epoch(it: Mapping[str, Any]) -> int | None:
            from datetime import datetime
            for key in ("rated_at", "ratedAt", "user_rated_at", "userRatedAt"):
                v = it.get(key)
                if isinstance(v, str) and v.strip():
                    try:
                        return int(datetime.fromisoformat(v.strip().replace("Z", "+00:00")).timestamp())
                    except Exception:
                        return None
            return None

        bi = sync_cfg.get("bidirectional") or {}
        sot = (bi.get("source_of_truth") or bi.get("sourceOfTruth") or "").strip().upper()
        prefer = next((choice for choice in (a_choice, b_choice) if choice.upper() == sot), a_choice)

        addA: list[dict[str, Any]] = []
        addB: list[dict[str, Any]] = []
        remA: list[dict[str, Any]] = []
        remB: list[dict[str, Any]] = []
        matched_B: set[str] = set()
        matched_A: set[str] = set()

        for ak, av in (A_f or {}).items():
            if not isinstance(av, Mapping):
                continue
            bk = _find_key_in_idx(B_f, B_alias_tmp, av)
            bv = (B_f.get(bk) if bk else None)
            if isinstance(bv, Mapping):
                matched_A.add(str(ak))
                matched_B.add(str(bk))

                ra = _pick_rating_quantized(av, ratings_step, allow_zero=ratings_zero)
                rb = _pick_rating_quantized(bv, ratings_step, allow_zero=ratings_zero)
                if ra is None and rb is None:
                    continue
                if ra is None:
                    if allow_removals and _deleted_on_A(bv):
                        remB.append(_minimal(bv))
                    continue
                if rb is None:
                    if allow_removals and _deleted_on_B(av):
                        remA.append(_minimal(av))
                    else:
                        addB.append(_minimal_keep_rating(av, ratings_step, allow_zero=ratings_zero))
                    continue
                if ra == rb:
                    continue

                ta = _rated_epoch(av)
                tb = _rated_epoch(bv)
                if ta is not None and tb is not None and ta != tb:
                    win = a_choice if ta > tb else b_choice
                else:
                    win = prefer
                win = choose_conflict(ctx, feature, ak, a_choice, b_choice, av, bv, win)
                if win == a_choice:
                    addB.append(_minimal_keep_rating(av, ratings_step, allow_zero=ratings_zero))
                else:
                    addA.append(_minimal_keep_rating(bv, ratings_step, allow_zero=ratings_zero))
                continue

            if allow_removals and _deleted_on_B(av):
                remA.append(_minimal(av))
            else:
                addB.append(_minimal_keep_rating(av, ratings_step, allow_zero=ratings_zero))

        for bk, bv in (B_f or {}).items():
            if not isinstance(bv, Mapping) or str(bk) in matched_B:
                continue
            matched_A_key = _find_key_in_idx(A_f, A_alias_tmp, bv)
            if matched_A_key and matched_A_key in matched_A:
                continue
            if allow_removals and _deleted_on_A(bv):
                remB.append(_minimal(bv))
            else:
                addA.append(_minimal_keep_rating(bv, ratings_step, allow_zero=ratings_zero))

        add_to_A = addA if allow_adds else []
        add_to_B = addB if allow_adds else []
        if allow_removals:
            rem_from_A.extend(remA)
            rem_from_B.extend(remB)

    elif feature == "progress":
        B_alias_tmp = _alias_index(B_eff)
        A_alias_tmp = _alias_index(A_eff)

        B_for_A: dict[str, Any] = {}
        A_for_B: dict[str, Any] = {}
        try:
            for ak, av in (A_eff or {}).items():
                if ak in (B_eff or {}):
                    bv0 = (B_eff or {}).get(ak)
                    if isinstance(bv0, Mapping):
                        B_for_A[ak] = bv0
                    continue
                if not isinstance(av, Mapping):
                    continue
                bv = _find_in_idx(B_eff, B_alias_tmp, av)
                if isinstance(bv, Mapping):
                    B_for_A[ak] = bv

            for bk, bv in (B_eff or {}).items():
                if bk in (A_eff or {}):
                    av0 = (A_eff or {}).get(bk)
                    if isinstance(av0, Mapping):
                        A_for_B[bk] = av0
                    continue
                if not isinstance(bv, Mapping):
                    continue
                av = _find_in_idx(A_eff, A_alias_tmp, bv)
                if isinstance(av, Mapping):
                    A_for_B[bk] = av
        except Exception:
            B_for_A = dict(B_eff or {})
            A_for_B = dict(A_eff or {})

        fcfg_to_B = fcfg_for_progress_target(fcfg, bops)
        fcfg_to_A = fcfg_for_progress_target(fcfg, aops)
        up_B, clr_B = diff_progress(A_eff, B_for_A, fcfg=fcfg_to_B, propagate_timestamp_updates=False, target_idx=B_eff)
        up_A, clr_A = diff_progress(B_eff, A_for_B, fcfg=fcfg_to_A, propagate_timestamp_updates=False, target_idx=A_eff)

        # progress clears from missing items
        try:
            cfgp = dict(fcfg or {})
            min_seconds = int(cfgp.get("min_seconds") or cfgp.get("minSeconds") or 60)
            clear_below_min = bool(cfgp.get("clear_below_min") or cfgp.get("clearBelowMin") or False)
            min_ms = max(0, min_seconds) * 1000

            def _as_int(v: Any) -> int | None:
                try:
                    if v is None or isinstance(v, bool):
                        return None
                    return int(float(v))
                except Exception:
                    return None

            def _pm(it: Mapping[str, Any] | None) -> int:
                if not it:
                    return 0
                for kk in ("progress_ms", "progressMs", "viewOffset", "progress"):
                    v = _as_int(it.get(kk))
                    if v is not None:
                        return max(0, int(v))
                return 0

            def _progress_percent(it: Mapping[str, Any] | None) -> float | None:
                if not it:
                    return None
                for kk in ("progress_percent", "progressPercent", "percent", "position_percent", "resume_percent"):
                    try:
                        v = it.get(kk)
                        if v is None or isinstance(v, bool):
                            continue
                        p = float(v)
                        if p == p:
                            return max(0.0, min(100.0, p))
                    except Exception:
                        continue
                return None

            def _dur(it: Mapping[str, Any] | None) -> int | None:
                if not it:
                    return None
                for kk in ("duration_ms", "durationMs", "duration"):
                    v = _as_int(it.get(kk))
                    if v is not None and v > 0:
                        return int(v)
                return None

            def _pct(ms: int, dur: int | None) -> float | None:
                if dur is None or dur <= 0:
                    return None
                try:
                    return (float(ms) / float(dur)) * 100.0
                except Exception:
                    return None

            def _max_percent_for(direction_fcfg: Mapping[str, Any]) -> float:
                return float(direction_fcfg.get("max_percent") or direction_fcfg.get("maxPercent") or 95)

            def _max_percent_min_duration_seconds_for(direction_fcfg: Mapping[str, Any]) -> int:
                return int(
                    direction_fcfg.get("max_percent_min_duration_seconds")
                    or direction_fcfg.get("maxPercentMinDurationSeconds")
                    or 0
                )

            def _at_completion_cutoff(pp: float | None, pit: Mapping[str, Any], direction_fcfg: Mapping[str, Any]) -> bool:
                if pp is None or pp < _max_percent_for(direction_fcfg):
                    return False
                min_duration_seconds = _max_percent_min_duration_seconds_for(direction_fcfg)
                if min_duration_seconds <= 0:
                    return True
                dur = _dur(pit)
                if dur is None:
                    return True
                return dur >= min_duration_seconds * 1000

            def _infer_clears(
                missing: set[str],
                prev_idx: dict[str, Any],
                other_eff: dict[str, Any],
                other_alias: dict[str, str],
                direction_fcfg: Mapping[str, Any],
                single_slot: bool = False,
            ) -> list[dict[str, Any]]:
                out: list[dict[str, Any]] = []
                for ck0 in (missing or set()):
                    pit = prev_idx.get(ck0)
                    if not isinstance(pit, Mapping):
                        continue

                    pms = _pm(pit)
                    pp_explicit = _progress_percent(pit)
                    if pms <= 0 and (pp_explicit is None or pp_explicit <= 0):
                        continue
                    if min_ms and pms < min_ms and not clear_below_min:
                        if pms <= 0 and pp_explicit is not None:
                            pass
                        else:
                            # Not synced then don't propagate the clear either (unless clear_below_min)
                            continue
                    pp = _pct(pms, _dur(pit)) if pms > 0 else pp_explicit
                    if _at_completion_cutoff(pp, pit, direction_fcfg):
                        # Near completion then let history sync handle played state
                        continue

                    # Prefer the target-side row so canonical_key and resolver data matches
                    tgt = other_eff.get(ck0)
                    if not isinstance(tgt, Mapping):
                        tgt = _find_in_idx(other_eff, other_alias, pit)
                    if single_slot and not isinstance(tgt, Mapping):
                        continue

                    base = _minimal(tgt) if isinstance(tgt, Mapping) else _minimal(pit)
                    base["progress_ms"] = 0
                    # Use epoch seconds timestamp for conflict resolution
                    base["progress_at"] = str(int(now))
                    out.append(base)
                return out

            if allow_removals:
                # A missing => clear on B, B missing => clear on A
                clr_B = list(clr_B or [])
                clr_A = list(clr_A or [])
                clr_B += _infer_clears(obsA, prevA, B_eff, B_alias_tmp, fcfg_to_B, single_resume_per_show(bops))
                clr_A += _infer_clears(obsB, prevB, A_eff, A_alias_tmp, fcfg_to_A, single_resume_per_show(aops))

                # Tomb-based shit:
                tck: set[str] = set()
                for tok in (tomb or set()):
                    if tok in (A_eff or {}) or tok in (B_eff or {}):
                        tck.add(tok)
                        continue
                    ckA = A_alias_tmp.get(tok)
                    ckB = B_alias_tmp.get(tok)
                    if ckA:
                        tck.add(ckA)
                    if ckB:
                        tck.add(ckB)

                miss_on_B = {k for k in tck if k in (A_eff or {}) and k not in (B_eff or {})}
                miss_on_A = {k for k in tck if k in (B_eff or {}) and k not in (A_eff or {})}

                def _infer_from_present(
                    present_keys: set[str],
                    present_eff: dict[str, Any],
                    direction_fcfg: Mapping[str, Any],
                ) -> list[dict[str, Any]]:
                    out: list[dict[str, Any]] = []
                    for ck0 in (present_keys or set()):
                        pit = present_eff.get(ck0)
                        if not isinstance(pit, Mapping):
                            continue
                        pms = _pm(pit)
                        pp_explicit = _progress_percent(pit)
                        if pms <= 0 and (pp_explicit is None or pp_explicit <= 0):
                            continue
                        if min_ms and pms < min_ms and not clear_below_min:
                            if pms <= 0 and pp_explicit is not None:
                                pass
                            else:
                                continue
                        pp = _pct(pms, _dur(pit)) if pms > 0 else pp_explicit
                        if _at_completion_cutoff(pp, pit, direction_fcfg):
                            continue
                        base = _minimal(pit)
                        base["progress_ms"] = 0
                        base["progress_at"] = str(int(now))
                        out.append(base)
                    return out

                clr_A += _infer_from_present(miss_on_B, A_eff, fcfg_to_A)
                clr_B += _infer_from_present(miss_on_A, B_eff, fcfg_to_B)

                emit("debug", msg="progress.infer_clears", obsA=len(obsA), obsB=len(obsB), tomb=len(tomb or set()),
                     tomb_missing_on_A=len(miss_on_A), tomb_missing_on_B=len(miss_on_B), clear_below_min=bool(clear_below_min))
        except Exception:
            pass

        def _prog_ms(it: Mapping[str, Any]) -> int:
            for kk in ("progress_ms", "progressMs", "viewOffset", "progress"):
                v = it.get(kk)
                try:
                    if v is None:
                        continue
                    return int(float(v))
                except Exception:
                    continue
            return 0

        def _prog_percent(it: Mapping[str, Any]) -> float | None:
            for kk in ("progress_percent", "progressPercent", "percent", "position_percent", "resume_percent"):
                try:
                    v = it.get(kk)
                    if v is None or isinstance(v, bool):
                        continue
                    p = float(v)
                    if p == p:
                        return max(0.0, min(100.0, p))
                except Exception:
                    continue
            ms = _prog_ms(it)
            dur = None
            for kk in ("duration_ms", "durationMs", "duration"):
                try:
                    raw = it.get(kk)
                    if raw is None or isinstance(raw, bool):
                        continue
                    val = int(float(raw))
                    if val > 0:
                        dur = val
                        break
                except Exception:
                    continue
            if ms > 0 and dur:
                return (float(ms) / float(dur)) * 100.0
            return None

        def _prog_epoch(it: Mapping[str, Any]) -> int | None:
            v = it.get("progress_at") or it.get("progressAt") or it.get("last_played") or it.get("lastPlayed") or it.get("lastViewedAt")
            if v is None:
                return None
            try:
                if isinstance(v, (int, float)):
                    return int(v)
                s = str(v).strip()
                if not s:
                    return None
                if s.isdigit():
                    return int(s)
                from datetime import datetime
                return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
            except Exception:
                return None

        def _kodi_first_observed(provider: str, it: Mapping[str, Any]) -> bool:
            if str(provider or "").strip().upper() != "KODI":
                return False
            source = str(it.get("progress_at_source") or it.get("progressAtSource") or "").strip().lower()
            return source == "kodi_first_observed"

        def _real_prog_epoch(provider: str, it: Mapping[str, Any]) -> int | None:
            if _kodi_first_observed(provider, it):
                return None
            return _prog_epoch(it)

        bi = sync_cfg.get("bidirectional") or {}
        sot = (bi.get("source_of_truth") or bi.get("sourceOfTruth") or "").strip().upper()
        prefer = next((choice for choice in (a_choice, b_choice) if choice.upper() == sot), a_choice)

        upB = {k: it for it in up_B if (k := _ck(it))}
        upA = {k: it for it in up_A if (k := _ck(it))}
        clB = {k: it for it in clr_B if (k := _ck(it))}
        clA = {k: it for it in clr_A if (k := _ck(it))}

        addA: list[dict[str, Any]] = []
        addB: list[dict[str, Any]] = []
        remA: list[dict[str, Any]] = []
        remB: list[dict[str, Any]] = []

        for k in (set(upA) | set(upB) | set(clA) | set(clB)):
            a_it = (A_eff.get(k) or upB.get(k) or clB.get(k) or {})
            b_it = (B_eff.get(k) or upA.get(k) or clA.get(k) or {})

            if _kodi_first_observed(a, a_it) and _real_prog_epoch(b, b_it) is not None:
                if _prog_ms(b_it) > 0 or _prog_percent(b_it) is not None:
                    addA.append(_minimal_keep_progress(b_it))
                continue

            if _kodi_first_observed(b, b_it) and _real_prog_epoch(a, a_it) is not None:
                if _prog_ms(a_it) > 0 or _prog_percent(a_it) is not None:
                    addB.append(_minimal_keep_progress(a_it))
                continue

            # Both want to set progress.
            if k in upA and k in upB:
                ta = _real_prog_epoch(a, a_it)
                tb = _real_prog_epoch(b, b_it)
                if ta is not None and tb is not None and ta != tb:
                    win = a_choice if ta > tb else b_choice
                else:
                    msa = _prog_ms(a_it)
                    msb = _prog_ms(b_it)
                    if msa > 0 and msb > 0 and msa != msb:
                        win = a_choice if msa > msb else b_choice
                    else:
                        pca = _prog_percent(a_it)
                        pcb = _prog_percent(b_it)
                        if pca is not None and pcb is not None and abs(float(pca) - float(pcb)) > 0.1:
                            win = a_choice if float(pca) > float(pcb) else b_choice
                        elif msa != msb:
                            win = a_choice if msa > msb else b_choice
                        else:
                            win = prefer

                win = choose_conflict(ctx, feature, k, a_choice, b_choice, a_it, b_it, win)
                if win == a_choice:
                    addB.append(_minimal_keep_progress(upB[k]))
                else:
                    addA.append(_minimal_keep_progress(upA[k]))
                continue

            # Clear vs set conflicts.
            if (k in clB) and (k in upA):
                # A explicitly cleared; B has progress. Decide by timestamp, then prefer.
                ta = _real_prog_epoch(a, clB[k])
                tb = _real_prog_epoch(b, b_it)
                if ta is not None and tb is not None and ta != tb:
                    win = a_choice if ta > tb else b_choice
                else:
                    win = prefer
                win = choose_conflict(ctx, feature, k, a_choice, b_choice, clB[k], b_it, win)
                if win == a_choice:
                    if allow_removals:
                        remB.append(_minimal(clB[k]))
                else:
                    addA.append(_minimal_keep_progress(upA[k]))
                continue

            if (k in clA) and (k in upB):
                tb = _real_prog_epoch(b, clA[k])
                ta = _real_prog_epoch(a, a_it)
                if ta is not None and tb is not None and ta != tb:
                    win = a_choice if ta > tb else b_choice
                else:
                    win = prefer
                win = choose_conflict(ctx, feature, k, a_choice, b_choice, a_it, clA[k], win)
                if win == b_choice:
                    if allow_removals:
                        remA.append(_minimal(clA[k]))
                else:
                    addB.append(_minimal_keep_progress(upB[k]))
                continue

            # Single-sided actions.
            if k in upB:
                addB.append(_minimal_keep_progress(upB[k]))
            elif k in upA:
                addA.append(_minimal_keep_progress(upA[k]))
            elif allow_removals and k in clB:
                remB.append(_minimal(clB[k]))
            elif allow_removals and k in clA:
                remA.append(_minimal(clA[k]))

        add_to_A = addA if allow_adds else []
        add_to_B = addB if allow_adds else []
        if allow_removals:
            rem_from_A.extend(remA)
            rem_from_B.extend(remB)

    else:
        # Strip synthetic entries (no watched_at) from both sides before planning
        if feature == "history" and history_event_mode:
            A_eff = filter_history_events(A_eff, event_mode=True, reuse=True)
            B_eff = filter_history_events(B_eff, event_mode=True, reuse=True)
            A_alias = _alias_index(A_eff)
            B_alias = _alias_index(B_eff)
            missing_for_B, missing_for_A, history_matches = compare_history_events(
                A_eff, B_eff, typed_tokens=_typed_tokens, tolerance_seconds=history_tolerance,
            )
            matched_history_to_B = set(history_matches)
            matched_history_to_A = set(history_matches.values())
            deleted_on_B = _deleted_on_peer(missing_for_B, prevA, prevB, obsB) if allow_removals else {}
            deleted_on_A = _deleted_on_peer(missing_for_A, prevB, prevA, obsA) if allow_removals else {}
            peer_marks = {_sync_key(v) for v in missing_for_B if _event_key(v) in deleted_on_B}
            peer_marks |= {_sync_key(v) for v in missing_for_A if _event_key(v) in deleted_on_A}
            if peer_marks and review is None:
                stored = ctx.state_store.load_tomb() or {}
                marks = stored.setdefault("keys", {})
                for mark in peer_marks:
                    marks.setdefault(f"{feature}:{pair_key}|{mark}", now)
                ctx.state_store.save_tomb(stored)

            for v in missing_for_B:
                tomb_blocks = _tomb_blocks_remove(v, prev_self=prevA, prev_self_alias=prevA_alias)
                sk = _sync_key(v)
                if _event_key(v) in deleted_on_B:
                    rem_from_A.append(_sync_minimal(v))
                elif allow_removals and (tomb_blocks or (sk in obsB) or (sk in shrinkB)) and (_prev_had(prevB, prevB_alias, v) or tomb_blocks):
                    rem_from_A.append(_sync_minimal(v))
                else:
                    add_to_B.append(_sync_minimal(v))

            for v in missing_for_A:
                tomb_blocks = _tomb_blocks_remove(v, prev_self=prevB, prev_self_alias=prevB_alias)
                sk = _sync_key(v)
                if _event_key(v) in deleted_on_A:
                    rem_from_B.append(_sync_minimal(v))
                elif allow_removals and (tomb_blocks or (sk in obsA) or (sk in shrinkA)) and (_prev_had(prevA, prevA_alias, v) or tomb_blocks):
                    rem_from_B.append(_sync_minimal(v))
                else:
                    add_to_A.append(_sync_minimal(v))

        elif feature == "history":
            A_eff = {
                k: v for k, v in A_eff.items()
                if has_history_watch(v)
            }
            B_eff = {
                k: v for k, v in B_eff.items()
                if has_history_watch(v)
            }
            A_alias = _alias_index(A_eff)
            B_alias = _alias_index(B_eff)

            def _append_manual_history_updates(
                manual_adds: Mapping[str, Any] | None,
                dst_eff: dict[str, Any],
                dst_alias: dict[str, str],
                target: list[dict[str, Any]],
                corrected_keys: set[str],
                redate: bool = False,
            ) -> None:
                seen: set[str] = {(_ck(it) or "") for it in target if isinstance(it, Mapping)}
                source = manual_adds if isinstance(manual_adds, Mapping) else {}
                for mk, mv in source.items():
                    if not isinstance(mv, Mapping) or mk in corrected_keys:
                        continue
                    dv = _find_in_idx(dst_eff, dst_alias, mv)
                    if not isinstance(dv, Mapping):
                        continue
                    if not _history_watched_at_differs(mv, dv):
                        continue
                    upd = _minimal(mv)
                    uk = _ck(upd) or _ck(mv) or str(mk)
                    if uk and uk in seen:
                        continue
                    if uk:
                        seen.add(uk)
                    if redate:
                        upd[REDATE_FIELD] = _minimal(dv)
                    target.append(upd)

            for manual, ops, dst_eff, dst_alias, target, provider, inst in (
                (manual_adds_A, bops, B_eff, B_alias, upd_to_B, a, src_inst),
                (manual_adds_B, aops, A_eff, A_alias, upd_to_A, b, dst_inst),
            ):
                upsert = _history_upsert_supported(ops, feature)
                if upsert or history_redates_supported(ops):
                    _append_manual_history_updates(manual, dst_eff, dst_alias, target,
                                                   _manual_corrections(prev_state, provider, feature, inst),
                                                   redate=not upsert)

        bucket_sec = 0 if (feature == "history" and history_event_mode) else _hist_bucket_sec(a, b, feature)
        if bucket_sec and int(bucket_sec) > 1:
            bsec = int(bucket_sec)

            def _tsb_from_key(k: str) -> int | None:
                ts = _hist_ts_from_key(k)
                return None if ts is None else _hist_bucket_ts(int(ts), bsec)

            A_tok_ts: set[tuple[str, int]] = set()
            for ak, av in (A_eff or {}).items():
                if not isinstance(av, Mapping):
                    continue
                tsb = _tsb_from_key(str(ak))
                if tsb is None:
                    continue
                for tok in _typed_tokens(av):
                    if tok:
                        A_tok_ts.add((tok, tsb))

            B_tok_ts: set[tuple[str, int]] = set()
            for bk, bv in (B_eff or {}).items():
                if not isinstance(bv, Mapping):
                    continue
                tsb = _tsb_from_key(str(bk))
                if tsb is None:
                    continue
                for tok in _typed_tokens(bv):
                    if tok:
                        B_tok_ts.add((tok, tsb))

            for ak, v in (A_eff or {}).items():
                if not isinstance(v, Mapping):
                    continue
                tsb = _tsb_from_key(str(ak))
                if tsb is not None:
                    toks = _typed_tokens(v)
                    if toks and any((tok, tsb) in B_tok_ts for tok in toks):
                        continue
                else:
                    # Skip synthetic entries (no watched_at) key-matching helpers only.
                    if not has_history_watch(v):
                        continue
                    if _present(B_eff, B_alias, v):
                        continue

                tomb_blocks = _tomb_blocks_remove(v, prev_self=prevA, prev_self_alias=prevA_alias)
                if allow_removals and (tomb_blocks or (_ck(v) in obsB) or (_ck(v) in shrinkB)) and (_prev_had(prevB, prevB_alias, v) or tomb_blocks):
                    rem_from_A.append(_minimal(v))
                else:
                    add_to_B.append(_minimal(v))

            for bk, v in (B_eff or {}).items():
                if not isinstance(v, Mapping):
                    continue
                tsb = _tsb_from_key(str(bk))
                if tsb is not None:
                    toks = _typed_tokens(v)
                    if toks and any((tok, tsb) in A_tok_ts for tok in toks):
                        continue
                else:
                    # Skip synthetic entries (no watched_at) key-matching helpers only.
                    if not has_history_watch(v):
                        continue
                    if _present(A_eff, A_alias, v):
                        continue

                tomb_blocks = _tomb_blocks_remove(v, prev_self=prevB, prev_self_alias=prevB_alias)
                if allow_removals and (tomb_blocks or (_ck(v) in obsA) or (_ck(v) in shrinkA)) and (_prev_had(prevA, prevA_alias, v) or tomb_blocks):
                    rem_from_B.append(_minimal(v))
                else:
                    add_to_A.append(_minimal(v))
        elif not (feature == "history" and history_event_mode):
            try:
                unresolved_A = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
                unresolved_B = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
            except Exception:
                unresolved_A = set()
                unresolved_B = set()
            coord_pruned_to_B = 0
            coord_pruned_to_A = 0
            for _k, v in A_eff.items():
                if _present(B_eff, B_alias, v):
                    if _coord_only_present(B_eff, B_alias, v):
                        if _sync_key(v, str(_k)) in unresolved_B:
                            add_to_B.append(_minimal(v))
                            continue
                        coord_pruned_to_B += 1
                    continue
                tomb_blocks = _tomb_blocks_remove(v, prev_self=prevA, prev_self_alias=prevA_alias)
                if allow_removals and (tomb_blocks or (b_sem == "present" and capB is not False and _deleted_on_B(v)) or (_ck(v) in shrinkB)) and (_prev_had(prevB, prevB_alias, v) or tomb_blocks):
                    rem_from_A.append(_minimal(v))
                else:
                    add_to_B.append(_minimal(v))
            for _k, v in B_eff.items():
                if _present(A_eff, A_alias, v):
                    if _coord_only_present(A_eff, A_alias, v):
                        if _sync_key(v, str(_k)) in unresolved_A:
                            add_to_A.append(_minimal(v))
                            continue
                        coord_pruned_to_A += 1
                    continue
                tomb_blocks = _tomb_blocks_remove(v, prev_self=prevB, prev_self_alias=prevB_alias)
                if allow_removals and (tomb_blocks or (a_sem == "present" and capA is not False and _deleted_on_A(v)) or (_ck(v) in shrinkA)) and (_prev_had(prevA, prevA_alias, v) or tomb_blocks):
                    rem_from_B.append(_minimal(v))
                else:
                    add_to_A.append(_minimal(v))
            if coord_pruned_to_A or coord_pruned_to_B:
                dbg("anime_mapping.coord_pruned", feature=feature, a=a, b=b, to_a=coord_pruned_to_A, to_b=coord_pruned_to_B)
    if feature == "history":
        for provider, view, source, server, cloud, target in (
            (a, a_cfg, B_eff, A_server_history, A_cloud_history, add_to_A),
            (b, b_cfg, A_eff, B_server_history, B_cloud_history, add_to_B),
        ):
            if provider != "PLEX" or ((view.get("plex") or {}).get("history") or {}).get("read_cloud_history") is not True:
                continue
            if history_event_mode:
                missing, _, _ = compare_history_events(source, server, typed_tokens=_typed_tokens, tolerance_seconds=history_tolerance)
            else:
                server_alias = _alias_index(server)
                missing = [item for item in source.values() if has_history_watch(item) and not _present(server, server_alias, item)]
            candidates = {str(index): item for index, item in enumerate(missing)}
            cloud_matches = history_event_matches(candidates, cloud, _typed_tokens, tolerance_seconds=history_tolerance)
            planned = {_sync_key(item) for item in target}
            for candidate, item in candidates.items():
                if candidate in cloud_matches:
                    continue
                key = _sync_key(item)
                if key not in planned:
                    target.append(_sync_minimal(item))
                    planned.add(key)

    for provider, gaps, source, target in ((a, gaps_A, B_eff, add_to_A), (b, gaps_B, A_eff, add_to_B)):
        if gaps:
            extra = copy_gap_adds(source, gaps, target, alias=_alias_index, find=_find_in_idx,
                                  minimal=_sync_minimal, key_of=_sync_key)
            dbg("history.copies.planned", feature=feature, dst=provider, gaps=len(gaps), adds=len(extra))
            target.extend(extra)

    add_to_A = groups.ordinary(0, add_to_A) + groups.adds[0]
    add_to_B = groups.ordinary(1, add_to_B) + groups.adds[1]
    upd_to_A, upd_to_B = groups.ordinary(0, upd_to_A), groups.ordinary(1, upd_to_B)
    rem_from_A, rem_from_B = groups.ordinary(0, rem_from_A), groups.ordinary(1, rem_from_B)
    if not allow_adds:
        add_to_A.clear()
        add_to_B.clear()
    if not allow_removals:
        rem_from_A.clear()
        rem_from_B.clear()

    if dropped_A:
        add_to_A, addA_blocked = _filter_items_for_dropped_shows(add_to_A, dropped_A)
        upd_to_A, updA_blocked = _filter_items_for_dropped_shows(upd_to_A, dropped_A)
        rem_from_A, remA_blocked = _filter_items_for_dropped_shows(rem_from_A, dropped_A)
        if addA_blocked or updA_blocked or remA_blocked:
            emit("debug", msg="provider.dropped.filtered", provider=a, feature=feature, scope="write_a", adds=addA_blocked, updates=updA_blocked, removes=remA_blocked)
    if dropped_B:
        add_to_B, addB_blocked = _filter_items_for_dropped_shows(add_to_B, dropped_B)
        upd_to_B, updB_blocked = _filter_items_for_dropped_shows(upd_to_B, dropped_B)
        rem_from_B, remB_blocked = _filter_items_for_dropped_shows(rem_from_B, dropped_B)
        if addB_blocked or updB_blocked or remB_blocked:
            emit("debug", msg="provider.dropped.filtered", provider=b, feature=feature, scope="write_b", adds=addB_blocked, updates=updB_blocked, removes=remB_blocked)

    if bootstrap and allow_removals:
        rem_from_A.clear()
        rem_from_B.clear()
        dbg("bootstrap.no-delete", a=a, b=b)

    if not unresolved_A and not unresolved_B:
        try:
            unresolved_A = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
            unresolved_B = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
        except Exception:
            unresolved_A = set()
            unresolved_B = set()

    try:
        retryA = sum(1 for it in add_to_A if _sync_key(it) in unresolved_A)
        retryB = sum(1 for it in add_to_B if _sync_key(it) in unresolved_B)
        if retryA:
            emit("debug", msg="unresolved.retry", feature=feature, dst=a, pair=f"{a}-{b}", retried=retryA)
        if retryB:
            emit("debug", msg="unresolved.retry", feature=feature, dst=b, pair=f"{a}-{b}", retried=retryB)
    except Exception:
        pass

    viewings = _viewing_blocks(manual_blocks_A | manual_blocks_B, manual_adds_A, manual_adds_B) if feature == "history" and history_event_mode else set()
    planned_redates: dict[str, list[dict[str, Any]]] = {"A": [], "B": []}
    confirmed_redates: dict[str, list[Any]] = {"A": [], "B": []}

    def _pair_redates(adds: list[dict[str, Any]], upds: list[dict[str, Any]], rems: list[dict[str, Any]], side: str):
        ops, name = (aops, a) if side == "A" else (bops, b)
        if not (feature == "history" and history_event_mode and adds and rems and history_redates_supported(ops)):
            return adds, upds, rems
        adds, redates, rems = pair_history_redates(adds, rems, _typed_tokens)
        redates = _filter_manual_block(redates, manual_blocks_A | manual_blocks_B)
        redates = _filter_viewing_blocks(redates, viewings)
        if redates:
            planned_redates[side].extend(redates)
            emit("debug", msg="history.redates.planned", dst=name, feature=feature, count=len(redates))
        return adds, list(upds) + redates, rems

    add_to_A, upd_to_A, rem_from_A = _pair_redates(add_to_A, upd_to_A, rem_from_A, "A")
    add_to_B, upd_to_B, rem_from_B = _pair_redates(add_to_B, upd_to_B, rem_from_B, "B")

    def _operation_on(index: Mapping[str, Any], alias: Mapping[str, str]) -> Callable[[Any], str]:
        return lambda it: "update" if feature == "ratings" and _present(index, alias, it) else "add"

    add_to_A = ignored.take(end_A, _operation_on(A_eff, A_alias), add_to_A)
    add_to_B = ignored.take(end_B, _operation_on(B_eff, B_alias), add_to_B)
    upd_to_A, upd_to_B = ignored.take(end_A, "update", upd_to_A), ignored.take(end_B, "update", upd_to_B)
    rem_from_A, rem_from_B = ignored.take(end_A, "remove", rem_from_A), ignored.take(end_B, "remove", rem_from_B)

    blocked_total = 0
    review_blocked_A: dict[str, Any] = {}
    review_blocked_B: dict[str, Any] = {}
    review_unresolved_A: dict[str, Any] = {}
    review_unresolved_B: dict[str, Any] = {}
    repeat_unresolved_A: set[str] = set()
    repeat_unresolved_B: set[str] = set()

    def _note_blocked(target: dict[str, Any], before: list[Any], after: list[Any]) -> dict[str, Any]:
        kept = {id(it) for it in after}
        noted = {_sync_key(it): it for it in before if id(it) not in kept and isinstance(it, Mapping)}
        for key, it in noted.items():
            target.setdefault(key, it)
        return noted

    if feature != "watchlist":
        before_blocklist_A = len(add_to_A)
        blocklist_input_A = list(add_to_A)
        add_to_A = apply_blocklist(
            ctx.state_store,
            add_to_A,
            dst=a,
            instance=a_cfg.get("_cw_provider_instance"),
            feature=feature,
            pair_key=pair_key,
            cross_feature_unresolved=_cross_feature_unresolved(feature),
            ignore_pair_tomb=(str(feature or "").lower() in ("history", "ratings")),
            tomb_ttl_seconds=tomb_ttl_secs,
            now=now,
            observed_tombstones=observed_tombstones,
            released_tombstones=released_tombstones,
            emit=emit,
        )
        blocked_total += max(0, before_blocklist_A - len(add_to_A))
        _note_blocked(review_blocked_A, blocklist_input_A, add_to_A)

        before_blocklist_B = len(add_to_B)
        blocklist_input_B = list(add_to_B)
        add_to_B = apply_blocklist(
            ctx.state_store,
            add_to_B,
            dst=b,
            instance=b_cfg.get("_cw_provider_instance"),
            feature=feature,
            pair_key=pair_key,
            cross_feature_unresolved=_cross_feature_unresolved(feature),
            ignore_pair_tomb=(str(feature or "").lower() in ("history", "ratings")),
            tomb_ttl_seconds=tomb_ttl_secs,
            now=now,
            observed_tombstones=observed_tombstones,
            released_tombstones=released_tombstones,
            emit=emit,
        )
        blocked_total += max(0, before_blocklist_B - len(add_to_B))
        _note_blocked(review_blocked_B, blocklist_input_B, add_to_B)

    manual_blocked = 0
    manual_blocks = manual_blocks_A | manual_blocks_B
    own_blocks: set[str] = set()
    if manual_blocks and getattr(ctx, "interactive", None) is not None:
        own_blocks = _own_manual_blocks(prev_state, a, feature, src_inst) | _own_manual_blocks(prev_state, b, feature, dst_inst)
    own_viewings = _viewing_blocks(own_blocks, manual_adds_A, manual_adds_B) if viewings else set()

    def _not_own_blocks(items: list[Any]) -> list[Any]:
        return _filter_viewing_blocks(_filter_manual_block(items, own_blocks), own_viewings)

    if manual_blocks:
        pre_add, pre_rem = len(add_to_A), len(rem_from_A)
        manual_input_A = list(add_to_A) + list(rem_from_A)
        before_A = (add_to_A, rem_from_A)
        add_to_A = groups.unblocked(add_to_A, manual_blocks)
        rem_from_A = _filter_manual_block(rem_from_A, manual_blocks)
        add_to_A = _filter_viewing_blocks(add_to_A, viewings)
        rem_from_A = _filter_viewing_blocks(rem_from_A, viewings)
        ignored.show_blocked(end_A, "add", before_A[0], add_to_A, _not_own_blocks)
        ignored.show_blocked(end_A, "remove", before_A[1], rem_from_A, _not_own_blocks)
        noted = _note_blocked(review_blocked_A, manual_input_A, list(add_to_A) + list(rem_from_A))
        blk = (pre_add - len(add_to_A)) + (pre_rem - len(rem_from_A))
        shown = max(0, blk - len(_reviewed_keys(feature, a, a_cfg.get("_cw_provider_instance"), noted))) if blk else 0
        if shown:
            emit("debug", msg="blocked.counts", feature=feature, dst=a, pair=f"{a}-{b}",
                 blocked_manual=int(shown), blocked_total=int(shown))
        manual_blocked += blk

    if manual_blocks:
        pre_add, pre_rem = len(add_to_B), len(rem_from_B)
        manual_input_B = list(add_to_B) + list(rem_from_B)
        before_B = (add_to_B, rem_from_B)
        add_to_B = groups.unblocked(add_to_B, manual_blocks)
        rem_from_B = _filter_manual_block(rem_from_B, manual_blocks)
        add_to_B = _filter_viewing_blocks(add_to_B, viewings)
        rem_from_B = _filter_viewing_blocks(rem_from_B, viewings)
        ignored.show_blocked(end_B, "add", before_B[0], add_to_B, _not_own_blocks)
        ignored.show_blocked(end_B, "remove", before_B[1], rem_from_B, _not_own_blocks)
        noted = _note_blocked(review_blocked_B, manual_input_B, list(add_to_B) + list(rem_from_B))
        blk = (pre_add - len(add_to_B)) + (pre_rem - len(rem_from_B))
        shown = max(0, blk - len(_reviewed_keys(feature, b, b_cfg.get("_cw_provider_instance"), noted))) if blk else 0
        if shown:
            emit("debug", msg="blocked.counts", feature=feature, dst=b, pair=f"{a}-{b}",
                 blocked_manual=int(shown), blocked_total=int(shown))
        manual_blocked += blk

    if manual_blocked:
        try:
            ctx.stats_manual_blocked = int(getattr(ctx, "stats_manual_blocked", 0) or 0) + int(manual_blocked)
        except Exception:
            pass
        blocked_total += int(manual_blocked)

    bb = ((cfg or {}).get("blackbox") if isinstance(cfg, dict) else getattr(cfg, "blackbox", {})) or {}
    use_phantoms = bool(bb.get("enabled") and bb.get("block_adds", True))
    bb_ttl_days = int(bb.get("cooldown_days") or 0) or None

    plan_complete = not (dry_run_flag or a_down or b_down or A_suspect or B_suspect)
    settle_queued_adds(aops, a_cfg, feature, add_to_A, complete=plan_complete, dbg=dbg)
    settle_queued_adds(bops, b_cfg, feature, add_to_B, complete=plan_complete, dbg=dbg)
    add_to_A, same_watch_A = split_same_watch(ctx, aops, a_cfg, feature, add_to_A, event_mode=history_event_mode,
                                              call=provider_call, provider=a, instance=src_inst,
                                              prefilter=filter_provider_adds)
    add_to_B, same_watch_B = split_same_watch(ctx, bops, b_cfg, feature, add_to_B, event_mode=history_event_mode,
                                              call=provider_call, provider=b, instance=dst_inst,
                                              prefilter=filter_provider_adds)
    add_to_A, watched_A = split_watched_titles(ctx, aops, a_cfg, feature, add_to_A, call=provider_call, provider=a, instance=src_inst)
    add_to_B, watched_B = split_watched_titles(ctx, bops, b_cfg, feature, add_to_B, call=provider_call, provider=b, instance=dst_inst)
    guardA = PhantomGuard(src=b, dst=a, feature=feature, ttl_days=bb_ttl_days, enabled=use_phantoms, instance=a_cfg.get("_cw_provider_instance"))
    guardB = PhantomGuard(src=a, dst=b, feature=feature, ttl_days=bb_ttl_days, enabled=use_phantoms, instance=b_cfg.get("_cw_provider_instance"))

    if use_phantoms and add_to_A:
        phantom_input_A = list(add_to_A)
        add_to_A, blocked_A = guardA.filter_adds(add_to_A, _sync_key, _sync_minimal, emit, ctx.state_store, pair_key)
        blocked_total += int(blocked_A or 0)
        _note_blocked(review_blocked_A, phantom_input_A, add_to_A)
    if use_phantoms and add_to_B:
        phantom_input_B = list(add_to_B)
        add_to_B, blocked_B = guardB.filter_adds(add_to_B, _sync_key, _sync_minimal, emit, ctx.state_store, pair_key)
        blocked_total += int(blocked_B or 0)
        _note_blocked(review_blocked_B, phantom_input_B, add_to_B)

    if feature == "ratings":
        upd_to_A = [it for it in add_to_A if _present(A_eff, A_alias, it)]
        upd_to_B = [it for it in add_to_B if _present(B_eff, B_alias, it)]
        add_to_A = [it for it in add_to_A if not _present(A_eff, A_alias, it)]
        add_to_B = [it for it in add_to_B if not _present(B_eff, B_alias, it)]

    def _retry_pending_removes(
        dst_name: str,
        dst_eff: dict[str, Any],
        dst_alias: dict[str, str],
        src_eff: dict[str, Any],
        src_alias: dict[str, str],
        planned_items: list[dict[str, Any]],
        instance: str | None = None,
        redated: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        if not allow_removals:
            return planned_items
        planned = {k for k in (_sync_key(it) for it in planned_items) if k}
        retry: list[dict[str, Any]] = []
        stale: list[str] = []
        try:
            pending = load_unresolved_pending(dst_name, feature, instance=instance)
        except Exception:
            pending = []
        for rec in pending or []:
            if not isinstance(rec, Mapping) or not is_remove_retry_reason(rec.get("reason")):
                continue
            item = rec.get("item")
            key = str(rec.get("key") or "")
            if not isinstance(item, Mapping):
                continue
            if (feature == "history" and history_event_mode and _find_history_event_in_idx(src_eff, item)) or (
                not (feature == "history" and history_event_mode) and _present(src_eff, src_alias, item)
            ):
                if key:
                    stale.append(key)
                continue
            dv = _find_history_event_in_idx(dst_eff, item) if (feature == "history" and history_event_mode) else _find_in_idx(dst_eff, dst_alias, item)
            if not dv:
                if key:
                    stale.append(key)
                continue
            rk = _sync_key(dv) or _sync_key(item)
            if not rk or rk in planned:
                continue
            if redated and (rk in redated or str(dv.get("_cw_event_key") or "") in redated):
                continue
            planned.add(rk)
            retry.append(_sync_minimal(dv))
        if stale and not dry_run_flag:
            try:
                clear_unresolved(dst_name, feature, stale, instance=instance)
            except Exception:
                pass
        if retry:
            emit("debug", msg="unresolved.remove_retry", feature=feature, dst=dst_name, count=len(retry))
        return list(planned_items) + retry

    A_retry, A_retry_alias, B_retry, B_retry_alias = retry_scope or (A_eff, A_alias, B_eff, B_alias)
    rem_from_A = _retry_pending_removes(a, A_retry, A_retry_alias, B_retry, B_retry_alias, rem_from_A, a_cfg.get("_cw_provider_instance"),
                                        redate_target_keys(planned_redates["A"], _sync_key))
    rem_from_B = _retry_pending_removes(b, B_retry, B_retry_alias, A_retry, A_retry_alias, rem_from_B, b_cfg.get("_cw_provider_instance"),
                                        redate_target_keys(planned_redates["B"], _sync_key))
    rem_from_A, rem_from_B = ignored.take(end_A, "remove", rem_from_A), ignored.take(end_B, "remove", rem_from_B)
    if sides_ready:
        rem_from_A, rem_from_B = ignored.unreleased(rem_from_A), ignored.unreleased(rem_from_B)
    retry_remove_keys = {k for k in (_sync_key(it) for it in (rem_from_A or []) + (rem_from_B or [])) if k}
    add_to_A = [it for it in add_to_A if _sync_key(it) not in retry_remove_keys]
    add_to_B = [it for it in add_to_B if _sync_key(it) not in retry_remove_keys]

    rem_from_A = _maybe_block_massdelete(
        rem_from_A, baseline_size=len(A_eff),
        allow_mass_delete=allow_mass_delete,
        suspect_ratio=float((cfg.get("runtime") or {}).get("suspect_shrink_ratio", 0.10)),
        emit=emit, dbg=dbg, dst_name=a, feature=feature, dst_instance=src_inst,
    )
    rem_from_B = _maybe_block_massdelete(
        rem_from_B, baseline_size=len(B_eff),
        allow_mass_delete=allow_mass_delete,
        suspect_ratio=float((cfg.get("runtime") or {}).get("suspect_shrink_ratio", 0.10)),
        emit=emit, dbg=dbg, dst_name=b, feature=feature, dst_instance=dst_inst,
    )

    if a in {"ANILIST", "KITSU", "MYANIMELIST"} or b in {"ANILIST", "KITSU", "MYANIMELIST"}:
        anime_only_skipped = 0
        if a in {"ANILIST", "KITSU", "MYANIMELIST"}:
            add_to_A, anime_only_skipped = _anime_only_adds(add_to_A, provider_cfg, anime_pair_opts, feature, target=a)
        if b in {"ANILIST", "KITSU", "MYANIMELIST"}:
            add_to_B, skipped_b = _anime_only_adds(add_to_B, provider_cfg, anime_pair_opts, feature, target=b)
            anime_only_skipped += skipped_b
        if anime_only_skipped:
            emit("debug", msg="anime_mapping.anime_only_filtered", feature=feature, a=a, b=b, skipped=anime_only_skipped)

    library_skipped_A: list[tuple[Any, str]] = []
    library_skipped_B: list[tuple[Any, str]] = []
    library_absent: dict[tuple[str, str], list[str] | None] = {}
    if _library_presence.requested(feature, fcfg):
        if _library_presence.supported(aops, feature):
            library_absent[(a, src_inst)] = None if a_down else []
        if add_to_A and not a_down and _library_presence.supported(aops, feature):
            add_to_A, library_skipped_A, presence_error = _library_presence.split_absent(
                aops, a_cfg, feature, add_to_A, call=provider_call,
                known=(lambda it: _present(A_eff, A_alias, it)) if feature == "progress" else None,
            )
            emit("debug", msg="library_only.filtered", feature=feature, dst=a, pair=f"{a}-{b}",
                 kept=len(add_to_A), skipped=len(library_skipped_A), error=presence_error or None)
            library_absent[(a, src_inst)] = None if presence_error else _library_presence.absent_tokens(library_skipped_A)
        if _library_presence.supported(bops, feature):
            library_absent[(b, dst_inst)] = None if b_down else []
        if add_to_B and not b_down and _library_presence.supported(bops, feature):
            add_to_B, library_skipped_B, presence_error = _library_presence.split_absent(
                bops, b_cfg, feature, add_to_B, call=provider_call,
                known=(lambda it: _present(B_eff, B_alias, it)) if feature == "progress" else None,
            )
            emit("debug", msg="library_only.filtered", feature=feature, dst=b, pair=f"{a}-{b}",
                 kept=len(add_to_B), skipped=len(library_skipped_B), error=presence_error or None)
            library_absent[(b, dst_inst)] = None if presence_error else _library_presence.absent_tokens(library_skipped_B)

    add_to_A, unknown_add_to_A = split_unknown_dates(feature, aops, add_to_A, event_mode=history_event_mode,
        emit=emit, provider=a, instance=src_inst, operation="add")
    add_to_B, unknown_add_to_B = split_unknown_dates(feature, bops, add_to_B, event_mode=history_event_mode,
        emit=emit, provider=b, instance=dst_inst, operation="add")
    upd_to_A, unknown_upd_to_A = split_unknown_dates(feature, aops, upd_to_A, event_mode=history_event_mode,
        emit=emit, provider=a, instance=src_inst, operation="update")
    upd_to_B, unknown_upd_to_B = split_unknown_dates(feature, bops, upd_to_B, event_mode=history_event_mode,
        emit=emit, provider=b, instance=dst_inst, operation="update")
    rem_from_A, unknown_rem_from_A = split_unknown_dates(feature, bops, rem_from_A, event_mode=history_event_mode,
        emit=emit, provider=a, instance=src_inst, operation="remove")
    rem_from_B, unknown_rem_from_B = split_unknown_dates(feature, aops, rem_from_B, event_mode=history_event_mode,
        emit=emit, provider=b, instance=dst_inst, operation="remove")
    unknown_skipped = sum(map(len, (unknown_add_to_A, unknown_add_to_B, unknown_upd_to_A, unknown_upd_to_B, unknown_rem_from_A, unknown_rem_from_B)))

    add_to_A, upd_to_A, rem_from_A = _pair_redates(add_to_A, upd_to_A, rem_from_A, "A")
    add_to_B, upd_to_B, rem_from_B = _pair_redates(add_to_B, upd_to_B, rem_from_B, "B")

    playing_A: list[tuple[str, list[tuple[Any, str]]]] = []
    playing_B: list[tuple[str, list[tuple[Any, str]]]] = []
    completed_A: list[tuple[Any, str]] = []
    completed_B: list[tuple[Any, str]] = []
    if feature == "progress" and (add_to_A or add_to_B):
        completed = load_finished()
        chosen = review.chosen.get(feature, set()) if review is not None else set()
        add_to_A, completed_A = split_completed(add_to_A, completed, chosen)
        add_to_B, completed_B = split_completed(add_to_B, completed, chosen)
        for provider, done in ((a, completed_A), (b, completed_B)):
            if done:
                emit("debug", msg="progress.completed_skipped", feature=feature, dst=provider, skipped=len(done))
    if feature == "progress" and any((add_to_A, add_to_B, upd_to_A, upd_to_B)):
        playing = playing_tokens(getattr(getattr(ctx, "state_store", None), "base_path", None))
        if playing:
            add_to_A, playing_add_A = split_playing(add_to_A, playing)
            add_to_B, playing_add_B = split_playing(add_to_B, playing)
            upd_to_A, playing_upd_A = split_playing(upd_to_A, playing)
            upd_to_B, playing_upd_B = split_playing(upd_to_B, playing)
            playing_A = [("add", playing_add_A), ("update", playing_upd_A)]
            playing_B = [("add", playing_add_B), ("update", playing_upd_B)]
            for provider, groups_playing in ((a, playing_A), (b, playing_B)):
                playing_count = sum(len(skipped) for _, skipped in groups_playing)
                if playing_count:
                    emit("debug", msg="progress.playing_now_skipped", feature=feature, dst=provider, skipped=playing_count)
    if completed_A:
        playing_A.append(("add", completed_A))
    if completed_B:
        playing_B.append(("add", completed_B))

    emit("two:plan", a=a, b=b, feature=feature,
         add_to_A=len(add_to_A), add_to_B=len(add_to_B),
         upd_to_A=len(upd_to_A), upd_to_B=len(upd_to_B),
         rem_from_A=len(rem_from_A), rem_from_B=len(rem_from_B))
    cancelled = cancelled or bool(cancel_requested())

    if not (cancelled or dry_run_flag or a_down or b_down or A_suspect or B_suspect):
        for provider, matched, items, instance in ((a, matched_history_to_A, B_eff, a_cfg.get("_cw_provider_instance")), (b, matched_history_to_B, A_eff, b_cfg.get("_cw_provider_instance"))):
            if matched:
                resolved = clear_matched_history_retries(provider, matched, instance=instance)
                if resolved:
                    resolved_items = {key: items[event_key] for key, event_key in resolved.items()}
                    _emit_item_resolutions(emit, provider, feature, pair_key, resolved, resolved_items, instance=instance)
        for provider, skipped, instance in ((a, library_skipped_A, a_cfg.get("_cw_provider_instance")), (b, library_skipped_B, b_cfg.get("_cw_provider_instance"))):
            if not skipped:
                continue
            try:
                cleared = clear_library_skipped(provider, feature, [it for it, _reason in skipped], instance=instance)
                if cleared.get("count"):
                    emit("debug", msg="library_only.unresolved_cleared", feature=feature, dst=provider, count=cleared["count"])
            except Exception:
                pass

    review = getattr(ctx, "interactive", None)
    held_A: dict[str, Any] = {}
    held_B: dict[str, Any] = {}
    if review is not None:
        review.discover_notice(feature, a, src_inst, a_cfg)
        review.discover_notice(feature, b, dst_inst, b_cfg)
        planned_A, planned_B = list(add_to_A), list(add_to_B)
        args_A = dict(source=b, source_instance=dst_inst, before=A_eff, down=a_down)
        args_B = dict(source=a, source_instance=src_inst, before=B_eff, down=b_down)
        if feature == "progress":
            def held_key(it: Mapping[str, Any]) -> str:
                return _sync_key(_sync_minimal(it))
            add_to_A, held_A = hold_previous_skips(add_to_A, previous_skips(ctx.state_store, feature, (a, src_inst)), held_key) if add_to_A else (add_to_A, {})
            add_to_B, held_B = hold_previous_skips(add_to_B, previous_skips(ctx.state_store, feature, (b, dst_inst)), held_key) if add_to_B else (add_to_B, {})
            for provider, instance, args, held in ((a, src_inst, args_A, held_A), (b, dst_inst, args_B, held_B)):
                review.excluded(feature, provider, instance, "add", [(item, reason) for item, (_, reason) in held.values()],
                                result="skipped", labelled=True, **args)
        review.excluded(feature, a, src_inst, "add", library_skipped_A, **args_A)
        review.excluded(feature, b, dst_inst, "add", library_skipped_B, **args_B)
        ignored.review(end_A, **args_A)
        ignored.review(end_B, **args_B)
        for provider, instance, args, groups_skipped in (
            (a, src_inst, args_A, (("add", unknown_add_to_A), ("update", unknown_upd_to_A), ("remove", unknown_rem_from_A))),
            (b, dst_inst, args_B, (("add", unknown_add_to_B), ("update", unknown_upd_to_B), ("remove", unknown_rem_from_B))),
        ):
            for operation, skipped in groups_skipped:
                review.excluded(feature, provider, instance, operation, skipped, result="skipped", **args)
        for provider, instance, args, groups_playing in ((a, src_inst, args_A, playing_A), (b, dst_inst, args_B, playing_B)):
            for operation, skipped in groups_playing:
                review.excluded(feature, provider, instance, operation, skipped, result="skipped", labelled=True, **args)
        review.excluded(feature, a, src_inst, "add", [*same_watch_A, *watched_A], result="skipped", labelled=True, **args_A)
        review.excluded(feature, b, dst_inst, "add", [*same_watch_B, *watched_B], result="skipped", labelled=True, **args_B)
        add_to_A = review.filter(feature, a, src_inst, "add", add_to_A, **args_A)
        add_to_B = review.filter(feature, b, dst_inst, "add", add_to_B, **args_B)
        upd_to_A = review.filter(feature, a, src_inst, "update", upd_to_A, **args_A)
        upd_to_B = review.filter(feature, b, dst_inst, "update", upd_to_B, **args_B)
        rem_from_A = review.filter(feature, a, src_inst, "remove", rem_from_A, **args_A)
        rem_from_B = review.filter(feature, b, dst_inst, "remove", rem_from_B, **args_B)
        if not review.preview:
            emit("plan:selected", feature=feature, count=len(add_to_A) + len(add_to_B) + len(upd_to_A) + len(upd_to_B) + len(rem_from_A) + len(rem_from_B))
        if review.preview:
            if (a_tags_dropped or b_tags_dropped) and not (a_down or b_down):
                view_A = groups.restore(0, A_eff)
                view_B = groups.restore(1, {path_native_keys_B.get(key, key): item for key, item in B_eff.items()})

                def _with_planned(view: Mapping[str, Any], planned: list[dict[str, Any]]) -> dict[str, Any]:
                    out = dict(view)
                    for n, it in enumerate(planned):
                        out.setdefault(_sync_key(_sync_minimal(it)) or f"planned:{n}", it)
                    return out

                if a_tags_dropped:
                    preview_dropped_tags(
                        review=review, src=a, src_inst=src_inst, dst=b, dst_inst=dst_inst, src_cfg=a_cfg, dst_ops=bops,
                        feature=feature, source=view_A, source_tokens=tag_tokens_A, target=_with_planned(view_B, planned_B),
                        target_tokens=lambda: tag_tokens_B or dropped_B or _load_provider_dropped_tokens(bops, b_cfg), down=b_down, ignored=ignored.rules,
                    )
                if b_tags_dropped:
                    preview_dropped_tags(
                        review=review, src=b, src_inst=dst_inst, dst=a, dst_inst=src_inst, src_cfg=b_cfg, dst_ops=aops,
                        feature=feature, source=view_B, source_tokens=tag_tokens_B, target=_with_planned(view_A, planned_A),
                        target_tokens=lambda: tag_tokens_A or dropped_A or _load_provider_dropped_tokens(aops, a_cfg), down=a_down, ignored=ignored.rules,
                    )
            if reset_plan and not (a_down or b_down or A_suspect or B_suspect):
                reset_plan.unwatch = reset_plan.settle(planned_B if reset_plan.server_side == 1 else planned_A,
                                                       alias=_alias_index, find=_find_in_idx,
                                                       unblocked=lambda items: ignored.without(_filter_manual_block(items, manual_blocks)))
                preview_reset_unwatches(reset_plan, review=review, feature=feature, dst_inst=reset_dst_inst,
                                        src_inst=reset_src_inst, down=reset_down)
            if continue_watching_requested(feature, fcfg) and not (a_down or b_down or A_suspect or B_suspect):
                sync_continue_watching_removals(ctx.state_store, src=(a, src_inst, aops, a_cfg),
                                                dst=(b, dst_inst, bops, b_cfg), two_way=True,
                                                dry_run=True, emit=emit, fcfg=fcfg, blocked=manual_blocks, ignored=ignored.rules, review=review)
            return {"cancelled": cancelled, "unknown_date_skipped": unknown_skipped, "library_skipped": len(library_skipped_A) + len(library_skipped_B)}

    B_eff = {path_native_keys_B.get(key, key): item for key, item in B_eff.items()}
    A_eff, B_eff = groups.restore(0, A_eff), groups.restore(1, B_eff)
    tag_source_A = dict(A_eff) if a_tags_dropped else {}
    tag_source_B = dict(B_eff) if b_tags_dropped else {}

    if not dry_run_flag:
        ignored.written(clear_unresolved, {end_A: a_cfg.get("_cw_provider_instance"), end_B: b_cfg.get("_cw_provider_instance")}, cancelled=bool(cancelled))

    resA_rem: dict[str, Any] = {"ok": True, "count": 0}
    resB_rem: dict[str, Any] = {"ok": True, "count": 0}
    eff_rem_A = 0
    eff_rem_B = 0
    remove_unresolved_A = 0
    remove_unresolved_B = 0
    remA_keys = [_sync_key(_sync_minimal(it)) for it in (rem_from_A or []) if _sync_key(_sync_minimal(it))]
    remB_keys = [_sync_key(_sync_minimal(it)) for it in (rem_from_B or []) if _sync_key(_sync_minimal(it))]

    def _mark_tombs(items: list[dict[str, Any]]) -> None:
        try:
            now_ts = int(_t.time())
            tomb = ctx.state_store.load_tomb() or {}
            ks = tomb.setdefault("keys", {})

            tokens = set()
            for it in (items or []):
                try:
                    ck = _sync_key(_sync_minimal(it))
                    if feature == "history" and history_event_mode:
                        if ck:
                            tokens.add(ck)
                    else:
                        tokens.update(media_tombstone_tokens(it, ck))
                except Exception:
                    continue

            for tok in tokens:
                ks.setdefault(f"{feature}:{pair_key}|{tok}", now_ts)

            ctx.state_store.save_tomb(tomb)
            emit("debug", msg="tombstones.marked", feature=feature,
                 added=len(tokens), scope="pair")
        except Exception:
            pass

    if rem_from_A and not cancelled:
        if a_down:
            record_unresolved(a, feature, rem_from_A, hint="provider_down:remove", instance=a_cfg.get("_cw_provider_instance"))
            remove_unresolved_A = len(set(remA_keys))
            emit("writes:skipped", dst=a, feature=feature, reason="provider_down", op="remove", count=len(rem_from_A), instance=src_inst)
        else:
            emit("two:apply:remove:A:start", dst=a, feature=feature, count=len(rem_from_A))
            resA_rem = apply_remove(
                dst_ops=aops, cfg=a_cfg, dst_name=a, feature=feature, items=rem_from_A,
                dry_run=dry_run_flag, emit=emit, dbg=dbg,
                chunk_size=effective_chunk_size(a), chunk_pause_ms=_pause_for(a, src_inst),
            )
            decA_rem = compute_effective_remove(
                attempted_keys=remA_keys,
                provider_confirmed_count=_confirmed(resA_rem),
                provider_confirmed_keys=[str(x) for x in ((resA_rem or {}).get("confirmed_keys") or []) if x],
                provider_unresolved_count=int((resA_rem or {}).get("unresolved", 0)),
                provider_errors=int((resA_rem or {}).get("errors", 0)),
            )
            okA_keys = list(decA_rem["success_keys"])
            eff_rem_A = len(okA_keys)
            remove_unresolved_A = max(int((resA_rem or {}).get("unresolved", 0)), len(decA_rem["failed_keys"]))
            rem_items_A = {_sync_key(_sync_minimal(it)): _sync_minimal(it) for it in (rem_from_A or []) if isinstance(it, Mapping)}
            review_unresolved_A.update({k: rem_items_A.get(k) for k in decA_rem["failed_keys"]})
            if okA_keys and not dry_run_flag:
                okA_set = set(okA_keys)
                for k in okA_keys:
                    A_eff.pop(k, None)
                _mark_tombs([it for it in rem_from_A if _sync_key(_sync_minimal(it)) in okA_set])
                _bust_snapshot(a)
                clear_unresolved(a, feature, okA_keys, instance=a_cfg.get("_cw_provider_instance"))
            if decA_rem["failed_keys"] and not dry_run_flag:
                failA = set(decA_rem["failed_keys"])
                record_unresolved(
                    a, feature,
                    [it for it in rem_from_A if _sync_key(_sync_minimal(it)) in failA],
                    hint="two:apply:remove:unconfirmed", instance=a_cfg.get("_cw_provider_instance"),
                )

            emit("two:apply:remove:A:done", dst=a, feature=feature,
                 count=eff_rem_A,
                 attempted=int(resA_rem.get("attempted", 0)),
                 removed=eff_rem_A,
                 skipped=int(resA_rem.get("skipped", 0)),
                 unresolved=remove_unresolved_A,
                 errors=int(resA_rem.get("errors", 0)),
                 result=resA_rem)
            cancelled = bool((resA_rem or {}).get("cancelled")) or bool(cancel_requested())

    if rem_from_B and not cancelled:
        if b_down:
            record_unresolved(b, feature, rem_from_B, hint="provider_down:remove", instance=b_cfg.get("_cw_provider_instance"))
            remove_unresolved_B = len(set(remB_keys))
            emit("writes:skipped", dst=b, feature=feature, reason="provider_down", op="remove", count=len(rem_from_B), instance=dst_inst)
        else:
            emit("two:apply:remove:B:start", dst=b, feature=feature, count=len(rem_from_B))
            resB_rem = apply_remove(
                dst_ops=bops, cfg=b_cfg, dst_name=b, feature=feature, items=rem_from_B,
                dry_run=dry_run_flag, emit=emit, dbg=dbg,
                chunk_size=effective_chunk_size(b), chunk_pause_ms=_pause_for(b, dst_inst),
            )
            decB_rem = compute_effective_remove(
                attempted_keys=remB_keys,
                provider_confirmed_count=_confirmed(resB_rem),
                provider_confirmed_keys=[str(x) for x in ((resB_rem or {}).get("confirmed_keys") or []) if x],
                provider_unresolved_count=int((resB_rem or {}).get("unresolved", 0)),
                provider_errors=int((resB_rem or {}).get("errors", 0)),
            )
            okB_keys = list(decB_rem["success_keys"])
            eff_rem_B = len(okB_keys)
            remove_unresolved_B = max(int((resB_rem or {}).get("unresolved", 0)), len(decB_rem["failed_keys"]))
            rem_items_B = {_sync_key(_sync_minimal(it)): _sync_minimal(it) for it in (rem_from_B or []) if isinstance(it, Mapping)}
            review_unresolved_B.update({k: rem_items_B.get(k) for k in decB_rem["failed_keys"]})
            if okB_keys and not dry_run_flag:
                okB_set = set(okB_keys)
                for k in okB_keys:
                    B_eff.pop(k, None)
                _mark_tombs([it for it in rem_from_B if _sync_key(_sync_minimal(it)) in okB_set])
                _bust_snapshot(b)
                clear_unresolved(b, feature, okB_keys, instance=b_cfg.get("_cw_provider_instance"))
            if decB_rem["failed_keys"] and not dry_run_flag:
                failB = set(decB_rem["failed_keys"])
                record_unresolved(
                    b, feature,
                    [it for it in rem_from_B if _sync_key(_sync_minimal(it)) in failB],
                    hint="two:apply:remove:unconfirmed", instance=b_cfg.get("_cw_provider_instance"),
                )

            emit("two:apply:remove:B:done", dst=b, feature=feature,
                 count=eff_rem_B,
                 attempted=int(resB_rem.get("attempted", 0)),
                 removed=eff_rem_B,
                 skipped=int(resB_rem.get("skipped", 0)),
                 unresolved=remove_unresolved_B,
                 errors=int(resB_rem.get("errors", 0)),
                 result=resB_rem)
            cancelled = bool((resB_rem or {}).get("cancelled")) or bool(cancel_requested())

    resA_add: dict[str, Any] = {"ok": True, "count": 0}
    resB_add: dict[str, Any] = {"ok": True, "count": 0}
    resA_upd: dict[str, Any] = {"ok": True, "count": 0}
    resB_upd: dict[str, Any] = {"ok": True, "count": 0}
    eff_upd_A = 0
    eff_upd_B = 0
    eff_add_A = 0
    eff_add_B = 0
    post_apply_A_res: dict[str, Any] | None = None
    post_apply_B_res: dict[str, Any] | None = None
    unresolved_new_A_total = 0
    unresolved_new_B_total = 0

    if upd_to_A and not cancelled:
        if a_down:
            record_unresolved(a, feature, upd_to_A, hint="provider_down:update", instance=a_cfg.get("_cw_provider_instance"))
            emit("writes:skipped", dst=a, feature=feature, reason="provider_down", op="update", count=len(upd_to_A), instance=src_inst)
            unresolved_new_A_total += len(upd_to_A)
        else:
            emit("two:apply:update:A:start", dst=a, feature=feature, count=len(upd_to_A))
            unresolved_before_A = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
            resA_upd = apply_update(
                dst_ops=aops, cfg=a_cfg, dst_name=a, feature=feature, items=upd_to_A,
                dry_run=dry_run_flag, emit=emit, dbg=dbg,
                chunk_size=effective_chunk_size(a), chunk_pause_ms=_pause_for(a, src_inst),
            )
            unresolved_after_A = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
            prov_unresolved_keys_A_raw = (resA_upd or {}).get("unresolved_keys")
            prov_unresolved_keys_A: list[str] = (
                [str(x) for x in prov_unresolved_keys_A_raw if x] if isinstance(prov_unresolved_keys_A_raw, list) else []
            )
            new_unresolved_A = (unresolved_after_A - unresolved_before_A) | (set(prov_unresolved_keys_A) - unresolved_before_A)
            unresolved_new_A_total += len(new_unresolved_A)
            upd_items_A = {_sync_key(it): it for it in upd_to_A if isinstance(it, Mapping)}
            reported_A = (unresolved_after_A | set(prov_unresolved_keys_A)) & set(upd_items_A)
            review_unresolved_A.update({k: upd_items_A.get(k) for k in new_unresolved_A | reported_A})
            repeat_unresolved_A.update(reported_A - new_unresolved_A)
            eff_upd_A = int((resA_upd or {}).get("confirmed", (resA_upd or {}).get("count", 0)) or 0)
            if eff_upd_A and not dry_run_flag:
                upd_map_A = {(_ck(_minimal(it)) or ""): _minimal(it) for it in upd_to_A}
                confirmed_keys_A = [str(x) for x in ((resA_upd or {}).get("confirmed_keys") or []) if x]
                keys_to_write_A = confirmed_keys_A if confirmed_keys_A else (list(upd_map_A.keys()) if eff_upd_A >= len(upd_map_A) else [])
                for k in keys_to_write_A:
                    v = upd_map_A.get(k)
                    if v:
                        A_eff[k] = v
                if keys_to_write_A:
                    _bust_snapshot(a)
            if feature == "history" and history_event_mode and not dry_run_flag:
                confirmed_redates["A"] = list((resA_upd or {}).get("confirmed_keys") or [])
                if apply_confirmed_redates(A_eff, upd_to_A, confirmed_redates["A"], _sync_key):
                    _bust_snapshot(a)
            emit("two:apply:update:A:done", dst=a, feature=feature,
                 count=eff_upd_A,
                 attempted=int(resA_upd.get("attempted", 0)),
                 updated=eff_upd_A,
                 skipped=int(resA_upd.get("skipped", 0)),
                 unresolved=int(resA_upd.get("unresolved", 0)),
                 errors=int(resA_upd.get("errors", 0)),
                 result=resA_upd)
            cancelled = bool((resA_upd or {}).get("cancelled")) or bool(cancel_requested())

    if upd_to_B and not cancelled:
        if b_down:
            record_unresolved(b, feature, upd_to_B, hint="provider_down:update", instance=b_cfg.get("_cw_provider_instance"))
            emit("writes:skipped", dst=b, feature=feature, reason="provider_down", op="update", count=len(upd_to_B), instance=dst_inst)
            unresolved_new_B_total += len(upd_to_B)
        else:
            emit("two:apply:update:B:start", dst=b, feature=feature, count=len(upd_to_B))
            unresolved_before_B = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
            resB_upd = apply_update(
                dst_ops=bops, cfg=b_cfg, dst_name=b, feature=feature, items=upd_to_B,
                dry_run=dry_run_flag, emit=emit, dbg=dbg,
                chunk_size=effective_chunk_size(b), chunk_pause_ms=_pause_for(b, dst_inst),
            )
            unresolved_after_B = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
            prov_unresolved_keys_B_raw = (resB_upd or {}).get("unresolved_keys")
            prov_unresolved_keys_B: list[str] = (
                [str(x) for x in prov_unresolved_keys_B_raw if x] if isinstance(prov_unresolved_keys_B_raw, list) else []
            )
            new_unresolved_B = (unresolved_after_B - unresolved_before_B) | (set(prov_unresolved_keys_B) - unresolved_before_B)
            unresolved_new_B_total += len(new_unresolved_B)
            upd_items_B = {_sync_key(it): it for it in upd_to_B if isinstance(it, Mapping)}
            reported_B = (unresolved_after_B | set(prov_unresolved_keys_B)) & set(upd_items_B)
            review_unresolved_B.update({k: upd_items_B.get(k) for k in new_unresolved_B | reported_B})
            repeat_unresolved_B.update(reported_B - new_unresolved_B)
            eff_upd_B = int((resB_upd or {}).get("confirmed", (resB_upd or {}).get("count", 0)) or 0)
            if eff_upd_B and not dry_run_flag:
                upd_map_B = {(_ck(_minimal(it)) or ""): _minimal(it) for it in upd_to_B}
                confirmed_keys_B = [str(x) for x in ((resB_upd or {}).get("confirmed_keys") or []) if x]
                keys_to_write_B = confirmed_keys_B if confirmed_keys_B else (list(upd_map_B.keys()) if eff_upd_B >= len(upd_map_B) else [])
                for k in keys_to_write_B:
                    v = upd_map_B.get(k)
                    if v:
                        B_eff[k] = v
                if keys_to_write_B:
                    _bust_snapshot(b)
            if feature == "history" and history_event_mode and not dry_run_flag:
                confirmed_redates["B"] = list((resB_upd or {}).get("confirmed_keys") or [])
                if apply_confirmed_redates(B_eff, upd_to_B, confirmed_redates["B"], _sync_key):
                    _bust_snapshot(b)
            emit("two:apply:update:B:done", dst=b, feature=feature,
                 count=eff_upd_B,
                 attempted=int(resB_upd.get("attempted", 0)),
                 updated=eff_upd_B,
                 skipped=int(resB_upd.get("skipped", 0)),
                 unresolved=int(resB_upd.get("unresolved", 0)),
                 errors=int(resB_upd.get("errors", 0)),
                 result=resB_upd)
            cancelled = bool((resB_upd or {}).get("cancelled")) or bool(cancel_requested())

    skipped_absent_A: dict[str, tuple[str, str]] = {k: hit for k, (_, hit) in held_A.items()}
    skipped_absent_B: dict[str, tuple[str, str]] = {k: hit for k, (_, hit) in held_B.items()}
    skipped_absent_A.update({k: (progress_mark(it), why) for it, why in completed_A if (k := _sync_key(_sync_minimal(it))) and not _present(A_eff, A_alias, it)})
    skipped_absent_B.update({k: (progress_mark(it), why) for it, why in completed_B if (k := _sync_key(_sync_minimal(it))) and not _present(B_eff, B_alias, it)})
    if add_to_A and not cancelled:
        if a_down:
            record_unresolved(a, feature, add_to_A, hint="provider_down:add", instance=a_cfg.get("_cw_provider_instance"))
            emit("writes:skipped", dst=a, feature=feature, reason="provider_down", op="add", count=len(add_to_A), instance=src_inst)
            unresolved_new_A_total += len(add_to_A)
        else:
            emit("two:apply:add:A:start", dst=a, feature=feature, count=len(add_to_A))
            unresolved_before_A = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
            _ = set(load_blackbox_keys(a, feature, pair=pair_key, instance=a_cfg.get("_cw_provider_instance")) or [])
            attempted_A: list[str] = []
            seen_A: set[str] = set()
            k2i_A: dict[str, Any] = {}
            for it in add_to_A:
                k = _sync_key(_sync_minimal(it))
                if not k or k in seen_A:
                    continue
                seen_A.add(k)
                attempted_A.append(k)
                k2i_A[k] = _sync_minimal(it)
            
            resA_add = apply_add(
                dst_ops=aops, cfg=a_cfg, dst_name=a, feature=feature, items=add_to_A,
                dry_run=dry_run_flag, emit=emit, dbg=dbg,
                chunk_size=effective_chunk_size(a), chunk_pause_ms=_pause_for(a, src_inst),
            )
            unresolved_after_A = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
            prov_unresolved_keys_A_raw = (resA_add or {}).get("unresolved_keys")
            prov_unresolved_keys_A: list[str] = (
                [str(x) for x in prov_unresolved_keys_A_raw if x] if isinstance(prov_unresolved_keys_A_raw, list) else []
            )
            prov_unresolved_set_A: set[str] = set(prov_unresolved_keys_A)

            new_unresolved_A = (unresolved_after_A - unresolved_before_A) | (prov_unresolved_set_A - unresolved_before_A)
            still_unresolved_A = current_attempt_unresolved_keys(
                attempted_A,
                unresolved_before_A,
                unresolved_after_A,
                prov_unresolved_set_A,
            )
            unresolved_new_A_total += len(still_unresolved_A)
            review_unresolved_A.update({k: k2i_A.get(k) for k in still_unresolved_A})
   
            prov_confirmed_keys_A_raw = (resA_add or {}).get("confirmed_keys")
            prov_skipped_keys_A_raw = (resA_add or {}).get("skipped_keys")

            prov_confirmed_keys_A: list[str] = (
                [str(x) for x in prov_confirmed_keys_A_raw if x] if isinstance(prov_confirmed_keys_A_raw, list) else []
            )
            prov_skipped_keys_A: list[str] = (
                [str(x) for x in prov_skipped_keys_A_raw if x] if isinstance(prov_skipped_keys_A_raw, list) else []
            )

            skipped_keys_A: set[str] = set(prov_skipped_keys_A)

            have_exact_keys_A = bool(prov_confirmed_keys_A or prov_skipped_keys_A)
            if have_exact_keys_A:
                attempted_set_A = set(attempted_A)
                confirmed_A = [k for k in prov_confirmed_keys_A if k in attempted_set_A]
            else:
                confirmed_A = [k for k in attempted_A if k not in still_unresolved_A]

        
            if verify_after_write and _apply_verify_after_write_supported(aops):
                try:
                    unresolved_again = set(load_unresolved_keys(a, feature, cross_features=_cross_feature_unresolved(feature), instance=a_cfg.get("_cw_provider_instance")) or [])
                    if have_exact_keys_A:
                        unresolved_again -= unresolved_before_A
                    confirmed_A = [k for k in confirmed_A if k not in unresolved_again]
                except Exception:
                    pass

            _decision_A = compute_effective_add(
                attempted_keys=attempted_A,
                prov_confirmed=_confirmed(resA_add),
                confirmed_keys=confirmed_A,
                still_unresolved=still_unresolved_A,
                skipped_keys=skipped_keys_A,
                have_exact_keys=have_exact_keys_A,
                verify_after_write=verify_after_write,
                provider_skipped=bool((resA_add or {}).get("skipped")),
                deferred_keys=(resA_add or {}).get("deferred_keys", []),
                uncertain_keys=(resA_add or {}).get("uncertain_keys", []),
                cancelled=bool((resA_add or {}).get("cancelled")),
            )
            prov_count_A = _decision_A["prov_confirmed"]
            eff_add_A = _decision_A["effective"]
            ambiguous_partial_A = _decision_A["ambiguous_partial"]
            success_A = _decision_A["success_keys"]
            failed_A = _decision_A["failed_keys"]

            if eff_add_A != prov_count_A and not have_exact_keys_A:
                dbg("two:apply:add:corrected", dst=a, feature=feature,
                    provider_count=prov_count_A, effective=eff_add_A, newly_unresolved=len(new_unresolved_A))

            try:
                if failed_A and not ambiguous_partial_A and not dry_run_flag:
                    _bb_A = record_attempts(a, feature, failed_A,
                        reason="two:apply:add:failed", op="add",
                        pair=pair_key, cfg=cfg, instance=a_cfg.get("_cw_provider_instance"))
                    promoted_A = {str(x) for x in ((_bb_A or {}).get("promoted_keys") or []) if x}
                    failed_items_A = [k2i_A[k] for k in failed_A if k in k2i_A and k not in promoted_A]
                    if failed_items_A:
                        record_unresolved(a, feature, failed_items_A, hint="apply:add:failed", instance=a_cfg.get("_cw_provider_instance"))
                    if promoted_A:
                        clear_unresolved(a, feature, promoted_A, instance=a_cfg.get("_cw_provider_instance"))
                        
                    _emit_item_failures(emit, a, feature, pair_key, failed_A, k2i_A, _bb_A, instance=a_cfg.get("_cw_provider_instance"), failure_details=(resA_add or {}).get("failure_details", {}))
               
                if success_A and not dry_run_flag:
                    record_success(a, feature, success_A, pair=pair_key, cfg=cfg, instance=a_cfg.get("_cw_provider_instance"))
                    clear_unresolved(a, feature, success_A, instance=a_cfg.get("_cw_provider_instance"))
                    unresolved_new_A_total = max(0, unresolved_new_A_total - len(set(success_A) & set(still_unresolved_A)))
                    for k in success_A:
                        review_unresolved_A.pop(k, None)
                    resolved_A = [k for k in success_A if k in unresolved_before_A]
                    if resolved_A:
                        _emit_item_resolutions(emit, a, feature, pair_key, resolved_A, k2i_A, instance=a_cfg.get("_cw_provider_instance"))
                    clear_items_for_feature(
                        ctx.state_store,
                        dbg,
                        feature,
                        [k2i_A[k] for k in success_A if k in k2i_A],
                        pair=pair_key,
                    )
                if use_phantoms and 'guardA' in locals() and guardA and success_A and not dry_run_flag:
                    guardA.record_success(set(success_A) - set((resA_add or {}).get("cloud_confirmed_keys") or []))
            except Exception:
                pass
            
            baseline_keys_A = select_baseline_keys(success_A, resA_add)
            baseline_writes_A = resolve_baseline_writes(baseline_keys_A, k2i_A, resA_add)
            if baseline_writes_A and not dry_run_flag:
                for dk, item in baseline_writes_A:
                    A_eff[dk] = item
                _bust_snapshot(a)
            if feature == "progress" and skipped_keys_A:
                alias_skip_A = _alias_index(A_eff)
                sent_A = {_sync_key(_sync_minimal(it)): it for it in add_to_A}
                reasons_A = (resA_add or {}).get("skipped_reasons") or {}
                skipped_absent_A.update({k: (progress_mark(sent_A.get(k) or {}), str(reasons_A.get(k) or "")) for k in skipped_keys_A
                                         if k not in A_eff and not (k in k2i_A and _find_in_idx(A_eff, alias_skip_A, k2i_A[k]))})
            post_apply_A_res = resA_add
            emit("two:apply:add:A:done", dst=a, feature=feature,
                 count=_confirmed(resA_add),
                 attempted=int(resA_add.get("attempted", 0)),
                 added=_confirmed(resA_add),
                 skipped=int(resA_add.get("skipped", 0)),
                 unresolved=int(resA_add.get("unresolved", 0)),
                 errors=int(resA_add.get("errors", 0)),
                 result=resA_add)
            cancelled = bool((resA_add or {}).get("cancelled")) or bool(cancel_requested())

    if add_to_B and not cancelled:
        if b_down:
            record_unresolved(b, feature, add_to_B, hint="provider_down:add", instance=b_cfg.get("_cw_provider_instance"))
            emit("writes:skipped", dst=b, feature=feature, reason="provider_down", op="add", count=len(add_to_B), instance=dst_inst)
            unresolved_new_B_total += len(add_to_B)
        else:
            emit("two:apply:add:B:start", dst=b, feature=feature, count=len(add_to_B))
            unresolved_before_B = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
            _ = set(load_blackbox_keys(b, feature, pair=pair_key, instance=b_cfg.get("_cw_provider_instance")) or [])
            attempted_B: list[str] = []
            seen_B: set[str] = set()
            k2i_B: dict[str, Any] = {}
            for it in add_to_B:
                k = _sync_key(_sync_minimal(it))
                if not k or k in seen_B:
                    continue
                seen_B.add(k)
                attempted_B.append(k)
                k2i_B[k] = _sync_minimal(it)
            
            resB_add = apply_add(
                dst_ops=bops, cfg=b_cfg, dst_name=b, feature=feature, items=add_to_B,
                dry_run=dry_run_flag, emit=emit, dbg=dbg,
                chunk_size=effective_chunk_size(b), chunk_pause_ms=_pause_for(b, dst_inst),
            )
            unresolved_after_B = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
            prov_unresolved_keys_B_raw = (resB_add or {}).get("unresolved_keys")
            prov_unresolved_keys_B: list[str] = (
                [str(x) for x in prov_unresolved_keys_B_raw if x] if isinstance(prov_unresolved_keys_B_raw, list) else []
            )
            prov_unresolved_set_B: set[str] = set(prov_unresolved_keys_B)

            new_unresolved_B = (unresolved_after_B - unresolved_before_B) | (prov_unresolved_set_B - unresolved_before_B)
            still_unresolved_B = current_attempt_unresolved_keys(
                attempted_B,
                unresolved_before_B,
                unresolved_after_B,
                prov_unresolved_set_B,
            )
            unresolved_new_B_total += len(still_unresolved_B)
            review_unresolved_B.update({k: k2i_B.get(k) for k in still_unresolved_B})
           
            prov_confirmed_keys_B_raw = (resB_add or {}).get("confirmed_keys")
            prov_skipped_keys_B_raw = (resB_add or {}).get("skipped_keys")

            prov_confirmed_keys_B: list[str] = (
                [str(x) for x in prov_confirmed_keys_B_raw if x] if isinstance(prov_confirmed_keys_B_raw, list) else []
            )
            prov_skipped_keys_B: list[str] = (
                [str(x) for x in prov_skipped_keys_B_raw if x] if isinstance(prov_skipped_keys_B_raw, list) else []
            )

            skipped_keys_B: set[str] = set(prov_skipped_keys_B)

            have_exact_keys_B = bool(prov_confirmed_keys_B or prov_skipped_keys_B)
            if have_exact_keys_B:
                attempted_set_B = set(attempted_B)
                confirmed_B = [k for k in prov_confirmed_keys_B if k in attempted_set_B]
            else:
                confirmed_B = [k for k in attempted_B if k not in still_unresolved_B]

        
            if verify_after_write and _apply_verify_after_write_supported(bops):
                try:
                    unresolved_again = set(load_unresolved_keys(b, feature, cross_features=_cross_feature_unresolved(feature), instance=b_cfg.get("_cw_provider_instance")) or [])
                    if have_exact_keys_B:
                        unresolved_again -= unresolved_before_B
                    confirmed_B = [k for k in confirmed_B if k not in unresolved_again]
                except Exception:
                    pass

            _decision_B = compute_effective_add(
                attempted_keys=attempted_B,
                prov_confirmed=_confirmed(resB_add),
                confirmed_keys=confirmed_B,
                still_unresolved=still_unresolved_B,
                skipped_keys=skipped_keys_B,
                have_exact_keys=have_exact_keys_B,
                verify_after_write=verify_after_write,
                provider_skipped=bool((resB_add or {}).get("skipped")),
                deferred_keys=(resB_add or {}).get("deferred_keys", []),
                uncertain_keys=(resB_add or {}).get("uncertain_keys", []),
                cancelled=bool((resB_add or {}).get("cancelled")),
            )
            prov_count_B = _decision_B["prov_confirmed"]
            eff_add_B = _decision_B["effective"]
            ambiguous_partial_B = _decision_B["ambiguous_partial"]
            success_B = _decision_B["success_keys"]
            failed_B = _decision_B["failed_keys"]

            if eff_add_B != prov_count_B and not have_exact_keys_B:
                dbg("two:apply:add:corrected", dst=b, feature=feature,
                    provider_count=prov_count_B, effective=eff_add_B, newly_unresolved=len(new_unresolved_B))

            try:
                if failed_B and not ambiguous_partial_B and not dry_run_flag:
                    _bb_B = record_attempts(b, feature, failed_B,
                        reason="two:apply:add:failed", op="add",
                        pair=pair_key, cfg=cfg, instance=b_cfg.get("_cw_provider_instance"))
                    promoted_B = {str(x) for x in ((_bb_B or {}).get("promoted_keys") or []) if x}
                    failed_items_B = [k2i_B[k] for k in failed_B if k in k2i_B and k not in promoted_B]
                    if failed_items_B:
                        record_unresolved(b, feature, failed_items_B, hint="apply:add:failed", instance=b_cfg.get("_cw_provider_instance"))
                    if promoted_B:
                        clear_unresolved(b, feature, promoted_B, instance=b_cfg.get("_cw_provider_instance"))
                        
                    _emit_item_failures(emit, b, feature, pair_key, failed_B, k2i_B, _bb_B, instance=b_cfg.get("_cw_provider_instance"), failure_details=(resB_add or {}).get("failure_details", {}))
                
                if success_B and not dry_run_flag:
                    record_success(b, feature, success_B, pair=pair_key, cfg=cfg, instance=b_cfg.get("_cw_provider_instance"))
                    clear_unresolved(b, feature, success_B, instance=b_cfg.get("_cw_provider_instance"))
                    unresolved_new_B_total = max(0, unresolved_new_B_total - len(set(success_B) & set(still_unresolved_B)))
                    for k in success_B:
                        review_unresolved_B.pop(k, None)
                    resolved_B = [k for k in success_B if k in unresolved_before_B]
                    if resolved_B:
                        _emit_item_resolutions(emit, b, feature, pair_key, resolved_B, k2i_B, instance=b_cfg.get("_cw_provider_instance"))
                    clear_items_for_feature(
                        ctx.state_store,
                        dbg,
                        feature,
                        [k2i_B[k] for k in success_B if k in k2i_B],
                        pair=pair_key,
                    )
                if use_phantoms and 'guardB' in locals() and guardB and success_B and not dry_run_flag:
                    guardB.record_success(set(success_B) - set((resB_add or {}).get("cloud_confirmed_keys") or []))
            except Exception:
                pass
            
            baseline_keys_B = select_baseline_keys(success_B, resB_add)
            baseline_writes_B = resolve_baseline_writes(baseline_keys_B, k2i_B, resB_add)
            if baseline_writes_B and not dry_run_flag:
                for dk, item in baseline_writes_B:
                    B_eff[dk] = item
                _bust_snapshot(b)
            if feature == "progress" and skipped_keys_B:
                alias_skip_B = _alias_index(B_eff)
                sent_B = {_sync_key(_sync_minimal(it)): it for it in add_to_B}
                reasons_B = (resB_add or {}).get("skipped_reasons") or {}
                skipped_absent_B.update({k: (progress_mark(sent_B.get(k) or {}), str(reasons_B.get(k) or "")) for k in skipped_keys_B
                                         if k not in B_eff and not (k in k2i_B and _find_in_idx(B_eff, alias_skip_B, k2i_B[k]))})
            post_apply_B_res = resB_add
            emit("two:apply:add:B:done", dst=b, feature=feature,
                 count=_confirmed(resB_add),
                 attempted=int(resB_add.get("attempted", 0)),
                 added=_confirmed(resB_add),
                 skipped=int(resB_add.get("skipped", 0)),
                 unresolved=int(resB_add.get("unresolved", 0)),
                 errors=int(resB_add.get("errors", 0)),
                 result=resB_add)
            cancelled = bool((resB_add or {}).get("cancelled")) or bool(cancel_requested())

    def _post_apply_refresh(prov: str, inst: str, res: dict[str, Any] | None, ops: Any, eff: dict[str, Any], down: bool) -> None:
        if dry_run_flag or down or not needs_post_apply_refresh(res):
            return
        r = res or {}
        emit("post_apply_refresh:start", provider=prov, instance=inst, feature=feature,
             reason="accepted_not_live_confirmed",
             accepted_keys=len(r.get("accepted_keys") or []),
             accepted_not_seen_live_keys=len(r.get("accepted_not_seen_live_keys") or []),
             presence_confirmed_keys=len(r.get("presence_confirmed_keys") or []))
        try:
            refreshed = refresh_destination_after_apply(
                ops=ops, config=pair_endpoint_config(provider_cfg, prov, inst), feature=feature, provider=prov, snap_cache=ctx.snap_cache,
            )
        except Exception:
            refreshed = None
        if refreshed:
            refreshed = take_copy_gaps(refreshed)[0]
        base_update = 0
        if refreshed:
            for rk, rv in refreshed.items():
                if rk not in eff:
                    base_update += 1
                if feature == "collection" and isinstance(eff.get(rk), Mapping) and isinstance(rv, Mapping):
                    merged = dict(eff[rk])
                    for kk, vv in rv.items():
                        if kk in ("ids", "show_ids") and isinstance(merged.get(kk), Mapping) and isinstance(vv, Mapping):
                            ids = dict(merged.get(kk) or {})
                            for idk, idv in vv.items():
                                if ids.get(idk) in (None, "") and idv not in (None, ""):
                                    ids[idk] = idv
                            merged[kk] = ids
                        elif merged.get(kk) in (None, "") and vv not in (None, ""):
                            merged[kk] = vv
                    eff[rk] = merged
                else:
                    eff[rk] = rv
        tk = str(os.environ.get("CW_PLEX_TRACE_KEY", "") or "").strip().lower()
        contains_trace = bool(tk) and any(str(k).split("@", 1)[0].lower() == tk for k in (refreshed or {}))
        emit("post_apply_refresh:done", provider=prov, instance=inst, feature=feature,
             refreshed_count=len(refreshed or {}), first_keys=list(refreshed or {})[:10],
             contains_trace_key=contains_trace, baseline_update_count=base_update)

    if not cancelled:
        _post_apply_refresh(a, src_inst, post_apply_A_res, aops, A_eff, a_down)
        _post_apply_refresh(b, dst_inst, post_apply_B_res, bops, B_eff, b_down)

    if a_tags_dropped and not (cancelled or a_down or b_down):
        apply_dropped_tags(
            src=a, dst=b, src_cfg=a_cfg, dst_ops=bops, dst_cfg=b_cfg, feature=feature,
            source=tag_source_A, source_tokens=tag_tokens_A,
            target=with_written(B_eff, add_to_B, post_apply_B_res, lambda it: _sync_key(_sync_minimal(it))),
            target_tokens=lambda: tag_tokens_B or dropped_B or _load_provider_dropped_tokens(bops, b_cfg),
            dry_run=dry_run_flag, emit=emit, review=review, src_inst=src_inst, dst_inst=dst_inst, ignored=ignored.rules,
        )
    if b_tags_dropped and not (cancelled or a_down or b_down):
        apply_dropped_tags(
            src=b, dst=a, src_cfg=b_cfg, dst_ops=aops, dst_cfg=a_cfg, feature=feature,
            source=tag_source_B, source_tokens=tag_tokens_B,
            target=with_written(A_eff, add_to_A, post_apply_A_res, lambda it: _sync_key(_sync_minimal(it))),
            target_tokens=lambda: tag_tokens_A or dropped_A or _load_provider_dropped_tokens(aops, a_cfg),
            dry_run=dry_run_flag, emit=emit, review=review, src_inst=dst_inst, dst_inst=src_inst, ignored=ignored.rules,
        )

    if continue_watching_requested(feature, fcfg) and not (cancelled or a_down or b_down or A_suspect or B_suspect):
        sync_continue_watching_removals(ctx.state_store, src=(a, src_inst, aops, a_cfg),
                                        dst=(b, dst_inst, bops, b_cfg), two_way=True,
                                        dry_run=dry_run_flag, emit=emit, fcfg=fcfg, blocked=manual_blocks, ignored=ignored.rules, review=review)

    if reset_plan and not (cancelled or a_down or b_down or A_suspect or B_suspect):
        reset_plan.unwatch = reset_plan.settle(add_to_B if reset_plan.server_side == 1 else add_to_A,
                                               alias=_alias_index, find=_find_in_idx,
                                               unblocked=lambda items: ignored.without(_filter_manual_block(items, manual_blocks)))
        apply_reset_unwatches(reset_plan, dst_ops=reset_ops, dst_cfg=reset_cfg, feature=feature, dry_run=dry_run_flag,
                              emit=emit, review=review, src_inst=reset_src_inst, dst_inst=reset_dst_inst)
    if not (cancelled or dry_run_flag) and getattr(ctx, "write_state_json", True):
        record_pair_skips(ctx.state_store, feature, ((a, src_inst), (b, dst_inst)),
                          dropped=set(dropped_A) | set(dropped_B), reset_plan=reset_plan,
                          skipped={end_A: {**skipped_absent_A, **ignored.marks(end_A)}, end_B: {**skipped_absent_B, **ignored.marks(end_B)}} if feature == "progress" else
                          {endpoint: {**same_watch_marks(plays), **watched_title_marks(titles), **ignored.marks(endpoint)} for endpoint, plays, titles in
                           ((end_A, same_watch_A, watched_A), (end_B, same_watch_B, watched_B))},
                          absent=library_absent, emit=emit)

    try:
        if cancelled:
            raise RuntimeError("sync cancelled before checkpoint persistence")
        if not getattr(ctx, "write_state_json", True):
            raise RuntimeError("legacy state persistence disabled")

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

                if v.get("_cw_persist") is False or v.get("_cw_transient") is True or v.get("_cw_skip_persist") is True:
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

        def _commit_checkpoint(pmap, prov, inst, feat, chk):
            if not chk:
                return
            pf = _ensure_pf(pmap, prov, inst, feat)
            pf["checkpoint"] = chk

        # Normalize key drift so state doesn't inflate. History baselines stay provider-native.
        if feature in ("ratings", "progress"):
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
                return out

            def _rekey_to_other(idx0: dict[str, Any], other0: dict[str, Any]) -> dict[str, Any]:
                if not idx0 or not other0:
                    return dict(idx0 or {})

                other_alias = _alias_index(other0)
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
                        out[ck_s] = it
                        continue

                    toks = _match_order(_typed_tokens(it), _match_type(it))
                    mk: str | None = None

                    for tok in toks:
                        if tok.startswith("tmdb:") and tok in other_tmdb:
                            mk = other_tmdb[tok]
                            break
                    if not mk:
                        for tok in toks:
                            if tok.startswith("imdb:") and tok in other_imdb:
                                mk = other_imdb[tok]
                                break
                    if not mk:
                        for tok in toks:
                            if tok.startswith("tvdb:") and tok in other_tvdb:
                                mk = other_tvdb[tok]
                                break

                    if not mk:
                        out[ck_s] = it
                        continue

                    existing = out.get(mk)
                    if isinstance(existing, Mapping):
                        out[mk] = _merge_payload(existing, it)
                    else:
                        out[mk] = dict(it)

                return out

            B_eff = _rekey_to_other(B_eff, A_eff)
        if review is not None:
            if review.retain_deferred(feature, a, src_inst, A_eff, prevA, lambda it: deleted_on_A.get(_event_key(it)) or _sync_key(it)):
                now_cp_A = prev_cp_A
            if review.retain_deferred(feature, b, dst_inst, B_eff, prevB, lambda it: deleted_on_B.get(_event_key(it)) or _sync_key(it)):
                now_cp_B = prev_cp_B
        if planned_redates["B"] and retain_unconfirmed_redates(planned_redates["B"], confirmed_redates["B"], prevA, A_eff,
                                                               _find_history_event_in_idx, _sync_key):
            now_cp_A = prev_cp_A
        if planned_redates["A"] and retain_unconfirmed_redates(planned_redates["A"], confirmed_redates["A"], prevB, B_eff,
                                                               _find_history_event_in_idx, _sync_key):
            now_cp_B = prev_cp_B
        _commit_baseline(provs_block, a, src_inst, feature, specials_keep_A | A_eff, libraries=A_libraries)
        _commit_baseline(provs_block, b, dst_inst, feature, specials_keep_B | B_eff, libraries=B_libraries)
        _commit_checkpoint(provs_block, a, src_inst, feature, now_cp_A)
        _commit_checkpoint(provs_block, b, dst_inst, feature, now_cp_B)

        last_sync_epoch = int(_t.time())
        blocks = {
            (str(a).upper(), str(src_inst or "default"), str(feature).lower()): _ensure_pf(provs_block, a, src_inst, feature),
            (str(b).upper(), str(dst_inst or "default"), str(feature).lower()): _ensure_pf(provs_block, b, dst_inst, feature),
        }
        ctx.state_store.save_feature_blocks(blocks, last_sync_epoch=last_sync_epoch)
        if not dry_run_flag:
            groups.commit([A_eff, B_eff])
            if sides_ready:
                ignored.settle(pair_key)
    except Exception:
        if getattr(ctx.state_store, "pair_scope", None):
            raise

    emit("two:done", a=a, b=b, feature=feature,
         upd_to_A=eff_upd_A, upd_to_B=eff_upd_B,
         adds_to_A=eff_add_A, adds_to_B=eff_add_B,
         rem_from_A=eff_rem_A,
         rem_from_B=eff_rem_B)

    skipped_total = int(resA_upd.get("skipped", 0)) + int(resB_upd.get("skipped", 0)) + \
                    int(resA_add.get("skipped", 0)) + int(resB_add.get("skipped", 0)) + \
                    int(resA_rem.get("skipped", 0)) + int(resB_rem.get("skipped", 0))
    errors_total = int(resA_upd.get("errors", 0)) + int(resB_upd.get("errors", 0)) + \
                   int(resA_add.get("errors", 0)) + int(resB_add.get("errors", 0)) + \
                   int(resA_rem.get("errors", 0)) + int(resB_rem.get("errors", 0))
    a_instance, b_instance = a_cfg.get("_cw_provider_instance"), b_cfg.get("_cw_provider_instance")
    unresolved_A_total = max(0, int(unresolved_new_A_total) + int(remove_unresolved_A)
                             - _account_reviewed(feature, a, a_instance, review_unresolved_A, "unresolved",
                                                 uncounted=repeat_unresolved_A, dry_run=dry_run_flag))
    unresolved_B_total = max(0, int(unresolved_new_B_total) + int(remove_unresolved_B)
                             - _account_reviewed(feature, b, b_instance, review_unresolved_B, "unresolved",
                                                 uncounted=repeat_unresolved_B, dry_run=dry_run_flag))
    blocked_total = max(0, int(blocked_total)
                        - _account_reviewed(feature, a, a_instance, review_blocked_A, "blocked", dry_run=dry_run_flag)
                        - _account_reviewed(feature, b, b_instance, review_blocked_B, "blocked", dry_run=dry_run_flag))
    unresolved_total = unresolved_A_total + unresolved_B_total

    return {
        "ok": True, "feature": feature, "a": a, "b": b,
        "upd_to_A": eff_upd_A, "upd_to_B": eff_upd_B,
        "adds_to_A": eff_add_A, "adds_to_B": eff_add_B,
        "rem_from_A": eff_rem_A,
        "rem_from_B": eff_rem_B,
        "resA_update": resA_upd, "resB_update": resB_upd,
        "resA_add": resA_add, "resB_add": resB_add,
        "resA_remove": resA_rem, "resB_remove": resB_rem,
        "unresolved_to_A": unresolved_A_total,
        "unresolved_to_B": unresolved_B_total,
        "unresolved": unresolved_total,
        "skipped": skipped_total + unknown_skipped,
        "blocked": int(blocked_total),
        "manual_excluded": int(manual_blocked), "ignored": ignored.count,
        "unknown_date_skipped": unknown_skipped,
        "unknown_date_skipped_to_A": len(unknown_add_to_A) + len(unknown_upd_to_A) + len(unknown_rem_from_A),
        "unknown_date_skipped_to_B": len(unknown_add_to_B) + len(unknown_upd_to_B) + len(unknown_rem_from_B),
        "library_skipped": len(library_skipped_A) + len(library_skipped_B),
        "errors": errors_total,
        "cancelled": bool(cancelled or cancel_requested()),
    }

def run_two_way_feature(
    ctx,
    src: str,
    dst: str,
    *,
    feature: str,
    fcfg: Mapping[str, Any],
    health_map: Mapping[str, Any],
) -> dict[str, Any]:

    emit = ctx.emit

    src_inst = normalize_instance_id(os.getenv("CW_PAIR_SRC_INSTANCE"))
    dst_inst = normalize_instance_id(os.getenv("CW_PAIR_DST_INSTANCE"))

    src_u = str(src).upper(); dst_u = str(dst).upper()
    Hs = health_map.get(f"{src_u}#{src_inst}") or health_map.get(src_u) or {}
    Hd = health_map.get(f"{dst_u}#{dst_inst}") or health_map.get(dst_u) or {}

    include_obs_override = None
    if _health_status(Hs) == "down" or _health_status(Hd) == "down":
        include_obs_override = False

    emit("feature:start", src=str(src).upper(), dst=str(dst).upper(), feature=feature)
    res = _two_way_sync(
        ctx, str(src).upper(), str(dst).upper(),
        feature=feature, fcfg=fcfg, health_map=health_map,
        include_observed_override=include_obs_override,
    )
    emit("feature:done", src=str(src).upper(), dst=str(dst).upper(), feature=feature)
    return res
