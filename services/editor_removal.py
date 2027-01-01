# services/editor_removal.py
# CrossWatch - Selective removal of records known to pair sync baselines or the CrossWatch trackers
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar, copy_context
import functools
import hashlib
import json
import logging
import threading
from typing import Any, TypeVar

from fastapi import HTTPException

from cw_platform.access_policy import request_user, user_can_access_instance, user_can_access_pair
from cw_platform import manual_mode
from cw_platform.history_dates import feature_flag
from cw_platform.history_events import (
    EVENT_ID_FIELDS, base_key_from_history_event, history_epoch_from_item, is_history_event_key,
    split_history_event_key,
)
from cw_platform.id_map import canonical_key, unified_keys_from_ids
from cw_platform.local_db import state as sqlite_state
from cw_platform.modules_registry import load_sync_ops
from cw_platform.orchestrator._interactive import config_fingerprint
from cw_platform.orchestrator._applier import apply_remove
from cw_platform.orchestrator._history_copies import COPIES_PROVIDERS, config_with_history_copies
from cw_platform.orchestrator._history_rewatches import (
    collapse_history_latest, config_with_history_rewatches, history_event_matches, history_rewatch_supported,
    history_timestamp_tolerance_seconds,
)
from cw_platform.orchestrator._pairs_oneway import compute_effective_remove
from cw_platform.orchestrator._pairs import _feature_list_for_pair
from cw_platform.pair_scope import pair_feature_scope
from cw_platform.provider_instances import build_provider_config_view, normalize_instance_id
from cw_platform.tracker_store import record_changes
from services import action_jobs
from services.snapshots import _capture_mode_env, _cleanup_feature_enabled, _crosswatch_write_env

LOG = logging.getLogger(__name__)
FEATURES = {"watchlist", "history", "ratings", "progress", "collection"}
LOCAL_ID_NAMESPACES = {"plex", "jellyfin", "emby", "guid", "slug"}

_READS: ContextVar[dict | None] = ContextVar("editor_removal_reads", default=None)
_READS_LOCK = threading.Lock()


def _read_scope(fn):
    @functools.wraps(fn)
    def inner(*args, **kwargs):
        if _READS.get() is not None:
            return fn(*args, **kwargs)
        token = _READS.set({})
        try:
            return fn(*args, **kwargs)
        finally:
            _READS.reset(token)
    return inner


def _event(key, item):
    return is_history_event_key(key) or is_history_event_key(item.get("_cw_event_key"))


def _floppy_watch(item):
    return str(item.get("_floppy_consumption_id") or ""), history_epoch_from_item(item)


def _same_floppy_watch(item, deleted):
    watch_id, epoch = _floppy_watch(item)
    if not deleted[0] or str(item.get("type") or "").lower() == "movie":
        return epoch is not None and epoch == deleted[1]
    return watch_id == deleted[0]


def _tokens(key, item):
    """Typed IDs, with episode coordinates; never match siblings by a bare show ID."""
    typ = str(item.get("type") or "").lower()
    typ = "show" if typ == "tv" else typ
    ids = item.get("ids") if isinstance(item.get("ids"), Mapping) else {}
    show_ids = item.get("show_ids") if isinstance(item.get("show_ids"), Mapping) else {}
    tokens = set()
    if typ in {"episode", "season"}:
        try:
            season = int(item.get("season"))
            episode = int(item.get("episode")) if typ == "episode" else None
        except (TypeError, ValueError):
            return set()
        if season < 0 or (episode is not None and episode < 1):
            return set()
        fragment = f"#s{season:02d}e{episode:02d}" if episode is not None else f"#season:{season}"
        tokens.update(token + fragment for token in unified_keys_from_ids(show_ids or ids))
        if typ == "episode" and show_ids:
            tokens.update(token + fragment for token in unified_keys_from_ids(ids))
    else:
        tokens.update(unified_keys_from_ids(ids))
    base = base_key_from_history_event(key)
    if base and not base.startswith(("title:", "unknown:")) and (typ not in {"episode", "season"} or "#" in base):
        tokens.add(base)
    return {f"{typ}|{token}" for token in tokens}


def _matches(key, item, other_key, other, *, same_account=False, include_viewings=False):
    tokens = _tokens(key, item) & _tokens(other_key, other)
    if not same_account:
        # Server-local IDs are only meaningful within their own account.
        tokens = {token for token in tokens if token.split("|", 1)[1].split(":", 1)[0]
                  not in LOCAL_ID_NAMESPACES}
    if not tokens:
        return False
    # Confirmed status removal also clears that item's locally cached dates.
    return not _event(key, item) and (include_viewings or not _event(other_key, other))


def _viewing_tokens(*, same_account):
    def tokens(item):
        out = set()
        for token in _tokens(str(item.get("_cw_event_key") or ""), item):
            raw = token.split("|", 1)[1]
            if same_account or raw.split(":", 1)[0] not in LOCAL_ID_NAMESPACES:
                out.add(raw)
        return out
    return tokens


def _viewings(records):
    return {str(k): {**v, "_cw_event_key": v.get("_cw_event_key") or k}
            for k, v in records.items() if isinstance(v, Mapping) and _event(k, v)}


def _match_viewings(selected, records, cfg, *, same_account, tolerance=None):
    if not selected or not records:
        return {}
    window = history_timestamp_tolerance_seconds(cfg) if tolerance is None else tolerance
    return history_event_matches(selected, records, _viewing_tokens(same_account=same_account),
                                 tolerance_seconds=window)


def _supports_viewings(provider, ops):
    rewatches = ((ops.capabilities() or {}).get("history") or {}).get("rewatches")
    if isinstance(rewatches, Mapping) and rewatches.get("remove") is False:
        return False
    return history_rewatch_supported(provider, ops, "read") and history_rewatch_supported(provider, ops, "write")


class _RecordIndex:
    def __init__(self, records):
        self.records = records
        self.tokens = {}
        for key, item in records.items():
            if isinstance(item, Mapping):
                for token in _tokens(key, item):
                    self.tokens.setdefault(token, set()).add(key)

    def matches(self, key, item, *, same_account=False):
        candidates = set()
        for token in _tokens(key, item):
            candidates.update(self.tokens.get(token, ()))
        return [(key2, self.records[key2]) for key2 in sorted(candidates)
                if _matches(key, item, key2, self.records[key2], same_account=same_account)]


def _items(state, provider, instance, feature):
    node = (state.get("providers") or {}).get(provider) or {}
    if instance != "default":
        node = (node.get("instances") or {}).get(instance) or {}
    return ((node.get(feature) or {}).get("baseline") or {}).get("items") or {}


def _selection(payload, request):
    from api import editorAPI as api

    user = request_user(request)
    if user and not user.get("is_admin") and not (user.get("permissions") or {}).get("write"):
        raise HTTPException(403, "Write permission required")
    feature = str(payload.get("kind") or "").lower()
    if feature not in FEATURES:
        raise HTTPException(400, "Unsupported feature")
    raw = payload.get("items")
    if not isinstance(raw, list) or not raw:
        raise HTTPException(400, "Select at least one row")
    selected = []
    seen = set()
    for row in raw:
        item = api._normalize_send_item(row, feature, operation="remove")
        if not item:
            raise HTTPException(400, "Invalid removal selection")
        key = str(item.get("key") or item.get("_cw_event_key") or canonical_key(item))
        if _event(key, item):
            if feature != "history":
                key = base_key_from_history_event(item.get("_cw_event_key") or key)
                item = _status_item(item)
                item["key"] = key
            else:
                key = str(item.get("_cw_event_key") or key).strip().lower()
                item["_cw_event_key"] = key
        if not _tokens(key, item):
            raise HTTPException(400, "Selected rows need an identifiable movie, show or episode")
        if key in seen:
            continue
        seen.add(key)
        selected.append((key, item))
    return feature, selected


def _status_item(item):
    out = dict(item)
    for field in (*EVENT_ID_FIELDS, "_mdblist_play_id", "play_id", "watched_at", "_cw_event_key", "_cw_rewatch_sync"):
        out.pop(field, None)
    return out


def _can_remove(ops, feature, key, item, *, viewing=False):
    if not _cleanup_feature_enabled(ops, feature) and not feature_flag(ops, feature, "direct_remove"):
        return False
    caps = (ops.capabilities() or {}).get(feature) or {}
    types = caps.get("types") or {}
    typ = str(item.get("type") or "").lower()
    type_key = {"movie": "movies", "show": "shows", "tv": "shows", "season": "seasons", "episode": "episodes"}.get(typ)
    if type_key in types and not types[type_key]:
        return False
    if feature == "history" and _event(key, item) != viewing:
        return False
    return True


def _add_live_records(cfg, feature, selected, targets, entry, *, same_account=True):
    provider, instance = entry["provider"], entry["instance"]
    ops = load_sync_ops(provider)
    view = build_provider_config_view(cfg, provider, instance)
    titles = [(index, key, item) for index, (key, item) in enumerate(selected) if not _event(key, item)]
    events = {key: (index, item) for index, (key, item) in enumerate(selected) if _event(key, item)}

    def target():
        return targets.setdefault((provider, instance), {**entry, "records": {}, "viewings": {}, "rows": set()})

    try:
        if titles:
            saved = None if provider in DIRECT_REMOVE_LIVE_MATCH else _saved_state(provider, instance, feature)
            current = _RecordIndex(collapse_history_latest(saved) if feature == "history" else saved) if saved else None
            if current is None or any(len(current.matches(key, item, same_account=same_account)) != 1 for _, key, item in titles):
                current, _ = _current_records(ops, config_with_history_rewatches(view, False), provider, instance, feature,
                                              [(key, item) for _, key, item in titles], same_account=same_account)
            for index, key, item in titles:
                matches = current.matches(key, item, same_account=same_account)
                if len(matches) != 1 or index in targets.get((provider, instance), {}).get("rows", ()):
                    continue
                dest_key, dest = matches[0]
                if _can_remove(ops, feature, dest_key, dest):
                    target()["rows"].add(index)
                    target()["records"].setdefault(dest_key, dest)
        if events and _supports_viewings(provider, ops):
            wanted = {k: item for k, (_, item) in events.items()}
            recorded, matched = _saved_viewings(provider, instance, feature, wanted, cfg, same_account=same_account)
            if recorded is None:
                recorded, matched, _ = _selected_viewings(ops, config_with_history_rewatches(view, True), provider, instance, feature,
                                                          wanted, cfg, same_account=same_account)
            for key, dest_key in matched.items():
                index = events[key][0]
                if index in targets.get((provider, instance), {}).get("rows", ()):
                    continue
                if _can_remove(ops, feature, dest_key, recorded[dest_key], viewing=True):
                    target()["rows"].add(index)
                    target()["viewings"].setdefault(dest_key, recorded[dest_key])
            listed = set().union(*(_tokens(key, row) for key, row in recorded.items()))
            unlisted = {key: entry for key, entry in events.items() if key not in matched and not _tokens(key, entry[1]) & listed}
            if unlisted and feature_flag(ops, "history", "keeps_plays_on_remove"):
                current = _RecordIndex(_read_current(ops, config_with_history_rewatches(view, False), provider, instance, feature))
                window = history_timestamp_tolerance_seconds(cfg)
                for key, (index, item) in unlisted.items():
                    when = split_history_event_key(key)
                    matches = current.matches(base_key_from_history_event(key), _status_item(item), same_account=same_account)
                    if when is None or not when[1].isdigit() or len(matches) != 1 or index in targets.get((provider, instance), {}).get("rows", ()):
                        continue
                    dest_key, dest = matches[0]
                    epoch = history_epoch_from_item(dest)
                    if epoch is not None and abs(epoch - int(when[1])) <= window and _can_remove(ops, feature, dest_key, dest):
                        target()["rows"].add(index)
                        target()["records"].setdefault(dest_key, dest)
    except Exception:
        LOG.warning("Editor removal could not read %s %s from %s", feature, instance, provider, exc_info=True)


def _live_checks(payload, field="live_check"):
    rows = payload.get(field)
    out = []
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, Mapping):
            continue
        identity = (str(row.get("provider") or "").upper(), normalize_instance_id(row.get("instance")))
        if identity[0] and identity not in out:
            out.append(identity)
    return out


def _plan(payload, request):
    from api import editorAPI as api

    feature, selected = _selection(payload, request)
    cfg, user = api.load_config(), request_user(request)
    pair_id = str(payload.get("pair_id") or "")
    source = str(payload.get("source_provider") or "").upper()
    source_instance = normalize_instance_id(payload.get("source_instance"))
    targets = {}
    missing_baselines = set()
    found_pair = not pair_id
    focus = set(_live_checks(payload, "only"))

    def wanted(identity):
        return not focus or identity in focus

    # Reuse labels and configured-instance filtering from Send. The baseline,
    # rather than provider discovery or the global inventory, grants eligibility,
    # unless the caller asks for a live check of specific accounts or the account
    # is a local CrossWatch tracker.
    available = {(row["provider"], row["instance"]): row
                 for row in api._filter_targets_for_request(cfg, request, api._editor_send_targets(cfg, feature))}
    for index, pair in enumerate(cfg.get("pairs") or [], 1):
        if pair_id and str(pair.get("id") or "") != pair_id:
            continue
        if not user_can_access_pair(cfg, user, pair):
            continue
        if feature not in (pair.get("features") or {}) and feature not in _feature_list_for_pair(pair):
            continue
        found_pair = True
        sides = [side for side in ("source", "target")
                 if wanted((str(pair.get(side) or "").upper(), normalize_instance_id(pair.get(f"{side}_instance"))))]
        if not sides:
            continue
        scope = pair_feature_scope(cfg, pair, feature, index)
        state = sqlite_state.load_pair_state(api._STATE_BASE, scope, {feature})
        for side in sides:
            provider = str(pair.get(side) or "").upper()
            instance = normalize_instance_id(pair.get(f"{side}_instance"))
            identity = (provider, instance)
            if identity not in available or not user_can_access_instance(cfg, user, provider, instance):
                continue
            node = (state.get("providers") or {}).get(provider) or {}
            if instance != "default":
                node = (node.get("instances") or {}).get(instance) or {}
            if feature not in node:
                missing_baselines.add((scope, provider, instance))
                continue
            ops = load_sync_ops(provider)
            same_account = provider == source and instance == source_instance
            raw_records = _items(state, provider, instance, feature)
            records = raw_records
            if feature == "history" and any(is_history_event_key(k) for k in records):
                records = collapse_history_latest(records)
            baseline = _RecordIndex(records)
            viewing_rows = {}
            for row_index, (key, item) in enumerate(selected):
                if _event(key, item):
                    viewing_rows[key] = (row_index, item)
                    continue
                matches = baseline.matches(key, item, same_account=same_account)
                # Ambiguous identities must not become bulk deletions.
                if len(matches) != 1:
                    continue
                dest_key, dest = matches[0]
                if not _can_remove(ops, feature, dest_key, dest):
                    continue
                target = targets.setdefault(identity, {**available[identity], "records": {}, "viewings": {}, "rows": set()})
                target["rows"].add(row_index)
                target["records"].setdefault(dest_key, dest)
            if not viewing_rows or not _supports_viewings(provider, ops):
                continue
            recorded = _viewings(raw_records)
            matched = _match_viewings({k: item for k, (_, item) in viewing_rows.items()}, recorded, cfg,
                                      same_account=same_account)
            for key, dest_key in matched.items():
                dest = recorded[dest_key]
                if not _can_remove(ops, feature, dest_key, dest, viewing=True):
                    continue
                target = targets.setdefault(identity, {**available[identity], "records": {}, "viewings": {}, "rows": set()})
                target["rows"].add(viewing_rows[key][0])
                target["viewings"].setdefault(dest_key, dest)
    if not found_pair:
        raise HTTPException(404, "Sync pair not found for this feature")
    tracker = (source, source_instance)
    if source == "CROSSWATCH" and tracker in available and wanted(tracker) and user_can_access_instance(cfg, user, *tracker):
        _add_live_records(cfg, feature, selected, targets, available[tracker])
    for identity in _live_checks(payload):
        if identity == tracker and source == "CROSSWATCH":
            continue
        if identity not in available or not wanted(identity) or not user_can_access_instance(cfg, user, *identity):
            continue
        if len(targets.get(identity, {}).get("rows", ())) >= len(selected):
            continue
        _add_live_records(cfg, feature, selected, targets, available[identity], same_account=identity == tracker)
    checked = set(_live_checks(payload)) | ({tracker} if source == "CROSSWATCH" else set())
    for identity in sorted(available) if not pair_id else ():
        if identity[0] != "CROSSWATCH" or identity in checked or not wanted(identity) or not user_can_access_instance(cfg, user, *identity):
            continue
        if len(targets.get(identity, {}).get("rows", ())) >= len(selected):
            continue
        _add_live_records(cfg, feature, selected, targets, available[identity], same_account=False)
    rows = sorted(targets.values(), key=lambda t: (t["display"].casefold(), t["instance"]))
    signature = [(t["provider"], t["instance"], t["records"], t["viewings"]) for t in rows]
    digest = hashlib.sha256(json.dumps([feature, pair_id, signature], sort_keys=True, default=str).encode()).hexdigest()
    return cfg, feature, selected, rows, digest, len(missing_baselines)


@_read_scope
def preview_removal(payload, request=None):
    stamp = _state_stamp(payload)
    plan = _plan(payload, request)
    if plan[3]:
        _keep_plan(payload, request, stamp, plan)
    _, feature, selected, targets, digest, missing = plan
    public = []
    for target in targets:
        row = {k: v for k, v in target.items() if k not in {"records", "viewings", "rows"}}
        row["matched"] = len(target["rows"])
        row["count"] = len(target["records"]) + len(target["viewings"])
        row["viewings"] = len(target["viewings"])
        public.append(row)
    return dict(ok=True, operation="remove", kind=feature, selected=len(selected), providers=public, preview_id=digest,
                missing_baselines=missing,
                empty_reason="pair_baseline_unavailable" if not public and missing and not _live_checks(payload) else "no_matching_records")


@contextmanager
def _sync_guard():
    from api import syncAPI
    lock = syncAPI._rt()[2]
    if not lock.acquire(blocking=False):
        raise HTTPException(409, "Another provider operation is running. Try again when it finishes.")
    try:
        if syncAPI._is_sync_running():
            raise HTTPException(409, "Another sync is running. Try again when it finishes.")
        yield
    finally:
        lock.release()


def _write_view(view, provider, feature):
    return config_with_history_copies(view) if feature == "history" and provider in COPIES_PROVIDERS else view


def _remembered(key):
    memo = _READS.get()
    if memo is None:
        return None
    with _READS_LOCK:
        return memo.get(key)


def _remember(key, rows):
    memo = _READS.get()
    if memo is not None:
        with _READS_LOCK:
            memo[key] = rows


def forget_live_reads(provider, instance, feature):
    with _PLANS_LOCK:
        for plan_key in [k for k, v in _PLANS.items() if v[0] == str(feature or "")]:
            _PLANS.pop(plan_key, None)
    memo = _READS.get()
    if memo is None:
        return
    key = (str(provider or "").upper(), normalize_instance_id(instance), str(feature or ""))
    with _READS_LOCK:
        for cached in [k for k in memo if k[:3] == key]:
            memo.pop(cached, None)


_PLANS: dict[str, tuple[str, Any, tuple, dict]] = {}
_PLANS_LOCK = threading.Lock()
PLANS_KEPT = 16


def _plan_key(payload, request):
    fields = ("kind", "items", "pair_id", "source_provider", "source_instance", "live_check", "only")
    raw = [request_user(request), *(payload.get(field) for field in fields)]
    return hashlib.sha256(json.dumps(raw, sort_keys=True, default=str).encode()).hexdigest()


def _state_stamp(payload):
    from api import editorAPI as api

    try:
        return (sqlite_state.fingerprint(api._STATE_BASE, {str(payload.get("kind") or "").lower()}),
                config_fingerprint(api.load_config()))
    except Exception:
        return None


def _keep_plan(payload, request, stamp, plan):
    if stamp is None:
        return
    with _READS_LOCK:
        reads = dict(_READS.get() or {})
    with _PLANS_LOCK:
        for key, kept in list(_PLANS.items()):
            _PLANS[key] = (*kept[:3], {})
        _PLANS[_plan_key(payload, request)] = (plan[1], stamp, plan, reads)
        while len(_PLANS) > PLANS_KEPT:
            _PLANS.pop(next(iter(_PLANS)))


def _take_plan(payload, request):
    with _PLANS_LOCK:
        kept = _PLANS.pop(_plan_key(payload, request), None)
    if kept is None or kept[2][4] != payload.get("preview_id") or kept[1] != _state_stamp(payload):
        return None
    memo = _READS.get()
    if memo is not None:
        with _READS_LOCK:
            memo.update(kept[3])
    return kept[2]


def _live_index(ops, config, provider, instance, feature, *, fresh=False, full=False):
    state_only = feature == "history" and not full and not config.get("_cw_history_rewatches") and feature_flag(ops, "history", "state_read")
    key = (str(provider or "").upper(), normalize_instance_id(instance), str(feature or ""), bool(config.get("_cw_history_rewatches")), state_only)
    hit = None if fresh else _remembered(key)
    if hit is not None:
        return {k: dict(v) for k, v in hit.items()}
    if state_only:
        config = {**config, "_cw_history_state_only": True}
    with _capture_mode_env(pid=provider, instance=instance, feat=feature):
        result = ops.build_index(config, feature=feature)
    if not isinstance(result, Mapping):
        raise RuntimeError("Provider returned no usable inventory")
    rows = {str(k): dict(v) for k, v in result.items() if isinstance(v, Mapping)}
    _remember(key, rows)
    return {k: dict(v) for k, v in rows.items()}


TITLE_READ_MAX = 20


def _title_index(ops, config, provider, instance, feature, items, *, fresh=False):
    read = getattr(ops, "read_titles", None)
    if not callable(read) or not 0 < len(items) <= TITLE_READ_MAX:
        return None
    key = (str(provider or "").upper(), normalize_instance_id(instance), str(feature or ""), bool(config.get("_cw_history_rewatches")), "title")
    hit = None if fresh else _remembered(key)
    if hit is not None:
        known = set().union(*(_tokens(k, row) for k, row in hit.items()))
        if all(_tokens("", item) & known for item in items):
            return {k: dict(v) for k, v in hit.items()}
    try:
        with _capture_mode_env(pid=provider, instance=instance, feat=feature):
            result = read(config, [dict(item) for item in items], feature=feature)
    except Exception:
        LOG.info("Editor removal reads all history of %s/%s because the title could not be read", provider, instance, exc_info=True)
        return None
    if not isinstance(result, Mapping):
        return None
    rows = {str(k): dict(v) for k, v in result.items() if isinstance(v, Mapping)}
    _remember(key, rows)
    return {k: dict(v) for k, v in rows.items()}


def _save_baseline(*, provider, instance, feature, items, checkpoint):
    from api import editorAPI as api

    sqlite_state.save_feature_baseline(api._STATE_BASE, provider=provider, instance=instance, feature=feature,
                                       items=items, checkpoint=checkpoint)
    forget_live_reads(provider, instance, feature)


def _remove_baseline(provider, instance, feature, keys):
    from api import editorAPI as api

    sqlite_state.remove_baseline_items(api._STATE_BASE, provider, instance, feature, keys)
    forget_live_reads(provider, instance, feature)


def _saved_state(provider, instance, feature):
    from api import editorAPI as api

    key = (str(provider or "").upper(), normalize_instance_id(instance), str(feature or ""), "saved")
    hit = _remembered(key)
    if hit is None:
        state = sqlite_state.load_state_features(api._STATE_BASE, {feature}, scope=(provider, instance))
        node = (state.get("providers") or {}).get(provider) or {}
        if instance != "default":
            node = (node.get("instances") or {}).get(instance) or {}
        rows = {str(k): dict(v) for k, v in _items(state, provider, instance, feature).items() if isinstance(v, Mapping)}
        hit = (isinstance(node.get(feature), Mapping), rows)
        _remember(key, hit)
    return {k: dict(v) for k, v in hit[1].items()} if hit[0] else None


def _saved_items(provider, instance, feature):
    return _saved_state(provider, instance, feature) or {}


def _read_current(ops, config, provider, instance, feature, *, fresh=False, full=False):
    result = _live_index(ops, config, provider, instance, feature, fresh=fresh, full=full)
    if feature == "history":
        return collapse_history_latest(result)
    return result


def _current_records(ops, config, provider, instance, feature, wanted, *, same_account):
    found = _title_index(ops, config, provider, instance, feature, [item for _, item in wanted])
    if found is not None:
        current = _RecordIndex(collapse_history_latest(found))
        if all(current.matches(key, item, same_account=same_account) for key, item in wanted):
            return current, "title"
    current = _RecordIndex(_read_current(ops, config, provider, instance, feature))
    full = feature == "history" and feature_flag(ops, "history", "state_read") and any(
        not current.matches(key, item, same_account=same_account) for key, item in wanted)
    if full:
        current = _RecordIndex(_read_current(ops, config, provider, instance, feature, full=True))
    return current, full


def presence_and_records(cfg, feature, provider, instance, items):
    ops = load_sync_ops(provider)
    if not ops:
        raise RuntimeError("Provider unavailable")
    wanted = [(str(item.get("key") or ""), item) for item in items]
    saved = _saved_state(provider, instance, feature)
    if saved is not None:
        current = _RecordIndex(collapse_history_latest(saved) if feature == "history" else saved)
        return [bool(current.matches(key, item, same_account=False)) for key, item in wanted], current.records
    view = build_provider_config_view(cfg, provider, instance)
    if feature == "history":
        view = config_with_history_rewatches(view, False)
    current, _ = _current_records(ops, view, provider, instance, feature, wanted, same_account=False)
    return [bool(current.matches(key, item, same_account=False)) for key, item in wanted], current.records


def present_on_account(cfg, feature, provider, instance, items):
    return presence_and_records(cfg, feature, provider, instance, items)[0]


def _emit(event, **data):
    from api.editorAPI import _emit_editor_operation
    _emit_editor_operation(event, **data)
    identity = (str(data.get("dst") or ""), str(data.get("instance") or "default"))
    if event == "apply:remove:start":
        action_jobs.account_step(identity, 0, data.get("count") or 0, "remove")
    elif event == "apply:remove:progress":
        action_jobs.account_step(identity, data.get("done") or 0, data.get("total") or 0, "remove")
    elif event == "apply:remove:done":
        action_jobs.account_step(identity, phase="confirm")
    LOG.info("Editor removal: %s provider=%s feature=%s count=%s",
             event, data.get("dst"), data.get("feature"), data.get("count", data.get("attempted", "")))


def _remove_target(cfg, feature, target, *, dry_run):
    action_jobs.account_step((target["provider"], target["instance"]), phase="check")
    parts = []
    if target["records"]:
        parts.append(_remove_titles(cfg, feature, target, dry_run=dry_run))
    if target.get("viewings"):
        parts.append(_remove_viewings(cfg, feature, target, dry_run=dry_run))
    out: dict[str, Any] = dict(ok=all(p["ok"] for p in parts), dry_run=dry_run)
    for field in ("attempted", "confirmed", "removed", "skipped", "unresolved", "errors", "still_watched"):
        out[field] = sum(int(p.get(field, 0)) for p in parts)
    for field in ("confirmed_keys", "skipped_keys", "unresolved_keys"):
        out[field] = [key for p in parts for key in p.get(field, [])]
    out["reason"] = next((p["reason"] for p in parts if p.get("reason")), "")
    return out


def _read_viewings(ops, config, provider, instance, feature, *, fresh=False):
    return _viewings(_live_index(ops, config, provider, instance, feature, fresh=fresh))


def _selected_viewings(ops, config, provider, instance, feature, selected, cfg, *, same_account):
    found = _title_index(ops, config, provider, instance, feature, list(selected.values()))
    if found is not None:
        live = _viewings(found)
        matched = _match_viewings(selected, live, cfg, same_account=same_account)
        if len(matched) == len(selected):
            return live, matched, True
    live = _read_viewings(ops, config, provider, instance, feature)
    return live, _match_viewings(selected, live, cfg, same_account=same_account), False


PLAY_ID_FIELDS = (*EVENT_ID_FIELDS, "_movieparadise_play_id", "_bingebase_play_id")


def _has_play_id(provider, row):
    return provider == "CROSSWATCH" or any(row.get(field) not in (None, "") for field in PLAY_ID_FIELDS)


def _saved_viewings(provider, instance, feature, selected, cfg, *, same_account):
    saved = _viewings(_saved_items(provider, instance, feature))
    matched = _match_viewings(selected, saved, cfg, same_account=same_account)
    if len(matched) != len(selected) or not all(_has_play_id(provider, saved[key]) for key in matched.values()):
        return None, {}
    return saved, matched


def _originals_with_rewatches(ops, matched, live):
    if not feature_flag(ops, "history", "first_watch_wipes_movie"):
        return {}
    chosen = set(matched.values())
    out = {}
    for key, live_key in matched.items():
        row = live[live_key]
        if str(row.get("type") or "").lower() != "movie" or row.get("_simkl_rewatch_id") or row.get("rewatch_id"):
            continue
        tokens = _tokens(live_key, row)
        if any(other not in chosen and tokens & _tokens(other, item) for other, item in live.items()):
            out[key] = live_key
    return out


def _forget_wiped_ratings(provider, instance, feature, removed):
    movies = [(key, {**item, "type": "movie"}) for key, item in removed if str(item.get("type") or "").lower() == "movie"]
    if feature == "history" and movies and feature_flag(load_sync_ops(provider), "history", "first_watch_wipes_movie"):
        _prune_local(provider, instance, "ratings", [(base_key_from_history_event(key), _status_item(item)) for key, item in movies])


def _clear_kept_plays(cfg, provider, instance, feature, removed):
    ops = load_sync_ops(provider)
    if feature != "history" or not removed or not feature_flag(ops, "history", "keeps_plays_on_remove"):
        return
    if not _supports_viewings(provider, ops):
        return
    view = config_with_history_rewatches(build_provider_config_view(cfg, provider, instance), True)
    clear = getattr(ops, "clear_titles", None)
    if callable(clear):
        try:
            with manual_mode.manual(provider, instance, feature), _capture_mode_env(pid=provider, instance=instance, feat=feature):
                forget_live_reads(provider, instance, feature)
                cleared = clear(view, [dict(item) for _, item in removed], feature=feature)
        except Exception:
            LOG.warning("Editor removal could not clear titles on %s/%s", provider, instance, exc_info=True)
            cleared = None
        if isinstance(cleared, Mapping):
            left = {index for index in cleared.get("unhandled") or [] if isinstance(index, int)}
            removed = [pair for index, pair in enumerate(removed) if index in left]
            if not removed:
                return
    wanted = set().union(*(_tokens(key, item) for key, item in removed))

    def tokens(key, row):
        out = _tokens(key, row)
        if str(row.get("type") or "").lower() == "episode":
            out = out | _show_parts_tokens(row) | _season_tokens(row)
        return out

    try:
        saved = _viewings(_saved_items(provider, instance, feature))
        if not saved:
            found = _title_index(ops, view, provider, instance, feature, [item for _, item in removed], fresh=True)
            saved = _viewings(found) if found is not None else _read_viewings(ops, view, provider, instance, feature, fresh=True)
        left = [row for key, row in saved.items() if tokens(key, row) & wanted]
        if not left:
            return
        with manual_mode.manual(provider, instance, feature), _capture_mode_env(pid=provider, instance=instance, feat=feature):
            forget_live_reads(provider, instance, feature)
            result = apply_remove(dst_ops=ops, cfg=_write_view(view, provider, feature), dst_name=provider, feature=feature,
                                  items=left, dry_run=False, emit=lambda event, **data: _emit(event, instance=instance, **data),
                                  dbg=lambda *a, **k: None, chunk_size=100, chunk_pause_ms=0)
        if not result.get("ok", True):
            LOG.warning("Editor removal left plays behind on %s/%s", provider, instance)
    except Exception:
        LOG.warning("Editor removal could not clear plays on %s/%s", provider, instance, exc_info=True)


def _refresh_plain_watches(cfg, provider, instance, feature, removed, remaining):
    from api import editorAPI as api

    window = history_timestamp_tolerance_seconds(cfg)
    state = sqlite_state.load_state_features(api._STATE_BASE, {feature}, scope=(provider, instance))
    current = _items(state, provider, instance, feature)
    gone = [(_tokens(str(item.get("_cw_event_key") or ""), item), history_epoch_from_item(item)) for item in removed]
    updated, dropped = {}, []
    for key, item in current.items():
        if not isinstance(item, Mapping) or _event(key, item):
            continue
        epoch, own = history_epoch_from_item(item), _tokens(key, item)
        if epoch is None or not any(own & other and when is not None and abs(when - epoch) <= window for other, when in gone):
            continue
        left = [row for row in remaining.values() if own & _tokens(str(row.get("_cw_event_key") or ""), row) and history_epoch_from_item(row) is not None]
        if not left:
            dropped.append(key)
            continue
        latest = max(left, key=lambda row: history_epoch_from_item(row) or 0)
        fields = (*EVENT_ID_FIELDS, "_mdblist_play_id", "play_id")
        updated[key] = {
            **{name: value for name, value in item.items() if name not in fields},
            **{name: latest[name] for name in (*fields, "watched_at") if latest.get(name) is not None},
        }
    if updated:
        node = (state.get("providers") or {}).get(provider) or {}
        if instance != "default":
            node = (node.get("instances") or {}).get(instance) or {}
        _save_baseline(provider=provider, instance=instance, feature=feature,
                       items={**current, **updated}, checkpoint=(node.get(feature) or {}).get("checkpoint"))
    if dropped:
        _remove_baseline(provider, instance, feature, dropped)


def _answered_removed(rows, result):
    confirmed = {str(key).lower() for key in result.get("confirmed_keys") or [] if key}
    unresolved = {str(key).lower() for key in result.get("unresolved_keys") or [] if key}
    counted = not result.get("unresolved") and not result.get("errors") and int(result.get("confirmed") or 0) >= len(rows)
    out = []
    for key, row in rows.items():
        exact = {str(key).lower(), str(row.get("_cw_event_key") or "").lower()} - {""}
        loose = {base_key_from_history_event(value) for value in exact}
        try:
            loose.add(str(canonical_key(row) or "").lower())
        except Exception:
            pass
        loose.discard("")
        if exact & unresolved:
            continue
        if exact & confirmed:
            out.append(key)
        elif not loose & unresolved and (loose & confirmed or counted):
            out.append(key)
    return out


def _forget_removed_plays(cfg, provider, instance, feature, removed, cached, remaining):
    stale = _match_viewings(removed, cached, cfg, same_account=True)
    keys = sorted(set(stale.values()) | {key for key in removed if key in cached})
    if keys:
        _remove_baseline(provider, instance, feature, keys)
    left = {key: row for key, row in remaining.items() if key not in keys} if remaining is cached else remaining
    _refresh_plain_watches(cfg, provider, instance, feature, list(removed.values()), left)
    _forget_wiped_ratings(provider, instance, feature, [
        (key, item) for key, item in removed.items() if not (item.get("_simkl_rewatch_id") or item.get("rewatch_id"))])


def _remove_plays_by_id(cfg, feature, target, plays):
    provider, instance = target["provider"], target["instance"]
    ops = load_sync_ops(provider)
    view = config_with_history_rewatches(build_provider_config_view(cfg, provider, instance), True)
    saved = _saved_items(provider, instance, feature)
    cached = _viewings(saved)
    rows = {key: {**row, "_cw_event_key": row.get("_cw_event_key") or key, "_cw_rewatch_sync": True} for key, row in plays.items()}
    same = _match_viewings(rows, cached, cfg, same_account=True, tolerance=0)
    known = {**{key: row for key, row in cached.items() if key not in set(same.values())}, **rows}
    kept = _originals_with_rewatches(ops, {key: key for key in rows}, known)
    rows = {key: row for key, row in rows.items() if key not in kept}
    removed_keys = []
    if rows:
        with record_changes(), manual_mode.manual(provider, instance, feature), _crosswatch_write_env() if provider == "CROSSWATCH" else _capture_mode_env(pid=provider, instance=instance, feat=feature):
            forget_live_reads(provider, instance, feature)
            result = apply_remove(dst_ops=ops, cfg=_write_view(view, provider, feature), dst_name=provider, feature=feature,
                                  items=list(rows.values()), dry_run=False,
                                  emit=lambda event, **data: _emit(event, instance=instance, **data),
                                  dbg=lambda *a, **k: None, chunk_size=100, chunk_pause_ms=0)
        removed_keys = _answered_removed(rows, result)
    if removed_keys:
        removed = {key: rows[key] for key in removed_keys}
        plain = [(key, row) for key, row in saved.items() if not _event(key, row)]
        blind = [row for row in removed.values()
                 if any(_tokens("", row) & _tokens(key, other) for key, other in plain)
                 and not any(_tokens("", row) & _tokens(key, other) for key, other in cached.items())]
        remaining = cached
        if blind:
            found = _title_index(ops, view, provider, instance, feature, blind, fresh=True)
            remaining = _viewings(found) if found is not None else _read_viewings(ops, view, provider, instance, feature, fresh=True)
        _forget_removed_plays(cfg, provider, instance, feature, removed, cached, remaining)
    return removed_keys, list(kept)


def _remove_viewings(cfg, feature, target, *, dry_run):
    provider = target["provider"]
    viewings = target["viewings"]
    plays = {} if dry_run else {key: row for key, row in viewings.items() if _has_play_id(provider, row)}
    removed_keys, kept = _remove_plays_by_id(cfg, feature, target, plays) if plays else ([], [])
    done = set(removed_keys) | set(kept)
    rest = {key: row for key, row in viewings.items() if key not in done}
    out: dict[str, Any] = _remove_viewings_live(cfg, feature, target, rest, dry_run=dry_run) if rest else dict(
        ok=True, attempted=0, confirmed=0, removed=0, skipped=0, unresolved=0, errors=0, still_watched=0,
        confirmed_keys=[], skipped_keys=[], unresolved_keys=[], dry_run=dry_run, reason="")
    unresolved_keys = [*kept, *out["unresolved_keys"]]
    confirmed_keys = [*removed_keys, *out["confirmed_keys"]]
    return dict(out, ok=out["ok"] and not kept, attempted=len(viewings), confirmed=len(confirmed_keys),
                removed=len(confirmed_keys), unresolved=len(unresolved_keys), confirmed_keys=confirmed_keys,
                unresolved_keys=unresolved_keys, reason="original_has_rewatches" if kept else out["reason"])


def _remove_viewings_live(cfg, feature, target, viewings, *, dry_run):
    provider, instance = target["provider"], target["instance"]
    ops = load_sync_ops(provider)
    view = config_with_history_rewatches(build_provider_config_view(cfg, provider, instance), True)
    live, matched, titled = _selected_viewings(ops, view, provider, instance, feature, viewings, cfg, same_account=True)
    if not live:
        return dict(ok=False, attempted=len(viewings), confirmed=0, removed=0, skipped=0,
                    unresolved=len(viewings), errors=0, still_watched=0, confirmed_keys=[],
                    skipped_keys=[], unresolved_keys=list(viewings), dry_run=dry_run, reason="")
    skipped_keys = [key for key in viewings if key not in matched]
    kept = _originals_with_rewatches(ops, matched, live)
    matched = {key: live_key for key, live_key in matched.items() if key not in kept}
    removed_keys, unresolved_keys = [], list(kept)
    remaining: dict[str, dict[str, Any]] = {}
    if matched:
        with record_changes(), manual_mode.manual(provider, instance, feature), _crosswatch_write_env() if provider == "CROSSWATCH" else _capture_mode_env(pid=provider, instance=instance, feat=feature):
            forget_live_reads(provider, instance, feature)
            result = apply_remove(dst_ops=ops, cfg=_write_view(view, provider, feature), dst_name=provider, feature=feature,
                                  items=[live[key] for key in matched.values()], dry_run=dry_run,
                                  emit=lambda event, **data: _emit(event, instance=instance, **data),
                                  dbg=lambda *a, **k: None, chunk_size=100, chunk_pause_ms=0)
        if not dry_run:
            found = _title_index(ops, view, provider, instance, feature, [live[key] for key in matched.values()], fresh=True) if titled else None
            remaining = _read_viewings(ops, view, provider, instance, feature, fresh=True) if found is None else _viewings(found)
            gone = {key: live[key] for key in matched.values()}
            survivors = _match_viewings(gone, remaining, cfg, same_account=True, tolerance=0)
            settled = feature_flag(ops, feature, "lagging_reads") and result.get("ok") and not result.get("unresolved") and not result.get("errors")
            trusted = set(result.get("confirmed_keys") or []) if settled else set()
            for key, live_key in matched.items():
                if live_key in survivors and trusted & {live_key, base_key_from_history_event(live_key)}:
                    remaining.pop(survivors[live_key], None)
                    removed_keys.append(key)
                elif live_key in survivors:
                    unresolved_keys.append(key)
                else:
                    removed_keys.append(key)
            if not result.get("ok", True) and not removed_keys:
                LOG.warning("Editor viewing removal was not confirmed for %s/%s", provider, instance)
    if not dry_run and removed_keys:
        cached = _viewings(_saved_items(provider, instance, feature))
        _forget_removed_plays(cfg, provider, instance, feature, {key: live[matched[key]] for key in removed_keys}, cached, remaining)
    return dict(ok=not unresolved_keys, attempted=len(viewings), confirmed=len(removed_keys),
                removed=len(removed_keys), skipped=len(skipped_keys), unresolved=len(unresolved_keys), errors=0,
                still_watched=0, confirmed_keys=removed_keys, skipped_keys=skipped_keys,
                unresolved_keys=unresolved_keys, dry_run=dry_run, reason="original_has_rewatches" if kept else "")


def _confirmed_absent(ops, view, provider, feature, records, absent_keys):
    check = getattr(ops, "watchlist_absent", None)
    if provider != "CROSSWATCH" or feature != "watchlist" or not absent_keys or not callable(check):
        return []
    try:
        flags = check(view, [{**records[key], "key": key} for key in absent_keys])
    except Exception:
        LOG.warning("Editor removal could not confirm absent rows for %s", provider, exc_info=True)
        return []
    if not isinstance(flags, (list, tuple)):
        return []
    return [key for key, gone in zip(absent_keys, flags) if gone]


def _read_remaining(ops, config, provider, instance, feature, rows, scope):
    left = _title_index(ops, config, provider, instance, feature, rows, fresh=True) if scope == "title" else None
    if left is not None:
        return collapse_history_latest(left)
    return _read_current(ops, config, provider, instance, feature, fresh=True, full=scope is True)


def _floppy_watch_left(ops, view, provider, instance, feature, key, item, dest):
    deleted = _floppy_watch(dest)
    saved = _saved_items(provider, instance, feature)
    plays = [row for k, row in saved.items() if _event(k, row) and _matches(key, item, k, row, same_account=True, include_viewings=True)]
    if plays:
        left = [row for row in plays if not _same_floppy_watch(row, deleted)]
    else:
        try:
            found = _title_index(ops, view, provider, instance, feature, [dest], fresh=True)
            live = collapse_history_latest(found if found is not None else _live_index(ops, view, provider, instance, feature, fresh=True))
        except Exception:
            LOG.warning("Editor removal could not read the watches left on %s/%s", provider, instance, exc_info=True)
            return None
        left = [row for _, row in _RecordIndex(live).matches(key, dest, same_account=True)
                if _floppy_watch(row)[0] and not _same_floppy_watch(row, deleted)]
    if not left:
        return None
    latest = max(left, key=lambda row: history_epoch_from_item(row) or 0)
    return {name: value for name, value in latest.items() if name not in ("_cw_event_key", "_cw_rewatch_sync")}


def _show_parts_tokens(item):
    if str(item.get("type") or "").lower() not in {"episode", "season"}:
        return set()
    return _tokens("", {"type": "show", "ids": item.get("show_ids") or {}})


def _season_tokens(item):
    if str(item.get("type") or "").lower() not in {"episode", "season"} or not item.get("show_ids"):
        return set()
    return _tokens("", {"type": "season", "season": item.get("season"), "show_ids": item["show_ids"]})


def _show_part_keys(current, removed):
    shows = set().union(*(_tokens(key, item) for key, item in removed if str(item.get("type") or "").lower() in {"show", "tv"}))
    seasons = set().union(*(_season_tokens(item) for _, item in removed if str(item.get("type") or "").lower() == "season"))
    if not shows and not seasons:
        return []
    return [k for k, v in current.items() if isinstance(v, Mapping) and (_show_parts_tokens(v) & shows or _season_tokens(v) & seasons)]


def _remove_titles(cfg, feature, target, *, dry_run):
    from api import editorAPI as api

    provider, instance = target["provider"], target["instance"]
    ops = load_sync_ops(provider)
    records = target["records"]
    single_watch = provider == "FLOPPY" and feature == "history"
    if feature == "history" and any(_event(k, v) for k, v in records.items()):
        raise ValueError("Individual watch dates cannot be removed here")
    view = config_with_history_rewatches(build_provider_config_view(cfg, provider, instance), False)
    removed_keys, absent_keys, unresolved_keys = [], [], []
    still_watched = {}
    matched = {}
    local = provider in DIRECT_REMOVE_LIVE_MATCH
    saved = None if local else _saved_state(provider, instance, feature)
    live = saved is None
    if live:
        current, scope = _current_records(ops, view, provider, instance, feature, list(records.items()), same_account=True)
    else:
        current, scope = _RecordIndex(collapse_history_latest(saved) if feature == "history" else saved), None
    for key, item in records.items():
        matches = current.matches(key, item, same_account=True)
        if not matches:
            absent_keys.append(key)
            continue
        if live and len(matches) != 1:
            unresolved_keys.append(key)
            continue
        dest_key, dest = matches[0] if live else (key, item)
        dest = dict(dest)
        if feature == "history" and not single_watch:
            # A collapsed status can retain the newest play's native ID.
            # Keep aggregate IDs needed to clear status, never one play's ID.
            for field in (*EVENT_ID_FIELDS, "_mdblist_play_id", "play_id", "watched_at", "_cw_event_key", "_cw_rewatch_sync"):
                dest.pop(field, None)
        matched[key] = (dest_key, dest)
    if matched:
        with record_changes(), manual_mode.manual(provider, instance, feature), _crosswatch_write_env() if provider == "CROSSWATCH" else _capture_mode_env(pid=provider, instance=instance, feat=feature):
            # Capture mode prefers provider-native IDs. Keep the same identities
            # for confirmation after leaving that context (which prefers TMDB).
            write_keys = {key: canonical_key(dest) for key, (_, dest) in matched.items()}
            forget_live_reads(provider, instance, feature)
            result = apply_remove(dst_ops=ops, cfg=_write_view(view, provider, feature), dst_name=provider, feature=feature,
                                  items=[v for _, v in matched.values()], dry_run=dry_run,
                                  emit=lambda event, **data: _emit(event, instance=instance, **data),
                                  dbg=lambda *a, **k: None, chunk_size=100, chunk_pause_ms=0)
        if not dry_run:
            decision = compute_effective_remove(
                attempted_keys=list(write_keys.values()),
                provider_confirmed_count=result.get("confirmed", 0),
                provider_confirmed_keys=result.get("confirmed_keys"),
                provider_unresolved_count=result.get("unresolved", 0), provider_errors=result.get("errors", 0),
            )
            confirmed = set(decision["success_keys"])
            remaining = _RecordIndex(_read_remaining(ops, view, provider, instance, feature, [dest for _, dest in matched.values()], scope)) if local else _RecordIndex({})
            for key, (dest_key, dest) in matched.items():
                if write_keys[key] not in confirmed or (local and remaining.matches(dest_key, dest, same_account=True)):
                    unresolved_keys.append(key)
                    continue
                removed_keys.append(key)
                left = _floppy_watch_left(ops, view, provider, instance, feature, key, records[key], dest) if single_watch else None
                if left is not None:
                    still_watched[key] = left
            if not result.get("ok", True) and not removed_keys:
                LOG.warning("Editor removal was not confirmed for %s/%s", provider, instance)
    if not dry_run:
        _clear_kept_plays(cfg, provider, instance, feature, [(key, matched[key][1]) for key in removed_keys])
        _forget_wiped_ratings(provider, instance, feature, [(key, matched[key][1]) for key in removed_keys])
    stale_keys = [*removed_keys, *(_confirmed_absent(ops, view, provider, feature, records, absent_keys) if live else absent_keys)]
    if not dry_run and stale_keys:
        state = sqlite_state.load_state_features(api._STATE_BASE, {feature}, scope=(provider, instance))
        current = _items(state, provider, instance, feature)
        if single_watch:
            # Refresh only affected inventory rows. Keep surviving watches and
            # the pair baselines used by the next sync to compare providers.
            updated = dict(current)
            for key in removed_keys:
                deleted_watch = _floppy_watch(matched[key][1])
                for k, value in current.items():
                    if not _matches(key, records[key], k, value, same_account=True, include_viewings=True):
                        continue
                    if key in still_watched:
                        if not _event(k, value):
                            updated[k] = still_watched[key]
                        elif _same_floppy_watch(value, deleted_watch):
                            updated.pop(k, None)
                    else:
                        updated.pop(k, None)
            node = (state.get("providers") or {}).get(provider) or {}
            if instance != "default":
                node = (node.get("instances") or {}).get(instance) or {}
            _save_baseline(provider=provider, instance=instance, feature=feature, items=updated,
                           checkpoint=(node.get(feature) or {}).get("checkpoint"))
        else:
            keys = [k for k, v in current.items() if any(
                _matches(key, records[key], k, v, same_account=True, include_viewings=feature == "history") for key in stale_keys)]
            if feature == "history" and not local:
                keys = list(dict.fromkeys([*keys, *_show_part_keys(current, [(key, records[key]) for key in removed_keys])]))
            if keys:
                _remove_baseline(provider, instance, feature, keys)
    return dict(ok=not unresolved_keys, attempted=len(records), confirmed=len(removed_keys),
                removed=len(removed_keys), skipped=len(absent_keys), unresolved=len(unresolved_keys), errors=0,
                still_watched=len(still_watched),
                confirmed_keys=removed_keys, skipped_keys=absent_keys, unresolved_keys=unresolved_keys,
                dry_run=dry_run)


DIRECT_REMOVE_LIVE_MATCH = frozenset({"PLEX", "EMBY", "JELLYFIN", "KODI", "SILO", "TOFA", "CROSSWATCH"})


def _direct_supported(provider, feature, selected):
    if provider in DIRECT_REMOVE_LIVE_MATCH or (provider == "FLOPPY" and feature == "history"):
        return False
    return not any(_event(key, item) for key, item in selected)


def _prune_local(provider, instance, feature, removed):
    from api import editorAPI as api

    state = sqlite_state.load_state_features(api._STATE_BASE, {feature}, scope=(provider, instance))
    current = _items(state, provider, instance, feature)
    keys = [k for k, v in current.items() if isinstance(v, Mapping) and any(
        _matches(key, item, k, v, same_account=True, include_viewings=feature == "history") for key, item in removed)]
    if feature == "history":
        keys = list(dict.fromkeys([*keys, *_show_part_keys(current, removed)]))
    if keys:
        _remove_baseline(provider, instance, feature, keys)


def _remove_direct_target(cfg, feature, identity, selected):
    provider, instance = identity
    ops = load_sync_ops(provider)
    items = [(key, _status_item(item) if feature == "history" else dict(item)) for key, item in selected]
    allowed = [(key, item) for key, item in items if _can_remove(ops, feature, key, item)]
    if not allowed:
        return dict(ok=False, attempted=len(items), confirmed=0, removed=0, skipped=len(items), unresolved=0, errors=0,
                    confirmed_keys=[], unresolved_keys=[], reason="not_supported")
    view = config_with_history_rewatches(build_provider_config_view(cfg, provider, instance), False)
    write = [{k: v for k, v in item.items() if k != "key"} for _, item in allowed]
    forget_live_reads(provider, instance, feature)
    with manual_mode.manual(provider, instance, feature), _capture_mode_env(pid=provider, instance=instance, feat=feature):
        write_keys = [canonical_key(item) for item in write]
        result = apply_remove(dst_ops=ops, cfg=_write_view(view, provider, feature), dst_name=provider, feature=feature,
                              items=write, dry_run=False,
                              emit=lambda event, **data: _emit(event, instance=instance, **data),
                              dbg=lambda *a, **k: None, chunk_size=100, chunk_pause_ms=0)
    decision = compute_effective_remove(
        attempted_keys=write_keys,
        provider_confirmed_count=result.get("confirmed", 0),
        provider_confirmed_keys=result.get("confirmed_keys"),
        provider_unresolved_count=result.get("unresolved", 0), provider_errors=result.get("errors", 0),
    )
    confirmed = set(decision["success_keys"])
    removed = [(key, item) for (key, item), write_key in zip(allowed, write_keys) if write_key in confirmed]
    unresolved = [key for (key, _), write_key in zip(allowed, write_keys) if write_key not in confirmed]
    if removed:
        _clear_kept_plays(cfg, provider, instance, feature, removed)
        _forget_wiped_ratings(provider, instance, feature, removed)
        _prune_local(provider, instance, feature, removed)
    return dict(ok=bool(removed) and not unresolved, attempted=len(items), confirmed=len(removed), removed=len(removed),
                skipped=len(items) - len(allowed), unresolved=len(unresolved), errors=int(result.get("errors", 0) or 0),
                confirmed_keys=[key for key, _ in removed], unresolved_keys=unresolved)


def _clear_leftovers(cfg, feature, identity, selected):
    from api import editorAPI as api
    from providers.sync.crosswatch._common import pair_scoped
    from services.tracker_inventory import _tracker_root

    provider, instance = identity
    tracker = provider == "CROSSWATCH"
    titles = [(key, item) for key, item in selected if not _event(key, item)]
    if (tracker and pair_scoped()) or not titles or len(titles) != len(selected):
        return None
    try:
        if tracker and not (_tracker_root(cfg, instance) / "tracker.db").is_file():
            return None
        ops = load_sync_ops(provider)
        view = config_with_history_rewatches(build_provider_config_view(cfg, provider, instance), False)
        if tracker:
            current = _RecordIndex(_read_current(ops, view, provider, instance, feature, fresh=True))
        else:
            current, _ = _current_records(ops, view, provider, instance, feature, titles, same_account=True)
            if not current.records:
                return None
        if any(current.matches(key, item, same_account=True) for key, item in titles):
            return None
        cached = _items(sqlite_state.load_state_features(api._STATE_BASE, {feature}, scope=(provider, instance)), provider, instance, feature)
    except Exception:
        LOG.warning("Editor removal could not check %s/%s for leftovers", provider, instance, exc_info=True)
        return None
    stale = set()
    for key, item in titles:
        rows = {k for k, v in cached.items() if isinstance(v, Mapping) and _matches(key, item, k, v, same_account=True, include_viewings=feature == "history")}
        if not rows or any(current.matches(base_key_from_history_event(k), _status_item(cached[k]), same_account=True) for k in rows):
            return None
        stale |= rows
    _remove_baseline(provider, instance, feature, sorted(stale))
    _emit("leftovers:cleared", dst=provider, instance=instance, feature=feature, count=len(stale))
    keys = [key for key, _ in titles]
    return dict(ok=True, attempted=len(keys), confirmed=len(keys), removed=len(keys), skipped=0, unresolved=0, errors=0,
                confirmed_keys=keys, unresolved_keys=[])


REMOVE_WORKERS = 6
_Result = TypeVar("_Result")


def _by_account(identities: list[tuple[str, str]], run: Callable[[tuple[str, str]], _Result]) -> list[_Result]:
    groups: dict[str, list[tuple[str, str]]] = {}
    for identity in identities:
        groups.setdefault(identity[0], []).append(identity)

    def chain(group: list[tuple[str, str]]) -> list[tuple[tuple[str, str], _Result]]:
        return [(identity, action_jobs.account_run(identity, run)) for identity in group]

    done: dict[tuple[str, str], _Result] = {}
    if len(groups) < 2:
        for group in groups.values():
            done.update(chain(group))
    else:
        with ThreadPoolExecutor(max_workers=min(len(groups), REMOVE_WORKERS), thread_name_prefix="cw-remove") as pool:
            futures = [pool.submit(copy_context().run, chain, group) for group in groups.values()]
            for future in futures:
                done.update(future.result())
    return [done[identity] for identity in identities]


@_read_scope
def remove_direct(payload, request=None):
    from api import editorAPI as api

    feature, selected = _selection(payload, request)
    requested = payload.get("providers")
    if not isinstance(requested, list) or not requested:
        raise HTTPException(400, "Select at least one provider instance")
    cfg, user = api.load_config(), request_user(request)
    available = {(row["provider"], row["instance"]): row
                 for row in api._filter_targets_for_request(cfg, request, api._editor_send_targets(cfg, feature))}
    identities = []
    for row in requested:
        if not isinstance(row, Mapping):
            raise HTTPException(400, "Invalid provider selection")
        identity = (str(row.get("provider") or "").upper(), normalize_instance_id(row.get("instance")))
        if identity not in identities:
            identities.append(identity)

    def one(identity: tuple[str, str]) -> dict[str, Any]:
        entry = available.get(identity)
        if entry is None or not user_can_access_instance(cfg, user, *identity):
            return dict(provider=identity[0], instance=identity[1], ok=False, error="provider_not_allowed", result=dict(errors=1))
        base = {k: entry[k] for k in ("provider", "instance", "label", "instance_label", "display")}
        if not _direct_supported(identity[0], feature, selected):
            cleared = _clear_leftovers(cfg, feature, identity, selected) if identity[0] == "CROSSWATCH" or payload.get("leftovers") is True else None
            if cleared:
                return dict(base, ok=True, result=cleared)
            return dict(base, ok=False, error="needs_live_match", result={})
        try:
            result = _remove_direct_target(cfg, feature, identity, selected)
            return dict(base, ok=result["ok"], result=result)
        except Exception:
            LOG.exception("Direct editor removal failed for %s/%s", *identity)
            return dict(base, ok=False, error="remove_failed", result=dict(errors=1))

    with _sync_guard():
        results = _by_account(identities, one)
    totals = {key: sum(int(r["result"].get(key, 0)) for r in results)
              for key in ("attempted", "confirmed", "removed", "skipped", "unresolved", "errors")}
    return dict(ok=all(r["ok"] for r in results), operation="remove", kind=feature, direct=True,
                selected=len(selected), results=results, **totals)


@_read_scope
def remove_selected(payload, request=None):
    if payload.get("confirmed") is not True and payload.get("dry_run") is not True:
        raise HTTPException(400, "Confirm removal before continuing")
    with _sync_guard():
        kept = _take_plan(payload, request)
        if kept is not None:
            from api import editorAPI as api
            cfg = api.load_config()
            _, feature, selected, targets, digest, _ = kept
        else:
            cfg, feature, selected, targets, digest, _ = _plan(payload, request)
        if payload.get("preview_id") != digest:
            raise HTTPException(409, "The removal targets changed. Check the selection again.")
        requested = payload.get("providers")
        if not isinstance(requested, list) or not requested:
            raise HTTPException(400, "Select at least one provider instance")
        target_map = {(t["provider"], t["instance"]): t for t in targets}
        identities = []
        for row in requested:
            if not isinstance(row, Mapping):
                raise HTTPException(400, "Invalid provider selection")
            identity = (str(row.get("provider") or "").upper(), normalize_instance_id(row.get("instance")))
            if identity not in target_map:
                raise HTTPException(400, "Selected provider instance has no matching synced records")
            if identity not in identities:
                identities.append(identity)

        def one(identity: tuple[str, str]) -> dict[str, Any]:
            target = target_map[identity]
            entry: dict[str, Any] = {k: target[k] for k in ("provider", "instance", "label", "instance_label", "display")}
            try:
                result = _remove_target(cfg, feature, target, dry_run=payload.get("dry_run") is True)
                entry.update(ok=result["ok"], result=result)
            except Exception:
                LOG.exception("Editor removal failed for %s/%s", *identity)
                entry.update(ok=False, error="remove_failed", result=dict(errors=1))
            return entry

        results = _by_account(identities, one)
        totals = {key: sum(int(r["result"].get(key, 0)) for r in results)
                  for key in ("attempted", "confirmed", "removed", "skipped", "unresolved", "errors")}
        return dict(ok=all(r["ok"] for r in results), operation="remove", kind=feature,
                    selected=len(selected), dry_run=payload.get("dry_run") is True, results=results, **totals)
