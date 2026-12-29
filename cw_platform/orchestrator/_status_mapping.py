# cw_platform/orchestrator/_status_mapping.py
# CrossWatch - Shared scheduled and interactive native status execution.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, replace
from uuid import uuid4

import requests

from cw_platform.ignored_items import IgnoredItems
from cw_platform.interactive_reads import read_once, use_review_reads
from cw_platform.local_db import ignored_items as ignored_store
from cw_platform.log_context import log_run_id
from cw_platform.orchestrator._reviewed import issue_run_id
from cw_platform.review_store import ReviewedIssueStore
from cw_platform.provider_instances import build_provider_config_view, normalize_instance_id
from cw_platform.reason_catalog import outcome_text
from cw_platform.run_control import SyncCancelled, raise_if_cancelled
from cw_platform.status_mapping import (
    ConflictPolicy, Decision, Direction, Endpoint, ExecutionScope, ItemScope, PairScope, ReadState, Status, TransitionCheck,
    StatusMappingValidationError, UNTRACKED_STATES, parse_mapping, plan_status, verified_baseline, verify_status_write,
)
from cw_platform.status_mapping_store import StatusStore, decode_item, decode_observation, encode_observation
from providers.sync._status_mapping import NativeStatusAdapter, StatusWriteNotSent, adapter_class


class _SkippedStatusRead(RuntimeError):
    pass


def _read_status(adapter):
    for attempt in range(2):
        adapter.unidentified = []
        try:
            return adapter.read(), list(adapter.unidentified)
        except RuntimeError as exc:
            if attempt or not str(exc).endswith("_snapshot_changed"):
                raise


def _read_status_for_plan(adapter):
    try:
        return _read_status(adapter)
    except Exception as exc:
        if not _transient_read_failure(exc):
            raise
        return _SkippedStatusRead(_read_skip_reason(exc))


def _skipped_code(record):
    return record.raw.get("_cw_skipped") if isinstance(record.raw, dict) else None


def _explanation(code, prefix):
    outcome = outcome_text(str(code or ""))
    return prefix + outcome[1] if outcome else ""


_NOTE_REASONS = frozenset({"status_conflict", "outside_opt_in_scope", "unsupported_status", "opt_in_disabled", "explicit_clear_not_supported"})


def _shown_item(target, source):
    if target.item.get("title") or not source.item.get("title"):
        return target.item
    return {**target.item, "title": source.item.get("title")}


def _entry_item(entry):
    _, _, _, a, b, decision, *_rest = entry
    target, source = (b, a) if decision.direction == Direction.FORWARD else (a, b)
    return _shown_item(target, source)


def issue_signature(pair_id, reason, item=None):
    item = item or {}
    ids = sorted((str(key), str(value)) for key, value in (item.get("ids") or {}).items() if value not in (None, ""))
    if ids or item.get("title"):
        identity = ["status", pair_id or "", item.get("type") or "", item.get("title") or "", item.get("year") or "", ids]
    else:
        identity = ["status", pair_id or "", reason]
    return hashlib.sha256(json.dumps(identity, default=str).encode()).hexdigest()


def _status_included(config, record, direction):
    if record.observation.status is None:
        return True
    rule = config.rule(direction, record.media, record.observation.status)
    return rule is not None and rule.include


class _FreshReads:
    def __init__(self, adapters):
        self.adapters = adapters
        self.snapshots = {}

    def record(self, endpoint, reference):
        adapter = self.adapters[endpoint]
        with use_review_reads(None):
            if getattr(getattr(adapter, "read_record", None), "__func__", None) is not NativeStatusAdapter.read_record:
                return adapter.read_record(reference)
            if endpoint not in self.snapshots:
                try:
                    self.snapshots[endpoint] = _read_status(adapter)
                except Exception as exc:
                    self.snapshots[endpoint] = exc
                    raise
            if isinstance(self.snapshots[endpoint], Exception):
                raise self.snapshots[endpoint]
            snapshot, unidentified = self.snapshots[endpoint]
            return snapshot.get(reference.native_id) or (None if unidentified else adapter.missing_record(reference, snapshot))


def _release(store, entry, state):
    try:
        store.release(entry[2], state, expected_state=entry[10])
    except Exception:
        pass


def pair_scope(pair):
    return PairScope(str(pair.get("id") or ""),
                     Endpoint(str(pair.get("source") or "").lower(), normalize_instance_id(pair.get("source_instance"))),
                     Endpoint(str(pair.get("target") or "").lower(), normalize_instance_id(pair.get("target_instance"))),
                     str(pair.get("mode") or "one-way") == "two-way")


def load_ignored(ctx, scope):
    base = getattr(getattr(ctx, "state_store", None), "base_path", None)
    if base is None:
        return IgnoredItems(())
    accounts = [(endpoint.provider.upper(), endpoint.instance) for endpoint in (scope.a, scope.b)]
    return IgnoredItems(ignored_store.rows(base, pair_id=scope.pair_id, accounts=accounts, feature="history"))


def capabilities(scope):
    result = {}
    for endpoint in (scope.a, scope.b):
        cls = adapter_class(endpoint.provider)
        if cls:
            result.update({(endpoint, media): value for media, value in cls.capabilities.items()})
    return result


def validate_pair(pair):
    scope = pair_scope(pair)
    if pair.get("status_mapping") and any(isinstance(value, dict) and value.get("history_dropped_mode") == "tag"
                                          for value in (pair.get("providers") or {}).values()):
        raise StatusMappingValidationError("tagging")
    return parse_mapping(pair.get("status_mapping"), scope=scope, capabilities=capabilities(scope))


def skip_reason(pair):
    history = (pair.get("features") or {}).get("history") or {}
    if pair.get("enabled", True) is False:
        return "The pair is disabled."
    if not pair.get("status_mapping"):
        return "No custom status mapping is saved. Existing provider behavior applies."
    if not isinstance(history, dict) or history.get("enable") is not True:
        return "History is disabled. Enable History to run status mapping."
    if history.get("use_source_status") is not True:
        return "Status mapping is switched off. Enable Use source watch status to run it."
    return ""


def publish_status(ctx, pair, event, **values):
    summary = dict(pair_id=pair.get("id"), feature="history", src=pair.get("source"), dst=pair.get("target"),
                   src_instance=pair.get("source_instance") or "default", dst_instance=pair.get("target_instance") or "default",
                   mode=pair.get("mode") or "one-way", **values)
    review = getattr(ctx, "interactive", None)
    if review is not None:
        review.status_mappings = [row for row in review.status_mappings if row["pair_id"] != summary["pair_id"]] + [summary]
    ctx.emit("status_mapping:" + event, **summary)


_TRANSPORT_ERRORS = (requests.Timeout, requests.ConnectionError, TimeoutError, ConnectionError)


def _causes(exc):
    seen = set()
    while isinstance(exc, BaseException) and id(exc) not in seen:
        seen.add(id(exc))
        yield exc
        exc = exc.__cause__


def _http_status(exc):
    for error in _causes(exc):
        status = getattr(error, "status_code", None)
        if type(status) is int and 100 <= status <= 599:
            return status
        if isinstance(error, requests.HTTPError):
            status = getattr(error.response, "status_code", None)
            if type(status) is int:
                return status
        match = re.fullmatch(r"[a-z]{2,20}_status(?:_[a-z]{2,20}){0,5}_http_(\d{3})", str(error))
        if match:
            return int(match.group(1))
    return None


def _transport_error(exc):
    return next((error for error in _causes(exc) if isinstance(error, _TRANSPORT_ERRORS)), None)


def _transient_read_failure(exc):
    if _transport_error(exc) is not None:
        return True
    status = _http_status(exc)
    if status is None or re.search(r"_status_write_http_\d{3}$", str(exc)):
        return False
    return status in (404, 408, 429) or 500 <= status <= 599


_HTTP_HINTS = {400: "request rejected", 401: "login rejected", 403: "access denied", 404: "not found", 408: "request timed out", 429: "rate limited"}


def _failure_detail(exc):
    transport = _transport_error(exc)
    if isinstance(transport, (requests.Timeout, TimeoutError)):
        return "no response in time"
    if transport is not None:
        return "could not connect"
    code = _http_status(exc)
    if code is None:
        return ""
    hint = _HTTP_HINTS.get(code) or ("server error" if code >= 500 else "")
    endpoint = next((value for value in (getattr(error, "endpoint", None) for error in _causes(exc)) if isinstance(value, str)), None)
    where = f" on {endpoint}" if isinstance(endpoint, str) and re.fullmatch(r"[a-z][a-z0-9/_-]{0,80}", endpoint) else ""
    return f"HTTP {code}{where}" + (f", {hint}" if hint else "")


def _read_skip_reason(exc):
    prefix = re.match(r"([a-z]{2,20})_status_", str(exc))
    provider = prefix.group(1).upper() if prefix else "The provider"
    return f"{provider} did not respond correctly ({_failure_detail(exc)}). Status mapping retries on the next sync."


def report_skipped(ctx, pair, reason):
    history = (pair.get("features") or {}).get("history") or {}
    if pair.get("status_mapping") or isinstance(history, dict) and history.get("use_source_status"):
        publish_status(ctx, pair, "skip", state="skipped", reason=reason)


def _identity_ids(record, allow_mapping):
    return (record.item.get("ids") if allow_mapping else record.raw.get("native_ids", record.item.get("ids"))) or {}


def _tokens(record, allow_mapping=True):
    ids = _identity_ids(record, allow_mapping)
    native = {k: str(v) for k, v in ids.items() if k in {"anilist", "mal", "kitsu", "anidb"} and v}
    values = native if record.media == "shows" and native else {k: str(v) for k, v in ids.items() if k in {"tmdb", "imdb", "tvdb", "simkl", "anilist", "mal", "kitsu", "anidb", "wetrakr", "trakt"} and v}
    return {(record.media, k, v) for k, v in values.items()}


def _history_add_tokens(review, endpoint):
    items = (getattr(review, "history_adds", None) or {}).get((endpoint.provider.upper(), endpoint.instance or "default")) or []
    out = set()
    for item in items:
        kind = str(item.get("type") or "")
        media = "movies" if kind == "movie" else "shows"
        ids = item.get("ids") if kind in ("movie", "show") else item.get("show_ids")
        out.update((media, key, str(value)) for key, value in (ids or {}).items() if value not in (None, ""))
    return out


def _ids_conflict(a, b, allow_mapping):
    a_ids, b_ids = _identity_ids(a, allow_mapping), _identity_ids(b, allow_mapping)
    shared = set(a_ids) & set(b_ids)
    return any(str(a_ids[key]) != str(b_ids[key]) for key in shared if key in {"anilist", "mal", "kitsu", "anidb", "tmdb", "imdb", "tvdb", "simkl", "wetrakr", "trakt"})


def _token_index(records, allow_mapping):
    index = {}
    for ident, record in records.items():
        for token in _tokens(record, allow_mapping):
            index.setdefault(token, set()).add(ident)
    return index


def _candidates(record, others, index, allow_mapping):
    hits = set().union(*(index.get(token, set()) for token in _tokens(record, allow_mapping)))
    if len(hits) > 1:
        hits = {hit for hit in hits if not _ids_conflict(record, others[hit], allow_mapping)}
    return hits


def matched_records(left, right, *, allow_mapping=True):
    index = _token_index(right, allow_mapping)
    candidates = {}
    for ident, record in left.items():
        hits = _candidates(record, right, index, allow_mapping)
        if len(hits) == 1:
            candidates[ident] = next(iter(hits))
    counts = {}
    for ident in candidates.values():
        counts[ident] = counts.get(ident, 0) + 1
    for a_id, b_id in candidates.items():
        a, b = left[a_id], right[b_id]
        if counts[b_id] == 1 and not _ids_conflict(a, b, allow_mapping):
            yield a, b


def run_status_mappings(ctx, pairs, cfg, health_map, *, store=None, adapter_overrides=None, reviews=None):
    store = store or StatusStore()
    pairs = list(pairs)
    endpoints = {endpoint for pair in pairs if not skip_reason(pair)
                 for endpoint in (pair_scope(pair).a, pair_scope(pair).b) if endpoint not in (adapter_overrides or {})}
    with store.exclusive_instances(endpoints):
        return _run_status_mappings(ctx, pairs, cfg, health_map, store=store, adapter_overrides=adapter_overrides, reviews=reviews or ReviewedIssueStore())


def _run_status_mappings(ctx, pairs, cfg, health_map, *, store, adapter_overrides=None, reviews):
    review = getattr(ctx, "interactive", None)
    preview = review is not None and review.preview
    dry_run = bool(getattr(ctx, "dry_run", False) or (cfg.get("sync") or {}).get("dry_run") or (cfg.get("sync") or {}).get("enable_add") is False)
    totals = {"updated": 0, "unresolved": 0, "errors": 0, "skipped": 0}
    adapters, snapshots, proposals, claims = {}, {}, [], {}
    unidentified = {}
    summaries = {}
    reviewed, issues = {}, {}
    run_id = "" if preview or dry_run else issue_run_id.get() or log_run_id.get()
    planning_reads = _FreshReads(adapters)

    def report(pair, reason, *, item=None, error=False, note=False, held=False):
        pair_id = pair.get("id")
        title = (item or {}).get("title") or ""
        if not error and not note and not held:
            signature = issue_signature(pair_id, reason, item)
            if pair_id not in reviewed:
                reviewed[pair_id] = reviews.reviewed_in(pair_id)
            hit = signature in reviewed[pair_id]
            issues.setdefault(pair_id, []).append({"signature": signature, "title": title, "reason": reason})
            if hit:
                summaries[pair_id]["reviewed"] += 1
                ctx.emit("status_mapping:reviewed", pair_id=pair_id, feature="history", src=pair.get("source"), dst=pair.get("target"),
                         reason=reason, title=title, level="debug")
                return
        if note:
            summaries[pair_id]["notes"] += 1
        else:
            totals["errors" if error else "unresolved"] += 1
            summaries[pair_id]["errors" if error else "unresolved"] += 1
        ctx.emit("status_mapping:review", pair_id=pair_id, feature="history", src=pair.get("source"), dst=pair.get("target"),
                 reason=reason, title=title, **({"kind": "note"} if note else {}))
        if item and error:
            ctx.emit("apply:unresolved", pair_id=pair.get("id"), feature="history", provider=pair.get("target"),
                     destination_instance=pair.get("target_instance") or "default", op="update", items=[{"item": item, "reason": reason}])
        elif item and not note:
            ctx.emit("status_mapping:skipped", pair_id=pair_id, feature="history", src=pair.get("source"), dst=pair.get("target"),
                     src_instance=pair.get("source_instance") or "default", dst_instance=pair.get("target_instance") or "default",
                     reason=reason, item=item)
        if review is not None:
            if error:
                review.failed_features.add("status mapping")
            if not preview and error and review.on_result:
                review.on_result("history", pair.get("source"), pair.get("target"), pair.get("source_instance") or "default",
                                 pair.get("target_instance") or "default", "one-way", {"errors": 1})
            notice = {"feature": "history", "provider": pair.get("target"), "reason": "Status mapping", "detail": reason + (" — " + item["title"] if item and item.get("title") else "")}
            if notice not in review.notices:
                review.notices.append(notice)

    def plan_pair(pair):
        raise_if_cancelled()
        reason = skip_reason(pair)
        if not reason and review is not None and review.allowed_features is not None and "history" not in review.allowed_features:
            reason = "History is outside this Interactive Sync selection."
        if not reason and review is not None and review.allowed_features is not None and "status mapping" in review.failed_features:
            reason = "Status mapping failed while planning. Refresh the plan to retry."
        if reason:
            report_skipped(ctx, pair, reason)
            return
        summary = summaries[pair.get("id")] = dict(state="checking", preview=preview, dry_run=dry_run,
            matched=0, unmatched=0, proposed=0, unchanged=0, excluded=0, recovered=0, updated=0, unresolved=0, errors=0, not_selected=0,
            notes=0, reviewed=0)
        publish_status(ctx, pair, "start", **summary)
        try:
            scope = pair_scope(pair)
            caps = capabilities(scope)
            config = validate_pair(pair)
            if config is None:
                return
            ignored = load_ignored(ctx, scope)
            for endpoint in (scope.a, scope.b):
                if endpoint not in adapters:
                    cls = adapter_class(endpoint.provider)
                    if cls is None:
                        raise ValueError("This provider does not support native status mapping.")
                    h = health_map.get(f"{endpoint.provider.upper()}#{endpoint.instance}") or health_map.get(endpoint.provider.upper()) or {}
                    if h.get("status") in {"down", "auth_failed"}:
                        raise ValueError("A status provider is unavailable.")
                    view = build_provider_config_view(cfg, endpoint.provider.upper(), endpoint.instance)
                    view["_cw_provider_instance"] = endpoint.instance
                    instances = (cfg.get(endpoint.provider) or {}).get("instances")
                    if instances:
                        view[endpoint.provider] = {**view[endpoint.provider], "instances": instances}
                    adapter = (adapter_overrides or {}).get(endpoint) or cls(view)
                    read = read_once(["status_mapping", asdict(endpoint)], lambda adapter=adapter: _read_status_for_plan(adapter), scoped=False)
                    if isinstance(read, _SkippedStatusRead):
                        raise read
                    snapshots[endpoint], unidentified[endpoint] = read if isinstance(read, tuple) else (read, [])
                    adapters[endpoint] = adapter
            left, right = dict(snapshots[scope.a]), dict(snapshots[scope.b])
            allow_mapping = bool((pair.get("features") or {}).get("history", {}).get("use_anime_mapping", (cfg.get("anime_mapping") or {}).get("enabled", False)))
            for sources, destinations, endpoint in ((left, right, scope.b), (right, left, scope.a)):
                if not adapters[endpoint].creates_missing or unidentified.get(endpoint) or endpoint == scope.a and not scope.two_way:
                    continue
                covered = {token for target in destinations.values() for token in _tokens(target, allow_mapping)}
                for source in list(sources.values()):
                    if _tokens(source, allow_mapping) & covered:
                        continue
                    candidate = adapters[endpoint].missing_record(replace(source, item={**source.item, "ids": _identity_ids(source, allow_mapping)}), destinations)
                    if candidate:
                        destinations[candidate.native_id] = candidate
                        covered.update(_tokens(candidate, allow_mapping))
            for endpoint in dict.fromkeys((scope.a, scope.b)):
                if unidentified.get(endpoint):
                    report(pair, f"{len(unidentified[endpoint])} {endpoint.provider.upper()} status entries without a usable ID were skipped ({unidentified[endpoint][0]}).{_explanation(unidentified[endpoint][0], ' ')}")
            matched = list(matched_records(left, right, allow_mapping=allow_mapping))
            paired = {id(record) for match in matched for record in match}
            source_sides = ((left, Direction.FORWARD), (right, Direction.REVERSE)) if scope.two_way else ((left, Direction.FORWARD),)
            unmatched = [(record, direction) for side, direction in source_sides for record in side.values()
                         if id(record) not in paired and record.observation.state != ReadState.ABSENT and not _skipped_code(record)
                         and _status_included(config, record, direction) and ignored.rule_for(record.item) is None
                         and not (record.observation.state == ReadState.UNKNOWN and record.observation.native_status in UNTRACKED_STATES)]
            missing = len(unmatched)
            summary.update(source_count=len(snapshots[scope.a]), destination_count=len(snapshots[scope.b]), matched=len(matched), unmatched=missing)
            publish_status(ctx, pair, "read", **summary)
            if missing:
                adding = {endpoint: _history_add_tokens(review, endpoint) for endpoint in dict.fromkeys((scope.a, scope.b))}
                sides = {Direction.FORWARD: (scope.b, right), Direction.REVERSE: (scope.a, left)}
                indexes = {}
                waiting, unclear = 0, []
                for record, direction in unmatched:
                    endpoint, others = sides[direction]
                    if _tokens(record, allow_mapping) & adding[endpoint]:
                        waiting += 1
                        continue
                    if endpoint not in indexes:
                        indexes[endpoint] = _token_index(others, allow_mapping)
                    if adapters[endpoint].creates_missing or _candidates(record, others, indexes[endpoint], allow_mapping):
                        unclear.append(record)
                if waiting:
                    report(pair, f"{waiting} status entries wait for titles this sync adds. They are proposed on the next sync.")
                if unclear:
                    names = [str(record.item.get("title") or record.native_id) for record in unclear[:3]]
                    more = f" and {len(unclear) - 3} more" if len(unclear) > 3 else ""
                    report(pair, f"{len(unclear)} status entries have no unique matching title on the other side ({', '.join(names)}{more}). No status was written for those entries.")
            noted = {id(record): record for record in [*(r for side in ((left, right) if scope.two_way else (left,)) for r in side.values()),
                                                       *(r for match in matched for r in match)] if _skipped_code(record)}
            guarded: set[int] = set()
            for a, b in matched:
                if id(a) in noted or id(b) in noted:
                    item = ItemScope(scope, a.media, a.native_id, b.native_id)
                    state = read_once(["status_baseline", store.key(item)], lambda item=item: store.get(item), scoped=False)
                    if state.get("pending") or state.get("pending_conflict"):
                        guarded.update((id(a), id(b)))
            for record in noted.values():
                report(pair, f"Skipped ({_skipped_code(record)}){_explanation(_skipped_code(record), ': ')}", item=record.item, held=id(record) in guarded)
            for a, b in matched:
                if id(a) in noted or id(b) in noted:
                    continue
                item = ItemScope(scope, a.media, a.native_id, b.native_id)
                state = read_once(["status_baseline", store.key(item)], lambda item=item: store.get(item), scoped=False)
                if state.get("pending_conflict"):
                    report(pair, "Multiple previous status writes need review before this title can be changed.", item=a.item, held=True)
                    continue
                baseline = store.baseline(item, state)
                pending = state.get("pending") or {}
                if pending.get("a") and pending.get("b") and not preview and not dry_run:
                    current_a = planning_reads.record(scope.a, a)
                    raise_if_cancelled()
                    current_b = planning_reads.record(scope.b, b)
                    raise_if_cancelled()
                    if current_a is None or current_b is None:
                        report(pair, "The pending status write could not be read back. Refresh before retrying.", item=a.item, held=True)
                        continue
                    code = _skipped_code(current_a) or _skipped_code(current_b)
                    if code:
                        report(pair, f"Skipped ({code})", item=a.item, held=True)
                        continue
                    a, b = current_a, current_b
                rule = next((found for record in (a, b) if (found := ignored.rule_for(record.item)) is not None), None) if ignored else None
                if rule is not None:
                    summary["excluded"] += 1
                    if review is not None and a.observation.status != b.observation.status:
                        shown = {**_shown_item(b, a), "watch_status": a.observation.status, "_cw_status_mapping": {"from": b.observation.status, "to": a.observation.status}}
                        review.ignored_items("history", scope.b.provider.upper(), scope.b.instance, [("update", shown, rule)], source=scope.a.provider.upper(),
                                             source_instance=scope.a.instance, scope="status:" + store.key(item))
                    continue
                execution = {direction: ExecutionScope(True, True, frozenset(Status) - {Status.PLANNED}) for direction in Direction}
                checks = {}
                for direction, source, target, endpoint in ((Direction.FORWARD, a, b, scope.b), (Direction.REVERSE, b, a, scope.a)):
                    rule = config.rule(direction, a.media, source.observation.status) if source.observation.status else None
                    if rule:
                        blockers = adapters[endpoint].blockers(target, rule.target)
                        checks[direction] = TransitionCheck(item, source.observation, target.observation, rule.target, verified=True, blockers=blockers)
                for direction in (Direction.FORWARD, Direction.REVERSE) if scope.two_way else (Direction.FORWARD,):
                    intention_config = replace(config, rules=tuple(rule for rule in config.rules if rule.direction == direction))
                    intention = plan_status(intention_config, item=item, a=a.observation, b=b.observation, capabilities=caps,
                        execution=execution, checks=checks, resolution=ConflictPolicy.PREFER_A if direction == Direction.FORWARD else ConflictPolicy.PREFER_B)
                    if intention.outcome in {"write", "noop"} and intention.desired is not None:
                        endpoint, ident = (scope.b, b.native_id) if direction == Direction.FORWARD else (scope.a, a.native_id)
                        claims.setdefault((endpoint, item.media, ident), set()).add(intention.desired)
                if pending.get("a") and pending.get("b"):
                    old_item = decode_item(pending.get("item") or asdict(item))
                    old_config = replace(config, scope=old_item.pair, fingerprint=pending["mapping_fingerprint"])
                    old_decision = Decision("write", "mapped", Direction(pending["direction"]), Status(pending["desired"]), item=old_item, mapping_fingerprint=old_config.fingerprint)
                    verified = verify_status_write(old_config, item=old_item, decision=old_decision, before_a=decode_observation(pending["a"]),
                                                   before_b=decode_observation(pending["b"]), after_a=a.observation, after_b=b.observation)
                    if verified.baseline:
                        if not preview and not dry_run and not store.settle(verified.baseline, expected_state=state):
                            report(pair, "Status state changed during verification. The newer operation was preserved; refresh before continuing.", item=a.item, held=True)
                        elif verified.outcome != "verified":
                            report(pair, verified.reason.replace("_", " "), item=a.item, held=True)
                        else:
                            summary["recovered"] += 1
                        continue
                    if review is None:
                        report(pair, "A previous status write needs review. Refresh Interactive sync and select this status update to retry.", item=a.item, held=True)
                        continue
                decision = plan_status(config, item=item, a=a.observation, b=b.observation, capabilities=caps, execution=execution, checks=checks, baseline=baseline)
                if decision.outcome == "conflict" and review is not None:
                    winner = review.conflict("history", "status:" + store.key(item), scope.a.provider.upper() + "#" + scope.a.instance,
                                             scope.b.provider.upper() + "#" + scope.b.instance,
                                             {"watch_status": a.observation.status, "_cw_status_mapping": True, "title": a.item.get("title")},
                                             {"watch_status": b.observation.status, "_cw_status_mapping": True, "title": b.item.get("title")}, "")
                    resolution = ConflictPolicy.PREFER_A if winner == scope.a.provider.upper() + "#" + scope.a.instance else ConflictPolicy.PREFER_B if winner else None
                    if resolution:
                        decision = plan_status(config, item=item, a=a.observation, b=b.observation, capabilities=caps, execution=execution,
                                               checks=checks, baseline=baseline, resolution=resolution)
                if decision.outcome == "noop":
                    if pending:
                        report(pair, "A previous status write changed other fields or returned an unexpected state. Review the provider before changing this mapping.", item=a.item, held=True)
                        continue
                    summary["unchanged"] += 1
                    if not preview and not dry_run and not state.get("pending"):
                        if not store.settle(verified_baseline(config, item, a.observation, b.observation), expected_state=state):
                            report(pair, "Status state changed since planning. The newer operation was preserved; refresh before continuing.", item=a.item, held=True)
                    continue
                if decision.outcome != "write":
                    blockers = {text for check in checks.values() for text in check.blockers}
                    if pending and decision.reason == "caught_up":
                        report(pair, "A previous status write could not be verified. Review the provider before retrying.", item=a.item, held=True)
                    elif decision.reason == "rewatch_state_preserved":
                        rewatching = scope.a if decision.direction == Direction.REVERSE else scope.b
                        report(pair, f"Skipped, being rewatched on {rewatching.provider.upper()}, status left unchanged", item=a.item, note=not pending, held=bool(pending))
                    elif decision.reason == "completed_destination_preserved" and not pending:
                        summary["excluded"] += 1
                    elif decision.reason not in {"excluded", "source_absent", "watchlist_managed", "caught_up"}:
                        report(pair, decision.reason.replace("_", " "), item=a.item, held=bool(pending),
                               note=not pending and (decision.reason in _NOTE_REASONS or decision.reason in blockers))
                    else:
                        summary["excluded"] += 1
                    continue
                proposals.append((pair, config, item, a, b, decision, state))
        except MemoryError:
            raise
        except Exception as exc:
            code = str(exc)
            if isinstance(exc, _SkippedStatusRead) or _transient_read_failure(exc):
                totals["skipped"] += 1
                summaries.pop(pair.get("id"), None)
                proposals[:] = [proposal for proposal in proposals if proposal[0] is not pair]
                skip = str(exc) if isinstance(exc, _SkippedStatusRead) else _read_skip_reason(exc)
                publish_status(ctx, pair, "skip", state="skipped", reason=skip)
                if callable(getattr(ctx, "emit_info", None)):
                    ctx.emit_info(f"[!] Status mapping skipped for {pair.get('source')} and {pair.get('target')}: {skip}")
                return
            reason = code if re.fullmatch(r"[a-z]{2,20}_status(?:_[a-z]{2,20}){1,5}(?:_http_\d{3})?", code) else type(exc).__name__
            detail = _failure_detail(exc)
            report(pair, f"Status read or planning failed ({reason}{'; ' + detail if detail else ''}). Refresh before retrying.{_explanation(reason, ' ')}", error=True)

    for pair in pairs:
        plan_pair(pair)

    before_reads = _FreshReads(adapters)
    written = []
    touched_records = set()
    queued = {}
    try:
        for pair, config, item, a, b, decision, state in proposals:
            raise_if_cancelled()
            source, target = (a, b) if decision.direction == Direction.FORWARD else (b, a)
            source_ep, target_ep = (item.pair.a, item.pair.b) if decision.direction == Direction.FORWARD else (item.pair.b, item.pair.a)
            shown = _shown_item(target, source)
            pending = state.get("pending") or {}
            if pending and not (
                review is not None and pending.get("direction") == decision.direction and pending.get("desired") == decision.desired
                and store.key(decode_item(pending.get("item") or asdict(item))) == store.key(item)
                and pending.get("a") == encode_observation(a.observation) and pending.get("b") == encode_observation(b.observation)
            ):
                report(pair, "A different status operation is still pending for this title. Resolve the original operation before applying this change.", item=shown, held=True)
                continue
            owners = store.pending_targets().get((target_ep, item.media, target.native_id), set())
            if owners and (not pending or review is None or owners != {store.key(item)}):
                report(pair, "A previous status write for this destination needs review before another pair can change it.", item=shown, held=True)
                continue
            if len(claims[target_ep, item.media, target.native_id]) > 1:
                report(pair, "Other pairs propose a different status for this title.", item=shown)
                continue
            summaries[pair.get("id")]["proposed"] += 1
            display = {**shown, "watch_status": decision.desired.value,
                       "_cw_status_mapping": {"from": target.observation.status, "to": decision.desired.value}}
            selected = True
            if review is not None:
                from cw_platform.id_map import canonical_key
                selected = bool(review.filter("history", target_ep.provider.upper(), target_ep.instance, "update", [display],
                                source=source_ep.provider.upper(), source_instance=source_ep.instance,
                                before={canonical_key(display): {"watch_status": target.observation.status, "_cw_status_mapping": True}}, scope="status:" + store.key(item)))
            if preview or dry_run or not selected:
                if not preview and not selected:
                    summaries[pair.get("id")]["not_selected"] += 1
                if pending and not preview and not dry_run and not selected:
                    report(pair, "The previous status write is still pending. Refresh Interactive sync to review its retry.", item=shown, held=True)
                continue
            records = {(item.pair.a, item.media, a.native_id), (item.pair.b, item.media, b.native_id)}
            if records & touched_records:
                report(pair, "Another status update for this title is still being verified in this run. It will be applied on the next run.", item=shown, held=True)
                continue
            try:
                current_a = before_reads.record(item.pair.a, a)
                raise_if_cancelled()
                current_b = before_reads.record(item.pair.b, b)
                raise_if_cancelled()
                if current_a is None or current_b is None or (current_a.observation, current_b.observation) != (a.observation, b.observation):
                    report(pair, "The title changed since planning. Refresh before applying its status.", item=shown, held=True)
                    continue
                operation = pending or {"operation_id": uuid4().hex, "item": asdict(item), "direction": decision.direction, "desired": decision.desired, "mapping_fingerprint": config.fingerprint,
                                        "a": encode_observation(a.observation), "b": encode_observation(b.observation)}
                reserved_state = {**state, "pending": operation}
                if not store.reserve(item, reserved_state, expected_pending=pending or None):
                    report(pair, "A pending status operation now protects this title or destination. Refresh before applying its status.", item=shown, held=True)
                    continue
                entry = (pair, config, item, a, b, decision, source_ep, target, target_ep, operation, reserved_state)
                if callable(getattr(adapters[target_ep], "write_many", None)):
                    touched_records.update(records)
                    queued.setdefault(target_ep, []).append((entry, state))
                    continue
                with use_review_reads(None):
                    raise_if_cancelled()
                    touched_records.update(records)
                    try:
                        adapters[target_ep].write(target, decision.desired)
                    except StatusWriteNotSent as exc:
                        _release(store, entry, state)
                        report(pair, _explanation(exc, "") or "Status update was not sent yet. It is tried again on the next sync.", item=shown, note=True)
                        continue
                written.append(entry)
            except MemoryError:
                raise
            except Exception as exc:
                report(pair, f"Status update could not be verified ({type(exc).__name__}). Review before retrying.", item=shown, error=True)
    except BaseException:
        for entries in queued.values():
            for entry, state in entries:
                _release(store, entry, state)
        raise
    cancelled = None
    for target_ep, entries in queued.items():
        if cancelled is None:
            try:
                raise_if_cancelled()
            except SyncCancelled as exc:
                cancelled = exc
        if cancelled is not None:
            errors = [cancelled] * len(entries)
        else:
            try:
                with use_review_reads(None):
                    errors = adapters[target_ep].write_many([(entry[7], entry[5].desired) for entry, _ in entries])
                if not isinstance(errors, list) or len(errors) != len(entries):
                    raise RuntimeError("status_batch_result_mismatch")
            except SyncCancelled as exc:
                cancelled = exc
                continue
            except MemoryError:
                raise
            except Exception as exc:
                errors = [exc] * len(entries)
        for (entry, state), error in zip(entries, errors):
            if error is None:
                written.append(entry)
            elif isinstance(error, MemoryError):
                raise error
            elif isinstance(error, SyncCancelled):
                cancelled = error
                _release(store, entry, state)
            elif isinstance(error, StatusWriteNotSent):
                _release(store, entry, state)
                report(entry[0], _explanation(error, "") or "Status update was not sent yet. It is tried again on the next sync.", item=_entry_item(entry), note=True)
            else:
                report(entry[0], f"Status update could not be verified ({type(error).__name__}). Review before retrying.", item=_entry_item(entry), error=True)
    if cancelled is not None:
        raise cancelled
    after_reads = _FreshReads(adapters)
    for entry in written:
        pair, config, item, a, b, decision, source_ep, target, target_ep, operation, reserved_state = entry
        shown = _entry_item(entry)
        try:
            after_a = after_reads.record(item.pair.a, a)
            after_b = after_reads.record(item.pair.b, b)
            if after_a is None or after_b is None:
                raise RuntimeError("status_readback_missing")
            write_item = decode_item(operation["item"])
            write_config = replace(config, scope=write_item.pair, fingerprint=operation["mapping_fingerprint"])
            write_decision = replace(decision, item=write_item, mapping_fingerprint=write_config.fingerprint)
            verified = verify_status_write(write_config, item=write_item, decision=write_decision, before_a=a.observation, before_b=b.observation,
                                           after_a=after_a.observation, after_b=after_b.observation)
            if verified.baseline and not store.settle(verified.baseline, expected_state=reserved_state):
                report(pair, "Status state changed during verification. The newer operation was preserved; refresh before continuing.", item=shown, held=True)
                continue
            if verified.outcome != "verified":
                report(pair, verified.reason.replace("_", " "), item=shown, held=True)
            else:
                totals["updated"] += 1
                summaries[pair.get("id")]["updated"] += 1
                ctx.emit("status_mapping:updated", pair_id=pair.get("id"), feature="history", provider=target_ep.provider.upper(),
                         instance=target_ep.instance, title=shown.get("title") or "", before=target.observation.status, after=decision.desired.value)
                if review is not None and review.on_result:
                    review.on_result("history", source_ep.provider.upper(), target_ep.provider.upper(), source_ep.instance, target_ep.instance, "one-way", {"updated": 1})
                ctx.emit("apply:done", pair_id=pair.get("id"), provider=target_ep.provider.upper(), instance=target_ep.instance,
                         feature="history", op="update", updated=1, count=1, status_mapping=True)
        except MemoryError:
            raise
        except Exception as exc:
            report(pair, f"Status update could not be verified ({type(exc).__name__}). Review before retrying.", item=shown, error=True)
    for pair in pairs:
        if pair.get("id") in summaries:
            summary = summaries[pair.get("id")]
            summary["state"] = "attention" if summary["errors"] else "complete"
            if run_id and issues.get(pair.get("id")):
                try:
                    reviews.record_issues(run_id, pair.get("id"), issues[pair.get("id")])
                except Exception:
                    pass
            publish_status(ctx, pair, "done", **summary)
    return totals
