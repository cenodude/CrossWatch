# services/interactive_sync_report.py
# CrossWatch - Interactive Sync Completion Reports
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
import json
import time
from cw_platform.orchestrator._interactive import fingerprint
from cw_platform.orchestrator._guards import GUARD_EVENT, guard_record, upsert_guard
from cw_platform.matching_details import match_details
from cw_platform.reason_labels import friendly_reason, reason_hint, reason_message


COUNTERS = ("added", "updated", "removed", "skipped", "unresolved", "blocked", "errors")


def notice_subject(event):
    attributed = str(event.get("event") or "") == "feature:error"
    provider = event.get("provider") if attributed else event.get("dst") or event.get("provider")
    out = {"provider": str(provider or "")[:80]}
    if attributed and event.get("side"):
        out["side"] = str(event["side"])[:32]
    if attributed and event.get("src") and event.get("dst"):
        out["route"] = f"{event['src']} to {event['dst']}"[:170]
    return out


def count(value):
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


def timestamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds")


class SyncReport:
    def __init__(self, store=None, pair=None):
        self.started = time.time()
        self.features = []
        self.notices = {}
        self.notice_overflow = 0
        self.cancelled = False
        self.store = store
        self.pair = pair or {}
        self.operations = {}
        self.authoritative = set()
        self.detail_omitted = {}
        self.accepted_unverified = {}
        self.cloud_results = {}
        self.status_mappings = {}
        self.guards = []
        if store is not None:
            store.clear_report_issues()

    def item_event(self, value):
        if self.store is None:
            return
        name = value.get("event")
        provider = str(value.get("provider") or value.get("dst") or "")[:160]
        feature = str(value.get("feature") or "")[:32]
        if name in ("apply:add:start", "apply:update:start", "apply:remove:start"):
            self.operations[(provider, feature)] = name.split(":")[1]
            return
        if name not in ("apply:unresolved", "archive:item_failures"):
            return
        operation = str(value.get("op") or self.operations.get((provider, feature), "add"))
        scope = (provider, feature, operation)
        provisional = name == "apply:unresolved"
        if provisional and scope in self.authoritative:
            return
        if not provisional:
            self.authoritative.add(scope)
            self.store.clear_report_issues(*scope)
            self.detail_omitted.pop(scope, None)
        else:
            self.detail_omitted[scope] = self.detail_omitted.get(scope, 0) + count(value.get("omitted"))
        instances = {self.pair.get(side + "_instance") or "default" for side in ("source", "target") if self.pair.get(side) == provider}
        instance = str(value.get("destination_instance") or (next(iter(instances)) if len(instances) == 1 else ""))[:160]
        for raw in value.get("items") or []:
            if not isinstance(raw, dict):
                continue
            item = raw.get("item")
            if not isinstance(item, dict):
                item = raw
            safe_item: dict[str, object] = {key: str(item[key])[:500] for key in ("title", "name", "type", "year", "season", "episode", "series_title", "show_title") if item.get(key) is not None}
            ids = item.get("ids") or {}
            safe_item["ids"] = {key: str(ids[key])[:128] for key in ("imdb", "tmdb", "tvdb", "trakt", "simkl", "mal", "anilist") if isinstance(ids, dict) and ids.get(key)}
            show_ids = item.get("show_ids")
            if isinstance(show_ids, dict):
                safe_item["show_ids"] = {key: str(show_ids[key])[:128] for key in ("imdb", "tmdb", "tvdb", "trakt", "simkl", "mal", "anilist") if show_ids.get(key)}
            reason = str(raw.get("reason") or raw.get("hint") or "The provider did not confirm this change.")[:2000]
            explanation = reason_message(reason, provider=provider, feature=feature)
            provider_hint = reason_hint(raw.get("hint"), reason)
            if provider_hint:
                explanation = reason_message(provider_hint, provider=provider, feature=feature) or explanation
            key = str(raw.get("key") or "")[:500]
            row = dict(provider=provider, instance=instance, feature=feature, operation=operation,
                       result="blocked" if raw.get("promoted") else "unresolved" if provisional else "failed",
                       key=key, item=safe_item, reason=reason, explanation=explanation)
            row["reason_origin"] = "current_attempt"
            row["reason_label"] = friendly_reason(provider_hint or reason)
            if provider_hint:
                row["hint"] = provider_hint
            details = match_details(raw.get("match_details"))
            if details:
                row["match_details"] = details
            self.store.put_report_issue(fingerprint([scope, key or safe_item]), row, provisional)

    def event(self, value):
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except (ValueError, TypeError):
                return
        if not isinstance(value, dict):
            return
        name = str(value.get("event") or "")
        if name in ("status_mapping:start", "status_mapping:read", "status_mapping:done", "status_mapping:skip"):
            self.status_mappings[value.get("pair_id")] = {key: item for key, item in value.items() if key != "event"}
        if name in ("apply:add:done", "apply:update:done", "apply:remove:done"):
            key = (name, value.get("dst"), value.get("destination_instance"), value.get("feature"))
            self.accepted_unverified[key] = count(value.get("accepted_unverified"))
        if name == "apply:add:done" and not value.get("dry_run"):
            for row in value.get("cloud_results") or []:
                key = (value.get("dst"), value.get("destination_instance"), row["key"])
                self.cloud_results[key] = dict(row, provider=value.get("dst"), instance=value.get("destination_instance"))
        self.item_event(value)
        if name in ("feature:cancelled", "run:cancelled"):
            self.cancelled = True
        if name == GUARD_EVENT:
            upsert_guard(self.guards, {key: item for key, item in value.items() if key != "event"})
            return
        if guard_record(name, value, {}) is not None:
            return
        reasons = {
            "feature:error": "A feature could not finish. Check Events for the provider error.",
            "feature:unsupported": "A provider does not support this feature or is unavailable.",
            "playlist:mapping:error": "A playlist mapping could not finish. Check Events for details.",
            "playlist:order:deferred": "Playlist membership changes were processed, but ordering needs new entry IDs. The next sync can apply the order.",
            "writes:skipped": "Writes were skipped by the sync engine.",
            "pair:skip": "The pair was skipped by the sync engine.",
            "run:pair:skip": "The pair was skipped by the sync engine.",
            "history:rewatch_reset_unavailable": "Trakt rewatch resets were skipped because Plex is not reading marked watched items.",
        }
        reason = reasons.get(name)
        if not reason:
            return
        feature = str(value.get("feature") or "")[:32]
        subject = notice_subject(value)
        provider = subject["provider"]
        key = (name, feature, provider, subject.get("route", ""), str(value.get("src") or "")[:80], str(value.get("dst") or "")[:80])
        if key in self.notices:
            self.notices[key]["occurrences"] += 1
        elif len(self.notices) < 100:
            self.notices[key] = dict(event=name, feature=feature, reason=reason, occurrences=1,
                                     detail=str(value.get("detail") or "")[:300], **subject)
        else:
            self.notice_overflow += 1

    def record(self, feature, src, dst, src_instance, dst_instance, mode, result):
        totals = {key: count(result.get(key)) for key in COUNTERS}
        manual_excluded = min(totals["blocked"], count(result.get("manual_excluded")))
        totals["blocked"] -= manual_excluded
        ignored = count(result.get("ignored"))
        destinations = []
        if mode == "two-way" and feature != "playlists":
            for side, provider, instance in (("A", src, src_instance), ("B", dst, dst_instance)):
                row = dict(provider=provider, instance=instance,
                           added=count(result.get(f"adds_to_{side}")),
                           updated=count(result.get(f"upd_to_{side}")),
                           removed=count(result.get(f"rem_from_{side}")),
                           unresolved=count(result.get(f"unresolved_to_{side}")))
                for key in ("skipped", "errors"):
                    row[key] = sum(count((result.get(f"res{side}_{op}") or {}).get(key)) for op in ("add", "update", "remove"))
                row["skipped"] += count(result.get(f"unknown_date_skipped_to_{side}"))
                destinations.append(row)
            for key in ("added", "updated", "removed"):
                totals[key] = sum(row[key] for row in destinations)
            totals["unresolved"] = count(result.get("unresolved", sum(row["unresolved"] for row in destinations)))
            for key in ("skipped", "errors"):
                totals[key] += count(result.get(f"{key}_to_A")) + count(result.get(f"{key}_to_B"))
        elif feature != "playlists":
            destinations.append(dict(provider=dst, instance=dst_instance, **totals))
        existing = next((row for row in self.features if row["feature"] == feature), None)
        if existing is None:
            self.features.append(dict(feature=feature, **totals, manual_excluded=manual_excluded, ignored=ignored, destinations=destinations))
            return
        for key in COUNTERS:
            existing[key] += totals[key]
        existing["manual_excluded"] += manual_excluded
        existing["ignored"] += ignored
        for row in destinations:
            same = next((known for known in existing["destinations"]
                         if (known["provider"], known["instance"]) == (row["provider"], row["instance"])), None)
            if same is None:
                existing["destinations"].append(row)
                continue
            for key, value in row.items():
                if key not in ("provider", "instance"):
                    same[key] = same.get(key, 0) + value

    def finish(self, session, execution, result):
        totals = {key: count(result.get(key)) if result is not None else sum(row[key] for row in self.features) for key in COUNTERS}
        manual_excluded = sum(row["manual_excluded"] for row in self.features)
        engine_blocked = totals["blocked"] if result is not None else totals["blocked"] + manual_excluded
        if result is not None:
            manual_excluded = min(totals["blocked"], manual_excluded)
            totals["blocked"] -= manual_excluded
        requested = len(execution.selected)
        not_reached = len(execution.selected - execution.seen)
        cancelled = self.cancelled or bool((result or {}).get("cancelled"))
        outcome = "cancelled" if cancelled else "incomplete" if result is None or not result.get("ok", True) else "attention" if not_reached or any(totals[k] for k in ("errors", "unresolved", "blocked")) or self.notices or self.guards else "success"
        counts = session.store.counts if session.store else {}
        return dict(version=3, run_id="interactive-" + session.id, pair=dict(session.pair),
                    started_at=timestamp(self.started), finished_at=timestamp(time.time()),
                    duration_seconds=session.progress.public().get("elapsed_seconds", 0),
                    outcome=outcome, totals=totals, requested=requested,
                    accepted_unverified=sum(self.accepted_unverified.values()),
                    cloud_results=list(self.cloud_results.values()),
                    status_mappings=list(self.status_mappings.values()),
                    manual_excluded=manual_excluded, ignored=sum(row["ignored"] for row in self.features), engine_blocked=engine_blocked,
                    proposed=count(counts.get("changes")),
                    not_selected=max(0, count(counts.get("changes")) - requested),
                    reached_execution=requested - not_reached, not_reached=not_reached,
                    conflicts_reviewed=count(counts.get("conflicts")),
                    features=self.features, notices=list(self.notices.values()), notice_overflow=self.notice_overflow,
                    guards=list(self.guards), guarded=len(self.guards),
                    issue_count=self.store.report_page(limit=1)["total"] if self.store is not None else 0,
                    issue_details_omitted=sum(self.detail_omitted.values()),
                    review_notices=session.plan.notices[:100],
                    requests=session.progress.public().get("total_requests", 0),
                    requests_by_provider=session.progress.public().get("total_requests_by_provider", {}),
                    accounting_note="Totals use the existing sync engine's provider results. Mapping and manual exclusions are shown separately from blocked items; the raw engine blocked count includes both. Skips can include items already present. Errors and protection counts can overlap or describe a whole batch; they are not an item-by-item receipt. Playlist totals count playlist contents and ordering operations.",
                    incomplete_note="Some writes may have completed before the interruption without final counts. Check Events before starting another sync." if outcome in ("cancelled", "incomplete") else "")
