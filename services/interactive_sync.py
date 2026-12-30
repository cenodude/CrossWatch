# services/interactive_sync.py
# CrossWatch - Interactive Sync Sessions
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
import json
import logging
import threading
import time
from typing import Any
import uuid

from _logging import _redact_log_text
from cw_platform.local_db import ignored_items
from cw_platform.orchestrator import Orchestrator
from cw_platform.orchestrator._interactive import InteractivePlan, config_fingerprint, fingerprint
from cw_platform.orchestrator._guards import GUARD_EVENT, guard_record, upsert_guard
from cw_platform.playlist_exclusions import entry_key, unmoved_entries
from cw_platform.value_coercion import coerce_bool
from cw_platform.interactive_reads import ReviewReads
from .interactive_sync_store import ReviewStore
from .interactive_sync_progress import SyncProgress
from .interactive_sync_report import SyncReport, notice_subject

SESSION_TTL = 24 * 60 * 60
MAX_SESSIONS = 24
PRIORITY_NOTICES = frozenset({"feature:error", "playlist:mapping:error"})
LOCK = threading.RLock()
SESSIONS: dict[str, Session] = {}
LOG = logging.getLogger(__name__)


@dataclass
class Session:
    pair_id: str
    owner: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    status: str = "reading"
    revision: int = 0
    touched: float = field(default_factory=time.monotonic)
    plan: InteractivePlan = field(default_factory=InteractivePlan)
    config_hash: str = ""
    review_hash: str = ""
    mapping_version: str = ""
    pair: dict[str, Any] = field(default_factory=dict)
    import_pair: dict[str, Any] | None = None
    new_tracker: dict[str, Any] | None = None
    message: str = "Reading providers and building the sync plan…"
    summary: dict[str, Any] = field(default_factory=dict)
    progress: SyncProgress = field(default_factory=SyncProgress)
    planned_at: int = field(default_factory=lambda: int(time.time()))
    store: ReviewStore | None = None
    selection_version: int = 0
    apply_review: dict[str, Any] | None = None
    local_plan: bool = False
    report: dict[str, Any] | None = None
    reads: ReviewReads | None = None

    def public(self):
        return dict(ok=True, id=self.id, pair_id=self.pair_id, pair=self.pair, status=self.status, tracker_import=self.import_pair is not None,
                    tracker_pending=self.new_tracker is not None,
                    revision=self.revision, message=self.message, progress=self.progress.public(),
                    counts=dict(self.store.counts) if self.store else dict(changes=0, conflicts=0, attention=0, selected=0, ignored=0),
                    features=list(self.store.features) if self.store else [], selection_version=self.selection_version,
                    completed_features=sorted(self.plan.completed_features), failed_features=sorted(self.plan.failed_features),
                    notices=self.plan.notices[:100], guards=self.plan.guards[:50], status_mappings=self.plan.status_mappings,
                    summary=self.summary, apply_review=self.apply_review, report=self.report)

    def close(self):
        if self.store is not None:
            self.store.close()
            self.store = None
        if self.reads is not None:
            self.reads.close()
            self.reads = None

    def config(self, cfg: dict[str, Any]) -> dict[str, Any]:
        if self.new_tracker is not None:
            from services.tracker_import import preview_config

            cfg = preview_config(cfg, self.new_tracker)
        return {**cfg, "pairs": [deepcopy(self.import_pair)]} if self.import_pair is not None else cfg


def prune():
    now = time.monotonic()
    for sid, session in list(SESSIONS.items()):
        if session.status not in ("reading", "applying") and now - session.touched > SESSION_TTL:
            session.close()
            del SESSIONS[sid]


def mapping_version(cfg=None):
    from cw_platform.config_base import CONFIG_BASE
    from cw_platform.local_db.manual_policy import load_policy
    from cw_platform.anime_mapping.overrides import load_overrides
    from cw_platform.anime_mapping.storage import paths

    dataset = paths(((cfg or {}).get("anime_mapping") or {}).get("release_tag", "v3"))["db"]
    stamp = dataset.stat().st_mtime_ns if dataset.exists() else 0
    excluded = sorted(entry_key(e) for e in unmoved_entries(cfg or {}))
    return fingerprint([load_policy(CONFIG_BASE()), load_overrides(), stamp, excluded, ignored_items.fingerprint(CONFIG_BASE())])


def review_hash(cfg: dict[str, Any]) -> str:
    root = cfg.get("playlists") if isinstance(cfg, dict) else None
    if not isinstance(root, dict) or "exclusions" not in root:
        return config_fingerprint(cfg)
    return config_fingerprint({**cfg, "playlists": {k: v for k, v in root.items() if k != "exclusions"}})


def build(session: Session, cfg: dict[str, Any], choices: dict[str, str], *, store=None, selected=None, collecting=False) -> tuple[InteractivePlan, dict[str, Any]]:
    plan = InteractivePlan(choices=dict(choices), planned_at=session.planned_at,
                           record_rows=store is not None or selected is None, selected=selected or set(), copy_rows=store is None,
                           reads=session.reads, collecting=collecting,
                           allowed_features=set(session.plan.completed_features) if selected is not None else None)
    if plan.allowed_features is not None:
        plan.failed_features = session.plan.failed_features - plan.allowed_features
        plan.notices = deepcopy([notice for notice in session.plan.notices
                                if notice.get("feature") in plan.failed_features
                                or notice.get("reason") == "Status mapping" and "status mapping" in plan.failed_features])
    plan.on_progress = session.progress.event
    if store is not None:
        plan.rows = store.rows
        plan.conflicts = store.conflicts
    preview_cfg = deepcopy(cfg)
    preview_cfg["_cw_readonly"] = True

    def progress(line):
        session.progress.event(line)
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            return
        name = str(event.get("event") or "")
        feature = str(event.get("feature") or "")
        if name == GUARD_EVENT:
            upsert_guard(plan.guards, {key: value for key, value in event.items() if key != "event"})
            return
        if guard_record(name, event, {}) is not None:
            return
        if name in {"history:cloud_read", "history:rewatch_reset_unavailable", "feature:error", "feature:unsupported", "pair:skip", "run:pair:skip", "playlist:mapping:error", "writes:skipped"}:
            if name in PRIORITY_NOTICES and len(plan.notices) >= 100:
                replace = next((i for i, notice in enumerate(plan.notices) if notice.get("event") not in PRIORITY_NOTICES), None)
                if replace is not None:
                    plan.notices.pop(replace)
            if len(plan.notices) < 100:
                plan.notices.append(dict(event=name, feature=feature, reason=str(event.get("reason") or name),
                                         detail=str(event.get("detail") or "")[:300],
                                         error=_redact_log_text(event.get("error") or "")[:500], **notice_subject(event)))

    from services.sync_execution import process_enabled, review_request

    if not session.local_plan and store is not None and session.reads is not None and process_enabled(cfg):
        from api import syncAPI
        from services.sync_supervisor import supervise

        job = dict(config=preview_cfg, run_id="interactive-" + session.id, trigger={"kind": "interactive"},
                   pair_scope_ids=[session.pair_id], review=review_request(plan, store))
        summary = supervise(job, progress, syncAPI._rt()[8], plan)
    else:
        mgr = Orchestrator(preview_cfg, on_progress=progress, interactive=plan)
        summary = mgr.run(dry_run=True, pair_scope_ids=[session.pair_id], write_state_json=False)
    if plan.failed_features:
        for rows in (plan.rows, plan.conflicts):
            for key in list(rows):
                if rows[key]["feature"] in plan.failed_features:
                    del rows[key]
        plan.completed_features -= plan.failed_features
        plan.seen.intersection_update(plan.rows)
    return plan, summary


def _empty_review(plan, summary):
    return (bool(summary.get("ok")) and not plan.rows.has_open() and not plan.conflicts and not plan.notices and not plan.guards
            and not any(summary.get(key) for key in ("cancelled", "errors", "unresolved", "blocked")))


def refresh(session: Session, cfg: dict[str, Any], choices: dict[str, str], *, restart_progress=True, corrections=(), complete_empty=True, reread=True):
    cfg = session.config(cfg)
    if session.import_pair is not None:
        complete_empty = False
    if not reread and session.reads is None:
        session.status = "error"
        session.message = "No captured provider data is available. Refresh provider data first."
        session.progress.finish(session.status, session.message)
        return
    if not reread and review_hash(cfg) != session.review_hash:
        session.status = "review"
        session.message = "Settings changed. Refresh provider data before recalculating this review."
        session.progress.finish(session.status, session.message)
        return
    if reread or session.reads is None:
        if session.reads is not None:
            session.reads.close()
        session.reads = ReviewReads()
        reread = True
    if restart_progress:
        session.progress.begin("preview" if reread else "recalculate")
    version = mapping_version(cfg)
    store = ReviewStore()
    try:
        plan, summary = build(session, cfg, choices, store=store, collecting=reread)
        _finish_review(session, cfg, version, plan, summary, store, corrections=corrections, select_new=reread)
    except BaseException:
        if session.store is not store:
            store.close()
        raise
    if complete_empty and _empty_review(plan, summary) and not coerce_bool((cfg.get("sync") or {}).get("dry_run", False)):
        # An empty review has no Apply action. Finish through the normal run path
        # so provider baselines and the state-backed inventory are still saved.
        with LOCK:
            session.status = "applying"
            session.message = "No changes proposed. Saving the sync baseline."
        apply(session, cfg, set())


def _finish_review(session, cfg, version, plan, summary, store, *, corrections=(), select_new=False):
    session.progress.set_stage("finalizing", "Preparing pages and preserving selections")
    ready = bool(summary.get("ok")) or bool(plan.completed_features and plan.failed_features and not summary.get("cancelled"))
    store.finish(session.store, select_new=select_new)
    if ready:
        store.select_corrected(corrections)
    with LOCK:
        if session.store is not None:
            session.store.close()
        session.store = store
        session.plan = plan
        session.summary = summary
        session.config_hash = config_fingerprint(cfg)
        session.review_hash = review_hash(cfg)
        session.mapping_version = version
        session.revision += 1
        session.selection_version += 1
        session.apply_review = None
        session.report = None
        session.status = "review" if ready else "error"
        session.message = "Review the proposed changes. Nothing has been applied." if summary.get("ok") else "The plan could not be completed. Any displayed proposals are partial. Review the failure notices and refresh the plan to retry."
        if ready and plan.failed_features:
            session.message = "Completed features are ready to apply. Failed features are excluded; review the notices and refresh to retry them."
        if corrections and summary.get("ok"):
            session.message = "Mappings saved and the plan recalculated. Review the corrected changes before applying."
        if summary.get("cancelled"):
            session.message = "Reading cancelled. Refresh to build a new plan."
        session.touched = time.monotonic()
        session.progress.finish("cancelled" if summary.get("cancelled") else session.status, session.message)


def refresh_mappings(session, cfg, choices, corrections):
    refresh(session, cfg, choices, corrections=corrections, reread=False)


def recalculate(session, cfg, choices):
    refresh(session, cfg, choices, reread=False)


def _apply_needs_review(session, selected, reason):
    with LOCK:
        retained = len(selected & session.store.selected_ids()) if session.store else 0
        session.apply_review = dict(requested=len(selected), retained=retained, needs_review=len(selected) - retained,
                                    applied=0, reason=reason)
        session.message = "Nothing was applied. " + reason + " Review the refreshed plan before applying again."
        session.progress.finish(session.status, session.message)
    LOG.info("interactive_sync_recheck session=%s requested=%s retained=%s needs_review=%s reason=%s",
             session.id, len(selected), retained, len(selected) - retained, reason)


def apply(session: Session, cfg: dict[str, Any], selected: set[str], confirm_dry_run: bool = False):
    original_cfg = cfg
    cfg = session.config(cfg)
    from api import syncAPI

    if session.reads is None:
        session.status = "error"
        session.message = "This review can no longer be applied. Refresh provider data first."
        session.progress.finish(session.status, session.message)
        return
    session.progress.begin("apply")
    session.apply_review = None
    session.report = None
    report = SyncReport(session.store, session.pair)
    if review_hash(cfg) != session.review_hash:
        session.status = "review"
        _apply_needs_review(session, selected, "Settings changed. Refresh provider data first.")
        return
    if mapping_version(cfg) != session.mapping_version:
        refresh(session, original_cfg, session.plan.choices, restart_progress=False, complete_empty=False, reread=False)
        _apply_needs_review(session, selected, "Mappings changed.")
        return
    version = mapping_version(cfg)
    store = ReviewStore()
    try:
        plan, summary = build(session, cfg, session.plan.choices, selected=selected, store=store)
        empty_changed = not selected and not _empty_review(plan, summary)
        if not summary.get("ok") or not selected <= plan.seen or empty_changed:
            if session.store is not None:
                for detail in store.recheck_details(session.store, selected - plan.seen):
                    LOG.info("interactive_sync_proposal_changed session=%s detail=%s", session.id, json.dumps(detail, sort_keys=True))
            _finish_review(session, cfg, version, plan, summary, store)
            reason = "The local plan check could not be completed." if not summary.get("ok") else "Some selected proposals changed or are no longer available."
            if empty_changed and summary.get("ok"):
                reason = "The plan changed or needs attention."
            _apply_needs_review(session, selected, reason)
            return
    finally:
        if session.store is not store:
            store.close()
    if session.new_tracker is not None and session.import_pair is not None:
        from services.tracker_import import create_preview_tracker

        try:
            cfg = create_preview_tracker(session.new_tracker, session.import_pair, session.config_hash)
        except ValueError as exc:
            session.status = "review"
            _apply_needs_review(session, selected, str(exc))
            return
        session.new_tracker = None
        cfg = session.config(cfg)
        session.config_hash = config_fingerprint(cfg)
        session.review_hash = review_hash(cfg)
    execution = InteractivePlan(preview=False, selected=selected, choices=dict(plan.choices), planned_at=session.planned_at, record_rows=False, reads=session.reads,
                                allowed_features=set(plan.completed_features), failed_features=set(plan.failed_features), override_dry_run=confirm_dry_run)
    def progress(event):
        session.progress.event(event)
        report.event(event)

    execution.on_progress = progress
    execution.on_result = report.record
    execution.valid = lambda: mapping_version(cfg) == session.mapping_version
    execution.config_hash = config_fingerprint(cfg)
    execution.mapping_version = session.mapping_version
    try:
        overrides = {"source": "tracker-import"} if session.import_pair is not None else {"pair_id": session.pair_id}
        syncAPI._run_pairs_thread_entry("interactive-" + session.id, overrides, interactive=execution, import_pair=session.import_pair)
    finally:
        with LOCK:
            if session.reads is not None:
                session.reads.close()
                session.reads = None
                session.plan.reads = None
                execution.reads = None
            session.report = report.finish(session, execution, execution.result)
    with LOCK:
        result = execution.result
        if session.import_pair is not None and result is not None:
            from cw_platform.config_base import CONFIG_BASE
            from cw_platform.tracker_store import TrackerStore, tracker_context
            from services.tracker_import import remember_source

            pair = session.import_pair
            try:
                remember_source(TrackerStore(tracker_context(cfg, CONFIG_BASE(), pair["target_instance"])[1]), pair["source"], pair["source_instance"], {"features": {row["feature"]: row for row in report.features}})
            except Exception:
                LOG.exception("Could not save Tracker import source")
        session.summary = dict(result or {})
        session.summary["not_applied"] = len(selected - execution.seen)
        session.status = "complete" if result is not None else "error"
        session.message = "Selected changes processed. Review the results below." if result is not None else "Sync failed. Check Events before running again."
        if not selected and session.report.get("outcome") == "success":
            session.message = "No changes needed. Sync baseline saved."
        if session.summary.get("cancelled"):
            session.message = "Sync cancelled. Changes already applied were kept."
        session.touched = time.monotonic()
        session.progress.finish("cancelled" if session.summary.get("cancelled") else session.status, session.message)


def worker(session: Session, task, *args):
    from api import syncAPI
    from cw_platform.run_control import SYNC_MEMORY_ERROR, SyncCancelled, clear_cancel

    try:
        task(session, *args)
    except SyncCancelled:
        with LOCK:
            session.status = "error"
            session.message = "Interactive Sync cancelled. Refresh the plan before applying."
            session.progress.finish("cancelled", session.message)
    except MemoryError:
        with LOCK:
            session.status = "error"
            session.message = SYNC_MEMORY_ERROR
            session.progress.finish("error", session.message)
    except Exception:
        LOG.exception("interactive_sync_failed session=%s", session.id)
        with LOCK:
            session.status = "error"
            session.message = "Interactive Sync failed. Check the server logs and refresh the plan."
            session.progress.finish("error", session.message)
    finally:
        clear_cancel()
        rt = syncAPI._rt()
        with rt[2]:
            if rt[1].get("SYNC") is threading.current_thread():
                rt[1].pop("SYNC", None)
