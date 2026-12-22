# services/sync_execution.py
# CrossWatch - Shared sync execution and interactive review data
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import importlib
import os
from contextlib import contextmanager
from typing import Any

from cw_platform.run_control import raise_if_cancelled


def process_enabled(cfg: dict[str, Any]) -> bool:
    mode = os.getenv("CW_SYNC_EXECUTION") or (cfg.get("runtime") or {}).get("sync_execution", "process")
    return str(mode).lower() != "thread"


@contextmanager
def run_environment(run_id, scope):
    keys = ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR", "CW_PAIR_SRC", "CW_PAIR_DST",
            "CW_PAIR_MODE", "CW_PAIR_FEATURE", "CW_RUN_ID")
    previous = {key: os.environ.get(key) for key in keys}
    try:
        for key in keys:
            os.environ.pop(key, None)
        os.environ["CW_RUN_ID"] = run_id
        if scope:
            key, src, dst, mode = scope
            os.environ.update(dict.fromkeys(keys[:4], key))
            os.environ.update(CW_PAIR_SRC=src.upper(), CW_PAIR_DST=dst.upper(), CW_PAIR_MODE=mode, CW_PAIR_FEATURE="run")
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def execute(job, progress, interactive, stats, log):
    raise_if_cancelled(job["run_id"])
    with run_environment(job["run_id"], job["scope"]):
        module = importlib.import_module("cw_platform.orchestrator")
        manager = module.Orchestrator(config=job["config"])
        if interactive is not None:
            manager.interactive = interactive
        result = manager.run_pairs(dry_run=job["dry_run"], progress=progress, pair_scope_ids=job["pair_scope_ids"],
                                   write_state_json=job["write_state_json"], use_snapshot=True)
        if job["write_state_json"]:
            try:
                stats.refresh({"watchlist", "history", "ratings", "playlists"})
            except MemoryError:
                raise
            except Exception as exc:
                log("SYNC", f"[!] Stats refresh failed: {exc}")
            try:
                stats.record_summary(int(result.get("added", 0)), int(result.get("removed", 0)))
            except MemoryError:
                raise
            except Exception as exc:
                log("SYNC", f"[!] Stats update failed: {exc}")
        return result


def review_request(plan, store=None):
    if plan is None:
        return None
    return dict(preview=plan.preview, selected=sorted(plan.selected), choices=plan.choices, planned_at=plan.planned_at,
                collecting=plan.collecting, reads=str(plan.reads.path), store=str(store.path) if store else None,
                allowed_features=sorted(plan.allowed_features) if plan.allowed_features is not None else None,
                failed_features=sorted(plan.failed_features), mapping_version=plan.mapping_version)


def open_review(request, cfg, stack, send):
    from cw_platform.interactive_reads import ReviewReads
    from cw_platform.orchestrator._interactive import InteractivePlan
    from services.interactive_sync import mapping_version
    from services.interactive_sync_store import ReviewStore

    reads = ReviewReads(request["reads"])
    stack.callback(reads.close)
    allowed = request["allowed_features"]
    plan = InteractivePlan(preview=request["preview"], selected=set(request["selected"]), choices=request["choices"],
                           planned_at=request["planned_at"], record_rows=bool(request["store"]), copy_rows=False,
                           reads=reads, collecting=request["collecting"], failed_features=set(request["failed_features"]),
                           allowed_features=set(allowed) if allowed is not None else None)
    if request["store"]:
        store = ReviewStore(request["store"])
        stack.callback(store.close)
        plan.rows, plan.conflicts = store.rows, store.conflicts
    if not plan.preview:
        plan.valid = lambda: mapping_version(cfg) == request["mapping_version"]

        def record(*args):
            result = args[-1]
            counts: dict[str, int | float | dict[str, object]] = {
                key: value for key, value in result.items() if isinstance(value, (int, float))
            }
            for key, block in result.items():
                if key.startswith("res") and isinstance(block, dict):
                    counts[key] = {field: block.get(field) for field in ("skipped", "errors")}
            send("feature", [*args[:-1], counts])

        plan.on_result = record
    plan.on_progress = lambda event: send("review", event)
    return plan


def review_result(plan):
    if plan is None:
        return None
    if plan.preview:
        plan.rows.store.db.commit()
    return dict(seen=sorted(plan.seen), completed_features=sorted(plan.completed_features),
                failed_features=sorted(plan.failed_features), notices=plan.notices,
                guards=plan.guards, status_mappings=plan.status_mappings)


def update_review(plan, data):
    if plan is None:
        return
    for name in ("seen", "completed_features", "failed_features"):
        setattr(plan, name, set(data[name]))
    from cw_platform.orchestrator._guards import upsert_guard

    for guard in data["guards"]:
        upsert_guard(plan.guards, guard)
    plan.notices.extend(data["notices"][:max(0, 100 - len(plan.notices))])
    plan.status_mappings.extend(data["status_mappings"])
